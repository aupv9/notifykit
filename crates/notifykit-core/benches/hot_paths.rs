//! Hot paths on a single node: fan-out and client serialization.
//!
//! cargo bench -p notifykit-core

use std::{hint::black_box, sync::Arc};

use chrono::Utc;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use notifykit_core::{ConnectionRegistry, Registration};
use notifykit_types::{EventType, NotificationEvent, NotificationId, Recipient, Target, TenantId};
use serde_json::value::RawValue;

#[expect(clippy::unwrap_used, reason = "a literal JSON object is valid JSON")]
fn payload(bytes: usize) -> Box<RawValue> {
    let filler = "x".repeat(bytes.saturating_sub(20));
    RawValue::from_string(format!(r#"{{"order_id":"{filler}"}}"#)).unwrap()
}

fn event(target: Target, payload_bytes: usize) -> Arc<NotificationEvent> {
    Arc::new(NotificationEvent::new(
        NotificationId::new(),
        TenantId::new("t"),
        target,
        EventType::new("ORDER_COMPLETED"),
        Utc::now(),
        payload(payload_bytes),
    ))
}

fn connect(registry: &Arc<ConnectionRegistry>, users: usize) -> Vec<Registration> {
    (0..users)
        .map(|i| registry.register(Recipient::new("t", format!("u{i}"))))
        .collect()
}

/// One event to one user among many connected: a hash lookup and one queue push.
fn targeted(c: &mut Criterion) {
    let mut group = c.benchmark_group("dispatch_one_user");
    for connected in [1_000, 10_000, 100_000] {
        let registry = Arc::new(ConnectionRegistry::new(256));
        let mut connections = connect(&registry, connected);
        let events: Vec<_> = (0..1024)
            .map(|i| event(Target::user(format!("u{}", (i * 7919) % connected)), 1024))
            .collect();
        group.throughput(Throughput::Elements(1));
        group.bench_with_input(
            BenchmarkId::from_parameter(connected),
            &connected,
            |b, &n| {
                let mut i = 0;
                b.iter(|| {
                    let event = &events[i % events.len()];
                    let outcome = registry.dispatch(black_box(event));
                    // The client side: drain what was queued.
                    let user = (i * 7919) % n;
                    while connections[user].try_recv().is_some() {}
                    i += 1;
                    outcome
                });
            },
        );
    }
    group.finish();
}

/// One tenant-wide event to every connection: the fan-out itself.
fn broadcast(c: &mut Criterion) {
    let mut group = c.benchmark_group("dispatch_broadcast");
    group.sample_size(20);
    for connected in [100, 1_000, 10_000] {
        let registry = Arc::new(ConnectionRegistry::new(256));
        let mut connections = connect(&registry, connected);
        let event = event(Target::broadcast(), 1024);
        group.throughput(Throughput::Elements(connected as u64));
        group.bench_with_input(
            BenchmarkId::from_parameter(connected),
            &connected,
            |b, _| {
                b.iter(|| {
                    let outcome = registry.dispatch(black_box(&event));
                    for connection in &mut connections {
                        while connection.try_recv().is_some() {}
                    }
                    outcome
                });
            },
        );
    }
    group.finish();
}

/// The JSON a client receives: built once per event, then shared.
fn client_json(c: &mut Criterion) {
    let mut group = c.benchmark_group("client_json_1kib");
    group.bench_function("first_call_serializes", |b| {
        b.iter_batched(
            || event(Target::user("u"), 1024),
            |event| event.client_json().len(),
            criterion::BatchSize::SmallInput,
        );
    });
    let cached = event(Target::user("u"), 1024);
    cached.client_json();
    group.bench_function("cached", |b| {
        b.iter(|| black_box(&cached).client_json().len())
    });
    group.finish();
}

criterion_group!(benches, targeted, broadcast, client_json);
criterion_main!(benches);
