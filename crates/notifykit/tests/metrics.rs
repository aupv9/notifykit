//! Engine metrics as Prometheus renders them. One test: the recorder is
//! process-global.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use metrics_exporter_prometheus::{Matcher, PrometheusBuilder, PrometheusHandle};
use notifykit::{
    BrokerError, EngineConfig, EventBroker, EventStream, InboxQuery, NotificationEvent, RoutingKey,
    RoutingPattern, async_trait,
    memory::{MemoryBroker, MemoryStore},
    metrics::LATENCY_BUCKETS,
    prelude::*,
};
use serde_json::json;
use tokio::{sync::mpsc, time::timeout};

type Item = Result<Arc<NotificationEvent>, BrokerError>;

/// A memory broker that can be told to report a gap.
struct GapBroker {
    inner: MemoryBroker,
    gaps: Mutex<Option<mpsc::UnboundedReceiver<Item>>>,
}

#[async_trait]
impl EventBroker for GapBroker {
    async fn publish(
        &self,
        key: &RoutingKey,
        event: Arc<NotificationEvent>,
    ) -> Result<(), BrokerError> {
        self.inner.publish(key, event).await
    }

    async fn subscribe(&self, pattern: &RoutingPattern) -> Result<EventStream, BrokerError> {
        let events = self.inner.subscribe(pattern).await?;
        let mut gaps = self.gaps.lock().unwrap().take().expect("one subscriber");
        let gaps = futures_util::stream::poll_fn(move |cx| gaps.poll_recv(cx));
        Ok(Box::pin(futures_util::stream::select(events, gaps)))
    }
}

/// `name{labels} value` lines, keyed by name and sorted labels.
fn samples(text: &str) -> BTreeMap<String, f64> {
    text.lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .filter_map(|line| {
            let (series, value) = line.rsplit_once(' ')?;
            let key = match series.split_once('{') {
                Some((name, labels)) => {
                    let mut labels: Vec<&str> = labels.trim_end_matches('}').split(',').collect();
                    labels.sort_unstable();
                    format!("{name}{{{}}}", labels.join(","))
                }
                None => series.to_owned(),
            };
            Some((key, value.parse().ok()?))
        })
        .collect()
}

fn value(handle: &PrometheusHandle, series: &str) -> f64 {
    samples(&handle.render())
        .get(series)
        .copied()
        .unwrap_or(0.0)
}

async fn eventually(handle: &PrometheusHandle, series: &str, at_least: f64) {
    timeout(Duration::from_secs(5), async {
        while value(handle, series) < at_least {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "{series} never reached {at_least}; got {}",
            value(handle, series)
        )
    });
}

fn send(
    user: &str,
    mode: DeliveryMode,
    key: Option<&str>,
    payload: serde_json::Value,
) -> Notification {
    let mut builder = Notification::builder()
        .tenant("t")
        .target(Target::user(user))
        .event_type("TEST")
        .delivery_mode(mode)
        .payload(payload);
    if let Some(key) = key {
        builder = builder.idempotency_key(key);
    }
    builder.build().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_metrics_answer_the_operational_questions() {
    let recorder = PrometheusBuilder::new()
        .set_buckets_for_metric(Matcher::Suffix("_seconds".into()), LATENCY_BUCKETS)
        .unwrap()
        .build_recorder();
    let handle = recorder.handle();
    metrics::set_global_recorder(recorder).unwrap();
    notifykit::describe_metrics();

    let (gap_tx, gap_rx) = mpsc::unbounded_channel();
    let notify = NotifyKit::builder()
        .broker(GapBroker {
            inner: MemoryBroker::default(),
            gaps: Mutex::new(Some(gap_rx)),
        })
        .storage(MemoryStore::default())
        .config(EngineConfig {
            connection_queue_capacity: 2,
            ..EngineConfig::default()
        })
        .build()
        .await
        .unwrap();
    let alice = Recipient::new("t", "alice");
    let mut alice_conn = notify.connect(alice.clone(), None).await.unwrap();
    let _slow_bob = notify
        .connect(Recipient::new("t", "bob"), None)
        .await
        .unwrap();

    use DeliveryMode::{Durable, Ephemeral};
    // Alice reads as she goes (her queue holds 2 too); Bob never reads.
    for notification in [
        send("alice", Durable, None, json!({})),
        send("alice", Durable, Some("k"), json!({})),
        send("alice", Ephemeral, None, json!({})),
    ] {
        notify.send(notification).await.unwrap();
        timeout(Duration::from_secs(2), alice_conn.next())
            .await
            .unwrap()
            .unwrap()
            .expect("alice keeps up, so she is never evicted");
    }
    let retry = notify
        .send(send("alice", Durable, Some("k"), json!({})))
        .await
        .unwrap();
    assert!(retry.duplicate);
    let huge = json!({ "x": "y".repeat(100_000) });
    assert!(
        notify
            .send(send("alice", Durable, None, huge))
            .await
            .is_err()
    );

    // Bob never reads; his queue of 2 overflows on the third event.
    for _ in 0..3 {
        notify
            .send(send("bob", Ephemeral, None, json!({})))
            .await
            .unwrap();
    }
    notify.inbox(&alice, &InboxQuery::default()).await.unwrap();
    gap_tx.send(Err(BrokerError::Interrupted)).unwrap();

    eventually(&handle, "notifykit_connections_evicted_total", 1.0).await;
    eventually(
        &handle,
        r#"notifykit_broker_gaps_total{kind="interrupted"}"#,
        1.0,
    )
    .await;
    eventually(&handle, "notifykit_events_dispatched_total", 6.0).await;

    let expected = [
        ("notifykit_connections_opened_total", 2.0),
        ("notifykit_connections_active", 1.0),
        ("notifykit_connections_evicted_total", 1.0),
        (
            r#"notifykit_notifications_accepted_total{delivery="durable",outcome="created"}"#,
            2.0,
        ),
        (
            r#"notifykit_notifications_accepted_total{delivery="durable",outcome="duplicate"}"#,
            1.0,
        ),
        (
            r#"notifykit_notifications_accepted_total{delivery="ephemeral",outcome="created"}"#,
            4.0,
        ),
        (
            r#"notifykit_notifications_rejected_total{reason="payload_too_large"}"#,
            1.0,
        ),
        (
            r#"notifykit_store_duration_seconds_count{operation="persist"}"#,
            3.0,
        ),
        (
            r#"notifykit_store_duration_seconds_count{operation="inbox"}"#,
            1.0,
        ),
        (
            r#"notifykit_store_duration_seconds_count{operation="head"}"#,
            2.0,
        ),
        (
            r#"notifykit_send_duration_seconds_count{delivery="durable"}"#,
            4.0,
        ),
    ];
    let rendered = samples(&handle.render());
    for (series, want) in expected {
        assert_eq!(rendered.get(series).copied(), Some(want), "{series}");
    }
    assert!(rendered[r#"notifykit_delivery_latency_seconds_count{delivery="durable"}"#] >= 2.0);
    assert!(rendered[r#"notifykit_delivery_latency_seconds_count{delivery="ephemeral"}"#] >= 4.0);

    // Real histograms with the SLO buckets, not summaries, plus help text.
    let text = handle.render();
    assert!(
        text.contains("# TYPE notifykit_delivery_latency_seconds histogram"),
        "{text}"
    );
    assert!(
        text.contains(r#"notifykit_delivery_latency_seconds_bucket{delivery="durable",le="0.2"}"#)
    );
    assert!(
        text.contains("# HELP notifykit_connections_active Live client connections on this node.")
    );
    // Nothing per tenant or user.
    assert!(
        !text.contains("alice") && !text.contains("tenant="),
        "{text}"
    );
}
