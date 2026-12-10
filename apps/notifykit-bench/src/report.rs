//! Checks what the streams received against what was accepted, and prints
//! the results.

use serde_json::{Value, json};

use crate::{
    args::{Args, Delivery},
    publish,
    sse::StreamReport,
};

/// One stream and where it started.
pub struct Stream {
    pub user: usize,
    pub tenant: usize,
    pub first_node: usize,
    pub report: StreamReport,
}

pub struct Run<'a> {
    pub args: &'a Args,
    pub streams: Vec<Stream>,
    /// Indexed by sequence number.
    pub publishes: Vec<publish::Outcome>,
    pub opening_secs: f64,
    pub publish_secs: f64,
}

fn percentile(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let index = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[index] as f64 / 1000.0
}

fn percentiles(sorted: &[u64]) -> Value {
    json!({
        "p50": percentile(sorted, 0.50),
        "p95": percentile(sorted, 0.95),
        "p99": percentile(sorted, 0.99),
        "p999": percentile(sorted, 0.999),
        "max": percentile(sorted, 1.0),
    })
}

#[derive(Default, Clone)]
struct Bucket {
    sent: u64,
    failed: u64,
    latencies: Vec<u64>,
    drops: u64,
    reopens: u64,
}

/// Prints the report; returns whether the run passed.
pub fn print(run: Run<'_>) -> bool {
    let args = run.args;
    let total = run.publishes.len();
    let user_of = |seq: usize| seq % args.users;
    let tenant_of_user = |user: usize| user % args.tenants;

    // What was accepted, per user and per tenant.
    let mut accepted_per_user = vec![0_u64; args.users];
    let mut accepted_per_tenant = vec![0_u64; args.tenants];
    let (mut accepted, mut retried, mut duplicates) = (0_u64, 0_u64, 0_u64);
    let mut publish_latencies = Vec::with_capacity(total);
    let mut first_publish_error = None;
    for (seq, outcome) in run.publishes.iter().enumerate() {
        retried += u64::from(outcome.attempts > 1);
        if outcome.accepted {
            accepted += 1;
            duplicates += u64::from(outcome.duplicate);
            accepted_per_user[user_of(seq)] += 1;
            accepted_per_tenant[tenant_of_user(user_of(seq))] += 1;
            publish_latencies.push(outcome.latency_us);
        } else if first_publish_error.is_none() {
            first_publish_error.clone_from(&outcome.error);
        }
    }
    publish_latencies.sort_unstable();
    let failed_publishes = total as u64 - accepted;

    // What each open stream got, against what it should have.
    let nodes = args.urls.len();
    let mut open_per_node = vec![0_u64; nodes];
    let (mut open, mut failed_streams) = (0_u64, 0_u64);
    let mut first_stream_error = None;
    let (mut expected, mut delivered, mut missing, mut dup_events) = (0_u64, 0_u64, 0_u64, 0_u64);
    let (mut unacked, mut misrouted, mut out_of_order) = (0_u64, 0_u64, 0_u64);
    let (mut reconnects, mut failed_attempts, mut resets) = (0_u64, 0_u64, 0_u64);
    let mut latencies = Vec::new();
    let mut last_drop_error = None;
    let width_ms = args.timeline.max(1) * 1000;
    let mut buckets: Vec<Bucket> = Vec::new();
    let bucket = |buckets: &mut Vec<Bucket>, at_ms: u64| -> usize {
        let index = usize::try_from(at_ms / width_ms)
            .unwrap_or(usize::MAX)
            .min(100_000);
        if buckets.len() <= index {
            buckets.resize(index + 1, Bucket::default());
        }
        index
    };
    for outcome in &run.publishes {
        let index = bucket(&mut buckets, outcome.at_ms);
        buckets[index].sent += 1;
        buckets[index].failed += u64::from(!outcome.accepted);
    }

    for stream in &run.streams {
        let report = &stream.report;
        match &report.opened {
            Some(Ok(())) => {
                open += 1;
                open_per_node[stream.first_node % nodes] += 1;
            }
            Some(Err(err)) => {
                failed_streams += 1;
                first_stream_error.get_or_insert_with(|| err.clone());
                continue;
            }
            None => {
                failed_streams += 1;
                continue;
            }
        }
        let want = if args.broadcast {
            accepted_per_tenant[stream.tenant]
        } else {
            accepted_per_user[stream.user]
        };
        expected += want;
        out_of_order += report.out_of_order;
        reconnects += report.reopens.len() as u64;
        failed_attempts += report.failed_attempts;
        resets += report.resets;
        if !report.drops.is_empty() {
            last_drop_error.clone_from(&report.last_error);
        }

        let mut seqs: Vec<u64> = report.received.iter().map(|event| event.seq).collect();
        seqs.sort_unstable();
        let all = seqs.len() as u64;
        seqs.dedup();
        dup_events += all - seqs.len() as u64;
        let mut got = 0_u64;
        for &seq in &seqs {
            let Ok(index) = usize::try_from(seq) else {
                continue;
            };
            let addressed = if args.broadcast {
                tenant_of_user(user_of(index)) == stream.tenant
            } else {
                user_of(index) == stream.user
            };
            if !addressed {
                misrouted += 1;
            } else if run
                .publishes
                .get(index)
                .is_some_and(|outcome| outcome.accepted)
            {
                got += 1;
            } else {
                unacked += 1;
            }
        }
        delivered += got;
        missing += want.saturating_sub(got);

        for event in &report.received {
            latencies.push(event.latency_us);
            let index = bucket(&mut buckets, event.at_ms);
            buckets[index].latencies.push(event.latency_us);
        }
        for &at in &report.drops {
            let index = bucket(&mut buckets, at);
            buckets[index].drops += 1;
        }
        for &at in &report.reopens {
            let index = bucket(&mut buckets, at);
            buckets[index].reopens += 1;
        }
    }
    latencies.sort_unstable();

    let mode = format!(
        "{} {}",
        args.delivery.as_str(),
        if args.broadcast { "broadcast" } else { "user" }
    );
    println!(
        "streams: {open}/{} open on {nodes} node(s) ({}) in {:.1}s, {failed_streams} failed{}",
        args.connections,
        open_per_node
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join("/"),
        run.opening_secs,
        first_stream_error
            .as_ref()
            .map(|err| format!(" (first error: {err})"))
            .unwrap_or_default()
    );
    println!(
        "published ({mode}): {accepted}/{total} accepted in {:.1}s ({:.0}/s) via {} node(s); \
         retried {retried}, duplicates {duplicates}, failed {failed_publishes}{}",
        run.publish_secs,
        accepted as f64 / run.publish_secs,
        args.publish_urls.len(),
        first_publish_error
            .as_ref()
            .map(|err| format!(" (first error: {err})"))
            .unwrap_or_default()
    );
    println!(
        "publish latency ms: p50 {:.2}  p99 {:.2}  max {:.2}",
        percentile(&publish_latencies, 0.50),
        percentile(&publish_latencies, 0.99),
        percentile(&publish_latencies, 1.0),
    );
    println!(
        "delivered: {delivered}/{expected} ({:.0}/s); missing {missing}, duplicates {dup_events}, \
         out of order {out_of_order}, misrouted {misrouted}, unacknowledged {unacked}",
        delivered as f64 / run.publish_secs,
    );
    println!(
        "latency ms: p50 {:.2}  p95 {:.2}  p99 {:.2}  p99.9 {:.2}  max {:.2}",
        percentile(&latencies, 0.50),
        percentile(&latencies, 0.95),
        percentile(&latencies, 0.99),
        percentile(&latencies, 0.999),
        percentile(&latencies, 1.0),
    );
    println!(
        "reconnects: {reconnects} (failed attempts {failed_attempts}, resume refused {resets}){}",
        last_drop_error
            .as_ref()
            .map(|err| format!("; last drop: {err}"))
            .unwrap_or_default()
    );

    if args.timeline > 0 {
        println!(
            "timeline ({}s buckets, from the first publish):",
            args.timeline
        );
        println!(
            "{:>6} {:>8} {:>7} {:>10} {:>9} {:>9} {:>9} {:>6} {:>8}",
            "t(s)", "sent", "failed", "delivered", "p50 ms", "p99 ms", "max ms", "drops", "reopens"
        );
        for (index, bucket) in buckets.iter_mut().enumerate() {
            bucket.latencies.sort_unstable();
            println!(
                "{:>6} {:>8} {:>7} {:>10} {:>9.2} {:>9.2} {:>9.2} {:>6} {:>8}",
                index as u64 * args.timeline,
                bucket.sent,
                bucket.failed,
                bucket.latencies.len(),
                percentile(&bucket.latencies, 0.50),
                percentile(&bucket.latencies, 0.99),
                percentile(&bucket.latencies, 1.0),
                bucket.drops,
                bucket.reopens,
            );
        }
    }

    // Durable delivery promises every accepted event exactly once, in
    // order, across reconnects. Ephemeral events reach the streams open at
    // the time: a stream that is reconnecting misses them.
    let mut failures = Vec::new();
    if failed_streams > 0 {
        failures.push(format!("{failed_streams} stream(s) never opened"));
    }
    if failed_publishes > 0 {
        failures.push(format!("{failed_publishes} publish(es) not accepted"));
    }
    if dup_events > 0 {
        failures.push(format!("{dup_events} duplicate event(s)"));
    }
    if out_of_order > 0 {
        failures.push(format!("{out_of_order} event(s) out of order"));
    }
    if misrouted > 0 {
        failures.push(format!("{misrouted} event(s) sent to the wrong user"));
    }
    if missing > 0 && (args.delivery == Delivery::Durable || reconnects == 0) {
        failures.push(format!("{missing} event(s) missing"));
    }
    let passed = failures.is_empty();
    if passed {
        let note = if missing > 0 {
            format!(" ({missing} ephemeral event(s) missed while streams reconnected)")
        } else {
            String::new()
        };
        println!("verdict: PASS{note}");
    } else {
        println!("verdict: FAIL: {}", failures.join(", "));
    }

    if args.json {
        let summary = json!({
            "run_id": args.run_id,
            "mode": mode,
            "nodes": nodes,
            "publish_nodes": args.publish_urls.len(),
            "connections": args.connections,
            "open": open,
            "rate": args.rate,
            "duration_s": args.duration,
            "published": total,
            "accepted": accepted,
            "accepted_per_s": accepted as f64 / run.publish_secs,
            "publish_retried": retried,
            "publish_failed": failed_publishes,
            "publish_latency_ms": percentiles(&publish_latencies),
            "expected": expected,
            "delivered": delivered,
            "delivered_per_s": delivered as f64 / run.publish_secs,
            "missing": missing,
            "duplicates": dup_events,
            "out_of_order": out_of_order,
            "misrouted": misrouted,
            "latency_ms": percentiles(&latencies),
            "reconnects": reconnects,
            "resume_refused": resets,
            "passed": passed,
            "failures": failures,
        });
        println!("RESULT {summary}");
    }
    passed
}
