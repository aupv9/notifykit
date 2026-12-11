//! End-to-end load against one or more `notifykit-server` nodes in dev auth
//! mode, checking what it delivers.
//!
//! Opens `--connections` SSE streams (users `u0..u{users-1}` of tenants
//! `bench0..`, round-robin), spread over the `--url` nodes, then publishes
//! `--rate` notifications per second for `--duration` seconds, spread over
//! the `--publish-url` nodes. Latency runs from the publisher's clock (in the
//! payload) to the moment a client reads the event; both are this process.
//!
//! Streams behave like browsers behind a load balancer: when one ends (its
//! node stopped or died), it reconnects to the next node with
//! `Last-Event-ID`. Publishes that fail are retried on the next node, durable
//! ones with an idempotency key. At the end every stream's events are
//! checked against what was accepted: nothing missing (durable), duplicated,
//! out of order or sent to another user. The exit status is 1 if not.
//!
//! ```text
//! notifykit-bench --url http://127.0.0.1:8080 --connections 5000 --users 5000 \
//!     --rate 5000 --duration 10 --target user --delivery ephemeral
//! notifykit-bench --url http://node-1:8080,http://node-2:8080 \
//!     --delivery durable --timeline 5
//! notifykit-bench leader --metrics http://node-1:9464,http://node-2:9464
//! ```

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "load generator: a failed setup step should abort the run"
)]

mod args;
mod clock;
mod nodes;
mod publish;
mod report;
mod sse;

use std::{
    io::Write,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use serde_json::json;
use tokio::sync::{Semaphore, watch};

use crate::{
    args::{Args, Command, Delivery},
    clock::now_us,
};

#[tokio::main]
async fn main() -> ExitCode {
    match args::parse() {
        Ok(Command::Load(args)) => load(*args).await,
        Ok(Command::Leader { metrics }) => leader(&metrics).await,
        Err(err) => {
            if !err.is_empty() {
                eprintln!("error: {err}\n");
            }
            eprintln!("{}", args::USAGE);
            ExitCode::from(2)
        }
    }
}

/// Prints the metrics URL of every node reporting `notifykit_relay_leader 1`.
async fn leader(metrics: &[String]) -> ExitCode {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let mut found = false;
    for url in metrics {
        let Ok(response) = client.get(format!("{url}/metrics")).send().await else {
            continue;
        };
        let text = response.text().await.unwrap_or_default();
        let leads = text.lines().any(|line| {
            line.strip_prefix("notifykit_relay_leader")
                .and_then(|rest| rest.split_whitespace().last())
                .and_then(|value| value.parse::<f64>().ok())
                .is_some_and(|value| value >= 1.0)
        });
        if leads {
            println!("{url}");
            found = true;
        }
    }
    if found {
        ExitCode::SUCCESS
    } else {
        eprintln!("no node holds the relay lease");
        ExitCode::FAILURE
    }
}

/// Waits until every node answers `/healthz` with 200.
async fn wait_ready(
    client: &reqwest::Client,
    urls: &[String],
    wait: Duration,
) -> Result<(), String> {
    let deadline = Instant::now() + wait;
    for url in urls {
        loop {
            let ready = client
                .get(format!("{url}/healthz"))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success());
            if ready {
                break;
            }
            if Instant::now() >= deadline {
                return Err(format!("{url} not ready after {}s", wait.as_secs()));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    Ok(())
}

async fn load(args: Args) -> ExitCode {
    // Every stream and in-flight publish holds a socket. Containers start
    // with a soft limit of 1,024 open files: raise it to the hard limit, and
    // say so when even that is short.
    #[cfg(unix)]
    if let Ok(limit) = rlimit::increase_nofile_limit(u64::MAX) {
        let needed = args.connections as u64 + 600;
        if limit < needed {
            eprintln!("warning: {limit} open files allowed, about {needed} needed");
        }
    }
    // Streams: no overall timeout. Publishes: one per attempt.
    let stream_client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let publish_client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();

    if args.wait > 0 {
        let mut nodes = args.urls.clone();
        nodes.extend(args.publish_urls.iter().cloned());
        nodes.sort();
        nodes.dedup();
        if let Err(err) = wait_ready(&publish_client, &nodes, Duration::from_secs(args.wait)).await
        {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    }
    println!(
        "nodes: streams on {}; publishes to {}",
        args.urls.join(","),
        args.publish_urls.join(",")
    );

    let shared = Arc::new(sse::Shared {
        client: stream_client,
        nodes: nodes::Nodes::new(args.urls.clone()),
        idle: Duration::from_secs(args.idle_timeout),
        run_id: args.run_id.clone(),
        settled: AtomicU64::new(0),
        received: AtomicU64::new(0),
        open_per_user: (0..args.users).map(|_| AtomicU32::new(0)).collect(),
        epoch_us: AtomicU64::new(0),
    });
    let (stop_tx, stop_rx) = watch::channel(false);

    // Open streams in batches small enough for the listen backlog.
    let opening = Instant::now();
    let mut readers = Vec::with_capacity(args.connections);
    for start in (0..args.connections).step_by(args.batch) {
        for i in start..(start + args.batch).min(args.connections) {
            let user = i % args.users;
            let tenant = user % args.tenants;
            let spec = sse::Spec {
                tenant: format!("bench{tenant}"),
                user,
                first_node: i,
            };
            let task = tokio::spawn(sse::run(Arc::clone(&shared), spec, stop_rx.clone()));
            readers.push((user, tenant, i % args.urls.len(), task));
        }
        let want = readers.len() as u64;
        let deadline = Instant::now() + Duration::from_secs(10);
        while shared.settled.load(Ordering::Relaxed) < want && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    let opening_secs = opening.elapsed().as_secs_f64();
    println!(
        "opened {} of {} streams in {opening_secs:.1}s",
        shared
            .open_per_user
            .iter()
            .map(|open| u64::from(open.load(Ordering::Relaxed)))
            .sum::<u64>(),
        args.connections
    );

    // Publish at a fixed rate, bounded in-flight requests.
    let total = args.rate * args.duration;
    let in_flight = Arc::new(Semaphore::new(512));
    let publish_nodes = Arc::new(nodes::Nodes::new(args.publish_urls.clone()));
    let padding = "x".repeat(args.payload_bytes);
    let mut ticks = tokio::time::interval(Duration::from_secs_f64(1.0 / args.rate as f64));
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    let publishing = Instant::now();
    shared.epoch_us.store(now_us(), Ordering::Relaxed);
    // run.sh waits for this line to time its faults.
    println!("publishing: {total} notifications at {}/s", args.rate);
    if let Err(err) = std::io::stdout().flush() {
        eprintln!("could not flush stdout ({err}): run.sh may time its faults late");
    }
    let mut requests = Vec::with_capacity(usize::try_from(total).unwrap_or(0));
    for seq in 0..total {
        ticks.tick().await;
        let index = usize::try_from(seq).unwrap();
        let user = index % args.users;
        let target = if args.broadcast {
            json!({ "type": "broadcast" })
        } else {
            json!({ "type": "user", "id": format!("u{user}") })
        };
        let mut body = json!({
            "tenant_id": format!("bench{}", user % args.tenants),
            "target": target,
            "event_type": "BENCH",
            "delivery_mode": args.delivery.as_str(),
            "payload": {
                "run": args.run_id,
                "seq": seq,
                "sent_us": now_us(),
                "pad": padding,
            },
        });
        if args.delivery == Delivery::Durable {
            body["idempotency_key"] = json!(format!("{}-{seq}", args.run_id));
        }
        let permit = Arc::clone(&in_flight).acquire_owned().await.unwrap();
        let (client, nodes) = (publish_client.clone(), Arc::clone(&publish_nodes));
        let at_ms = clock::since_ms(&shared.epoch_us);
        let delivery = args.delivery;
        requests.push(tokio::spawn(async move {
            let outcome = publish::publish(client, nodes, index, body, delivery, at_ms).await;
            drop(permit);
            outcome
        }));
    }
    let mut publishes = Vec::with_capacity(requests.len());
    for request in requests {
        publishes.push(request.await.expect("publish task"));
    }
    let publish_secs = publishing.elapsed().as_secs_f64();

    // Wait for the tail: until everything expected has arrived, or --drain.
    let open_per_user: Vec<u64> = shared
        .open_per_user
        .iter()
        .map(|open| u64::from(open.load(Ordering::Relaxed)))
        .collect();
    let mut open_per_tenant = vec![0_u64; args.tenants];
    for (user, open) in open_per_user.iter().enumerate() {
        open_per_tenant[user % args.tenants] += open;
    }
    let expected: u64 = publishes
        .iter()
        .enumerate()
        .filter(|(_, outcome)| outcome.accepted)
        .map(|(seq, _)| {
            let user = seq % args.users;
            if args.broadcast {
                open_per_tenant[user % args.tenants]
            } else {
                open_per_user[user]
            }
        })
        .sum();
    let drain = Instant::now() + Duration::from_secs(args.drain);
    while shared.received.load(Ordering::Relaxed) < expected && Instant::now() < drain {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    stop_tx.send(true).unwrap();
    let mut streams = Vec::with_capacity(readers.len());
    for (user, tenant, first_node, reader) in readers {
        streams.push(report::Stream {
            user,
            tenant,
            first_node,
            report: reader.await.expect("stream task"),
        });
    }
    let passed = report::print(report::Run {
        args: &args,
        streams,
        publishes,
        opening_secs,
        publish_secs,
    });
    if passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
