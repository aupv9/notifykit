//! Relay metrics against a real PostgreSQL. One test: the recorder is
//! process-global. Requires a running Docker daemon.

use std::time::{Duration, Instant};

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::{NotifyKit, RelayStatus};
use notifykit_storage_postgres::{PostgresConfig, PostgresStore};
use notifykit_types::{Notification, Recipient, Target};
use serde_json::json;
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::{sleep, timeout};

fn sample(handle: &PrometheusHandle, series: &str) -> Option<f64> {
    handle
        .render()
        .lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' ')?.parse().ok())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_relay_reports_leadership_throughput_and_lag() {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::set_global_recorder(recorder).unwrap();

    let container = GenericImage::new("postgres", "16-alpine")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .start()
        .await
        .expect("failed to start PostgreSQL (is Docker running?)");
    let url = format!(
        "postgres://postgres:postgres@{}:{}/postgres",
        container.get_host().await.unwrap(),
        container.get_host_port_ipv4(5432).await.unwrap()
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let store = loop {
        match PostgresStore::connect(PostgresConfig {
            url: url.clone(),
            ..PostgresConfig::default()
        })
        .await
        {
            Ok(store) => break store,
            Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(200)).await,
            Err(err) => panic!("PostgreSQL never became ready: {err}"),
        }
    };
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(store)
        .build()
        .await
        .unwrap();
    timeout(Duration::from_secs(10), async {
        while notify.relay_status() != RelayStatus::Leading {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(sample(&handle, "notifykit_relay_leader"), Some(1.0));

    let mut alice = notify
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();
    for n in 0..3 {
        let notification = Notification::builder()
            .tenant("t")
            .target(Target::user("alice"))
            .event_type("TEST")
            .durable()
            .payload(json!({ "n": n }))
            .build()
            .unwrap();
        notify.send(notification).await.unwrap();
    }
    for _ in 0..3 {
        timeout(Duration::from_secs(5), alice.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        sample(&handle, "notifykit_relay_published_total"),
        Some(3.0)
    );
    assert_eq!(
        sample(&handle, "notifykit_relay_lag_seconds_count"),
        Some(3.0)
    );
    assert_eq!(
        sample(
            &handle,
            r#"notifykit_store_duration_seconds_count{operation="persist"}"#
        ),
        Some(3.0)
    );
    assert_eq!(
        sample(&handle, "notifykit_relay_errors_total"),
        None,
        "no relay errors"
    );
    // Pool saturation is visible: configured size, and a sampled in-use count.
    assert_eq!(
        sample(&handle, "notifykit_postgres_pool_max_connections"),
        Some(10.0)
    );
    let in_use = sample(
        &handle,
        r#"notifykit_postgres_pool_connections{state="in_use"}"#,
    );
    assert!(
        in_use.is_some_and(|n| (0.0..=10.0).contains(&n)),
        "{in_use:?}"
    );

    // A clean shutdown hands the lease back and says so.
    notify.shutdown().await;
    drop(container);
    assert_eq!(sample(&handle, "notifykit_relay_leader"), Some(0.0));
}
