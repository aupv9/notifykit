//! Integration tests against a real Kafka (KRaft, single node) started with
//! Testcontainers. Requires a running Docker daemon.
//!
//! The broker has two client listeners: one reached directly, one through a
//! TCP proxy the tests can cut. Kafka answers each client with the
//! addresses of the listener it came in on, so a client bootstrapped
//! through the proxy keeps using it.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::Utc;
use futures_util::StreamExt;
use notifykit_broker_kafka::{KafkaBroker, KafkaBrokerConfig};
use notifykit_core::{
    BrokerError, Connection, EventBroker, EventStream, NotifyKit, RoutingKey, RoutingPattern,
};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::{
    DeliveryMode, EventType, Notification, NotificationEvent, NotificationId, Recipient, Target,
    TenantId, UserId,
};
use serde_json::{json, value::RawValue};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::AbortHandle,
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(10);

struct Kafka {
    direct: SocketAddr,
    proxy: Proxy,
    _container: ContainerAsync<GenericImage>,
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

impl Kafka {
    /// Two startup failures are retried, with new ports:
    /// * `free_port` racing another test's container for the same port, so
    ///   Docker refuses to bind it;
    /// * the native image crashing before it is ready (a segfault inside its
    ///   startup, seen on GitHub's runners), which ends the log before the
    ///   line we wait for.
    async fn start() -> Self {
        let mut last = String::new();
        for _ in 0..5 {
            match Self::try_start().await {
                Ok(kafka) => return kafka,
                Err(err) => {
                    last = err.to_string();
                    let transient = last.contains("address already in use")
                        || last.contains("End of stream reached before finding message");
                    assert!(
                        transient,
                        "failed to start Kafka (is Docker running?): {last}"
                    );
                }
            }
        }
        panic!("failed to start Kafka after 5 tries: {last}");
    }

    async fn try_start() -> Result<Self, testcontainers::TestcontainersError> {
        let (direct, proxied) = (free_port(), free_port());
        let proxy = Proxy::start(SocketAddr::from(([127, 0, 0, 1], proxied))).await;
        let advertised = format!(
            "PLAINTEXT://127.0.0.1:{direct},PROXIED://127.0.0.1:{},BROKER://localhost:9095",
            proxy.addr.port()
        );
        let container = GenericImage::new("apache/kafka-native", "4.1.0")
            .with_wait_for(WaitFor::message_on_stdout("Kafka Server started"))
            .with_mapped_port(direct, 9092.tcp())
            .with_mapped_port(proxied, 9094.tcp())
            .with_env_var("KAFKA_NODE_ID", "1")
            .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
            .with_env_var(
                "KAFKA_LISTENERS",
                "PLAINTEXT://:9092,PROXIED://:9094,BROKER://:9095,CONTROLLER://:9093",
            )
            .with_env_var("KAFKA_ADVERTISED_LISTENERS", advertised)
            .with_env_var(
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PROXIED:PLAINTEXT,BROKER:PLAINTEXT",
            )
            .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "BROKER")
            .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
            .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            // Topics are NotifyKit's to create.
            .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .start()
            .await?;
        let kafka = Self {
            direct: SocketAddr::from(([127, 0, 0, 1], direct)),
            proxy,
            _container: container,
        };
        // The log line can precede the host port forward (Colima).
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while TcpStream::connect(kafka.direct).await.is_err() {
            assert!(
                std::time::Instant::now() < deadline,
                "Kafka never became reachable"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(kafka)
    }

    fn config(&self) -> KafkaBrokerConfig {
        KafkaBrokerConfig {
            brokers: self.direct.to_string(),
            partitions: 6,
            metadata_refresh: Duration::from_secs(3600),
            ..KafkaBrokerConfig::default()
        }
    }

    async fn broker(&self) -> KafkaBroker {
        KafkaBroker::connect(self.config()).await.unwrap()
    }

    /// A broker whose every connection goes through the proxy.
    async fn proxied_broker(&self, config: KafkaBrokerConfig) -> KafkaBroker {
        KafkaBroker::connect(KafkaBrokerConfig {
            brokers: self.proxy.addr.to_string(),
            ..config
        })
        .await
        .unwrap()
    }
}

/// A TCP proxy that can cut every connection through it and refuse new ones.
struct Proxy {
    addr: SocketAddr,
    connections: Arc<Mutex<Vec<AbortHandle>>>,
    down: Arc<AtomicBool>,
}

impl Proxy {
    async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(Mutex::new(Vec::new()));
        let down = Arc::new(AtomicBool::new(false));
        let (list, refuse) = (Arc::clone(&connections), Arc::clone(&down));
        tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                if refuse.load(Ordering::SeqCst) {
                    continue;
                }
                let handle = tokio::spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(upstream).await {
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                    }
                });
                list.lock().unwrap().push(handle.abort_handle());
            }
        });
        Self {
            addr,
            connections,
            down,
        }
    }

    fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
        if down {
            for connection in self.connections.lock().unwrap().drain(..) {
                connection.abort();
            }
        }
    }
}

fn event(tenant: &str, target: Target, n: u32) -> Arc<NotificationEvent> {
    Arc::new(NotificationEvent::new(
        NotificationId::new(),
        TenantId::new(tenant),
        target,
        EventType::new("TEST"),
        Utc::now(),
        RawValue::from_string(json!({ "n": n }).to_string()).unwrap(),
    ))
}

async fn publish(broker: &KafkaBroker, event: &Arc<NotificationEvent>) {
    broker
        .publish(&RoutingKey::for_event(event), Arc::clone(event))
        .await
        .unwrap();
}

async fn next_item(stream: &mut EventStream) -> Result<Arc<NotificationEvent>, BrokerError> {
    timeout(WAIT, stream.next())
        .await
        .expect("timed out waiting for an item")
        .expect("stream ended")
}

async fn nothing_within(stream: &mut EventStream, wait: Duration) {
    if let Ok(item) = timeout(wait, stream.next()).await {
        panic!("expected nothing, got {:?}", item.map(|r| r.map(|e| n(&e))));
    }
}

fn n(event: &Arc<NotificationEvent>) -> u64 {
    serde_json::from_str::<serde_json::Value>(event.payload().get()).unwrap()["n"]
        .as_u64()
        .unwrap()
}

/// Reads `count` events, grouped per tenant in arrival order. Errors fail.
async fn read_per_tenant(stream: &mut EventStream, count: usize) -> BTreeMap<String, Vec<u64>> {
    let mut seen: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for _ in 0..count {
        let event = next_item(stream).await.expect("no gap expected");
        seen.entry(event.tenant().to_string())
            .or_default()
            .push(n(&event));
    }
    seen
}

#[tokio::test]
async fn creates_the_topic_and_delivers_from_subscription_on_in_tenant_order() {
    let kafka = Kafka::start().await;
    let broker = kafka.broker().await;
    // The topic exists now: a node that may not create it still connects.
    KafkaBroker::connect(KafkaBrokerConfig {
        create_topic: false,
        ..kafka.config()
    })
    .await
    .unwrap();
    let missing = KafkaBroker::connect(KafkaBrokerConfig {
        topic: "nobody-created-this".into(),
        create_topic: false,
        ..kafka.config()
    })
    .await;
    assert!(missing.unwrap_err().to_string().contains("does not exist"));

    publish(&broker, &event("a", Target::broadcast(), 999)).await;
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();
    for i in 0..30 {
        let tenant = ["a", "b", "c"][i as usize % 3];
        publish(&broker, &event(tenant, Target::user("alice"), i)).await;
    }

    let seen = read_per_tenant(&mut all, 30).await;
    assert_eq!(
        seen["a"],
        (0..30).step_by(3).collect::<Vec<_>>(),
        "999 predates the subscription"
    );
    assert_eq!(seen["b"], (1..30).step_by(3).collect::<Vec<_>>());
    assert_eq!(seen["c"], (2..30).step_by(3).collect::<Vec<_>>());
    nothing_within(&mut all, Duration::from_millis(500)).await;
}

#[tokio::test]
async fn a_batch_keeps_each_tenants_order() {
    let kafka = Kafka::start().await;
    let broker = kafka.broker().await;
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();
    let tenants = ["t0", "t1", "t2", "t3", "t4"];
    let batch: Vec<_> = (0..1500)
        .map(|i| {
            let target = match i % 3 {
                0 => Target::user("alice"),
                1 => Target::users(["bob", "carol"]),
                _ => Target::broadcast(),
            };
            event(tenants[i as usize % 5], target, i)
        })
        .collect();
    broker.publish_batch(&batch).await.unwrap();

    let seen = read_per_tenant(&mut all, 1500).await;
    for (index, tenant) in tenants.iter().enumerate() {
        let expected: Vec<u64> = (index as u64..1500).step_by(5).collect();
        assert_eq!(seen[*tenant], expected, "{tenant}");
    }
}

#[tokio::test]
async fn patterns_read_only_their_tenants_partition_and_filter() {
    let kafka = Kafka::start().await;
    let broker = kafka.broker().await;
    let mut tenant_a = broker
        .subscribe(&RoutingPattern::Tenant(TenantId::new("a")))
        .await
        .unwrap();
    let mut alice = broker
        .subscribe(&RoutingPattern::Key(RoutingKey::user(
            TenantId::new("a"),
            UserId::new("alice"),
        )))
        .await
        .unwrap();

    publish(&broker, &event("a", Target::user("alice"), 1)).await;
    publish(&broker, &event("a", Target::user("bob"), 2)).await;
    publish(&broker, &event("b", Target::user("alice"), 3)).await;
    publish(&broker, &event("a", Target::broadcast(), 4)).await;

    assert_eq!(n(&next_item(&mut tenant_a).await.unwrap()), 1);
    assert_eq!(n(&next_item(&mut tenant_a).await.unwrap()), 2);
    assert_eq!(n(&next_item(&mut tenant_a).await.unwrap()), 4);
    assert_eq!(n(&next_item(&mut alice).await.unwrap()), 1);
    nothing_within(&mut tenant_a, Duration::from_millis(500)).await;
    nothing_within(&mut alice, Duration::from_millis(100)).await;
}

/// Concurrent single publishes share requests; none may get lost or fail
/// on the way (rskafka's own batcher dropped a few under load).
#[tokio::test]
async fn concurrent_publishes_all_land() {
    let kafka = Kafka::start().await;
    let broker = kafka.broker().await;
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();
    futures_util::future::join_all((0..2000).map(|i| {
        let broker = broker.clone();
        async move { publish(&broker, &event("t", Target::broadcast(), i)).await }
    }))
    .await;
    let mut received = Vec::with_capacity(2000);
    for _ in 0..2000 {
        received.push(n(&next_item(&mut all).await.unwrap()));
    }
    received.sort_unstable();
    assert_eq!(received, (0..2000).collect::<Vec<_>>());
}

/// Kafka answers a connection's requests one at a time. If all partitions
/// (and the producer) shared one connection, a fetch waiting for data on a
/// quiet partition would hold up everything queued behind it.
#[tokio::test]
async fn waiting_fetches_on_quiet_partitions_delay_nothing_else() {
    let kafka = Kafka::start().await;
    let broker = KafkaBroker::connect(KafkaBrokerConfig {
        fetch_max_wait: Duration::from_secs(3),
        ..kafka.config()
    })
    .await
    .unwrap();
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();
    // Every partition now has a fetch waiting up to 3 s.
    tokio::time::sleep(Duration::from_millis(500)).await;
    for i in 0..5 {
        let sent = std::time::Instant::now();
        publish(&broker, &event("t", Target::broadcast(), i)).await;
        assert_eq!(n(&next_item(&mut all).await.unwrap()), u64::from(i));
        assert!(
            sent.elapsed() < Duration::from_millis(500),
            "event {i} took {:?}",
            sent.elapsed()
        );
    }
}

#[tokio::test]
async fn a_consumer_outage_delays_events_but_loses_none() {
    let kafka = Kafka::start().await;
    let publisher = kafka.broker().await;
    let consumer = kafka
        .proxied_broker(KafkaBrokerConfig {
            request_timeout: Duration::from_secs(3),
            ..kafka.config()
        })
        .await;
    let mut all = consumer.subscribe(&RoutingPattern::All).await.unwrap();

    kafka.proxy.set_down(true);
    for i in 0..20 {
        publish(
            &publisher,
            &event(["a", "b"][i as usize % 2], Target::broadcast(), i),
        )
        .await;
    }
    // Proves the consumer really goes through the proxy.
    nothing_within(&mut all, Duration::from_secs(2)).await;
    kafka.proxy.set_down(false);

    // All of them, in order per tenant, and no gap reported: Kafka kept them.
    let seen = timeout(Duration::from_secs(30), read_per_tenant(&mut all, 20))
        .await
        .expect("never caught up");
    assert_eq!(seen["a"], (0..20).step_by(2).collect::<Vec<_>>());
    assert_eq!(seen["b"], (1..20).step_by(2).collect::<Vec<_>>());
}

#[tokio::test]
async fn falling_behind_retention_is_reported_as_lagged() {
    let kafka = Kafka::start().await;
    let publisher = kafka.broker().await;
    // Room for two events, and one record per fetch: the consumer stalls
    // holding the third while the test deletes what it hasn't read.
    let consumer = KafkaBroker::connect(KafkaBrokerConfig {
        buffer_capacity: 2,
        fetch_max_bytes: 2,
        ..kafka.config()
    })
    .await
    .unwrap();
    let mut all = consumer.subscribe(&RoutingPattern::All).await.unwrap();
    for i in 0..20 {
        publish(&publisher, &event("t", Target::broadcast(), i)).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;

    // As retention would: records before offset 15 are gone.
    let partition = publisher.partition_for(&TenantId::new("t"));
    let client = rskafka::client::ClientBuilder::new(vec![kafka.direct.to_string()])
        .build()
        .await
        .unwrap();
    client
        .partition_client(
            "notifykit-events",
            i32::try_from(partition).unwrap(),
            rskafka::client::partition::UnknownTopicHandling::Error,
        )
        .await
        .unwrap()
        .delete_records(15, 5_000)
        .await
        .unwrap();

    for expected in 0..3 {
        assert_eq!(n(&next_item(&mut all).await.unwrap()), expected);
    }
    assert!(matches!(
        next_item(&mut all).await,
        Err(BrokerError::Lagged { skipped: 12 })
    ));
    for expected in 15..20 {
        assert_eq!(n(&next_item(&mut all).await.unwrap()), expected);
    }
}

#[tokio::test]
async fn connect_fails_fast_when_kafka_is_unreachable() {
    let config = KafkaBrokerConfig {
        brokers: "127.0.0.1:1".into(),
        request_timeout: Duration::from_millis(500),
        ..KafkaBrokerConfig::default()
    };
    let started = std::time::Instant::now();
    let result = timeout(Duration::from_secs(30), KafkaBroker::connect(config))
        .await
        .expect("connect should give up, not hang");
    assert!(result.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "took {:?}",
        started.elapsed()
    );
}

// --------------------------------------------------------------- engine ----

fn notification(target: Target, mode: DeliveryMode, n: u32) -> Notification {
    Notification::builder()
        .tenant("t")
        .target(target)
        .event_type("TEST")
        .delivery_mode(mode)
        .payload(json!({ "n": n }))
        .build()
        .unwrap()
}

async fn next_event(connection: &mut Connection) -> Arc<NotificationEvent> {
    timeout(WAIT, connection.next())
        .await
        .expect("timed out waiting for an event")
        .unwrap()
        .expect("connection closed")
}

/// Ephemeral only: each node has its own in-memory store.
#[tokio::test]
async fn routes_between_nodes() {
    let kafka = Kafka::start().await;
    let node = || async {
        NotifyKit::builder()
            .broker(kafka.broker().await)
            .storage(MemoryStore::default())
            .build()
            .await
            .unwrap()
    };
    let (node_a, node_b) = (node().await, node().await);
    let mut alice_on_a = node_a
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();
    let mut bob_on_b = node_b
        .connect(Recipient::new("t", "bob"), None)
        .await
        .unwrap();

    node_b
        .send(notification(
            Target::user("alice"),
            DeliveryMode::Ephemeral,
            1,
        ))
        .await
        .unwrap();
    assert_eq!(n(&next_event(&mut alice_on_a).await), 1);
    node_a
        .send(notification(
            Target::user("bob"),
            DeliveryMode::Ephemeral,
            2,
        ))
        .await
        .unwrap();
    assert_eq!(n(&next_event(&mut bob_on_b).await), 2);
    node_a
        .send(notification(
            Target::broadcast(),
            DeliveryMode::Ephemeral,
            3,
        ))
        .await
        .unwrap();
    assert_eq!(n(&next_event(&mut alice_on_a).await), 3);
    assert_eq!(n(&next_event(&mut bob_on_b).await), 3);
}

// ---------------------------------------------------------------- contract

/// Nodes whose every connection goes through the proxy, so it can cut
/// them off.
struct Cluster(Kafka);

#[notifykit_testkit::async_trait]
impl notifykit_testkit::BrokerCluster for Cluster {
    type Broker = KafkaBroker;

    async fn node(&self) -> KafkaBroker {
        self.0.proxied_broker(self.0.config()).await
    }

    async fn interrupt(&self) -> bool {
        self.0.proxy.set_down(true);
        tokio::time::sleep(Duration::from_millis(500)).await;
        self.0.proxy.set_down(false);
        true
    }
}

notifykit_testkit::broker_contract_tests!(Cluster(Kafka::start().await));
