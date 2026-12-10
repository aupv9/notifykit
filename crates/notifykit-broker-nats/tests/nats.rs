//! Integration tests against a real NATS server started with Testcontainers.
//! Requires a running Docker daemon. Outages are simulated with a TCP proxy
//! that can cut connections and refuse new ones.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::Utc;
use futures_util::StreamExt;
use notifykit_broker_nats::{NatsBroker, NatsBrokerConfig, Routing};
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
    ContainerAsync, GenericImage,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::AbortHandle,
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(5);

struct Nats {
    addr: SocketAddr,
    _container: ContainerAsync<GenericImage>,
}

impl Nats {
    async fn start() -> Self {
        let container = GenericImage::new("nats", "2.11-alpine")
            .with_exposed_port(4222.tcp())
            .with_wait_for(WaitFor::message_on_stderr("Server is ready"))
            .start()
            .await
            .expect("failed to start NATS (is Docker running?)");
        let port = container.get_host_port_ipv4(4222).await.unwrap();
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        // The log line can precede the host port forward (Colima, Docker
        // Desktop): wait until the server's INFO actually comes through.
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Ok(Ok(mut socket)) =
                timeout(Duration::from_secs(1), TcpStream::connect(addr)).await
            {
                let mut first = [0_u8; 4];
                if let Ok(Ok(_)) = timeout(
                    Duration::from_secs(1),
                    tokio::io::AsyncReadExt::read_exact(&mut socket, &mut first),
                )
                .await
                    && &first == b"INFO"
                {
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "NATS never became reachable"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Self {
            addr,
            _container: container,
        }
    }

    fn config(&self, addr: SocketAddr) -> NatsBrokerConfig {
        NatsBrokerConfig {
            url: format!("nats://{addr}"),
            ..NatsBrokerConfig::default()
        }
    }

    async fn broker(&self) -> NatsBroker {
        NatsBroker::connect(self.config(self.addr)).await.unwrap()
    }

    async fn node(&self, routing: Routing) -> NotifyKit {
        let broker = NatsBroker::connect(NatsBrokerConfig {
            routing,
            ..self.config(self.addr)
        })
        .await
        .unwrap();
        NotifyKit::builder()
            .broker(broker)
            .storage(MemoryStore::default())
            .build()
            .await
            .unwrap()
    }
}

/// A TCP proxy that can cut every connection through it and refuse new
/// ones, as a server restart or a network partition would.
struct Proxy {
    addr: SocketAddr,
    connections: Arc<Mutex<Vec<AbortHandle>>>,
    down: Arc<AtomicBool>,
}

impl Proxy {
    async fn start(upstream: SocketAddr) -> Self {
        Self::with_latency(upstream, Duration::ZERO).await
    }

    /// Delays what the client sends by `latency`, so the server sees the
    /// client's commands that much later than another connection's.
    async fn with_latency(upstream: SocketAddr, latency: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections = Arc::new(Mutex::new(Vec::new()));
        let down = Arc::new(AtomicBool::new(false));
        let (list, refuse) = (Arc::clone(&connections), Arc::clone(&down));
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                if refuse.load(Ordering::SeqCst) {
                    continue; // dropped: closed at once
                }
                let handle = tokio::spawn(async move {
                    let Ok(server) = TcpStream::connect(upstream).await else {
                        return;
                    };
                    let (mut from_client, mut to_client) = client.into_split();
                    let (mut from_server, mut to_server) = server.into_split();
                    let upstream = async move {
                        use tokio::io::{AsyncReadExt, AsyncWriteExt};
                        let mut buffer = vec![0_u8; 64 * 1024];
                        while let Ok(read @ 1..) = from_client.read(&mut buffer).await {
                            tokio::time::sleep(latency).await;
                            if to_server.write_all(&buffer[..read]).await.is_err() {
                                break;
                            }
                        }
                    };
                    let downstream = tokio::io::copy(&mut from_server, &mut to_client);
                    tokio::select! {
                        () = upstream => {}
                        _ = downstream => {}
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

    fn cut(&self) {
        for connection in self.connections.lock().unwrap().drain(..) {
            connection.abort();
        }
    }

    fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
        if down {
            self.cut();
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

async fn publish(broker: &NatsBroker, event: &Arc<NotificationEvent>) {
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

fn user_key(tenant: &str, user: &str) -> RoutingKey {
    RoutingKey::user(TenantId::new(tenant), UserId::new(user))
}

#[tokio::test]
async fn skips_messages_it_cannot_decode() {
    let nats = Nats::start().await;
    let broker = nats.broker().await;
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();

    let raw = async_nats::connect(format!("nats://{}", nats.addr))
        .await
        .unwrap();
    let subject = broker.subject_for(&RoutingKey::tenant(TenantId::new("a")));
    raw.publish(subject.clone(), "not json".into())
        .await
        .unwrap();
    raw.publish(subject, r#"{"v":99,"event":{}}"#.into())
        .await
        .unwrap();
    raw.flush().await.unwrap();
    publish(&broker, &event("a", Target::broadcast(), 1)).await;

    assert_eq!(n(&next_item(&mut all).await.unwrap()), 1);
}

#[tokio::test]
async fn a_batch_arrives_whole_and_in_order() {
    let nats = Nats::start().await;
    let broker = nats.broker().await;
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();
    let batch: Vec<_> = (0..1500)
        .map(|i| {
            let target = match i % 3 {
                0 => Target::user("alice"),
                1 => Target::users(["bob", "carol"]),
                _ => Target::broadcast(),
            };
            event(if i % 2 == 0 { "a" } else { "b" }, target, i)
        })
        .collect();

    // Confirmed by a round trip: everything is routed when this returns.
    broker.publish_batch(&batch).await.unwrap();
    for expected in 0..1500 {
        assert_eq!(n(&next_item(&mut all).await.unwrap()), expected);
    }
}

#[tokio::test]
async fn a_slow_dispatcher_gets_a_lagged_marker_and_then_new_events() {
    let nats = Nats::start().await;
    let broker = NatsBroker::connect(NatsBrokerConfig {
        buffer_capacity: 4,
        ..nats.config(nats.addr)
    })
    .await
    .unwrap();
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();

    // Nobody reads while 50 arrive: 4 fit, 46 are dropped and owed.
    let burst: Vec<_> = (0..50)
        .map(|i| event("a", Target::broadcast(), i))
        .collect();
    broker.publish_batch(&burst).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    for expected in 0..4 {
        assert_eq!(n(&next_item(&mut all).await.unwrap()), expected);
    }
    assert!(matches!(
        next_item(&mut all).await,
        Err(BrokerError::Lagged { skipped: 46 })
    ));
    publish(&broker, &event("a", Target::broadcast(), 100)).await;
    assert_eq!(n(&next_item(&mut all).await.unwrap()), 100);
}

#[tokio::test]
async fn reports_an_interruption_after_resubscribing() {
    let nats = Nats::start().await;
    let proxy = Proxy::start(nats.addr).await;
    let broker = NatsBroker::connect(nats.config(proxy.addr)).await.unwrap();
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();

    proxy.cut();
    assert!(matches!(
        timeout(Duration::from_secs(10), all.next()).await.unwrap(),
        Some(Err(BrokerError::Interrupted))
    ));
    // The gap is reported only once the subscription is back.
    publish(&broker, &event("a", Target::broadcast(), 1)).await;
    assert_eq!(n(&next_item(&mut all).await.unwrap()), 1);
}

#[tokio::test]
async fn connect_fails_fast_when_nats_is_unreachable() {
    let config = NatsBrokerConfig {
        url: "nats://127.0.0.1:1".into(),
        request_timeout: Duration::from_millis(200),
        ..NatsBrokerConfig::default()
    };
    let started = std::time::Instant::now();
    let result = timeout(Duration::from_secs(30), NatsBroker::connect(config))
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

/// Ephemeral only: each node has its own in-memory store (see the Redis
/// tests for why durable delivery across nodes needs a shared store).
#[tokio::test]
async fn routes_between_nodes_broadcast_and_targeted() {
    let nats = Nats::start().await;
    for routing in [Routing::Broadcast, Routing::Targeted] {
        let node_a = nats.node(routing).await;
        let node_b = nats.node(routing).await;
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
        assert_eq!(n(&next_event(&mut alice_on_a).await), 1, "{routing:?}");
        node_a
            .send(notification(
                Target::user("bob"),
                DeliveryMode::Ephemeral,
                2,
            ))
            .await
            .unwrap();
        assert_eq!(n(&next_event(&mut bob_on_b).await), 2, "{routing:?}");
        node_a
            .send(notification(
                Target::broadcast(),
                DeliveryMode::Ephemeral,
                3,
            ))
            .await
            .unwrap();
        assert_eq!(n(&next_event(&mut alice_on_a).await), 3, "{routing:?}");
        assert_eq!(n(&next_event(&mut bob_on_b).await), 3, "{routing:?}");
        node_a.shutdown().await;
        node_b.shutdown().await;
    }
}

#[tokio::test]
async fn connections_recover_durable_events_lost_in_an_outage() {
    let nats = Nats::start().await;
    let proxy = Proxy::start(nats.addr).await;
    let broker = NatsBroker::connect(NatsBrokerConfig {
        routing: Routing::Targeted,
        ..nats.config(proxy.addr)
    })
    .await
    .unwrap();
    let node = NotifyKit::builder()
        .broker(broker)
        .storage(MemoryStore::default())
        .build()
        .await
        .unwrap();
    let mut connection = node.connect(Recipient::new("t", "u"), None).await.unwrap();

    // Stored while NATS is unreachable; the publish itself fails.
    proxy.set_down(true);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _ = node
        .send(notification(Target::user("u"), DeliveryMode::Durable, 1))
        .await;
    proxy.set_down(false);

    let got = timeout(Duration::from_secs(15), connection.next())
        .await
        .expect("never recovered")
        .unwrap()
        .unwrap();
    assert_eq!(n(&got), 1);
    assert!(node.stats().resyncs_total > 0, "recovered by a resync");

    node.send(notification(Target::user("u"), DeliveryMode::Durable, 2))
        .await
        .unwrap();
    assert_eq!(
        n(&next_event(&mut connection).await),
        2,
        "no duplicate of 1"
    );
}

// ------------------------------------------------------ targeted routing ----

#[tokio::test]
async fn targeted_subscriptions_receive_only_watched_keys() {
    let nats = Nats::start().await;
    // The subscriber's commands reach the server 200 ms late; `watch` must
    // still be effective when it returns.
    let slow = Proxy::with_latency(nats.addr, Duration::from_millis(200)).await;
    let broker = NatsBroker::connect(NatsBrokerConfig {
        routing: Routing::Targeted,
        ..nats.config(slow.addr)
    })
    .await
    .unwrap();
    assert!(broker.supports_watch());
    let mut stream = broker.subscribe(&RoutingPattern::Watched).await.unwrap();
    // Another connection publishes, as the relay on another node would: NATS
    // orders commands per connection only, so this is what `watch` must
    // have confirmed with the server before returning.
    let publisher = nats.broker().await;
    let alice = user_key("t", "alice");
    let tenant = RoutingKey::tenant(TenantId::new("t"));

    publish(&publisher, &event("t", Target::user("alice"), 1)).await;
    nothing_within(&mut stream, Duration::from_millis(300)).await;

    broker.watch(std::slice::from_ref(&alice)).await.unwrap();
    // Effective on return: no wait needed before publishing.
    publish(&publisher, &event("t", Target::user("alice"), 2)).await;
    // Same tenant subject, but not watched keys: filtered out.
    publish(&publisher, &event("t", Target::user("bob"), 3)).await;
    publish(&publisher, &event("t", Target::broadcast(), 4)).await;
    publish(&publisher, &event("other", Target::user("alice"), 5)).await;
    assert_eq!(n(&next_item(&mut stream).await.unwrap()), 2);
    nothing_within(&mut stream, Duration::from_millis(300)).await;

    broker.watch(std::slice::from_ref(&tenant)).await.unwrap();
    publish(&publisher, &event("t", Target::broadcast(), 6)).await;
    assert_eq!(n(&next_item(&mut stream).await.unwrap()), 6);

    // The tenant subject stays while the tenant key needs it.
    broker.unwatch(std::slice::from_ref(&alice)).await.unwrap();
    publish(&publisher, &event("t", Target::user("alice"), 7)).await;
    publish(&publisher, &event("t", Target::broadcast(), 8)).await;
    assert_eq!(n(&next_item(&mut stream).await.unwrap()), 8);

    broker.unwatch(&[tenant]).await.unwrap();
    publish(&publisher, &event("t", Target::broadcast(), 9)).await;
    nothing_within(&mut stream, Duration::from_millis(300)).await;
}

#[tokio::test]
async fn watching_during_an_outage_returns_and_is_covered_by_the_gap() {
    let nats = Nats::start().await;
    let proxy = Proxy::start(nats.addr).await;
    let broker = NatsBroker::connect(NatsBrokerConfig {
        routing: Routing::Targeted,
        ..nats.config(proxy.addr)
    })
    .await
    .unwrap();
    let mut stream = broker.subscribe(&RoutingPattern::Watched).await.unwrap();
    broker.watch(&[user_key("t", "alice")]).await.unwrap();

    proxy.set_down(true);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let watching = timeout(
        Duration::from_secs(2),
        broker.watch(&[user_key("t", "bob")]),
    )
    .await
    .expect("watch must not wait for the connection");
    assert!(watching.is_ok());

    proxy.set_down(false);
    assert!(matches!(
        timeout(Duration::from_secs(15), stream.next())
            .await
            .unwrap(),
        Some(Err(BrokerError::Interrupted))
    ));
    publish(&broker, &event("t", Target::user("bob"), 1)).await;
    assert_eq!(n(&next_item(&mut stream).await.unwrap()), 1);
}

// ---------------------------------------------------------------- contract

/// Nodes connected to one NATS through a proxy that can cut them off.
struct Cluster {
    nats: Nats,
    proxy: Proxy,
    routing: Routing,
}

impl Cluster {
    async fn start(routing: Routing) -> Self {
        let nats = Nats::start().await;
        let proxy = Proxy::start(nats.addr).await;
        Self {
            nats,
            proxy,
            routing,
        }
    }
}

#[notifykit_testkit::async_trait]
impl notifykit_testkit::BrokerCluster for Cluster {
    type Broker = NatsBroker;

    async fn node(&self) -> NatsBroker {
        NatsBroker::connect(NatsBrokerConfig {
            routing: self.routing,
            ..self.nats.config(self.proxy.addr)
        })
        .await
        .unwrap()
    }

    async fn interrupt(&self) -> bool {
        self.proxy.cut();
        true
    }
}

notifykit_testkit::broker_contract_tests!(
    broadcast_contract,
    Cluster::start(Routing::Broadcast).await
);
notifykit_testkit::broker_contract_tests!(
    targeted_contract,
    Cluster::start(Routing::Targeted).await
);
