//! Integration tests against a real Redis started with Testcontainers.
//! Requires a running Docker daemon.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use futures_util::StreamExt;
use notifykit_broker_redis::{RedisBroker, RedisBrokerConfig};
use notifykit_core::{
    BrokerError, Connection, EventBroker, EventStream, NotifyKit, RoutingKey, RoutingPattern,
};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::{
    DeliveryMode, EventType, Notification, NotificationEvent, NotificationId, Recipient, Target,
    TenantId,
};
use serde_json::{json, value::RawValue};
use testcontainers::{
    ContainerAsync, GenericImage,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);

struct Redis {
    url: String,
    _container: ContainerAsync<GenericImage>,
}

impl Redis {
    async fn start() -> Self {
        let container = GenericImage::new("redis", "7-alpine")
            .with_exposed_port(6379.tcp())
            .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
            .start()
            .await
            .expect("failed to start Redis (is Docker running?)");
        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(6379).await.unwrap();
        let url = format!("redis://{host}:{port}");
        // The log line can precede the host port forward (Colima, Docker
        // Desktop): wait until a PING actually comes back.
        let client = redis::Client::open(url.as_str()).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            let pong: Result<redis::RedisResult<String>, _> =
                timeout(Duration::from_secs(1), async {
                    let mut connection = client.get_multiplexed_async_connection().await?;
                    redis::cmd("PING").query_async(&mut connection).await
                })
                .await;
            if matches!(pong, Ok(Ok(_))) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "Redis never became reachable"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Self {
            url,
            _container: container,
        }
    }

    fn config(&self) -> RedisBrokerConfig {
        RedisBrokerConfig {
            url: self.url.clone(),
            reconnect_min: Duration::from_millis(20),
            reconnect_max: Duration::from_millis(200),
            ..RedisBrokerConfig::default()
        }
    }

    async fn broker(&self) -> RedisBroker {
        RedisBroker::connect(self.config()).await.unwrap()
    }

    async fn node(&self) -> NotifyKit {
        NotifyKit::builder()
            .broker(self.broker().await)
            .storage(MemoryStore::default())
            .build()
            .await
            .unwrap()
    }

    async fn command(&self, cmd: &mut redis::Cmd) -> redis::Value {
        let client = redis::Client::open(self.url.as_str()).unwrap();
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        cmd.query_async(&mut connection).await.unwrap()
    }

    /// Drops every Pub/Sub connection, as a Redis restart or failover would.
    async fn kill_subscribers(&self) {
        self.command(redis::cmd("CLIENT").arg("KILL").arg("TYPE").arg("pubsub"))
            .await;
    }
}

fn event(tenant: &str, target: Target, n: u32) -> Arc<NotificationEvent> {
    Arc::new(NotificationEvent::new(
        NotificationId::new(),
        TenantId::new(tenant),
        target,
        EventType::new("TEST"),
        Utc::now(),
        RawValue::from_string(format!(r#"{{"n":{n}}}"#)).unwrap(),
    ))
}

async fn publish(broker: &RedisBroker, event: &Arc<NotificationEvent>) {
    broker
        .publish(&RoutingKey::for_event(event), Arc::clone(event))
        .await
        .unwrap();
}

async fn next_item(stream: &mut EventStream) -> Result<Arc<NotificationEvent>, BrokerError> {
    timeout(WAIT, stream.next())
        .await
        .expect("timed out waiting for the broker")
        .expect("subscription ended")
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

#[tokio::test]
async fn skips_messages_it_cannot_decode() {
    let redis = Redis::start().await;
    let broker = redis.broker().await;
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();

    redis
        .command(redis::cmd("PUBLISH").arg("notifykit:t:a").arg("not json"))
        .await;
    redis
        .command(
            redis::cmd("PUBLISH")
                .arg("notifykit:t:a")
                .arg(r#"{"v":99,"event":{}}"#),
        )
        .await;
    publish(&broker, &event("a", Target::broadcast(), 7)).await;

    assert_eq!(n(&next_item(&mut all).await.unwrap()), 7);
}

#[tokio::test]
async fn reports_interruption_and_resubscribes() {
    let redis = Redis::start().await;
    let broker = redis.broker().await;
    let mut all = broker.subscribe(&RoutingPattern::All).await.unwrap();

    redis.kill_subscribers().await;
    assert!(matches!(
        next_item(&mut all).await,
        Err(BrokerError::Interrupted)
    ));

    publish(&broker, &event("a", Target::broadcast(), 1)).await;
    assert_eq!(n(&next_item(&mut all).await.unwrap()), 1);
}

/// Ephemeral only: each node here has its own in-memory store, and cursors
/// from different stores are not comparable, so durable delivery across nodes
/// needs a shared store. Durable delivery through Redis on one node is covered
/// by `connections_recover_durable_events_lost_while_resubscribing`.
#[tokio::test]
async fn routes_between_nodes() {
    let redis = Redis::start().await;
    let node_a = redis.node().await;
    let node_b = redis.node().await;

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

#[tokio::test]
async fn connections_recover_durable_events_lost_while_resubscribing() {
    let redis = Redis::start().await;
    let node = redis.node().await;
    let mut connection = node.connect(Recipient::new("t", "u"), None).await.unwrap();

    // Published while the subscription is down: Redis drops it, the store has it.
    redis.kill_subscribers().await;
    node.send(notification(Target::user("u"), DeliveryMode::Durable, 1))
        .await
        .unwrap();

    assert_eq!(n(&next_event(&mut connection).await), 1);
    timeout(WAIT, async {
        while node.stats().resyncs_total == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the engine never resynced");

    // Same connection keeps working, with no duplicate of event 1.
    node.send(notification(Target::user("u"), DeliveryMode::Durable, 2))
        .await
        .unwrap();
    assert_eq!(n(&next_event(&mut connection).await), 2);
}

#[tokio::test]
async fn connect_fails_fast_when_redis_is_unreachable() {
    let config = RedisBrokerConfig {
        url: "redis://127.0.0.1:1".into(),
        command_timeout: Duration::from_millis(200),
        ..RedisBrokerConfig::default()
    };
    let started = std::time::Instant::now();
    let result = timeout(Duration::from_secs(30), RedisBroker::connect(config))
        .await
        .expect("connect should give up, not hang");
    assert!(result.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "took {:?}",
        started.elapsed()
    );
}

// ------------------------------------------------------ targeted routing ----

async fn nothing_within(stream: &mut EventStream, wait: Duration) {
    if let Ok(item) = timeout(wait, stream.next()).await {
        panic!("expected nothing, got {:?}", item.map(|r| r.map(|e| n(&e))));
    }
}

#[tokio::test]
async fn a_batch_spanning_several_pipelines_arrives_whole_and_in_order() {
    let redis = Redis::start().await;
    let broker = redis.broker().await;
    let mut stream = broker.subscribe(&RoutingPattern::All).await.unwrap();
    let total = notifykit_broker_redis::PUBLISH_PIPELINE * 2 + 100;
    let batch: Vec<_> = (0..total)
        .map(|i| {
            let target = match i % 3 {
                0 => Target::user("alice"),
                1 => Target::users(["bob", "carol"]),
                _ => Target::broadcast(),
            };
            event("t", target, u32::try_from(i).unwrap())
        })
        .collect();

    let publishing = tokio::spawn({
        let broker = broker.clone();
        async move { broker.publish_batch(&batch).await }
    });
    for expected in 0..total {
        assert_eq!(n(&next_item(&mut stream).await.unwrap()), expected as u64);
    }
    publishing.await.unwrap().unwrap();
    nothing_within(&mut stream, Duration::from_millis(300)).await;
}

#[tokio::test]
async fn targeted_subscriptions_receive_only_watched_keys() {
    let redis = Redis::start().await;
    let broker = redis.broker().await;
    assert!(broker.supports_watch(), "targeted routing is the default");
    let mut stream = broker.subscribe(&RoutingPattern::Watched).await.unwrap();
    let alice = RoutingKey::user(TenantId::new("t"), notifykit_types::UserId::new("alice"));
    let tenant = RoutingKey::tenant(TenantId::new("t"));

    publish(&broker, &event("t", Target::user("alice"), 1)).await;
    nothing_within(&mut stream, Duration::from_millis(300)).await;

    broker.watch(std::slice::from_ref(&alice)).await.unwrap();
    publish(&broker, &event("t", Target::user("alice"), 2)).await;
    publish(&broker, &event("t", Target::user("bob"), 3)).await;
    publish(&broker, &event("t", Target::broadcast(), 4)).await;
    assert_eq!(n(&next_item(&mut stream).await.unwrap()), 2);
    nothing_within(&mut stream, Duration::from_millis(300)).await;

    broker.watch(&[tenant]).await.unwrap();
    publish(&broker, &event("t", Target::broadcast(), 5)).await;
    assert_eq!(n(&next_item(&mut stream).await.unwrap()), 5);

    broker.unwatch(&[alice]).await.unwrap();
    publish(&broker, &event("t", Target::user("alice"), 6)).await;
    nothing_within(&mut stream, Duration::from_millis(300)).await;
}

#[tokio::test]
async fn watched_channels_are_restored_after_a_reconnect() {
    let redis = Redis::start().await;
    let broker = redis.broker().await;
    let mut stream = broker.subscribe(&RoutingPattern::Watched).await.unwrap();
    broker
        .watch(&[RoutingKey::user(
            TenantId::new("t"),
            notifykit_types::UserId::new("alice"),
        )])
        .await
        .unwrap();

    redis.kill_subscribers().await;
    assert!(matches!(
        next_item(&mut stream).await,
        Err(BrokerError::Interrupted)
    ));
    publish(&broker, &event("t", Target::user("alice"), 1)).await;
    assert_eq!(n(&next_item(&mut stream).await.unwrap()), 1);
}

#[tokio::test]
async fn watching_during_an_outage_returns_and_is_covered_by_the_gap() {
    let redis = Redis::start().await;
    let broker = redis.broker().await;
    let mut stream = broker.subscribe(&RoutingPattern::Watched).await.unwrap();
    // Redis only treats a connection as Pub/Sub (and `CLIENT KILL TYPE
    // pubsub` only hits it) once it has a subscription.
    broker
        .watch(&[RoutingKey::user(
            TenantId::new("t"),
            notifykit_types::UserId::new("alice"),
        )])
        .await
        .unwrap();

    redis.kill_subscribers().await;
    timeout(
        Duration::from_secs(2),
        broker.watch(&[RoutingKey::user(
            TenantId::new("t"),
            notifykit_types::UserId::new("bob"),
        )]),
    )
    .await
    .expect("watch must not hang while Redis is away")
    .unwrap();
    assert!(matches!(
        next_item(&mut stream).await,
        Err(BrokerError::Interrupted)
    ));
    publish(&broker, &event("t", Target::user("bob"), 1)).await;
    assert_eq!(n(&next_item(&mut stream).await.unwrap()), 1);
}

// ---------------------------------------------------------------- contract

/// Nodes with their own connections to one Redis.
struct Cluster {
    redis: Redis,
    routing: notifykit_broker_redis::Routing,
}

#[notifykit_testkit::async_trait]
impl notifykit_testkit::BrokerCluster for Cluster {
    type Broker = RedisBroker;

    async fn node(&self) -> RedisBroker {
        RedisBroker::connect(RedisBrokerConfig {
            routing: self.routing,
            ..self.redis.config()
        })
        .await
        .unwrap()
    }

    async fn interrupt(&self) -> bool {
        self.redis.kill_subscribers().await;
        true
    }
}

notifykit_testkit::broker_contract_tests!(
    targeted_contract,
    Cluster {
        redis: Redis::start().await,
        routing: notifykit_broker_redis::Routing::Targeted,
    }
);
notifykit_testkit::broker_contract_tests!(
    broadcast_contract,
    Cluster {
        redis: Redis::start().await,
        routing: notifykit_broker_redis::Routing::Broadcast,
    }
);
