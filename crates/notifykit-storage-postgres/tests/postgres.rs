//! Integration tests against real PostgreSQL (and Redis for the multi-node
//! tests), started with Testcontainers. Require a running Docker daemon.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::Utc;
use futures_util::{StreamExt, future::join_all};
use notifykit_broker_memory::MemoryBroker;
use notifykit_broker_redis::{RedisBroker, RedisBrokerConfig};
use notifykit_core::{
    BrokerError, Connection, EventBroker, EventStream, InboxQuery, NotificationStore, NotifyKit,
    PersistOutcome, PreparedNotification, RelayStatus, RoutingKey, RoutingPattern, SendError,
    async_trait,
};
use notifykit_storage_postgres::{PostgresConfig, PostgresStore};
use notifykit_types::{
    Cursor, EventType, Notification, NotificationEvent, NotificationId, Recipient, Target, TenantId,
};
use serde_json::{json, value::RawValue};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(10);

struct Postgres {
    url: String,
    _container: ContainerAsync<GenericImage>,
}

impl Postgres {
    async fn start() -> Self {
        let container = GenericImage::new("postgres", "16-alpine")
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept connections",
            ))
            .with_env_var("POSTGRES_PASSWORD", "postgres")
            .start()
            .await
            .expect("failed to start PostgreSQL (is Docker running?)");
        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        Self {
            url: format!("postgres://postgres:postgres@{host}:{port}/postgres"),
            _container: container,
        }
    }

    fn config(&self) -> PostgresConfig {
        PostgresConfig {
            url: self.url.clone(),
            relay_poll_interval: Duration::from_millis(200),
            relay_retry_interval: Duration::from_millis(100),
            ..PostgresConfig::default()
        }
    }

    /// The image's init script runs a temporary server first, so the real
    /// one may need a moment after the log line we waited for.
    async fn store_with(&self, config: PostgresConfig) -> PostgresStore {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match PostgresStore::connect(config.clone()).await {
                Ok(store) => return store,
                Err(err) if Instant::now() < deadline => {
                    let _ = err;
                    sleep(Duration::from_millis(200)).await;
                }
                Err(err) => panic!("PostgreSQL never became ready: {err}"),
            }
        }
    }

    async fn store(&self) -> PostgresStore {
        self.store_with(self.config()).await
    }
}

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
        Self {
            url: format!("redis://{host}:{port}"),
            _container: container,
        }
    }
}

/// On a busy Docker host the mapped port may still refuse connections for a
/// moment after Redis logs that it is ready.
async fn redis_broker(redis: &Redis) -> RedisBroker {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let connected = RedisBroker::connect(RedisBrokerConfig {
            url: redis.url.clone(),
            ..RedisBrokerConfig::default()
        })
        .await;
        match connected {
            Ok(broker) => return broker,
            Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(200)).await,
            Err(err) => panic!("Redis never became reachable: {err}"),
        }
    }
}

async fn node(postgres: &Postgres, redis: &Redis) -> NotifyKit {
    node_with(postgres, redis_broker(redis).await).await
}

async fn node_with(postgres: &Postgres, broker: impl EventBroker) -> NotifyKit {
    NotifyKit::builder()
        .broker(broker)
        .storage(postgres.store().await)
        .build()
        .await
        .unwrap()
}

/// What can go wrong between "committed" and "published" on the node that
/// accepted a request: the publish fails (crash, Redis blip) or is slow.
enum Fault {
    Fail,
    Delay(Duration),
}

struct FaultyPublisher {
    inner: RedisBroker,
    fault: Fault,
}

#[async_trait]
impl EventBroker for FaultyPublisher {
    async fn publish(
        &self,
        key: &RoutingKey,
        event: Arc<NotificationEvent>,
    ) -> Result<(), BrokerError> {
        match self.fault {
            Fault::Fail => Err(BrokerError::Closed),
            Fault::Delay(delay) => {
                sleep(delay).await;
                self.inner.publish(key, event).await
            }
        }
    }

    async fn subscribe(&self, pattern: &RoutingPattern) -> Result<EventStream, BrokerError> {
        self.inner.subscribe(pattern).await
    }
}

/// A healthy relay leader plus a second node whose own publishes misbehave.
async fn healthy_leader_and_faulty_node(
    postgres: &Postgres,
    redis: &Redis,
    fault: Fault,
) -> (NotifyKit, NotifyKit) {
    let leader = node(postgres, redis).await;
    wait_until("the healthy node leads", || {
        leader.relay_status() == RelayStatus::Leading
    })
    .await;
    let faulty = node_with(
        postgres,
        FaultyPublisher {
            inner: redis_broker(redis).await,
            fault,
        },
    )
    .await;
    (leader, faulty)
}

fn event(tenant: &str, target: Target, payload: &str) -> NotificationEvent {
    NotificationEvent::new(
        NotificationId::new(),
        TenantId::new(tenant),
        target,
        EventType::new("TEST"),
        Utc::now(),
        RawValue::from_string(payload.to_owned()).unwrap(),
    )
}

fn created(outcome: PersistOutcome) -> Arc<NotificationEvent> {
    match outcome {
        PersistOutcome::Created(event) => event,
        PersistOutcome::Duplicate(_) => panic!("expected Created"),
    }
}

fn cursor(event: &NotificationEvent) -> u64 {
    event.cursor().expect("durable").get()
}

fn n(event: &Arc<NotificationEvent>) -> u64 {
    serde_json::from_str::<serde_json::Value>(event.payload().get()).unwrap()["n"]
        .as_u64()
        .unwrap()
}

fn durable(user: &str, n: u64) -> Notification {
    Notification::builder()
        .tenant("t")
        .target(Target::user(user))
        .event_type("TEST")
        .durable()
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

async fn assert_silent(connection: &mut Connection) {
    if let Ok(result) = timeout(Duration::from_millis(500), connection.next()).await {
        panic!(
            "expected no event, got {:?}",
            result.map(|e| e.map(|e| n(&e)))
        );
    }
}

async fn wait_until(what: &str, mut condition: impl FnMut() -> bool) {
    timeout(WAIT, async {
        while !condition() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

// ---------------------------------------------------------------- store ----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cursors_are_per_tenant_and_gap_free_under_concurrency() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;

    let writes = (0..60).map(|i| {
        let store = store.clone();
        let tenant = if i % 3 == 0 { "b" } else { "a" };
        async move {
            let e = created(
                store
                    .persist(event(tenant, Target::broadcast(), "{}"), None)
                    .await
                    .unwrap(),
            );
            (tenant, cursor(&e))
        }
    });
    let mut per_tenant: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
    for (tenant, cursor) in join_all(writes).await {
        per_tenant.entry(tenant).or_default().push(cursor);
    }
    for (tenant, mut cursors) in per_tenant {
        cursors.sort_unstable();
        let expected: Vec<u64> = (1..=cursors.len() as u64).collect();
        assert_eq!(cursors, expected, "tenant {tenant}");
        assert_eq!(
            store.head(&TenantId::new(tenant)).await.unwrap(),
            Cursor::new(cursors.len() as u64)
        );
    }
    assert_eq!(
        store.head(&TenantId::new("unknown")).await.unwrap(),
        Cursor::new(0)
    );
}

/// The property replay and the relay are built on: a reader never sees
/// cursor N+1 while N is still uncommitted. With a plain sequence this fails
/// under concurrency; here every snapshot must be a gap-free prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_only_ever_see_a_gap_free_prefix() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;

    // At least 300 writes, 25 in flight at a time: plenty of concurrency to
    // expose a visibility gap, without queueing hundreds of callers on one
    // tenant's lock past the pool's acquire timeout on a loaded machine.
    // Writing goes on until the reader has looked often enough, however slow
    // the machine makes it.
    let looked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let writers = tokio::spawn({
        let (store, looked) = (store.clone(), Arc::clone(&looked));
        async move {
            futures_util::stream::iter(0..10_000)
                .take_while(move |i| {
                    let more = *i < 300 || looked.load(std::sync::atomic::Ordering::SeqCst) <= 30;
                    std::future::ready(more)
                })
                .map(|_| {
                    let store = store.clone();
                    async move {
                        store
                            .persist(event("t", Target::broadcast(), "{}"), None)
                            .await
                            .unwrap();
                    }
                })
                .buffer_unordered(25)
                .collect::<Vec<()>>()
                .await;
        }
    });

    let mut snapshots = 0;
    while !writers.is_finished() {
        let (count, max): (i64, Option<i64>) = sqlx::query_as(
            "SELECT count(*), max(seq) FROM notifykit.notifications WHERE tenant_id = 't'",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        assert_eq!(Some(count).filter(|c| *c > 0), max, "a reader saw a gap");
        snapshots += 1;
        looked.store(snapshots, std::sync::atomic::Ordering::SeqCst);
    }
    writers.await.unwrap();
    assert!(
        snapshots > 30,
        "only {snapshots} snapshots; the test raced nothing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_retries_with_one_idempotency_key_store_once() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;

    let outcomes = join_all((0..20).map(|_| {
        let store = store.clone();
        async move {
            store
                .persist(event("t", Target::user("u"), "{}"), Some("order-1"))
                .await
                .unwrap()
        }
    }))
    .await;

    let created: Vec<_> = outcomes
        .iter()
        .filter_map(|o| match o {
            PersistOutcome::Created(e) => Some(e.id()),
            PersistOutcome::Duplicate(_) => None,
        })
        .collect();
    assert_eq!(created.len(), 1);
    for outcome in &outcomes {
        let (PersistOutcome::Created(e) | PersistOutcome::Duplicate(e)) = outcome;
        assert_eq!(e.id(), created[0]);
        assert_eq!(e.cursor(), Some(Cursor::new(1)));
    }
    assert_eq!(
        store.head(&TenantId::new("t")).await.unwrap(),
        Cursor::new(1),
        "duplicates roll back their cursor"
    );
}

#[tokio::test]
async fn replay_returns_what_the_recipient_may_see_byte_for_byte() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let persist = |e| {
        let store = store.clone();
        async move { created(store.persist(e, None).await.unwrap()) }
    };

    let mine = persist(event(
        "t",
        Target::user("alice"),
        r#"{"a": 1,  "b": [1, 2]}"#,
    ))
    .await;
    persist(event("t", Target::user("bob"), "{}")).await;
    let group = persist(event("t", Target::users(["bob", "alice"]), "{}")).await;
    persist(event("other", Target::broadcast(), "{}")).await;
    let everyone = persist(event("t", Target::broadcast(), "{}")).await;

    let alice = Recipient::new("t", "alice");
    let ids =
        |events: Vec<Arc<NotificationEvent>>| events.iter().map(|e| e.id()).collect::<Vec<_>>();

    let all = store.replay(&alice, None, 100).await.unwrap();
    assert_eq!(
        all[0].payload().get(),
        r#"{"a": 1,  "b": [1, 2]}"#,
        "payload kept verbatim"
    );
    assert_eq!(all[1].target(), group.target());
    assert_eq!(ids(all), vec![mine.id(), group.id(), everyone.id()]);

    let after_mine = store.replay(&alice, mine.cursor(), 100).await.unwrap();
    assert_eq!(ids(after_mine), vec![group.id(), everyone.id()]);
    assert_eq!(
        ids(store.replay(&alice, None, 2).await.unwrap()),
        vec![mine.id(), group.id()]
    );
}

#[tokio::test]
async fn tables_live_in_their_own_schema_and_migrating_twice_is_fine() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    store.migrate().await.unwrap();
    postgres.store().await;

    let tables: Vec<(String, String)> = sqlx::query_as(
        "SELECT table_schema::text, table_name::text FROM information_schema.tables \
         WHERE table_schema IN ('notifykit', 'public') ORDER BY 1, 2",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    let names: Vec<String> = tables.iter().map(|(s, t)| format!("{s}.{t}")).collect();
    assert_eq!(
        names,
        [
            "notifykit._notifykit_migrations",
            "notifykit.deliveries",
            "notifykit.devices",
            "notifykit.dispatch_queue",
            "notifykit.inbox",
            "notifykit.notifications",
            "notifykit.read_cursors",
            "notifykit.read_marks",
            "notifykit.relay_checkpoints",
            "notifykit.tenant_heads",
            "notifykit.webhook_endpoints",
        ]
    );
}

// --------------------------------------------------------------- outbox ----

#[tokio::test]
async fn only_one_node_holds_the_relay_lease() {
    let postgres = Postgres::start().await;
    let outbox_a = postgres.store().await.outbox().unwrap();
    let outbox_b = postgres.store().await.outbox().unwrap();

    let lease_a = timeout(WAIT, outbox_a.acquire()).await.unwrap().unwrap();
    assert!(
        timeout(Duration::from_millis(500), outbox_b.acquire())
            .await
            .is_err(),
        "b must wait while a holds the lease"
    );
    drop(lease_a);
    timeout(WAIT, outbox_b.acquire())
        .await
        .expect("b takes over once a is gone")
        .unwrap();
}

#[tokio::test]
async fn relay_batches_are_ordered_per_tenant_and_resume_from_the_checkpoint() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    for (tenant, count) in [("a", 5), ("b", 3)] {
        for _ in 0..count {
            store
                .persist(event(tenant, Target::broadcast(), "{}"), None)
                .await
                .unwrap();
        }
    }

    let outbox = store.outbox().unwrap();
    let mut lease = outbox.acquire().await.unwrap();
    let batch = lease.next_batch().await.unwrap();
    let mut per_tenant: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for e in &batch {
        per_tenant
            .entry(e.tenant().to_string())
            .or_default()
            .push(cursor(e));
    }
    assert_eq!(per_tenant["a"], vec![1, 2, 3, 4, 5]);
    assert_eq!(per_tenant["b"], vec![1, 2, 3]);
    lease.commit(&batch).await.unwrap();
    assert!(lease.next_batch().await.unwrap().is_empty());
    drop(lease);

    // A new leader starts after the stored checkpoint, not from scratch.
    store
        .persist(event("a", Target::broadcast(), "{}"), None)
        .await
        .unwrap();
    let mut lease = outbox.acquire().await.unwrap();
    let batch = lease.next_batch().await.unwrap();
    assert_eq!(batch.iter().map(|e| cursor(e)).collect::<Vec<_>>(), vec![6]);
}

#[tokio::test]
async fn relay_wakes_on_notify_instead_of_waiting_for_the_poll() {
    let postgres = Postgres::start().await;
    let store = postgres
        .store_with(PostgresConfig {
            relay_poll_interval: Duration::from_secs(30),
            ..postgres.config()
        })
        .await;
    let outbox = store.outbox().unwrap();
    let mut lease = outbox.acquire().await.unwrap();

    let writer = tokio::spawn({
        let store = store.clone();
        async move {
            sleep(Duration::from_millis(300)).await;
            store
                .persist(event("t", Target::broadcast(), "{}"), None)
                .await
                .unwrap();
        }
    });
    let started = Instant::now();
    let batch = timeout(WAIT, lease.next_batch()).await.unwrap().unwrap();
    writer.await.unwrap();
    assert_eq!(batch.len(), 1);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
}

// ------------------------------------------------------- whole engine ----

/// The case per-node memory stores could not handle: durable notifications
/// accepted concurrently by two nodes reach a user on one of them exactly
/// once, in cursor order, and a resume replays the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_nodes_deliver_durable_events_exactly_once_in_order() {
    let (postgres, redis) = tokio::join!(Postgres::start(), Redis::start());
    let node_a = node(&postgres, &redis).await;
    let node_b = node(&postgres, &redis).await;
    wait_until("a relay leader is elected", || {
        [&node_a, &node_b]
            .iter()
            .any(|n| n.relay_status() == RelayStatus::Leading)
    })
    .await;

    let mut alice = node_a
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();

    join_all((0..200u64).map(|i| {
        let node = if i % 2 == 0 {
            node_a.clone()
        } else {
            node_b.clone()
        };
        async move { node.send(durable("alice", i)).await.unwrap() }
    }))
    .await;

    let mut seen = Vec::new();
    let mut last = 0;
    for _ in 0..200 {
        let e = next_event(&mut alice).await;
        assert!(cursor(&e) > last, "cursor {} after {last}", cursor(&e));
        last = cursor(&e);
        seen.push(n(&e));
    }
    seen.sort_unstable();
    assert_eq!(seen, (0..200).collect::<Vec<_>>());
    assert_silent(&mut alice).await;

    // Offline: 10 more through node b. Resuming on node a replays exactly those.
    let position = alice.position();
    drop(alice);
    for i in 200..210 {
        node_b.send(durable("alice", i)).await.unwrap();
    }
    let mut resumed = node_a
        .connect(Recipient::new("t", "alice"), Some(position))
        .await
        .unwrap();
    for i in 200..210 {
        assert_eq!(n(&next_event(&mut resumed).await), i);
    }
    assert_silent(&mut resumed).await;
}

/// If the accepting node published inline, an event whose publish failed
/// after commit would never reach live clients: the next event moves their
/// position past it, and even a resume starts after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accepting_node_that_cannot_publish_loses_nothing() {
    let (postgres, redis) = tokio::join!(Postgres::start(), Redis::start());
    let (healthy, faulty) = healthy_leader_and_faulty_node(&postgres, &redis, Fault::Fail).await;
    let mut alice = healthy
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();

    faulty.send(durable("alice", 1)).await.unwrap();
    healthy.send(durable("alice", 2)).await.unwrap();

    assert_eq!(n(&next_event(&mut alice).await), 1);
    assert_eq!(n(&next_event(&mut alice).await), 2);
}

/// If the accepting node published inline, a slow publish would be overtaken
/// by a later event from another node, and then dropped as already seen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_publisher_cannot_reorder_delivery() {
    let (postgres, redis) = tokio::join!(Postgres::start(), Redis::start());
    let (healthy, slow) =
        healthy_leader_and_faulty_node(&postgres, &redis, Fault::Delay(Duration::from_millis(500)))
            .await;
    let mut alice = healthy
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();

    let first = tokio::spawn({
        let slow = slow.clone();
        async move { slow.send(durable("alice", 1)).await.unwrap() }
    });
    // Let the slow node commit cursor 1 (its publish is still sleeping)
    // before the healthy node takes cursor 2.
    let admin = postgres.store().await;
    timeout(WAIT, async {
        while admin.head(&TenantId::new("t")).await.unwrap() < Cursor::new(1) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cursor 1 was never committed");
    healthy.send(durable("alice", 2)).await.unwrap();
    first.await.unwrap();

    assert_eq!(n(&next_event(&mut alice).await), 1);
    assert_eq!(n(&next_event(&mut alice).await), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_fails_over_when_the_leader_dies() {
    let (postgres, redis) = tokio::join!(Postgres::start(), Redis::start());
    let node_a = node(&postgres, &redis).await;
    let node_b = node(&postgres, &redis).await;
    wait_until("a relay leader is elected", || {
        [&node_a, &node_b]
            .iter()
            .any(|n| n.relay_status() == RelayStatus::Leading)
    })
    .await;
    let (leader, standby) = if node_a.relay_status() == RelayStatus::Leading {
        (&node_a, &node_b)
    } else {
        (&node_b, &node_a)
    };
    let mut alice = standby
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();
    standby.send(durable("alice", 0)).await.unwrap();
    assert_eq!(n(&next_event(&mut alice).await), 0);

    // Kill the leader's lock connection from the server side, as a crashed
    // host or a network partition would, and keep writing meanwhile.
    let admin = postgres.store().await;
    let killed: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid) FROM pg_locks \
         WHERE locktype = 'advisory' AND granted AND pid <> pg_backend_pid()",
    )
    .fetch_all(admin.pool())
    .await
    .unwrap();
    assert_eq!(killed, vec![true], "exactly one relay lock holder");
    for i in 1..=5 {
        leader.send(durable("alice", i)).await.unwrap();
    }

    for i in 1..=5 {
        assert_eq!(
            n(&next_event(&mut alice).await),
            i,
            "delivered across the failover"
        );
    }
    wait_until("someone leads again", || {
        [&node_a, &node_b]
            .iter()
            .any(|n| n.relay_status() == RelayStatus::Leading)
    })
    .await;
}

// ------------------------------------------------------ inbox & reads ----

fn inbox_ids(items: Vec<notifykit_core::InboxItem>) -> Vec<(NotificationId, bool)> {
    items
        .iter()
        .map(|item| (item.event.id(), item.read))
        .collect()
}

#[tokio::test]
async fn read_state_is_per_user_broadcasts_included() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let persist = |e| {
        let store = store.clone();
        async move { created(store.persist(e, None).await.unwrap()) }
    };
    let direct = persist(event("t", Target::user("alice"), "{}")).await;
    let group = persist(event("t", Target::users(["alice", "bob"]), "{}")).await;
    persist(event("t", Target::user("bob"), "{}")).await;
    persist(event("other", Target::broadcast(), "{}")).await;
    let everyone = persist(event("t", Target::broadcast(), "{}")).await;
    let (alice, bob) = (Recipient::new("t", "alice"), Recipient::new("t", "bob"));

    let all = InboxQuery::default();
    assert_eq!(
        inbox_ids(store.inbox(&alice, &all).await.unwrap()),
        vec![
            (everyone.id(), false),
            (group.id(), false),
            (direct.id(), false)
        ]
    );
    assert_eq!(store.unread_count(&alice).await.unwrap(), 3);
    assert_eq!(store.unread_count(&bob).await.unwrap(), 3);

    // Bob reading the broadcast doesn't read it for Alice.
    assert!(store.mark_read(&bob, everyone.id()).await.unwrap());
    assert!(
        store.mark_read(&bob, everyone.id()).await.unwrap(),
        "idempotent"
    );
    assert_eq!(store.unread_count(&bob).await.unwrap(), 2);
    assert_eq!(store.unread_count(&alice).await.unwrap(), 3);
    // Bob can't touch Alice's direct notification, or another tenant's.
    assert!(!store.mark_read(&bob, direct.id()).await.unwrap());
    assert!(
        !store
            .mark_read(&Recipient::new("other", "alice"), direct.id())
            .await
            .unwrap()
    );

    // Pagination and the unread filter.
    let page = InboxQuery {
        limit: 2,
        ..InboxQuery::default()
    };
    assert_eq!(
        inbox_ids(store.inbox(&alice, &page).await.unwrap()),
        vec![(everyone.id(), false), (group.id(), false)]
    );
    let next = InboxQuery {
        before: group.cursor(),
        ..page.clone()
    };
    assert_eq!(
        inbox_ids(store.inbox(&alice, &next).await.unwrap()),
        vec![(direct.id(), false)]
    );
    store.mark_read(&alice, group.id()).await.unwrap();
    let unread = InboxQuery {
        unread_only: true,
        limit: 2,
        ..InboxQuery::default()
    };
    assert_eq!(
        inbox_ids(store.inbox(&alice, &unread).await.unwrap()),
        vec![(everyone.id(), false), (direct.id(), false)],
        "a page of unread items is full even when read ones sit in between"
    );

    // "Read all" up to the group notification; the broadcast stays unread.
    let through = store.mark_all_read(&alice, group.cursor()).await.unwrap();
    assert_eq!(Some(through), group.cursor());
    assert_eq!(
        inbox_ids(store.inbox(&alice, &all).await.unwrap()),
        vec![
            (everyone.id(), false),
            (group.id(), true),
            (direct.id(), true)
        ]
    );
    let marks: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM notifykit.read_marks WHERE tenant_id = 't' AND user_id = 'alice'",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(marks, 0, "marks under the watermark are cleaned up");
}

#[tokio::test]
async fn read_all_cannot_pre_read_future_notifications() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let alice = Recipient::new("t", "alice");
    store
        .persist(event("t", Target::user("alice"), "{}"), None)
        .await
        .unwrap();

    let through = store
        .mark_all_read(&alice, Some(Cursor::new(1_000_000)))
        .await
        .unwrap();
    assert_eq!(through, Cursor::new(1), "capped at the tenant head");
    store
        .persist(event("t", Target::user("alice"), "{}"), None)
        .await
        .unwrap();
    assert_eq!(store.unread_count(&alice).await.unwrap(), 1);
}

// ------------------------------------------------------------ retention ----

async fn relay_everything(store: &PostgresStore) {
    let outbox = store.outbox().unwrap();
    let mut lease = outbox.acquire().await.unwrap();
    loop {
        let batch = lease.next_batch().await.unwrap();
        if batch.is_empty() {
            return;
        }
        lease.commit(&batch).await.unwrap();
    }
}

#[tokio::test]
async fn prune_keeps_unrelayed_events_and_cleans_up_after_itself() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let alice = Recipient::new("t", "alice");
    let persist = |target, key| {
        let store = store.clone();
        async move { created(store.persist(event("t", target, "{}"), key).await.unwrap()) }
    };
    let keyed = persist(Target::user("alice"), Some("k")).await;
    persist(Target::users(["alice", "bob"]), None).await;
    store.mark_read(&alice, keyed.id()).await.unwrap();

    let cutoff_before_relay = Utc::now();
    assert_eq!(
        store.prune(cutoff_before_relay).await.unwrap(),
        0,
        "no checkpoint yet: keep it all"
    );

    // The relay publishes 1 and 2; 3 is old enough but not published yet.
    relay_everything(&store).await;
    let unrelayed = persist(Target::user("alice"), None).await;
    let cutoff = Utc::now();
    let fresh = persist(Target::user("alice"), None).await;

    assert_eq!(
        store.prune(cutoff).await.unwrap(),
        2,
        "only what the relay has published"
    );
    let left: Vec<u64> = store
        .replay(&alice, None, 10)
        .await
        .unwrap()
        .iter()
        .map(|e| cursor(e))
        .collect();
    assert_eq!(left, vec![cursor(&unrelayed), cursor(&fresh)]);
    for table in ["inbox", "read_marks"] {
        let sql = format!(
            "SELECT count(*) FROM notifykit.{table} WHERE seq < {}",
            cursor(&unrelayed)
        );
        let rows: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_one(store.pool())
            .await
            .unwrap();
        assert_eq!(rows, 0, "{table} rows of pruned notifications");
    }

    relay_everything(&store).await;
    assert_eq!(
        store.prune(cutoff).await.unwrap(),
        1,
        "published now, so it goes too"
    );

    // The idempotency key expired with its notification; cursors are never reused.
    let again = persist(Target::user("alice"), Some("k")).await;
    assert_eq!(cursor(&again), cursor(&fresh) + 1);
}

// ------------------------------------------------- transactional outbox ----

async fn orders_table(store: &PostgresStore) {
    sqlx::query("CREATE TABLE IF NOT EXISTS public.orders (id text PRIMARY KEY)")
        .execute(store.pool())
        .await
        .unwrap();
}

fn prepared(user: &str, n: u64, key: Option<&str>) -> PreparedNotification {
    let mut notification = durable(user, n);
    notification.idempotency_key = key.map(str::to_owned);
    PreparedNotification::new(notification, 64 * 1024).unwrap()
}

#[tokio::test]
async fn send_in_commits_and_rolls_back_with_the_business_transaction() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    orders_table(&store).await;
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(store.clone())
        .build()
        .await
        .unwrap();
    wait_until("this node relays", || {
        notify.relay_status() == RelayStatus::Leading
    })
    .await;
    let mut alice = notify
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();

    // Rolled back: neither the order nor the notification ever existed.
    let mut tx = store.pool().begin().await.unwrap();
    sqlx::query("INSERT INTO public.orders VALUES ('SO1')")
        .execute(&mut *tx)
        .await
        .unwrap();
    store
        .send_in(&mut tx, prepared("alice", 1, None))
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_silent(&mut alice).await;
    assert_eq!(
        store.head(&TenantId::new("t")).await.unwrap(),
        Cursor::new(0)
    );

    // Committed: delivered live by the relay, only after commit.
    let mut tx = store.pool().begin().await.unwrap();
    sqlx::query("INSERT INTO public.orders VALUES ('SO2')")
        .execute(&mut *tx)
        .await
        .unwrap();
    let receipt = store
        .send_in(&mut tx, prepared("alice", 2, None))
        .await
        .unwrap();
    assert_silent(&mut alice).await;
    tx.commit().await.unwrap();

    let event = next_event(&mut alice).await;
    assert_eq!((n(&event), event.id()), (2, receipt.id));
    let orders: Vec<String> = sqlx::query_scalar("SELECT id FROM public.orders")
        .fetch_all(store.pool())
        .await
        .unwrap();
    assert_eq!(orders, ["SO2"]);
}

#[tokio::test]
async fn send_in_duplicate_leaves_the_business_transaction_usable() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    orders_table(&store).await;
    let original = store
        .persist(
            prepared("alice", 1, Some("order-SO1")).into_parts().0,
            Some("order-SO1"),
        )
        .await
        .unwrap()
        .receipt();

    let mut tx = store.pool().begin().await.unwrap();
    sqlx::query("INSERT INTO public.orders VALUES ('SO1')")
        .execute(&mut *tx)
        .await
        .unwrap();
    let retry = store
        .send_in(&mut tx, prepared("alice", 1, Some("order-SO1")))
        .await
        .unwrap();
    assert!(retry.duplicate);
    assert_eq!(retry.id, original.id);
    // Only the savepoint was rolled back: the transaction still works.
    sqlx::query("INSERT INTO public.orders VALUES ('SO1-b')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let orders: i64 = sqlx::query_scalar("SELECT count(*) FROM public.orders")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(orders, 2);
    assert_eq!(
        store.head(&TenantId::new("t")).await.unwrap(),
        Cursor::new(1)
    );
}

#[tokio::test]
async fn send_in_rejects_ephemeral_notifications() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let mut notification = durable("alice", 1);
    notification.delivery_mode = notifykit_types::DeliveryMode::Ephemeral;
    let mut tx = store.pool().begin().await.unwrap();
    let result = store
        .send_in(
            &mut tx,
            PreparedNotification::new(notification, 1024).unwrap(),
        )
        .await;
    assert!(matches!(result, Err(SendError::NotDurable)));
}

/// A burst for one tenant used to take every pool connection while waiting
/// for that tenant's cursor lock, and other tenants then timed out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_busy_tenant_cannot_starve_the_others() {
    use sqlx::Connection as _;

    let postgres = Postgres::start().await;
    let store = postgres
        .store_with(PostgresConfig {
            max_connections: 2,
            acquire_timeout: Duration::from_secs(2),
            ..postgres.config()
        })
        .await;
    store
        .persist(event("hot", Target::broadcast(), "{}"), None)
        .await
        .unwrap();

    // Hold the hot tenant's cursor lock from outside the pool, the way a
    // slow `send_in` transaction or a burst of writers would.
    let mut blocker = sqlx::PgConnection::connect(&postgres.url).await.unwrap();
    sqlx::query("BEGIN").execute(&mut blocker).await.unwrap();
    sqlx::query("SELECT 1 FROM notifykit.tenant_heads WHERE tenant_id = 'hot' FOR UPDATE")
        .execute(&mut blocker)
        .await
        .unwrap();

    let hot: Vec<_> = (0..5)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .persist(event("hot", Target::broadcast(), "{}"), None)
                    .await
            })
        })
        .collect();
    sleep(Duration::from_millis(300)).await;

    // The pool has 2 connections and 5 hot writers are waiting; another
    // tenant must still get through promptly.
    timeout(
        Duration::from_secs(1),
        store.persist(event("cold", Target::broadcast(), "{}"), None),
    )
    .await
    .expect("the cold tenant was starved by the hot one")
    .unwrap();

    sqlx::query("ROLLBACK").execute(&mut blocker).await.unwrap();
    let mut cursors = Vec::new();
    for writer in hot {
        cursors.push(cursor(&created(writer.await.unwrap().unwrap())));
    }
    cursors.sort_unstable();
    assert_eq!(
        cursors,
        vec![2, 3, 4, 5, 6],
        "every queued hot write lands, in order"
    );
}

// --------------------------------------------------------- group commit ----

/// Holds `tenant`'s cursor lock from outside the store, as a slow `send_in`
/// transaction would, so writes pile up in the tenant's queue. The tenant
/// must have written before.
async fn lock_tenant(postgres: &Postgres, tenant: &str) -> sqlx::PgConnection {
    use sqlx::Connection as _;
    let mut blocker = sqlx::PgConnection::connect(&postgres.url).await.unwrap();
    sqlx::query("BEGIN").execute(&mut blocker).await.unwrap();
    sqlx::query("SELECT 1 FROM notifykit.tenant_heads WHERE tenant_id = $1 FOR UPDATE")
        .bind(tenant)
        .execute(&mut blocker)
        .await
        .unwrap();
    blocker
}

async fn unlock(mut blocker: sqlx::PgConnection) {
    sqlx::query("ROLLBACK").execute(&mut blocker).await.unwrap();
}

type Persisting = tokio::task::JoinHandle<Result<PersistOutcome, notifykit_core::StorageError>>;

fn spawn_persist(store: &PostgresStore, event: NotificationEvent, key: Option<&str>) -> Persisting {
    let (store, key) = (store.clone(), key.map(str::to_owned));
    tokio::spawn(async move { store.persist(event, key.as_deref()).await })
}

/// Queues `events` behind a "plug" write that holds the writer on the
/// tenant's lock, so they reach the database together, as one batch.
async fn one_batch(
    postgres: &Postgres,
    store: &PostgresStore,
    tenant: &str,
    events: Vec<(NotificationEvent, Option<&str>)>,
) -> (
    PersistOutcome,
    Vec<Result<PersistOutcome, notifykit_core::StorageError>>,
) {
    let blocker = lock_tenant(postgres, tenant).await;
    let plug = spawn_persist(store, event(tenant, Target::broadcast(), "{}"), None);
    sleep(Duration::from_millis(100)).await;
    let mut queued = Vec::new();
    for (event, key) in events {
        queued.push(spawn_persist(store, event, key));
        // Spawned tasks may run in any order; this keeps the queue's.
        sleep(Duration::from_millis(20)).await;
    }
    unlock(blocker).await;
    let plug = plug.await.unwrap().unwrap();
    let mut results = Vec::new();
    for write in queued {
        results.push(write.await.unwrap());
    }
    (plug, results)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tenants_queued_writes_share_a_few_statements_and_land_where_reported() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    store
        .persist(event("burst", Target::broadcast(), "{}"), None)
        .await
        .unwrap();

    let blocker = lock_tenant(&postgres, "burst").await;
    let writes: Vec<_> = (0..400)
        .map(|i| {
            let payload = format!(r#"{{"n":{i}}}"#);
            spawn_persist(
                &store,
                event("burst", Target::user(format!("u{i}")), &payload),
                None,
            )
        })
        .collect();
    sleep(Duration::from_millis(300)).await;
    unlock(blocker).await;

    let mut reported = BTreeMap::new();
    for write in writes {
        let event = created(write.await.unwrap().unwrap());
        reported.insert(n(&event), cursor(&event));
    }
    let mut cursors: Vec<u64> = reported.values().copied().collect();
    cursors.sort_unstable();
    assert_eq!(cursors, (2..=401).collect::<Vec<_>>(), "gap-free");

    // What each caller was told is what the database holds, for the row
    // and for the user's inbox entry.
    let rows: Vec<(i64, String, String)> = sqlx::query_as(
        "SELECT n.seq, n.payload->>'n', i.user_id FROM notifykit.notifications n \
         JOIN notifykit.inbox i USING (tenant_id, seq) \
         WHERE n.tenant_id = 'burst' AND n.seq > 1",
    )
    .fetch_all(store.pool())
    .await
    .unwrap();
    assert_eq!(rows.len(), 400);
    for (seq, n, user) in rows {
        let n: u64 = n.parse().unwrap();
        assert_eq!(reported[&n], seq as u64, "write {n}");
        assert_eq!(user, format!("u{n}"));
    }

    // One transaction per batch: the first write went alone (the writer
    // took it before the others arrived), the other 399 together.
    let (transactions,): (i64,) = sqlx::query_as(
        "SELECT count(DISTINCT xmin::text) FROM notifykit.notifications \
         WHERE tenant_id = 'burst' AND seq > 1",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert!(
        transactions <= 3,
        "{transactions} transactions for 400 writes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idempotency_keys_hold_within_a_batch_across_batches_and_across_nodes() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let earlier = created(
        store
            .persist(event("k", Target::user("u"), r#"{"n":0}"#), Some("earlier"))
            .await
            .unwrap(),
    );

    let (plug, results) = one_batch(
        &postgres,
        &store,
        "k",
        vec![
            (event("k", Target::user("u"), r#"{"n":1}"#), Some("new")),
            (event("k", Target::user("u"), r#"{"n":2}"#), Some("new")),
            (event("k", Target::user("u"), r#"{"n":3}"#), Some("earlier")),
            (event("k", Target::user("u"), r#"{"n":4}"#), None),
        ],
    )
    .await;
    assert_eq!(cursor(&created(plug)), 2);
    let mut results = results.into_iter().map(Result::unwrap);
    let first = created(results.next().unwrap());
    assert_eq!((n(&first), cursor(&first)), (1, 3));
    let PersistOutcome::Duplicate(same_batch) = results.next().unwrap() else {
        panic!("the second write with key \"new\" is a duplicate");
    };
    assert_eq!(same_batch.id(), first.id());
    let PersistOutcome::Duplicate(stored_before) = results.next().unwrap() else {
        panic!("key \"earlier\" was used by an earlier batch");
    };
    assert_eq!(stored_before.id(), earlier.id());
    assert_eq!(cursor(&created(results.next().unwrap())), 4, "no gap");
    // Resolved in place: the batch wasn't split into one write per
    // statement (which would also give these outcomes, slowly).
    let (transactions,): (i64,) = sqlx::query_as(
        "SELECT count(DISTINCT xmin::text) FROM notifykit.notifications \
         WHERE tenant_id = 'k' AND seq IN (3, 4)",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(transactions, 1, "one statement for the batch");

    // Another node sharing the database sees the same keys.
    let other_node = postgres.store().await;
    let outcome = other_node
        .persist(event("k", Target::user("u"), r#"{"n":5}"#), Some("new"))
        .await
        .unwrap();
    assert!(matches!(outcome, PersistOutcome::Duplicate(e) if e.id() == first.id()));
    assert_eq!(
        store.head(&TenantId::new("k")).await.unwrap(),
        Cursor::new(4)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_the_database_refuses_fails_alone_not_with_its_batch() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    store
        .persist(event("bad", Target::broadcast(), "{}"), None)
        .await
        .unwrap();

    // PostgreSQL text can't hold NUL: the whole batch statement fails.
    let refused =
        event("bad", Target::user("u"), r#"{"n":2}"#).with_trace_context(Some("00-\0".to_owned()));
    let (plug, results) = one_batch(
        &postgres,
        &store,
        "bad",
        vec![
            (event("bad", Target::user("u"), r#"{"n":1}"#), None),
            (refused, None),
            (event("bad", Target::user("u"), r#"{"n":3}"#), None),
        ],
    )
    .await;
    assert_eq!(cursor(&created(plug)), 2);
    let mut results = results.into_iter();
    let before = created(results.next().unwrap().expect("its neighbour is fine"));
    let error = results.next().unwrap().expect_err("refused");
    let after = created(results.next().unwrap().expect("its neighbour is fine"));
    assert!(format!("{error:?}").contains("0x00"), "{error:?}");
    assert_eq!((n(&before), cursor(&before)), (1, 3));
    assert_eq!(
        (n(&after), cursor(&after)),
        (3, 4),
        "the refused write took no cursor"
    );
    assert_eq!(
        store.head(&TenantId::new("bad")).await.unwrap(),
        Cursor::new(4)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_that_time_out_in_the_queue_are_never_stored() {
    let postgres = Postgres::start().await;
    let store = postgres
        .store_with(PostgresConfig {
            acquire_timeout: Duration::from_millis(300),
            ..postgres.config()
        })
        .await;
    store
        .persist(event("slow", Target::broadcast(), "{}"), None)
        .await
        .unwrap();

    let blocker = lock_tenant(&postgres, "slow").await;
    let taken = spawn_persist(&store, event("slow", Target::broadcast(), "{}"), None);
    sleep(Duration::from_millis(100)).await;
    let queued = spawn_persist(&store, event("slow", Target::broadcast(), "{}"), None);

    let error = queued.await.unwrap().expect_err("gave up");
    assert!(
        format!("{error}").contains("didn't start within"),
        "{error}"
    );
    sleep(Duration::from_millis(300)).await;
    unlock(blocker).await;
    // Taken by the writer before the deadline: waits it out and lands.
    assert_eq!(cursor(&created(taken.await.unwrap().unwrap())), 2);
    sleep(Duration::from_millis(200)).await;
    let (rows,): (i64,) =
        sqlx::query_as("SELECT count(*) FROM notifykit.notifications WHERE tenant_id = 'slow'")
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(
        rows, 2,
        "the write that gave up was withdrawn, not stored later"
    );
}

// ------------------------------------------------------ targeted routing ----

/// Counts what a node's broker subscription really delivers, and can delay
/// `watch` to widen the window between subscribing and reading the store.
struct Tap {
    inner: RedisBroker,
    received: Arc<std::sync::atomic::AtomicUsize>,
    watch_delay: Duration,
}

#[async_trait]
impl EventBroker for Tap {
    async fn publish(
        &self,
        key: &RoutingKey,
        event: Arc<NotificationEvent>,
    ) -> Result<(), BrokerError> {
        self.inner.publish(key, event).await
    }

    async fn subscribe(&self, pattern: &RoutingPattern) -> Result<EventStream, BrokerError> {
        let received = Arc::clone(&self.received);
        let stream = self.inner.subscribe(pattern).await?;
        Ok(Box::pin(stream.inspect(move |item| {
            if item.is_ok() {
                received.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        })))
    }

    fn supports_watch(&self) -> bool {
        self.inner.supports_watch()
    }

    async fn watch(&self, keys: &[RoutingKey]) -> Result<(), BrokerError> {
        sleep(self.watch_delay).await;
        self.inner.watch(keys).await
    }

    async fn unwatch(&self, keys: &[RoutingKey]) -> Result<(), BrokerError> {
        self.inner.unwatch(keys).await
    }
}

async fn tapped_node(
    postgres: &Postgres,
    redis: &Redis,
    watch_delay: Duration,
) -> (NotifyKit, Arc<std::sync::atomic::AtomicUsize>) {
    let received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let notify = NotifyKit::builder()
        .broker(Tap {
            inner: redis_broker(redis).await,
            received: Arc::clone(&received),
            watch_delay,
        })
        .storage(postgres.store().await)
        .config(notifykit_core::EngineConfig {
            watch_linger_secs: 1,
            ..notifykit_core::EngineConfig::default()
        })
        .build()
        .await
        .unwrap();
    (notify, received)
}

fn ephemeral(target: Target, n: u64) -> Notification {
    Notification::builder()
        .tenant("t")
        .target(target)
        .event_type("TEST")
        .payload(json!({ "n": n }))
        .build()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_only_receive_events_for_users_they_hold() {
    let (postgres, redis) = tokio::join!(Postgres::start(), Redis::start());
    let (node_a, on_a) = tapped_node(&postgres, &redis, Duration::ZERO).await;
    let (node_b, on_b) = tapped_node(&postgres, &redis, Duration::ZERO).await;
    let got = |counter: &Arc<std::sync::atomic::AtomicUsize>| {
        counter.load(std::sync::atomic::Ordering::SeqCst)
    };

    let mut alice = node_a
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();
    let mut bob = node_b
        .connect(Recipient::new("t", "bob"), None)
        .await
        .unwrap();

    for i in 0..5 {
        node_b
            .send(ephemeral(Target::user("alice"), i))
            .await
            .unwrap();
    }
    for i in 0..5 {
        assert_eq!(n(&next_event(&mut alice).await), i);
    }
    assert_silent(&mut bob).await;
    assert_eq!(
        (got(&on_a), got(&on_b)),
        (5, 0),
        "node B never sees Alice's events"
    );

    // Tenant-wide and multi-user events reach every node with that tenant.
    node_a
        .send(ephemeral(Target::broadcast(), 10))
        .await
        .unwrap();
    node_a
        .send(ephemeral(Target::users(["alice", "bob"]), 11))
        .await
        .unwrap();
    for connection in [&mut alice, &mut bob] {
        assert_eq!(n(&next_event(connection).await), 10);
        assert_eq!(n(&next_event(connection).await), 11);
    }
    assert_eq!((got(&on_a), got(&on_b)), (7, 2));

    // Alice leaves; after the linger time node A stops receiving her events.
    drop(alice);
    sleep(Duration::from_millis(1500)).await;
    node_b
        .send(ephemeral(Target::user("alice"), 12))
        .await
        .unwrap();
    sleep(Duration::from_millis(300)).await;
    assert_eq!(got(&on_a), 7, "unwatched after linger");
}

/// The window targeted routing adds: an event published after the store
/// read but before the subscription is live would be neither replayed nor
/// received. Connecting must wait for the subscription before reading.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_opened_mid_stream_misses_nothing() {
    let (postgres, redis) = tokio::join!(Postgres::start(), Redis::start());
    let (node_a, _) = tapped_node(&postgres, &redis, Duration::from_millis(300)).await;
    let node_b = node(&postgres, &redis).await;
    wait_until("a relay leader is elected", || {
        [&node_a, &node_b]
            .iter()
            .any(|n| n.relay_status() == RelayStatus::Leading)
    })
    .await;

    let sender = tokio::spawn({
        let node_b = node_b.clone();
        async move {
            for i in 0..100 {
                node_b.send(durable("alice", i)).await.unwrap();
                sleep(Duration::from_millis(10)).await;
            }
        }
    });
    sleep(Duration::from_millis(200)).await;
    let mut alice = node_a
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();
    let start = alice.position().get();
    sender.await.unwrap();
    assert!(
        start > 0 && start < 100,
        "connected mid-stream (at {start})"
    );

    let mut received = Vec::new();
    while received.last() != Some(&100) {
        let event = next_event(&mut alice).await;
        received.push(cursor(&event));
    }
    assert_eq!(received, (start + 1..=100).collect::<Vec<_>>());
}

#[tokio::test]
async fn trace_context_survives_the_store_and_the_relay() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    store
        .persist(
            event("t", Target::user("u"), "{}").with_trace_context(Some(traceparent.into())),
            None,
        )
        .await
        .unwrap();
    store
        .persist(event("t", Target::user("u"), "{}"), None)
        .await
        .unwrap();

    let replayed = store
        .replay(&Recipient::new("t", "u"), None, 10)
        .await
        .unwrap();
    assert_eq!(replayed[0].trace_context(), Some(traceparent));
    assert_eq!(replayed[1].trace_context(), None);

    let mut lease = store.outbox().unwrap().acquire().await.unwrap();
    let batch = lease.next_batch().await.unwrap();
    assert_eq!(
        batch[0].trace_context(),
        Some(traceparent),
        "the relay publishes it too"
    );
}

// ---------------------------------------------------------------- roles ----

/// Counts deliveries made through this node's channel.
struct CountingChannel(Arc<std::sync::atomic::AtomicUsize>);

#[async_trait]
impl notifykit_core::Channel for CountingChannel {
    fn name(&self) -> &str {
        "webhook"
    }
    fn accepts(&self, event: &NotificationEvent) -> bool {
        event.event_type().as_str() == "TEST"
    }
    async fn destinations(
        &self,
        _: &NotificationEvent,
    ) -> Result<notifykit_core::Destinations, notifykit_core::BoxError> {
        Ok(notifykit_core::Destinations::Fixed(vec!["audit".into()]))
    }
    async fn deliver(&self, _: &notifykit_core::DeliveryJob) -> notifykit_core::DeliveryResult {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        notifykit_core::DeliveryResult::Delivered
    }
}

async fn node_as(
    postgres: &Postgres,
    redis: &Redis,
    roles: notifykit_core::Roles,
    deliveries: &Arc<std::sync::atomic::AtomicUsize>,
) -> NotifyKit {
    NotifyKit::builder()
        .broker(redis_broker(redis).await)
        .storage(postgres.store().await)
        .roles(roles)
        .channel(CountingChannel(Arc::clone(deliveries)))
        .delivery_config(notifykit_core::DeliveryConfig {
            poll_interval: Duration::from_millis(50),
            ..notifykit_core::DeliveryConfig::default()
        })
        .build()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn split_roles_work_together_through_the_store_and_the_broker() {
    use notifykit_core::{ConnectError, Roles};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (postgres, redis) = (Postgres::start().await, Redis::start().await);
    let counter = || Arc::new(AtomicUsize::new(0));
    let (by_api, by_gateway, by_worker) = (counter(), counter(), counter());
    let api = node_as(
        &postgres,
        &redis,
        Roles {
            gateway: false,
            worker: false,
        },
        &by_api,
    )
    .await;
    let gateway = node_as(
        &postgres,
        &redis,
        Roles {
            gateway: true,
            worker: false,
        },
        &by_gateway,
    )
    .await;
    let worker = node_as(
        &postgres,
        &redis,
        Roles {
            gateway: false,
            worker: true,
        },
        &by_worker,
    )
    .await;

    assert_eq!(api.relay_status(), RelayStatus::Disabled);
    assert_eq!(gateway.relay_status(), RelayStatus::Disabled);
    wait_until("the worker relays", || {
        worker.relay_status() == RelayStatus::Leading
    })
    .await;
    assert!(matches!(
        api.connect(Recipient::new("t", "alice"), None).await,
        Err(ConnectError::NotGateway)
    ));

    let mut alice = gateway
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();
    // Durable: accepted by the API node, relayed by the worker, delivered by
    // the gateway, sent to the webhook by the worker only.
    api.send(durable("alice", 1)).await.unwrap();
    assert_eq!(n(&next_event(&mut alice).await), 1);
    wait_until("the worker delivered it", || {
        by_worker.load(Ordering::SeqCst) == 1
    })
    .await;
    // Ephemeral: straight from the API node through the broker.
    api.send(
        Notification::builder()
            .tenant("t")
            .target(Target::user("alice"))
            .event_type("TYPING")
            .payload(json!({ "n": 2 }))
            .build()
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(n(&next_event(&mut alice).await), 2);

    // Without a worker, durable notifications wait in the outbox…
    worker.shutdown().await;
    drop(worker);
    api.send(durable("alice", 3)).await.unwrap();
    assert_silent(&mut alice).await;
    // …and a new worker picks them up, in order, external delivery included.
    let by_new_worker = counter();
    let worker = node_as(
        &postgres,
        &redis,
        Roles {
            gateway: false,
            worker: true,
        },
        &by_new_worker,
    )
    .await;
    assert_eq!(n(&next_event(&mut alice).await), 3);
    wait_until("the new worker delivered it", || {
        by_new_worker.load(Ordering::SeqCst) == 1
    })
    .await;

    assert_eq!(by_api.load(Ordering::SeqCst), 0, "API nodes never send");
    assert_eq!(by_gateway.load(Ordering::SeqCst), 0, "gateways never send");
    drop(worker);
}

/// Copies every NotifyKit table into `into` (a backup), or back over the
/// live ones (a restore), as a dump and a restore of the schema would.
async fn copy_tables(store: &PostgresStore, from: &str, into: &str) {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT table_name::text FROM information_schema.tables \
         WHERE table_schema = $1 AND table_name <> '_notifykit_migrations' ORDER BY 1",
    )
    .bind(if from == "notifykit" { from } else { into })
    .fetch_all(store.pool())
    .await
    .unwrap();
    let mut tx = store.pool().begin().await.unwrap();
    // Foreign keys are checked against the restored data as a whole.
    sqlx::query("SET LOCAL session_replication_role = replica")
        .execute(&mut *tx)
        .await
        .unwrap();
    if into == "notifykit" {
        let all = tables
            .iter()
            .map(|t| format!("notifykit.{t}"))
            .collect::<Vec<_>>()
            .join(", ");
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("TRUNCATE {all}")))
            .execute(&mut *tx)
            .await
            .unwrap();
    } else {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {into}")))
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    for table in &tables {
        let statement = if into == "notifykit" {
            format!(
                "INSERT INTO notifykit.{table} OVERRIDING SYSTEM VALUE SELECT * FROM {from}.{table}"
            )
        } else {
            format!("CREATE TABLE {into}.{table} AS SELECT * FROM {from}.{table}")
        };
        sqlx::raw_sql(sqlx::AssertSqlSafe(statement))
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
}

/// A cursor issued by one node resumes on another (one store, one head);
/// after a restore from an older backup, cursors issued since are ahead of
/// the store and refused, instead of silently skipping what comes next.
#[tokio::test]
async fn cursors_resume_across_nodes_and_are_refused_after_a_restore() {
    let (postgres, redis) = tokio::join!(Postgres::start(), Redis::start());
    let admin = postgres.store().await;
    let (node_a, node_b) = (node(&postgres, &redis).await, node(&postgres, &redis).await);
    let first = node_a
        .send(durable("alice", 1))
        .await
        .unwrap()
        .cursor
        .unwrap();
    copy_tables(&admin, "notifykit", "nightly_backup").await;
    node_a.send(durable("alice", 2)).await.unwrap();
    let third = node_a
        .send(durable("alice", 3))
        .await
        .unwrap()
        .cursor
        .unwrap();

    let mut on_b = node_b
        .connect(Recipient::new("t", "alice"), Some(first))
        .await
        .expect("a cursor from node a resumes on node b");
    assert_eq!(n(&next_event(&mut on_b).await), 2);
    assert_eq!(n(&next_event(&mut on_b).await), 3);
    drop(on_b);

    // The database is restored from the backup taken after notification 1,
    // with NotifyKit stopped meanwhile.
    node_a.shutdown().await;
    node_b.shutdown().await;
    copy_tables(&admin, "nightly_backup", "notifykit").await;
    let node_c = node(&postgres, &redis).await;

    let Err(refused) = node_c
        .connect(Recipient::new("t", "alice"), Some(third))
        .await
    else {
        panic!("a cursor from after the backup is refused");
    };
    assert!(
        matches!(refused, notifykit_core::ConnectError::UnknownCursor { cursor, head } if cursor == third && head == first),
        "{refused:?}"
    );
    let mut resumed = node_c
        .connect(Recipient::new("t", "alice"), Some(first))
        .await
        .unwrap();
    let fourth = node_c
        .send(durable("alice", 4))
        .await
        .unwrap()
        .cursor
        .unwrap();
    assert!(
        fourth <= third,
        "the restored store issues cursors again that the refused client had seen"
    );
    assert_eq!(n(&next_event(&mut resumed).await), 4);
}

// ---------------------------------------------------------------- contract

// Each check gets its own database; `Postgres` lives until the check ends.
notifykit_testkit::store_contract_tests!(Postgres::start().await.store().await);

// ---------------------------------------------- a silent database ----

/// A TCP proxy to PostgreSQL that can go silent: once frozen it stops
/// forwarding but keeps every socket open, as a network partition looks to
/// both ends (nothing arrives, nothing is refused).
struct FreezingProxy {
    url: String,
    frozen: Arc<std::sync::atomic::AtomicBool>,
}

impl FreezingProxy {
    async fn start(postgres: &Postgres) -> Self {
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // postgres://user:password@host:port/database
        let (credentials, rest) = postgres.url.rsplit_once('@').unwrap();
        let (upstream, database) = rest.split_once('/').unwrap();
        let upstream = upstream.to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("{credentials}@127.0.0.1:{port}/{database}");
        let frozen = Arc::new(AtomicBool::new(false));

        let pipe = |mut from: tokio::net::tcp::OwnedReadHalf,
                    mut to: tokio::net::tcp::OwnedWriteHalf,
                    frozen: Arc<AtomicBool>| async move {
            let mut buffer = vec![0_u8; 16 * 1024];
            loop {
                let read = match from.read(&mut buffer).await {
                    Ok(0) | Err(_) => return,
                    Ok(read) => read,
                };
                while frozen.load(Ordering::Relaxed) {
                    sleep(Duration::from_millis(20)).await;
                }
                if to.write_all(&buffer[..read]).await.is_err() {
                    return;
                }
            }
        };
        let accepting = Arc::clone(&frozen);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(server) = tokio::net::TcpStream::connect(&upstream).await else {
                    continue;
                };
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                tokio::spawn(pipe(client_read, server_write, Arc::clone(&accepting)));
                tokio::spawn(pipe(server_read, client_write, Arc::clone(&accepting)));
            }
        });
        Self { url, frozen }
    }

    fn freeze(&self, frozen: bool) {
        self.frozen
            .store(frozen, std::sync::atomic::Ordering::Relaxed);
    }
}

/// `statement_timeout` is enforced by the server, so it can't end a write
/// whose answer never arrives. The tenant's writer must give up on its own
/// (here after 2 × 1 s + 1 s), or the caller waits as long as the kernel
/// retransmits, many minutes, with every later write of the tenant queued
/// behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_gives_up_when_postgres_goes_silent() {
    let postgres = Postgres::start().await;
    let proxy = FreezingProxy::start(&postgres).await;
    let store = postgres
        .store_with(PostgresConfig {
            url: proxy.url.clone(),
            statement_timeout: Duration::from_secs(1),
            ..postgres.config()
        })
        .await;
    let write = |n: u64, key: &'static str| {
        let store = store.clone();
        async move {
            let payload = format!(r#"{{"n":{n}}}"#);
            store
                .persist(event("t", Target::user("alice"), &payload), Some(key))
                .await
        }
    };
    write(1, "one").await.unwrap();

    // Hold the write mid-transaction on the tenant's cursor lock (taken
    // directly, not through the proxy), go silent, then let it finish: its
    // answer never arrives.
    let direct = postgres.store().await;
    let mut lock = direct.pool().begin().await.unwrap();
    sqlx::query("SELECT last_cursor FROM notifykit.tenant_heads WHERE tenant_id = 't' FOR UPDATE")
        .fetch_one(&mut *lock)
        .await
        .unwrap();
    let started = Instant::now();
    let silent = tokio::spawn(write(2, "two"));
    sleep(Duration::from_millis(300)).await;
    proxy.freeze(true);
    lock.commit().await.unwrap();

    let silent = timeout(Duration::from_secs(10), silent)
        .await
        .expect("the write must give up, not wait for the network")
        .unwrap();
    let message = silent.expect_err("nothing answered").to_string();
    assert!(message.contains("didn't answer"), "{message}");
    assert!(
        started.elapsed() < Duration::from_secs(6),
        "{:?}",
        started.elapsed()
    );

    // Once the network is back, the tenant's writes go through again.
    proxy.freeze(false);
    let after = timeout(WAIT, write(3, "three")).await.unwrap().unwrap();
    assert_eq!(n(&created(after)), 3);
}

/// A frozen leader (a stopped process, a paused VM) keeps its sockets
/// open and its kernel answers keepalives, so nothing on the network
/// releases its lock; the frozen proxy below looks the same to PostgreSQL.
/// `relay_idle_timeout` ends the silent session, another node takes over,
/// and the old leader learns it lost the lease on its next call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_frozen_relay_leader_loses_the_lease() {
    let postgres = Postgres::start().await;
    let proxy = FreezingProxy::start(&postgres).await;
    let config = PostgresConfig {
        relay_idle_timeout: Duration::from_secs(2),
        ..postgres.config()
    };
    let frozen = postgres
        .store_with(PostgresConfig {
            url: proxy.url.clone(),
            ..config.clone()
        })
        .await
        .outbox()
        .unwrap();
    let standby = postgres.store_with(config).await.outbox().unwrap();

    let mut lease = timeout(WAIT, frozen.acquire()).await.unwrap().unwrap();
    lease.next_batch().await.unwrap();
    proxy.freeze(true);
    let started = Instant::now();
    timeout(Duration::from_secs(8), standby.acquire())
        .await
        .expect("the standby takes over once the frozen leader's session ends")
        .unwrap();
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "not before the idle timeout: {:?}",
        started.elapsed()
    );

    proxy.freeze(false);
    let thawed = timeout(WAIT, lease.next_batch()).await.unwrap();
    assert!(
        thawed.is_err(),
        "the thawed leader must find its lease gone"
    );
}

/// A leader waiting on a failing broker reads nothing from the outbox for a
/// while; keeping the lease alive holds it past the idle timeout.
#[tokio::test]
async fn a_waiting_relay_leader_keeps_the_lease_alive() {
    let postgres = Postgres::start().await;
    let config = PostgresConfig {
        relay_idle_timeout: Duration::from_secs(2),
        ..postgres.config()
    };
    let leader = postgres.store_with(config.clone()).await.outbox().unwrap();
    let standby = postgres.store_with(config).await.outbox().unwrap();

    let mut lease = timeout(WAIT, leader.acquire()).await.unwrap().unwrap();
    for _ in 0..8 {
        sleep(Duration::from_millis(500)).await;
        lease.keep_alive().await.unwrap();
    }
    assert!(
        timeout(Duration::from_millis(500), standby.acquire())
            .await
            .is_err(),
        "the standby must wait: the leader is alive"
    );
    lease.next_batch().await.unwrap();
}

/// A session left idle inside a transaction holds what it locked. Had a
/// node lost the network there, every node would wait on the tenant until
/// PostgreSQL noticed the dead client (hours, by default); the pool's
/// sessions end such a transaction after twice `statement_timeout`.
#[tokio::test]
async fn an_abandoned_transaction_frees_the_tenant() {
    let postgres = Postgres::start().await;
    let config = PostgresConfig {
        statement_timeout: Duration::from_secs(1),
        ..postgres.config()
    };
    let store = postgres.store_with(config).await;
    store
        .persist(event("t", Target::user("alice"), r#"{"n":1}"#), None)
        .await
        .unwrap();

    // Take the tenant's cursor lock, then go quiet.
    let mut abandoned = store.pool().begin().await.unwrap();
    sqlx::query("SELECT last_cursor FROM notifykit.tenant_heads WHERE tenant_id = 't' FOR UPDATE")
        .fetch_one(&mut *abandoned)
        .await
        .unwrap();

    let started = Instant::now();
    let written = timeout(WAIT, async {
        loop {
            match store
                .persist(event("t", Target::user("alice"), r#"{"n":2}"#), None)
                .await
            {
                Ok(outcome) => return outcome,
                // Waiting for the lock past `statement_timeout`.
                Err(_) => sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("the tenant stayed locked");
    assert_eq!(n(&created(written)), 2);
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "the lock was held at first"
    );

    let gone = sqlx::query("SELECT 1").execute(&mut *abandoned).await;
    assert!(gone.is_err(), "the idle transaction's session was ended");
}
