//! End-to-end delivery semantics of the engine with in-memory backends.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::Utc;
use notifykit::{
    BrokerError, ConnectError, EngineConfig, EventBroker, EventStream, EventType, InboxError,
    InboxItem, InboxQuery, NotificationEvent, NotificationId, NotificationStore, PersistOutcome,
    RoutingKey, RoutingPattern, StorageError, TenantId, async_trait,
    memory::{MemoryBroker, MemoryStore},
    prelude::*,
};
use serde_json::{json, value::RawValue};
use tokio::{sync::mpsc, time::timeout};

const WAIT: Duration = Duration::from_secs(2);
const SILENCE: Duration = Duration::from_millis(100);

fn notification(tenant: &str, target: Target, mode: DeliveryMode, n: u32) -> Notification {
    Notification::builder()
        .tenant(tenant)
        .target(target)
        .event_type("TEST")
        .delivery_mode(mode)
        .payload(json!({ "n": n }))
        .build()
        .unwrap()
}

fn durable(user: &str, n: u32) -> Notification {
    notification("t", Target::user(user), DeliveryMode::Durable, n)
}

fn payload_n(event: &Arc<NotificationEvent>) -> u64 {
    let payload: serde_json::Value = serde_json::from_str(event.payload().get()).unwrap();
    payload["n"].as_u64().unwrap()
}

async fn next(connection: &mut Connection) -> Arc<NotificationEvent> {
    timeout(WAIT, connection.next())
        .await
        .expect("timed out waiting for an event")
        .unwrap()
        .expect("connection closed unexpectedly")
}

async fn assert_silent(connection: &mut Connection) {
    if let Ok(result) = timeout(SILENCE, connection.next()).await {
        panic!(
            "expected no event, got {:?}",
            result.map(|e| e.map(|e| payload_n(&e)))
        );
    }
}

async fn engine() -> NotifyKit {
    notifykit::memory::builder().build().await.unwrap()
}

#[tokio::test]
async fn live_delivery_reaches_only_the_target() {
    let notify = engine().await;
    let mut alice = notify
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();
    let mut bob = notify
        .connect(Recipient::new("t", "bob"), None)
        .await
        .unwrap();

    notify
        .send(notification(
            "t",
            Target::user("alice"),
            DeliveryMode::Ephemeral,
            1,
        ))
        .await
        .unwrap();

    let event = next(&mut alice).await;
    assert_eq!(payload_n(&event), 1);
    assert_eq!(event.cursor(), None, "ephemeral events have no cursor");
    assert_silent(&mut bob).await;
}

#[tokio::test]
async fn broadcast_does_not_cross_tenants() {
    let notify = engine().await;
    let mut a = notify
        .connect(Recipient::new("tenant-a", "u"), None)
        .await
        .unwrap();
    let mut b = notify
        .connect(Recipient::new("tenant-b", "u"), None)
        .await
        .unwrap();

    notify
        .send(notification(
            "tenant-a",
            Target::broadcast(),
            DeliveryMode::Ephemeral,
            1,
        ))
        .await
        .unwrap();

    assert_eq!(payload_n(&next(&mut a).await), 1);
    assert_silent(&mut b).await;
}

#[tokio::test]
async fn duplicate_user_ids_in_a_target_deliver_once() {
    let notify = engine().await;
    let mut alice = notify
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();

    notify
        .send(notification(
            "t",
            Target::users(["alice", "alice"]),
            DeliveryMode::Ephemeral,
            1,
        ))
        .await
        .unwrap();

    next(&mut alice).await;
    assert_silent(&mut alice).await;
}

#[tokio::test]
async fn resume_replays_missed_durable_events_then_goes_live() {
    let notify = engine().await;
    let first = notify.send(durable("u", 1)).await.unwrap();
    notify.send(durable("u", 2)).await.unwrap();
    notify.send(durable("u", 3)).await.unwrap();

    let mut connection = notify
        .connect(Recipient::new("t", "u"), first.cursor)
        .await
        .unwrap();
    assert_eq!(payload_n(&next(&mut connection).await), 2);
    assert_eq!(payload_n(&next(&mut connection).await), 3);

    notify.send(durable("u", 4)).await.unwrap();
    assert_eq!(payload_n(&next(&mut connection).await), 4);
    assert_silent(&mut connection).await;
}

#[tokio::test]
async fn replay_pages_through_large_backlogs_in_order() {
    let notify = notifykit::memory::builder()
        .config(EngineConfig {
            replay_page_size: 2,
            ..EngineConfig::default()
        })
        .build()
        .await
        .unwrap();
    let start = notify.send(durable("u", 0)).await.unwrap();
    for n in 1..=7 {
        notify.send(durable("u", n)).await.unwrap();
    }

    let mut connection = notify
        .connect(Recipient::new("t", "u"), start.cursor)
        .await
        .unwrap();
    for n in 1..=7_u64 {
        assert_eq!(payload_n(&next(&mut connection).await), n);
    }
    assert_silent(&mut connection).await;
}

#[tokio::test]
async fn idempotent_retries_are_stored_and_delivered_once() {
    let notify = engine().await;
    let mut connection = notify
        .connect(Recipient::new("t", "u"), None)
        .await
        .unwrap();

    let with_key = || {
        Notification::builder()
            .tenant("t")
            .target(Target::user("u"))
            .event_type("TEST")
            .durable()
            .idempotency_key("order-1")
            .payload(json!({ "n": 1 }))
            .build()
            .unwrap()
    };
    let original = notify.send(with_key()).await.unwrap();
    let retry = notify.send(with_key()).await.unwrap();

    assert!(!original.duplicate);
    assert!(retry.duplicate);
    assert_eq!(retry.id, original.id);
    assert_eq!(retry.cursor, original.cursor);

    assert_eq!(payload_n(&next(&mut connection).await), 1);
    assert_silent(&mut connection).await;
}

#[tokio::test]
async fn slow_consumer_is_disconnected_and_can_resume() {
    let notify = notifykit::memory::builder()
        .config(EngineConfig {
            connection_queue_capacity: 2,
            ..EngineConfig::default()
        })
        .build()
        .await
        .unwrap();
    let mut slow = notify
        .connect(Recipient::new("t", "u"), None)
        .await
        .unwrap();

    for n in 1..=5 {
        notify.send(durable("u", n)).await.unwrap();
    }
    timeout(WAIT, async {
        while notify.stats().evicted_total == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("slow consumer was never evicted");

    assert!(slow.next().await.unwrap().is_none(), "evicted stream ends");

    // The client reconnects from scratch (it never read anything) and gets all five.
    let mut resumed = notify
        .connect(Recipient::new("t", "u"), Some(Cursor::new(0)))
        .await
        .unwrap();
    for n in 1..=5 {
        assert_eq!(payload_n(&next(&mut resumed).await), n);
    }
}

#[tokio::test]
async fn shutdown_closes_streams_and_rejects_new_work() {
    let notify = engine().await;
    let mut connection = notify
        .connect(Recipient::new("t", "u"), None)
        .await
        .unwrap();

    notify.shutdown().await;

    assert!(connection.next().await.unwrap().is_none());
    assert!(matches!(
        notify.send(durable("u", 1)).await,
        Err(notifykit::SendError::ShutDown)
    ));
    assert!(
        notify
            .connect(Recipient::new("t", "u"), None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn rejects_oversized_payloads() {
    let notify = notifykit::memory::builder()
        .config(EngineConfig {
            max_payload_bytes: 16,
            ..EngineConfig::default()
        })
        .build()
        .await
        .unwrap();
    let big = Notification::builder()
        .tenant("t")
        .target(Target::user("u"))
        .event_type("TEST")
        .payload(json!({ "text": "x".repeat(100) }))
        .build()
        .unwrap();
    assert!(matches!(
        notify.send(big).await,
        Err(notifykit::SendError::PayloadTooLarge { limit: 16, .. })
    ));
}

/// Store wrapper that, during the first replay, persists and publishes an
/// event: exactly the race where one event lands both in the replay result
/// and in the live queue.
struct RacingStore {
    inner: MemoryStore,
    broker: MemoryBroker,
    raced: AtomicBool,
}

#[async_trait]
impl NotificationStore for RacingStore {
    async fn persist(
        &self,
        event: NotificationEvent,
        key: Option<&str>,
    ) -> Result<PersistOutcome, StorageError> {
        self.inner.persist(event, key).await
    }

    async fn replay(
        &self,
        recipient: &Recipient,
        after: Option<Cursor>,
        limit: usize,
    ) -> Result<Vec<Arc<NotificationEvent>>, StorageError> {
        if !self.raced.swap(true, Ordering::SeqCst) {
            let event = NotificationEvent::new(
                NotificationId::new(),
                TenantId::new("t"),
                Target::user("u"),
                EventType::new("TEST"),
                Utc::now(),
                RawValue::from_string(r#"{"n":99}"#.into()).unwrap(),
            );
            let PersistOutcome::Created(stored) = self.inner.persist(event, None).await? else {
                unreachable!("no idempotency key")
            };
            let key = RoutingKey::for_event(&stored);
            self.broker.publish(&key, stored).await.unwrap();
            // Let the dispatcher queue the live copy before we read the store.
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.inner.replay(recipient, after, limit).await
    }

    async fn head(&self, tenant: &TenantId) -> Result<Cursor, StorageError> {
        self.inner.head(tenant).await
    }

    async fn inbox(&self, r: &Recipient, q: &InboxQuery) -> Result<Vec<InboxItem>, StorageError> {
        self.inner.inbox(r, q).await
    }

    async fn unread_count(&self, r: &Recipient) -> Result<u64, StorageError> {
        self.inner.unread_count(r).await
    }

    async fn mark_read(&self, r: &Recipient, id: NotificationId) -> Result<bool, StorageError> {
        self.inner.mark_read(r, id).await
    }

    async fn mark_all_read(
        &self,
        r: &Recipient,
        c: Option<Cursor>,
    ) -> Result<Cursor, StorageError> {
        self.inner.mark_all_read(r, c).await
    }

    async fn prune(&self, before: chrono::DateTime<Utc>) -> Result<u64, StorageError> {
        self.inner.prune(before).await
    }
}

#[tokio::test]
async fn event_seen_by_both_replay_and_live_is_delivered_once() {
    let broker = MemoryBroker::default();
    let notify = NotifyKit::builder()
        .broker(broker.clone())
        .storage(RacingStore {
            inner: MemoryStore::default(),
            broker,
            raced: AtomicBool::new(false),
        })
        .build()
        .await
        .unwrap();
    let start = notify.send(durable("u", 1)).await.unwrap();

    let mut connection = notify
        .connect(Recipient::new("t", "u"), start.cursor)
        .await
        .unwrap();
    assert_eq!(payload_n(&next(&mut connection).await), 99, "replayed copy");

    notify.send(durable("u", 2)).await.unwrap();
    assert_eq!(
        payload_n(&next(&mut connection).await),
        2,
        "live copy of 99 must be skipped"
    );
}

type Item = Result<Arc<NotificationEvent>, BrokerError>;

/// In-memory broker with a switchable "network": while partitioned, publishes
/// are silently lost; healing reports the gap, like a Redis subscription that
/// dropped and was restored.
struct FlakyBroker {
    inner: MemoryBroker,
    partitioned: Arc<AtomicBool>,
    gaps: std::sync::Mutex<Option<mpsc::UnboundedReceiver<Item>>>,
}

struct Network {
    partitioned: Arc<AtomicBool>,
    gaps: mpsc::UnboundedSender<Item>,
}

impl Network {
    fn partition(&self) {
        self.partitioned.store(true, Ordering::SeqCst);
    }

    fn heal(&self) {
        self.partitioned.store(false, Ordering::SeqCst);
        self.gaps.send(Err(BrokerError::Interrupted)).unwrap();
    }
}

fn flaky_broker() -> (FlakyBroker, Network) {
    let partitioned = Arc::new(AtomicBool::new(false));
    let (gaps_tx, gaps_rx) = mpsc::unbounded_channel();
    let broker = FlakyBroker {
        inner: MemoryBroker::default(),
        partitioned: Arc::clone(&partitioned),
        gaps: std::sync::Mutex::new(Some(gaps_rx)),
    };
    (
        broker,
        Network {
            partitioned,
            gaps: gaps_tx,
        },
    )
}

#[async_trait]
impl EventBroker for FlakyBroker {
    async fn publish(
        &self,
        key: &RoutingKey,
        event: Arc<NotificationEvent>,
    ) -> Result<(), BrokerError> {
        if self.partitioned.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.inner.publish(key, event).await
    }

    async fn subscribe(&self, pattern: &RoutingPattern) -> Result<EventStream, BrokerError> {
        let events = self.inner.subscribe(pattern).await?;
        let mut gaps = self.gaps.lock().unwrap().take().expect("one subscriber");
        let gaps = futures_util::stream::poll_fn(move |cx| gaps.poll_recv(cx));
        Ok(Box::pin(futures_util::stream::select(events, gaps)))
    }
}

async fn wait_for_resyncs(notify: &NotifyKit, n: u64) {
    timeout(WAIT, async {
        while notify.stats().resyncs_total < n {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("engine never resynced");
}

#[tokio::test]
async fn broker_gap_is_recovered_in_place_from_the_store() {
    let (broker, network) = flaky_broker();
    let notify = NotifyKit::builder()
        .broker(broker)
        .storage(MemoryStore::default())
        .build()
        .await
        .unwrap();
    // A fresh connection that has never received a durable event.
    let mut connection = notify
        .connect(Recipient::new("t", "u"), None)
        .await
        .unwrap();

    network.partition();
    notify.send(durable("u", 1)).await.unwrap();
    assert_silent(&mut connection).await;

    network.heal();
    wait_for_resyncs(&notify, 1).await;
    assert_eq!(
        payload_n(&next(&mut connection).await),
        1,
        "recovered without reconnecting"
    );

    notify.send(durable("u", 2)).await.unwrap();
    assert_eq!(payload_n(&next(&mut connection).await), 2);
    assert_silent(&mut connection).await;
}

#[tokio::test]
async fn ephemeral_events_lost_in_a_gap_stay_lost() {
    let (broker, network) = flaky_broker();
    let notify = NotifyKit::builder()
        .broker(broker)
        .storage(MemoryStore::default())
        .build()
        .await
        .unwrap();
    let mut connection = notify
        .connect(Recipient::new("t", "u"), None)
        .await
        .unwrap();

    network.partition();
    notify
        .send(notification(
            "t",
            Target::user("u"),
            DeliveryMode::Ephemeral,
            1,
        ))
        .await
        .unwrap();
    network.heal();
    wait_for_resyncs(&notify, 1).await;
    assert_silent(&mut connection).await;
}

#[tokio::test]
async fn fresh_connection_can_resume_from_its_initial_position() {
    let notify = engine().await;
    notify.send(durable("u", 0)).await.unwrap();

    // Connect and drop before receiving anything; keep only the position the
    // transport would have handed to the client.
    let connection = notify
        .connect(Recipient::new("t", "u"), None)
        .await
        .unwrap();
    let checkpoint = connection.position();
    drop(connection);

    notify.send(durable("u", 1)).await.unwrap();
    let mut resumed = notify
        .connect(Recipient::new("t", "u"), Some(checkpoint))
        .await
        .unwrap();
    assert_eq!(
        payload_n(&next(&mut resumed).await),
        1,
        "event 0 predates the connection"
    );
    assert_silent(&mut resumed).await;
}

#[tokio::test]
async fn fresh_connection_does_not_receive_history() {
    let notify = engine().await;
    // Published before connecting; the dispatcher may still be delivering it
    // when the connection registers.
    notify.send(durable("u", 0)).await.unwrap();
    let mut connection = notify
        .connect(Recipient::new("t", "u"), None)
        .await
        .unwrap();

    notify.send(durable("u", 1)).await.unwrap();
    assert_eq!(payload_n(&next(&mut connection).await), 1);
}

#[tokio::test]
async fn resume_with_nothing_to_replay_does_not_redeliver() {
    let notify = engine().await;
    let last = notify.send(durable("u", 1)).await.unwrap();

    // The client already has event 1; the dispatcher may deliver it late.
    let mut connection = notify
        .connect(Recipient::new("t", "u"), last.cursor)
        .await
        .unwrap();
    notify.send(durable("u", 2)).await.unwrap();
    assert_eq!(payload_n(&next(&mut connection).await), 2);
}

#[tokio::test]
async fn inbox_tracks_read_state_through_the_engine() {
    let notify = engine().await;
    let alice = Recipient::new("t", "alice");
    let first = notify.send(durable("alice", 1)).await.unwrap();
    notify.send(durable("alice", 2)).await.unwrap();
    notify
        .send(notification(
            "t",
            Target::user("alice"),
            DeliveryMode::Ephemeral,
            3,
        ))
        .await
        .unwrap();

    let page = notify.inbox(&alice, &InboxQuery::default()).await.unwrap();
    let ns: Vec<u64> = page.iter().map(|item| payload_n(&item.event)).collect();
    assert_eq!(
        ns,
        vec![2, 1],
        "newest first; ephemeral events never reach the inbox"
    );
    assert_eq!(notify.unread_count(&alice).await.unwrap(), 2);

    assert!(notify.mark_read(&alice, first.id).await.unwrap());
    assert_eq!(notify.unread_count(&alice).await.unwrap(), 1);
    notify.mark_all_read(&alice, None).await.unwrap();
    assert_eq!(notify.unread_count(&alice).await.unwrap(), 0);

    assert!(matches!(
        notify
            .unread_count(&Recipient::new("bad:tenant", "u"))
            .await,
        Err(InboxError::Invalid(_))
    ));
}

#[tokio::test]
async fn retention_prunes_on_its_own() {
    let notify = notifykit::memory::builder()
        .config(EngineConfig {
            retention_secs: 1,
            prune_interval_secs: 1,
            ..EngineConfig::default()
        })
        .build()
        .await
        .unwrap();
    let alice = Recipient::new("t", "alice");
    notify.send(durable("alice", 1)).await.unwrap();
    assert_eq!(notify.unread_count(&alice).await.unwrap(), 1);

    timeout(Duration::from_secs(5), async {
        while notify.unread_count(&alice).await.unwrap() > 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("expired notification was never pruned");
}

#[tokio::test]
async fn retention_zero_keeps_everything() {
    let notify = notifykit::memory::builder()
        .config(EngineConfig {
            retention_secs: 0,
            ..EngineConfig::default()
        })
        .build()
        .await
        .unwrap();
    notify.send(durable("alice", 1)).await.unwrap();
    assert_eq!(notify.prune().await.unwrap(), 0);
    assert_eq!(
        notify
            .unread_count(&Recipient::new("t", "alice"))
            .await
            .unwrap(),
        1
    );
}

/// After a restore from an older backup, clients hold cursors the store never
/// issued. Resuming from one would drop every live event up to it as already
/// seen, so it is refused; cursors at or below the head still work.
#[tokio::test]
async fn a_cursor_ahead_of_the_store_is_refused() {
    let notify = engine().await;
    let first = notify.send(durable("u", 1)).await.unwrap().cursor.unwrap();
    let last = notify.send(durable("u", 2)).await.unwrap().cursor.unwrap();

    let ahead = Cursor::new(last.get() + 1_000);
    let Err(refused) = notify.connect(Recipient::new("t", "u"), Some(ahead)).await else {
        panic!("a cursor ahead of the head is refused");
    };
    assert!(
        matches!(refused, ConnectError::UnknownCursor { cursor, head } if cursor == ahead && head >= last),
        "{refused:?}"
    );

    let mut at_head = notify
        .connect(Recipient::new("t", "u"), Some(last))
        .await
        .unwrap();
    notify.send(durable("u", 3)).await.unwrap();
    assert_eq!(payload_n(&next(&mut at_head).await), 3);

    let mut behind = notify
        .connect(Recipient::new("t", "u"), Some(first))
        .await
        .unwrap();
    assert_eq!(payload_n(&next(&mut behind).await), 2, "replayed");
    assert_eq!(payload_n(&next(&mut behind).await), 3);

    // Without a cursor, a client that was refused starts at the head.
    let mut fresh = notify
        .connect(Recipient::new("t", "u"), None)
        .await
        .unwrap();
    notify.send(durable("u", 4)).await.unwrap();
    assert_eq!(payload_n(&next(&mut fresh).await), 4);
}
