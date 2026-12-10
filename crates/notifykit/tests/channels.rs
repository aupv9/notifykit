//! External delivery: routing, dispatch, retries, leases and the device
//! registry, with scripted channels over the in-memory store.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use notifykit::{
    Channel, Channels, Completion, DeliveryConfig, DeliveryJob, DeliveryReport, DeliveryResult,
    DeliveryState, Destinations, EmailMessage, NotificationEvent, NotificationStore, NotifyKit,
    PushMessage, Recipient, SendError, TenantId, ValidationError, async_trait,
    memory::{MemoryBroker, MemoryStore},
    prelude::*,
};
use serde_json::json;

const WAIT: Duration = Duration::from_secs(5);

/// One attempt as the channel saw it.
#[derive(Clone, Debug)]
struct Seen {
    destination: String,
    attempt: u32,
    recipient: Option<String>,
    subject: Option<String>,
}

/// A channel whose answers are scripted per destination (default: delivered).
struct Scripted {
    name: &'static str,
    accepts: fn(&NotificationEvent) -> bool,
    destinations: fn(&NotificationEvent) -> Destinations,
    script: Mutex<HashMap<String, VecDeque<DeliveryResult>>>,
    seen: Arc<Mutex<Vec<Seen>>>,
    delay: Duration,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl Scripted {
    fn new(
        name: &'static str,
        accepts: fn(&NotificationEvent) -> bool,
        destinations: fn(&NotificationEvent) -> Destinations,
    ) -> Self {
        Self {
            name,
            accepts,
            destinations,
            script: Mutex::default(),
            seen: Arc::default(),
            delay: Duration::ZERO,
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
        }
    }

    /// Email-like: requested per notification, to the listed addresses.
    fn email() -> Self {
        Self::new(
            "email",
            |event| event.channels().is_some_and(|c| c.email.is_some()),
            |event| {
                Destinations::Fixed(
                    event
                        .channels()
                        .and_then(|c| c.email.as_ref())
                        .map(|email| email.to.clone())
                        .unwrap_or_default(),
                )
            },
        )
    }

    /// Push-like: requested per notification, to the recipients' devices.
    fn push() -> Self {
        Self::new(
            "push",
            |event| event.channels().is_some_and(|c| c.push.is_some()),
            |_| Destinations::Devices,
        )
    }

    /// Webhook-like: subscribed to every `ORDER_*` notification.
    fn webhook() -> Self {
        Self::new(
            "webhook",
            |event| event.event_type().as_str().starts_with("ORDER_"),
            |_| Destinations::Fixed(vec!["billing".into()]),
        )
    }

    fn answer(self, destination: &str, answers: impl IntoIterator<Item = DeliveryResult>) -> Self {
        self.script
            .lock()
            .unwrap()
            .insert(destination.into(), answers.into_iter().collect());
        self
    }
}

/// What the engine holds; the test keeps the other `Arc`.
struct Handle(Arc<Scripted>);

#[async_trait]
impl Channel for Handle {
    fn name(&self) -> &str {
        self.0.name
    }

    fn accepts(&self, event: &NotificationEvent) -> bool {
        (self.0.accepts)(event)
    }

    async fn destinations(
        &self,
        event: &NotificationEvent,
    ) -> Result<Destinations, notifykit_core::BoxError> {
        Ok((self.0.destinations)(event))
    }

    async fn deliver(&self, job: &DeliveryJob) -> DeliveryResult {
        self.0.deliver(job).await
    }
}

impl Scripted {
    async fn deliver(&self, job: &DeliveryJob) -> DeliveryResult {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(now, Ordering::SeqCst);
        self.seen.lock().unwrap().push(Seen {
            destination: job.destination.clone(),
            attempt: job.attempt,
            recipient: job.recipient.as_ref().map(|user| user.as_str().to_owned()),
            subject: job
                .event
                .channels()
                .and_then(|c| c.email.as_ref())
                .map(|email| email.subject.clone()),
        });
        tokio::time::sleep(self.delay).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.script
            .lock()
            .unwrap()
            .get_mut(&job.destination)
            .and_then(VecDeque::pop_front)
            .unwrap_or(DeliveryResult::Delivered)
    }
}

fn fast() -> DeliveryConfig {
    DeliveryConfig {
        retry_base: Duration::from_millis(20),
        retry_max: Duration::from_millis(100),
        poll_interval: Duration::from_millis(20),
        max_attempts: 3,
        ..DeliveryConfig::default()
    }
}

async fn engine(
    store: &Arc<MemoryStore>,
    channels: &[&Arc<Scripted>],
    config: DeliveryConfig,
) -> NotifyKit {
    let mut builder = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(SharedStore(Arc::clone(store)))
        .delivery_config(config);
    for channel in channels {
        builder = builder.channel(Handle(Arc::clone(channel)));
    }
    builder.build().await.unwrap()
}

/// Lets a test keep a handle on the store the engine uses.
struct SharedStore(Arc<MemoryStore>);

#[async_trait]
impl NotificationStore for SharedStore {
    async fn persist(
        &self,
        event: NotificationEvent,
        key: Option<&str>,
    ) -> Result<notifykit::PersistOutcome, notifykit::StorageError> {
        self.0.persist(event, key).await
    }
    async fn replay(
        &self,
        recipient: &Recipient,
        after: Option<notifykit::Cursor>,
        limit: usize,
    ) -> Result<Vec<Arc<NotificationEvent>>, notifykit::StorageError> {
        self.0.replay(recipient, after, limit).await
    }
    async fn head(&self, tenant: &TenantId) -> Result<notifykit::Cursor, notifykit::StorageError> {
        self.0.head(tenant).await
    }
    async fn inbox(
        &self,
        recipient: &Recipient,
        query: &notifykit::InboxQuery,
    ) -> Result<Vec<notifykit::InboxItem>, notifykit::StorageError> {
        self.0.inbox(recipient, query).await
    }
    async fn unread_count(&self, recipient: &Recipient) -> Result<u64, notifykit::StorageError> {
        self.0.unread_count(recipient).await
    }
    async fn mark_read(
        &self,
        recipient: &Recipient,
        id: notifykit::NotificationId,
    ) -> Result<bool, notifykit::StorageError> {
        self.0.mark_read(recipient, id).await
    }
    async fn mark_all_read(
        &self,
        recipient: &Recipient,
        through: Option<notifykit::Cursor>,
    ) -> Result<notifykit::Cursor, notifykit::StorageError> {
        self.0.mark_all_read(recipient, through).await
    }
    async fn prune(
        &self,
        before: chrono::DateTime<chrono::Utc>,
    ) -> Result<u64, notifykit::StorageError> {
        self.0.prune(before).await
    }
    fn deliveries(&self) -> Option<Arc<dyn notifykit::DeliveryQueue>> {
        self.0.deliveries()
    }
}

fn email_to(to: &[&str]) -> Channels {
    Channels {
        email: Some(EmailMessage {
            to: to.iter().map(|s| (*s).to_owned()).collect(),
            subject: "Order SO123 completed".into(),
            text: Some("On its way.".into()),
            html: None,
            reply_to: None,
        }),
        push: None,
    }
}

fn push() -> Channels {
    Channels {
        push: Some(PushMessage::new("Order completed", "SO123")),
        email: None,
    }
}

fn notification(event_type: &str, target: Target, channels: Option<Channels>) -> Notification {
    let builder = Notification::builder()
        .tenant("t")
        .target(target)
        .event_type(event_type)
        .durable()
        .payload(json!({ "order_id": "SO123" }));
    match channels {
        Some(channels) => builder.channels(channels),
        None => builder,
    }
    .build()
    .unwrap()
}

/// Waits until the report satisfies `done`.
async fn report_until(
    notify: &NotifyKit,
    id: notifykit::NotificationId,
    done: impl Fn(&DeliveryReport) -> bool,
) -> DeliveryReport {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let report = notify
            .delivery_report(&TenantId::new("t"), id)
            .await
            .unwrap()
            .expect("the notification exists");
        if done(&report) {
            return report;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out; last report: {report:#?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn settled(report: &DeliveryReport) -> bool {
    !report.dispatching
        && !report.deliveries.is_empty()
        && report
            .deliveries
            .iter()
            .all(|d| d.state != DeliveryState::Pending)
}

#[tokio::test]
async fn requests_are_checked_when_accepted() {
    let store = Arc::new(MemoryStore::default());
    let email = Arc::new(Scripted::email());
    let notify = engine(&store, &[&email], fast()).await;

    let unknown = notify
        .send(notification(
            "ORDER_COMPLETED",
            Target::user("alice"),
            Some(push()),
        ))
        .await
        .unwrap_err();
    assert!(
        matches!(unknown, SendError::ChannelUnavailable(ref name) if name == "push"),
        "{unknown}"
    );

    let ephemeral = Notification::builder()
        .tenant("t")
        .target(Target::user("alice"))
        .event_type("X")
        .channels(email_to(&["a@example.com"]))
        .build();
    assert_eq!(ephemeral.unwrap_err(), ValidationError::ChannelsNeedDurable);

    // No channels at all: asking for one is refused, nothing else changes.
    let plain = notifykit::memory::builder().build().await.unwrap();
    assert!(matches!(
        plain
            .send(notification(
                "X",
                Target::user("alice"),
                Some(email_to(&["a@example.com"]))
            ))
            .await,
        Err(SendError::ChannelUnavailable(_))
    ));
    assert!(
        plain
            .send(notification("X", Target::user("alice"), None))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn each_destination_is_delivered_once() {
    let store = Arc::new(MemoryStore::default());
    let email = Arc::new(Scripted::email());
    let notify = engine(&store, &[&email], fast()).await;

    let receipt = notify
        .send(notification(
            "ORDER_COMPLETED",
            Target::user("alice"),
            Some(email_to(&["a@example.com", "b@example.com"])),
        ))
        .await
        .unwrap();
    let report = report_until(&notify, receipt.id, settled).await;
    let states: Vec<_> = report
        .deliveries
        .iter()
        .map(|d| {
            (
                d.channel.as_str(),
                d.destination.as_str(),
                d.state,
                d.attempts,
            )
        })
        .collect();
    assert_eq!(
        states,
        [
            ("email", "a@example.com", DeliveryState::Delivered, 1),
            ("email", "b@example.com", DeliveryState::Delivered, 1),
        ]
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    let seen = email.seen.lock().unwrap().clone();
    let mut destinations: Vec<_> = seen
        .iter()
        .map(|s| (s.destination.as_str(), s.attempt))
        .collect();
    destinations.sort_unstable();
    assert_eq!(destinations, [("a@example.com", 1), ("b@example.com", 1)]);
    assert_eq!(
        seen[0].subject.as_deref(),
        Some("Order SO123 completed"),
        "content reaches the channel"
    );
}

#[tokio::test]
async fn failures_are_retried_with_backoff_then_given_up() {
    let store = Arc::new(MemoryStore::default());
    let retry = || DeliveryResult::Retry {
        error: "503 Service Unavailable".into(),
        after: None,
    };
    let email = Arc::new(
        Scripted::email()
            .answer("flaky@example.com", [retry(), retry()])
            .answer("down@example.com", [retry(), retry(), retry()])
            .answer(
                "bad@example.com",
                [DeliveryResult::Failed {
                    error: "550 no such mailbox".into(),
                }],
            ),
    );
    let notify = engine(&store, &[&email], fast()).await;
    let receipt = notify
        .send(notification(
            "ORDER_COMPLETED",
            Target::user("alice"),
            Some(email_to(&[
                "flaky@example.com",
                "down@example.com",
                "bad@example.com",
            ])),
        ))
        .await
        .unwrap();
    let report = report_until(&notify, receipt.id, settled).await;
    let by_destination: HashMap<_, _> = report
        .deliveries
        .iter()
        .map(|d| (d.destination.as_str(), d))
        .collect();

    let flaky = by_destination["flaky@example.com"];
    assert_eq!((flaky.state, flaky.attempts), (DeliveryState::Delivered, 3));
    assert!(flaky.last_error.is_none());

    let down = by_destination["down@example.com"];
    assert_eq!((down.state, down.attempts), (DeliveryState::Failed, 3));
    assert!(
        down.last_error
            .as_deref()
            .unwrap()
            .starts_with("gave up after 3 attempts: 503"),
        "{down:?}"
    );

    let attempts: Vec<u32> = email
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter(|seen| seen.destination == "flaky@example.com")
        .map(|seen| seen.attempt)
        .collect();
    assert_eq!(attempts, [1, 2, 3], "each retry is a new, numbered attempt");

    let bad = by_destination["bad@example.com"];
    assert_eq!(
        (bad.state, bad.attempts),
        (DeliveryState::Failed, 1),
        "permanent: not retried"
    );
    assert_eq!(bad.last_error.as_deref(), Some("550 no such mailbox"));
}

#[tokio::test]
async fn subscriptions_take_durable_notifications_unasked() {
    let store = Arc::new(MemoryStore::default());
    let webhook = Arc::new(Scripted::webhook());
    let notify = engine(&store, &[&webhook], fast()).await;

    let order = notify
        .send(notification("ORDER_COMPLETED", Target::broadcast(), None))
        .await
        .unwrap();
    let other = notify
        .send(notification("CHAT_MESSAGE", Target::broadcast(), None))
        .await
        .unwrap();
    let ephemeral = notify
        .send(
            Notification::builder()
                .tenant("t")
                .target(Target::broadcast())
                .event_type("ORDER_SHIPPED")
                .build()
                .unwrap(),
        )
        .await
        .unwrap();

    let report = report_until(&notify, order.id, settled).await;
    assert_eq!(report.deliveries[0].destination, "billing");
    let other = notify
        .delivery_report(&TenantId::new("t"), other.id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !other.dispatching && other.deliveries.is_empty(),
        "not subscribed: {other:?}"
    );
    assert!(
        notify
            .delivery_report(&TenantId::new("t"), ephemeral.id)
            .await
            .unwrap()
            .is_none(),
        "ephemeral notifications aren't stored, so never delivered externally"
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(webhook.seen.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn pushes_go_to_the_recipients_devices_and_dead_tokens_are_forgotten() {
    let store = Arc::new(MemoryStore::default());
    let push_channel = Arc::new(Scripted::push().answer(
        "fcm:alice-old-phone",
        [DeliveryResult::Gone {
            error: "UNREGISTERED".into(),
        }],
    ));
    let notify = engine(&store, &[&push_channel], fast()).await;
    let alice = Recipient::new("t", "alice");
    let bob = Recipient::new("t", "bob");
    notify
        .register_device(&alice, "fcm", "alice-old-phone")
        .await
        .unwrap();
    notify
        .register_device(&alice, "apns", "alice-iphone")
        .await
        .unwrap();
    notify
        .register_device(&bob, "fcm", "bob-phone")
        .await
        .unwrap();
    notify
        .register_device(&Recipient::new("other", "alice"), "fcm", "other-tenant")
        .await
        .unwrap();
    assert!(notify.register_device(&alice, "sms", "x").await.is_err());

    let to_alice = notify
        .send(notification(
            "ORDER_COMPLETED",
            Target::user("alice"),
            Some(push()),
        ))
        .await
        .unwrap();
    let report = report_until(&notify, to_alice.id, settled).await;
    let mut got: Vec<_> = report
        .deliveries
        .iter()
        .map(|d| {
            (
                d.destination.as_str(),
                d.recipient.as_ref().map(|u| u.as_str()),
                d.state,
            )
        })
        .collect();
    got.sort_by_key(|(destination, _, _)| *destination);
    assert_eq!(
        got,
        [
            ("apns:…iphone", Some("alice"), DeliveryState::Delivered),
            ("fcm:…-phone", Some("alice"), DeliveryState::Failed),
        ],
        "tokens are masked in reports"
    );
    let devices = notify.devices(&alice).await.unwrap();
    assert_eq!(
        devices.iter().map(|d| d.token.as_str()).collect::<Vec<_>>(),
        ["alice-iphone"],
        "the unregistered token was dropped"
    );

    let everyone = notify
        .send(notification(
            "ORDER_COMPLETED",
            Target::broadcast(),
            Some(push()),
        ))
        .await
        .unwrap();
    let report = report_until(&notify, everyone.id, settled).await;
    assert_eq!(
        report.deliveries.len(),
        2,
        "alice's iPhone and bob's phone: {report:#?}"
    );
    let recipients: Vec<_> = push_channel
        .seen
        .lock()
        .unwrap()
        .iter()
        .filter_map(|seen| seen.recipient.clone())
        .collect();
    assert!(!recipients.iter().any(|r| r.contains("other")));
}

#[tokio::test]
async fn a_device_moved_to_another_user_gets_nothing_more_for_the_first() {
    let store = Arc::new(MemoryStore::default());
    let push_channel = Arc::new(Scripted::push());
    // No worker: deliveries stay pending while the device changes hands.
    let notify = engine(
        &store,
        &[&push_channel],
        DeliveryConfig {
            worker: false,
            ..fast()
        },
    )
    .await;
    let queue = store.deliveries().unwrap();
    notify
        .register_device(&Recipient::new("t", "alice"), "fcm", "shared-tablet")
        .await
        .unwrap();
    let receipt = notify
        .send(notification(
            "ORDER_COMPLETED",
            Target::user("alice"),
            Some(push()),
        ))
        .await
        .unwrap();
    let claimed = queue
        .claim_dispatches(10, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    queue
        .record_dispatched(vec![notifykit::Dispatched {
            tenant: TenantId::new("t"),
            cursor: claimed[0].cursor().unwrap(),
            deliveries: vec![("push".into(), Destinations::Devices)],
        }])
        .await
        .unwrap();
    let pending = |report: &DeliveryReport| report.deliveries.len();
    let report = notify
        .delivery_report(&TenantId::new("t"), receipt.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending(&report), 1);

    notify
        .register_device(&Recipient::new("t", "bob"), "fcm", "shared-tablet")
        .await
        .unwrap();
    let report = notify
        .delivery_report(&TenantId::new("t"), receipt.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        pending(&report),
        0,
        "alice's pending push to bob's tablet was dropped"
    );
    assert!(
        queue
            .claim_deliveries(10, Duration::from_secs(30))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !notify
            .unregister_device(&Recipient::new("t", "alice"), "fcm", "shared-tablet")
            .await
            .unwrap(),
        "no longer alice's"
    );
}

#[tokio::test]
async fn claims_are_leases_and_stale_completions_are_ignored() {
    let store = Arc::new(MemoryStore::default());
    let email = Arc::new(Scripted::email());
    let notify = engine(
        &store,
        &[&email],
        DeliveryConfig {
            worker: false,
            ..fast()
        },
    )
    .await;
    let queue = store.deliveries().unwrap();
    let receipt = notify
        .send(notification(
            "X",
            Target::user("alice"),
            Some(email_to(&["a@example.com"])),
        ))
        .await
        .unwrap();

    let lease = Duration::from_millis(100);
    let claimed = queue.claim_dispatches(10, lease).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert!(
        claimed[0].channels().unwrap().email.is_some(),
        "claimed with what it asked for"
    );
    assert!(
        queue.claim_dispatches(10, lease).await.unwrap().is_empty(),
        "leased"
    );
    tokio::time::sleep(lease + Duration::from_millis(20)).await;
    let again = queue.claim_dispatches(10, lease).await.unwrap();
    assert_eq!(again.len(), 1, "the lease expired: claimable again");
    let dispatched = |event: &Arc<NotificationEvent>| notifykit::Dispatched {
        tenant: TenantId::new("t"),
        cursor: event.cursor().unwrap(),
        deliveries: vec![(
            "email".into(),
            Destinations::Fixed(vec!["a@example.com".into()]),
        )],
    };
    // Both claimants record: still one delivery.
    queue
        .record_dispatched(vec![dispatched(&claimed[0])])
        .await
        .unwrap();
    queue
        .record_dispatched(vec![dispatched(&again[0])])
        .await
        .unwrap();

    let first = queue.claim_deliveries(10, lease).await.unwrap();
    assert_eq!((first.len(), first[0].attempt), (1, 1));
    assert!(
        queue.claim_deliveries(10, lease).await.unwrap().is_empty(),
        "leased"
    );
    tokio::time::sleep(lease + Duration::from_millis(20)).await;
    let second = queue.claim_deliveries(10, lease).await.unwrap();
    assert_eq!((second.len(), second[0].attempt), (1, 2), "a new attempt");

    // The first claimant finishes late: ignored. The second one counts.
    queue
        .complete(vec![(
            first[0].id,
            1,
            Completion::Failed {
                error: "late".into(),
            },
        )])
        .await
        .unwrap();
    queue
        .complete(vec![(second[0].id, 2, Completion::Delivered)])
        .await
        .unwrap();
    let report = notify
        .delivery_report(&TenantId::new("t"), receipt.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (report.deliveries[0].state, report.deliveries[0].attempts),
        (DeliveryState::Delivered, 2)
    );
}

#[tokio::test]
async fn concurrency_is_bounded() {
    let store = Arc::new(MemoryStore::default());
    let mut channel = Scripted::email();
    channel.delay = Duration::from_millis(30);
    let email = Arc::new(channel);
    let notify = engine(
        &store,
        &[&email],
        DeliveryConfig {
            concurrency: 4,
            ..fast()
        },
    )
    .await;
    let to: Vec<String> = (0..40).map(|i| format!("u{i}@example.com")).collect();
    let to: Vec<&str> = to.iter().map(String::as_str).collect();
    let receipt = notify
        .send(notification(
            "X",
            Target::user("alice"),
            Some(email_to(&to)),
        ))
        .await
        .unwrap();
    let report = report_until(&notify, receipt.id, |r| {
        settled(r) && r.deliveries.len() == 40
    })
    .await;
    assert!(
        report
            .deliveries
            .iter()
            .all(|d| d.state == DeliveryState::Delivered)
    );
    let max = email.max_in_flight.load(Ordering::SeqCst);
    assert!(
        (2..=4).contains(&max),
        "at most 4 at once, and in parallel: {max}"
    );
}
