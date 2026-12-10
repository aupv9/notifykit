//! External delivery queues in real PostgreSQL (Testcontainers; needs Docker).

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::Utc;
use futures_util::future::join_all;
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::{
    Channel, Completion, DeliveryConfig, DeliveryJob, DeliveryQueue, DeliveryResult, DeliveryState,
    Destinations, Dispatched, NotificationStore, NotifyKit, PreparedNotification, async_trait,
};
use notifykit_storage_postgres::{PostgresConfig, PostgresStore};
use notifykit_types::{
    Channels, EmailMessage, EventType, Notification, NotificationEvent, NotificationId,
    PushMessage, Recipient, Target, TenantId,
};
use serde_json::value::RawValue;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::sleep;

const LEASE: Duration = Duration::from_secs(30);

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

    /// A store (a node); the init script restarts the server once, so retry.
    async fn store(&self) -> PostgresStore {
        let config = PostgresConfig {
            url: self.url.clone(),
            relay_poll_interval: Duration::from_millis(100),
            relay_retry_interval: Duration::from_millis(100),
            ..PostgresConfig::default()
        };
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match PostgresStore::connect(config.clone()).await {
                Ok(store) => return store,
                Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(200)).await,
                Err(err) => panic!("PostgreSQL never became ready: {err}"),
            }
        }
    }
}

fn email(to: &[&str]) -> Channels {
    Channels {
        email: Some(EmailMessage {
            to: to.iter().map(|s| (*s).to_owned()).collect(),
            subject: "Order completed".into(),
            text: Some("On its way.".into()),
            html: None,
            reply_to: None,
        }),
        push: None,
    }
}

fn push() -> Channels {
    Channels {
        push: Some(PushMessage::new("Order completed", "SO123").data("order_id", "SO123")),
        email: None,
    }
}

fn event(tenant: &str, target: Target, channels: Option<Channels>) -> NotificationEvent {
    NotificationEvent::new(
        NotificationId::new(),
        TenantId::new(tenant),
        target,
        EventType::new("ORDER_COMPLETED"),
        Utc::now(),
        RawValue::from_string(r#"{"order_id":"SO123"}"#.into()).unwrap(),
    )
    .with_channels(channels.map(Arc::new))
}

async fn stored(
    store: &PostgresStore,
    event: NotificationEvent,
    key: Option<&str>,
) -> Arc<NotificationEvent> {
    store.persist(event, key).await.unwrap().event().clone()
}

fn fixed(event: &NotificationEvent, channel: &str, destinations: &[&str]) -> Dispatched {
    Dispatched {
        tenant: event.tenant().clone(),
        cursor: event.cursor().unwrap(),
        deliveries: vec![(
            channel.into(),
            Destinations::Fixed(destinations.iter().map(|d| (*d).to_owned()).collect()),
        )],
    }
}

fn to_devices(event: &NotificationEvent) -> Dispatched {
    Dispatched {
        tenant: event.tenant().clone(),
        cursor: event.cursor().unwrap(),
        deliveries: vec![("push".into(), Destinations::Devices)],
    }
}

/// `(destination, recipient)` of a notification's deliveries.
async fn destinations(
    queue: &Arc<dyn DeliveryQueue>,
    event: &NotificationEvent,
) -> Vec<(String, Option<String>)> {
    let report = queue
        .report(event.tenant(), event.id())
        .await
        .unwrap()
        .unwrap();
    report
        .deliveries
        .into_iter()
        .map(|d| (d.destination, d.recipient.map(|u| u.as_str().to_owned())))
        .collect()
}

#[tokio::test]
async fn dispatch_is_written_with_the_notification_or_not_at_all() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let queue = store.deliveries().unwrap();

    let asked = stored(
        &store,
        event("t", Target::user("alice"), Some(email(&["a@example.com"]))),
        Some("k1"),
    )
    .await;
    stored(&store, event("t", Target::user("alice"), None), None).await;
    // A retry with the same key stores nothing, so dispatches nothing.
    stored(
        &store,
        event("t", Target::user("alice"), Some(email(&["a@example.com"]))),
        Some("k1"),
    )
    .await;
    // Webhook-only: nothing asked, but marked for dispatch.
    let subscribed = stored(
        &store,
        event("t", Target::broadcast(), Some(Channels::default())),
        None,
    )
    .await;

    // Inside a business transaction: rolled back, nothing; committed, dispatched.
    let prepared = |n: u32| {
        let notification = Notification::builder()
            .tenant("t")
            .target(Target::user("bob"))
            .event_type("ORDER_COMPLETED")
            .durable()
            .payload(serde_json::json!({ "n": n }))
            .channels(email(&["b@example.com"]))
            .build()
            .unwrap();
        PreparedNotification::new(notification, 64 * 1024).unwrap()
    };
    let mut tx = store.pool().begin().await.unwrap();
    store.send_in(&mut tx, prepared(1)).await.unwrap();
    tx.rollback().await.unwrap();
    let mut tx = store.pool().begin().await.unwrap();
    let committed = store.send_in(&mut tx, prepared(2)).await.unwrap();
    tx.commit().await.unwrap();

    let claimed = queue.claim_dispatches(100, LEASE).await.unwrap();
    let ids: BTreeSet<_> = claimed.iter().map(|e| e.id()).collect();
    assert_eq!(
        ids,
        BTreeSet::from([asked.id(), subscribed.id(), committed.id])
    );
    let asked_back = claimed.iter().find(|e| e.id() == asked.id()).unwrap();
    assert_eq!(
        asked_back.channels().unwrap().email.as_ref().unwrap().to,
        ["a@example.com"],
        "claimed with what it asked for"
    );
    assert!(
        claimed
            .iter()
            .find(|e| e.id() == subscribed.id())
            .unwrap()
            .channels()
            .unwrap()
            .is_empty()
    );
    assert!(
        queue.claim_dispatches(100, LEASE).await.unwrap().is_empty(),
        "leased"
    );
}

#[tokio::test]
async fn devices_are_expanded_in_the_database() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let queue = store.deliveries().unwrap();
    let owner = |user: &str| Recipient::new("t", user);
    queue
        .register_device(&owner("alice"), "fcm", "alice-phone")
        .await
        .unwrap();
    queue
        .register_device(&owner("alice"), "apns", "alice:ipad")
        .await
        .unwrap();
    queue
        .register_device(&owner("bob"), "fcm", "bob-phone")
        .await
        .unwrap();
    queue
        .register_device(&owner("carol"), "fcm", "carol-phone")
        .await
        .unwrap();
    queue
        .register_device(&Recipient::new("other", "alice"), "fcm", "other-alice")
        .await
        .unwrap();

    let to_alice = stored(
        &store,
        event("t", Target::user("alice"), Some(push())),
        None,
    )
    .await;
    let to_two = stored(
        &store,
        event("t", Target::users(["alice", "bob"]), Some(push())),
        None,
    )
    .await;
    let to_all = stored(&store, event("t", Target::broadcast(), Some(push())), None).await;
    let claimed = queue.claim_dispatches(10, LEASE).await.unwrap();
    assert_eq!(claimed.len(), 3);
    queue
        .record_dispatched(claimed.iter().map(|e| to_devices(e)).collect())
        .await
        .unwrap();

    let some = |dest: &str, user: &str| (dest.to_owned(), Some(user.to_owned()));
    assert_eq!(
        destinations(&queue, &to_alice).await,
        [
            some("apns:alice:ipad", "alice"),
            some("fcm:alice-phone", "alice")
        ],
        "tokens may contain the separator"
    );
    assert_eq!(destinations(&queue, &to_two).await.len(), 3);
    assert_eq!(
        destinations(&queue, &to_all).await,
        [
            some("apns:alice:ipad", "alice"),
            some("fcm:alice-phone", "alice"),
            some("fcm:bob-phone", "bob"),
            some("fcm:carol-phone", "carol"),
        ],
        "a broadcast reaches the tenant's devices only"
    );
    assert!(
        queue
            .claim_dispatches(10, Duration::ZERO)
            .await
            .unwrap()
            .is_empty(),
        "dispatched"
    );

    // Recording twice (a second claimant after a lease expiry) adds nothing.
    queue
        .record_dispatched(vec![to_devices(&to_all)])
        .await
        .unwrap();
    assert_eq!(destinations(&queue, &to_all).await.len(), 4);

    let jobs = queue.claim_deliveries(100, LEASE).await.unwrap();
    assert_eq!(jobs.len(), 9);
    let job = jobs
        .iter()
        .find(|j| j.destination == "apns:alice:ipad" && j.event.id() == to_alice.id())
        .unwrap();
    assert_eq!(job.attempt, 1);
    assert_eq!(job.recipient.as_ref().unwrap().as_str(), "alice");
    assert_eq!(
        job.event.channels().unwrap().push.as_ref().unwrap().data["order_id"],
        "SO123"
    );
    assert_eq!(job.event.payload().get(), r#"{"order_id":"SO123"}"#);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_nodes_never_claim_the_same_work() {
    let postgres = Postgres::start().await;
    let (one, two) = (postgres.store().await, postgres.store().await);
    let queues = [one.deliveries().unwrap(), two.deliveries().unwrap()];

    let mut events = Vec::new();
    for n in 0..60 {
        let to: Vec<String> = (0..5).map(|i| format!("u{n}-{i}@example.com")).collect();
        let to: Vec<&str> = to.iter().map(String::as_str).collect();
        events.push(
            stored(
                &one,
                event("t", Target::user("alice"), Some(email(&to))),
                None,
            )
            .await,
        );
    }

    // Both nodes dispatch at once, in small batches.
    let dispatched = join_all(queues.iter().map(|queue| async move {
        let mut mine = Vec::new();
        loop {
            let batch = queue.claim_dispatches(7, LEASE).await.unwrap();
            if batch.is_empty() {
                return mine;
            }
            let records = batch
                .iter()
                .map(|e| {
                    let to = &e.channels().unwrap().email.as_ref().unwrap().to;
                    let to: Vec<&str> = to.iter().map(String::as_str).collect();
                    fixed(e, "email", &to)
                })
                .collect();
            mine.extend(batch.iter().map(|e| e.id()));
            queue.record_dispatched(records).await.unwrap();
        }
    }))
    .await;
    let claimed: Vec<_> = dispatched.concat();
    assert_eq!(claimed.len(), 60, "each notification dispatched once");
    assert_eq!(claimed.iter().collect::<BTreeSet<_>>().len(), 60);

    let delivered = join_all(queues.iter().map(|queue| async move {
        let mut mine = Vec::new();
        loop {
            let jobs = queue.claim_deliveries(9, LEASE).await.unwrap();
            if jobs.is_empty() {
                return mine;
            }
            queue
                .complete(
                    jobs.iter()
                        .map(|j| (j.id, j.attempt, Completion::Delivered))
                        .collect(),
                )
                .await
                .unwrap();
            mine.extend(jobs.into_iter().map(|j| j.id));
        }
    }))
    .await;
    assert!(
        delivered.iter().all(|mine| !mine.is_empty()),
        "both nodes worked"
    );
    let all: Vec<u64> = delivered.concat();
    assert_eq!(all.len(), 300);
    assert_eq!(
        all.iter().collect::<BTreeSet<_>>().len(),
        300,
        "no delivery claimed twice"
    );
    for event in &events {
        let report = queues[1]
            .report(event.tenant(), event.id())
            .await
            .unwrap()
            .unwrap();
        assert!(
            report
                .deliveries
                .iter()
                .all(|d| d.state == DeliveryState::Delivered && d.attempts == 1)
        );
    }
}

#[tokio::test]
async fn leases_expire_and_late_completions_are_ignored() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let queue = store.deliveries().unwrap();
    let event = stored(
        &store,
        event("t", Target::user("alice"), Some(email(&["a@example.com"]))),
        None,
    )
    .await;
    let short = Duration::from_millis(300);
    let first = queue.claim_dispatches(10, short).await.unwrap();
    assert_eq!(first.len(), 1);
    sleep(short + Duration::from_millis(100)).await;
    let second = queue.claim_dispatches(10, short).await.unwrap();
    assert_eq!(second.len(), 1, "claimable again after the lease");
    queue
        .record_dispatched(vec![fixed(&event, "email", &["a@example.com"])])
        .await
        .unwrap();
    queue
        .record_dispatched(vec![fixed(&event, "email", &["a@example.com"])])
        .await
        .unwrap();

    let first = queue.claim_deliveries(10, short).await.unwrap();
    assert_eq!((first.len(), first[0].attempt), (1, 1));
    assert!(
        queue.claim_deliveries(10, short).await.unwrap().is_empty(),
        "leased"
    );
    sleep(short + Duration::from_millis(100)).await;
    let second = queue.claim_deliveries(10, short).await.unwrap();
    assert_eq!((second.len(), second[0].attempt), (1, 2));

    queue
        .complete(vec![(first[0].id, 1, Completion::Delivered)])
        .await
        .unwrap();
    let report = queue
        .report(event.tenant(), event.id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        report.deliveries[0].state,
        DeliveryState::Pending,
        "the late completion was ignored"
    );

    let retry_at = Utc::now() + chrono::Duration::milliseconds(300);
    queue
        .complete(vec![(
            second[0].id,
            2,
            Completion::Retry {
                at: retry_at,
                error: "503".into(),
            },
        )])
        .await
        .unwrap();
    let report = queue
        .report(event.tenant(), event.id())
        .await
        .unwrap()
        .unwrap();
    let status = &report.deliveries[0];
    assert_eq!(
        (status.state, status.last_error.as_deref()),
        (DeliveryState::Pending, Some("503"))
    );
    assert!(
        queue.claim_deliveries(10, short).await.unwrap().is_empty(),
        "not due yet"
    );
    sleep(Duration::from_millis(400)).await;
    let third = queue.claim_deliveries(10, short).await.unwrap();
    assert_eq!(third[0].attempt, 3);
    queue
        .complete(vec![(third[0].id, 3, Completion::Delivered)])
        .await
        .unwrap();
    let report = queue
        .report(event.tenant(), event.id())
        .await
        .unwrap()
        .unwrap();
    let status = &report.deliveries[0];
    assert_eq!(
        (status.state, status.attempts),
        (DeliveryState::Delivered, 3)
    );
    assert!(
        status.delivered_at.is_some()
            && status.last_error.is_none()
            && status.next_attempt_at.is_none()
    );
    assert!(!report.dispatching);
}

#[tokio::test]
async fn devices_that_die_or_change_hands_get_nothing_more() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let queue = store.deliveries().unwrap();
    let alice = Recipient::new("t", "alice");
    let bob = Recipient::new("t", "bob");
    queue.register_device(&alice, "fcm", "dead").await.unwrap();
    queue
        .register_device(&alice, "fcm", "tablet")
        .await
        .unwrap();
    queue.register_device(&alice, "fcm", "raced").await.unwrap();

    let event = stored(
        &store,
        event("t", Target::user("alice"), Some(push())),
        None,
    )
    .await;
    queue.claim_dispatches(10, LEASE).await.unwrap();
    queue
        .record_dispatched(vec![to_devices(&event)])
        .await
        .unwrap();

    // Re-registered by bob through the API: alice's pending push is dropped.
    queue.register_device(&bob, "fcm", "tablet").await.unwrap();
    // Changed hands while the delivery was being dispatched (a race the API
    // can't see): the claim notices and gives the delivery up.
    sqlx::query("UPDATE notifykit.devices SET user_id = 'bob' WHERE token = 'raced'")
        .execute(store.pool())
        .await
        .unwrap();

    let jobs = queue.claim_deliveries(10, LEASE).await.unwrap();
    assert_eq!(
        jobs.iter()
            .map(|j| j.destination.as_str())
            .collect::<Vec<_>>(),
        ["fcm:dead"]
    );
    queue
        .complete(vec![(
            jobs[0].id,
            1,
            Completion::Gone {
                error: "UNREGISTERED".into(),
            },
        )])
        .await
        .unwrap();

    let devices = |owner: Recipient| {
        let queue = Arc::clone(&queue);
        async move {
            queue
                .devices(&owner)
                .await
                .unwrap()
                .into_iter()
                .map(|d| d.token)
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        devices(alice.clone()).await,
        Vec::<String>::new(),
        "dead forgotten, others moved"
    );
    // Oldest registration first: bob's re-registration refreshed the tablet.
    assert_eq!(devices(bob.clone()).await, ["raced", "tablet"]);
    let report = queue
        .report(event.tenant(), event.id())
        .await
        .unwrap()
        .unwrap();
    let states: BTreeMap<_, _> = report
        .deliveries
        .iter()
        .map(|d| (d.destination.as_str(), (d.state, d.last_error.as_deref())))
        .collect();
    assert_eq!(
        states,
        BTreeMap::from([
            ("fcm:dead", (DeliveryState::Failed, Some("UNREGISTERED"))),
            (
                "fcm:raced",
                (
                    DeliveryState::Failed,
                    Some("the device was registered by another user")
                )
            ),
        ])
    );
    assert!(
        queue
            .unregister_device(&bob, "fcm", "tablet")
            .await
            .unwrap()
    );
    assert!(
        !queue
            .unregister_device(&bob, "fcm", "tablet")
            .await
            .unwrap()
    );
    assert!(
        !queue
            .unregister_device(&alice, "fcm", "raced")
            .await
            .unwrap(),
        "not alice's"
    );
}

#[tokio::test]
async fn retention_removes_deliveries_with_their_notification() {
    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let queue = store.deliveries().unwrap();
    let old = stored(
        &store,
        event("t", Target::user("alice"), Some(email(&["a@example.com"]))),
        None,
    )
    .await;
    let undispatched = stored(
        &store,
        event("t", Target::user("alice"), Some(email(&["b@example.com"]))),
        None,
    )
    .await;
    let claimed = queue.claim_dispatches(1, LEASE).await.unwrap();
    queue
        .record_dispatched(vec![fixed(&claimed[0], "email", &["a@example.com"])])
        .await
        .unwrap();
    // Prune only takes what the relay has published.
    let outbox = store.outbox().unwrap();
    let mut lease = outbox.acquire().await.unwrap();
    let batch = lease.next_batch().await.unwrap();
    lease.commit(&batch).await.unwrap();
    drop(lease);

    let pruned = store
        .prune(Utc::now() + chrono::Duration::seconds(1))
        .await
        .unwrap();
    assert_eq!(pruned, 2);
    for event in [&old, &undispatched] {
        assert!(
            queue
                .report(event.tenant(), event.id())
                .await
                .unwrap()
                .is_none()
        );
    }
    let leftovers: (i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM notifykit.deliveries), (SELECT count(*) FROM notifykit.dispatch_queue)",
    )
    .fetch_one(store.pool())
    .await
    .unwrap();
    assert_eq!(leftovers, (0, 0));
}

/// Counts every attempt; delivered unless the destination says otherwise.
struct Counting {
    attempts: Arc<Mutex<Vec<(u64, String, u32)>>>,
    by_node: Arc<AtomicUsize>,
}

#[async_trait]
impl Channel for Counting {
    fn name(&self) -> &str {
        "email"
    }
    fn accepts(&self, event: &NotificationEvent) -> bool {
        event.channels().is_some_and(|c| c.email.is_some())
    }
    async fn destinations(
        &self,
        event: &NotificationEvent,
    ) -> Result<Destinations, notifykit_core::BoxError> {
        Ok(Destinations::Fixed(
            event.channels().unwrap().email.as_ref().unwrap().to.clone(),
        ))
    }
    async fn deliver(&self, job: &DeliveryJob) -> DeliveryResult {
        self.by_node.fetch_add(1, Ordering::SeqCst);
        self.attempts
            .lock()
            .unwrap()
            .push((job.id, job.destination.clone(), job.attempt));
        sleep(Duration::from_millis(5)).await;
        if job.destination.starts_with("flaky") && job.attempt == 1 {
            return DeliveryResult::Retry {
                error: "421 try later".into(),
                after: None,
            };
        }
        DeliveryResult::Delivered
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_node_works_and_each_delivery_happens_once() {
    let postgres = Postgres::start().await;
    let attempts = Arc::new(Mutex::new(Vec::new()));
    let per_node = [Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0))];
    let mut nodes = Vec::new();
    for counter in &per_node {
        nodes.push(
            NotifyKit::builder()
                .broker(MemoryBroker::default())
                .storage(postgres.store().await)
                .channel(Counting {
                    attempts: Arc::clone(&attempts),
                    by_node: Arc::clone(counter),
                })
                .delivery_config(DeliveryConfig {
                    concurrency: 8,
                    batch: 10,
                    retry_base: Duration::from_millis(50),
                    poll_interval: Duration::from_millis(50),
                    ..DeliveryConfig::default()
                })
                .build()
                .await
                .unwrap(),
        );
    }
    let mut receipts = Vec::new();
    for n in 0..40 {
        let node = &nodes[n % 2];
        let to = [format!("u{n}@example.com"), format!("flaky{n}@example.com")];
        let notification = Notification::builder()
            .tenant("t")
            .target(Target::user("alice"))
            .event_type("ORDER_COMPLETED")
            .durable()
            .channels(email(&[&to[0], &to[1]]))
            .build()
            .unwrap();
        receipts.push(node.send(notification).await.unwrap());
    }

    let deadline = Instant::now() + Duration::from_secs(20);
    for receipt in &receipts {
        loop {
            let report = nodes[0]
                .delivery_report(&TenantId::new("t"), receipt.id)
                .await
                .unwrap()
                .unwrap();
            let done = !report.dispatching
                && report.deliveries.len() == 2
                && report
                    .deliveries
                    .iter()
                    .all(|d| d.state == DeliveryState::Delivered);
            if done {
                break;
            }
            assert!(Instant::now() < deadline, "not delivered: {report:#?}");
            sleep(Duration::from_millis(50)).await;
        }
    }
    let attempts = attempts.lock().unwrap().clone();
    let first_tries = attempts
        .iter()
        .filter(|(_, _, attempt)| *attempt == 1)
        .count();
    let retries = attempts
        .iter()
        .filter(|(_, _, attempt)| *attempt == 2)
        .count();
    assert_eq!(
        (attempts.len(), first_tries, retries),
        (120, 80, 40),
        "once each, plus one retry per flaky address"
    );
    let unique: BTreeSet<_> = attempts
        .iter()
        .map(|(id, _, attempt)| (id, attempt))
        .collect();
    assert_eq!(unique.len(), 120, "no attempt made twice");
    assert!(
        per_node
            .iter()
            .all(|count| count.load(Ordering::SeqCst) > 0),
        "both nodes delivered: {per_node:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tenant_webhook_endpoints_stay_within_their_tenant_and_their_limit() {
    use notifykit_core::webhooks::{
        NewWebhookEndpoint, WebhookAdmin, WebhookAdminError, WebhookEndpointUpdate, WebhookPolicy,
    };

    let postgres = Postgres::start().await;
    let store = postgres.store().await;
    let endpoints = store.webhook_endpoints().unwrap();
    let admin = WebhookAdmin::new(
        Arc::clone(&endpoints),
        WebhookPolicy {
            max_per_tenant: 3,
            ..WebhookPolicy::default()
        },
    );
    let acme = TenantId::new("acme");
    let new = |n: usize| NewWebhookEndpoint {
        url: format!("https://hooks.example.com/{n}"),
        description: format!("endpoint {n}"),
        event_types: vec!["ORDER_*".into()],
        enabled: true,
    };

    // Ten creations at once: the limit holds.
    let created = join_all((0..10).map(|n| admin.create(&acme, new(n)))).await;
    let ok: Vec<_> = created.iter().filter_map(|r| r.as_ref().ok()).collect();
    assert_eq!(ok.len(), 3);
    assert!(
        created
            .iter()
            .filter_map(|r| r.as_ref().err())
            .all(|err| matches!(err, WebhookAdminError::TooMany { max: 3 }))
    );

    let listed = admin.list(&acme).await.unwrap();
    assert_eq!(listed.len(), 3);
    assert!(
        listed
            .windows(2)
            .all(|pair| pair[0].created_at <= pair[1].created_at),
        "oldest first"
    );
    let first = listed[0].clone();
    assert_eq!(first.event_types, ["ORDER_*"]);
    assert!(
        admin
            .list(&TenantId::new("other"))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        admin
            .get(&TenantId::new("other"), &first.id)
            .await
            .unwrap()
            .is_none(),
        "tenant-scoped"
    );

    // Optimistic updates: a stale writer loses.
    let stale = first.updated_at;
    let updated = admin
        .update(
            &acme,
            &first.id,
            WebhookEndpointUpdate {
                enabled: Some(false),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert!(!updated.enabled && updated.updated_at > stale);
    assert!(
        !endpoints.update(&first, stale).await.unwrap(),
        "changed since it was read"
    );
    assert_eq!(
        admin.get(&acme, &first.id).await.unwrap().unwrap(),
        updated,
        "round trip"
    );

    let rotated = admin
        .rotate_secret(&acme, &first.id, Duration::from_secs(60))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        rotated.previous_secret.as_deref(),
        Some(first.secret.as_str())
    );
    assert_eq!(
        admin.get(&acme, &first.id).await.unwrap().unwrap(),
        rotated,
        "round trip"
    );

    assert!(admin.delete(&acme, &first.id).await.unwrap());
    assert!(!admin.delete(&acme, &first.id).await.unwrap());
    assert!(admin.create(&acme, new(99)).await.is_ok(), "room again");
}
