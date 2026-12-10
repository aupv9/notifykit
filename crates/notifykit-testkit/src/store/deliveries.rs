//! Delivery queues, when a store has them: dispatches, attempts and push
//! devices.

use std::{sync::Arc, time::Duration};

use chrono::Utc;
use notifykit_core::{Completion, DeliveryState, Destinations, Dispatched, NotificationStore};
use notifykit_types::{Channels, NotificationEvent, PushMessage, Recipient, Target, UserId};

use super::{cursor, put};
use crate::support::{Deadline, event, tenant};

fn with_push(event: NotificationEvent) -> NotificationEvent {
    event.with_channels(Some(Arc::new(Channels {
        push: Some(PushMessage::new("Kit", "contract check")),
        email: None,
    })))
}

/// A notification asking for channels is queued for dispatch by the write
/// that stores it; claims are exclusive until their lease expires.
pub async fn dispatches_are_queued_with_the_notification_and_leased<S: NotificationStore>(
    store: S,
) {
    let Some(queue) = store.deliveries() else {
        return;
    };
    let t = tenant("dispatch");
    let plain = put(&store, event(&t, Target::user("alice"), 1)).await;
    let wanted = put(&store, with_push(event(&t, Target::user("alice"), 2))).await;
    let lease = Duration::from_millis(600);
    let deadline = Deadline::new("the notification to be claimable for dispatch");
    let mut claimed = Vec::new();
    while !claimed
        .iter()
        .any(|e: &Arc<NotificationEvent>| e.id() == wanted.id())
    {
        claimed.extend(queue.claim_dispatches(100, lease).await.unwrap());
        if !claimed.iter().any(|e| e.id() == wanted.id()) {
            deadline.tick().await;
        }
    }
    let ours: Vec<_> = claimed.iter().filter(|e| *e.tenant() == t).collect();
    assert_eq!(ours.len(), 1, "only the one asking for channels");
    assert!(ours[0].channels().is_some(), "claimed with its channels");
    assert_ne!(ours[0].id(), plain.id());
    let again = queue.claim_dispatches(100, lease).await.unwrap();
    assert!(
        again.iter().all(|e| e.id() != wanted.id()),
        "claimed: not claimable again before the lease expires"
    );
    let deadline = Deadline::new("the dispatch lease to expire");
    while !queue
        .claim_dispatches(100, lease)
        .await
        .unwrap()
        .iter()
        .any(|e| e.id() == wanted.id())
    {
        deadline.tick().await;
    }
    let dispatched = Dispatched {
        tenant: t.clone(),
        cursor: cursor(&wanted),
        deliveries: vec![("webhook".into(), Destinations::Fixed(vec!["kit".into()]))],
    };
    queue
        .record_dispatched(vec![dispatched.clone()])
        .await
        .unwrap();
    queue.record_dispatched(vec![dispatched]).await.unwrap();
    tokio::time::sleep(lease + Duration::from_millis(100)).await;
    let after = queue.claim_dispatches(100, lease).await.unwrap();
    assert!(
        after.iter().all(|e| e.id() != wanted.id()),
        "dispatched notifications leave the queue"
    );
    let report = queue.report(&t, wanted.id()).await.unwrap().unwrap();
    assert!(!report.dispatching);
    assert_eq!(
        report.deliveries.len(),
        1,
        "recording twice is idempotent: {report:?}"
    );
    assert!(
        queue.report(&t, plain.id()).await.unwrap().is_some(),
        "a notification without channels has an (empty) report"
    );
    assert!(
        queue
            .report(&tenant("other"), wanted.id())
            .await
            .unwrap()
            .is_none(),
        "reports are per tenant"
    );
}

/// Each claim is a new attempt; a completion from an attempt that lost its
/// lease is ignored.
pub async fn deliveries_complete_once_per_attempt<S: NotificationStore>(store: S) {
    let Some(queue) = store.deliveries() else {
        return;
    };
    let t = tenant("deliver");
    let stored = put(&store, with_push(event(&t, Target::user("alice"), 1))).await;
    queue
        .record_dispatched(vec![Dispatched {
            tenant: t.clone(),
            cursor: cursor(&stored),
            deliveries: vec![(
                "webhook".into(),
                Destinations::Fixed(vec!["one".into(), "two".into()]),
            )],
        }])
        .await
        .unwrap();
    let lease = Duration::from_millis(600);
    // Claimed jobs are leased, so what each try claims is kept.
    let claim = |want: usize| {
        let (queue, id) = (&queue, stored.id());
        async move {
            let deadline = Deadline::new("deliveries to be claimable");
            let mut ours = Vec::new();
            loop {
                let jobs = queue.claim_deliveries(100, lease).await.unwrap();
                ours.extend(jobs.into_iter().filter(|j| j.event.id() == id));
                if ours.len() >= want {
                    return ours;
                }
                deadline.tick().await;
            }
        }
    };
    let first = claim(2).await;
    assert_eq!(first.len(), 2);
    assert!(
        first
            .iter()
            .all(|job| job.attempt == 1 && job.channel == "webhook")
    );
    assert!(first.iter().all(|job| job.event.channels().is_some()));
    let mut destinations: Vec<_> = first.iter().map(|j| j.destination.clone()).collect();
    destinations.sort();
    assert_eq!(destinations, ["one", "two"]);
    let (one, two) = if first[0].destination == "one" {
        (&first[0], &first[1])
    } else {
        (&first[1], &first[0])
    };
    let none = queue.claim_deliveries(100, lease).await.unwrap();
    assert!(
        none.iter().all(|j| j.event.id() != stored.id()),
        "claimed deliveries aren't claimed again before the lease expires"
    );

    queue
        .complete(vec![
            (one.id, one.attempt, Completion::Delivered),
            (
                two.id,
                two.attempt,
                Completion::Retry {
                    at: Utc::now(),
                    error: "busy".into(),
                },
            ),
        ])
        .await
        .unwrap();
    let retried = claim(1).await;
    assert_eq!(retried.len(), 1, "only the retried one comes back");
    assert_eq!(retried[0].id, two.id);
    assert_eq!(retried[0].attempt, 2, "a new claim is a new attempt");

    // The first attempt's worker, late: ignored.
    queue
        .complete(vec![(
            two.id,
            1,
            Completion::Failed {
                error: "late".into(),
            },
        )])
        .await
        .unwrap();
    let report = queue.report(&t, stored.id()).await.unwrap().unwrap();
    let state = |destination: &str| {
        report
            .deliveries
            .iter()
            .find(|d| d.destination == destination)
            .map(|d| d.state)
    };
    assert_eq!(state("one"), Some(DeliveryState::Delivered));
    assert_eq!(
        state("two"),
        Some(DeliveryState::Pending),
        "a stale attempt's completion doesn't count"
    );
    queue
        .complete(vec![(two.id, 2, Completion::Failed { error: "no".into() })])
        .await
        .unwrap();
    let report = queue.report(&t, stored.id()).await.unwrap().unwrap();
    let two_status = report
        .deliveries
        .iter()
        .find(|d| d.destination == "two")
        .unwrap();
    assert_eq!(two_status.state, DeliveryState::Failed);
    assert_eq!(two_status.last_error.as_deref(), Some("no"));
}

/// `Destinations::Devices` expands to the recipients' devices; a token
/// registered by another user moves to them.
pub async fn device_destinations_expand_and_tokens_have_one_owner<S: NotificationStore>(store: S) {
    let Some(queue) = store.deliveries() else {
        return;
    };
    let t = tenant("devices");
    let alice = Recipient::new(t.clone(), "alice");
    let bob = Recipient::new(t.clone(), "bob");
    queue
        .register_device(&alice, "fcm", "token-a")
        .await
        .unwrap();
    queue
        .register_device(&alice, "apns", "token-b")
        .await
        .unwrap();
    queue.register_device(&bob, "fcm", "token-c").await.unwrap();
    queue
        .register_device(&alice, "fcm", "token-a")
        .await
        .unwrap();
    let mut alices: Vec<_> = queue
        .devices(&alice)
        .await
        .unwrap()
        .into_iter()
        .map(|d| format!("{}:{}", d.platform, d.token))
        .collect();
    alices.sort();
    assert_eq!(
        alices,
        ["apns:token-b", "fcm:token-a"],
        "registering again is a refresh"
    );

    let stored = put(&store, with_push(event(&t, Target::user("alice"), 1))).await;
    queue
        .record_dispatched(vec![Dispatched {
            tenant: t.clone(),
            cursor: cursor(&stored),
            deliveries: vec![("push".into(), Destinations::Devices)],
        }])
        .await
        .unwrap();
    let report = queue.report(&t, stored.id()).await.unwrap().unwrap();
    assert_eq!(
        report.deliveries.len(),
        2,
        "one delivery per device of alice"
    );
    assert!(
        report
            .deliveries
            .iter()
            .all(|d| d.recipient == Some(UserId::new("alice")))
    );

    queue.register_device(&bob, "fcm", "token-a").await.unwrap();
    let alices: Vec<_> = queue
        .devices(&alice)
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.token)
        .collect();
    assert_eq!(alices, ["token-b"], "the token moved to bob");
    assert!(
        !queue
            .unregister_device(&alice, "fcm", "token-a")
            .await
            .unwrap()
    );
    assert!(
        queue
            .unregister_device(&bob, "fcm", "token-a")
            .await
            .unwrap()
    );
    assert_eq!(queue.devices(&bob).await.unwrap().len(), 1);
    let elsewhere = Recipient::new(tenant("elsewhere"), "alice");
    assert!(queue.devices(&elsewhere).await.unwrap().is_empty());
}
