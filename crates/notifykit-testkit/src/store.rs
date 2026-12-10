//! What a [`NotificationStore`] promises, and its optional parts.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use chrono::Utc;
use notifykit_core::{
    Completion, DeliveryState, Destinations, Dispatched, InboxQuery, NotificationStore,
    OutboxLease, PersistOutcome, webhooks::WebhookEndpoint,
};
use notifykit_types::{
    Channels, Cursor, NotificationEvent, PushMessage, Recipient, Target, TenantId, UserId,
};

use crate::support::{Deadline, QUIET, event, event_at, ids, n, now, tenant};

async fn persist<S: NotificationStore + ?Sized>(
    store: &S,
    event: NotificationEvent,
    key: Option<&str>,
) -> PersistOutcome {
    store.persist(event, key).await.unwrap()
}

/// Persists and returns the stored event (with its cursor).
async fn put<S: NotificationStore + ?Sized>(
    store: &S,
    event: NotificationEvent,
) -> Arc<NotificationEvent> {
    match persist(store, event, None).await {
        PersistOutcome::Created(event) => {
            assert!(event.cursor().is_some(), "a persisted event has a cursor");
            event
        }
        PersistOutcome::Duplicate(_) => panic!("no idempotency key, yet a duplicate"),
    }
}

fn cursor(event: &NotificationEvent) -> Cursor {
    event.cursor().unwrap()
}

/// `persist` assigns each tenant's events increasing cursors; tenants don't
/// interfere.
pub async fn cursors_increase_per_tenant<S: NotificationStore>(store: S) {
    let (a, b) = (tenant("a"), tenant("b"));
    let mut last_a = None;
    let mut last_b = None;
    for i in 0..10 {
        let in_a = put(&store, event(&a, Target::broadcast(), i)).await;
        let in_b = put(&store, event(&b, Target::broadcast(), i)).await;
        assert!(last_a < Some(cursor(&in_a)), "cursors must increase in a");
        assert!(last_b < Some(cursor(&in_b)), "cursors must increase in b");
        last_a = Some(cursor(&in_a));
        last_b = Some(cursor(&in_b));
    }
}

/// Concurrent writers get distinct cursors, and a reader never sees a
/// cursor appear below one it has already seen: replay would skip it.
pub async fn concurrent_writes_get_distinct_cursors_and_readers_see_a_prefix<S>(store: S)
where
    S: NotificationStore,
{
    let store = Arc::new(store);
    let t = tenant("concurrent");
    let reader = Recipient::new(t.clone(), "reader");
    let done = Arc::new(tokio::sync::Notify::new());
    let watch = tokio::spawn({
        let (store, reader, done) = (Arc::clone(&store), reader.clone(), Arc::clone(&done));
        async move {
            let mut seen = BTreeSet::new();
            let finished = done.notified();
            tokio::pin!(finished);
            loop {
                let events = store.replay(&reader, None, 10_000).await.unwrap();
                let now_seen: BTreeSet<Cursor> = events.iter().map(|e| cursor(e)).collect();
                let highest_before = seen.last().copied();
                for new in now_seen.difference(&seen) {
                    assert!(
                        Some(*new) > highest_before,
                        "cursor {new} became visible after {highest_before:?}: a reader \
                         resuming from {highest_before:?} would never see it"
                    );
                }
                seen = now_seen;
                tokio::select! {
                    () = &mut finished => return seen.len(),
                    () = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
            }
        }
    });
    let writers: Vec<_> = (0..8)
        .map(|w| {
            let (store, t) = (Arc::clone(&store), t.clone());
            tokio::spawn(async move {
                let mut cursors = Vec::new();
                for i in 0..25 {
                    let stored = put(&*store, event(&t, Target::broadcast(), w * 100 + i)).await;
                    cursors.push(cursor(&stored));
                }
                cursors
            })
        })
        .collect();
    let mut all = Vec::new();
    for writer in writers {
        all.extend(writer.await.unwrap());
    }
    done.notify_one();
    watch.await.unwrap();
    let distinct: BTreeSet<_> = all.iter().copied().collect();
    assert_eq!(distinct.len(), 200, "every write gets its own cursor");
    let replayed = store.replay(&reader, None, 10_000).await.unwrap();
    assert_eq!(
        replayed.iter().map(|e| cursor(e)).collect::<Vec<_>>(),
        distinct.into_iter().collect::<Vec<_>>(),
        "replay returns them all, in cursor order"
    );
}

/// A repeated key returns the original and stores nothing; keys are scoped
/// to the tenant.
pub async fn idempotency_keys_are_per_tenant<S: NotificationStore>(store: S) {
    let (a, b) = (tenant("a"), tenant("b"));
    let first = persist(&store, event(&a, Target::user("u"), 1), Some("order-1")).await;
    let PersistOutcome::Created(original) = first else {
        panic!("a first use of a key creates");
    };
    let again = persist(&store, event(&a, Target::user("u"), 2), Some("order-1")).await;
    let PersistOutcome::Duplicate(duplicate) = again else {
        panic!("a repeated key in the same tenant is a duplicate");
    };
    assert_eq!(
        duplicate.id(),
        original.id(),
        "the duplicate is the original"
    );
    assert_eq!(n(&duplicate), 1, "with the original's payload");
    let other = persist(&store, event(&b, Target::user("u"), 3), Some("order-1")).await;
    assert!(
        matches!(other, PersistOutcome::Created(_)),
        "keys are per tenant"
    );
    let stored = store
        .replay(&Recipient::new(a, "u"), None, 100)
        .await
        .unwrap();
    assert_eq!(
        ids(&stored),
        vec![original.id()],
        "the duplicate wasn't stored"
    );
}

/// Concurrent requests with one key store exactly one notification.
pub async fn concurrent_duplicates_store_once<S: NotificationStore>(store: S) {
    let store = Arc::new(store);
    let t = tenant("dup");
    let attempts: Vec<_> = (0..20)
        .map(|i| {
            let (store, t) = (Arc::clone(&store), t.clone());
            tokio::spawn(async move {
                persist(&*store, event(&t, Target::user("u"), i), Some("same-key")).await
            })
        })
        .collect();
    let mut created = Vec::new();
    let mut returned = BTreeSet::new();
    for attempt in attempts {
        let outcome = attempt.await.unwrap();
        returned.insert(outcome.event().id());
        if let PersistOutcome::Created(event) = outcome {
            created.push(event.id());
        }
    }
    assert_eq!(created.len(), 1, "exactly one request creates");
    assert_eq!(returned.len(), 1, "every request gets that one back");
    let stored = store
        .replay(&Recipient::new(t, "u"), None, 100)
        .await
        .unwrap();
    assert_eq!(ids(&stored), created);
}

/// `replay` returns what targets the recipient (directly, in a list, or as
/// a broadcast to their tenant), above `after`, in order, up to `limit`.
pub async fn replay_returns_what_the_recipient_may_see<S: NotificationStore>(store: S) {
    let (t, other) = (tenant("t"), tenant("other"));
    let to_alice = put(&store, event(&t, Target::user("alice"), 1)).await;
    let to_both = put(&store, event(&t, Target::users(["alice", "bob"]), 2)).await;
    let broadcast = put(&store, event(&t, Target::broadcast(), 3)).await;
    let to_bob = put(&store, event(&t, Target::user("bob"), 4)).await;
    put(&store, event(&other, Target::broadcast(), 5)).await;
    put(&store, event(&other, Target::user("alice"), 6)).await;
    let to_bob_list = put(&store, event(&t, Target::users(["bob"]), 7)).await;

    let alice = Recipient::new(t.clone(), "alice");
    let bob = Recipient::new(t.clone(), "bob");
    let replay = |recipient: Recipient, after: Option<Cursor>, limit: usize| {
        let store = &store;
        async move { ids(&store.replay(&recipient, after, limit).await.unwrap()) }
    };
    assert_eq!(
        replay(alice.clone(), None, 100).await,
        ids(&[to_alice.clone(), to_both.clone(), broadcast.clone()])
    );
    assert_eq!(
        replay(alice.clone(), Some(cursor(&to_alice)), 100).await,
        ids(&[to_both.clone(), broadcast.clone()]),
        "only above `after`"
    );
    assert_eq!(
        replay(alice.clone(), None, 1).await,
        ids(&[to_alice]),
        "at most `limit`, oldest first"
    );
    assert_eq!(
        replay(bob, None, 100).await,
        ids(&[to_both, broadcast, to_bob, to_bob_list])
    );
    let stranger = Recipient::new(t, "carol");
    assert_eq!(
        replay(stranger, None, 100).await.len(),
        1,
        "a stranger sees the broadcast only"
    );
}

/// `head` is below every cursor assigned after it was read.
pub async fn head_is_below_every_later_cursor<S: NotificationStore>(store: S) {
    let t = tenant("head");
    let empty = store.head(&t).await.unwrap();
    let first = put(&store, event(&t, Target::broadcast(), 1)).await;
    assert!(cursor(&first) > empty, "the first event is above the head");
    let head = store.head(&t).await.unwrap();
    assert!(head >= cursor(&first), "the head covers what is stored");
    let second = put(&store, event(&t, Target::broadcast(), 2)).await;
    assert!(cursor(&second) > head);
    // Another tenant's writes don't move it below anything.
    let other = tenant("other");
    put(&store, event(&other, Target::broadcast(), 3)).await;
    let third = put(&store, event(&t, Target::broadcast(), 4)).await;
    assert!(cursor(&third) > store.head(&t).await.unwrap().min(cursor(&second)));
}

/// The inbox is newest first, pages with `before`, and filters unread.
pub async fn inbox_is_newest_first_and_pages<S: NotificationStore>(store: S) {
    let t = tenant("inbox");
    let alice = Recipient::new(t.clone(), "alice");
    let mut stored = Vec::new();
    for i in 0..5 {
        stored.push(put(&store, event(&t, Target::user("alice"), i)).await);
    }
    put(&store, event(&t, Target::user("bob"), 9)).await;
    let page = |before: Option<Cursor>, limit: usize, unread_only: bool| {
        let (store, alice) = (&store, &alice);
        async move {
            store
                .inbox(
                    alice,
                    &InboxQuery {
                        before,
                        limit,
                        unread_only,
                    },
                )
                .await
                .unwrap()
        }
    };
    let first = page(None, 2, false).await;
    assert_eq!(
        first.iter().map(|item| n(&item.event)).collect::<Vec<_>>(),
        [4, 3],
        "newest first"
    );
    assert!(first.iter().all(|item| !item.read));
    let next = page(first[1].event.cursor(), 2, false).await;
    assert_eq!(
        next.iter().map(|item| n(&item.event)).collect::<Vec<_>>(),
        [2, 1],
        "`before` continues below the last item"
    );
    assert!(store.mark_read(&alice, stored[3].id()).await.unwrap());
    let unread = page(None, 10, true).await;
    assert_eq!(
        unread.iter().map(|item| n(&item.event)).collect::<Vec<_>>(),
        [4, 2, 1, 0],
        "unread only"
    );
    let all = page(None, 10, false).await;
    assert_eq!(all.len(), 5, "bob's notification isn't alice's");
    assert!(all.iter().any(|item| item.read && n(&item.event) == 3));
}

/// Read marks belong to one user, broadcasts included; marking is
/// idempotent and can't touch another user's notification.
pub async fn read_state_is_per_user<S: NotificationStore>(store: S) {
    let t = tenant("read");
    let alice = Recipient::new(t.clone(), "alice");
    let bob = Recipient::new(t.clone(), "bob");
    let broadcast = put(&store, event(&t, Target::broadcast(), 1)).await;
    let to_bob = put(&store, event(&t, Target::user("bob"), 2)).await;
    assert_eq!(store.unread_count(&alice).await.unwrap(), 1);
    assert_eq!(store.unread_count(&bob).await.unwrap(), 2);

    assert!(store.mark_read(&alice, broadcast.id()).await.unwrap());
    assert!(
        store.mark_read(&alice, broadcast.id()).await.unwrap(),
        "marking again is fine"
    );
    assert_eq!(store.unread_count(&alice).await.unwrap(), 0);
    assert_eq!(
        store.unread_count(&bob).await.unwrap(),
        2,
        "alice reading a broadcast doesn't read it for bob"
    );
    assert!(
        !store.mark_read(&alice, to_bob.id()).await.unwrap(),
        "not in alice's inbox"
    );
    assert_eq!(store.unread_count(&bob).await.unwrap(), 2);
    let elsewhere = Recipient::new(tenant("elsewhere"), "bob");
    assert!(
        !store.mark_read(&elsewhere, to_bob.id()).await.unwrap(),
        "nor in another tenant's bob's"
    );
}

/// "Read all" stops at the tenant head: later notifications stay unread,
/// whatever cursor the client sends.
pub async fn read_all_is_capped_at_the_head<S: NotificationStore>(store: S) {
    let t = tenant("readall");
    let alice = Recipient::new(t.clone(), "alice");
    let first = put(&store, event(&t, Target::user("alice"), 1)).await;
    let second = put(&store, event(&t, Target::user("alice"), 2)).await;
    let through = store
        .mark_all_read(&alice, Some(cursor(&first)))
        .await
        .unwrap();
    assert_eq!(through, cursor(&first));
    assert_eq!(store.unread_count(&alice).await.unwrap(), 1);

    let far_future = Cursor::new(cursor(&second).get().saturating_mul(1000).max(1 << 40));
    let capped = store.mark_all_read(&alice, Some(far_future)).await.unwrap();
    assert!(
        capped >= cursor(&second) && capped < far_future,
        "capped at the head"
    );
    assert_eq!(store.unread_count(&alice).await.unwrap(), 0);
    put(&store, event(&t, Target::user("alice"), 3)).await;
    assert_eq!(
        store.unread_count(&alice).await.unwrap(),
        1,
        "a later notification isn't pre-read"
    );
    let all = store.mark_all_read(&alice, None).await.unwrap();
    assert!(all > capped, "without a cursor: everything up to the head");
    assert_eq!(store.unread_count(&alice).await.unwrap(), 0);
}

/// Relays everything an outbox holds for `tenants`, if there is one, so
/// that retention may drop it.
async fn relay_all<S: NotificationStore>(store: &S, tenants: &[&TenantId], expected: usize) {
    let Some(outbox) = store.outbox() else {
        return;
    };
    let mut lease = tokio::time::timeout(crate::support::WAIT, outbox.acquire())
        .await
        .expect("the outbox lease is free")
        .unwrap();
    let deadline = Deadline::new("the outbox to hand over every event");
    let mut relayed = 0;
    while relayed < expected {
        let batch = lease.next_batch().await.unwrap();
        relayed += batch
            .iter()
            .filter(|event| tenants.contains(&event.tenant()))
            .count();
        lease.commit(&batch).await.unwrap();
        if relayed < expected {
            deadline.tick().await;
        }
    }
}

/// Takes batches from `lease` (committing each) until `done` says so.
async fn take_until(
    lease: &mut Box<dyn OutboxLease>,
    what: &'static str,
    keep: impl Fn(&Arc<NotificationEvent>) -> bool,
    done: impl Fn(&[Arc<NotificationEvent>]) -> bool,
) -> Vec<Arc<NotificationEvent>> {
    let deadline = Deadline::new(what);
    let mut taken = Vec::new();
    loop {
        let batch = lease.next_batch().await.unwrap();
        taken.extend(batch.iter().filter(|e| keep(e)).cloned());
        lease.commit(&batch).await.unwrap();
        if done(&taken) {
            return taken;
        }
        deadline.tick().await;
    }
}

/// `prune` drops notifications created before the cutoff, with their
/// idempotency keys, and keeps the rest.
pub async fn prune_removes_old_notifications_and_their_keys<S: NotificationStore>(store: S) {
    let t = tenant("prune");
    let alice = Recipient::new(t.clone(), "alice");
    let old = now() - chrono::Duration::days(2);
    for i in 0..2 {
        let key = format!("old-{i}");
        persist(
            &store,
            event_at(&t, Target::user("alice"), i, old),
            Some(&key),
        )
        .await;
    }
    // A tenant whose every notification goes: its head must not fall back,
    // or clients' cursors would look like ones the store never issued.
    let gone = tenant("gone");
    let last_of_gone = put(&store, event_at(&gone, Target::broadcast(), 1, old)).await;
    let fresh = put(&store, event(&t, Target::user("alice"), 9)).await;
    relay_all(&store, &[&t, &gone], 4).await;

    let pruned = store
        .prune(Utc::now() - chrono::Duration::days(1))
        .await
        .unwrap();
    assert!(pruned >= 3, "every old notification pruned, got {pruned}");
    assert!(
        store.head(&gone).await.unwrap() >= cursor(&last_of_gone),
        "the head never decreases, retention included"
    );
    assert!(store.head(&t).await.unwrap() >= cursor(&fresh));
    let left = store.replay(&alice, None, 100).await.unwrap();
    assert_eq!(ids(&left), vec![fresh.id()], "the fresh one stays");
    let inbox = store.inbox(&alice, &InboxQuery::default()).await.unwrap();
    assert_eq!(inbox.len(), 1);
    let reused = persist(&store, event(&t, Target::user("alice"), 10), Some("old-0")).await;
    assert!(
        matches!(reused, PersistOutcome::Created(_)),
        "a pruned notification's key can be used again"
    );
}

/// The relay gets each tenant's events in cursor order, and after a commit
/// and a new lease, only what came since.
pub async fn outbox_relays_each_tenant_in_cursor_order_and_resumes<S: NotificationStore>(store: S) {
    let Some(outbox) = store.outbox() else {
        return;
    };
    let (a, b) = (tenant("a"), tenant("b"));
    let mut expected = Vec::new();
    for i in 0..10 {
        expected.push(put(&store, event(&a, Target::broadcast(), i)).await);
        expected.push(put(&store, event(&b, Target::broadcast(), i)).await);
    }
    let ours = |event: &Arc<NotificationEvent>| *event.tenant() == a || *event.tenant() == b;

    let mut lease = outbox.acquire().await.unwrap();
    let relayed = take_until(&mut lease, "20 events from the outbox", ours, |taken| {
        taken.len() >= 20
    })
    .await;
    assert_eq!(relayed.len(), 20, "each event once");
    for t in [&a, &b] {
        let order: Vec<Cursor> = relayed
            .iter()
            .filter(|e| e.tenant() == t)
            .map(|e| cursor(e))
            .collect();
        let mut sorted = order.clone();
        sorted.sort();
        assert_eq!(order, sorted, "tenant {t}: in cursor order");
    }
    let expected_ids: BTreeSet<_> = expected.iter().map(|e| e.id()).collect();
    let relayed_ids: BTreeSet<_> = relayed.iter().map(|e| e.id()).collect();
    assert_eq!(relayed_ids, expected_ids);
    drop(lease);

    let later = put(&store, event(&a, Target::broadcast(), 99)).await;
    let mut lease = outbox.acquire().await.unwrap();
    let resumed = take_until(
        &mut lease,
        "the event persisted after the commit",
        ours,
        |taken| taken.iter().any(|e| e.id() == later.id()),
    )
    .await;
    assert_eq!(
        ids(&resumed),
        vec![later.id()],
        "committed events aren't handed out again"
    );
}

/// Only one lease at a time; it frees when dropped.
pub async fn outbox_lease_is_exclusive<S: NotificationStore>(store: S) {
    let Some(outbox) = store.outbox() else {
        return;
    };
    let first = outbox.acquire().await.unwrap();
    let second = tokio::spawn({
        let outbox = Arc::clone(&outbox);
        async move { outbox.acquire().await.map(|_| ()) }
    });
    tokio::time::sleep(QUIET).await;
    assert!(
        !second.is_finished(),
        "a second lease while the first is held"
    );
    drop(first);
    tokio::time::timeout(crate::support::WAIT, second)
        .await
        .expect("the lease is free once dropped")
        .unwrap()
        .unwrap();
}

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

fn endpoint(tenant: &TenantId, id: &str) -> WebhookEndpoint {
    let at = now();
    WebhookEndpoint {
        id: id.into(),
        tenant: tenant.clone(),
        url: format!("https://hooks.example.com/{id}"),
        description: String::new(),
        event_types: vec!["ORDER_*".into()],
        enabled: true,
        secret: "whsec_a2l0".into(),
        previous_secret: None,
        previous_secret_expires_at: None,
        created_at: at,
        updated_at: at,
    }
}

/// Endpoints are scoped to their tenant, capped atomically, and updated
/// optimistically.
pub async fn webhook_endpoints_stay_in_their_tenant_and_limit<S: NotificationStore>(store: S) {
    let Some(endpoints) = store.webhook_endpoints() else {
        return;
    };
    let (t, other) = (tenant("hooks"), tenant("other"));
    let creates: Vec<_> = (0..6)
        .map(|i| {
            let (endpoints, t) = (Arc::clone(&endpoints), t.clone());
            tokio::spawn(async move {
                endpoints
                    .create(&endpoint(&t, &format!("wh_kit{i}")), 3)
                    .await
                    .unwrap()
            })
        })
        .collect();
    let mut created = 0;
    for create in creates {
        created += usize::from(create.await.unwrap());
    }
    assert_eq!(created, 3, "the limit holds under concurrent creates");
    let listed = endpoints.list(&t).await.unwrap();
    assert_eq!(listed.len(), 3);
    assert!(endpoints.list(&other).await.unwrap().is_empty());
    let id = listed[0].id.clone();
    assert!(
        endpoints.get(&other, &id).await.unwrap().is_none(),
        "another tenant can't read it"
    );
    assert!(
        !endpoints.delete(&other, &id).await.unwrap(),
        "or delete it"
    );

    let current = endpoints.get(&t, &id).await.unwrap().unwrap();
    let mut changed = current.clone();
    changed.url = "https://hooks.example.com/changed".into();
    changed.enabled = false;
    changed.updated_at = current.updated_at + chrono::Duration::milliseconds(5);
    assert!(
        endpoints
            .update(&changed, current.updated_at)
            .await
            .unwrap()
    );
    let mut stale = current.clone();
    stale.url = "https://hooks.example.com/stale".into();
    stale.updated_at = current.updated_at + chrono::Duration::milliseconds(9);
    assert!(
        !endpoints.update(&stale, current.updated_at).await.unwrap(),
        "an update from a stale read is refused"
    );
    let stored = endpoints.get(&t, &id).await.unwrap().unwrap();
    assert_eq!(stored.url, "https://hooks.example.com/changed");
    assert!(!stored.enabled);
    assert_eq!(stored.secret, current.secret);
    assert_eq!(stored.event_types, ["ORDER_*"]);

    assert!(endpoints.delete(&t, &id).await.unwrap());
    assert!(!endpoints.delete(&t, &id).await.unwrap());
    assert!(
        endpoints
            .create(&endpoint(&t, "wh_again"), 3)
            .await
            .unwrap(),
        "a deleted endpoint frees its place"
    );
}
