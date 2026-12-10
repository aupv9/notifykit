//! What a [`NotificationStore`] promises, and its optional parts.

mod deliveries;
mod outbox;
mod webhooks;

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use chrono::Utc;
use notifykit_core::{InboxQuery, NotificationStore, PersistOutcome};
use notifykit_types::{Cursor, NotificationEvent, Recipient, Target};

use crate::support::{event, event_at, ids, n, now, tenant};

pub use self::{
    deliveries::{
        deliveries_complete_once_per_attempt, device_destinations_expand_and_tokens_have_one_owner,
        dispatches_are_queued_with_the_notification_and_leased,
    },
    outbox::{outbox_lease_is_exclusive, outbox_relays_each_tenant_in_cursor_order_and_resumes},
    webhooks::webhook_endpoints_stay_in_their_tenant_and_limit,
};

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
    outbox::relay_all(&store, &[&t, &gone], 4).await;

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
