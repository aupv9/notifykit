//! The outbox, when a store has one: what the relay is handed, and its
//! lease.

use std::{collections::BTreeSet, sync::Arc};

use notifykit_core::{NotificationStore, OutboxLease};
use notifykit_types::{Cursor, NotificationEvent, Target, TenantId};

use super::{cursor, put};
use crate::support::{Deadline, QUIET, event, ids, tenant};

/// Relays everything an outbox holds for `tenants`, if there is one, so
/// that retention may drop it.
pub(super) async fn relay_all<S: NotificationStore>(
    store: &S,
    tenants: &[&TenantId],
    expected: usize,
) {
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
