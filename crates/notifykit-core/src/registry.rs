use std::{
    fmt,
    sync::{
        Arc, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

use dashmap::{DashMap, mapref::entry::Entry};
use notifykit_types::{NotificationEvent, Recipient, Target};
use tokio::sync::{
    mpsc::{self, error::TrySendError},
    watch,
};
use tokio_util::sync::CancellationToken;

/// Node-local identifier of one live connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConnectionId(u64);

impl ConnectionId {
    pub const fn get(self) -> u64 {
        self.0
    }
}

struct Slot {
    id: ConnectionId,
    tx: mpsc::Sender<Arc<NotificationEvent>>,
    cancel: CancellationToken,
}

/// Live connections on this node, indexed by recipient.
///
/// Locking rules (DashMap shards are sync `RwLock`s):
/// * nothing here ever `.await`s while holding a shard guard;
/// * delivery uses `try_send`, so a slow client can never block fan-out;
/// * removals are collected during iteration and applied after the guards
///   are released, because writing to a shard we hold a read guard on would
///   deadlock.
pub struct ConnectionRegistry {
    // Most users hold one to three connections, so a small Vec per recipient
    // is cheaper than a nested map: a DashMap allocates `4 * num_cpus` shards,
    // which would cost kilobytes per connected user.
    connections: DashMap<Recipient, Vec<Slot>>,
    queue_capacity: usize,
    next_id: AtomicU64,
    active: AtomicU64,
    evicted_total: AtomicU64,
    /// Parent of every connection's token. Cancelling it closes every
    /// connection, including ones registered afterwards.
    closed: CancellationToken,
    /// Resync epoch. Bumping it tells every connection that events may have
    /// been lost upstream and it must re-read the store.
    resync: watch::Sender<u64>,
}

/// What a single [`ConnectionRegistry::dispatch`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DispatchOutcome {
    /// Connections the event was queued for.
    pub delivered: usize,
    /// Connections disconnected because their queue was full.
    pub evicted: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RegistryStats {
    pub active_connections: u64,
    pub evicted_total: u64,
    /// Times every connection was asked to re-read the store because the
    /// broker reported a gap.
    pub resyncs_total: u64,
}

enum Removal {
    SlowConsumer,
    Stale,
}

impl ConnectionRegistry {
    /// `queue_capacity` is the number of events buffered per connection
    /// before it is considered a slow consumer.
    pub fn new(queue_capacity: usize) -> Self {
        Self {
            connections: DashMap::new(),
            queue_capacity: queue_capacity.max(1),
            next_id: AtomicU64::new(1),
            active: AtomicU64::new(0),
            evicted_total: AtomicU64::new(0),
            closed: CancellationToken::new(),
            resync: watch::channel(0).0,
        }
    }

    pub fn register(self: &Arc<Self>, recipient: Recipient) -> Registration {
        let id = ConnectionId(self.next_id.fetch_add(1, Ordering::Relaxed));
        let (tx, rx) = mpsc::channel(self.queue_capacity);
        let cancel = self.closed.child_token();
        self.connections
            .entry(recipient.clone())
            .or_default()
            .push(Slot {
                id,
                tx,
                cancel: cancel.clone(),
            });
        self.active.fetch_add(1, Ordering::Relaxed);
        metrics::gauge!(crate::metrics::CONNECTIONS_ACTIVE).increment(1.0);
        metrics::counter!(crate::metrics::CONNECTIONS_OPENED_TOTAL).increment(1);
        Registration {
            id,
            recipient,
            rx,
            cancel,
            resync: self.resync.subscribe(),
            registry: Arc::downgrade(self),
        }
    }

    /// Queues `event` for every local connection it addresses.
    pub fn dispatch(&self, event: &Arc<NotificationEvent>) -> DispatchOutcome {
        let mut outcome = DispatchOutcome::default();
        let mut removals = Vec::new();
        let tenant = event.tenant();

        match event.target() {
            Target::User { id } => {
                let recipient = Recipient::new(tenant.clone(), id.clone());
                self.deliver_to(&recipient, event, &mut outcome, &mut removals);
            }
            Target::Users { ids } => {
                for id in ids {
                    let recipient = Recipient::new(tenant.clone(), id.clone());
                    self.deliver_to(&recipient, event, &mut outcome, &mut removals);
                }
            }
            Target::Broadcast => {
                // O(all local connections). Fine while tenant broadcasts are
                // rare; a per-tenant index is the upgrade path if they aren't.
                for entry in self.connections.iter() {
                    if &entry.key().tenant == tenant {
                        deliver(
                            entry.key(),
                            entry.value(),
                            event,
                            &mut outcome,
                            &mut removals,
                        );
                    }
                }
            }
        }

        // All shard guards are released at this point.
        for (recipient, id, reason) in removals {
            if self.remove(&recipient, id) && matches!(reason, Removal::SlowConsumer) {
                self.evicted_total.fetch_add(1, Ordering::Relaxed);
                metrics::counter!(crate::metrics::CONNECTIONS_EVICTED_TOTAL).increment(1);
                outcome.evicted += 1;
            }
        }
        outcome
    }

    /// Closes every connection, now and in the future.
    pub fn close_all(&self) {
        self.closed.cancel();
    }

    /// Asks every current connection to re-read the store from its last
    /// position, without disconnecting it. Used when the broker reports that
    /// events may have been lost.
    pub fn resync_all(&self) {
        self.resync.send_modify(|epoch| *epoch += 1);
    }

    pub fn stats(&self) -> RegistryStats {
        RegistryStats {
            active_connections: self.active.load(Ordering::Relaxed),
            evicted_total: self.evicted_total.load(Ordering::Relaxed),
            resyncs_total: *self.resync.borrow(),
        }
    }

    fn deliver_to(
        &self,
        recipient: &Recipient,
        event: &Arc<NotificationEvent>,
        outcome: &mut DispatchOutcome,
        removals: &mut Vec<(Recipient, ConnectionId, Removal)>,
    ) {
        if let Some(slots) = self.connections.get(recipient) {
            deliver(recipient, &slots, event, outcome, removals);
        }
    }

    /// Removes one connection and cancels it. Returns whether it was present.
    fn remove(&self, recipient: &Recipient, id: ConnectionId) -> bool {
        let Entry::Occupied(mut entry) = self.connections.entry(recipient.clone()) else {
            return false;
        };
        let slots = entry.get_mut();
        let Some(index) = slots.iter().position(|slot| slot.id == id) else {
            return false;
        };
        slots.swap_remove(index).cancel.cancel();
        if slots.is_empty() {
            entry.remove();
        }
        self.active.fetch_sub(1, Ordering::Relaxed);
        metrics::gauge!(crate::metrics::CONNECTIONS_ACTIVE).decrement(1.0);
        true
    }
}

fn deliver(
    recipient: &Recipient,
    slots: &[Slot],
    event: &Arc<NotificationEvent>,
    outcome: &mut DispatchOutcome,
    removals: &mut Vec<(Recipient, ConnectionId, Removal)>,
) {
    for slot in slots {
        if slot.cancel.is_cancelled() {
            continue;
        }
        match slot.tx.try_send(Arc::clone(event)) {
            Ok(()) => outcome.delivered += 1,
            // The client can't keep up. Buffering without bound would let one
            // slow client exhaust memory, and waiting would stall fan-out for
            // everyone, so it is disconnected instead. It reconnects with its
            // last cursor and durable events are replayed from the store.
            Err(TrySendError::Full(_)) => {
                removals.push((recipient.clone(), slot.id, Removal::SlowConsumer));
            }
            Err(TrySendError::Closed(_)) => {
                removals.push((recipient.clone(), slot.id, Removal::Stale));
            }
        }
    }
}

impl fmt::Debug for ConnectionRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionRegistry")
            .field("queue_capacity", &self.queue_capacity)
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

/// What [`Registration::recv`] yields.
#[derive(Debug)]
pub enum Delivery {
    Event(Arc<NotificationEvent>),
    /// Events for this connection may have been lost upstream; the store
    /// must be re-read from the connection's last position.
    Resync,
}

/// One registered connection: its event queue and lifecycle.
///
/// Dropping it unregisters the connection (RAII), so a transport only has to
/// drop it when the client goes away.
#[derive(Debug)]
pub struct Registration {
    id: ConnectionId,
    recipient: Recipient,
    rx: mpsc::Receiver<Arc<NotificationEvent>>,
    cancel: CancellationToken,
    resync: watch::Receiver<u64>,
    registry: Weak<ConnectionRegistry>,
}

impl Registration {
    pub fn id(&self) -> ConnectionId {
        self.id
    }

    pub fn recipient(&self) -> &Recipient {
        &self.recipient
    }

    /// Evicted as a slow consumer, or the engine is shutting down.
    pub fn is_closed(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// A queued event, without waiting. Ignores resync requests; for
    /// polling consumers and benchmarks, not for transports.
    pub fn try_recv(&mut self) -> Option<Arc<NotificationEvent>> {
        self.rx.try_recv().ok()
    }

    /// Next queued event or resync request, or `None` once the connection is
    /// closed. Events still queued at close time are dropped on purpose: a
    /// closed connection should go away promptly, not drain a backlog first.
    ///
    /// A resync is reported before queued events. The events behind it are
    /// then either replayed from the store or skipped as duplicates.
    pub async fn recv(&mut self) -> Option<Delivery> {
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => None,
            Ok(()) = self.resync.changed() => Some(Delivery::Resync),
            event = self.rx.recv() => event.map(Delivery::Event),
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(registry) = self.registry.upgrade() {
            registry.remove(&self.recipient, self.id);
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use notifykit_types::{EventType, NotificationId, TenantId};
    use serde_json::value::RawValue;

    use super::*;

    fn event(tenant: &str, target: Target) -> Arc<NotificationEvent> {
        Arc::new(NotificationEvent::new(
            NotificationId::new(),
            TenantId::new(tenant),
            target,
            EventType::new("TEST"),
            Utc::now(),
            RawValue::NULL.to_owned(),
        ))
    }

    fn registry(capacity: usize) -> Arc<ConnectionRegistry> {
        Arc::new(ConnectionRegistry::new(capacity))
    }

    #[tokio::test]
    async fn delivers_only_to_addressed_users() {
        let registry = registry(8);
        let mut alice = registry.register(Recipient::new("t", "alice"));
        let mut alice_2 = registry.register(Recipient::new("t", "alice"));
        let mut bob = registry.register(Recipient::new("t", "bob"));

        let outcome = registry.dispatch(&event("t", Target::user("alice")));
        assert_eq!(outcome.delivered, 2);
        assert!(alice.recv().await.is_some());
        assert!(alice_2.recv().await.is_some());
        assert!(bob.rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn broadcast_is_scoped_to_one_tenant() {
        let registry = registry(8);
        let mut a = registry.register(Recipient::new("tenant-a", "u"));
        let mut b = registry.register(Recipient::new("tenant-b", "u"));

        let outcome = registry.dispatch(&event("tenant-a", Target::broadcast()));
        assert_eq!(outcome.delivered, 1);
        assert!(a.recv().await.is_some());
        assert!(b.rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn slow_consumer_is_evicted_without_affecting_others() {
        let registry = registry(1);
        let mut slow = registry.register(Recipient::new("t", "u"));
        let mut fast = registry.register(Recipient::new("t", "v"));

        let first = registry.dispatch(&event("t", Target::users(["u", "v"])));
        assert_eq!(
            first,
            DispatchOutcome {
                delivered: 2,
                evicted: 0
            }
        );
        assert!(fast.recv().await.is_some());

        // `slow` never read, so its single slot is still full.
        let second = registry.dispatch(&event("t", Target::users(["u", "v"])));
        assert_eq!(
            second,
            DispatchOutcome {
                delivered: 1,
                evicted: 1
            }
        );
        assert!(slow.is_closed());
        assert!(
            slow.recv().await.is_none(),
            "evicted connection ends immediately"
        );
        assert!(fast.recv().await.is_some());
        assert_eq!(registry.stats().active_connections, 1);
        assert_eq!(registry.stats().evicted_total, 1);
    }

    #[tokio::test]
    async fn dropping_a_registration_unregisters_it() {
        let registry = registry(8);
        let registration = registry.register(Recipient::new("t", "u"));
        assert_eq!(registry.stats().active_connections, 1);
        drop(registration);
        assert_eq!(registry.stats().active_connections, 0);
        assert!(registry.connections.is_empty());
        assert_eq!(
            registry.dispatch(&event("t", Target::user("u"))).delivered,
            0
        );
    }

    #[tokio::test]
    async fn resync_reaches_every_connection_once() {
        let registry = registry(8);
        let mut a = registry.register(Recipient::new("t", "a"));
        let mut b = registry.register(Recipient::new("t", "b"));
        registry.dispatch(&event("t", Target::user("a")));

        registry.resync_all();
        assert!(
            matches!(a.recv().await, Some(Delivery::Resync)),
            "resync first"
        );
        assert!(matches!(a.recv().await, Some(Delivery::Event(_))));
        assert!(matches!(b.recv().await, Some(Delivery::Resync)));
        assert_eq!(registry.stats().resyncs_total, 1);

        // Connections registered after a resync don't see it.
        let mut c = registry.register(Recipient::new("t", "c"));
        registry.dispatch(&event("t", Target::user("c")));
        assert!(matches!(c.recv().await, Some(Delivery::Event(_))));
    }

    #[tokio::test]
    async fn close_all_closes_existing_and_future_connections() {
        let registry = registry(8);
        let mut before = registry.register(Recipient::new("t", "u"));
        registry.close_all();
        let mut after = registry.register(Recipient::new("t", "u"));
        assert!(before.recv().await.is_none());
        assert!(after.recv().await.is_none());
    }
}
