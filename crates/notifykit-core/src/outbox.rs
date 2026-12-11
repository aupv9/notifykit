use std::sync::Arc;

use async_trait::async_trait;
use notifykit_types::NotificationEvent;

use crate::StorageError;

/// Committed durable events waiting to be published, for stores that several
/// nodes write to.
///
/// The engine relies on one invariant: within a tenant, durable events reach
/// connections in cursor order. Connections skip anything at or below their
/// position, so an out-of-order event would be dropped as a duplicate. The
/// node that accepted a request cannot guarantee that order once there are
/// several nodes: node 1 may commit cursor 5 and node 2 cursor 6, and node
/// 2's publish can still overtake node 1's.
///
/// So when a store provides an outbox, [`NotifyKit::send`](crate::NotifyKit::send)
/// only persists durable notifications. A relay publishes them: exactly one
/// node at a time holds the lease, and it publishes each tenant's events in
/// cursor order, resuming from a stored checkpoint after a failover.
#[async_trait]
pub trait Outbox: Send + Sync + 'static {
    /// Waits until this node may relay. The lease is exclusive until it is
    /// dropped or one of its methods fails.
    async fn acquire(&self) -> Result<Box<dyn OutboxLease>, StorageError>;
}

#[async_trait]
pub trait OutboxLease: Send {
    /// Committed events not relayed yet, in cursor order within each tenant.
    /// Waits for new events up to an implementation-defined interval and may
    /// return an empty batch.
    async fn next_batch(&mut self) -> Result<Vec<Arc<NotificationEvent>>, StorageError>;

    /// Records that `batch` (the last result of `next_batch`) was published.
    async fn commit(&mut self, batch: &[Arc<NotificationEvent>]) -> Result<(), StorageError>;

    /// Tells the store this node still leads while it waits on something
    /// else (the relay calls it between retries while the broker fails), or
    /// finds out it no longer does. A store that ends a silent leader's
    /// lease, so a frozen process can't hold it, needs this to keep a live
    /// but waiting one. The default does nothing.
    async fn keep_alive(&mut self) -> Result<(), StorageError> {
        Ok(())
    }
}
