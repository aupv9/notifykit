use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use notifykit_types::{Cursor, NotificationEvent, NotificationId, Recipient, TenantId};

use crate::{DeliveryQueue, InboxItem, InboxQuery, Outbox, SendReceipt, StorageError};

/// Result of [`NotificationStore::persist`].
#[derive(Debug, Clone)]
pub enum PersistOutcome {
    /// Newly stored, with its cursor assigned.
    Created(Arc<NotificationEvent>),
    /// The idempotency key was already used; this is the original event.
    Duplicate(Arc<NotificationEvent>),
}

impl PersistOutcome {
    pub fn event(&self) -> &Arc<NotificationEvent> {
        match self {
            Self::Created(event) | Self::Duplicate(event) => event,
        }
    }

    pub fn receipt(&self) -> SendReceipt {
        SendReceipt {
            id: self.event().id(),
            cursor: self.event().cursor(),
            duplicate: matches!(self, Self::Duplicate(_)),
        }
    }
}

/// Durable notification storage.
///
/// Contract:
/// * Cursors are ordered **per tenant**; cursors of different tenants are
///   never compared. `persist` assigns a cursor strictly greater than every
///   cursor of that tenant already visible to `replay` and `head`.
/// * Idempotency keys are scoped to the tenant. A repeated key returns the
///   original event and stores nothing.
/// * `replay` returns events addressed to `recipient` (including tenant
///   broadcasts) with cursor `> after`, in cursor order, at most `limit`.
/// * `head` returns a cursor `C` such that every event of `tenant` persisted
///   after the call has a cursor `> C`, and every cursor already assigned is
///   `<= C`; it never decreases, retention included. A fresh connection uses
///   it as its resume point, so it can recover events it misses before
///   receiving any durable event, and a resume cursor above it is refused
///   as one this store never issued.
/// * A store written by several nodes should provide an [`Outbox`]; see there.
///
/// `notifykit-testkit`'s `store_contract_tests!` checks these promises, and
/// those of the optional parts.
///
/// Inbox and read state:
/// * A notification is in a user's inbox if it targets them (directly or in
///   a list) or is a broadcast to their tenant.
/// * It is read if it was marked read individually, or its cursor is at or
///   below the user's "read all" watermark. Read state lives with the store,
///   so it is shared by all of a user's devices.
///
/// Retention: `prune` deletes notifications created before a cutoff, with
/// their inbox entries, read marks and idempotency keys. Stores with an
/// outbox must keep anything not relayed yet.
#[async_trait]
pub trait NotificationStore: Send + Sync + 'static {
    async fn persist(
        &self,
        event: NotificationEvent,
        idempotency_key: Option<&str>,
    ) -> Result<PersistOutcome, StorageError>;

    async fn replay(
        &self,
        recipient: &Recipient,
        after: Option<Cursor>,
        limit: usize,
    ) -> Result<Vec<Arc<NotificationEvent>>, StorageError>;

    async fn head(&self, tenant: &TenantId) -> Result<Cursor, StorageError>;

    /// Newest first.
    async fn inbox(
        &self,
        recipient: &Recipient,
        query: &InboxQuery,
    ) -> Result<Vec<InboxItem>, StorageError>;

    async fn unread_count(&self, recipient: &Recipient) -> Result<u64, StorageError>;

    /// Idempotent. `false` if there is no such notification in the
    /// recipient's inbox, including when it belongs to someone else.
    async fn mark_read(
        &self,
        recipient: &Recipient,
        id: NotificationId,
    ) -> Result<bool, StorageError>;

    /// Marks everything up to `through` as read (default and upper bound: the
    /// tenant head, so a bogus cursor can't pre-read future notifications).
    /// Returns the watermark now in effect.
    async fn mark_all_read(
        &self,
        recipient: &Recipient,
        through: Option<Cursor>,
    ) -> Result<Cursor, StorageError>;

    /// Deletes notifications created before `created_before`; returns how many.
    async fn prune(&self, created_before: DateTime<Utc>) -> Result<u64, StorageError>;

    /// `Some` if durable events must be published by an ordered relay rather
    /// than by the node that accepted them.
    fn outbox(&self) -> Option<Arc<dyn Outbox>> {
        None
    }

    /// `Some` if the store can queue external deliveries (channels).
    fn deliveries(&self) -> Option<Arc<dyn DeliveryQueue>> {
        None
    }

    /// `Some` if the store can keep tenants' own webhook endpoints.
    fn webhook_endpoints(&self) -> Option<Arc<dyn crate::webhooks::WebhookEndpoints>> {
        None
    }
}
