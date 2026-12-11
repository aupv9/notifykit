//! The engine: [`NotifyKit`], made by a [`NotifyKitBuilder`], accepts
//! notifications and serves [`Connection`]s.

mod builder;
mod connection;
mod send;
mod tasks;

use std::{
    fmt,
    sync::{Arc, Mutex, PoisonError, atomic::AtomicU8},
    time::Duration,
};

use notifykit_types::{Cursor, NotificationId, Recipient, TenantId};
use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub use self::{builder::NotifyKitBuilder, connection::Connection};
use crate::{
    ConnectionRegistry, DeliveryError, DeliveryQueue, DeliveryReport, Device, EventBroker,
    InboxError, InboxItem, InboxQuery, NotificationStore, RegistryStats, RelayStatus, StorageError,
    TenantLimits, delivery, interest::Interest, limits::Limiter, metrics::store_call,
};

/// Engine tuning knobs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct EngineConfig {
    /// Events buffered per connection before it is disconnected as a slow
    /// consumer. Memory per idle connection is roughly `capacity * 8` bytes
    /// of pointers; payloads are shared.
    pub connection_queue_capacity: usize,
    /// Largest accepted JSON payload, in bytes.
    pub max_payload_bytes: usize,
    /// Events fetched per store round-trip when a client resumes.
    pub replay_page_size: usize,
    /// Durable notifications older than this are deleted, with their read
    /// state and idempotency keys. `0` keeps them forever. Clients resuming
    /// from a cursor older than this miss what was pruned.
    pub retention_secs: u64,
    /// How often the node in charge prunes.
    pub prune_interval_secs: u64,
    /// With a broker that supports watching (targeted routing), how long a
    /// user's keys stay subscribed after their last connection closes, so
    /// reconnecting clients don't cause subscribe/unsubscribe churn.
    pub watch_linger_secs: u64,
    /// Per-tenant publish rate and connection limits on this node.
    pub limits: TenantLimits,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            connection_queue_capacity: 256,
            max_payload_bytes: 64 * 1024,
            replay_page_size: 500,
            retention_secs: 30 * 24 * 60 * 60,
            prune_interval_secs: 10 * 60,
            watch_linger_secs: 30,
            limits: TenantLimits::default(),
        }
    }
}

impl EngineConfig {
    fn retention(&self) -> Option<Duration> {
        (self.retention_secs > 0).then(|| Duration::from_secs(self.retention_secs))
    }
}

/// Returned by [`NotifyKit::send`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[cfg_attr(feature = "openapi", schema(description = "What the server accepted."))]
pub struct SendReceipt {
    pub id: NotificationId,
    /// Set for durable notifications.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Cursor>,
    /// The idempotency key was seen before; nothing new was stored or sent.
    pub duplicate: bool,
}

/// What a node does besides accepting notifications, which every node can.
///
/// One process can do everything (the default). Separate processes let each
/// part scale on its own signal: gateways on connections, workers on queue
/// lag, API nodes on requests. Splitting needs a store with an outbox
/// (PostgreSQL) and a broker between nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Roles {
    /// Holds client connections: subscribes to the broker and fans events
    /// out to local streams. Without it, [`NotifyKit::connect`] is refused.
    pub gateway: bool,
    /// Background work: the outbox relay, the channel delivery workers and
    /// retention.
    pub worker: bool,
}

impl Default for Roles {
    fn default() -> Self {
        Self {
            gateway: true,
            worker: true,
        }
    }
}

/// The notification engine. Cheap to clone; all clones share one engine.
#[derive(Clone)]
pub struct NotifyKit {
    inner: Arc<Inner>,
}

struct Inner {
    config: EngineConfig,
    broker: Arc<dyn EventBroker>,
    store: Arc<dyn NotificationStore>,
    /// The store has an outbox: durable events are published by the relay,
    /// never by `send`.
    relayed: bool,
    relay_status: Arc<AtomicU8>,
    /// Set when the broker routes by key; see [`EventBroker::supports_watch`].
    interest: Option<Interest>,
    registry: Arc<ConnectionRegistry>,
    limiter: Arc<Limiter>,
    /// Without an outbox, serializes persist+publish of durable events so
    /// they reach the broker in cursor order. Otherwise two concurrent sends
    /// could publish cursors 6 then 5; a client that disconnects after
    /// receiving 6 would resume "after 6" and never see 5. Only correct for a
    /// single node, which is all a store without an outbox supports.
    durable_order: tokio::sync::Mutex<()>,
    channels: Arc<delivery::ChannelSet>,
    /// Set when there are channels.
    deliveries: Option<Arc<dyn DeliveryQueue>>,
    wake: Arc<delivery::Wake>,
    roles: Roles,
    shutdown: CancellationToken,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.registry.close_all();
    }
}

impl NotifyKit {
    pub fn builder() -> NotifyKitBuilder {
        NotifyKitBuilder::default()
    }

    pub fn config(&self) -> &EngineConfig {
        &self.inner.config
    }

    pub fn stats(&self) -> RegistryStats {
        self.inner.registry.stats()
    }

    /// `false` after [`shutdown`](Self::shutdown) or if the broker
    /// subscription died.
    pub fn is_running(&self) -> bool {
        !self.inner.shutdown.is_cancelled()
    }

    pub fn roles(&self) -> Roles {
        self.inner.roles
    }

    /// Whether this node publishes durable events for the cluster.
    pub fn relay_status(&self) -> RelayStatus {
        RelayStatus::load(&self.inner.relay_status)
    }

    /// What became of a durable notification's external deliveries; `None`
    /// if the tenant has no such notification.
    pub async fn delivery_report(
        &self,
        tenant: &TenantId,
        id: NotificationId,
    ) -> Result<Option<DeliveryReport>, DeliveryError> {
        tenant.validate()?;
        let queue = self.delivery_queue()?;
        let mut report = store_call("delivery_report", queue.report(tenant, id)).await?;
        // A device token is a credential to push to someone's phone: show
        // enough to tell devices apart, not enough to use.
        for status in report.iter_mut().flat_map(|r| r.deliveries.iter_mut()) {
            if status.recipient.is_some() {
                status.destination = crate::channel::mask_device(&status.destination);
            }
        }
        Ok(report)
    }

    /// Registers a push device for `owner`, or moves it to them.
    pub async fn register_device(
        &self,
        owner: &Recipient,
        platform: &str,
        token: &str,
    ) -> Result<(), DeliveryError> {
        owner.validate()?;
        crate::channel::validate_device(platform, token).map_err(DeliveryError::InvalidDevice)?;
        let queue = self.delivery_queue()?;
        Ok(store_call(
            "register_device",
            queue.register_device(owner, platform, token),
        )
        .await?)
    }

    /// `false` if `owner` has no such device.
    pub async fn unregister_device(
        &self,
        owner: &Recipient,
        platform: &str,
        token: &str,
    ) -> Result<bool, DeliveryError> {
        owner.validate()?;
        let queue = self.delivery_queue()?;
        Ok(store_call(
            "unregister_device",
            queue.unregister_device(owner, platform, token),
        )
        .await?)
    }

    pub async fn devices(&self, owner: &Recipient) -> Result<Vec<Device>, DeliveryError> {
        owner.validate()?;
        let queue = self.delivery_queue()?;
        Ok(store_call("devices", queue.devices(owner)).await?)
    }

    fn delivery_queue(&self) -> Result<&Arc<dyn DeliveryQueue>, DeliveryError> {
        self.inner
            .deliveries
            .as_ref()
            .ok_or(DeliveryError::Disabled)
    }

    /// A page of `recipient`'s inbox, newest first, with read state.
    pub async fn inbox(
        &self,
        recipient: &Recipient,
        query: &InboxQuery,
    ) -> Result<Vec<InboxItem>, InboxError> {
        recipient.validate()?;
        Ok(store_call("inbox", self.inner.store.inbox(recipient, query)).await?)
    }

    pub async fn unread_count(&self, recipient: &Recipient) -> Result<u64, InboxError> {
        recipient.validate()?;
        Ok(store_call("unread_count", self.inner.store.unread_count(recipient)).await?)
    }

    /// `false` if the notification isn't in `recipient`'s inbox.
    pub async fn mark_read(
        &self,
        recipient: &Recipient,
        id: NotificationId,
    ) -> Result<bool, InboxError> {
        recipient.validate()?;
        Ok(store_call("mark_read", self.inner.store.mark_read(recipient, id)).await?)
    }

    /// Marks everything up to `through` (default: everything so far) as read.
    pub async fn mark_all_read(
        &self,
        recipient: &Recipient,
        through: Option<Cursor>,
    ) -> Result<Cursor, InboxError> {
        recipient.validate()?;
        Ok(store_call(
            "mark_all_read",
            self.inner.store.mark_all_read(recipient, through),
        )
        .await?)
    }

    /// Deletes durable notifications older than the configured retention.
    /// Runs periodically on the node in charge; exposed for ops and tests.
    pub async fn prune(&self) -> Result<u64, StorageError> {
        match self.inner.config.retention() {
            Some(retention) => tasks::prune_once(self.inner.store.as_ref(), retention).await,
            None => Ok(0),
        }
    }

    /// Stops accepting work and closes every live connection, so clients
    /// reconnect elsewhere during a rolling deploy. Releases the relay lease,
    /// so another node can take over immediately.
    pub async fn shutdown(&self) {
        self.inner.shutdown.cancel();
        self.inner.registry.close_all();
        let tasks = std::mem::take(
            &mut *self
                .inner
                .tasks
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        for task in tasks {
            let _ = task.await;
        }
    }
}

impl fmt::Debug for NotifyKit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NotifyKit")
            .field("config", &self.inner.config)
            .field("running", &self.is_running())
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}
