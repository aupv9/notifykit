use notifykit_types::{Cursor, ValidationError};

pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

#[derive(Debug, thiserror::Error)]
pub enum BrokerError {
    /// The subscriber fell behind and the broker dropped events for it.
    #[error("subscriber lagged behind and missed {skipped} events")]
    Lagged { skipped: u64 },

    /// The subscription was lost and has been re-established. Anything
    /// published in between was not received.
    #[error("subscription was interrupted and restored; events may have been missed")]
    Interrupted,

    #[error("broker is closed")]
    Closed,

    #[error("broker backend error: {0}")]
    Backend(#[source] BoxError),
}

impl BrokerError {
    /// Whether this item in a subscription stream means events between the
    /// previous and the next item may be missing.
    pub fn is_gap(&self) -> bool {
        matches!(self, Self::Lagged { .. } | Self::Interrupted)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("storage backend error: {0}")]
    Backend(#[source] BoxError),
}

#[derive(Debug, thiserror::Error)]
pub enum SendError {
    /// The tenant sends faster than its limit on this node allows (see
    /// [`TenantLimits`](crate::TenantLimits)). Nothing was stored or sent;
    /// the same notification fits after `retry_after`.
    #[error(
        "the tenant is over its publish rate limit; retry in {} ms",
        retry_after.as_millis().max(1)
    )]
    RateLimited { retry_after: std::time::Duration },

    #[error(transparent)]
    Invalid(#[from] ValidationError),

    #[error("payload is {size} bytes; the limit is {limit}")]
    PayloadTooLarge { size: usize, limit: usize },

    #[error(transparent)]
    Storage(#[from] StorageError),

    #[error(transparent)]
    Broker(#[from] BrokerError),

    #[error("notification engine is shut down")]
    ShutDown,

    /// Only durable notifications can be written inside a caller's
    /// transaction: an ephemeral one would have to be published before the
    /// transaction's outcome is known.
    #[error("only durable notifications can be sent inside a transaction")]
    NotDurable,

    /// The notification asks for a channel this engine doesn't have.
    #[error("channel {0:?} is not configured")]
    ChannelUnavailable(String),
}

#[derive(Debug, thiserror::Error)]
pub enum InboxError {
    #[error(transparent)]
    Invalid(#[from] ValidationError),

    #[error(transparent)]
    Storage(#[from] StorageError),
}

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error(transparent)]
    Invalid(#[from] ValidationError),

    #[error(transparent)]
    Storage(#[from] StorageError),

    /// The broker couldn't start delivering this recipient's events.
    #[error(transparent)]
    Broker(#[from] BrokerError),

    #[error("notification engine is shut down")]
    ShutDown,

    /// This node isn't a gateway (see `Roles`).
    #[error("this node doesn't hold client connections")]
    NotGateway,

    /// The resume cursor is ahead of every notification the store has for
    /// the tenant, so this store never issued it: the store was restored
    /// from a backup, or the cursor belongs to another tenant. Resuming
    /// from it would skip every notification up to it, so the client should
    /// reconnect without it and reload its inbox.
    #[error("cursor {cursor} is ahead of the tenant's newest notification ({head})")]
    UnknownCursor { cursor: Cursor, head: Cursor },

    /// The tenant already holds as many live connections on this node as
    /// its limit allows (see [`TenantLimits`](crate::TenantLimits)). Retry
    /// later, ideally on another node.
    #[error("the tenant already holds {limit} live connections on this node, its limit")]
    TooManyConnections { limit: u32 },
}

#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error("no event broker configured")]
    MissingBroker,

    #[error("no notification store configured")]
    MissingStore,

    #[error("failed to subscribe to the broker: {0}")]
    Subscribe(#[from] BrokerError),

    #[error("two channels are named {0:?}")]
    DuplicateChannel(String),

    /// Channels need a store with delivery queues.
    #[error("channels are configured but the store has no delivery queue")]
    NoDeliveryQueue,
}

/// Errors of the device registry and delivery reports.
#[derive(Debug, thiserror::Error)]
pub enum DeliveryError {
    #[error(transparent)]
    Invalid(#[from] ValidationError),

    #[error("invalid device: {0}")]
    InvalidDevice(String),

    /// The engine has no channels (or its store no delivery queue).
    #[error("external delivery is not enabled")]
    Disabled,

    #[error(transparent)]
    Storage(#[from] StorageError),
}
