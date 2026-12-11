//! NotifyKit engine.
//!
//! * [`EventBroker`] moves events between nodes (in-memory, Redis, NATS, ...).
//! * [`NotificationStore`] persists durable events and replays them.
//! * [`ConnectionRegistry`] holds the live connections of *this* node and fans
//!   events out to them through bounded per-connection queues.
//! * [`NotifyKit`] ties them together and defines the delivery semantics.
//!
//! Transports (SSE, WebSocket) sit on top of [`NotifyKit::connect`] and never
//! talk to brokers or stores directly.

mod broker;
pub mod channel;
mod delivery;
mod engine;
mod error;
mod inbox;
mod interest;
mod limits;
pub mod metrics;
mod outbox;
mod prepare;
mod registry;
mod relay;
mod store;
pub mod trace;
pub mod webhooks;
pub mod wire;

pub use async_trait::async_trait;
pub use broker::{EventBroker, EventStream, RoutingKey, RoutingPattern};
pub use channel::{
    Channel, Completion, DeliveryConfig, DeliveryJob, DeliveryQueue, DeliveryReport,
    DeliveryResult, DeliveryState, DeliveryStatus, Destinations, Device, Dispatched,
};
pub use engine::{Connection, EngineConfig, NotifyKit, NotifyKitBuilder, Roles, SendReceipt};
pub use error::{
    BoxError, BrokerError, BuildError, ConnectError, DeliveryError, InboxError, SendError,
    StorageError,
};
pub use inbox::{InboxItem, InboxQuery};
pub use limits::{TenantLimits, TenantOverride};
pub use outbox::{Outbox, OutboxLease};
pub use prepare::PreparedNotification;
pub use registry::{
    ConnectionId, ConnectionRegistry, Delivery, DispatchOutcome, Registration, RegistryStats,
};
pub use relay::RelayStatus;
pub use store::{NotificationStore, PersistOutcome};
