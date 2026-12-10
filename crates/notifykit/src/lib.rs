//! # NotifyKit
//!
//! Notification engine that runs embedded in a Rust application or as a
//! standalone server.
//!
//! ```no_run
//! use notifykit::prelude::*;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let notify = notifykit::memory::builder().build().await?;
//!
//! notify
//!     .send(
//!         Notification::builder()
//!             .tenant("company-001")
//!             .target(Target::user("user-123"))
//!             .event_type("ORDER_COMPLETED")
//!             .durable()
//!             .payload(serde_json::json!({ "order_id": "SO123" }))
//!             .build()?,
//!     )
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Features
//!
//! | Feature  | Default | Provides                                          |
//! |----------|---------|---------------------------------------------------|
//! | `memory` | yes     | [`memory::MemoryBroker`], [`memory::MemoryStore`] |
//! | `axum`   | yes     | [`axum`] SSE stream and REST publish routers      |
//! | `redis`  | no      | `redis::RedisBroker` for routing between nodes    |
//! | `nats`   | no      | `nats::NatsBroker`, the same over NATS            |
//! | `kafka`  | no      | `kafka::KafkaBroker`, the same over Kafka         |
//! | `postgres` | no    | `postgres::PostgresStore`, shared by every node   |
//! | `jwt`    | no      | `axum::JwtAuth`, `auth::JwtVerifier` (OIDC/JWKS)  |
//! | `websocket` | no   | `axum::websocket_router`: `GET /ws`               |
//! | `grpc`   | no      | `grpc::service`: the Tonic gRPC API               |
//! | `webhook` | no     | `webhook::WebhookChannel`: signed HTTP callbacks  |
//! | `push`   | no      | `push::PushChannel`: FCM and APNs                 |
//! | `email`  | no      | `email::EmailChannel`: SMTP                       |
//! | `openapi` | no     | `axum::openapi`: the HTTP API as OpenAPI 3.1      |
//!
//! External delivery (webhooks, email, push) plugs in as [`Channel`]s; see
//! [`channel`].

pub use notifykit_core::*;
pub use notifykit_types::*;

/// Axum integration (SSE stream, REST publish endpoint, authentication).
#[cfg(feature = "axum")]
pub use notifykit_axum as axum;

/// gRPC API: `Publish` and `Subscribe` (see `proto/` in `notifykit-grpc`).
#[cfg(feature = "grpc")]
pub use notifykit_grpc as grpc;

/// In-process broker and store. State is lost on restart and is not shared
/// between processes.
#[cfg(feature = "memory")]
pub mod memory {
    pub use notifykit_broker_memory::MemoryBroker;
    pub use notifykit_storage_memory::MemoryStore;

    /// A builder preconfigured with in-memory broker and store.
    pub fn builder() -> crate::NotifyKitBuilder {
        crate::NotifyKit::builder()
            .broker(MemoryBroker::default())
            .storage(MemoryStore::default())
    }
}

/// Redis Pub/Sub broker: lets several nodes deliver each other's events.
/// NATS (core pub/sub) broker: one subject per tenant.
#[cfg(feature = "nats")]
pub mod nats {
    pub use notifykit_broker_nats::{NatsBroker, NatsBrokerConfig, Routing};
}

/// Kafka broker: one topic partitioned by tenant; every node reads it all.
#[cfg(feature = "kafka")]
pub mod kafka {
    pub use notifykit_broker_kafka::{
        KafkaBroker, KafkaBrokerConfig, KafkaSasl, KafkaTls, SaslMechanism,
    };
}

#[cfg(feature = "redis")]
pub mod redis {
    pub use notifykit_broker_redis::{RedisBroker, RedisBrokerConfig, Routing};
}

/// Webhook channel: durable notifications POSTed to subscribed endpoints,
/// signed per Standard Webhooks.
#[cfg(feature = "webhook")]
pub mod webhook {
    pub use notifykit_channel_webhook::{
        WebhookChannel, WebhookConfig, WebhookEndpoint, WebhookError, verify,
    };
}

/// Push channel: FCM HTTP v1 and APNs, to the devices users registered.
#[cfg(feature = "push")]
pub mod push {
    pub use notifykit_channel_push::{
        ApnsConfig, CHECK_TOPIC, CheckOutcome, FcmConfig, PushChannel, PushCheck, PushConfig,
        PushError,
    };
}

/// Email channel: one SMTP message per address a notification lists.
#[cfg(feature = "email")]
pub mod email {
    pub use notifykit_channel_email::{EmailChannel, EmailConfig, EmailError};
}

/// Token verification: OIDC discovery, JWKS, claim mapping.
#[cfg(feature = "jwt")]
pub use notifykit_axum::notifykit_auth as auth;

/// PostgreSQL store shared by every node, with an ordered outbox relay.
#[cfg(feature = "postgres")]
pub mod postgres {
    pub use notifykit_storage_postgres::{PostgresConfig, PostgresStore};
}

/// Registers help text and units for every metric of the enabled crates.
/// Call once after installing a `metrics` recorder; configure its
/// histograms with [`metrics::LATENCY_BUCKETS`].
pub fn describe_metrics() {
    notifykit_core::metrics::describe();
    #[cfg(feature = "axum")]
    notifykit_axum::metrics::describe();
    #[cfg(feature = "jwt")]
    notifykit_axum::notifykit_auth::metrics::describe();
    #[cfg(feature = "redis")]
    notifykit_broker_redis::metrics::describe();
    #[cfg(feature = "nats")]
    notifykit_broker_nats::metrics::describe();
    #[cfg(feature = "kafka")]
    notifykit_broker_kafka::metrics::describe();
    #[cfg(feature = "postgres")]
    notifykit_storage_postgres::metrics::describe();
}

pub mod prelude {
    pub use notifykit_core::{
        Connection, InboxItem, InboxQuery, NotifyKit, PreparedNotification, SendReceipt,
    };
    pub use notifykit_types::{
        Cursor, DeliveryMode, EventType, Notification, Recipient, Target, TenantId, UserId,
    };
}
