//! Axum integration for NotifyKit.
//!
//! ```ignore
//! let app = Router::new()
//!     .merge(business_routes())
//!     .nest("/v1", notifykit_axum::publish_router(notify.clone(), auth.clone())
//!         .merge(notifykit_axum::stream_router(notify.clone(), auth.clone()))
//!         .merge(notifykit_axum::inbox_router(notify, auth)));
//! ```
//!
//! * `GET  /stream`        — Server-Sent Events for the authenticated user.
//! * `GET  /ws`            — the same over a WebSocket (feature `websocket`),
//!   with in-band token renewal.
//! * `/inbox…`             — the authenticated user's inbox and read state.
//! * `POST /notifications` — accept a notification (service-to-service).
//! * `/devices…`           — the user's push devices (with channels).
//! * `GET /notifications/{id}/deliveries` — external delivery report.
//!
//! Share one authenticator between routers with an `Arc`. With the `jwt`
//! feature, [`JwtAuth`] authenticates users (header, `?access_token=`,
//! cookie) and authorizes publishers (header, scope, tenant).

mod auth;
mod channels;
mod error;
mod inbox;
#[cfg(feature = "jwt")]
mod jwt;
pub mod metrics;
#[cfg(feature = "openapi")]
pub mod openapi;
mod publish;
mod stream;
mod webhooks;
#[cfg(feature = "websocket")]
mod websocket;

pub use auth::{AuthError, Authenticator, Identity, InsecureDevAuthenticator, PublishAuthorizer};
pub use channels::{delivery_report_router, devices_router};
pub use inbox::inbox_router;
#[cfg(feature = "jwt")]
pub use jwt::{JwtAuth, TokenSources};
/// Token verification (OIDC discovery, JWKS, claim mapping).
#[cfg(feature = "jwt")]
pub use notifykit_auth;
pub use publish::publish_router;
pub use stream::{StreamConfig, stream_router, stream_router_with_config};
pub use webhooks::webhooks_router;
#[cfg(feature = "websocket")]
pub use websocket::{
    CLOSE_RECONNECT, CLOSE_TOKEN_EXPIRED, websocket_router, websocket_router_with_config,
};
