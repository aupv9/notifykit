//! Domain model shared by every NotifyKit crate.
//!
//! This crate is deliberately free of async runtimes and I/O so that brokers,
//! stores, transports and SDK code generators can all depend on it cheaply.

mod channels;
mod cursor;
mod error;
mod event;
mod ids;
mod notification;
#[cfg(feature = "openapi")]
mod openapi;
mod scope;

pub use channels::{
    Channels, EmailMessage, MAX_EMAIL_RECIPIENTS, MAX_EMAIL_SUBJECT, MAX_PUSH_BODY,
    MAX_PUSH_DATA_BYTES, MAX_PUSH_TITLE, PushMessage,
};
pub use cursor::{Cursor, CursorParseError};
pub use error::ValidationError;
pub use event::NotificationEvent;
pub use ids::{EventType, NotificationId, Recipient, TenantId, UserId};
pub use notification::{
    DeliveryMode, MAX_IDEMPOTENCY_KEY_LEN, MAX_TARGET_USERS, Notification, NotificationBuilder,
    Target,
};
pub use scope::TenantScope;
