//! External delivery: webhooks, email, push.
//!
//! A durable notification that goes out through a [`Channel`] is put on a
//! dispatch queue by the same write that stores it, so it can't be stored
//! without being dispatched, or dispatched without being stored. Workers,
//! on any number of nodes, then:
//!
//! 1. **dispatch**: claim queued notifications, ask each channel where they
//!    go ([`Channel::destinations`]), and record one delivery per
//!    destination;
//! 2. **deliver**: claim due deliveries, hand each to its channel, and
//!    record the outcome: delivered, retry later (exponential backoff with
//!    jitter), or failed for good.
//!
//! Claims are leases. A worker that dies mid-way loses them when they
//! expire and another worker takes over, so delivery is *at least once*:
//! receivers should deduplicate by notification id.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use notifykit_types::{Cursor, NotificationEvent, NotificationId, Recipient, TenantId, UserId};
use serde::{Deserialize, Serialize};

use crate::{BoxError, StorageError};

/// Device platforms the push registry accepts.
pub const DEVICE_PLATFORMS: &[&str] = &["fcm", "apns"];

/// Longest device token accepted, in bytes.
pub const MAX_DEVICE_TOKEN: usize = 4_096;

/// Where a notification goes through one channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Destinations {
    /// Nowhere: nothing is recorded.
    None,
    /// These destinations: email addresses, webhook endpoint names, …
    Fixed(Vec<String>),
    /// Every device registered by every recipient, each as
    /// `"{platform}:{token}"`. Expanded by the store, so a broadcast to a
    /// large tenant never passes through memory.
    Devices,
}

/// One delivery to make: a notification, through a channel, to a destination.
#[derive(Clone, Debug)]
pub struct DeliveryJob {
    pub id: u64,
    pub channel: String,
    pub destination: String,
    /// For device destinations: the device's owner.
    pub recipient: Option<UserId>,
    /// 1 on the first attempt.
    pub attempt: u32,
    /// When the delivery became due; the wait since is the queue lag.
    pub due_at: DateTime<Utc>,
    /// With [`NotificationEvent::channels`] set.
    pub event: Arc<NotificationEvent>,
}

/// What a channel made of one attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryResult {
    Delivered,
    /// Might work later: the destination is down, busy, or rate limiting.
    /// `after` is the delay the destination asked for, if any.
    Retry {
        error: String,
        after: Option<Duration>,
    },
    /// Will never work (rejected content, misconfiguration): not retried.
    Failed {
        error: String,
    },
    /// The destination no longer exists (a push token the provider says is
    /// unregistered): not retried, and a device is forgotten.
    Gone {
        error: String,
    },
}

/// An external delivery channel.
///
/// `name` is stored with every delivery, so keep it stable; requested
/// channels (`"push"`, `"email"` in a notification's `channels`) are routed
/// to the channel of that name.
#[async_trait]
pub trait Channel: Send + Sync + 'static {
    fn name(&self) -> &str;

    /// Whether `event` goes out through this channel. A push or email channel
    /// answers from what the notification requested
    /// ([`NotificationEvent::channels`]); a webhook channel from its
    /// subscriptions. Asked when the notification is accepted and again when
    /// it is dispatched.
    fn accepts(&self, event: &NotificationEvent) -> bool;

    /// Where `event` goes; asked once, when it is dispatched. An error (a
    /// lookup that failed) leaves the notification queued: it is
    /// dispatched again once its claim expires.
    async fn destinations(&self, event: &NotificationEvent) -> Result<Destinations, BoxError>;

    /// One attempt. Bound your own I/O: an attempt still running when its
    /// lease expires is abandoned and retried.
    async fn deliver(&self, job: &DeliveryJob) -> DeliveryResult;
}

/// A notification's deliveries, recorded when it is dispatched.
#[derive(Clone, Debug)]
pub struct Dispatched {
    pub tenant: TenantId,
    pub cursor: Cursor,
    /// `(channel name, destinations)`.
    pub deliveries: Vec<(String, Destinations)>,
}

/// How an attempt ends, as recorded by the store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Completion {
    Delivered,
    Retry {
        at: DateTime<Utc>,
        error: String,
    },
    Failed {
        error: String,
    },
    /// Failed, and the device destination is unregistered.
    Gone {
        error: String,
    },
}

/// A registered push device.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Device {
    pub platform: String,
    pub token: String,
    pub registered_at: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    /// Waiting for its first or next attempt.
    Pending,
    Delivered,
    /// Given up: a permanent error, or out of attempts.
    Failed,
}

/// One delivery of a notification, as reported to publishers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DeliveryStatus {
    pub channel: String,
    pub destination: String,
    /// For device destinations: whose device it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recipient: Option<UserId>,
    pub state: DeliveryState,
    pub attempts: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// For pending deliveries.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_attempt_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivered_at: Option<DateTime<Utc>>,
}

/// A notification's external deliveries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DeliveryReport {
    /// Still waiting to be dispatched: its deliveries aren't known yet.
    pub dispatching: bool,
    pub deliveries: Vec<DeliveryStatus>,
}

/// Durable queues for external deliveries, and the push device registry.
///
/// Contract:
/// * `persist` of an event with [`NotificationEvent::channels`] set also
///   queues it for dispatch, atomically.
/// * Claims are exclusive until their lease expires: a claimed item isn't
///   claimed again before then, and is claimable again after.
/// * `record_dispatched` is idempotent per (notification, channel,
///   destination) and removes the notifications from the dispatch queue.
/// * `complete` ignores a completion whose attempt isn't the delivery's
///   latest claim (its lease expired and someone else took over).
/// * A device token belongs to one user. Registering it for another user
///   moves it, and drops its pending deliveries to the previous owner.
/// * Retention removes deliveries with their notification.
#[async_trait]
pub trait DeliveryQueue: Send + Sync + 'static {
    /// Up to `limit` notifications waiting to be dispatched, claimed for
    /// `lease`, with their channels.
    async fn claim_dispatches(
        &self,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Arc<NotificationEvent>>, StorageError>;

    async fn record_dispatched(&self, dispatched: Vec<Dispatched>) -> Result<(), StorageError>;

    /// Up to `limit` deliveries due now, claimed for `lease`; each claim is
    /// a new attempt.
    async fn claim_deliveries(
        &self,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<DeliveryJob>, StorageError>;

    /// `(delivery id, attempt, completion)`.
    async fn complete(&self, completions: Vec<(u64, u32, Completion)>) -> Result<(), StorageError>;

    /// `None` if the tenant has no such notification.
    async fn report(
        &self,
        tenant: &TenantId,
        id: NotificationId,
    ) -> Result<Option<DeliveryReport>, StorageError>;

    /// Registers (or moves, or refreshes) a device for `owner`.
    async fn register_device(
        &self,
        owner: &Recipient,
        platform: &str,
        token: &str,
    ) -> Result<(), StorageError>;

    /// `false` if `owner` has no such device.
    async fn unregister_device(
        &self,
        owner: &Recipient,
        platform: &str,
        token: &str,
    ) -> Result<bool, StorageError>;

    async fn devices(&self, owner: &Recipient) -> Result<Vec<Device>, StorageError>;
}

/// Splits a device destination into `(platform, token)`.
pub fn device_destination(destination: &str) -> Option<(&str, &str)> {
    destination.split_once(':')
}

/// `"fcm:…a1b2c3"`: the platform and the token's last 6 characters.
pub fn mask_device(destination: &str) -> String {
    match device_destination(destination) {
        Some((platform, token)) => {
            let tail: String = token
                .chars()
                .rev()
                .take(6)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            format!("{platform}:…{tail}")
        }
        None => "…".to_owned(),
    }
}

/// Checks a device registration.
pub fn validate_device(platform: &str, token: &str) -> Result<(), String> {
    if !DEVICE_PLATFORMS.contains(&platform) {
        return Err(format!(
            "platform must be one of {}",
            DEVICE_PLATFORMS.join(", ")
        ));
    }
    if token.is_empty() || token.len() > MAX_DEVICE_TOKEN {
        return Err(format!("token must be 1 to {MAX_DEVICE_TOKEN} bytes"));
    }
    if token
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err("token contains whitespace or control characters".into());
    }
    Ok(())
}

/// Tuning for the dispatch and delivery workers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct DeliveryConfig {
    /// Run workers on this node. Every node that accepts notifications for
    /// channels can still dispatch them; workers do the sending.
    pub worker: bool,
    /// Attempts in flight at once on this node.
    pub concurrency: usize,
    /// Notifications or deliveries claimed per store round trip.
    pub batch: usize,
    /// Attempts before a delivery is given up.
    pub max_attempts: u32,
    /// Delay before the first retry; doubles each time, with jitter.
    #[serde(with = "millis")]
    pub retry_base: Duration,
    /// Longest delay between attempts.
    #[serde(with = "millis")]
    pub retry_max: Duration,
    /// How long a claim lasts. An attempt still running then is abandoned
    /// (and retried by whoever claims it next), so keep it above every
    /// channel's timeout.
    #[serde(with = "millis")]
    pub lease: Duration,
    /// How often idle workers check for work queued by other nodes; work
    /// queued on this node wakes them at once.
    #[serde(with = "millis")]
    pub poll_interval: Duration,
}

impl Default for DeliveryConfig {
    fn default() -> Self {
        Self {
            worker: true,
            concurrency: 64,
            batch: 100,
            max_attempts: 10,
            retry_base: Duration::from_secs(5),
            retry_max: Duration::from_secs(60 * 60),
            lease: Duration::from_secs(60),
            poll_interval: Duration::from_millis(500),
        }
    }
}

mod millis {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u64(u64::try_from(value.as_millis()).unwrap_or(u64::MAX))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        u64::deserialize(deserializer).map(Duration::from_millis)
    }
}
