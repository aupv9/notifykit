//! Push channel: sends a durable notification's `channels.push` message to
//! every device its recipients registered, through Firebase Cloud Messaging
//! (HTTP v1 API, platform `fcm`) and the Apple Push Notification service
//! (token-based authentication, platform `apns`).
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! use notifykit_channel_push::{ApnsConfig, FcmConfig, PushChannel, PushConfig};
//!
//! let push = PushChannel::new(PushConfig {
//!     fcm: Some(FcmConfig {
//!         service_account_file: Some("/secrets/firebase-service-account.json".into()),
//!         ..FcmConfig::default()
//!     }),
//!     apns: Some(ApnsConfig {
//!         key_file: Some("/secrets/AuthKey_ABC123DEFG.p8".into()),
//!         key_id: "ABC123DEFG".into(),
//!         team_id: "DEF123GHIJ".into(),
//!         topic: "com.example.app".into(),
//!         ..ApnsConfig::default()
//!     }),
//!     ..PushConfig::default()
//! })?;
//! let notify = notifykit_core::NotifyKit::builder()
//!     # .broker(notifykit_broker_memory::MemoryBroker::default())
//!     # .storage(notifykit_storage_memory::MemoryStore::default())
//!     .channel(push)
//!     .build()
//!     .await?;
//! # Ok(()) }
//! ```
//!
//! Apps register their device tokens with NotifyKit (`PUT /v1/devices`); a
//! notification asking for `push` goes to each registered device of each
//! recipient, one delivery per device. A token the provider calls dead is
//! unregistered.
//!
//! FCM: the access token (OAuth 2.0, a JWT assertion signed with the service
//! account key) is cached until 5 minutes before it expires; all deliveries
//! share it, and only one of them refreshes it.
//!
//! | FCM answer | Outcome |
//! |---|---|
//! | `200` | delivered |
//! | `UNREGISTERED`, `SENDER_ID_MISMATCH`, `INVALID_ARGUMENT` about the token | gone: the device is unregistered |
//! | `401` | retried with a new access token |
//! | `429`, `5xx`, timeouts, network errors | retried (honouring `Retry-After`) |
//! | other `4xx` | failed |
//!
//! APNs: the provider token (ES256, signed with the `.p8` key) is reused for
//! 50 minutes. Requests use HTTP/2, as APNs requires.
//!
//! | APNs answer | Outcome |
//! |---|---|
//! | `200` | delivered |
//! | `410`, `400 BadDeviceToken`, `400 DeviceTokenNotForTopic` | gone: the device is unregistered |
//! | `403 ExpiredProviderToken` / `InvalidProviderToken` | retried with a new provider token |
//! | `429`, `5xx`, timeouts, network errors | retried (honouring `Retry-After`) |
//! | other `4xx` | failed, with Apple's `reason` |
//!
//! [`PushChannel::check`] tries the credentials against the providers
//! without a notification (`notifykit-server check-push`).
//!
//! A device on a platform this channel isn't configured for fails (e.g.
//! "apns is not configured").

mod apns;
mod check;
mod fcm;
mod token;

use std::time::Duration;

use notifykit_core::{
    Channel, DeliveryJob, DeliveryResult, Destinations, async_trait, channel::device_destination,
};
use notifykit_types::NotificationEvent;
use reqwest::header;
use serde::{Deserialize, Serialize};

pub use apns::ApnsConfig;
pub use check::{CheckOutcome, PushCheck, TOPIC as CHECK_TOPIC};
pub use fcm::FcmConfig;

/// The channel's name, stored with each delivery.
pub const NAME: &str = "push";

/// Longest part of a provider's error body kept in a delivery's error.
const ERROR_BODY: usize = 300;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct PushConfig {
    pub fcm: Option<FcmConfig>,
    pub apns: Option<ApnsConfig>,
    /// Per request, connecting included.
    pub timeout: Duration,
}

impl Default for PushConfig {
    fn default() -> Self {
        Self {
            fcm: None,
            apns: None,
            timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PushError {
    #[error("push needs fcm, apns or both configured")]
    NothingConfigured,
    #[error("fcm: {0}")]
    Fcm(String),
    #[error("apns: {0}")]
    Apns(String),
    #[error("could not build the HTTP client: {0}")]
    Client(#[from] reqwest::Error),
}

/// The push [`Channel`].
pub struct PushChannel {
    fcm: Option<fcm::Fcm>,
    apns: Option<apns::Apns>,
}

impl PushChannel {
    /// Loads and checks the credentials (keys are parsed and tried) without
    /// contacting the providers.
    pub fn new(config: PushConfig) -> Result<Self, PushError> {
        if config.fcm.is_none() && config.apns.is_none() {
            return Err(PushError::NothingConfigured);
        }
        Ok(Self {
            fcm: config
                .fcm
                .map(|fcm| fcm::Fcm::new(fcm, config.timeout))
                .transpose()?,
            apns: config
                .apns
                .map(|apns| apns::Apns::new(apns, config.timeout))
                .transpose()?,
        })
    }

    /// Tries the credentials against each configured provider, the way
    /// [`PushCheck`] says, and reports what each answered. Without device
    /// tokens nothing is delivered: FCM only validates a message, and APNs
    /// gets a placeholder token. A device token given for a provider that
    /// isn't configured is a failed outcome.
    pub async fn check(&self, check: &PushCheck) -> Vec<CheckOutcome> {
        let mut outcomes = Vec::new();
        match &self.fcm {
            Some(fcm) => outcomes.push(
                fcm.check(check.fcm_device.as_deref(), check.fcm_mode())
                    .await,
            ),
            None if check.fcm_device.is_some() => outcomes.push(CheckOutcome::failed(
                "fcm",
                "an FCM device token was given, but FCM isn't configured".into(),
            )),
            None => {}
        }
        match &self.apns {
            Some(apns) => outcomes.push(apns.check(check.apns_device.as_deref()).await),
            None if check.apns_device.is_some() => outcomes.push(CheckOutcome::failed(
                "apns",
                "an APNs device token was given, but APNs isn't configured".into(),
            )),
            None => {}
        }
        outcomes
    }
}

#[async_trait]
impl Channel for PushChannel {
    fn name(&self) -> &str {
        NAME
    }

    fn accepts(&self, event: &NotificationEvent) -> bool {
        event
            .channels()
            .is_some_and(|channels| channels.push.is_some())
    }

    async fn destinations(
        &self,
        _event: &NotificationEvent,
    ) -> Result<Destinations, notifykit_core::BoxError> {
        Ok(Destinations::Devices)
    }

    async fn deliver(&self, job: &DeliveryJob) -> DeliveryResult {
        let Some(message) = job.event.channels().and_then(|c| c.push.as_ref()) else {
            return DeliveryResult::Failed {
                error: "the notification has no push message".into(),
            };
        };
        let Some((platform, token)) = device_destination(&job.destination) else {
            return DeliveryResult::Failed {
                error: format!("{:?} is not a device", job.destination),
            };
        };
        match platform {
            "fcm" => match &self.fcm {
                Some(fcm) => fcm.send(token, message).await,
                None => not_configured("fcm"),
            },
            "apns" => match &self.apns {
                Some(apns) => apns.send(token, job.event.id(), message).await,
                None => not_configured("apns"),
            },
            other => DeliveryResult::Failed {
                error: format!("unknown device platform {other:?}"),
            },
        }
    }
}

fn not_configured(platform: &str) -> DeliveryResult {
    DeliveryResult::Failed {
        error: format!("{platform} is not configured"),
    }
}

/// `Retry-After` in seconds.
fn retry_after(headers: &header::HeaderMap) -> Option<Duration> {
    headers
        .get(header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

/// The start of a body, on one line.
fn snippet(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(ERROR_BODY)
        .collect()
}

/// The error and its causes: reqwest's own message is often just
/// "error sending request".
fn describe(err: &(dyn std::error::Error + 'static)) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        text.push_str(": ");
        text.push_str(&cause.to_string());
        source = cause.source();
    }
    text
}
