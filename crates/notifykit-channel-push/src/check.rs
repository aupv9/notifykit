//! Trying the credentials against the providers, without a notification:
//! `notifykit-server check-push`.

use notifykit_types::PushMessage;

/// FCM validates a message to this topic when no device token is given: no
/// device needed, and nothing is sent.
pub const TOPIC: &str = "notifykit-check";

/// What [`PushChannel::check`](crate::PushChannel::check) tries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PushCheck {
    /// An FCM registration token to address. Without one, the message goes
    /// to the topic [`TOPIC`].
    pub fcm_device: Option<String>,
    /// Have FCM deliver the message to `fcm_device` instead of only
    /// validating it.
    pub fcm_send: bool,
    /// An APNs device token, which then gets a test notification: APNs has
    /// no dry run. Without one, a placeholder token tests the key, key id and
    /// team id only.
    pub apns_device: Option<String>,
}

impl PushCheck {
    pub(crate) fn fcm_mode(&self) -> FcmMode {
        if self.fcm_send {
            FcmMode::Deliver
        } else {
            FcmMode::ValidateOnly
        }
    }
}

/// What FCM does with the check message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FcmMode {
    /// Validate it only: nothing reaches a device.
    ValidateOnly,
    /// Deliver it to the device.
    Deliver,
}

/// One provider's result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckOutcome {
    pub platform: &'static str,
    pub ok: bool,
    /// What was tried, what the provider answered, and what to fix.
    pub detail: String,
}

impl CheckOutcome {
    pub(crate) fn passed(platform: &'static str, detail: String) -> Self {
        Self {
            platform,
            ok: true,
            detail,
        }
    }

    pub(crate) fn failed(platform: &'static str, detail: String) -> Self {
        Self {
            platform,
            ok: false,
            detail,
        }
    }
}

/// The test notification.
pub(crate) fn message() -> PushMessage {
    PushMessage::new("NotifyKit", "Push notifications are set up.")
}
