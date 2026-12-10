//! `[channels]`: webhooks, email and push, and the workers that deliver
//! them.

use std::{fmt, time::Duration};

use notifykit::{
    DeliveryConfig,
    email::EmailConfig,
    push::{ApnsConfig, FcmConfig, PushConfig},
    webhook::{WebhookConfig, WebhookEndpoint},
    webhooks::WebhookPolicy,
};
use serde::{Deserialize, Serialize};

use super::millis;

/// `[channels]` / `NOTIFYKIT_CHANNELS__*`: external delivery of durable
/// notifications (webhooks, email, push) and the workers that send it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ChannelsSection {
    /// Run delivery workers on this node. Every node dispatches what it
    /// accepts; with `false` it leaves the sending to the others.
    pub worker: bool,
    /// Deliveries in flight at once on this node.
    pub concurrency: usize,
    /// Attempts before a delivery is given up.
    pub max_attempts: u32,
    /// First retry delay; doubles with each attempt, with jitter.
    pub retry_base_ms: u64,
    pub retry_max_ms: u64,
    /// How long a worker holds a claim; keep it above every channel's timeout.
    pub lease_ms: u64,
    /// How often idle workers look for work queued by other nodes.
    pub poll_interval_ms: u64,
    /// `[[channels.webhooks]]`: endpoints and what they subscribe to.
    pub webhooks: Vec<WebhookEndpoint>,
    pub webhook_timeout_ms: u64,
    /// `[channels.fcm]`: push to Android and web devices.
    pub fcm: Option<FcmConfig>,
    /// `[channels.apns]`: push to Apple devices.
    pub apns: Option<ApnsConfig>,
    pub push_timeout_ms: u64,
    /// `[channels.email]`: SMTP.
    pub email: Option<EmailConfig>,
    /// `[channels.tenant_webhooks]`: endpoints tenants manage through
    /// `/v1/webhooks`.
    pub tenant_webhooks: TenantWebhooksSection,
}

impl Default for ChannelsSection {
    fn default() -> Self {
        let delivery = DeliveryConfig::default();
        Self {
            worker: delivery.worker,
            concurrency: delivery.concurrency,
            max_attempts: delivery.max_attempts,
            retry_base_ms: millis(delivery.retry_base),
            retry_max_ms: millis(delivery.retry_max),
            lease_ms: millis(delivery.lease),
            poll_interval_ms: millis(delivery.poll_interval),
            webhooks: Vec::new(),
            webhook_timeout_ms: millis(WebhookConfig::default().timeout),
            fcm: None,
            apns: None,
            push_timeout_ms: millis(PushConfig::default().timeout),
            email: None,
            tenant_webhooks: TenantWebhooksSection::default(),
        }
    }
}

impl ChannelsSection {
    pub fn delivery_config(&self) -> DeliveryConfig {
        DeliveryConfig {
            worker: self.worker,
            concurrency: self.concurrency,
            max_attempts: self.max_attempts,
            retry_base: Duration::from_millis(self.retry_base_ms),
            retry_max: Duration::from_millis(self.retry_max_ms),
            lease: Duration::from_millis(self.lease_ms),
            poll_interval: Duration::from_millis(self.poll_interval_ms.max(10)),
            ..DeliveryConfig::default()
        }
    }

    /// `None` without FCM or APNs.
    pub fn push_config(&self) -> Option<PushConfig> {
        (self.fcm.is_some() || self.apns.is_some()).then(|| PushConfig {
            fcm: self.fcm.clone(),
            apns: self.apns.clone(),
            timeout: Duration::from_millis(self.push_timeout_ms.max(1)),
        })
    }

    /// `None` without endpoints.
    pub fn webhook_config(&self) -> Option<WebhookConfig> {
        (!self.webhooks.is_empty()).then(|| WebhookConfig {
            endpoints: self.webhooks.clone(),
            timeout: Duration::from_millis(self.webhook_timeout_ms.max(1)),
        })
    }
}

/// Webhook secrets must never reach the logs; the config is logged at startup.
impl fmt::Debug for ChannelsSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelsSection")
            .field("worker", &self.worker)
            .field("concurrency", &self.concurrency)
            .field("max_attempts", &self.max_attempts)
            .field("retry_base_ms", &self.retry_base_ms)
            .field("retry_max_ms", &self.retry_max_ms)
            .field("lease_ms", &self.lease_ms)
            .field("webhooks", &self.webhooks)
            .field("fcm", &self.fcm)
            .field("apns", &self.apns)
            .field("email", &self.email)
            .field("tenant_webhooks", &self.tenant_webhooks)
            .finish_non_exhaustive()
    }
}

/// Tenants' own webhook endpoints.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TenantWebhooksSection {
    /// Serve `/v1/webhooks` and deliver to what tenants register there.
    /// Every durable notification is then dispatched, to look its tenant's
    /// endpoints up.
    pub enabled: bool,
    /// Accept `http://` URLs (default: HTTPS only).
    pub allow_http: bool,
    /// Accept addresses inside your network (loopback, private, link-local,
    /// cloud metadata). Development only: it lets tenants call into it.
    pub allow_private_networks: bool,
    pub max_per_tenant: usize,
}

impl Default for TenantWebhooksSection {
    fn default() -> Self {
        let policy = WebhookPolicy::default();
        Self {
            enabled: false,
            allow_http: policy.allow_http,
            allow_private_networks: policy.allow_private_networks,
            max_per_tenant: policy.max_per_tenant,
        }
    }
}

impl TenantWebhooksSection {
    pub fn policy(&self) -> WebhookPolicy {
        WebhookPolicy {
            allow_http: self.allow_http,
            allow_private_networks: self.allow_private_networks,
            max_per_tenant: self.max_per_tenant.max(1),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure's type is figment::Jail's"
    )]
    fn webhooks_come_from_a_file_or_the_environment_and_secrets_stay_out_of_logs() {
        figment::Jail::expect_with(|jail| {
            jail.create_file(
                "notifykit.toml",
                r#"
                [channels]
                max_attempts = 5
                [[channels.webhooks]]
                name = "billing"
                url = "https://billing.internal/hooks"
                secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
                event_types = ["ORDER_*"]
                "#,
            )?;
            let config = Config::load().map_err(|err| err.to_string())?;
            let webhooks = config.channels.webhook_config().unwrap();
            assert_eq!(webhooks.endpoints[0].name, "billing");
            assert_eq!(webhooks.endpoints[0].event_types, ["ORDER_*"]);
            assert_eq!(config.channels.delivery_config().max_attempts, 5);
            let printed = format!("{config:?}");
            assert!(!printed.contains("MfKQ9r8"), "{printed}");

            jail.set_env(
                "NOTIFYKIT_CHANNELS__WEBHOOKS",
                r#"[{name="audit", url="https://audit.internal/h", tenants=["acme"]}]"#,
            );
            let config = Config::load().map_err(|err| err.to_string())?;
            let endpoints = config.channels.webhook_config().unwrap().endpoints;
            assert_eq!(endpoints[0].name, "audit");
            assert_eq!(endpoints[0].tenants, ["acme"]);
            Ok(())
        });
        assert!(ChannelsSection::default().webhook_config().is_none());
    }

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure's type is figment::Jail's"
    )]
    fn push_providers_come_from_the_environment_and_keys_stay_out_of_logs() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "NOTIFYKIT_CHANNELS__APNS__KEY",
                "-----BEGIN PRIVATE KEY-----\nTOPSECRETKEYMATERIAL\n-----END PRIVATE KEY-----",
            );
            jail.set_env("NOTIFYKIT_CHANNELS__APNS__KEY_ID", "ABC123DEFG");
            jail.set_env("NOTIFYKIT_CHANNELS__APNS__TEAM_ID", "TEAM123456");
            jail.set_env("NOTIFYKIT_CHANNELS__APNS__TOPIC", "com.example.app");
            jail.set_env(
                "NOTIFYKIT_CHANNELS__FCM__SERVICE_ACCOUNT_FILE",
                "/secrets/fcm.json",
            );
            let config = Config::load().map_err(|err| err.to_string())?;
            let push = config.channels.push_config().unwrap();
            let apns = push.apns.unwrap();
            assert_eq!(
                (apns.key_id.as_str(), apns.topic.as_str(), apns.sandbox),
                ("ABC123DEFG", "com.example.app", false)
            );
            assert_eq!(
                push.fcm.unwrap().service_account_file.unwrap(),
                std::path::Path::new("/secrets/fcm.json")
            );
            let printed = format!("{config:?}");
            assert!(!printed.contains("TOPSECRET"), "{printed}");
            Ok(())
        });
        assert!(ChannelsSection::default().push_config().is_none());
    }
}
