//! Webhook endpoints that tenants manage themselves, through the API, next
//! to the ones the operator configures.
//!
//! Tenants choose the URLs, so the server calls addresses outsiders picked.
//! [`WebhookPolicy`] refuses what would reach inside the network (private,
//! loopback, link-local and cloud metadata addresses, plain HTTP); the
//! webhook channel checks resolved addresses again when it sends, so a name
//! that later resolves inward (DNS rebinding) is refused too.

use std::{
    fmt,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, SubsecRound, Utc};
use notifykit_types::TenantId;
use serde::{Deserialize, Serialize};

use crate::StorageError;

/// Ids of tenant endpoints start with it, so they never collide with the
/// names of configured endpoints.
pub const ENDPOINT_ID_PREFIX: &str = "wh_";
pub const MAX_URL_LEN: usize = 2_048;
pub const MAX_DESCRIPTION_LEN: usize = 256;
pub const MAX_EVENT_TYPE_FILTERS: usize = 50;

/// A tenant's webhook endpoint.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WebhookEndpoint {
    /// `wh_…`
    pub id: String,
    pub tenant: TenantId,
    pub url: String,
    pub description: String,
    /// Event types it receives; `ORDER_*` matches a prefix; empty: all.
    pub event_types: Vec<String>,
    pub enabled: bool,
    /// The signing secret (`whsec_…`).
    pub secret: String,
    /// After a rotation, the previous secret signs too, until it expires, so
    /// the receiver can switch without dropping deliveries.
    pub previous_secret: Option<String>,
    pub previous_secret_expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl fmt::Debug for WebhookEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebhookEndpoint")
            .field("id", &self.id)
            .field("tenant", &self.tenant)
            .field("url", &self.url)
            .field("event_types", &self.event_types)
            .field("enabled", &self.enabled)
            .finish_non_exhaustive()
    }
}

impl WebhookEndpoint {
    /// Whether a notification of this type goes to it.
    pub fn takes(&self, event_type: &str) -> bool {
        self.enabled && event_type_matches(&self.event_types, event_type)
    }

    /// The secrets to sign with now: the current one, and the previous one
    /// while it hasn't expired.
    pub fn signing_secrets(&self, now: DateTime<Utc>) -> Vec<&str> {
        let mut secrets = vec![self.secret.as_str()];
        if let (Some(previous), Some(until)) =
            (&self.previous_secret, self.previous_secret_expires_at)
            && now < until
        {
            secrets.push(previous);
        }
        secrets
    }
}

/// `patterns` empty matches everything; `ORDER_*` matches a prefix.
pub fn event_type_matches(patterns: &[String], event_type: &str) -> bool {
    patterns.is_empty()
        || patterns
            .iter()
            .any(|pattern| match pattern.strip_suffix('*') {
                Some(prefix) => event_type.starts_with(prefix),
                None => pattern == event_type,
            })
}

/// Storage for tenant endpoints.
///
/// Contract: ids are unique per tenant; every call is scoped to a tenant, so
/// one tenant can never see or touch another's endpoints.
#[async_trait]
pub trait WebhookEndpoints: Send + Sync + 'static {
    /// Stores a new endpoint; `false` if its tenant already has
    /// `max_per_tenant` (checked atomically with the insert).
    async fn create(
        &self,
        endpoint: &WebhookEndpoint,
        max_per_tenant: usize,
    ) -> Result<bool, StorageError>;

    /// Oldest first.
    async fn list(&self, tenant: &TenantId) -> Result<Vec<WebhookEndpoint>, StorageError>;

    async fn get(
        &self,
        tenant: &TenantId,
        id: &str,
    ) -> Result<Option<WebhookEndpoint>, StorageError>;

    /// Replaces the stored endpoint if its `updated_at` is still
    /// `expected_updated_at`; `false` if it changed meanwhile or is gone.
    async fn update(
        &self,
        endpoint: &WebhookEndpoint,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError>;

    /// `false` if there was no such endpoint.
    async fn delete(&self, tenant: &TenantId, id: &str) -> Result<bool, StorageError>;
}

/// Rules for the URLs tenants register.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhookPolicy {
    /// Accept `http://` URLs (default: HTTPS only).
    pub allow_http: bool,
    /// Accept loopback, private, link-local and other non-public addresses.
    /// Only for development and tests: it lets tenants reach inside your
    /// network.
    pub allow_private_networks: bool,
    pub max_per_tenant: usize,
}

impl Default for WebhookPolicy {
    fn default() -> Self {
        Self {
            allow_http: false,
            allow_private_networks: false,
            max_per_tenant: 20,
        }
    }
}

impl WebhookPolicy {
    /// Checks a URL a tenant wants called. Host names are checked again,
    /// resolved, when sending.
    pub fn check_url(&self, raw: &str) -> Result<url::Url, String> {
        if raw.len() > MAX_URL_LEN {
            return Err(format!("url is longer than {MAX_URL_LEN} bytes"));
        }
        let url = url::Url::parse(raw).map_err(|err| format!("url: {err}"))?;
        match url.scheme() {
            "https" => {}
            "http" if self.allow_http => {}
            "http" => return Err("url must use https".into()),
            other => return Err(format!("url scheme {other:?} isn't supported; use https")),
        }
        if !url.username().is_empty() || url.password().is_some() {
            return Err("url must not carry credentials; authenticate with the signature".into());
        }
        if url.fragment().is_some() {
            return Err("url must not have a fragment".into());
        }
        let host = url.host().ok_or("url has no host")?;
        if !self.allow_private_networks {
            let private = match host {
                url::Host::Ipv4(ip) => !is_public_ip(IpAddr::V4(ip)),
                url::Host::Ipv6(ip) => !is_public_ip(IpAddr::V6(ip)),
                url::Host::Domain(name) => {
                    let name = name.trim_end_matches('.').to_ascii_lowercase();
                    name == "localhost"
                        || [
                            ".localhost",
                            ".local",
                            ".internal",
                            ".localdomain",
                            ".home.arpa",
                        ]
                        .iter()
                        .any(|suffix| name.ends_with(suffix))
                        || !name.contains('.')
                }
            };
            if private {
                return Err("url must point to a public address".into());
            }
        }
        Ok(url)
    }

    pub fn check_event_types(&self, patterns: &[String]) -> Result<(), String> {
        if patterns.len() > MAX_EVENT_TYPE_FILTERS {
            return Err(format!("at most {MAX_EVENT_TYPE_FILTERS} event types"));
        }
        for pattern in patterns {
            let name = pattern.strip_suffix('*').unwrap_or(pattern);
            let valid = (1..=64).contains(&pattern.len())
                && !name.is_empty()
                && name
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.'));
            if !valid {
                return Err(format!(
                    "event type {pattern:?}: letters, digits, -, _, . and an optional trailing *"
                ));
            }
        }
        Ok(())
    }
}

/// Whether an address is on the public internet. Refuses unspecified,
/// loopback, private (RFC 1918, unique local), shared (CGNAT), link-local
/// (including cloud metadata at 169.254.169.254), documentation,
/// benchmarking, multicast and reserved ranges, and IPv6 forms embedding a
/// non-public IPv4 address (mapped, compatible, NAT64, 6to4).
pub fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => is_public_v4(ip),
        IpAddr::V6(ip) => is_public_v6(ip),
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
        || a == 0
        || (a == 100 && (64..=127).contains(&b)) // shared address space (CGNAT)
        || (a == 192 && b == 0 && c == 0) // IETF protocol assignments
        || (a == 198 && (18..=19).contains(&b)) // benchmarking
        || a >= 240) // reserved
}

fn is_public_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_public_v4(v4);
    }
    let segments = ip.segments();
    let embedded = |high: u16, low: u16| {
        Ipv4Addr::new((high >> 8) as u8, high as u8, (low >> 8) as u8, low as u8)
    };
    // IPv4-compatible (::a.b.c.d), NAT64 (64:ff9b::/96), 6to4 (2002::/16).
    if segments[..6] == [0; 6] && !ip.is_loopback() && !ip.is_unspecified() {
        return is_public_v4(embedded(segments[6], segments[7]));
    }
    if segments[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
        return is_public_v4(embedded(segments[6], segments[7]));
    }
    if segments[0] == 0x2002 {
        return is_public_v4(embedded(segments[1], segments[2]));
    }
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_multicast()
        || (segments[0] & 0xfe00) == 0xfc00 // unique local
        || (segments[0] & 0xffc0) == 0xfe80 // link-local
        || (segments[0] & 0xffc0) == 0xfec0 // site-local (deprecated)
        || (segments[0] == 0x2001 && segments[1] == 0x0db8) // documentation
        || (segments[0] == 0x2001 && segments[1] < 0x0200)) // Teredo, benchmarking, ORCHID
}

/// A new signing secret: `whsec_` and 32 random bytes in base64, the
/// format Standard Webhooks libraries expect.
pub fn new_secret() -> String {
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
    format!("whsec_{}", STANDARD.encode(bytes))
}

/// What a tenant sends to create an endpoint.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NewWebhookEndpoint {
    pub url: String,
    pub description: String,
    pub event_types: Vec<String>,
    pub enabled: bool,
}

/// What a tenant changes; `None` keeps the current value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WebhookEndpointUpdate {
    pub url: Option<String>,
    pub description: Option<String>,
    pub event_types: Option<Vec<String>>,
    pub enabled: Option<bool>,
}

#[derive(Debug, thiserror::Error)]
pub enum WebhookAdminError {
    #[error("{0}")]
    Invalid(String),
    #[error("this tenant already has {max} webhook endpoints")]
    TooMany { max: usize },
    #[error(transparent)]
    Storage(#[from] StorageError),
}

/// Tenant endpoint management: validation, ids and secrets over a
/// [`WebhookEndpoints`] store.
#[derive(Clone)]
pub struct WebhookAdmin {
    store: Arc<dyn WebhookEndpoints>,
    policy: WebhookPolicy,
}

/// Optimistic updates retry this often when someone else changed the
/// endpoint in between.
const UPDATE_ATTEMPTS: usize = 5;

impl WebhookAdmin {
    pub fn new(store: Arc<dyn WebhookEndpoints>, policy: WebhookPolicy) -> Self {
        Self { store, policy }
    }

    pub fn policy(&self) -> &WebhookPolicy {
        &self.policy
    }

    pub fn store(&self) -> &Arc<dyn WebhookEndpoints> {
        &self.store
    }

    fn check(
        &self,
        url: &str,
        description: &str,
        event_types: &[String],
    ) -> Result<(), WebhookAdminError> {
        self.policy
            .check_url(url)
            .map_err(WebhookAdminError::Invalid)?;
        self.policy
            .check_event_types(event_types)
            .map_err(WebhookAdminError::Invalid)?;
        if description.chars().count() > MAX_DESCRIPTION_LEN
            || description.chars().any(char::is_control)
        {
            return Err(WebhookAdminError::Invalid(format!(
                "description: at most {MAX_DESCRIPTION_LEN} characters, no control characters"
            )));
        }
        Ok(())
    }

    /// Creates an endpoint with a fresh secret, returned only here and by
    /// [`rotate_secret`](Self::rotate_secret).
    pub async fn create(
        &self,
        tenant: &TenantId,
        new: NewWebhookEndpoint,
    ) -> Result<WebhookEndpoint, WebhookAdminError> {
        tenant
            .validate()
            .map_err(|err| WebhookAdminError::Invalid(err.to_string()))?;
        self.check(&new.url, &new.description, &new.event_types)?;
        let now = now();
        let endpoint = WebhookEndpoint {
            id: format!("{ENDPOINT_ID_PREFIX}{}", uuid::Uuid::now_v7().simple()),
            tenant: tenant.clone(),
            url: new.url,
            description: new.description,
            event_types: new.event_types,
            enabled: new.enabled,
            secret: new_secret(),
            previous_secret: None,
            previous_secret_expires_at: None,
            created_at: now,
            updated_at: now,
        };
        if self
            .store
            .create(&endpoint, self.policy.max_per_tenant)
            .await?
        {
            Ok(endpoint)
        } else {
            Err(WebhookAdminError::TooMany {
                max: self.policy.max_per_tenant,
            })
        }
    }

    pub async fn list(&self, tenant: &TenantId) -> Result<Vec<WebhookEndpoint>, WebhookAdminError> {
        Ok(self.store.list(tenant).await?)
    }

    pub async fn get(
        &self,
        tenant: &TenantId,
        id: &str,
    ) -> Result<Option<WebhookEndpoint>, WebhookAdminError> {
        Ok(self.store.get(tenant, id).await?)
    }

    /// `None` if there is no such endpoint.
    pub async fn update(
        &self,
        tenant: &TenantId,
        id: &str,
        update: WebhookEndpointUpdate,
    ) -> Result<Option<WebhookEndpoint>, WebhookAdminError> {
        self.modify(tenant, id, |endpoint| {
            if let Some(url) = &update.url {
                endpoint.url.clone_from(url);
            }
            if let Some(description) = &update.description {
                endpoint.description.clone_from(description);
            }
            if let Some(event_types) = &update.event_types {
                endpoint.event_types.clone_from(event_types);
            }
            if let Some(enabled) = update.enabled {
                endpoint.enabled = enabled;
            }
        })
        .await
    }

    /// A new secret; the previous one keeps signing for `grace`, so the
    /// receiver can switch over. `None` if there is no such endpoint.
    pub async fn rotate_secret(
        &self,
        tenant: &TenantId,
        id: &str,
        grace: Duration,
    ) -> Result<Option<WebhookEndpoint>, WebhookAdminError> {
        let secret = new_secret();
        let until = now() + chrono::Duration::from_std(grace).unwrap_or(chrono::TimeDelta::MAX);
        self.modify(tenant, id, |endpoint| {
            endpoint.previous_secret =
                Some(std::mem::replace(&mut endpoint.secret, secret.clone()));
            endpoint.previous_secret_expires_at = Some(until);
        })
        .await
    }

    pub async fn delete(&self, tenant: &TenantId, id: &str) -> Result<bool, WebhookAdminError> {
        Ok(self.store.delete(tenant, id).await?)
    }

    /// Read, change, write if nobody else wrote meanwhile; retry otherwise.
    async fn modify(
        &self,
        tenant: &TenantId,
        id: &str,
        change: impl Fn(&mut WebhookEndpoint),
    ) -> Result<Option<WebhookEndpoint>, WebhookAdminError> {
        for _ in 0..UPDATE_ATTEMPTS {
            let Some(mut endpoint) = self.store.get(tenant, id).await? else {
                return Ok(None);
            };
            let expected = endpoint.updated_at;
            change(&mut endpoint);
            self.check(&endpoint.url, &endpoint.description, &endpoint.event_types)?;
            endpoint.updated_at = now().max(expected + chrono::Duration::microseconds(1));
            if self.store.update(&endpoint, expected).await? {
                return Ok(Some(endpoint));
            }
        }
        Err(WebhookAdminError::Storage(StorageError::Backend(
            "the endpoint kept changing; try again".into(),
        )))
    }
}

/// Microsecond precision, as databases store it, so stored and in-memory
/// timestamps compare equal.
fn now() -> DateTime<Utc> {
    Utc::now().trunc_subsecs(6)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(text: &str) -> IpAddr {
        text.parse().unwrap()
    }

    #[test]
    fn only_public_addresses_are_public() {
        for public in [
            "8.8.8.8",
            "1.1.1.1",
            "93.184.216.34",
            "2606:4700:4700::1111",
            "2a00:1450:4001:80b::200e",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
        ] {
            assert!(is_public_ip(ip(public)), "{public}");
        }
        for private in [
            "127.0.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "0.1.2.3",
            "255.255.255.255",
            "224.0.0.1",
            "192.0.2.1",
            "198.18.0.1",
            "240.0.0.1",
            "192.0.0.8",
            "::1",
            "::",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "ff02::1",
            "2001:db8::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::10.0.0.1",
            "64:ff9b::a00:1",
            "2002:7f00:1::1",
            "2001::1",
        ] {
            assert!(!is_public_ip(ip(private)), "{private}");
        }
    }

    #[test]
    fn urls_tenants_may_register() {
        let strict = WebhookPolicy::default();
        assert!(
            strict
                .check_url("https://hooks.example.com/notifykit?x=1")
                .is_ok()
        );
        for refused in [
            "http://hooks.example.com/",
            "ftp://hooks.example.com/",
            "https://user:pass@hooks.example.com/",
            "https://127.0.0.1/",
            "https://169.254.169.254/latest/meta-data",
            "https://[::1]/",
            "https://[::ffff:10.0.0.1]/",
            "https://localhost/",
            "https://api.localhost/",
            "https://metadata.google.internal/",
            "https://printer.local/",
            "https://intranet/",
            "https://hooks.example.com/#fragment",
            "not a url",
        ] {
            assert!(strict.check_url(refused).is_err(), "{refused}");
        }
        let development = WebhookPolicy {
            allow_http: true,
            allow_private_networks: true,
            ..WebhookPolicy::default()
        };
        assert!(development.check_url("http://127.0.0.1:8080/hooks").is_ok());
        assert!(development.check_url("http://localhost/hooks").is_ok());
    }

    #[test]
    fn event_type_filters() {
        let policy = WebhookPolicy::default();
        assert!(
            policy
                .check_event_types(&["ORDER_*".into(), "CHAT.message".into()])
                .is_ok()
        );
        assert!(policy.check_event_types(&["*".into()]).is_err());
        assert!(policy.check_event_types(&["A B".into()]).is_err());
        assert!(policy.check_event_types(&["ORDER_*_DONE".into()]).is_err());
        assert!(event_type_matches(&[], "ANY"));
        assert!(event_type_matches(&["ORDER_*".into()], "ORDER_SHIPPED"));
        assert!(!event_type_matches(&["ORDER_*".into()], "CHAT"));
        assert!(event_type_matches(&["CHAT".into()], "CHAT"));
        assert!(!event_type_matches(&["CHAT".into()], "CHAT2"));
    }

    #[test]
    fn secrets_are_standard_webhooks_secrets_and_differ() {
        let (a, b) = (new_secret(), new_secret());
        assert_ne!(a, b);
        let key = STANDARD.decode(a.strip_prefix("whsec_").unwrap()).unwrap();
        assert_eq!(key.len(), 32);
    }

    #[test]
    fn rotation_keeps_the_previous_secret_for_a_while() {
        let now = Utc::now();
        let endpoint = WebhookEndpoint {
            id: "wh_1".into(),
            tenant: TenantId::new("t"),
            url: "https://example.com".into(),
            description: String::new(),
            event_types: vec![],
            enabled: true,
            secret: "new".into(),
            previous_secret: Some("old".into()),
            previous_secret_expires_at: Some(now + chrono::Duration::hours(1)),
            created_at: now,
            updated_at: now,
        };
        assert_eq!(endpoint.signing_secrets(now), ["new", "old"]);
        assert_eq!(
            endpoint.signing_secrets(now + chrono::Duration::hours(2)),
            ["new"]
        );
        assert!(
            !format!("{endpoint:?}").contains("old"),
            "secrets stay out of logs"
        );
    }
}
