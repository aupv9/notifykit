//! Webhook channel: POSTs durable notifications to the endpoints that
//! subscribe to them, signed as [Standard Webhooks] specify, so receivers
//! can use any Standard Webhooks library to verify them.
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! use notifykit_channel_webhook::{WebhookChannel, WebhookConfig, WebhookEndpoint};
//!
//! let webhooks = WebhookChannel::new(WebhookConfig {
//!     endpoints: vec![WebhookEndpoint {
//!         name: "billing".into(),
//!         url: "https://billing.internal/hooks/notifykit".into(),
//!         secret: Some("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw".into()),
//!         tenants: vec![],                       // every tenant
//!         event_types: vec!["ORDER_*".into()],   // a trailing * matches a prefix
//!     }],
//!     ..WebhookConfig::default()
//! })?;
//! # Ok(()) }
//! ```
//!
//! Each request carries:
//!
//! * a JSON body: `{"id","cursor","tenant_id","target","type","created_at","payload"}`;
//! * `webhook-id`: the notification id, the same on every retry (deduplicate on it);
//! * `webhook-timestamp`: Unix seconds of this attempt;
//! * `webhook-signature`: `v1,<base64 HMAC-SHA256 of "{id}.{timestamp}.{body}">`,
//!   when the endpoint has a secret;
//! * `notifykit-attempt`: 1 for the first try.
//!
//! Outcomes: `2xx` delivered. `408`, `429` and `5xx`, timeouts and network
//! errors are retried (honouring `Retry-After`). Anything else, redirects
//! included, fails for good: redirects aren't followed, so a webhook never
//! ends up somewhere its configuration doesn't say.
//!
//! [Standard Webhooks]: https://www.standardwebhooks.com/

use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};

use aws_lc_rs::hmac;
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, Utc};
use notifykit_core::{
    Channel, DeliveryJob, DeliveryResult, Destinations, async_trait,
    webhooks::{ENDPOINT_ID_PREFIX, WebhookEndpoints, WebhookPolicy, is_public_ip},
};
use notifykit_types::{Cursor, EventType, NotificationEvent, NotificationId, Target, TenantId};
use reqwest::{
    StatusCode,
    dns::{Addrs, Name, Resolve, Resolving},
    header,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tracing::debug;
use url::Url;

/// The channel's name, stored with each delivery.
pub const NAME: &str = "webhook";

/// Longest error body kept from a refusing endpoint.
const ERROR_BODY: usize = 300;

/// One subscribed endpoint.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WebhookEndpoint {
    /// Stable, unique: deliveries refer to the endpoint by it.
    pub name: String,
    /// `https://…` (or `http://` for internal endpoints).
    pub url: String,
    /// `whsec_<base64>` as Standard Webhooks libraries issue them, or any
    /// other string (used as is). Without one, requests are unsigned.
    pub secret: Option<String>,
    /// Tenants it receives; empty: every tenant.
    pub tenants: Vec<String>,
    /// Event types it receives; `ORDER_*` matches a prefix; empty: all.
    pub event_types: Vec<String>,
}

impl std::fmt::Debug for WebhookEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookEndpoint")
            .field("name", &self.name)
            .field("url", &self.url)
            .field("secret", &self.secret.as_ref().map(|_| "<redacted>"))
            .field("tenants", &self.tenants)
            .field("event_types", &self.event_types)
            .finish()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WebhookConfig {
    pub endpoints: Vec<WebhookEndpoint>,
    /// Per request, connecting included.
    pub timeout: Duration,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            endpoints: Vec::new(),
            timeout: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WebhookError {
    #[error("every webhook endpoint needs a name")]
    MissingName,
    #[error("two webhook endpoints are named {0:?}")]
    DuplicateName(String),
    #[error("webhook endpoint {name:?}: {reason}")]
    InvalidEndpoint { name: String, reason: String },
    #[error("could not build the HTTP client: {0}")]
    Client(#[from] reqwest::Error),
}

/// The webhook [`Channel`].
pub struct WebhookChannel {
    endpoints: Vec<Endpoint>,
    by_name: HashMap<String, usize>,
    client: reqwest::Client,
    timeout: Duration,
    tenants: Option<TenantEndpoints>,
}

struct Endpoint {
    name: String,
    url: Url,
    key: Option<hmac::Key>,
    tenants: Vec<String>,
    event_types: Vec<String>,
}

impl Endpoint {
    fn takes(&self, event: &NotificationEvent) -> bool {
        let tenant = event.tenant().as_str();
        let event_type = event.event_type().as_str();
        (self.tenants.is_empty() || self.tenants.iter().any(|t| t == tenant))
            && (self.event_types.is_empty()
                || self
                    .event_types
                    .iter()
                    .any(|pattern| match pattern.strip_suffix('*') {
                        Some(prefix) => event_type.starts_with(prefix),
                        None => pattern == event_type,
                    }))
    }
}

impl WebhookChannel {
    pub fn new(config: WebhookConfig) -> Result<Self, WebhookError> {
        let mut endpoints = Vec::with_capacity(config.endpoints.len());
        let mut by_name = HashMap::new();
        for endpoint in config.endpoints {
            if endpoint.name.is_empty() {
                return Err(WebhookError::MissingName);
            }
            let invalid = |reason: String| WebhookError::InvalidEndpoint {
                name: endpoint.name.clone(),
                reason,
            };
            if endpoint.name.starts_with(ENDPOINT_ID_PREFIX) {
                return Err(invalid(format!(
                    "names starting with {ENDPOINT_ID_PREFIX} are reserved for tenants' endpoints"
                )));
            }
            let url = Url::parse(&endpoint.url).map_err(|err| invalid(format!("url: {err}")))?;
            if !matches!(url.scheme(), "https" | "http") || url.host().is_none() {
                return Err(invalid("url must be http(s)://host/…".into()));
            }
            let key = endpoint
                .secret
                .as_deref()
                .map(secret_key)
                .transpose()
                .map_err(invalid)?;
            if by_name
                .insert(endpoint.name.clone(), endpoints.len())
                .is_some()
            {
                return Err(WebhookError::DuplicateName(endpoint.name));
            }
            endpoints.push(Endpoint {
                name: endpoint.name,
                url,
                key,
                tenants: endpoint.tenants,
                event_types: endpoint.event_types,
            });
        }
        Ok(Self {
            endpoints,
            by_name,
            client: client(config.timeout).build()?,
            timeout: config.timeout,
            tenants: None,
        })
    }

    /// Also delivers to the endpoints tenants register through the API
    /// (`notifykit_core::webhooks`). Their URLs are checked against `policy`
    /// when sent to, and, unless it allows private networks, connections go
    /// only to public addresses as resolved at that moment, so a name that
    /// later points inside your network is refused. Every durable
    /// notification is then dispatched, to look its tenant's endpoints up.
    pub fn with_tenant_endpoints(
        mut self,
        store: Arc<dyn WebhookEndpoints>,
        policy: WebhookPolicy,
    ) -> Result<Self, WebhookError> {
        // No system proxy: it would resolve names itself, past our check.
        let builder = client(self.timeout).no_proxy();
        let builder = if policy.allow_private_networks {
            builder
        } else {
            builder.dns_resolver(Arc::new(PublicOnly))
        };
        self.tenants = Some(TenantEndpoints {
            store,
            policy,
            client: builder.build()?,
        });
        Ok(self)
    }

    async fn deliver_to_tenant(&self, job: &DeliveryJob) -> DeliveryResult {
        let Some(tenants) = &self.tenants else {
            // Another node may have them enabled.
            return DeliveryResult::Retry {
                error: "tenant webhook endpoints are not enabled on this node".into(),
                after: None,
            };
        };
        let endpoint = match tenants
            .store
            .get(job.event.tenant(), &job.destination)
            .await
        {
            Ok(Some(endpoint)) => endpoint,
            Ok(None) => {
                return DeliveryResult::Failed {
                    error: "the endpoint was deleted".into(),
                };
            }
            Err(err) => {
                return DeliveryResult::Retry {
                    error: format!("could not read the endpoint: {err}"),
                    after: None,
                };
            }
        };
        if !endpoint.enabled {
            return DeliveryResult::Failed {
                error: "the endpoint is disabled".into(),
            };
        }
        let url = match tenants.policy.check_url(&endpoint.url) {
            Ok(url) => url,
            Err(reason) => {
                return DeliveryResult::Failed {
                    error: format!("the endpoint's url isn't allowed: {reason}"),
                };
            }
        };
        let keys: Vec<hmac::Key> = endpoint
            .signing_secrets(Utc::now())
            .into_iter()
            .filter_map(|secret| secret_key(secret).ok())
            .collect();
        send(&tenants.client, url, &keys, job, &endpoint.id).await
    }
}

/// Tenants' own endpoints, when enabled.
struct TenantEndpoints {
    store: Arc<dyn WebhookEndpoints>,
    policy: WebhookPolicy,
    client: reqwest::Client,
}

fn client(timeout: Duration) -> reqwest::ClientBuilder {
    reqwest::Client::builder()
        .user_agent(concat!("notifykit/", env!("CARGO_PKG_VERSION")))
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .connect_timeout(timeout.min(Duration::from_secs(5)))
}

/// Resolves names to their public addresses only. Checked at connect time,
/// so DNS rebinding can't point a vetted name inward.
struct PublicOnly;

const NOT_PUBLIC: &str = "resolves to no public address";

impl Resolve for PublicOnly {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let public: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|addr| is_public_ip(addr.ip()))
                .collect();
            if public.is_empty() {
                return Err(format!("{host} {NOT_PUBLIC}").into());
            }
            Ok(Box::new(public.into_iter()) as Addrs)
        })
    }
}

/// `whsec_<base64>` decodes to the key bytes; anything else is the key.
fn secret_key(secret: &str) -> Result<hmac::Key, String> {
    let bytes = match secret.strip_prefix("whsec_") {
        Some(encoded) => STANDARD
            .decode(encoded)
            .map_err(|err| format!("secret: whsec_ is followed by invalid base64: {err}"))?,
        None => secret.as_bytes().to_vec(),
    };
    if bytes.len() < 16 {
        return Err("secret: use at least 16 bytes".into());
    }
    Ok(hmac::Key::new(hmac::HMAC_SHA256, &bytes))
}

/// The `webhook-signature` value for a message.
fn sign(key: &hmac::Key, id: &str, timestamp: i64, body: &[u8]) -> String {
    let mut context = hmac::Context::with_key(key);
    context.update(id.as_bytes());
    context.update(b".");
    context.update(timestamp.to_string().as_bytes());
    context.update(b".");
    context.update(body);
    format!("v1,{}", STANDARD.encode(context.sign().as_ref()))
}

/// Checks a received webhook, for Rust receivers: `signatures` is the
/// `webhook-signature` header (space-separated `v1,…` entries, any of which
/// may match). Also reject old `timestamp`s yourself to stop replays.
pub fn verify(secret: &str, id: &str, timestamp: i64, body: &[u8], signatures: &str) -> bool {
    let Ok(key) = secret_key(secret) else {
        return false;
    };
    let mut message = format!("{id}.{timestamp}.").into_bytes();
    message.extend_from_slice(body);
    signatures.split_whitespace().any(|entry| {
        entry
            .strip_prefix("v1,")
            .and_then(|encoded| STANDARD.decode(encoded).ok())
            // Compares in constant time.
            .is_some_and(|tag| hmac::verify(&key, &message, &tag).is_ok())
    })
}

/// The JSON body every endpoint receives.
#[derive(Serialize)]
struct Body<'a> {
    id: NotificationId,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<Cursor>,
    tenant_id: &'a TenantId,
    target: &'a Target,
    #[serde(rename = "type")]
    event_type: &'a EventType,
    created_at: DateTime<Utc>,
    payload: &'a RawValue,
}

impl<'a> From<&'a NotificationEvent> for Body<'a> {
    fn from(event: &'a NotificationEvent) -> Self {
        Self {
            id: event.id(),
            cursor: event.cursor(),
            tenant_id: event.tenant(),
            target: event.target(),
            event_type: event.event_type(),
            created_at: event.created_at(),
            payload: event.payload(),
        }
    }
}

#[async_trait]
impl Channel for WebhookChannel {
    fn name(&self) -> &str {
        NAME
    }

    fn accepts(&self, event: &NotificationEvent) -> bool {
        self.tenants.is_some() || self.endpoints.iter().any(|endpoint| endpoint.takes(event))
    }

    async fn destinations(
        &self,
        event: &NotificationEvent,
    ) -> Result<Destinations, notifykit_core::BoxError> {
        let mut names: Vec<String> = self
            .endpoints
            .iter()
            .filter(|endpoint| endpoint.takes(event))
            .map(|endpoint| endpoint.name.clone())
            .collect();
        if let Some(tenants) = &self.tenants {
            let owned = tenants.store.list(event.tenant()).await?;
            names.extend(
                owned
                    .into_iter()
                    .filter(|endpoint| endpoint.takes(event.event_type().as_str()))
                    .map(|endpoint| endpoint.id),
            );
        }
        Ok(Destinations::Fixed(names))
    }

    async fn deliver(&self, job: &DeliveryJob) -> DeliveryResult {
        if job.destination.starts_with(ENDPOINT_ID_PREFIX) {
            return self.deliver_to_tenant(job).await;
        }
        let Some(endpoint) = self
            .by_name
            .get(&job.destination)
            .map(|i| &self.endpoints[*i])
        else {
            return DeliveryResult::Failed {
                error: format!(
                    "webhook endpoint {:?} is no longer configured",
                    job.destination
                ),
            };
        };
        let keys: Vec<hmac::Key> = endpoint.key.iter().cloned().collect();
        send(
            &self.client,
            endpoint.url.clone(),
            &keys,
            job,
            &endpoint.name,
        )
        .await
    }
}

/// One signed POST and what its answer means. With several keys (during a
/// rotation), the signature header carries one signature per key.
async fn send(
    client: &reqwest::Client,
    url: Url,
    keys: &[hmac::Key],
    job: &DeliveryJob,
    endpoint: &str,
) -> DeliveryResult {
    let body = match serde_json::to_vec(&Body::from(&*job.event)) {
        Ok(body) => body,
        Err(err) => {
            return DeliveryResult::Failed {
                error: format!("could not encode the notification: {err}"),
            };
        }
    };
    let id = job.event.id().to_string();
    let timestamp = Utc::now().timestamp();
    let mut request = client
        .post(url)
        .header(header::CONTENT_TYPE, "application/json")
        .header("webhook-id", &id)
        .header("webhook-timestamp", timestamp)
        .header("notifykit-attempt", job.attempt);
    if !keys.is_empty() {
        let signatures: Vec<String> = keys
            .iter()
            .map(|key| sign(key, &id, timestamp, &body))
            .collect();
        request = request.header("webhook-signature", signatures.join(" "));
    }
    let response = match request.body(body).send().await {
        Ok(response) => response,
        Err(err) => {
            let cause = describe(&err);
            if cause.contains(NOT_PUBLIC) {
                return DeliveryResult::Failed {
                    error: format!("refused: {cause}"),
                };
            }
            let error = if err.is_timeout() {
                "timed out".to_owned()
            } else {
                format!("request failed: {cause}")
            };
            return DeliveryResult::Retry { error, after: None };
        }
    };
    let status = response.status();
    if status.is_success() {
        return DeliveryResult::Delivered;
    }
    let after = retry_after(response.headers());
    let text = response.text().await.unwrap_or_default();
    let snippet: String = text.trim().chars().take(ERROR_BODY).collect();
    let error = if snippet.is_empty() {
        format!("{status}")
    } else {
        format!("{status}: {snippet}")
    };
    debug!(endpoint, %status, "webhook refused");
    if retryable(status) {
        DeliveryResult::Retry { error, after }
    } else if status.is_redirection() {
        DeliveryResult::Failed {
            error: format!("{error} (redirects are not followed; configure the final URL)"),
        }
    } else {
        DeliveryResult::Failed { error }
    }
}

fn retryable(status: StatusCode) -> bool {
    status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

/// `Retry-After` in seconds (the HTTP-date form is rare for webhooks).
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The example in the Standard Webhooks specification.
    #[test]
    fn signs_like_the_standard_webhooks_example() {
        let key = secret_key("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw").unwrap();
        let signature = sign(
            &key,
            "msg_p5jXN8AQM9LWM0D4loKWxJek",
            1_614_265_330,
            br#"{"test": 2432232314}"#,
        );
        assert_eq!(signature, "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=");
        let verify_with = |signatures: &str| {
            verify(
                "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
                "msg_p5jXN8AQM9LWM0D4loKWxJek",
                1_614_265_330,
                br#"{"test": 2432232314}"#,
                signatures,
            )
        };
        assert!(verify_with(&signature));
        assert!(
            verify_with(&format!("v1,c29tZXRoaW5nIGVsc2U= {signature}")),
            "any of several"
        );
        assert!(!verify_with("v1,c29tZXRoaW5nIGVsc2U="));
        assert!(!verify(
            "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
            "msg_p5jXN8AQM9LWM0D4loKWxJek",
            1_614_265_331,
            br#"{"test": 2432232314}"#,
            &signature,
        ));
    }

    /// The tenant client refuses names that resolve inward, whatever the
    /// URL looked like when it was checked (DNS rebinding).
    #[tokio::test]
    async fn the_tenant_client_only_connects_to_public_addresses() {
        use std::str::FromStr;

        let resolved = PublicOnly
            .resolve(Name::from_str("localhost").unwrap())
            .await;
        let error = resolved.err().expect("localhost isn't public").to_string();
        assert!(error.contains(NOT_PUBLIC), "{error}");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                use tokio::io::AsyncWriteExt;
                let _ = socket
                    .write_all(b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\n\r\n")
                    .await;
            }
        });
        let url = format!("http://localhost:{port}/hook");
        let guarded = client(Duration::from_secs(2))
            .no_proxy()
            .dns_resolver(Arc::new(PublicOnly))
            .build()
            .unwrap();
        let refused = guarded.post(&url).send().await.unwrap_err();
        assert!(
            describe(&refused).contains(NOT_PUBLIC),
            "{}",
            describe(&refused)
        );
        let plain = client(Duration::from_secs(2)).no_proxy().build().unwrap();
        assert_eq!(
            plain.post(&url).send().await.unwrap().status(),
            204,
            "reachable otherwise"
        );
    }

    /// The client `with_tenant_endpoints` builds is the guarded one, unless
    /// the policy allows private networks.
    #[tokio::test]
    async fn tenant_endpoints_get_the_guarded_client() {
        use notifykit_core::NotificationStore;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                use tokio::io::AsyncWriteExt;
                let _ = socket
                    .write_all(b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\n\r\n")
                    .await;
            }
        });
        let store = notifykit_storage_memory::MemoryStore::default();
        let tenant_client = |allow_private_networks: bool| {
            WebhookChannel::new(WebhookConfig::default())
                .unwrap()
                .with_tenant_endpoints(
                    store.webhook_endpoints().unwrap(),
                    WebhookPolicy {
                        allow_http: true,
                        allow_private_networks,
                        ..WebhookPolicy::default()
                    },
                )
                .unwrap()
                .tenants
                .unwrap()
                .client
        };
        let url = format!("http://localhost:{port}/hook");
        let refused = tenant_client(false).post(&url).send().await.unwrap_err();
        assert!(
            describe(&refused).contains(NOT_PUBLIC),
            "{}",
            describe(&refused)
        );
        assert_eq!(
            tenant_client(true)
                .post(&url)
                .send()
                .await
                .unwrap()
                .status(),
            204
        );
    }

    #[test]
    fn endpoints_are_checked() {
        let endpoint = |name: &str, url: &str, secret: Option<&str>| WebhookEndpoint {
            name: name.into(),
            url: url.into(),
            secret: secret.map(str::to_owned),
            ..WebhookEndpoint::default()
        };
        let new = |endpoints| {
            WebhookChannel::new(WebhookConfig {
                endpoints,
                ..WebhookConfig::default()
            })
        };
        assert!(
            new(vec![endpoint(
                "a",
                "https://a.example/hook",
                Some("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
            )])
            .is_ok()
        );
        assert!(matches!(
            new(vec![endpoint("", "https://a.example", None)]),
            Err(WebhookError::MissingName)
        ));
        assert!(matches!(
            new(vec![
                endpoint("a", "https://a.example", None),
                endpoint("a", "https://b.example", None)
            ]),
            Err(WebhookError::DuplicateName(_))
        ));
        for url in ["ftp://a.example", "not a url", "https://"] {
            assert!(new(vec![endpoint("a", url, None)]).is_err(), "{url}");
        }
        assert!(new(vec![endpoint("a", "https://a.example", Some("whsec_***"))]).is_err());
        assert!(new(vec![endpoint("a", "https://a.example", Some("short"))]).is_err());
        assert!(
            new(vec![endpoint("wh_billing", "https://a.example", None)]).is_err(),
            "reserved for tenants' endpoints"
        );
        let printed = format!(
            "{:?}",
            endpoint(
                "a",
                "https://a.example",
                Some("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
            )
        );
        assert!(!printed.contains("MfKQ9r8"), "{printed}");
    }
}
