//! Apple Push Notification service, token-based (`.p8`) authentication.

use std::{path::PathBuf, time::Duration};

use chrono::Utc;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use notifykit_core::DeliveryResult;
use notifykit_types::{NotificationId, PushMessage};
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tracing::debug;

use crate::{
    PushError,
    check::{self, CheckOutcome},
    describe, retry_after, snippet,
    token::TokenCache,
};

const PRODUCTION: &str = "https://api.push.apple.com";
const SANDBOX: &str = "https://api.sandbox.push.apple.com";
/// A well-formed device token no device has: APNs answers `BadDeviceToken`
/// to it only once the provider token is accepted.
const PLACEHOLDER_DEVICE: &str = "0000000000000000000000000000000000000000000000000000000000000000";
/// Apple accepts a provider token for an hour and refuses refreshes more
/// often than every 20 minutes.
const PROVIDER_TOKEN_LIFETIME: Duration = Duration::from_secs(50 * 60);

/// APNs credentials: a token signing key (`AuthKey_XXXXXXXXXX.p8`) from the
/// Apple Developer account, and the app it sends to.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ApnsConfig {
    /// The `.p8` key (PEM), inline (e.g. from a secret).
    pub key: Option<String>,
    /// Or the path of the `.p8` file.
    pub key_file: Option<PathBuf>,
    /// The key's 10-character id.
    pub key_id: String,
    /// The developer team's 10-character id.
    pub team_id: String,
    /// The app's bundle id (`apns-topic`).
    pub topic: String,
    /// `api.sandbox.push.apple.com` (development builds) instead of
    /// `api.push.apple.com`.
    pub sandbox: bool,
    /// Overrides the endpoint; for tests. An `http://` endpoint is spoken
    /// to in HTTP/2 without TLS (h2c), which only a test server accepts.
    pub endpoint: Option<String>,
}

impl std::fmt::Debug for ApnsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApnsConfig")
            .field("key", &self.key.as_ref().map(|_| "<redacted>"))
            .field("key_file", &self.key_file)
            .field("key_id", &self.key_id)
            .field("team_id", &self.team_id)
            .field("topic", &self.topic)
            .field("sandbox", &self.sandbox)
            .field("endpoint", &self.endpoint)
            .finish()
    }
}

pub(crate) struct Apns {
    client: reqwest::Client,
    key: EncodingKey,
    key_id: String,
    team_id: String,
    topic: String,
    endpoint: String,
    token: TokenCache,
}

#[derive(Serialize)]
struct ProviderClaims<'a> {
    iss: &'a str,
    iat: i64,
}

#[derive(Deserialize)]
struct Refusal {
    #[serde(default)]
    reason: String,
}

impl Apns {
    pub(crate) fn new(config: ApnsConfig, timeout: Duration) -> Result<Self, PushError> {
        let invalid = |reason: String| PushError::Apns(reason);
        let pem = match (&config.key, &config.key_file) {
            (Some(key), None) => key.clone(),
            (None, Some(path)) => std::fs::read_to_string(path)
                .map_err(|err| invalid(format!("reading {}: {err}", path.display())))?,
            _ => return Err(invalid("give either key or key_file".into())),
        };
        let key = EncodingKey::from_ec_pem(pem.as_bytes())
            .map_err(|err| invalid(format!("key: {err}")))?;
        for (field, value) in [
            ("key_id", &config.key_id),
            ("team_id", &config.team_id),
            ("topic", &config.topic),
        ] {
            if value.trim().is_empty() {
                return Err(invalid(format!("{field} is required")));
            }
        }
        let endpoint = config
            .endpoint
            .unwrap_or_else(|| if config.sandbox { SANDBOX } else { PRODUCTION }.into())
            .trim_end_matches('/')
            .to_owned();
        url::Url::parse(&endpoint).map_err(|err| invalid(format!("endpoint: {err}")))?;
        let apns = Self {
            // APNs is HTTP/2 only. Over TLS that's negotiated with ALPN; to an
            // http:// test server it is h2c with prior knowledge.
            client: reqwest::Client::builder()
                .user_agent(concat!("notifykit/", env!("CARGO_PKG_VERSION")))
                .http2_prior_knowledge()
                .timeout(timeout)
                .build()?,
            key,
            key_id: config.key_id,
            team_id: config.team_id,
            topic: config.topic,
            endpoint,
            token: TokenCache::default(),
        };
        // Catch an unusable key now rather than at the first delivery.
        apns.sign().map_err(invalid)?;
        Ok(apns)
    }

    /// The provider authentication token: ES256, `kid` = key id,
    /// `iss` = team id.
    fn sign(&self) -> Result<String, String> {
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some(self.key_id.clone());
        let claims = ProviderClaims {
            iss: &self.team_id,
            iat: Utc::now().timestamp(),
        };
        jsonwebtoken::encode(&header, &claims, &self.key)
            .map_err(|err| format!("signing the provider token: {err}"))
    }

    pub(crate) async fn send(
        &self,
        device: &str,
        id: NotificationId,
        message: &PushMessage,
    ) -> DeliveryResult {
        let token = match self
            .token
            .get(|| async { self.sign().map(|token| (token, PROVIDER_TOKEN_LIFETIME)) })
            .await
        {
            Ok(token) => token,
            Err(error) => {
                return DeliveryResult::Failed {
                    error: format!("apns: {error}"),
                };
            }
        };
        let response = match self.post(&token, device, id, message).await {
            Ok(response) => response,
            Err(err) => {
                let error = if err.is_timeout() {
                    "apns: timed out".to_owned()
                } else {
                    format!("apns: request failed: {}", describe(&err))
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
        let reason = serde_json::from_str::<Refusal>(&text)
            .map(|refusal| refusal.reason)
            .unwrap_or_else(|_| snippet(&text));
        debug!(%status, %reason, "apns refused");
        let result = classify(status, &reason, after);
        if matches!(
            reason.as_str(),
            "ExpiredProviderToken" | "InvalidProviderToken"
        ) {
            self.token.reject(&token).await;
        }
        result
    }

    async fn post(
        &self,
        token: &str,
        device: &str,
        id: NotificationId,
        message: &PushMessage,
    ) -> Result<reqwest::Response, reqwest::Error> {
        self.client
            .post(format!("{}/3/device/{device}", self.endpoint))
            .bearer_auth(token)
            .header("apns-topic", &self.topic)
            .header("apns-push-type", "alert")
            .header("apns-priority", "10")
            .header("apns-id", id.as_uuid().to_string())
            .json(&payload(message))
            .send()
            .await
    }

    /// Sends the test notification to `device`, or to a placeholder token
    /// that tests the provider token only.
    pub(crate) async fn check(&self, device: Option<&str>) -> CheckOutcome {
        let fail = |detail: String| CheckOutcome::failed("apns", detail);
        let token = match self.sign() {
            Ok(token) => token,
            Err(error) => return fail(error),
        };
        let response = match self
            .post(
                &token,
                device.unwrap_or(PLACEHOLDER_DEVICE),
                NotificationId::new(),
                &check::message(),
            )
            .await
        {
            Ok(response) => response,
            Err(err) => {
                return fail(format!(
                    "could not reach {}: {}",
                    self.endpoint,
                    describe(&err)
                ));
            }
        };
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        let reason = serde_json::from_str::<Refusal>(&text)
            .map(|refusal| refusal.reason)
            .unwrap_or_else(|_| snippet(&text));
        let who = format!(
            "{}, key {}, team {}, topic {}",
            self.endpoint, self.key_id, self.team_id, self.topic
        );
        let (ok, what) = match (device, status.as_u16(), reason.as_str()) {
            (Some(_), 200, _) => (
                true,
                "APNs accepted a test notification for the device: check that it showed up"
                    .to_owned(),
            ),
            (None, 200 | 400, "" | "BadDeviceToken") => (
                true,
                "APNs accepted the key, key id and team id. The topic and a delivery weren't \
                 tested: pass --apns-token <device token> to send a test notification"
                    .to_owned(),
            ),
            (Some(_), 400, "BadDeviceToken") => (
                false,
                "APNs doesn't know this device token here: tokens from development builds \
                 work only with sandbox = true, from TestFlight and App Store builds only \
                 with sandbox = false"
                    .to_owned(),
            ),
            (_, 410, _) | (_, _, "Unregistered") => (
                false,
                "The app was uninstalled from this device, or its token changed".to_owned(),
            ),
            (_, _, "DeviceTokenNotForTopic") => (
                false,
                "The device token belongs to another app than the topic".to_owned(),
            ),
            (_, _, "InvalidProviderToken") => (
                false,
                "Apple refused the key: check that key_id is the .p8 key's id, team_id \
                 the team it belongs to, and that the key wasn't revoked"
                    .to_owned(),
            ),
            (_, _, "ExpiredProviderToken") => (
                false,
                "Apple says the provider token is too old: check this machine's clock".to_owned(),
            ),
            (_, _, "TopicDisallowed" | "BadTopic" | "MissingTopic") => (
                false,
                "The topic must be the bundle id of an app of this team with push \
                 notifications enabled"
                    .to_owned(),
            ),
            _ => (false, String::new()),
        };
        let answer = format!("{status} {reason}");
        let detail = if what.is_empty() {
            format!("{who}: {}", answer.trim_end())
        } else if ok {
            format!("{who}: {what}")
        } else {
            format!("{who}: {}. {what}", answer.trim_end())
        };
        CheckOutcome {
            platform: "apns",
            ok,
            detail,
        }
    }
}

/// `{"aps": {"alert": {"title", "body"}}, …data}`.
fn payload(message: &PushMessage) -> Value {
    let mut payload = Map::new();
    payload.insert(
        "aps".into(),
        json!({ "alert": { "title": message.title, "body": message.body } }),
    );
    for (key, value) in &message.data {
        payload.insert(key.clone(), Value::String(value.clone()));
    }
    Value::Object(payload)
}

fn classify(status: StatusCode, reason: &str, after: Option<Duration>) -> DeliveryResult {
    let error = format!("apns: {status} {reason}");
    if status == StatusCode::GONE
        || (status == StatusCode::BAD_REQUEST
            && matches!(reason, "BadDeviceToken" | "DeviceTokenNotForTopic"))
    {
        return DeliveryResult::Gone { error };
    }
    let provider_token = status == StatusCode::FORBIDDEN
        && matches!(reason, "ExpiredProviderToken" | "InvalidProviderToken");
    if provider_token || status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        return DeliveryResult::Retry { error, after };
    }
    DeliveryResult::Failed { error }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_apns_errors() {
        let gone = |status: u16, reason: &str| {
            matches!(
                classify(StatusCode::from_u16(status).unwrap(), reason, None),
                DeliveryResult::Gone { .. }
            )
        };
        let retry = |status: u16, reason: &str| {
            matches!(
                classify(StatusCode::from_u16(status).unwrap(), reason, None),
                DeliveryResult::Retry { .. }
            )
        };
        let failed = |status: u16, reason: &str| {
            matches!(
                classify(StatusCode::from_u16(status).unwrap(), reason, None),
                DeliveryResult::Failed { .. }
            )
        };
        assert!(gone(410, "Unregistered"));
        assert!(gone(400, "BadDeviceToken"));
        assert!(gone(400, "DeviceTokenNotForTopic"));
        assert!(retry(403, "ExpiredProviderToken"));
        assert!(retry(403, "InvalidProviderToken"));
        assert!(retry(429, "TooManyRequests"));
        assert!(retry(500, "InternalServerError"));
        assert!(retry(503, "ServiceUnavailable"));
        assert!(failed(400, "PayloadTooLarge"));
        assert!(failed(400, "TopicDisallowed"));
        assert!(failed(403, "BadCertificateEnvironment"));
        assert_eq!(
            classify(StatusCode::BAD_REQUEST, "BadTopic", None),
            DeliveryResult::Failed {
                error: "apns: 400 Bad Request BadTopic".into()
            }
        );
    }

    #[test]
    fn payload_shape() {
        let message = PushMessage::new("Order completed", "SO123").data("order_id", "SO123");
        assert_eq!(
            payload(&message),
            json!({ "aps": { "alert": { "title": "Order completed", "body": "SO123" } }, "order_id": "SO123" })
        );
    }
}
