//! Firebase Cloud Messaging, HTTP v1 API.

use std::{path::PathBuf, time::Duration};

use chrono::Utc;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use notifykit_core::DeliveryResult;
use notifykit_types::PushMessage;
use reqwest::{StatusCode, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tracing::debug;

use crate::{
    PushError,
    check::{self, CheckOutcome, FcmMode},
    describe, retry_after, snippet,
    token::TokenCache,
};

const SCOPE: &str = "https://www.googleapis.com/auth/firebase.messaging";
const DEFAULT_ENDPOINT: &str = "https://fcm.googleapis.com";
/// Assertions are valid for an hour, the most Google accepts.
const ASSERTION_LIFETIME: i64 = 3600;
/// Stop using an access token this long before it expires.
const EXPIRY_MARGIN: Duration = Duration::from_secs(5 * 60);

/// FCM credentials: a service account key with the "Firebase Cloud
/// Messaging API Admin" role, as downloaded from the Firebase console.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FcmConfig {
    /// The key file's JSON, inline (e.g. from a secret).
    pub service_account_json: Option<String>,
    /// Or the path of the key file.
    pub service_account_file: Option<PathBuf>,
    /// Overrides the key's `project_id`.
    pub project_id: Option<String>,
    /// Default `https://fcm.googleapis.com`; for tests.
    pub endpoint: String,
    /// Overrides the key's `token_uri`; for tests.
    pub token_uri: Option<String>,
}

impl Default for FcmConfig {
    fn default() -> Self {
        Self {
            service_account_json: None,
            service_account_file: None,
            project_id: None,
            endpoint: DEFAULT_ENDPOINT.into(),
            token_uri: None,
        }
    }
}

impl std::fmt::Debug for FcmConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FcmConfig")
            .field(
                "service_account_json",
                &self.service_account_json.as_ref().map(|_| "<redacted>"),
            )
            .field("service_account_file", &self.service_account_file)
            .field("project_id", &self.project_id)
            .field("endpoint", &self.endpoint)
            .field("token_uri", &self.token_uri)
            .finish()
    }
}

/// The fields of a service account key file we use.
#[derive(Deserialize)]
struct ServiceAccount {
    client_email: String,
    private_key: String,
    #[serde(default)]
    private_key_id: Option<String>,
    token_uri: String,
    #[serde(default)]
    project_id: Option<String>,
}

pub(crate) struct Fcm {
    client: reqwest::Client,
    client_email: String,
    key: EncodingKey,
    key_id: Option<String>,
    token_uri: String,
    project: String,
    send_url: String,
    token: TokenCache,
}

#[derive(Deserialize)]
struct AccessToken {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

#[derive(Serialize)]
struct Assertion<'a> {
    iss: &'a str,
    scope: &'a str,
    aud: &'a str,
    iat: i64,
    exp: i64,
}

impl Fcm {
    pub(crate) fn new(config: FcmConfig, timeout: Duration) -> Result<Self, PushError> {
        let invalid = |reason: String| PushError::Fcm(reason);
        let json = match (&config.service_account_json, &config.service_account_file) {
            (Some(json), None) => json.clone(),
            (None, Some(path)) => std::fs::read_to_string(path)
                .map_err(|err| invalid(format!("reading {}: {err}", path.display())))?,
            _ => {
                return Err(invalid(
                    "give either service_account_json or service_account_file".into(),
                ));
            }
        };
        let account: ServiceAccount = serde_json::from_str(&json)
            .map_err(|err| invalid(format!("not a service account key: {err}")))?;
        let key = EncodingKey::from_rsa_pem(account.private_key.as_bytes())
            .map_err(|err| invalid(format!("private_key: {err}")))?;
        let project = config
            .project_id
            .or(account.project_id)
            .filter(|project| !project.is_empty())
            .ok_or_else(|| invalid("no project_id in the key or the config".into()))?;
        let token_uri = config.token_uri.unwrap_or(account.token_uri);
        url::Url::parse(&token_uri).map_err(|err| invalid(format!("token_uri: {err}")))?;
        let endpoint = config.endpoint.trim_end_matches('/');
        url::Url::parse(endpoint).map_err(|err| invalid(format!("endpoint: {err}")))?;
        let fcm = Self {
            client: reqwest::Client::builder()
                .user_agent(concat!("notifykit/", env!("CARGO_PKG_VERSION")))
                .timeout(timeout)
                .build()?,
            client_email: account.client_email,
            key,
            key_id: account.private_key_id,
            token_uri,
            send_url: format!("{endpoint}/v1/projects/{project}/messages:send"),
            project,
            token: TokenCache::default(),
        };
        // Catch an unusable key now rather than at the first delivery.
        fcm.assertion().map_err(invalid)?;
        Ok(fcm)
    }

    /// The signed JWT exchanged for an access token.
    fn assertion(&self) -> Result<String, String> {
        let iat = Utc::now().timestamp();
        let mut header = Header::new(Algorithm::RS256);
        header.kid.clone_from(&self.key_id);
        let claims = Assertion {
            iss: &self.client_email,
            scope: SCOPE,
            aud: &self.token_uri,
            iat,
            exp: iat + ASSERTION_LIFETIME,
        };
        jsonwebtoken::encode(&header, &claims, &self.key)
            .map_err(|err| format!("signing the token request: {err}"))
    }

    async fn access_token(&self) -> Result<String, String> {
        self.token
            .get(|| async {
                let assertion = self.assertion()?;
                let form = url::form_urlencoded::Serializer::new(String::new())
                    .append_pair("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
                    .append_pair("assertion", &assertion)
                    .finish();
                let response = self
                    .client
                    .post(&self.token_uri)
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(form)
                    .send()
                    .await
                    .map_err(|err| format!("token request failed: {}", describe(&err)))?;
                let status = response.status();
                let text = response.text().await.unwrap_or_default();
                if !status.is_success() {
                    return Err(format!(
                        "token request refused: {status}: {}",
                        snippet(&text)
                    ));
                }
                let token: AccessToken = serde_json::from_str(&text)
                    .map_err(|err| format!("unexpected token response: {err}"))?;
                let lifetime = Duration::from_secs(token.expires_in.unwrap_or(3600));
                let keep_for = lifetime.checked_sub(EXPIRY_MARGIN).unwrap_or(lifetime / 2);
                Ok((token.access_token, keep_for))
            })
            .await
    }

    pub(crate) async fn send(&self, device: &str, message: &PushMessage) -> DeliveryResult {
        let token = match self.access_token().await {
            Ok(token) => token,
            Err(error) => {
                return DeliveryResult::Retry {
                    error: format!("fcm: {error}"),
                    after: None,
                };
            }
        };
        let body = request_body(device, message);
        let response = match self.post(&token, &body).await {
            Ok(response) => response,
            Err(err) => {
                let error = if err.is_timeout() {
                    "fcm: timed out".to_owned()
                } else {
                    format!("fcm: request failed: {}", describe(&err))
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
        let refusal = Refusal::parse(&text);
        debug!(%status, code = ?refusal.code, "fcm refused");
        if status == StatusCode::UNAUTHORIZED {
            self.token.reject(&token).await;
        }
        classify(status, &refusal, after)
    }

    async fn post(&self, token: &str, body: &Value) -> Result<reqwest::Response, reqwest::Error> {
        self.client
            .post(&self.send_url)
            .bearer_auth(token)
            .json(body)
            .send()
            .await
    }

    /// Gets an access token, then has FCM validate (or, with
    /// [`FcmMode::Deliver`], deliver) a message to `device`, or to
    /// [`check::TOPIC`] without one.
    pub(crate) async fn check(&self, device: Option<&str>, mode: FcmMode) -> CheckOutcome {
        let fail = |detail: String| CheckOutcome::failed("fcm", detail);
        let token = match self.access_token().await {
            Ok(token) => token,
            Err(error) if error.starts_with("token request refused") => {
                return fail(format!(
                    "{error}. Google refused the service account key {}: check that it \
                     wasn't deleted or disabled, and that this machine's clock is right",
                    self.client_email
                ));
            }
            Err(error) => return fail(error),
        };
        let message = check::message();
        let mut body = match device {
            Some(device) => request_body(device, &message),
            None => addressed("topic", check::TOPIC, &message),
        };
        body["validate_only"] = json!(mode == FcmMode::ValidateOnly);
        let response = match self.post(&token, &body).await {
            Ok(response) => response,
            Err(err) => return fail(format!("request failed: {}", describe(&err))),
        };
        let status = response.status();
        let account = format!(
            "project {}, service account {}",
            self.project, self.client_email
        );
        if status.is_success() {
            let what = match (device, mode) {
                (Some(_), FcmMode::Deliver) => "FCM accepted a test notification for the \
                                                device: check that it showed up"
                    .to_owned(),
                (Some(_), FcmMode::ValidateOnly) => "FCM validated a message to the device \
                                                     token; nothing was sent (add --send to \
                                                     deliver it)"
                    .to_owned(),
                (None, _) => format!(
                    "FCM validated a message to the topic {:?}; nothing was sent",
                    check::TOPIC
                ),
            };
            return CheckOutcome::passed("fcm", format!("{account}: {what}"));
        }
        let refusal = Refusal::parse(&response.text().await.unwrap_or_default());
        let hint = match (status.as_u16(), refusal.code.as_deref()) {
            (_, Some("SENDER_ID_MISMATCH")) => {
                "The device token belongs to another Firebase project".to_owned()
            }
            (_, Some("UNREGISTERED")) => {
                "The device token is no longer valid: the app was uninstalled or its token \
                 changed"
                    .to_owned()
            }
            (400, _) if refusal.message.to_ascii_lowercase().contains("token") => {
                "That is not an FCM registration token".to_owned()
            }
            (403, _) => format!(
                "Give the service account the \"Firebase Cloud Messaging API Admin\" role, \
                 and enable the Firebase Cloud Messaging API in project {}",
                self.project
            ),
            (404, _) => format!(
                "Check project_id: is {:?} a Firebase project?",
                self.project
            ),
            _ => String::new(),
        };
        let answer = refusal.describe(status);
        let mut detail = format!("{account}: {}", answer.trim_start_matches("fcm: "));
        if !hint.is_empty() {
            detail.push_str(". ");
            detail.push_str(&hint);
        }
        fail(detail)
    }
}

/// `{"message": {"token", "notification": {"title", "body"}, "data"?}}`.
fn request_body(device: &str, message: &PushMessage) -> Value {
    addressed("token", device, message)
}

/// A message to a `token` or a `topic`.
fn addressed(target: &str, value: &str, message: &PushMessage) -> Value {
    let mut fcm = json!({
        target: value,
        "notification": { "title": message.title, "body": message.body },
    });
    if !message.data.is_empty() {
        fcm["data"] = json!(message.data);
    }
    json!({ "message": fcm })
}

/// What an FCM error body says: `error.status`, `error.message`, and the
/// FCM-specific `errorCode` in `error.details`.
#[derive(Debug, Default)]
struct Refusal {
    status: Option<String>,
    code: Option<String>,
    message: String,
}

impl Refusal {
    fn parse(text: &str) -> Self {
        let Ok(body) = serde_json::from_str::<Value>(text) else {
            return Self {
                message: snippet(text),
                ..Self::default()
            };
        };
        let error = &body["error"];
        let code = error["details"]
            .as_array()
            .into_iter()
            .flatten()
            .find_map(|detail| detail["errorCode"].as_str())
            .map(str::to_owned);
        Self {
            status: error["status"].as_str().map(str::to_owned),
            code,
            message: error["message"]
                .as_str()
                .map_or_else(|| snippet(text), snippet),
        }
    }

    fn describe(&self, status: StatusCode) -> String {
        let reason = self
            .code
            .as_deref()
            .or(self.status.as_deref())
            .unwrap_or("");
        format!("fcm: {status} {reason}: {}", self.message)
    }
}

fn classify(status: StatusCode, refusal: &Refusal, after: Option<Duration>) -> DeliveryResult {
    let error = refusal.describe(status);
    let code = refusal.code.as_deref();
    let invalid_token = (code == Some("INVALID_ARGUMENT")
        || refusal.status.as_deref() == Some("INVALID_ARGUMENT"))
        && refusal.message.to_ascii_lowercase().contains("token");
    if matches!(code, Some("UNREGISTERED" | "SENDER_ID_MISMATCH")) || invalid_token {
        return DeliveryResult::Gone { error };
    }
    if status == StatusCode::UNAUTHORIZED
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
    {
        return DeliveryResult::Retry { error, after };
    }
    DeliveryResult::Failed { error }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refusal(status: u16, body: Value) -> DeliveryResult {
        let status = StatusCode::from_u16(status).unwrap();
        classify(status, &Refusal::parse(&body.to_string()), None)
    }

    fn fcm_error(code: u16, status: &str, error_code: Option<&str>, message: &str) -> Value {
        let details = error_code.map_or_else(Vec::new, |error_code| {
            vec![json!({
                "@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError",
                "errorCode": error_code
            })]
        });
        json!({ "error": { "code": code, "status": status, "message": message, "details": details } })
    }

    #[test]
    fn maps_fcm_errors() {
        let gone = |r: &DeliveryResult| matches!(r, DeliveryResult::Gone { .. });
        let retry = |r: &DeliveryResult| matches!(r, DeliveryResult::Retry { .. });
        let failed = |r: &DeliveryResult| matches!(r, DeliveryResult::Failed { .. });

        assert!(gone(&refusal(
            404,
            fcm_error(
                404,
                "NOT_FOUND",
                Some("UNREGISTERED"),
                "Requested entity was not found."
            )
        )));
        assert!(gone(&refusal(
            403,
            fcm_error(
                403,
                "PERMISSION_DENIED",
                Some("SENDER_ID_MISMATCH"),
                "SenderId mismatch"
            )
        )));
        assert!(gone(&refusal(
            400,
            fcm_error(
                400,
                "INVALID_ARGUMENT",
                Some("INVALID_ARGUMENT"),
                "The registration token is not a valid FCM registration token"
            )
        )));
        // Invalid, but not because of the token: the message itself is wrong.
        assert!(failed(&refusal(
            400,
            fcm_error(
                400,
                "INVALID_ARGUMENT",
                Some("INVALID_ARGUMENT"),
                "Invalid value at 'message.data[0].value'"
            )
        )));
        assert!(retry(&refusal(
            401,
            fcm_error(
                401,
                "UNAUTHENTICATED",
                None,
                "Request had invalid authentication credentials."
            )
        )));
        assert!(retry(&refusal(
            429,
            fcm_error(429, "RESOURCE_EXHAUSTED", Some("QUOTA_EXCEEDED"), "quota")
        )));
        assert!(retry(&refusal(
            503,
            fcm_error(503, "UNAVAILABLE", Some("UNAVAILABLE"), "try later")
        )));
        assert!(retry(&refusal(500, json!("not even json"))));
        assert!(failed(&refusal(
            403,
            fcm_error(403, "PERMISSION_DENIED", None, "no permission")
        )));

        let DeliveryResult::Gone { error } = refusal(
            404,
            fcm_error(
                404,
                "NOT_FOUND",
                Some("UNREGISTERED"),
                "Requested entity was not found.",
            ),
        ) else {
            unreachable!()
        };
        assert_eq!(
            error,
            "fcm: 404 Not Found UNREGISTERED: Requested entity was not found."
        );
    }

    #[test]
    fn message_shape() {
        let message =
            PushMessage::new("Order completed", "SO123 is on its way").data("order_id", "SO123");
        assert_eq!(
            request_body("device-token", &message),
            json!({ "message": {
                "token": "device-token",
                "notification": { "title": "Order completed", "body": "SO123 is on its way" },
                "data": { "order_id": "SO123" },
            }})
        );
        let bare = request_body("t", &PushMessage::new("a", "b"));
        assert!(bare["message"].get("data").is_none());
    }
}
