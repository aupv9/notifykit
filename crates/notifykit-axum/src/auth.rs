use async_trait::async_trait;
use axum::{
    extract::Query,
    http::{HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use notifykit_types::{Recipient, TenantScope};
use serde::Deserialize;

use crate::error::json_error;

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    /// No credentials at all: 401.
    #[error("missing credentials")]
    Missing,

    /// Credentials that can't be trusted (bad signature, expired, …): 401.
    #[error("invalid credentials: {0}")]
    Invalid(String),

    /// Valid credentials without the required permission: 403.
    #[error("forbidden: {0}")]
    Forbidden(String),

    /// Credentials couldn't be checked right now (e.g. key fetch): 503.
    #[error("authentication temporarily unavailable")]
    Unavailable,
}

impl IntoResponse for AuthError {
    fn into_response(self) -> Response {
        let (status, code, challenge) = match &self {
            // RFC 6750 §3: without credentials, no error code in the challenge.
            Self::Missing => (StatusCode::UNAUTHORIZED, "unauthorized", None),
            Self::Invalid(_) => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                Some("invalid_token"),
            ),
            Self::Forbidden(_) => (
                StatusCode::FORBIDDEN,
                "forbidden",
                Some("insufficient_scope"),
            ),
            Self::Unavailable => (StatusCode::SERVICE_UNAVAILABLE, "unavailable", None),
        };
        let mut response = json_error(status, code, &self);
        if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            let value = match challenge {
                Some(error) => format!(r#"Bearer realm="notifykit", error="{error}""#),
                None => r#"Bearer realm="notifykit""#.to_owned(),
            };
            if let Ok(value) = HeaderValue::from_str(&value) {
                response
                    .headers_mut()
                    .insert(header::WWW_AUTHENTICATE, value);
            }
        }
        response
    }
}

/// Who is behind a stream or inbox request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    pub recipient: Recipient,
    /// When the credentials stop being valid. Streams are closed then, so a
    /// revoked or expired token can't keep a connection alive forever.
    pub expires_at: Option<DateTime<Utc>>,
}

impl From<Recipient> for Identity {
    fn from(recipient: Recipient) -> Self {
        Self {
            recipient,
            expires_at: None,
        }
    }
}

/// Resolves the end user behind a stream or inbox request.
///
/// Browsers' `EventSource` cannot set request headers, so streams usually
/// authenticate with a cookie or a short-lived `?access_token=`.
#[async_trait]
pub trait Authenticator: Send + Sync + 'static {
    async fn authenticate(&self, request: &Parts) -> Result<Identity, AuthError>;
}

/// Lets several routers share one authenticator (and its key cache).
#[async_trait]
impl<T: Authenticator + ?Sized> Authenticator for std::sync::Arc<T> {
    async fn authenticate(&self, request: &Parts) -> Result<Identity, AuthError> {
        (**self).authenticate(request).await
    }
}

/// Decides whether a request may publish, and to which tenants.
#[async_trait]
pub trait PublishAuthorizer: Send + Sync + 'static {
    async fn authorize(&self, request: &Parts) -> Result<TenantScope, AuthError>;
}

#[async_trait]
impl<T: PublishAuthorizer + ?Sized> PublishAuthorizer for std::sync::Arc<T> {
    async fn authorize(&self, request: &Parts) -> Result<TenantScope, AuthError> {
        (**self).authorize(request).await
    }
}

/// **Development only.** Believes whatever the client claims to be, and
/// lets anyone publish anywhere.
///
/// Reads `x-notifykit-tenant` / `x-notifykit-user` headers, falling back to
/// `?tenant=..&user=..` query parameters (for browser `EventSource`).
#[derive(Debug, Default, Clone, Copy)]
pub struct InsecureDevAuthenticator;

#[derive(Default, Deserialize)]
struct DevQuery {
    tenant: Option<String>,
    user: Option<String>,
}

#[async_trait]
impl Authenticator for InsecureDevAuthenticator {
    async fn authenticate(&self, request: &Parts) -> Result<Identity, AuthError> {
        let header = |name: &str| {
            request
                .headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned)
        };
        let Query(query) = Query::<DevQuery>::try_from_uri(&request.uri).unwrap_or_default();

        let tenant = header("x-notifykit-tenant")
            .or(query.tenant)
            .ok_or(AuthError::Missing)?;
        let user = header("x-notifykit-user")
            .or(query.user)
            .ok_or(AuthError::Missing)?;
        let recipient = Recipient::new(tenant, user);
        recipient
            .validate()
            .map_err(|err| AuthError::Invalid(err.to_string()))?;
        Ok(recipient.into())
    }
}

#[async_trait]
impl PublishAuthorizer for InsecureDevAuthenticator {
    async fn authorize(&self, _request: &Parts) -> Result<TenantScope, AuthError> {
        Ok(TenantScope::Any)
    }
}
