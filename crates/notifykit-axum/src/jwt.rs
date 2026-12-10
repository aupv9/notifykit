//! Bearer-token authentication backed by [`notifykit_auth::JwtVerifier`].

use std::sync::Arc;

use async_trait::async_trait;
use axum::{
    extract::Query,
    http::{header, request::Parts},
};
use notifykit_auth::{JwtVerifier, TokenError};
use notifykit_types::TenantScope;
use serde::Deserialize;
use tracing::debug;

use crate::{AuthError, Authenticator, Identity, PublishAuthorizer};

/// Where end-user tokens may come from. The `Authorization: Bearer` header
/// always works. Services publishing notifications must use the header.
#[derive(Clone, Debug)]
pub struct TokenSources {
    /// `?access_token=`: what a browser `EventSource` can send. Tokens in
    /// URLs end up in proxy logs and browser history, so keep them
    /// short-lived. NotifyKit itself never logs query strings.
    pub query: bool,
    /// A cookie name, for same-site setups.
    pub cookie: Option<String>,
}

impl Default for TokenSources {
    fn default() -> Self {
        Self {
            query: true,
            cookie: None,
        }
    }
}

/// JWT authentication for streams, inboxes and publishing.
#[derive(Clone, Debug)]
pub struct JwtAuth {
    verifier: Arc<JwtVerifier>,
    sources: TokenSources,
}

impl JwtAuth {
    pub fn new(verifier: JwtVerifier) -> Self {
        Self::with_sources(verifier, TokenSources::default())
    }

    pub fn with_sources(verifier: JwtVerifier, sources: TokenSources) -> Self {
        Self {
            verifier: Arc::new(verifier),
            sources,
        }
    }

    fn user_token(&self, request: &Parts) -> Result<Option<String>, AuthError> {
        if let Some(token) = bearer(request)? {
            return Ok(Some(token.to_owned()));
        }
        if self.sources.query {
            #[derive(Deserialize)]
            struct AccessToken {
                access_token: Option<String>,
            }
            if let Ok(Query(AccessToken {
                access_token: Some(token),
            })) = Query::try_from_uri(&request.uri)
            {
                return Ok(Some(token));
            }
        }
        if let Some(name) = &self.sources.cookie {
            return Ok(cookie(request, name));
        }
        Ok(None)
    }
}

#[async_trait]
impl Authenticator for JwtAuth {
    async fn authenticate(&self, request: &Parts) -> Result<Identity, AuthError> {
        let token = self.user_token(request)?.ok_or(AuthError::Missing)?;
        let user = self.verifier.verify_user(&token).await.map_err(rejected)?;
        Ok(Identity {
            recipient: user.recipient,
            expires_at: Some(user.expires_at),
        })
    }
}

#[async_trait]
impl PublishAuthorizer for JwtAuth {
    async fn authorize(&self, request: &Parts) -> Result<TenantScope, AuthError> {
        let token = bearer(request)?.ok_or(AuthError::Missing)?;
        let publisher = self
            .verifier
            .verify_publisher(token)
            .await
            .map_err(rejected)?;
        debug!(subject = ?publisher.subject, tenants = ?publisher.tenants, "publisher authorized");
        Ok(publisher.tenants)
    }
}

/// `Authorization: Bearer <token>`; the scheme is case-insensitive.
fn bearer(request: &Parts) -> Result<Option<&str>, AuthError> {
    let Some(value) = request.headers.get(header::AUTHORIZATION) else {
        return Ok(None);
    };
    let value = value
        .to_str()
        .map_err(|_| AuthError::Invalid("malformed Authorization header".into()))?;
    match value.split_once(' ') {
        Some((scheme, token))
            if scheme.eq_ignore_ascii_case("bearer") && !token.trim().is_empty() =>
        {
            Ok(Some(token.trim()))
        }
        _ => Err(AuthError::Invalid(
            "expected `Authorization: Bearer <token>`".into(),
        )),
    }
}

fn cookie(request: &Parts, name: &str) -> Option<String> {
    request
        .headers
        .get_all(header::COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value.to_owned())
}

/// The reasons are coarse ("expired", "wrong audience") and help clients
/// fix their setup without helping anyone forge a token.
fn rejected(err: TokenError) -> AuthError {
    debug!(%err, "token rejected");
    if err.is_forbidden() {
        AuthError::Forbidden(err.to_string())
    } else {
        AuthError::Invalid(err.to_string())
    }
}
