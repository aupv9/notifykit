//! Fetching, caching and rotating JWKS signing keys.

use std::{
    collections::HashMap,
    sync::{Arc, PoisonError, RwLock},
    time::{Duration, Instant},
};

use jsonwebtoken::{
    Algorithm, DecodingKey,
    jwk::{Jwk, PublicKeyUse},
};
use reqwest::{Client, Url};
use serde::Deserialize;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::ConfigError;

/// A usable verification key, optionally bound to one algorithm by its JWK.
#[derive(Clone)]
pub(crate) struct Key {
    pub decoding: DecodingKey,
    pub algorithm: Option<Algorithm>,
}

struct KeySet {
    by_kid: HashMap<String, Key>,
    /// Used for tokens without `kid` when the set has exactly one key.
    only: Option<Key>,
    fetched_at: Instant,
}

impl KeySet {
    fn get(&self, kid: Option<&str>) -> Option<Key> {
        match kid {
            Some(kid) => self.by_kid.get(kid).cloned(),
            None => self.only.clone(),
        }
    }
}

/// Keys from a JWKS URL. Refreshed when older than `max_age`, or when a
/// token names an unknown `kid` (key rotation), at most every `min_refresh`.
pub(crate) struct JwksCache {
    url: Url,
    client: Client,
    algorithms: Vec<Algorithm>,
    max_age: Duration,
    min_refresh: Duration,
    keys: RwLock<Arc<KeySet>>,
    /// Single-flight guard; holds the time of the last fetch attempt,
    /// successful or not, so failures are rate-limited too.
    last_attempt: Mutex<Instant>,
}

#[derive(Clone, Copy)]
enum Reason {
    Stale,
    UnknownKey,
}

impl JwksCache {
    pub async fn new(
        url: Url,
        client: Client,
        algorithms: Vec<Algorithm>,
        max_age: Duration,
        min_refresh: Duration,
    ) -> Result<Self, ConfigError> {
        let keys = fetch(&client, &url, &algorithms).await?;
        if keys.by_kid.is_empty() && keys.only.is_none() {
            return Err(ConfigError::Invalid(format!(
                "JWKS at {url} has no usable signing key for the allowed algorithms"
            )));
        }
        Ok(Self {
            url,
            client,
            algorithms,
            max_age,
            min_refresh,
            keys: RwLock::new(Arc::new(keys)),
            last_attempt: Mutex::new(Instant::now()),
        })
    }

    pub async fn key(&self, kid: Option<&str>) -> Option<Key> {
        if self.current().fetched_at.elapsed() > self.max_age {
            // Failure is fine here: the stale keys are still valid keys.
            self.refresh(Reason::Stale).await;
        }
        if let Some(key) = self.current().get(kid) {
            return Some(key);
        }
        // The IdP may have rotated in a key we haven't seen yet.
        if self.refresh(Reason::UnknownKey).await {
            return self.current().get(kid);
        }
        None
    }

    fn current(&self) -> Arc<KeySet> {
        Arc::clone(&self.keys.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Returns whether a fetch happened and succeeded.
    async fn refresh(&self, reason: Reason) -> bool {
        let mut last_attempt = self.last_attempt.lock().await;
        let still_needed = match reason {
            // Someone else may have refreshed while we waited for the lock.
            Reason::Stale => self.current().fetched_at.elapsed() > self.max_age,
            Reason::UnknownKey => true,
        };
        if !still_needed || last_attempt.elapsed() < self.min_refresh {
            return false;
        }
        *last_attempt = Instant::now();
        match fetch(&self.client, &self.url, &self.algorithms).await {
            Ok(keys) => {
                debug!(url = %self.url, keys = keys.by_kid.len(), "refreshed JWKS");
                metrics::counter!(crate::metrics::JWKS_REFRESHES_TOTAL, "result" => "ok")
                    .increment(1);
                *self.keys.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(keys);
                true
            }
            Err(err) => {
                warn!(%err, "JWKS refresh failed; keeping the keys we have");
                metrics::counter!(crate::metrics::JWKS_REFRESHES_TOTAL, "result" => "error")
                    .increment(1);
                false
            }
        }
    }
}

#[derive(Deserialize)]
struct RawJwkSet {
    keys: Vec<serde_json::Value>,
}

async fn fetch(
    client: &Client,
    url: &Url,
    algorithms: &[Algorithm],
) -> Result<KeySet, ConfigError> {
    let fetch_error = |source| ConfigError::Fetch {
        url: url.to_string(),
        source,
    };
    let raw: RawJwkSet = client
        .get(url.clone())
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(fetch_error)?
        .json()
        .await
        .map_err(fetch_error)?;

    let mut keys = Vec::new();
    // Key by key: one encryption key or unknown algorithm in the set must
    // not take every other key down with it.
    for value in raw.keys {
        let jwk: Jwk = match serde_json::from_value(value) {
            Ok(jwk) => jwk,
            Err(err) => {
                debug!(%err, "skipping a JWK we can't parse");
                continue;
            }
        };
        if matches!(jwk.common.public_key_use, Some(PublicKeyUse::Encryption)) {
            continue;
        }
        let algorithm = match jwk.common.key_algorithm.map(Algorithm::try_from) {
            None => None,
            Some(Ok(algorithm)) if algorithms.contains(&algorithm) => Some(algorithm),
            // Declared for an algorithm we don't accept: unusable.
            Some(_) => continue,
        };
        match DecodingKey::from_jwk(&jwk) {
            Ok(decoding) => keys.push((
                jwk.common.key_id,
                Key {
                    decoding,
                    algorithm,
                },
            )),
            Err(err) => debug!(%err, kid = ?jwk.common.key_id, "skipping an unsupported JWK"),
        }
    }

    let only = (keys.len() == 1).then(|| keys[0].1.clone());
    let by_kid = keys
        .into_iter()
        .filter_map(|(kid, key)| kid.map(|kid| (kid, key)))
        .collect();
    Ok(KeySet {
        by_kid,
        only,
        fetched_at: Instant::now(),
    })
}

#[derive(Deserialize)]
struct Discovery {
    issuer: String,
    jwks_uri: String,
}

/// OIDC discovery. The document's `issuer` must equal the configured one
/// exactly (OpenID Connect Discovery §4.3), trailing slash included.
pub(crate) async fn discover(client: &Client, issuer: &str) -> Result<Url, ConfigError> {
    let url = secure_url(&format!(
        "{}/.well-known/openid-configuration",
        issuer.trim_end_matches('/')
    ))?;
    let discovery: Discovery = client
        .get(url.clone())
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|source| ConfigError::Fetch {
            url: url.to_string(),
            source,
        })?
        .json()
        .await
        .map_err(|source| ConfigError::Fetch {
            url: url.to_string(),
            source,
        })?;
    if discovery.issuer != issuer {
        return Err(ConfigError::IssuerMismatch {
            expected: issuer.to_owned(),
            found: discovery.issuer,
        });
    }
    let jwks = secure_url(&discovery.jwks_uri)?;
    info!(%issuer, jwks = %jwks, "OIDC discovery complete");
    Ok(jwks)
}

/// Keys fetched over plain HTTP could be swapped by anyone on the path, so
/// only HTTPS is allowed, except to loopback (local IdPs and tests).
pub(crate) fn secure_url(raw: &str) -> Result<Url, ConfigError> {
    let url = Url::parse(raw)
        .map_err(|err| ConfigError::Invalid(format!("invalid URL {raw:?}: {err}")))?;
    let loopback = match url.host() {
        Some(url::Host::Domain(host)) => host == "localhost",
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    };
    match url.scheme() {
        "https" => Ok(url),
        "http" if loopback => Ok(url),
        _ => Err(ConfigError::Invalid(format!(
            "{raw:?} must use https (plain http is only accepted for loopback)"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_https_or_loopback_http() {
        for ok in [
            "https://idp.example.com/jwks",
            "http://localhost:8080/jwks",
            "http://127.0.0.1:9000/jwks",
            "http://[::1]:9000/jwks",
        ] {
            assert!(secure_url(ok).is_ok(), "{ok}");
        }
        for bad in [
            "http://idp.example.com/jwks",
            "http://localhost.evil.com/jwks",
            "ftp://idp.example.com/jwks",
            "not a url",
        ] {
            assert!(secure_url(bad).is_err(), "{bad}");
        }
    }
}
