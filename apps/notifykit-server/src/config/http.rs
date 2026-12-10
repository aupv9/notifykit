//! `[cors]` and `[sse]`: what browsers and stream clients get.

use std::time::Duration;

use axum::http::{HeaderValue, Method, header};
use notifykit::axum::StreamConfig;
use serde::{Deserialize, Serialize};
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};

use super::millis;

/// `[cors]` / `NOTIFYKIT_CORS__*`: browser apps served from other origins.
///
/// Off until origins are listed. The same list decides which browser
/// origins may open WebSockets (which CORS doesn't cover).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CorsSection {
    /// `https://app.example.com`, …; `*` for any. In an environment
    /// variable, separate them with commas.
    #[serde(deserialize_with = "list_or_commas")]
    pub allowed_origins: Vec<String>,
    /// Let browsers send cookies (`auth.cookie`). Not allowed with `*`.
    pub allow_credentials: bool,
    /// How long browsers may cache a preflight answer (0: browser default).
    pub max_age_secs: u64,
}

impl CorsSection {
    /// `None` when no origin is listed.
    pub fn layer(&self) -> Result<Option<CorsLayer>, String> {
        if self.allowed_origins.is_empty() {
            return Ok(None);
        }
        let any = self.allowed_origins.iter().any(|origin| origin == "*");
        if any && self.allow_credentials {
            return Err(
                "cors.allow_credentials can't be combined with cors.allowed_origins = \"*\": \
                        list the origins"
                    .into(),
            );
        }
        let origin = if any {
            AllowOrigin::any()
        } else {
            let origins = self
                .allowed_origins
                .iter()
                .map(|origin| {
                    let trimmed = origin.trim_end_matches('/');
                    match trimmed.split_once("://") {
                        Some((_, host)) if !host.is_empty() && !host.contains('/') => {
                            HeaderValue::from_str(trimmed).map_err(|_| origin)
                        }
                        _ => Err(origin),
                    }
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(|origin| {
                    format!("cors.allowed_origins: {origin:?} is not an origin like https://app.example.com")
                })?;
            AllowOrigin::list(origins)
        };
        let mut layer = CorsLayer::new()
            .allow_origin(origin)
            .allow_methods([Method::GET, Method::POST])
            // Whatever the page asks to send (Authorization, Last-Event-ID,
            // traceparent, its own): origins are already restricted.
            .allow_headers(AllowHeaders::mirror_request())
            .expose_headers([header::WWW_AUTHENTICATE, header::RETRY_AFTER])
            .allow_credentials(self.allow_credentials);
        if self.max_age_secs > 0 {
            layer = layer.max_age(Duration::from_secs(self.max_age_secs));
        }
        Ok(Some(layer))
    }
}

/// A list, or one string of comma-separated items (environment variables).
fn list_or_commas<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Items {
        List(Vec<String>),
        One(String),
    }
    let items = match Items::deserialize(deserializer)? {
        Items::List(items) => items,
        Items::One(items) => items.split(',').map(str::to_owned).collect(),
    };
    Ok(items
        .into_iter()
        .map(|item| item.trim().to_owned())
        .filter(|item| !item.is_empty())
        .collect())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SseConfig {
    pub keep_alive_secs: u64,
    pub retry_base_ms: u64,
    pub retry_jitter_ms: u64,
    pub close_on_token_expiry: bool,
}

impl Default for SseConfig {
    fn default() -> Self {
        let defaults = StreamConfig::default();
        Self {
            keep_alive_secs: defaults.keep_alive.as_secs(),
            retry_base_ms: millis(defaults.retry_base),
            retry_jitter_ms: millis(defaults.retry_jitter),
            close_on_token_expiry: defaults.close_on_token_expiry,
        }
    }
}

impl SseConfig {
    pub fn stream_config(&self) -> StreamConfig {
        StreamConfig {
            keep_alive: Duration::from_secs(self.keep_alive_secs.max(1)),
            retry_base: Duration::from_millis(self.retry_base_ms),
            retry_jitter: Duration::from_millis(self.retry_jitter_ms),
            close_on_token_expiry: self.close_on_token_expiry,
            // Set from `[cors]` by the caller.
            allowed_origins: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[tokio::test]
    async fn cors_answers_listed_origins_only() {
        use axum::{Router, body::Body, http::Request, routing::post};
        use tower::ServiceExt;

        let cors = CorsSection {
            allowed_origins: vec!["https://app.example.com/".into()],
            max_age_secs: 600,
            ..CorsSection::default()
        };
        let app = Router::new()
            .route("/v1/notifications", post(|| async { "ok" }))
            .layer(cors.layer().unwrap().unwrap());
        let preflight = |origin: &str| {
            Request::builder()
                .method(Method::OPTIONS)
                .uri("/v1/notifications")
                .header(header::ORIGIN, origin)
                .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
                .header(
                    header::ACCESS_CONTROL_REQUEST_HEADERS,
                    "authorization,content-type",
                )
                .body(Body::empty())
                .unwrap()
        };

        let allowed = app
            .clone()
            .oneshot(preflight("https://app.example.com"))
            .await
            .unwrap();
        let headers = allowed.headers();
        assert_eq!(
            headers[header::ACCESS_CONTROL_ALLOW_ORIGIN],
            "https://app.example.com"
        );
        assert_eq!(
            headers[header::ACCESS_CONTROL_ALLOW_HEADERS],
            "authorization,content-type"
        );
        assert_eq!(headers[header::ACCESS_CONTROL_MAX_AGE], "600");

        let other = app
            .oneshot(preflight("https://evil.example"))
            .await
            .unwrap();
        assert!(
            other
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );

        assert!(
            CorsSection::default().layer().unwrap().is_none(),
            "off by default"
        );
        let wildcard_cookies = CorsSection {
            allowed_origins: vec!["*".into()],
            allow_credentials: true,
            ..CorsSection::default()
        };
        assert!(wildcard_cookies.layer().is_err());
        let path = CorsSection {
            allowed_origins: vec!["https://app.example.com/inbox".into()],
            ..CorsSection::default()
        };
        assert!(path.layer().is_err(), "an origin has no path");
    }

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure's type is figment::Jail's"
    )]
    fn cors_origins_from_the_environment_are_comma_separated() {
        figment::Jail::expect_with(|jail| {
            jail.set_env(
                "NOTIFYKIT_CORS__ALLOWED_ORIGINS",
                "https://a.example, https://b.example",
            );
            let config = Config::load().map_err(|err| err.to_string())?;
            assert_eq!(
                config.cors.allowed_origins,
                ["https://a.example", "https://b.example"]
            );
            Ok(())
        });
    }
}
