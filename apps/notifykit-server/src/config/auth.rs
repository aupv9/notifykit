//! `[auth]`: who clients are, and who may publish.

use std::{fmt, time::Duration};

use notifykit::{
    TenantId,
    auth::{ClaimMapping, JwtConfig, KeySource, TenantSource},
    axum::TokenSources,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuthMode {
    /// Trusts whatever identity clients claim, and lets anyone publish.
    /// Refused on non-loopback addresses unless explicitly allowed.
    Dev,
    /// Verifies bearer tokens (OIDC discovery, a JWKS URL, or an HS256 secret).
    Jwt,
}

/// `[auth]` / `NOTIFYKIT_AUTH__*`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AuthSection {
    pub mode: AuthMode,
    /// Allow `mode = dev` on a non-loopback address. Throwaway environments only.
    pub allow_insecure_dev: bool,
    /// OIDC issuer; keys come from its discovery document. With
    /// `hs256_secret` instead, the `iss` that tokens must carry.
    pub issuer: Option<String>,
    /// JWKS URL to use instead of discovery (`issuer` still required).
    pub jwks_url: Option<String>,
    /// HS256 secret (≥ 32 bytes) for tokens minted by your own backend.
    pub hs256_secret: Option<String>,
    pub audience: String,
    pub leeway_secs: u64,
    /// Claim name, or JSON pointer starting with `/`.
    pub tenant_claim: String,
    /// Single-tenant deployments: every token belongs to this tenant.
    pub fixed_tenant: Option<String>,
    pub user_claim: String,
    pub scope_claim: String,
    pub publish_scope: String,
    pub publish_any_tenant_scope: String,
    /// Accept `?access_token=` on streams and inboxes (browser EventSource).
    pub query_token: bool,
    /// Also accept the token from this cookie.
    pub cookie: Option<String>,
}

impl Default for AuthSection {
    fn default() -> Self {
        let claims = ClaimMapping::default();
        Self {
            mode: AuthMode::Dev,
            allow_insecure_dev: false,
            issuer: None,
            jwks_url: None,
            hs256_secret: None,
            audience: "notifykit".into(),
            leeway_secs: 60,
            tenant_claim: match claims.tenant {
                TenantSource::Claim(name) => name,
                TenantSource::Fixed(_) => "tenant_id".into(),
            },
            fixed_tenant: None,
            user_claim: claims.user,
            scope_claim: claims.scope,
            publish_scope: claims.publish_scope,
            publish_any_tenant_scope: claims.publish_any_tenant_scope,
            query_token: true,
            cookie: None,
        }
    }
}

impl AuthSection {
    pub fn jwt_config(&self) -> Result<JwtConfig, String> {
        let keys = match (&self.issuer, &self.jwks_url, &self.hs256_secret) {
            (Some(issuer), None, None) => KeySource::Oidc {
                issuer: issuer.clone(),
            },
            (Some(issuer), Some(url), None) => KeySource::Jwks {
                url: url.clone(),
                issuer: issuer.clone(),
            },
            (issuer, None, Some(secret)) => KeySource::Secret {
                secret: secret.clone().into_bytes(),
                issuer: issuer.clone(),
            },
            _ => {
                return Err("auth.mode = jwt needs either auth.issuer (optionally with \
                            auth.jwks_url) or auth.hs256_secret, not both"
                    .into());
            }
        };
        let mut config = JwtConfig::new(keys, self.audience.clone());
        config.leeway = Duration::from_secs(self.leeway_secs);
        config.claims = ClaimMapping {
            tenant: match &self.fixed_tenant {
                Some(tenant) => TenantSource::Fixed(TenantId::new(tenant.as_str())),
                None => TenantSource::Claim(self.tenant_claim.clone()),
            },
            user: self.user_claim.clone(),
            scope: self.scope_claim.clone(),
            publish_scope: self.publish_scope.clone(),
            publish_any_tenant_scope: self.publish_any_tenant_scope.clone(),
        };
        Ok(config)
    }

    pub fn token_sources(&self) -> TokenSources {
        TokenSources {
            query: self.query_token,
            cookie: self.cookie.clone(),
        }
    }
}

/// The secret must never reach the logs; the config is logged at startup.
impl fmt::Debug for AuthSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthSection")
            .field("mode", &self.mode)
            .field("allow_insecure_dev", &self.allow_insecure_dev)
            .field("issuer", &self.issuer)
            .field("jwks_url", &self.jwks_url)
            .field(
                "hs256_secret",
                &self.hs256_secret.as_ref().map(|_| "<redacted>"),
            )
            .field("audience", &self.audience)
            .field("tenant_claim", &self.tenant_claim)
            .field("fixed_tenant", &self.fixed_tenant)
            .field("user_claim", &self.user_claim)
            .field("query_token", &self.query_token)
            .field("cookie", &self.cookie)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jwt_needs_exactly_one_key_source() {
        let auth = |issuer: Option<&str>, secret: Option<&str>| AuthSection {
            mode: AuthMode::Jwt,
            issuer: issuer.map(Into::into),
            hs256_secret: secret.map(Into::into),
            ..AuthSection::default()
        };
        let secret = "x".repeat(32);
        assert!(auth(None, None).jwt_config().is_err());
        let jwks_only = AuthSection {
            jwks_url: Some("https://idp/jwks".into()),
            ..auth(None, None)
        };
        assert!(
            jwks_only.jwt_config().is_err(),
            "a JWKS URL needs an issuer"
        );
        let jwks_and_secret = AuthSection {
            jwks_url: Some("https://idp/jwks".into()),
            ..auth(Some("https://idp"), Some(&secret))
        };
        assert!(jwks_and_secret.jwt_config().is_err());
        // With a secret, the issuer is the `iss` tokens must carry.
        assert!(matches!(
            auth(Some("my-backend"), Some(&secret))
                .jwt_config()
                .unwrap()
                .keys,
            KeySource::Secret {
                issuer: Some(_),
                ..
            }
        ));
        assert!(matches!(
            auth(Some("https://idp"), None).jwt_config().unwrap().keys,
            KeySource::Oidc { .. }
        ));
        assert!(matches!(
            auth(None, Some("x".repeat(32).as_str()))
                .jwt_config()
                .unwrap()
                .keys,
            KeySource::Secret { .. }
        ));
    }

    #[test]
    fn the_secret_never_reaches_the_log() {
        let auth = AuthSection {
            hs256_secret: Some("s3cret-s3cret-s3cret-s3cret-s3cret".into()),
            ..AuthSection::default()
        };
        assert!(!format!("{auth:?}").contains("s3cret"));
    }
}
