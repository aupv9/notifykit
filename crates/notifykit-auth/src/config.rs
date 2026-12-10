use std::{fmt, time::Duration};

use jsonwebtoken::Algorithm;
use notifykit_types::TenantId;

/// Where token signing keys come from.
#[derive(Clone)]
pub enum KeySource {
    /// OpenID Connect discovery: `{issuer}/.well-known/openid-configuration`
    /// names the JWKS. Tokens must carry exactly this `iss`.
    Oidc { issuer: String },
    /// A JWKS endpoint used directly, without discovery.
    Jwks { url: String, issuer: String },
    /// A shared HMAC secret (HS256), for tokens minted by your own backend.
    /// At least 32 bytes. `issuer`, if set, must match `iss`.
    Secret {
        secret: Vec<u8>,
        issuer: Option<String>,
    },
}

impl fmt::Debug for KeySource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Oidc { issuer } => f.debug_struct("Oidc").field("issuer", issuer).finish(),
            Self::Jwks { url, issuer } => f
                .debug_struct("Jwks")
                .field("url", url)
                .field("issuer", issuer)
                .finish(),
            Self::Secret { issuer, .. } => f
                .debug_struct("Secret")
                .field("secret", &"<redacted>")
                .field("issuer", issuer)
                .finish(),
        }
    }
}

/// Where the tenant of a token comes from.
#[derive(Clone, Debug)]
pub enum TenantSource {
    /// A claim (name, or JSON pointer if it starts with `/`).
    Claim(String),
    /// Single-tenant deployments: every token belongs to this tenant.
    Fixed(TenantId),
}

/// How claims map to NotifyKit identities and permissions.
///
/// Claim names are top-level keys (`"tenant_id"`, `"https://acme.com/org"`)
/// or JSON pointers when they start with `/` (`"/realm_access/tenant"`).
#[derive(Clone, Debug)]
pub struct ClaimMapping {
    pub tenant: TenantSource,
    pub user: String,
    /// Space-separated string (OAuth `scope`) or array (`scp`, `roles`).
    pub scope: String,
    /// Lets a service publish to the tenant of its token.
    pub publish_scope: String,
    /// Lets a service publish to any tenant. Grant sparingly.
    pub publish_any_tenant_scope: String,
}

impl Default for ClaimMapping {
    fn default() -> Self {
        Self {
            tenant: TenantSource::Claim("tenant_id".into()),
            user: "sub".into(),
            scope: "scope".into(),
            publish_scope: "notifykit:publish".into(),
            publish_any_tenant_scope: "notifykit:publish:any-tenant".into(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct JwtConfig {
    pub keys: KeySource,
    /// Required `aud` value.
    pub audience: String,
    /// Accepted signing algorithms. Anything else, `none` included, is
    /// rejected before the signature is looked at. Defaults depend on the key
    /// source: asymmetric algorithms for OIDC/JWKS, HS256 for a secret.
    pub algorithms: Option<Vec<Algorithm>>,
    /// Clock skew tolerated on `exp` / `nbf`.
    pub leeway: Duration,
    pub claims: ClaimMapping,
    /// Cached JWKS older than this are refreshed on the next verification.
    pub jwks_max_age: Duration,
    /// Minimum time between JWKS fetches triggered by unknown `kid`s, so
    /// tokens with made-up key ids can't make us hammer the IdP.
    pub jwks_min_refresh: Duration,
    pub http_timeout: Duration,
}

impl JwtConfig {
    pub fn new(keys: KeySource, audience: impl Into<String>) -> Self {
        Self {
            keys,
            audience: audience.into(),
            algorithms: None,
            leeway: Duration::from_secs(60),
            claims: ClaimMapping::default(),
            jwks_max_age: Duration::from_secs(10 * 60),
            jwks_min_refresh: Duration::from_secs(30),
            http_timeout: Duration::from_secs(5),
        }
    }

    pub(crate) fn algorithms(&self) -> Vec<Algorithm> {
        if let Some(algorithms) = &self.algorithms {
            return algorithms.clone();
        }
        match self.keys {
            KeySource::Secret { .. } => vec![Algorithm::HS256],
            KeySource::Oidc { .. } | KeySource::Jwks { .. } => vec![
                Algorithm::RS256,
                Algorithm::RS384,
                Algorithm::RS512,
                Algorithm::PS256,
                Algorithm::PS384,
                Algorithm::PS512,
                Algorithm::ES256,
                Algorithm::ES384,
                Algorithm::EdDSA,
            ],
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{0}")]
    Invalid(String),

    #[error("OIDC discovery or JWKS fetch from {url} failed: {source}")]
    Fetch {
        url: String,
        #[source]
        source: reqwest::Error,
    },

    #[error("OIDC discovery returned issuer {found:?}, expected exactly {expected:?}")]
    IssuerMismatch { expected: String, found: String },
}
