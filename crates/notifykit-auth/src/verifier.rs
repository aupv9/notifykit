use chrono::{DateTime, TimeZone, Utc};
use jsonwebtoken::{
    DecodingKey, Validation, decode, decode_header,
    errors::{Error as JwtError, ErrorKind},
};
use notifykit_types::{Recipient, TenantId, TenantScope};
use reqwest::Client;
use serde_json::Value;

use crate::{
    ClaimMapping, ConfigError, JwtConfig, KeySource, TenantSource,
    jwks::{self, JwksCache},
};

/// Larger tokens are rejected before any parsing.
const MAX_TOKEN_BYTES: usize = 16 * 1024;
const MIN_SECRET_BYTES: usize = 32;

/// An end user, from a valid token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedUser {
    pub recipient: Recipient,
    pub expires_at: DateTime<Utc>,
}

/// A service allowed to publish, from a valid token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VerifiedPublisher {
    pub tenants: TenantScope,
    /// `sub`, for logs and audit.
    pub subject: Option<String>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, thiserror::Error)]
pub enum TokenError {
    #[error("token is malformed")]
    Malformed,
    #[error("token is too large")]
    TooLarge,
    #[error("token was signed with an unknown key")]
    UnknownKey,
    #[error("token signature or algorithm is not accepted")]
    BadSignature,
    #[error("token has expired")]
    Expired,
    #[error("token is not valid yet")]
    NotYetValid,
    #[error("token was issued for another audience")]
    WrongAudience,
    #[error("token was issued by an unexpected issuer")]
    WrongIssuer,
    #[error("token is missing the {0:?} claim")]
    MissingClaim(String),
    #[error("claim {claim:?} is invalid: {reason}")]
    InvalidClaim { claim: String, reason: String },
    #[error("token lacks the {0:?} scope")]
    MissingScope(String),
}

impl TokenError {
    /// A valid token that lacks permission (HTTP 403), as opposed to an
    /// unusable token (HTTP 401).
    pub fn is_forbidden(&self) -> bool {
        matches!(self, Self::MissingScope(_))
    }

    /// Short, bounded name for metrics and logs.
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::TooLarge => "too_large",
            Self::UnknownKey => "unknown_key",
            Self::BadSignature => "bad_signature",
            Self::Expired => "expired",
            Self::NotYetValid => "not_yet_valid",
            Self::WrongAudience => "wrong_audience",
            Self::WrongIssuer => "wrong_issuer",
            Self::MissingClaim(_) => "missing_claim",
            Self::InvalidClaim { .. } => "invalid_claim",
            Self::MissingScope(_) => "missing_scope",
        }
    }
}

fn counted<T>(result: Result<T, TokenError>) -> Result<T, TokenError> {
    if let Err(err) = &result {
        metrics::counter!(crate::metrics::AUTH_REJECTIONS_TOTAL, "reason" => err.reason())
            .increment(1);
    }
    result
}

enum Keys {
    Secret(DecodingKey),
    Jwks(JwksCache),
}

/// Verifies bearer tokens and maps their claims to NotifyKit identities.
///
/// Every token must be signed by a trusted key with an allowed algorithm,
/// and must carry `exp`, `aud` (= the configured audience) and, when an
/// issuer is configured, `iss`. These are checked as *required*, because
/// the underlying library treats an absent `aud`/`iss` as acceptable.
pub struct JwtVerifier {
    keys: Keys,
    /// One validation per allowed algorithm: jsonwebtoken rejects a
    /// `Validation` listing algorithms of a different family than the key.
    /// Looking up the header's `alg` here doubles as the allow-list check.
    validations: Vec<(jsonwebtoken::Algorithm, Validation)>,
    claims: ClaimMapping,
}

impl std::fmt::Debug for JwtVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwtVerifier")
            .field(
                "algorithms",
                &self
                    .validations
                    .iter()
                    .map(|(alg, _)| alg)
                    .collect::<Vec<_>>(),
            )
            .field("claims", &self.claims)
            .finish_non_exhaustive()
    }
}

impl JwtVerifier {
    /// Runs OIDC discovery and fetches the JWKS, so a misconfigured issuer
    /// fails here rather than as a stream of 401s.
    pub async fn new(config: JwtConfig) -> Result<Self, ConfigError> {
        let algorithms = config.algorithms();
        let symmetric = algorithms.iter().filter(|a| is_hmac(**a)).count();
        let secret_keys = matches!(config.keys, KeySource::Secret { .. });
        if algorithms.is_empty()
            || (secret_keys && symmetric != algorithms.len())
            || (!secret_keys && symmetric > 0)
        {
            // Mixing families is how algorithm-confusion attacks start.
            return Err(ConfigError::Invalid(
                "algorithms must be HS* with a secret, and asymmetric with OIDC/JWKS".into(),
            ));
        }
        if config.audience.is_empty() {
            return Err(ConfigError::Invalid("an audience is required".into()));
        }
        if let TenantSource::Fixed(tenant) = &config.claims.tenant {
            tenant
                .validate()
                .map_err(|err| ConfigError::Invalid(format!("fixed tenant: {err}")))?;
        }

        let client = Client::builder()
            .timeout(config.http_timeout)
            .build()
            .map_err(|source| ConfigError::Fetch {
                url: "<client>".into(),
                source,
            })?;
        let cache = |url| {
            JwksCache::new(
                url,
                client.clone(),
                algorithms.clone(),
                config.jwks_max_age,
                config.jwks_min_refresh,
            )
        };
        let (keys, issuer) = match config.keys {
            KeySource::Oidc { issuer } => {
                let url = jwks::discover(&client, &issuer).await?;
                (Keys::Jwks(cache(url).await?), Some(issuer))
            }
            KeySource::Jwks { url, issuer } => {
                let url = jwks::secure_url(&url)?;
                (Keys::Jwks(cache(url).await?), Some(issuer))
            }
            KeySource::Secret { secret, issuer } => {
                if secret.len() < MIN_SECRET_BYTES {
                    return Err(ConfigError::Invalid(format!(
                        "the HS256 secret must be at least {MIN_SECRET_BYTES} bytes"
                    )));
                }
                let key = DecodingKey::from_secret(&secret)
                    .map_err(|err| ConfigError::Invalid(format!("HS256 secret: {err}")))?;
                (Keys::Secret(key), issuer)
            }
        };

        let validations = algorithms
            .into_iter()
            .map(|algorithm| {
                let mut validation = Validation::new(algorithm);
                validation.leeway = config.leeway.as_secs();
                validation.validate_nbf = true;
                validation.set_audience(&[&config.audience]);
                // Required, not just checked when present: the library lets a
                // token without `aud` / `iss` through otherwise.
                let mut required = vec!["exp", "aud"];
                if let Some(issuer) = &issuer {
                    validation.set_issuer(&[issuer]);
                    required.push("iss");
                }
                validation.set_required_spec_claims(&required);
                (algorithm, validation)
            })
            .collect();

        Ok(Self {
            keys,
            validations,
            claims: config.claims,
        })
    }

    /// An end user: tenant and user id come from the claim mapping.
    pub async fn verify_user(&self, token: &str) -> Result<VerifiedUser, TokenError> {
        counted(self.verify_user_uncounted(token).await)
    }

    async fn verify_user_uncounted(&self, token: &str) -> Result<VerifiedUser, TokenError> {
        let claims = self.verify(token).await?;
        let tenant = self.tenant(&claims)?;
        let user = string_claim(&claims, &self.claims.user)?
            .ok_or_else(|| TokenError::MissingClaim(self.claims.user.clone()))?;
        let recipient = Recipient::new(tenant, user);
        recipient
            .validate()
            .map_err(|err| TokenError::InvalidClaim {
                claim: self.claims.user.clone(),
                reason: err.to_string(),
            })?;
        Ok(VerifiedUser {
            recipient,
            expires_at: expiry(&claims)?,
        })
    }

    /// A publishing service. The publish scope limits it to its token's
    /// tenant; only the any-tenant scope lifts that. Fails closed: no tenant
    /// claim and no any-tenant scope means no access.
    pub async fn verify_publisher(&self, token: &str) -> Result<VerifiedPublisher, TokenError> {
        counted(self.verify_publisher_uncounted(token).await)
    }

    async fn verify_publisher_uncounted(
        &self,
        token: &str,
    ) -> Result<VerifiedPublisher, TokenError> {
        let claims = self.verify(token).await?;
        let scopes = scopes(&claims, &self.claims.scope);
        let tenants = if scopes.contains(&self.claims.publish_any_tenant_scope.as_str()) {
            TenantScope::Any
        } else if scopes.contains(&self.claims.publish_scope.as_str()) {
            TenantScope::Only(self.tenant(&claims)?)
        } else {
            return Err(TokenError::MissingScope(self.claims.publish_scope.clone()));
        };
        Ok(VerifiedPublisher {
            tenants,
            subject: claims.get("sub").and_then(Value::as_str).map(str::to_owned),
            expires_at: expiry(&claims)?,
        })
    }

    async fn verify(&self, token: &str) -> Result<Value, TokenError> {
        if token.len() > MAX_TOKEN_BYTES {
            return Err(TokenError::TooLarge);
        }
        let header = decode_header(token).map_err(|_| TokenError::Malformed)?;
        // Checked before any key lookup, so a forged header can't make us
        // fetch keys.
        let Some((_, validation)) = self.validations.iter().find(|(alg, _)| *alg == header.alg)
        else {
            return Err(TokenError::BadSignature);
        };
        let key = match &self.keys {
            Keys::Secret(key) => key.clone(),
            Keys::Jwks(cache) => {
                let key = cache
                    .key(header.kid.as_deref())
                    .await
                    .ok_or(TokenError::UnknownKey)?;
                // A key published for one algorithm is only used with it.
                if key.algorithm.is_some_and(|alg| alg != header.alg) {
                    return Err(TokenError::BadSignature);
                }
                key.decoding
            }
        };
        decode::<Value>(token, &key, validation)
            .map(|data| data.claims)
            .map_err(classify)
    }

    fn tenant(&self, claims: &Value) -> Result<TenantId, TokenError> {
        let tenant = match &self.claims.tenant {
            TenantSource::Fixed(tenant) => return Ok(tenant.clone()),
            TenantSource::Claim(name) => string_claim(claims, name)?
                .map(TenantId::new)
                .ok_or_else(|| TokenError::MissingClaim(name.clone()))?,
        };
        tenant.validate().map_err(|err| TokenError::InvalidClaim {
            claim: match &self.claims.tenant {
                TenantSource::Claim(name) => name.clone(),
                TenantSource::Fixed(_) => "tenant".into(),
            },
            reason: err.to_string(),
        })?;
        Ok(tenant)
    }
}

fn is_hmac(algorithm: jsonwebtoken::Algorithm) -> bool {
    use jsonwebtoken::Algorithm::{HS256, HS384, HS512};
    matches!(algorithm, HS256 | HS384 | HS512)
}

fn classify(err: JwtError) -> TokenError {
    match err.kind() {
        ErrorKind::ExpiredSignature => TokenError::Expired,
        ErrorKind::ImmatureSignature => TokenError::NotYetValid,
        ErrorKind::InvalidAudience => TokenError::WrongAudience,
        ErrorKind::InvalidIssuer => TokenError::WrongIssuer,
        ErrorKind::MissingRequiredClaim(claim) => TokenError::MissingClaim(claim.clone()),
        ErrorKind::InvalidSignature
        | ErrorKind::InvalidAlgorithm
        | ErrorKind::InvalidAlgorithmName
        | ErrorKind::InvalidKeyFormat => TokenError::BadSignature,
        _ => TokenError::Malformed,
    }
}

/// A top-level claim, or a JSON pointer if `name` starts with `/`.
fn claim<'a>(claims: &'a Value, name: &str) -> Option<&'a Value> {
    if name.starts_with('/') {
        claims.pointer(name)
    } else {
        claims.get(name)
    }
}

/// Strings, and integers (some IdPs issue numeric ids), as a string.
fn string_claim(claims: &Value, name: &str) -> Result<Option<String>, TokenError> {
    match claim(claims, name) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(Value::Number(value)) if value.is_i64() || value.is_u64() => {
            Ok(Some(value.to_string()))
        }
        Some(_) => Err(TokenError::InvalidClaim {
            claim: name.to_owned(),
            reason: "expected a string".into(),
        }),
    }
}

/// OAuth `scope` is space-separated; `scp`/`roles` are often arrays.
fn scopes<'a>(claims: &'a Value, name: &str) -> Vec<&'a str> {
    match claim(claims, name) {
        Some(Value::String(scopes)) => scopes.split_whitespace().collect(),
        Some(Value::Array(scopes)) => scopes.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

fn expiry(claims: &Value) -> Result<DateTime<Utc>, TokenError> {
    claims
        .get("exp")
        .and_then(Value::as_i64)
        .and_then(|exp| Utc.timestamp_opt(exp, 0).single())
        .ok_or_else(|| TokenError::MissingClaim("exp".into()))
}
