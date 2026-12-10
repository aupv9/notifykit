//! JWT / OIDC verification for NotifyKit.
//!
//! * **End users** (SSE stream, inbox): a token from your identity provider
//!   or your own backend. Tenant and user ids come from claims.
//! * **Publishing services**: a token with the `notifykit:publish` scope may
//!   publish to the tenant in its token. Only `notifykit:publish:any-tenant`
//!   may publish anywhere. No tenant claim and no any-tenant scope means no
//!   access: it fails closed.
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! use notifykit_auth::{JwtConfig, JwtVerifier, KeySource};
//!
//! let verifier = JwtVerifier::new(JwtConfig::new(
//!     KeySource::Oidc { issuer: "https://idp.example.com/realms/acme".into() },
//!     "notifykit",
//! ))
//! .await?;
//! let user = verifier.verify_user("eyJ…").await?;
//! # Ok(()) }
//! ```
//!
//! What is checked: signature by a trusted key; algorithm on an allow-list
//! that never mixes HMAC with public keys (so `alg: none` and
//! RS256→HS256 confusion are rejected); `exp`, `nbf` (with leeway), `aud`
//! and `iss` all *present* and valid. JWKS keys are cached, refreshed when
//! stale, and re-fetched on an unknown `kid` (key rotation), rate-limited.
//! Keys are only fetched over HTTPS, except from loopback.

mod config;
mod jwks;
pub mod metrics;
mod verifier;

pub use config::{ClaimMapping, ConfigError, JwtConfig, KeySource, TenantSource};
pub use jsonwebtoken::Algorithm;
pub use verifier::{JwtVerifier, TokenError, VerifiedPublisher, VerifiedUser};
