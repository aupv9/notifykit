//! Token verification against a mock OIDC provider on loopback.

#![expect(
    clippy::unwrap_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    sync::{
        Arc, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use aws_lc_rs::{
    rand::SystemRandom,
    signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair},
};
use axum::{Json, Router, routing::get};
use jsonwebtoken::{EncodingKey, Header, encode, jwk::Jwk};
use notifykit_auth::{
    Algorithm, ClaimMapping, ConfigError, JwtConfig, JwtVerifier, KeySource, TenantSource,
    TokenError,
};
use notifykit_types::{Recipient, TenantId, TenantScope};
use serde_json::{Value, json};

const AUDIENCE: &str = "notifykit";

struct SigningKey {
    kid: String,
    encoding: EncodingKey,
    jwk: Value,
}

fn es256(kid: &str) -> SigningKey {
    let pkcs8 =
        EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new())
            .unwrap();
    let encoding = EncodingKey::from_ec_der(pkcs8.as_ref());
    let mut jwk =
        serde_json::to_value(Jwk::from_encoding_key(&encoding, Algorithm::ES256).unwrap()).unwrap();
    jwk["kid"] = json!(kid);
    jwk["use"] = json!("sig");
    SigningKey {
        kid: kid.into(),
        encoding,
        jwk,
    }
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

struct Idp {
    issuer: String,
    jwks: Arc<RwLock<Vec<Value>>>,
    fetches: Arc<AtomicUsize>,
}

impl Idp {
    /// Serves discovery and JWKS; `claimed_issuer` lets a test lie in discovery.
    async fn start(keys: &[&SigningKey], claimed_issuer: Option<&str>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let jwks = Arc::new(RwLock::new(
            keys.iter().map(|k| k.jwk.clone()).collect::<Vec<_>>(),
        ));
        let fetches = Arc::new(AtomicUsize::new(0));
        let discovery = json!({
            "issuer": claimed_issuer.unwrap_or(&issuer),
            "jwks_uri": format!("{issuer}/jwks"),
        });
        let app = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(move || async move { Json(discovery) }),
            )
            .route(
                "/jwks",
                get({
                    let (jwks, fetches) = (Arc::clone(&jwks), Arc::clone(&fetches));
                    move || async move {
                        fetches.fetch_add(1, Ordering::SeqCst);
                        Json(json!({ "keys": *jwks.read().unwrap() }))
                    }
                }),
            );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            issuer,
            jwks,
            fetches,
        }
    }

    fn config(&self) -> JwtConfig {
        JwtConfig::new(
            KeySource::Oidc {
                issuer: self.issuer.clone(),
            },
            AUDIENCE,
        )
    }

    fn claims(&self) -> Value {
        json!({
            "iss": self.issuer,
            "aud": AUDIENCE,
            "sub": "user-123",
            "tenant_id": "acme",
            "iat": now(),
            "exp": now() + 300,
        })
    }

    fn fetches(&self) -> usize {
        self.fetches.load(Ordering::SeqCst)
    }
}

fn sign(key: &SigningKey, claims: &Value) -> String {
    let mut header = Header::new(Algorithm::ES256);
    header.kid = Some(key.kid.clone());
    encode(&header, claims, &key.encoding).unwrap()
}

fn b64(value: &Value) -> String {
    use base64_url::encode;
    encode(&serde_json::to_vec(value).unwrap())
}

/// Minimal base64url without padding, to forge tokens by hand.
mod base64_url {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

    pub fn encode(bytes: &[u8]) -> String {
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let b = [
                chunk[0],
                *chunk.get(1).unwrap_or(&0),
                *chunk.get(2).unwrap_or(&0),
            ];
            let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
            for i in 0..=chunk.len() {
                out.push(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char);
            }
        }
        out
    }
}

#[tokio::test]
async fn accepts_a_valid_user_token() {
    let key = es256("k1");
    let idp = Idp::start(&[&key], None).await;
    let verifier = JwtVerifier::new(idp.config()).await.unwrap();

    let claims = idp.claims();
    let user = verifier.verify_user(&sign(&key, &claims)).await.unwrap();
    assert_eq!(user.recipient, Recipient::new("acme", "user-123"));
    assert_eq!(user.expires_at.timestamp(), claims["exp"].as_i64().unwrap());
}

/// Name, token, expected rejection.
type Case = (&'static str, String, fn(&TokenError) -> bool);

#[tokio::test]
async fn rejects_every_kind_of_bad_token() {
    let key = es256("k1");
    let idp = Idp::start(&[&key], None).await;
    let verifier = JwtVerifier::new(idp.config()).await.unwrap();
    let attacker = es256("k1"); // same kid, different key

    let with = |patch: Value| {
        let mut claims = idp.claims();
        for (k, v) in patch.as_object().unwrap() {
            if v.is_null() {
                claims.as_object_mut().unwrap().remove(k);
            } else {
                claims[k] = v.clone();
            }
        }
        sign(&key, &claims)
    };
    let valid = sign(&key, &idp.claims());
    let tampered = {
        let parts: Vec<&str> = valid.split('.').collect();
        let mut claims = idp.claims();
        claims["sub"] = json!("admin");
        format!("{}.{}.{}", parts[0], b64(&claims), parts[2])
    };
    let alg_none = format!("{}.{}.", b64(&json!({"alg": "none"})), b64(&idp.claims()));
    // HS256 "signed" with the public key, hoping it is used as an HMAC secret.
    let confused = {
        let public = serde_json::to_vec(&key.jwk).unwrap();
        let mut header = Header::new(Algorithm::HS256);
        header.kid = Some("k1".into());
        encode(
            &header,
            &idp.claims(),
            &EncodingKey::from_secret(&public).unwrap(),
        )
        .unwrap()
    };

    let cases: Vec<Case> = vec![
        (
            "expired beyond leeway",
            with(json!({"exp": now() - 120})),
            |e| matches!(e, TokenError::Expired),
        ),
        ("not valid yet", with(json!({"nbf": now() + 300})), |e| {
            matches!(e, TokenError::NotYetValid)
        }),
        ("wrong audience", with(json!({"aud": "other"})), |e| {
            matches!(e, TokenError::WrongAudience)
        }),
        (
            "no audience",
            with(json!({"aud": null})),
            |e| matches!(e, TokenError::MissingClaim(c) if c == "aud"),
        ),
        (
            "wrong issuer",
            with(json!({"iss": "https://evil.example"})),
            |e| matches!(e, TokenError::WrongIssuer),
        ),
        (
            "no issuer",
            with(json!({"iss": null})),
            |e| matches!(e, TokenError::MissingClaim(c) if c == "iss"),
        ),
        (
            "no expiry",
            with(json!({"exp": null})),
            |e| matches!(e, TokenError::MissingClaim(c) if c == "exp"),
        ),
        (
            "no tenant",
            with(json!({"tenant_id": null})),
            |e| matches!(e, TokenError::MissingClaim(c) if c == "tenant_id"),
        ),
        ("invalid tenant", with(json!({"tenant_id": "a:b"})), |e| {
            matches!(e, TokenError::InvalidClaim { .. })
        }),
        (
            "no user",
            with(json!({"sub": null})),
            |e| matches!(e, TokenError::MissingClaim(c) if c == "sub"),
        ),
        ("unknown kid", sign(&es256("k9"), &idp.claims()), |e| {
            matches!(e, TokenError::UnknownKey)
        }),
        (
            "forged with a known kid",
            sign(&attacker, &idp.claims()),
            |e| matches!(e, TokenError::BadSignature),
        ),
        ("tampered payload", tampered, |e| {
            matches!(e, TokenError::BadSignature)
        }),
        ("alg none", alg_none, |e| {
            matches!(e, TokenError::Malformed | TokenError::BadSignature)
        }),
        ("RS/ES -> HS confusion", confused, |e| {
            matches!(e, TokenError::BadSignature)
        }),
        ("oversized", "a".repeat(20_000), |e| {
            matches!(e, TokenError::TooLarge)
        }),
        ("garbage", "not.a.jwt".into(), |e| {
            matches!(e, TokenError::Malformed)
        }),
    ];
    for (name, token, expected) in cases {
        match verifier.verify_user(&token).await {
            Ok(user) => panic!("{name}: accepted as {user:?}"),
            Err(err) => assert!(expected(&err), "{name}: unexpected error {err:?}"),
        }
    }
}

#[tokio::test]
async fn claims_can_be_mapped_with_json_pointers_and_numbers() {
    let key = es256("k1");
    let idp = Idp::start(&[&key], None).await;
    let mut config = idp.config();
    config.claims = ClaimMapping {
        tenant: TenantSource::Claim("/org/id".into()),
        user: "uid".into(),
        ..ClaimMapping::default()
    };
    let verifier = JwtVerifier::new(config).await.unwrap();

    let mut claims = idp.claims();
    claims["org"] = json!({ "id": "globex" });
    claims["uid"] = json!(4242);
    let user = verifier.verify_user(&sign(&key, &claims)).await.unwrap();
    assert_eq!(user.recipient, Recipient::new("globex", "4242"));

    let mut fixed = idp.config();
    fixed.claims.tenant = TenantSource::Fixed(TenantId::new("single"));
    let verifier = JwtVerifier::new(fixed).await.unwrap();
    let user = verifier
        .verify_user(&sign(&key, &idp.claims()))
        .await
        .unwrap();
    assert_eq!(user.recipient.tenant.as_str(), "single");
}

#[tokio::test]
async fn publishing_needs_a_scope_and_stays_in_its_tenant() {
    let key = es256("k1");
    let idp = Idp::start(&[&key], None).await;
    let verifier = JwtVerifier::new(idp.config()).await.unwrap();
    let token = |scope: Value, tenant: Option<&str>| {
        let mut claims = idp.claims();
        claims["scope"] = scope;
        match tenant {
            Some(tenant) => claims["tenant_id"] = json!(tenant),
            None => {
                claims.as_object_mut().unwrap().remove("tenant_id");
            }
        }
        sign(&key, &claims)
    };

    let own = verifier
        .verify_publisher(&token(json!("openid notifykit:publish"), Some("acme")))
        .await
        .unwrap();
    assert_eq!(own.tenants, TenantScope::Only(TenantId::new("acme")));
    assert!(!own.tenants.allows(&TenantId::new("globex")));

    let any = verifier
        .verify_publisher(&token(json!(["notifykit:publish:any-tenant"]), None))
        .await
        .unwrap();
    assert_eq!(any.tenants, TenantScope::Any);

    let no_scope = verifier
        .verify_publisher(&token(json!("openid"), Some("acme")))
        .await
        .unwrap_err();
    assert!(no_scope.is_forbidden(), "{no_scope:?}");

    // Publish scope but no tenant: fail closed instead of "any tenant".
    let no_tenant = verifier
        .verify_publisher(&token(json!("notifykit:publish"), None))
        .await
        .unwrap_err();
    assert!(
        matches!(no_tenant, TokenError::MissingClaim(_)),
        "{no_tenant:?}"
    );
}

#[tokio::test]
async fn rotated_keys_are_picked_up_and_made_up_kids_are_rate_limited() {
    let old = es256("old");
    let idp = Idp::start(&[&old], None).await;
    let mut config = idp.config();
    config.jwks_min_refresh = Duration::from_millis(300);
    let verifier = JwtVerifier::new(config).await.unwrap();
    assert_eq!(idp.fetches(), 1);

    // The IdP rotates in a new key; the first token using it triggers a fetch.
    tokio::time::sleep(Duration::from_millis(350)).await;
    let new = es256("new");
    idp.jwks.write().unwrap().push(new.jwk.clone());
    verifier
        .verify_user(&sign(&new, &idp.claims()))
        .await
        .unwrap();
    assert_eq!(idp.fetches(), 2);

    // A burst of tokens with made-up kids can't turn into a burst of fetches.
    for i in 0..20 {
        let err = verifier
            .verify_user(&sign(&es256(&format!("fake-{i}")), &idp.claims()))
            .await
            .unwrap_err();
        assert!(matches!(err, TokenError::UnknownKey));
    }
    assert_eq!(idp.fetches(), 2);
    // Known keys keep working throughout.
    verifier
        .verify_user(&sign(&old, &idp.claims()))
        .await
        .unwrap();
}

#[tokio::test]
async fn stale_keys_are_refreshed_without_failing_requests() {
    let key = es256("k1");
    let idp = Idp::start(&[&key], None).await;
    let mut config = idp.config();
    config.jwks_max_age = Duration::from_millis(100);
    config.jwks_min_refresh = Duration::from_millis(100);
    let verifier = JwtVerifier::new(config).await.unwrap();

    tokio::time::sleep(Duration::from_millis(150)).await;
    verifier
        .verify_user(&sign(&key, &idp.claims()))
        .await
        .unwrap();
    assert_eq!(idp.fetches(), 2);
}

#[tokio::test]
async fn misconfiguration_fails_at_startup() {
    let key = es256("k1");
    let liar = Idp::start(&[&key], Some("https://someone-else.example")).await;
    assert!(matches!(
        JwtVerifier::new(liar.config()).await,
        Err(ConfigError::IssuerMismatch { .. })
    ));

    let plain_http = JwtConfig::new(
        KeySource::Oidc {
            issuer: "http://idp.example.com".into(),
        },
        AUDIENCE,
    );
    assert!(matches!(
        JwtVerifier::new(plain_http).await,
        Err(ConfigError::Invalid(_))
    ));

    let idp = Idp::start(&[&key], None).await;
    let mut mixed = idp.config();
    mixed.algorithms = Some(vec![Algorithm::ES256, Algorithm::HS256]);
    assert!(matches!(
        JwtVerifier::new(mixed).await,
        Err(ConfigError::Invalid(_))
    ));

    let short_secret = JwtConfig::new(
        KeySource::Secret {
            secret: b"too short".to_vec(),
            issuer: None,
        },
        AUDIENCE,
    );
    assert!(matches!(
        JwtVerifier::new(short_secret).await,
        Err(ConfigError::Invalid(_))
    ));
}

#[tokio::test]
async fn shared_secret_tokens_from_your_own_backend() {
    let secret = b"0123456789abcdef0123456789abcdef".to_vec();
    let verifier = JwtVerifier::new(JwtConfig::new(
        KeySource::Secret {
            secret: secret.clone(),
            issuer: Some("my-backend".into()),
        },
        AUDIENCE,
    ))
    .await
    .unwrap();
    let claims = json!({
        "iss": "my-backend", "aud": AUDIENCE, "sub": "u1", "tenant_id": "acme", "exp": now() + 60,
    });
    let sign_with = |secret: &[u8]| {
        encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(secret).unwrap(),
        )
        .unwrap()
    };

    let user = verifier.verify_user(&sign_with(&secret)).await.unwrap();
    assert_eq!(user.recipient, Recipient::new("acme", "u1"));
    let forged = verifier
        .verify_user(&sign_with(b"another-secret-another-secret-xx"))
        .await
        .unwrap_err();
    assert!(matches!(forged, TokenError::BadSignature), "{forged:?}");
}
