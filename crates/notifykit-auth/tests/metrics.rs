//! Rejection reasons as metrics. One test: the recorder is process-global.

use jsonwebtoken::{EncodingKey, Header, encode};
use metrics_exporter_prometheus::PrometheusBuilder;
use notifykit_auth::{JwtConfig, JwtVerifier, KeySource};
use serde_json::json;

const SECRET: &[u8] = b"0123456789abcdef0123456789abcdef";

#[tokio::test]
async fn rejections_are_counted_by_reason() {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::set_global_recorder(recorder).unwrap();

    let verifier = JwtVerifier::new(JwtConfig::new(
        KeySource::Secret {
            secret: SECRET.to_vec(),
            issuer: None,
        },
        "notifykit",
    ))
    .await
    .unwrap();
    let token = |exp_offset: i64, secret: &[u8]| {
        let claims = json!({
            "aud": "notifykit", "sub": "u", "tenant_id": "t",
            "exp": chrono::Utc::now().timestamp() + exp_offset,
        });
        encode(
            &Header::default(),
            &claims,
            &EncodingKey::from_secret(secret).unwrap(),
        )
        .unwrap()
    };

    verifier.verify_user(&token(300, SECRET)).await.unwrap();
    for _ in 0..2 {
        verifier
            .verify_user(&token(-3600, SECRET))
            .await
            .unwrap_err();
    }
    verifier
        .verify_user(&token(300, b"another-secret-another-secret-xx"))
        .await
        .unwrap_err();
    verifier
        .verify_publisher(&token(300, SECRET))
        .await
        .unwrap_err();

    let text = handle.render();
    for line in [
        r#"notifykit_auth_rejections_total{reason="expired"} 2"#,
        r#"notifykit_auth_rejections_total{reason="bad_signature"} 1"#,
        r#"notifykit_auth_rejections_total{reason="missing_scope"} 1"#,
    ] {
        assert!(
            text.lines().any(|l| l == line),
            "missing {line:?} in:\n{text}"
        );
    }
}
