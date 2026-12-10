//! JWT authentication through the real routers (HS256 secret, no network).

#![expect(
    clippy::unwrap_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode, header},
};
use http_body_util::BodyExt;
use jsonwebtoken::{EncodingKey, Header, encode};
use notifykit_axum::{
    JwtAuth, TokenSources, inbox_router,
    notifykit_auth::{JwtConfig, JwtVerifier, KeySource},
    publish_router, stream_router,
};
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::NotifyKit;
use notifykit_storage_memory::MemoryStore;
use serde_json::{Value, json};
use tower::ServiceExt;

const SECRET: &[u8] = b"test-secret-test-secret-test-secret!";

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

fn token(claims: Value) -> String {
    let mut base = json!({
        "iss": "my-backend", "aud": "notifykit", "sub": "alice",
        "tenant_id": "acme", "exp": now() + 300,
    });
    for (key, value) in claims.as_object().unwrap() {
        base[key] = value.clone();
    }
    encode(
        &Header::default(),
        &base,
        &EncodingKey::from_secret(SECRET).unwrap(),
    )
    .unwrap()
}

async fn app(sources: TokenSources) -> Router {
    let verifier = JwtVerifier::new(JwtConfig::new(
        KeySource::Secret {
            secret: SECRET.to_vec(),
            issuer: Some("my-backend".into()),
        },
        "notifykit",
    ))
    .await
    .unwrap();
    let auth = Arc::new(JwtAuth::with_sources(verifier, sources));
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(MemoryStore::default())
        .build()
        .await
        .unwrap();
    Router::new().nest(
        "/v1",
        publish_router(notify.clone(), auth.clone())
            .merge(stream_router(notify.clone(), auth.clone()))
            .merge(inbox_router(notify, auth)),
    )
}

async fn send(
    app: &Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Value,
) -> axum::response::Response {
    let mut request = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let body = if body.is_null() {
        Body::empty()
    } else {
        request = request.header(header::CONTENT_TYPE, "application/json");
        Body::from(body.to_string())
    };
    app.clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap()
}

async fn json_body(response: axum::response::Response) -> Value {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

fn notification(tenant: &str) -> Value {
    json!({
        "tenant_id": tenant,
        "target": { "type": "user", "id": "alice" },
        "event_type": "ORDER_COMPLETED",
        "delivery_mode": "durable",
        "payload": {}
    })
}

#[tokio::test]
async fn users_authenticate_with_a_header_or_a_query_token() {
    let app = app(TokenSources::default()).await;
    let user = token(json!({}));
    let bearer = format!("Bearer {user}");

    let response = send(
        &app,
        "GET",
        "/v1/inbox",
        &[("authorization", &bearer)],
        Value::Null,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    // What a browser EventSource can do.
    let response = send(
        &app,
        "GET",
        &format!("/v1/stream?access_token={user}"),
        &[],
        Value::Null,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    // RFC 6750 challenges.
    let response = send(&app, "GET", "/v1/inbox", &[], Value::Null).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.headers()[header::WWW_AUTHENTICATE],
        r#"Bearer realm="notifykit""#
    );

    let expired = format!("Bearer {}", token(json!({ "exp": now() - 3600 })));
    let response = send(
        &app,
        "GET",
        "/v1/inbox",
        &[("authorization", &expired)],
        Value::Null,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.headers()[header::WWW_AUTHENTICATE],
        r#"Bearer realm="notifykit", error="invalid_token""#
    );
    assert_eq!(
        json_body(response).await["message"],
        "invalid credentials: token has expired"
    );

    let response = send(
        &app,
        "GET",
        "/v1/inbox",
        &[("authorization", "Basic abc")],
        Value::Null,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn query_tokens_and_cookies_follow_configuration() {
    let user = token(json!({}));
    let no_query = app(TokenSources {
        query: false,
        cookie: Some("nk_token".into()),
    })
    .await;

    let response = send(
        &no_query,
        "GET",
        &format!("/v1/inbox?access_token={user}"),
        &[],
        Value::Null,
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let cookie = format!("theme=dark; nk_token={user}");
    let response = send(
        &no_query,
        "GET",
        "/v1/inbox",
        &[("cookie", &cookie)],
        Value::Null,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn publishing_requires_scope_and_stays_in_the_token_tenant() {
    let app = app(TokenSources::default()).await;
    let service = format!(
        "Bearer {}",
        token(json!({ "sub": "orders-service", "scope": "notifykit:publish" }))
    );
    let platform = format!(
        "Bearer {}",
        token(json!({ "scope": "notifykit:publish:any-tenant", "tenant_id": null }))
    );
    let user = format!("Bearer {}", token(json!({})));

    let ok = send(
        &app,
        "POST",
        "/v1/notifications",
        &[("authorization", &service)],
        notification("acme"),
    )
    .await;
    assert_eq!(ok.status(), StatusCode::ACCEPTED);

    let other = send(
        &app,
        "POST",
        "/v1/notifications",
        &[("authorization", &service)],
        notification("globex"),
    )
    .await;
    assert_eq!(other.status(), StatusCode::FORBIDDEN);
    assert_eq!(json_body(other).await["error"], "forbidden_tenant");

    let anywhere = send(
        &app,
        "POST",
        "/v1/notifications",
        &[("authorization", &platform)],
        notification("globex"),
    )
    .await;
    assert_eq!(anywhere.status(), StatusCode::ACCEPTED);

    // An end-user token is valid but not allowed to publish.
    let as_user = send(
        &app,
        "POST",
        "/v1/notifications",
        &[("authorization", &user)],
        notification("acme"),
    )
    .await;
    assert_eq!(as_user.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        as_user.headers()[header::WWW_AUTHENTICATE],
        r#"Bearer realm="notifykit", error="insufficient_scope""#
    );

    let anonymous = send(&app, "POST", "/v1/notifications", &[], notification("acme")).await;
    assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);

    // Services must use the header, never the URL.
    let service_token = token(json!({ "scope": "notifykit:publish" }));
    let in_query = send(
        &app,
        "POST",
        &format!("/v1/notifications?access_token={service_token}"),
        &[],
        notification("acme"),
    )
    .await;
    assert_eq!(in_query.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn streams_end_when_the_token_expires() {
    let app = app(TokenSources::default()).await;
    // Valid for 2 more seconds (well within the 60 s leeway on the way in).
    let short = format!("Bearer {}", token(json!({ "exp": now() + 2 })));
    let response = send(
        &app,
        "GET",
        "/v1/stream",
        &[("authorization", &short)],
        Value::Null,
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let mut body = response.into_body();
    let mut text = String::new();
    let ended = tokio::time::timeout(Duration::from_secs(6), async {
        while let Some(frame) = body.frame().await {
            if let Ok(data) = frame.unwrap().into_data() {
                text.push_str(std::str::from_utf8(&data).unwrap());
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "stream outlived its token; got {text:?}");
    assert!(text.contains("event: notifykit.reauthenticate"), "{text}");
    assert!(text.contains(r#"{"reason":"token_expired"}"#), "{text}");
}
