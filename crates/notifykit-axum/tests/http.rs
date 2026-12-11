//! HTTP contract tests: drive the routers through `tower::ServiceExt` and
//! read the SSE body frame by frame.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::time::Duration;

use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode, header},
};
use http_body_util::BodyExt;
use notifykit_axum::{InsecureDevAuthenticator, inbox_router, publish_router, stream_router};
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::{EngineConfig, NotifyKit, TenantLimits};
use notifykit_storage_memory::MemoryStore;
use serde_json::{Value, json};
use tower::ServiceExt;

async fn app() -> Router {
    app_with(EngineConfig::default()).await
}

async fn app_with(config: EngineConfig) -> Router {
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(MemoryStore::default())
        .config(config)
        .build()
        .await
        .unwrap();
    let auth = std::sync::Arc::new(InsecureDevAuthenticator);
    Router::new().nest(
        "/v1",
        publish_router(notify.clone(), auth.clone())
            .merge(stream_router(notify.clone(), auth.clone()))
            .merge(inbox_router(notify, auth)),
    )
}

fn notification(mode: &str, order: &str) -> Value {
    json!({
        "tenant_id": "company-001",
        "target": { "type": "user", "id": "user-123" },
        "event_type": "ORDER_COMPLETED",
        "delivery_mode": mode,
        "payload": { "order_id": order }
    })
}

async fn post(app: &Router, body: impl Into<Body>) -> (StatusCode, Value) {
    let request = Request::post("/v1/notifications")
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.into())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn get(app: &Router, uri: &str, headers: &[(&str, &str)]) -> axum::response::Response {
    let mut request = Request::get(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    app.clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap()
}

const ALICE: [(&str, &str); 2] = [
    ("x-notifykit-tenant", "company-001"),
    ("x-notifykit-user", "user-123"),
];

#[derive(Debug)]
struct SseEvent {
    id: Option<String>,
    event: Option<String>,
    data: Value,
}

struct SseReader {
    body: Body,
    buffer: String,
}

impl SseReader {
    fn new(response: axum::response::Response) -> Self {
        Self {
            body: response.into_body(),
            buffer: String::new(),
        }
    }

    /// Next frame (everything up to a blank line).
    async fn frame(&mut self) -> String {
        loop {
            if let Some(end) = self.buffer.find("\n\n") {
                let frame = self.buffer[..end].to_owned();
                self.buffer.drain(..end + 2);
                return frame;
            }
            let frame = tokio::time::timeout(Duration::from_secs(2), self.body.frame())
                .await
                .expect("timed out waiting for SSE data")
                .expect("SSE stream ended")
                .unwrap();
            if let Ok(data) = frame.into_data() {
                self.buffer.push_str(std::str::from_utf8(&data).unwrap());
            }
        }
    }

    /// Next frame that carries data, skipping `retry:` hints and heartbeats.
    async fn event(&mut self) -> SseEvent {
        loop {
            let frame = self.frame().await;
            let field = |name: &str| {
                frame.lines().find_map(|line| {
                    line.strip_prefix(name)
                        .and_then(|rest| rest.strip_prefix(':'))
                        .map(|value| value.strip_prefix(' ').unwrap_or(value).to_owned())
                })
            };
            if let Some(data) = field("data") {
                return SseEvent {
                    id: field("id"),
                    event: field("event"),
                    data: serde_json::from_str(&data).unwrap(),
                };
            }
        }
    }
}

#[tokio::test]
async fn published_durable_notification_arrives_on_the_stream() {
    let app = app().await;
    let response = get(&app, "/v1/stream", &ALICE).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    assert_eq!(response.headers()["x-accel-buffering"], "no");
    let mut stream = SseReader::new(response);
    let first = stream.frame().await;
    assert!(first.starts_with("retry:"), "reconnect hint: {first}");
    assert!(
        first.lines().any(|l| l.starts_with("id:")),
        "checkpoint id: {first}"
    );
    assert!(
        !first.contains("data:"),
        "the checkpoint is not an event: {first}"
    );

    let (status, receipt) = post(&app, notification("durable", "SO123").to_string()).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(receipt["duplicate"], false);

    let event = stream.event().await;
    assert_eq!(event.event.as_deref(), Some("ORDER_COMPLETED"));
    assert_eq!(event.id.as_deref(), receipt["cursor"].as_str());
    assert_eq!(event.data["id"], receipt["id"]);
    assert_eq!(event.data["type"], "ORDER_COMPLETED");
    assert_eq!(event.data["payload"]["order_id"], "SO123");
}

#[tokio::test]
async fn ephemeral_events_do_not_move_the_resume_point() {
    let app = app().await;
    let mut stream = SseReader::new(get(&app, "/v1/stream", &ALICE).await);

    let (_, receipt) = post(&app, notification("ephemeral", "SO1").to_string()).await;
    assert!(receipt.get("cursor").is_none());

    let event = stream.event().await;
    assert_eq!(event.id, None);
    assert_eq!(event.data["payload"]["order_id"], "SO1");
}

#[tokio::test]
async fn last_event_id_replays_what_was_missed() {
    let app = app().await;
    let (_, first) = post(&app, notification("durable", "SO1").to_string()).await;
    let (_, second) = post(&app, notification("durable", "SO2").to_string()).await;

    let cursor = first["cursor"].as_str().unwrap();
    let mut headers = ALICE.to_vec();
    headers.push(("last-event-id", cursor));
    let mut stream = SseReader::new(get(&app, "/v1/stream", &headers).await);

    let event = stream.event().await;
    assert_eq!(event.id.as_deref(), second["cursor"].as_str());
    assert_eq!(event.data["payload"]["order_id"], "SO2");
}

#[tokio::test]
async fn checkpoint_id_lets_a_client_resume_before_its_first_event() {
    let app = app().await;
    let mut stream = SseReader::new(get(&app, "/v1/stream", &ALICE).await);
    let first = stream.frame().await;
    let checkpoint = first
        .lines()
        .find_map(|l| l.strip_prefix("id:"))
        .map(|v| v.trim().to_owned())
        .expect("first frame carries an id");
    drop(stream); // disconnected before any event arrived

    post(&app, notification("durable", "MISSED").to_string()).await;

    let mut headers = ALICE.to_vec();
    headers.push(("last-event-id", checkpoint.as_str()));
    let mut resumed = SseReader::new(get(&app, "/v1/stream", &headers).await);
    assert_eq!(resumed.event().await.data["payload"]["order_id"], "MISSED");
}

#[tokio::test]
async fn browser_clients_can_use_query_parameters() {
    let app = app().await;
    let (_, first) = post(&app, notification("durable", "SO1").to_string()).await;
    post(&app, notification("durable", "SO2").to_string()).await;

    let uri = format!(
        "/v1/stream?tenant=company-001&user=user-123&last_event_id={}",
        first["cursor"].as_str().unwrap()
    );
    let mut stream = SseReader::new(get(&app, &uri, &[]).await);
    assert_eq!(stream.event().await.data["payload"]["order_id"], "SO2");
}

#[tokio::test]
async fn rejects_bad_requests_with_json_errors() {
    let app = app().await;

    let mut bad_tenant = notification("durable", "SO1");
    bad_tenant["tenant_id"] = json!("bad:tenant");
    let (status, body) = post(&app, bad_tenant.to_string()).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"], "invalid_notification");

    let (status, body) = post(&app, "{not json").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "invalid_request");

    let (status, body) = post(&app, r#"{"tenant_id":"t"}"#).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"], "invalid_request");

    let response = get(&app, "/v1/stream", &[]).await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let mut headers = ALICE.to_vec();
    headers.push(("last-event-id", "not-a-cursor"));
    let response = get(&app, "/v1/stream", &headers).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

/// A cursor this store never issued (say, after a restore from a backup) is
/// refused like a malformed one, so clients drop it and reload the inbox.
#[tokio::test]
async fn a_cursor_ahead_of_the_store_is_refused() {
    let app = app().await;
    let (_, receipt) = post(&app, notification("durable", "SO1").to_string()).await;
    let cursor: u64 = receipt["cursor"].as_str().unwrap().parse().unwrap();

    let ahead = (cursor + 1_000).to_string();
    let mut headers = ALICE.to_vec();
    headers.push(("last-event-id", ahead.as_str()));
    let response = get(&app, "/v1/stream", &headers).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"], "invalid_last_event_id");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("reload the inbox")
    );

    let at_head = cursor.to_string();
    let mut headers = ALICE.to_vec();
    headers.push(("last-event-id", at_head.as_str()));
    let mut stream = SseReader::new(get(&app, "/v1/stream", &headers).await);
    post(&app, notification("durable", "SO2").to_string()).await;
    assert_eq!(stream.event().await.data["payload"]["order_id"], "SO2");
}

/// A tenant over its limits gets `429` with `Retry-After`, which the SDKs
/// honour; other tenants don't notice.
#[tokio::test]
async fn tenants_over_their_limits_get_429_with_retry_after() {
    let app = app_with(EngineConfig {
        limits: TenantLimits {
            publish_per_sec: 1,
            publish_burst: 2,
            connections: 1,
            ..TenantLimits::default()
        },
        ..EngineConfig::default()
    })
    .await;

    for order in ["SO1", "SO2"] {
        let (status, _) = post(&app, notification("durable", order).to_string()).await;
        assert_eq!(status, StatusCode::ACCEPTED);
    }
    let request = Request::post("/v1/notifications")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(notification("durable", "SO3").to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()[header::RETRY_AFTER], "1");
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"], "rate_limited");

    let mut other = notification("durable", "SO4");
    other["tenant_id"] = json!("company-002");
    let (status, _) = post(&app, other.to_string()).await;
    assert_eq!(status, StatusCode::ACCEPTED, "another tenant's budget");

    let first = get(&app, "/v1/stream", &ALICE).await;
    assert_eq!(first.status(), StatusCode::OK);
    let refused = get(&app, "/v1/stream", &ALICE).await;
    assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(refused.headers()[header::RETRY_AFTER], "5");
    let body = refused.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"], "too_many_connections");

    // Closing the stream frees its place.
    drop(first);
    let again = get(&app, "/v1/stream", &ALICE).await;
    assert_eq!(again.status(), StatusCode::OK);
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: &str,
) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, value)
}

fn orders(page: &Value) -> Vec<&str> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["payload"]["order_id"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn inbox_pages_newest_first_and_tracks_read_state() {
    let app = app().await;
    let mut ids = Vec::new();
    for order in ["SO1", "SO2", "SO3"] {
        let (_, receipt) = post(&app, notification("durable", order).to_string()).await;
        ids.push(receipt["id"].as_str().unwrap().to_owned());
    }
    let mut for_bob = notification("durable", "BOB");
    for_bob["target"]["id"] = json!("bob");
    let (_, bob_receipt) = post(&app, for_bob.to_string()).await;

    let (status, page) = call(&app, "GET", "/v1/inbox?limit=2", &ALICE, "").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(orders(&page), ["SO3", "SO2"]);
    assert_eq!(page["items"][0]["read"], false);
    assert_eq!(page["items"][0]["type"], "ORDER_COMPLETED");
    let next = page["next_before"]
        .as_str()
        .expect("a full page has a next cursor");

    let (_, older) = call(
        &app,
        "GET",
        &format!("/v1/inbox?limit=2&before={next}"),
        &ALICE,
        "",
    )
    .await;
    assert_eq!(orders(&older), ["SO1"]);
    assert_eq!(older["next_before"], Value::Null);

    let (_, count) = call(&app, "GET", "/v1/inbox/unread-count", &ALICE, "").await;
    assert_eq!(count, json!({ "unread": 3 }));

    let read_so2 = format!("/v1/inbox/{}/read", ids[1]);
    assert_eq!(
        call(&app, "POST", &read_so2, &ALICE, "").await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        call(&app, "POST", &read_so2, &ALICE, "").await.0,
        StatusCode::NO_CONTENT,
        "idempotent"
    );
    let (_, unread) = call(&app, "GET", "/v1/inbox?unread=true", &ALICE, "").await;
    assert_eq!(orders(&unread), ["SO3", "SO1"]);

    // Someone else's notification is not in Alice's inbox.
    let bobs = format!("/v1/inbox/{}/read", bob_receipt["id"].as_str().unwrap());
    let (status, body) = call(&app, "POST", &bobs, &ALICE, "").await;
    assert_eq!(
        (status, body["error"].as_str()),
        (StatusCode::NOT_FOUND, Some("not_found"))
    );

    let (status, body) = call(&app, "POST", "/v1/inbox/read-all", &ALICE, "").await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["read_through"].is_string());
    let (_, count) = call(&app, "GET", "/v1/inbox/unread-count", &ALICE, "").await;
    assert_eq!(count, json!({ "unread": 0 }));
}

#[tokio::test]
async fn inbox_rejects_bad_input() {
    let app = app().await;
    assert_eq!(
        call(&app, "GET", "/v1/inbox", &[], "").await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&app, "GET", "/v1/inbox?before=nope", &ALICE, "")
            .await
            .1["error"],
        "invalid_cursor"
    );
    assert_eq!(
        call(&app, "POST", "/v1/inbox/not-a-uuid/read", &ALICE, "")
            .await
            .1["error"],
        "invalid_id"
    );
    assert_eq!(
        call(&app, "POST", "/v1/inbox/read-all", &ALICE, "{")
            .await
            .1["error"],
        "invalid_request"
    );
}
