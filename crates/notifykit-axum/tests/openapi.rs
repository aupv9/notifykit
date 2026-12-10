//! The OpenAPI document against the real routers: every operation is
//! exercised, every status seen is documented, and every JSON body validates
//! against its documented schema. Also keeps `docs/openapi.json` current
//! (`UPDATE_OPENAPI=1 cargo test -p notifykit-axum --all-features --test openapi`).

#![expect(
    clippy::unwrap_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use http_body_util::BodyExt;
use notifykit_axum::{
    InsecureDevAuthenticator, delivery_report_router, devices_router, inbox_router,
    openapi::{openapi, openapi_router},
    publish_router, stream_router, webhooks_router, websocket_router,
};
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::{
    Channel, DeliveryJob, DeliveryResult, Destinations, NotificationStore, NotifyKit, async_trait,
    webhooks::{WebhookAdmin, WebhookPolicy},
};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::NotificationEvent;
use serde_json::{Value, json};
use tower::ServiceExt;

struct InstantPush;

#[async_trait]
impl Channel for InstantPush {
    fn name(&self) -> &str {
        "push"
    }
    fn accepts(&self, event: &NotificationEvent) -> bool {
        event.channels().is_some_and(|c| c.push.is_some())
    }
    async fn destinations(
        &self,
        _: &NotificationEvent,
    ) -> Result<Destinations, notifykit_core::BoxError> {
        Ok(Destinations::Devices)
    }
    async fn deliver(&self, _: &DeliveryJob) -> DeliveryResult {
        DeliveryResult::Delivered
    }
}

async fn app() -> Router {
    let store = MemoryStore::default();
    let admin = WebhookAdmin::new(
        store.webhook_endpoints().unwrap(),
        WebhookPolicy {
            max_per_tenant: 2,
            ..WebhookPolicy::default()
        },
    );
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(store)
        .channel(InstantPush)
        .build()
        .await
        .unwrap();
    let auth = Arc::new(InsecureDevAuthenticator);
    Router::new().nest(
        "/v1",
        publish_router(notify.clone(), auth.clone())
            .merge(stream_router(notify.clone(), auth.clone()))
            .merge(websocket_router(notify.clone(), auth.clone()))
            .merge(inbox_router(notify.clone(), auth.clone()))
            .merge(devices_router(notify.clone(), auth.clone()))
            .merge(delivery_report_router(notify, auth.clone()))
            .merge(webhooks_router(admin, auth))
            .merge(openapi_router()),
    )
}

/// Calls the app and checks the answer against the document.
struct Checker {
    app: Router,
    document: Value,
    exercised: Mutex<BTreeSet<(String, String)>>,
}

struct Answer {
    status: StatusCode,
    body: Value,
}

impl Checker {
    async fn new() -> Self {
        let mut document = serde_json::to_value(openapi()).unwrap();
        // Closed objects: a field the server sends but the document doesn't
        // name (renamed, forgotten) fails validation instead of slipping by.
        close_objects(&mut document["components"]);
        Self {
            app: app().await,
            document,
            exercised: Mutex::default(),
        }
    }

    /// `template` is the documented path, `uri` the concrete one.
    async fn call(
        &self,
        method: Method,
        template: &str,
        uri: &str,
        user: Option<&str>,
        body: Option<Value>,
    ) -> Answer {
        let mut request = Request::builder().method(method.clone()).uri(uri);
        if let Some(user) = user {
            request = request
                .header("x-notifykit-tenant", "acme")
                .header("x-notifykit-user", user);
        }
        if body.is_some() {
            request = request.header(header::CONTENT_TYPE, "application/json");
        }
        let request = request
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
            .unwrap();
        let response = self.app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .map(|v| v.to_str().unwrap().to_owned())
            .unwrap_or_default();
        let streaming = content_type.starts_with("text/event-stream");
        let body = if streaming {
            Value::Null // never ends; documented as text
        } else {
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            json_or_null(&method, uri, &bytes)
        };
        self.check(method, template, uri, status, &body, streaming);
        Answer { status, body }
    }

    /// Checks an answer obtained some other way.
    fn check(
        &self,
        method: Method,
        template: &str,
        uri: &str,
        status: StatusCode,
        body: &Value,
        streaming: bool,
    ) {
        let method_key = method.as_str().to_ascii_lowercase();
        let operation = self.document["paths"][template][&method_key].clone();
        assert!(
            operation.is_object(),
            "{method} {template} is not documented"
        );
        self.exercised
            .lock()
            .unwrap()
            .insert((template.to_owned(), method_key));
        let response = &operation["responses"][status.as_str()];
        assert!(
            response.is_object(),
            "{method} {uri} answered {status}, which isn't documented: {body}"
        );
        if streaming {
            assert!(response["content"]["text/event-stream"].is_object());
        } else if body.is_null() {
            assert!(
                response.get("content").is_none(),
                "{method} {uri} {status}: documented with a body, sent none"
            );
        } else {
            let schema = &response["content"]["application/json"]["schema"];
            assert!(
                schema.is_object(),
                "{method} {uri} {status}: body not documented: {body}"
            );
            let rooted = json!({ "allOf": [schema], "components": self.document["components"] });
            let validator = jsonschema::options()
                .should_validate_formats(true)
                .build(&rooted)
                .unwrap();
            let errors: Vec<String> = validator.iter_errors(body).map(|e| e.to_string()).collect();
            assert!(
                errors.is_empty(),
                "{method} {uri} {status}: {errors:?}\n{body:#}"
            );
        }
    }
}

fn close_objects(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if map.contains_key("properties") && !map.contains_key("additionalProperties") {
                map.insert("additionalProperties".into(), Value::Bool(false));
            }
            map.values_mut().for_each(close_objects);
        }
        Value::Array(items) => items.iter_mut().for_each(close_objects),
        _ => {}
    }
}

fn json_or_null(method: &Method, uri: &str, bytes: &[u8]) -> Value {
    if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(bytes).unwrap_or_else(|_| {
            panic!(
                "{method} {uri}: not JSON: {:?}",
                String::from_utf8_lossy(bytes)
            )
        })
    }
}

/// A WebSocket handshake needs a real connection.
async fn websocket(api: &Checker, query: &str) -> StatusCode {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api.app.clone();
    tokio::spawn(async move { axum::serve(listener, app).await });
    let uri = format!("/v1/ws?{query}");
    let (status, body) = match tokio_tungstenite::connect_async(format!("ws://{addr}{uri}")).await {
        Ok((_socket, response)) => (response.status(), Value::Null),
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
            let bytes = response.body().clone().unwrap_or_default();
            (response.status(), json_or_null(&Method::GET, &uri, &bytes))
        }
        Err(other) => panic!("handshake failed: {other}"),
    };
    let status = StatusCode::from_u16(status.as_u16()).unwrap();
    api.check(Method::GET, "/v1/ws", &uri, status, &body, false);
    status
}

#[tokio::test]
async fn every_operation_answers_as_documented() {
    let api = Checker::new().await;
    use Method as M;

    // Publishing.
    let durable = json!({
        "tenant_id": "acme",
        "target": { "type": "user", "id": "alice" },
        "event_type": "ORDER_COMPLETED",
        "delivery_mode": "durable",
        "idempotency_key": "order-1",
        "payload": { "order_id": "SO123", "total": 12.5 },
        "channels": { "push": { "title": "Order completed", "body": "SO123", "data": { "order_id": "SO123" } } }
    });
    api.call(
        M::PUT,
        "/v1/devices",
        "/v1/devices",
        Some("alice"),
        Some(json!({ "platform": "fcm", "token": "alice:phone" })),
    )
    .await;
    let receipt = api
        .call(
            M::POST,
            "/v1/notifications",
            "/v1/notifications",
            None,
            Some(durable.clone()),
        )
        .await;
    assert_eq!(receipt.status, StatusCode::ACCEPTED);
    let id = receipt.body["id"].as_str().unwrap().to_owned();
    let cursor = receipt.body["cursor"].as_str().unwrap().to_owned();
    api.call(
        M::POST,
        "/v1/notifications",
        "/v1/notifications",
        None,
        Some(durable),
    )
    .await;
    let ephemeral = api
        .call(
            M::POST,
            "/v1/notifications",
            "/v1/notifications",
            None,
            Some(json!({
                "tenant_id": "acme", "target": { "type": "broadcast" }, "event_type": "TYPING"
            })),
        )
        .await;
    assert!(ephemeral.body.get("cursor").is_none());
    for invalid in [
        json!({ "tenant_id": "acme", "target": { "type": "user", "id": "alice" }, "event_type": "" }),
        json!({ "tenant_id": "acme", "target": { "type": "users", "ids": [] }, "event_type": "X" }),
        json!({ "tenant_id": "acme", "target": { "type": "user", "id": "alice" }, "event_type": "X",
                "channels": { "email": { "to": ["a@example.com"], "subject": "s", "text": "t" } }, "delivery_mode": "durable" }),
        json!({ "nonsense": true }),
    ] {
        let answer = api
            .call(
                M::POST,
                "/v1/notifications",
                "/v1/notifications",
                None,
                Some(invalid),
            )
            .await;
        assert_eq!(answer.status, StatusCode::UNPROCESSABLE_ENTITY);
    }

    // Delivery report: wait until the push is delivered.
    let report_uri = format!("/v1/notifications/{id}/deliveries?tenant_id=acme");
    let template = "/v1/notifications/{id}/deliveries";
    let mut report = api.call(M::GET, template, &report_uri, None, None).await;
    for _ in 0..200 {
        if report.body["deliveries"][0]["state"] == "delivered" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        report = api.call(M::GET, template, &report_uri, None, None).await;
    }
    assert_eq!(
        report.body["deliveries"][0]["state"], "delivered",
        "{}",
        report.body
    );
    api.call(
        M::GET,
        template,
        "/v1/notifications/01900000-0000-7000-8000-000000000000/deliveries?tenant_id=acme",
        None,
        None,
    )
    .await;
    api.call(
        M::GET,
        template,
        &format!("/v1/notifications/{id}/deliveries"),
        None,
        None,
    )
    .await;
    api.call(
        M::GET,
        template,
        "/v1/notifications/nope/deliveries?tenant_id=acme",
        None,
        None,
    )
    .await;

    // Streams: headers only (the body never ends).
    let open = api
        .call(M::GET, "/v1/stream", "/v1/stream", Some("alice"), None)
        .await;
    assert_eq!(open.status, StatusCode::OK);
    api.call(
        M::GET,
        "/v1/stream",
        "/v1/stream?last_event_id=garbage",
        Some("alice"),
        None,
    )
    .await;
    api.call(M::GET, "/v1/stream", "/v1/stream", None, None)
        .await;
    assert_eq!(
        websocket(&api, "tenant=acme&user=alice").await,
        StatusCode::SWITCHING_PROTOCOLS
    );
    assert_eq!(
        websocket(&api, "tenant=acme&user=alice&last_event_id=garbage").await,
        StatusCode::BAD_REQUEST,
        "refused before the upgrade, as JSON"
    );
    assert_eq!(websocket(&api, "").await, StatusCode::UNAUTHORIZED);

    // Inbox.
    let page = api
        .call(
            M::GET,
            "/v1/inbox",
            "/v1/inbox?limit=10&unread=true",
            Some("alice"),
            None,
        )
        .await;
    assert_eq!(page.body["items"][0]["id"], id.as_str());
    api.call(
        M::GET,
        "/v1/inbox",
        "/v1/inbox?before=nope",
        Some("alice"),
        None,
    )
    .await;
    api.call(M::GET, "/v1/inbox", "/v1/inbox", None, None).await;
    api.call(
        M::GET,
        "/v1/inbox/unread-count",
        "/v1/inbox/unread-count",
        Some("alice"),
        None,
    )
    .await;
    api.call(
        M::POST,
        "/v1/inbox/{id}/read",
        &format!("/v1/inbox/{id}/read"),
        Some("alice"),
        None,
    )
    .await;
    api.call(
        M::POST,
        "/v1/inbox/{id}/read",
        "/v1/inbox/01900000-0000-7000-8000-000000000000/read",
        Some("alice"),
        None,
    )
    .await;
    api.call(
        M::POST,
        "/v1/inbox/{id}/read",
        "/v1/inbox/nope/read",
        Some("alice"),
        None,
    )
    .await;
    api.call(
        M::POST,
        "/v1/inbox/read-all",
        "/v1/inbox/read-all",
        Some("alice"),
        None,
    )
    .await;
    api.call(
        M::POST,
        "/v1/inbox/read-all",
        "/v1/inbox/read-all",
        Some("alice"),
        Some(json!({ "through": cursor })),
    )
    .await;
    api.call(
        M::POST,
        "/v1/inbox/read-all",
        "/v1/inbox/read-all",
        Some("alice"),
        Some(json!({ "through": "not a cursor" })),
    )
    .await;

    // Devices.
    let list = api
        .call(M::GET, "/v1/devices", "/v1/devices", Some("alice"), None)
        .await;
    assert_eq!(list.body["devices"][0]["token"], "alice:phone");
    api.call(
        M::PUT,
        "/v1/devices",
        "/v1/devices",
        Some("alice"),
        Some(json!({ "platform": "sms", "token": "x" })),
    )
    .await;
    api.call(
        M::DELETE,
        "/v1/devices/{platform}/{token}",
        "/v1/devices/fcm/alice%3Aphone",
        Some("alice"),
        None,
    )
    .await;
    let gone = api
        .call(
            M::DELETE,
            "/v1/devices/{platform}/{token}",
            "/v1/devices/fcm/alice%3Aphone",
            Some("alice"),
            None,
        )
        .await;
    assert_eq!(gone.status, StatusCode::NOT_FOUND);
    api.call(M::GET, "/v1/devices", "/v1/devices", None, None)
        .await;

    // Webhook endpoints.
    let hooks = "/v1/webhooks?tenant_id=acme";
    let created = api
        .call(
            M::POST,
            "/v1/webhooks",
            hooks,
            None,
            Some(json!({ "url": "https://hooks.example.com/a", "event_types": ["ORDER_*"] })),
        )
        .await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert!(
        created.body["secret"]
            .as_str()
            .unwrap()
            .starts_with("whsec_")
    );
    let hook = created.body["id"].as_str().unwrap().to_owned();
    api.call(
        M::POST,
        "/v1/webhooks",
        hooks,
        None,
        Some(json!({ "url": "http://127.0.0.1/hook" })),
    )
    .await;
    api.call(
        M::POST,
        "/v1/webhooks",
        hooks,
        None,
        Some(json!({ "uri": "typo" })),
    )
    .await;
    api.call(
        M::POST,
        "/v1/webhooks",
        "/v1/webhooks",
        None,
        Some(json!({ "url": "https://hooks.example.com/b" })),
    )
    .await;
    api.call(
        M::POST,
        "/v1/webhooks",
        hooks,
        None,
        Some(json!({ "url": "https://hooks.example.com/b", "enabled": false })),
    )
    .await;
    let full = api
        .call(
            M::POST,
            "/v1/webhooks",
            hooks,
            None,
            Some(json!({ "url": "https://hooks.example.com/c" })),
        )
        .await;
    assert_eq!(full.status, StatusCode::CONFLICT);
    let listed = api.call(M::GET, "/v1/webhooks", hooks, None, None).await;
    assert_eq!(listed.body["endpoints"].as_array().unwrap().len(), 2);
    assert!(
        listed.body["endpoints"][0].get("secret").is_none(),
        "never listed"
    );
    let one = format!("/v1/webhooks/{hook}?tenant_id=acme");
    api.call(M::GET, "/v1/webhooks/{id}", &one, None, None)
        .await;
    api.call(
        M::GET,
        "/v1/webhooks/{id}",
        "/v1/webhooks/wh_unknown?tenant_id=acme",
        None,
        None,
    )
    .await;
    api.call(
        M::PATCH,
        "/v1/webhooks/{id}",
        &one,
        None,
        Some(json!({ "enabled": false, "description": "paused" })),
    )
    .await;
    api.call(
        M::PATCH,
        "/v1/webhooks/{id}",
        &one,
        None,
        Some(json!({ "url": "https://10.0.0.1/" })),
    )
    .await;
    api.call(
        M::PATCH,
        "/v1/webhooks/{id}",
        "/v1/webhooks/wh_unknown?tenant_id=acme",
        None,
        Some(json!({})),
    )
    .await;
    let rotate = format!("/v1/webhooks/{hook}/rotate-secret?tenant_id=acme");
    let rotated = api
        .call(
            M::POST,
            "/v1/webhooks/{id}/rotate-secret",
            &rotate,
            None,
            Some(json!({ "grace_secs": 60 })),
        )
        .await;
    assert_ne!(rotated.body["secret"], created.body["secret"]);
    assert!(rotated.body["previous_secret_expires_at"].is_string());
    api.call(
        M::POST,
        "/v1/webhooks/{id}/rotate-secret",
        &rotate,
        None,
        None,
    )
    .await;
    api.call(
        M::POST,
        "/v1/webhooks/{id}/rotate-secret",
        "/v1/webhooks/wh_unknown/rotate-secret?tenant_id=acme",
        None,
        None,
    )
    .await;
    api.call(M::DELETE, "/v1/webhooks/{id}", &one, None, None)
        .await;
    let again = api
        .call(M::DELETE, "/v1/webhooks/{id}", &one, None, None)
        .await;
    assert_eq!(again.status, StatusCode::NOT_FOUND);

    // Every documented operation was exercised.
    let documented: BTreeSet<(String, String)> = api.document["paths"]
        .as_object()
        .unwrap()
        .iter()
        .flat_map(|(path, item)| {
            item.as_object()
                .unwrap()
                .keys()
                .map(move |method| (path.clone(), method.clone()))
        })
        .collect();
    assert_eq!(*api.exercised.lock().unwrap(), documented);
}

#[tokio::test]
async fn the_document_is_served_and_the_committed_copy_is_current() {
    let response = app()
        .await
        .oneshot(
            Request::get("/v1/openapi.json")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let served: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(served["openapi"], "3.1.0");

    let generated = serde_json::to_string_pretty(&openapi()).unwrap() + "\n";
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docs/openapi.json");
    if std::env::var_os("UPDATE_OPENAPI").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &generated).unwrap();
    }
    let committed = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        committed == generated,
        "docs/openapi.json is stale: rerun with UPDATE_OPENAPI=1"
    );
}
