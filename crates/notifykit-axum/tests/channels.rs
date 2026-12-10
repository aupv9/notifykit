//! Device registration and delivery reports over HTTP.

#![expect(
    clippy::unwrap_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{sync::Arc, time::Duration};

use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header, request::Parts},
};
use http_body_util::BodyExt;
use notifykit_axum::{
    AuthError, InsecureDevAuthenticator, PublishAuthorizer, delivery_report_router, devices_router,
    publish_router,
};
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::{
    Channel, DeliveryConfig, DeliveryJob, DeliveryResult, Destinations, NotifyKit, async_trait,
};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::{NotificationEvent, TenantId, TenantScope};
use serde_json::{Value, json};
use tower::ServiceExt;

/// Delivers pushes at once, to the recipients' devices.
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

/// A publisher limited to one tenant.
struct OnlyAcme;

#[async_trait]
impl PublishAuthorizer for OnlyAcme {
    async fn authorize(&self, _: &Parts) -> Result<TenantScope, AuthError> {
        Ok(TenantScope::Only(TenantId::new("acme")))
    }
}

async fn app(channels: bool) -> Router {
    let mut builder = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(MemoryStore::default())
        .delivery_config(DeliveryConfig {
            poll_interval: Duration::from_millis(10),
            ..DeliveryConfig::default()
        });
    if channels {
        builder = builder.channel(InstantPush);
    }
    let notify = builder.build().await.unwrap();
    let auth = Arc::new(InsecureDevAuthenticator);
    Router::new().nest(
        "/v1",
        publish_router(notify.clone(), auth.clone())
            .merge(devices_router(notify.clone(), auth))
            .merge(delivery_report_router(notify, OnlyAcme)),
    )
}

async fn call(
    app: &Router,
    method: Method,
    uri: &str,
    user: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-notifykit-tenant", "acme")
        .header("x-notifykit-user", user);
    if body.is_some() {
        request = request.header(header::CONTENT_TYPE, "application/json");
    }
    let body = body.map_or_else(Body::empty, |body| Body::from(body.to_string()));
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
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

#[tokio::test]
async fn devices_belong_to_the_authenticated_user() {
    let app = app(true).await;
    let register = |user: &'static str, platform: &'static str, token: &'static str| {
        let app = app.clone();
        async move {
            call(
                &app,
                Method::PUT,
                "/v1/devices",
                user,
                Some(json!({ "platform": platform, "token": token })),
            )
            .await
        }
    };
    assert_eq!(
        register("alice", "fcm", "tok:en-1").await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        register("alice", "apns", "a1b2").await.0,
        StatusCode::NO_CONTENT
    );
    let (status, body) = register("alice", "sms", "x").await;
    assert_eq!(
        (status, body["error"].as_str()),
        (StatusCode::UNPROCESSABLE_ENTITY, Some("invalid_device"))
    );
    let (status, _) = call(
        &app,
        Method::PUT,
        "/v1/devices",
        "alice",
        Some(json!({ "platform": "fcm" })),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "missing token");

    let (status, body) = call(&app, Method::GET, "/v1/devices", "alice", None).await;
    assert_eq!(status, StatusCode::OK);
    let tokens: Vec<_> = body["devices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["token"].as_str().unwrap())
        .collect();
    assert_eq!(tokens, ["tok:en-1", "a1b2"]);
    assert!(body["devices"][0]["registered_at"].is_string());

    // Bob can't remove alice's device; alice can, once.
    let path = "/v1/devices/fcm/tok%3Aen-1";
    assert_eq!(
        call(&app, Method::DELETE, path, "bob", None).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&app, Method::DELETE, path, "alice", None).await.0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        call(&app, Method::DELETE, path, "alice", None).await.0,
        StatusCode::NOT_FOUND
    );
    let (_, body) = call(&app, Method::GET, "/v1/devices", "alice", None).await;
    assert_eq!(body["devices"].as_array().unwrap().len(), 1);

    // Unauthenticated: 401 before anything else.
    let response = app
        .clone()
        .oneshot(Request::get("/v1/devices").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn publishers_read_delivery_reports_of_their_tenant() {
    let app = app(true).await;
    call(
        &app,
        Method::PUT,
        "/v1/devices",
        "alice",
        Some(json!({ "platform": "fcm", "token": "alice-phone-token" })),
    )
    .await;
    let (status, receipt) = call(
        &app,
        Method::POST,
        "/v1/notifications",
        "svc",
        Some(json!({
            "tenant_id": "acme",
            "target": { "type": "user", "id": "alice" },
            "event_type": "ORDER_COMPLETED",
            "delivery_mode": "durable",
            "channels": { "push": { "title": "Order completed", "body": "SO123" } }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    let id = receipt["id"].as_str().unwrap();

    let uri = format!("/v1/notifications/{id}/deliveries?tenant_id=acme");
    let report = loop {
        let (status, report) = call(&app, Method::GET, &uri, "svc", None).await;
        assert_eq!(status, StatusCode::OK, "{report}");
        if report["deliveries"][0]["state"] == "delivered" {
            break report;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(report["dispatching"], false);
    let delivery = &report["deliveries"][0];
    assert_eq!(delivery["channel"], "push");
    assert_eq!(delivery["destination"], "fcm:…-token", "masked");
    assert_eq!(delivery["recipient"], "alice");
    assert_eq!(delivery["attempts"], 1);
    assert!(delivery["delivered_at"].is_string());
    assert!(delivery.get("next_attempt_at").is_none() && delivery.get("last_error").is_none());

    let (status, body) = call(
        &app,
        Method::GET,
        &format!("/v1/notifications/{id}/deliveries?tenant_id=other"),
        "svc",
        None,
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (StatusCode::FORBIDDEN, Some("forbidden_tenant"))
    );
    let (status, _) = call(
        &app,
        Method::GET,
        &format!("/v1/notifications/{id}/deliveries"),
        "svc",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "tenant_id is required");
    let (status, _) = call(
        &app,
        Method::GET,
        "/v1/notifications/nope/deliveries?tenant_id=acme",
        "svc",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let unknown = "01900000-0000-7000-8000-000000000000";
    let (status, _) = call(
        &app,
        Method::GET,
        &format!("/v1/notifications/{unknown}/deliveries?tenant_id=acme"),
        "svc",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn without_channels_requests_for_them_are_refused() {
    let app = app(false).await;
    let (status, body) = call(
        &app,
        Method::POST,
        "/v1/notifications",
        "svc",
        Some(json!({
            "tenant_id": "acme",
            "target": { "type": "user", "id": "alice" },
            "event_type": "ORDER_COMPLETED",
            "delivery_mode": "durable",
            "channels": { "email": { "to": ["a@example.com"], "subject": "Hi", "text": "Hello" } }
        })),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Some("channel_unavailable")
        )
    );
    let (status, body) = call(
        &app,
        Method::PUT,
        "/v1/devices",
        "alice",
        Some(json!({ "platform": "fcm", "token": "t" })),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (StatusCode::NOT_IMPLEMENTED, Some("not_enabled"))
    );

    // Asking for channels on an ephemeral notification is a validation error.
    let (status, body) = call(
        &app,
        Method::POST,
        "/v1/notifications",
        "svc",
        Some(json!({
            "tenant_id": "acme",
            "target": { "type": "user", "id": "alice" },
            "event_type": "X",
            "channels": { "push": { "title": "t", "body": "b" } }
        })),
    )
    .await;
    assert_eq!(
        (status, body["error"].as_str()),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Some("invalid_notification")
        )
    );
    assert!(body["message"].as_str().unwrap().contains("durable"));
}

#[tokio::test]
async fn webhook_endpoints_stay_within_the_tokens_tenant() {
    use notifykit_axum::webhooks_router;
    use notifykit_core::{
        NotificationStore,
        webhooks::{WebhookAdmin, WebhookPolicy},
    };

    let store = MemoryStore::default();
    let admin = WebhookAdmin::new(store.webhook_endpoints().unwrap(), WebhookPolicy::default());
    let app = Router::new().nest("/v1", webhooks_router(admin, OnlyAcme));
    let body = Some(json!({ "url": "https://hooks.example.com/acme" }));
    let (status, created) = call(
        &app,
        Method::POST,
        "/v1/webhooks?tenant_id=acme",
        "svc",
        body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let id = created["id"].as_str().unwrap();

    for (method, uri) in [
        (Method::POST, "/v1/webhooks?tenant_id=other".to_owned()),
        (Method::GET, "/v1/webhooks?tenant_id=other".to_owned()),
        (Method::GET, format!("/v1/webhooks/{id}?tenant_id=other")),
        (Method::DELETE, format!("/v1/webhooks/{id}?tenant_id=other")),
        (
            Method::POST,
            format!("/v1/webhooks/{id}/rotate-secret?tenant_id=other"),
        ),
    ] {
        let (status, error) = call(&app, method.clone(), &uri, "svc", body.clone()).await;
        assert_eq!(
            (status, error["error"].as_str()),
            (StatusCode::FORBIDDEN, Some("forbidden_tenant")),
            "{method} {uri}"
        );
    }
    let (_, listed) = call(
        &app,
        Method::GET,
        "/v1/webhooks?tenant_id=acme",
        "svc",
        None,
    )
    .await;
    assert_eq!(listed["endpoints"][0]["id"], id, "still there");
}
