//! The webhook channel against a real HTTP receiver.

#![expect(
    clippy::unwrap_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use chrono::Utc;
use notifykit_broker_memory::MemoryBroker;
use notifykit_channel_webhook::{WebhookChannel, WebhookConfig, WebhookEndpoint, verify};
use notifykit_core::{
    Channel, DeliveryConfig, DeliveryJob, DeliveryResult, DeliveryState, NotifyKit,
};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::{
    Cursor, EventType, Notification, NotificationEvent, NotificationId, Target, TenantId,
};
use serde_json::{Value, json, value::RawValue};

const SECRET: &str = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";

#[derive(Clone, Debug)]
struct Received {
    endpoint: String,
    headers: HeaderMap,
    body: Bytes,
}

#[derive(Clone, Default)]
struct Receiver {
    received: Arc<Mutex<Vec<Received>>>,
    /// Requests seen per endpoint and notification, for "flaky".
    counts: Arc<Mutex<HashMap<String, u32>>>,
}

async fn hook(
    State(receiver): State<Receiver>,
    Path(mode): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let id = headers
        .get("webhook-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let seen = {
        let mut counts = receiver.counts.lock().unwrap();
        let count = counts.entry(format!("{mode}/{id}")).or_default();
        *count += 1;
        *count
    };
    receiver.received.lock().unwrap().push(Received {
        endpoint: mode.clone(),
        headers,
        body,
    });
    match mode.as_str() {
        "flaky" if seen == 1 => (StatusCode::SERVICE_UNAVAILABLE, "warming up").into_response(),
        "busy" => (
            StatusCode::TOO_MANY_REQUESTS,
            [("retry-after", "7")],
            "slow down",
        )
            .into_response(),
        "bad" => (StatusCode::BAD_REQUEST, "unknown event type").into_response(),
        "moved" => (
            StatusCode::FOUND,
            [("location", "https://elsewhere.example/")],
        )
            .into_response(),
        "slow" => {
            tokio::time::sleep(Duration::from_secs(2)).await;
            StatusCode::OK.into_response()
        }
        _ => StatusCode::NO_CONTENT.into_response(),
    }
}

async fn receiver() -> (String, Receiver) {
    let receiver = Receiver::default();
    let app = Router::new()
        .route("/hook/{mode}", post(hook))
        .with_state(receiver.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    (format!("http://{addr}"), receiver)
}

fn endpoint(name: &str, url: String, tenants: &[&str], event_types: &[&str]) -> WebhookEndpoint {
    WebhookEndpoint {
        name: name.into(),
        url,
        secret: Some(SECRET.into()),
        tenants: tenants.iter().map(|t| (*t).to_owned()).collect(),
        event_types: event_types.iter().map(|t| (*t).to_owned()).collect(),
    }
}

fn job(event: NotificationEvent, destination: &str) -> DeliveryJob {
    DeliveryJob {
        id: 1,
        channel: "webhook".into(),
        destination: destination.into(),
        recipient: None,
        attempt: 1,
        due_at: Utc::now(),
        event: Arc::new(event),
    }
}

fn event(tenant: &str, event_type: &str) -> NotificationEvent {
    NotificationEvent::new(
        NotificationId::new(),
        TenantId::new(tenant),
        Target::users(["alice", "bob"]),
        EventType::new(event_type),
        Utc::now(),
        RawValue::from_string(r#"{"order_id":"SO123","total":12.5}"#.into()).unwrap(),
    )
    .with_cursor(Cursor::new(42))
}

#[tokio::test]
async fn answers_map_to_outcomes() {
    let (base, receiver) = receiver().await;
    let modes = ["ok", "flaky", "busy", "bad", "moved", "slow"];
    let channel = WebhookChannel::new(WebhookConfig {
        endpoints: modes
            .iter()
            .map(|mode| endpoint(mode, format!("{base}/hook/{mode}"), &[], &[]))
            .chain([endpoint(
                "refused",
                "http://127.0.0.1:1/hook".into(),
                &[],
                &[],
            )])
            .collect(),
        timeout: Duration::from_millis(300),
    })
    .unwrap();
    let deliver = |destination: &str| {
        let job = job(event("t", "ORDER_COMPLETED"), destination);
        let channel = &channel;
        async move { channel.deliver(&job).await }
    };

    assert_eq!(deliver("ok").await, DeliveryResult::Delivered);
    assert!(
        matches!(deliver("flaky").await, DeliveryResult::Retry { error, after: None } if error.contains("503") && error.contains("warming up"))
    );
    assert_eq!(
        deliver("busy").await,
        DeliveryResult::Retry {
            error: "429 Too Many Requests: slow down".into(),
            after: Some(Duration::from_secs(7)),
        }
    );
    assert_eq!(
        deliver("bad").await,
        DeliveryResult::Failed {
            error: "400 Bad Request: unknown event type".into()
        }
    );
    assert!(
        matches!(deliver("moved").await, DeliveryResult::Failed { error } if error.contains("redirects are not followed"))
    );
    assert!(
        matches!(deliver("slow").await, DeliveryResult::Retry { error, .. } if error == "timed out")
    );
    assert!(
        matches!(deliver("refused").await, DeliveryResult::Retry { error, .. } if error.contains("request failed"))
    );
    assert!(
        matches!(deliver("gone-from-config").await, DeliveryResult::Failed { error } if error.contains("no longer configured"))
    );
    // Nothing reached a redirect's target: only the 302 itself was seen.
    let moved = receiver
        .received
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.endpoint == "moved")
        .count();
    assert_eq!(moved, 1);
}

#[tokio::test]
async fn requests_are_signed_standard_webhooks() {
    let (base, receiver) = receiver().await;
    let channel = WebhookChannel::new(WebhookConfig {
        endpoints: vec![endpoint("ok", format!("{base}/hook/ok"), &[], &[])],
        ..WebhookConfig::default()
    })
    .unwrap();
    let sent = event("acme", "ORDER_COMPLETED");
    let id = sent.id().to_string();
    let mut attempt = job(sent, "ok");
    attempt.attempt = 3;
    assert_eq!(channel.deliver(&attempt).await, DeliveryResult::Delivered);

    let received = receiver.received.lock().unwrap()[0].clone();
    let header = |name: &str| {
        received
            .headers
            .get(name)
            .unwrap()
            .to_str()
            .unwrap()
            .to_owned()
    };
    assert_eq!(header("webhook-id"), id);
    assert_eq!(header("notifykit-attempt"), "3");
    assert_eq!(header("content-type"), "application/json");
    assert!(header("user-agent").starts_with("notifykit/"));
    let timestamp: i64 = header("webhook-timestamp").parse().unwrap();
    assert!((Utc::now().timestamp() - timestamp).abs() < 5);
    assert!(verify(
        SECRET,
        &id,
        timestamp,
        &received.body,
        &header("webhook-signature")
    ));
    assert!(!verify(
        SECRET,
        &id,
        timestamp,
        b"{\"tampered\":true}",
        &header("webhook-signature")
    ));

    let body: Value = serde_json::from_slice(&received.body).unwrap();
    assert_eq!(
        body,
        json!({
            "id": id,
            "cursor": "42",
            "tenant_id": "acme",
            "target": { "type": "users", "ids": ["alice", "bob"] },
            "type": "ORDER_COMPLETED",
            "created_at": body["created_at"],
            "payload": { "order_id": "SO123", "total": 12.5 },
        })
    );
}

#[tokio::test]
async fn subscriptions_receive_matching_durable_notifications_through_the_engine() {
    let (base, receiver) = receiver().await;
    let webhooks = WebhookChannel::new(WebhookConfig {
        endpoints: vec![
            endpoint("ok", format!("{base}/hook/ok"), &["t"], &["ORDER_*"]),
            endpoint(
                "flaky",
                format!("{base}/hook/flaky"),
                &[],
                &["ORDER_COMPLETED"],
            ),
        ],
        ..WebhookConfig::default()
    })
    .unwrap();
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(MemoryStore::default())
        .channel(webhooks)
        .delivery_config(DeliveryConfig {
            retry_base: Duration::from_millis(50),
            poll_interval: Duration::from_millis(20),
            ..DeliveryConfig::default()
        })
        .build()
        .await
        .unwrap();
    let send = |tenant: &str, event_type: &str, durable: bool| {
        let builder = Notification::builder()
            .tenant(tenant)
            .target(Target::user("alice"))
            .event_type(event_type)
            .payload(json!({ "n": 1 }));
        let notification = if durable { builder.durable() } else { builder }
            .build()
            .unwrap();
        let notify = notify.clone();
        async move { notify.send(notification).await.unwrap() }
    };
    let completed = send("t", "ORDER_COMPLETED", true).await;
    send("t", "ORDER_SHIPPED", true).await; // "ok" only
    send("other", "ORDER_COMPLETED", true).await; // "flaky" only
    send("t", "CHAT_MESSAGE", true).await; // nobody
    send("t", "ORDER_COMPLETED", false).await; // ephemeral: nobody

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let report = loop {
        let report = notify
            .delivery_report(&TenantId::new("t"), completed.id)
            .await
            .unwrap()
            .unwrap();
        if report.deliveries.len() == 2
            && report
                .deliveries
                .iter()
                .all(|d| d.state == DeliveryState::Delivered)
        {
            break report;
        }
        assert!(tokio::time::Instant::now() < deadline, "{report:#?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let attempts: HashMap<_, _> = report
        .deliveries
        .iter()
        .map(|d| (d.destination.as_str(), d.attempts))
        .collect();
    assert_eq!(attempts, HashMap::from([("ok", 1), ("flaky", 2)]));

    tokio::time::sleep(Duration::from_millis(300)).await;
    let received = receiver.received.lock().unwrap().clone();
    let per_endpoint = |name: &str| received.iter().filter(|r| r.endpoint == name).count();
    assert_eq!(
        per_endpoint("ok"),
        2,
        "ORDER_COMPLETED and ORDER_SHIPPED of tenant t"
    );
    assert_eq!(
        per_endpoint("flaky"),
        4,
        "ORDER_COMPLETED of t and of other, each refused once then retried"
    );
    let flaky_for_completed: Vec<_> = received
        .iter()
        .filter(|r| {
            r.endpoint == "flaky" && r.headers["webhook-id"] == completed.id.to_string().as_str()
        })
        .map(|r| r.headers["notifykit-attempt"].to_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        flaky_for_completed,
        ["1", "2"],
        "the same webhook-id on the retry"
    );
}
