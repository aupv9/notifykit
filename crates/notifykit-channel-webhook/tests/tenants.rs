//! Tenants' own webhook endpoints, end to end: managed through
//! `WebhookAdmin`, delivered by the engine, verified by a real receiver.

#![expect(
    clippy::unwrap_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{Router, body::Bytes, extract::State, http::HeaderMap, routing::post};
use chrono::Utc;
use notifykit_broker_memory::MemoryBroker;
use notifykit_channel_webhook::{WebhookChannel, WebhookConfig, verify};
use notifykit_core::{
    Channel, DeliveryConfig, DeliveryJob, DeliveryResult, DeliveryState, NotificationStore,
    NotifyKit,
    webhooks::{NewWebhookEndpoint, WebhookAdmin, WebhookEndpointUpdate, WebhookPolicy},
};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::{Notification, NotificationId, Target, TenantId};
use serde_json::json;

#[derive(Clone, Debug)]
struct Received {
    path: String,
    headers: HeaderMap,
    body: Bytes,
}

type Inbox = Arc<Mutex<Vec<Received>>>;

async fn receiver() -> (String, Inbox) {
    let inbox = Inbox::default();
    let app = Router::new()
        .route(
            "/{name}",
            post(
                |State(inbox): State<Inbox>,
                 axum::extract::Path(name): axum::extract::Path<String>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    inbox.lock().unwrap().push(Received {
                        path: name,
                        headers,
                        body,
                    });
                },
            ),
        )
        .with_state(inbox.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    (format!("http://{addr}"), inbox)
}

/// Local receivers need a permissive policy; production refuses them.
fn local() -> WebhookPolicy {
    WebhookPolicy {
        allow_http: true,
        allow_private_networks: true,
        max_per_tenant: 3,
    }
}

struct Setup {
    notify: NotifyKit,
    admin: WebhookAdmin,
    channel: Arc<WebhookChannel>,
}

async fn setup(policy: WebhookPolicy) -> Setup {
    let store = MemoryStore::default();
    let endpoints = store.webhook_endpoints().unwrap();
    let channel = WebhookChannel::new(WebhookConfig::default())
        .unwrap()
        .with_tenant_endpoints(Arc::clone(&endpoints), policy.clone())
        .unwrap();
    // A second channel over the same store, to call `deliver` directly.
    let probe = WebhookChannel::new(WebhookConfig::default())
        .unwrap()
        .with_tenant_endpoints(Arc::clone(&endpoints), policy.clone())
        .unwrap();
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(store)
        .channel(channel)
        .delivery_config(DeliveryConfig {
            poll_interval: Duration::from_millis(20),
            retry_base: Duration::from_millis(50),
            ..DeliveryConfig::default()
        })
        .build()
        .await
        .unwrap();
    Setup {
        notify,
        admin: WebhookAdmin::new(endpoints, policy),
        channel: Arc::new(probe),
    }
}

fn durable(tenant: &str, event_type: &str, n: u32) -> Notification {
    Notification::builder()
        .tenant(tenant)
        .target(Target::user("alice"))
        .event_type(event_type)
        .durable()
        .payload(json!({ "n": n }))
        .build()
        .unwrap()
}

async fn settled(
    notify: &NotifyKit,
    tenant: &str,
    id: NotificationId,
) -> Vec<(String, DeliveryState, Option<String>)> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let report = notify
            .delivery_report(&TenantId::new(tenant), id)
            .await
            .unwrap()
            .unwrap();
        if !report.dispatching
            && report
                .deliveries
                .iter()
                .all(|d| d.state != DeliveryState::Pending)
        {
            return report
                .deliveries
                .into_iter()
                .map(|d| (d.destination, d.state, d.last_error))
                .collect();
        }
        assert!(tokio::time::Instant::now() < deadline, "{report:#?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn new_endpoint(url: String, event_types: &[&str]) -> NewWebhookEndpoint {
    NewWebhookEndpoint {
        url,
        description: "orders".into(),
        event_types: event_types.iter().map(|s| (*s).to_owned()).collect(),
        enabled: true,
    }
}

#[tokio::test]
async fn each_tenant_gets_its_own_matching_notifications_signed_with_its_secret() {
    let (base, inbox) = receiver().await;
    let Setup { notify, admin, .. } = setup(local()).await;
    let acme = TenantId::new("acme");
    let mine = admin
        .create(&acme, new_endpoint(format!("{base}/acme"), &["ORDER_*"]))
        .await
        .unwrap();
    let theirs = admin
        .create(
            &TenantId::new("other"),
            new_endpoint(format!("{base}/other"), &[]),
        )
        .await
        .unwrap();
    assert!(mine.id.starts_with("wh_") && mine.secret.starts_with("whsec_"));
    assert_ne!(mine.secret, theirs.secret);

    let order = notify
        .send(durable("acme", "ORDER_COMPLETED", 1))
        .await
        .unwrap();
    let chat = notify
        .send(durable("acme", "CHAT_MESSAGE", 2))
        .await
        .unwrap();
    assert_eq!(
        settled(&notify, "acme", order.id).await,
        [(mine.id.clone(), DeliveryState::Delivered, None)]
    );
    assert!(
        settled(&notify, "acme", chat.id).await.is_empty(),
        "not subscribed"
    );

    let received = inbox.lock().unwrap().clone();
    assert_eq!(
        received.len(),
        1,
        "nothing reached the other tenant: {received:?}"
    );
    let hook = &received[0];
    assert_eq!(hook.path, "acme");
    let header = |name: &str| hook.headers[name].to_str().unwrap().to_owned();
    let timestamp: i64 = header("webhook-timestamp").parse().unwrap();
    assert!(verify(
        &mine.secret,
        &order.id.to_string(),
        timestamp,
        &hook.body,
        &header("webhook-signature")
    ));
    assert!(!verify(
        &theirs.secret,
        &order.id.to_string(),
        timestamp,
        &hook.body,
        &header("webhook-signature")
    ));
}

#[tokio::test]
async fn rotation_signs_with_both_secrets_until_the_old_one_expires() {
    let (base, inbox) = receiver().await;
    let Setup { notify, admin, .. } = setup(local()).await;
    let acme = TenantId::new("acme");
    let created = admin
        .create(&acme, new_endpoint(format!("{base}/acme"), &[]))
        .await
        .unwrap();
    let rotated = admin
        .rotate_secret(&acme, &created.id, Duration::from_secs(3600))
        .await
        .unwrap()
        .unwrap();
    assert_ne!(rotated.secret, created.secret);

    let first = notify
        .send(durable("acme", "ORDER_COMPLETED", 1))
        .await
        .unwrap();
    settled(&notify, "acme", first.id).await;
    // Both old and new verify during the grace period.
    let hook = inbox.lock().unwrap()[0].clone();
    let header = |hook: &Received, name: &str| hook.headers[name].to_str().unwrap().to_owned();
    let timestamp: i64 = header(&hook, "webhook-timestamp").parse().unwrap();
    let signatures = header(&hook, "webhook-signature");
    assert_eq!(signatures.split(' ').count(), 2);
    for secret in [&created.secret, &rotated.secret] {
        assert!(verify(
            secret,
            &first.id.to_string(),
            timestamp,
            &hook.body,
            &signatures
        ));
    }

    // No grace: only the new secret signs.
    let again = admin
        .rotate_secret(&acme, &created.id, Duration::ZERO)
        .await
        .unwrap()
        .unwrap();
    let second = notify
        .send(durable("acme", "ORDER_COMPLETED", 2))
        .await
        .unwrap();
    settled(&notify, "acme", second.id).await;
    let hook = inbox.lock().unwrap()[1].clone();
    let signatures = header(&hook, "webhook-signature");
    assert_eq!(signatures.split(' ').count(), 1);
    let timestamp: i64 = header(&hook, "webhook-timestamp").parse().unwrap();
    assert!(verify(
        &again.secret,
        &second.id.to_string(),
        timestamp,
        &hook.body,
        &signatures
    ));
    assert!(!verify(
        &rotated.secret,
        &second.id.to_string(),
        timestamp,
        &hook.body,
        &signatures
    ));
}

#[tokio::test]
async fn disabled_deleted_and_disallowed_endpoints_get_nothing() {
    let (base, inbox) = receiver().await;
    let Setup {
        notify,
        admin,
        channel,
    } = setup(local()).await;
    let acme = TenantId::new("acme");
    let endpoint = admin
        .create(&acme, new_endpoint(format!("{base}/acme"), &[]))
        .await
        .unwrap();

    admin
        .update(
            &acme,
            &endpoint.id,
            WebhookEndpointUpdate {
                enabled: Some(false),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    let while_disabled = notify.send(durable("acme", "X", 1)).await.unwrap();
    assert!(settled(&notify, "acme", while_disabled.id).await.is_empty());

    // A delivery already queued when its endpoint goes away fails, without a call.
    let job = |destination: &str| DeliveryJob {
        id: 1,
        channel: "webhook".into(),
        destination: destination.into(),
        recipient: None,
        attempt: 1,
        due_at: Utc::now(),
        event: Arc::new(
            notifykit_types::NotificationEvent::new(
                NotificationId::new(),
                acme.clone(),
                Target::broadcast(),
                notifykit_types::EventType::new("X"),
                Utc::now(),
                serde_json::value::RawValue::from_string("{}".into()).unwrap(),
            )
            .with_cursor(notifykit_types::Cursor::new(1)),
        ),
    };
    assert_eq!(
        channel.deliver(&job(&endpoint.id)).await,
        DeliveryResult::Failed {
            error: "the endpoint is disabled".into()
        }
    );
    assert!(admin.delete(&acme, &endpoint.id).await.unwrap());
    assert_eq!(
        channel.deliver(&job(&endpoint.id)).await,
        DeliveryResult::Failed {
            error: "the endpoint was deleted".into()
        }
    );
    // Another tenant's id is as good as unknown.
    let foreign = admin
        .create(
            &TenantId::new("other"),
            new_endpoint(format!("{base}/other"), &[]),
        )
        .await
        .unwrap();
    assert_eq!(
        channel.deliver(&job(&foreign.id)).await,
        DeliveryResult::Failed {
            error: "the endpoint was deleted".into()
        }
    );
    assert!(inbox.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_policy_guards_creation_updates_and_sending() {
    let strict = WebhookPolicy {
        max_per_tenant: 2,
        ..WebhookPolicy::default()
    };
    let Setup { admin, .. } = setup(strict.clone()).await;
    let acme = TenantId::new("acme");
    for refused in [
        "http://hooks.example.com/",
        "https://127.0.0.1/",
        "https://169.254.169.254/latest",
        "https://localhost/x",
    ] {
        assert!(
            admin
                .create(&acme, new_endpoint(refused.into(), &[]))
                .await
                .is_err(),
            "{refused}"
        );
    }
    assert!(
        admin
            .create(
                &acme,
                new_endpoint("https://hooks.example.com/a".into(), &["*"])
            )
            .await
            .is_err()
    );
    let ok = admin
        .create(
            &acme,
            new_endpoint("https://hooks.example.com/a".into(), &[]),
        )
        .await
        .unwrap();
    admin
        .create(
            &acme,
            new_endpoint("https://hooks.example.com/b".into(), &[]),
        )
        .await
        .unwrap();
    assert!(matches!(
        admin
            .create(
                &acme,
                new_endpoint("https://hooks.example.com/c".into(), &[])
            )
            .await,
        Err(notifykit_core::webhooks::WebhookAdminError::TooMany { max: 2 })
    ));
    assert!(
        admin
            .create(
                &TenantId::new("other"),
                new_endpoint("https://hooks.example.com/c".into(), &[])
            )
            .await
            .is_ok(),
        "the limit is per tenant"
    );
    // Updates are checked like creations.
    let moved = admin
        .update(
            &acme,
            &ok.id,
            WebhookEndpointUpdate {
                url: Some("https://10.0.0.5/".into()),
                ..Default::default()
            },
        )
        .await;
    assert!(moved.is_err());
    assert_eq!(
        admin.get(&acme, &ok.id).await.unwrap().unwrap().url,
        "https://hooks.example.com/a"
    );

    // An endpoint stored with a URL the current policy refuses (the policy
    // tightened since) fails at send time, without a connection.
    let (base, inbox) = receiver().await;
    let lenient = setup(local()).await;
    let stored = lenient
        .admin
        .create(&acme, new_endpoint(format!("{base}/x"), &[]))
        .await
        .unwrap();
    let guarded = WebhookChannel::new(WebhookConfig::default())
        .unwrap()
        .with_tenant_endpoints(Arc::clone(lenient.admin.store()), strict)
        .unwrap();
    let job = DeliveryJob {
        id: 1,
        channel: "webhook".into(),
        destination: stored.id.clone(),
        recipient: None,
        attempt: 1,
        due_at: Utc::now(),
        event: Arc::new(
            notifykit_types::NotificationEvent::new(
                NotificationId::new(),
                acme.clone(),
                Target::broadcast(),
                notifykit_types::EventType::new("X"),
                Utc::now(),
                serde_json::value::RawValue::from_string("{}".into()).unwrap(),
            )
            .with_cursor(notifykit_types::Cursor::new(1)),
        ),
    };
    assert!(
        matches!(guarded.deliver(&job).await, DeliveryResult::Failed { error } if error.contains("isn't allowed"))
    );
    assert!(inbox.lock().unwrap().is_empty());
}
