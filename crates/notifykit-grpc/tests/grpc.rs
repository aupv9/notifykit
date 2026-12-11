//! The gRPC service over a real socket, against an in-memory engine.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::time::Duration;

use chrono::Utc;
use notifykit_axum::{
    AuthError, Authenticator, Identity, InsecureDevAuthenticator, PublishAuthorizer,
};
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::{EngineConfig, NotifyKit, TenantLimits, async_trait};
use notifykit_grpc::proto::{
    Broadcast, DeliveryMode, PublishRequest, SubscribeRequest, SubscribeResponse, Target,
    notifications_client::NotificationsClient, subscribe_response::Frame, target::Kind,
};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::{Recipient, TenantId, TenantScope};
use tokio::time::timeout;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Code, Request, Streaming,
    codegen::http::request::Parts,
    transport::{Channel, Server},
};

const WAIT: Duration = Duration::from_secs(5);

async fn engine() -> NotifyKit {
    NotifyKit::builder()
        .broker(MemoryBroker::new(1024))
        .storage(MemoryStore::new(10_000))
        .build()
        .await
        .unwrap()
}

async fn serve(
    notify: &NotifyKit,
    users: impl Authenticator,
    publishers: impl PublishAuthorizer,
) -> NotificationsClient<Channel> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let service = notifykit_grpc::service(notify.clone(), users, publishers);
    tokio::spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    NotificationsClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
}

/// Dev-mode credentials: the identity headers, sent as metadata.
fn as_user<T>(message: T, tenant: &str, user: &str) -> Request<T> {
    let mut request = Request::new(message);
    let metadata = request.metadata_mut();
    metadata.insert("x-notifykit-tenant", tenant.parse().unwrap());
    metadata.insert("x-notifykit-user", user.parse().unwrap());
    request
}

fn to_user(user: &str, mode: DeliveryMode, payload: &str) -> PublishRequest {
    PublishRequest {
        tenant_id: "t".into(),
        target: Some(Target {
            kind: Some(Kind::User(user.into())),
        }),
        event_type: "ORDER_COMPLETED".into(),
        delivery_mode: mode.into(),
        idempotency_key: None,
        payload_json: payload.into(),
        channels: None,
    }
}

async fn subscribe(
    client: &mut NotificationsClient<Channel>,
    user: &str,
    after_cursor: Option<u64>,
) -> Streaming<SubscribeResponse> {
    client
        .subscribe(as_user(SubscribeRequest { after_cursor }, "t", user))
        .await
        .unwrap()
        .into_inner()
}

async fn next_frame(stream: &mut Streaming<SubscribeResponse>) -> Frame {
    timeout(WAIT, stream.message())
        .await
        .expect("timed out waiting for a frame")
        .expect("stream failed")
        .expect("stream ended")
        .frame
        .expect("empty frame")
}

#[tokio::test]
async fn publish_subscribe_and_resume_without_gaps() {
    let notify = engine().await;
    let mut client = serve(&notify, InsecureDevAuthenticator, InsecureDevAuthenticator).await;

    let mut alice = subscribe(&mut client, "alice", None).await;
    // The in-memory store's cursors start at the wall clock, not at 1.
    let Frame::Opened(opened) = next_frame(&mut alice).await else {
        panic!("the first frame is Opened");
    };
    let base = opened.position;

    // Payloads are passed through byte for byte, spacing included.
    let payload = r#"{"order_id": "SO1",   "total": 1.50}"#;
    let receipt = client
        .publish(to_user("alice", DeliveryMode::Durable, payload))
        .await
        .unwrap()
        .into_inner();
    assert_eq!((receipt.cursor, receipt.duplicate), (Some(base + 1), false));
    let Frame::Notification(durable) = next_frame(&mut alice).await else {
        panic!("expected a notification");
    };
    assert_eq!(durable.id, receipt.id);
    assert_eq!(durable.cursor, Some(base + 1));
    assert_eq!(durable.event_type, "ORDER_COMPLETED");
    assert_eq!(durable.payload_json, payload);
    let created = durable.created_at.unwrap();
    assert!((Utc::now().timestamp() - created.seconds).abs() < 60);

    client
        .publish(to_user("alice", DeliveryMode::Unspecified, "{}"))
        .await
        .unwrap();
    let Frame::Notification(ephemeral) = next_frame(&mut alice).await else {
        panic!("expected a notification");
    };
    assert_eq!(ephemeral.cursor, None, "ephemeral is the default");

    // A retry with the same key is acknowledged, not delivered again.
    let keyed = PublishRequest {
        idempotency_key: Some("order-SO2".into()),
        ..to_user("alice", DeliveryMode::Durable, r#"{"n":2}"#)
    };
    let first = client.publish(keyed.clone()).await.unwrap().into_inner();
    let retry = client.publish(keyed).await.unwrap().into_inner();
    assert_eq!((retry.id, retry.duplicate), (first.id, true));
    assert!(
        matches!(next_frame(&mut alice).await, Frame::Notification(n) if n.cursor == Some(base + 2))
    );

    // Disconnected while #3 is published; resuming after #2 replays it.
    drop(alice);
    client
        .publish(to_user("alice", DeliveryMode::Durable, r#"{"n":3}"#))
        .await
        .unwrap();
    let mut alice = subscribe(&mut client, "alice", Some(base + 2)).await;
    assert!(matches!(next_frame(&mut alice).await, Frame::Opened(o) if o.position == base + 2));
    assert!(
        matches!(next_frame(&mut alice).await, Frame::Notification(n) if n.cursor == Some(base + 3))
    );
}

#[tokio::test]
async fn broadcasts_reach_every_subscriber_of_the_tenant_only() {
    let notify = engine().await;
    let mut client = serve(&notify, InsecureDevAuthenticator, InsecureDevAuthenticator).await;
    let mut alice = subscribe(&mut client, "alice", None).await;
    let mut bob = subscribe(&mut client, "bob", None).await;
    let mut other_tenant = client
        .subscribe(as_user(SubscribeRequest::default(), "other", "alice"))
        .await
        .unwrap()
        .into_inner();
    for stream in [&mut alice, &mut bob, &mut other_tenant] {
        assert!(matches!(next_frame(stream).await, Frame::Opened(_)));
    }

    client
        .publish(PublishRequest {
            target: Some(Target {
                kind: Some(Kind::Broadcast(Broadcast {})),
            }),
            ..to_user("-", DeliveryMode::Ephemeral, r#"{"news":1}"#)
        })
        .await
        .unwrap();
    for stream in [&mut alice, &mut bob] {
        assert!(
            matches!(next_frame(stream).await, Frame::Notification(n) if n.payload_json == r#"{"news":1}"#)
        );
    }
    assert!(
        timeout(Duration::from_millis(300), other_tenant.message())
            .await
            .is_err(),
        "another tenant's user receives nothing"
    );
}

/// Publishes for one tenant only, as a service token would.
struct OnlyTenant(&'static str);

#[async_trait]
impl PublishAuthorizer for OnlyTenant {
    async fn authorize(&self, _request: &Parts) -> Result<TenantScope, AuthError> {
        Ok(TenantScope::Only(TenantId::new(self.0)))
    }
}

/// Accepts `authorization: Bearer <user>`; the credentials last 300 ms.
struct ShortLived;

#[async_trait]
impl Authenticator for ShortLived {
    async fn authenticate(&self, request: &Parts) -> Result<Identity, AuthError> {
        let user = request
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or(AuthError::Missing)?;
        Ok(Identity {
            recipient: Recipient::new("t", user),
            expires_at: Some(Utc::now() + chrono::Duration::milliseconds(300)),
        })
    }
}

#[tokio::test]
async fn errors_map_to_grpc_codes() {
    let notify = engine().await;
    let mut client = serve(&notify, ShortLived, OnlyTenant("t")).await;

    let unauthenticated = client
        .subscribe(SubscribeRequest::default())
        .await
        .unwrap_err();
    assert_eq!(unauthenticated.code(), Code::Unauthenticated);

    let other_tenant = PublishRequest {
        tenant_id: "other".into(),
        ..to_user("alice", DeliveryMode::Durable, "{}")
    };
    let denied = client.publish(other_tenant).await.unwrap_err();
    assert_eq!(denied.code(), Code::PermissionDenied);
    assert!(denied.message().contains("other"));

    let not_json = client
        .publish(to_user("alice", DeliveryMode::Durable, "{oops"))
        .await
        .unwrap_err();
    assert_eq!(not_json.code(), Code::InvalidArgument);
    let no_target = client
        .publish(PublishRequest {
            target: None,
            ..to_user("alice", DeliveryMode::Durable, "{}")
        })
        .await
        .unwrap_err();
    assert_eq!(no_target.code(), Code::InvalidArgument);
    let bad_user = client
        .publish(to_user("has:colon", DeliveryMode::Durable, "{}"))
        .await
        .unwrap_err();
    assert_eq!(bad_user.code(), Code::InvalidArgument);
}

/// Over its limits a tenant gets RESOURCE_EXHAUSTED; a refused publish
/// says when to retry in `retry-after` (seconds), like HTTP.
#[tokio::test]
async fn tenant_limits_answer_resource_exhausted() {
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::new(1024))
        .storage(MemoryStore::new(10_000))
        .config(EngineConfig {
            limits: TenantLimits {
                publish_per_sec: 1,
                publish_burst: 1,
                connections: 1,
                ..TenantLimits::default()
            },
            ..EngineConfig::default()
        })
        .build()
        .await
        .unwrap();
    let mut client = serve(&notify, InsecureDevAuthenticator, InsecureDevAuthenticator).await;

    client
        .publish(to_user("alice", DeliveryMode::Durable, "{}"))
        .await
        .unwrap();
    let limited = client
        .publish(to_user("alice", DeliveryMode::Durable, "{}"))
        .await
        .unwrap_err();
    assert_eq!(limited.code(), Code::ResourceExhausted);
    assert_eq!(limited.metadata().get("retry-after").unwrap(), "1");

    let mut first = subscribe(&mut client, "alice", None).await;
    assert!(matches!(next_frame(&mut first).await, Frame::Opened(_)));
    let refused = client
        .subscribe(as_user(SubscribeRequest::default(), "t", "bob"))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert!(
        refused.message().contains("1 live connections"),
        "{}",
        refused.message()
    );
}

#[tokio::test]
async fn a_subscription_ends_with_reauthenticate_when_its_credentials_expire() {
    let notify = engine().await;
    let mut client = serve(&notify, ShortLived, InsecureDevAuthenticator).await;
    let mut request = Request::new(SubscribeRequest::default());
    request
        .metadata_mut()
        .insert("authorization", "Bearer alice".parse().unwrap());
    let mut alice = client.subscribe(request).await.unwrap().into_inner();

    assert!(matches!(next_frame(&mut alice).await, Frame::Opened(_)));
    assert!(
        matches!(next_frame(&mut alice).await, Frame::Reauthenticate(r) if r.reason == "token_expired")
    );
    let end = timeout(WAIT, alice.message()).await.unwrap();
    assert!(matches!(end, Ok(None)), "then the stream ends: {end:?}");
}

#[tokio::test]
async fn shutdown_ends_streams_with_unavailable_and_a_resume_cursor() {
    let notify = engine().await;
    let mut client = serve(&notify, InsecureDevAuthenticator, InsecureDevAuthenticator).await;
    let mut alice = subscribe(&mut client, "alice", None).await;
    assert!(matches!(next_frame(&mut alice).await, Frame::Opened(_)));
    let receipt = client
        .publish(to_user("alice", DeliveryMode::Durable, "{}"))
        .await
        .unwrap()
        .into_inner();
    assert!(matches!(
        next_frame(&mut alice).await,
        Frame::Notification(_)
    ));

    notify.shutdown().await;
    let status = timeout(WAIT, alice.message())
        .await
        .unwrap()
        .expect_err("ends with a status");
    assert_eq!(status.code(), Code::Unavailable);
    // The whole cursor: "= 1" must not pass for "= 17…".
    let resume = format!("after_cursor = {}", receipt.cursor.unwrap());
    assert!(status.message().ends_with(&resume), "{}", status.message());
}

/// Split roles: an API node doesn't hold subscriptions, a gateway doesn't
/// accept notifications.
#[tokio::test]
async fn each_role_serves_its_own_calls_only() {
    let notify = engine().await;
    let serve_as = |publish: bool, subscribe: bool| {
        let notify = notify.clone();
        async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let service = notifykit_grpc::service_with_config(
                notify,
                InsecureDevAuthenticator,
                InsecureDevAuthenticator,
                notifykit_grpc::GrpcConfig {
                    publish,
                    subscribe,
                    ..notifykit_grpc::GrpcConfig::default()
                },
            );
            tokio::spawn(
                Server::builder()
                    .add_service(service)
                    .serve_with_incoming(TcpListenerStream::new(listener)),
            );
            NotificationsClient::connect(format!("http://{addr}"))
                .await
                .unwrap()
        }
    };

    let mut api = serve_as(true, false).await;
    let receipt = api
        .publish(as_user(
            to_user("alice", DeliveryMode::Durable, "{}"),
            "t",
            "svc",
        ))
        .await;
    assert!(receipt.is_ok());
    let refused = api
        .subscribe(as_user(
            SubscribeRequest { after_cursor: None },
            "t",
            "alice",
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unimplemented);

    let mut gateway = serve_as(false, true).await;
    let mut stream = subscribe(&mut gateway, "alice", None).await;
    assert!(matches!(next_frame(&mut stream).await, Frame::Opened(_)));
    let refused = gateway
        .publish(as_user(
            to_user("alice", DeliveryMode::Durable, "{}"),
            "t",
            "svc",
        ))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unimplemented);
}

/// A cursor the store never issued (after a restore from a backup) is
/// refused, so the client resubscribes without it and reloads the inbox.
#[tokio::test]
async fn a_cursor_ahead_of_the_store_is_refused() {
    let notify = engine().await;
    let mut client = serve(&notify, InsecureDevAuthenticator, InsecureDevAuthenticator).await;
    let ahead = client
        .subscribe(as_user(
            SubscribeRequest {
                after_cursor: Some(u64::MAX),
            },
            "t",
            "alice",
        ))
        .await
        .unwrap_err();
    assert_eq!(ahead.code(), Code::InvalidArgument);
    assert!(
        ahead.message().contains("reload the inbox"),
        "{}",
        ahead.message()
    );
    let mut fresh = subscribe(&mut client, "alice", None).await;
    assert!(matches!(next_frame(&mut fresh).await, Frame::Opened(_)));
}
