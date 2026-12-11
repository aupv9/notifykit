//! `GET /ws` over a real socket, against an in-memory engine.

#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::time::Duration;

use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use notifykit_axum::{
    AuthError, Authenticator, CLOSE_RECONNECT, CLOSE_TOKEN_EXPIRED, Identity,
    InsecureDevAuthenticator, StreamConfig, websocket_router, websocket_router_with_config,
};
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::{EngineConfig, NotifyKit, TenantLimits, async_trait};
use notifykit_storage_memory::MemoryStore;
use notifykit_types::{Notification, Recipient, Target};
use serde_json::{Value, json};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{
        self, Message, client::IntoClientRequest, http::HeaderValue,
        protocol::frame::coding::CloseCode,
    },
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

const WAIT: Duration = Duration::from_secs(5);

async fn engine() -> NotifyKit {
    NotifyKit::builder()
        .broker(MemoryBroker::new(1024))
        .storage(MemoryStore::new(10_000))
        .build()
        .await
        .unwrap()
}

/// Serves `/ws` and returns its base URL.
async fn serve(notify: &NotifyKit, auth: impl Authenticator) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = websocket_router(notify.clone(), auth);
    tokio::spawn(async move { axum::serve(listener, app).await });
    format!("ws://{addr}/ws")
}

async fn connect(url: &str) -> Socket {
    connect_async(url).await.expect("handshake").0
}

async fn next_json(socket: &mut Socket) -> Value {
    loop {
        let message = timeout(WAIT, socket.next())
            .await
            .expect("timed out waiting for a frame")
            .expect("socket ended")
            .expect("socket failed");
        match message {
            Message::Text(text) => return serde_json::from_str(&text).unwrap(),
            Message::Ping(_) | Message::Pong(_) => {}
            other => panic!("expected a text frame, got {other:?}"),
        }
    }
}

/// The close frame the server ends with.
async fn close_frame(socket: &mut Socket) -> (u16, String) {
    loop {
        match timeout(WAIT, socket.next()).await.expect("timed out") {
            Some(Ok(Message::Close(Some(frame)))) => {
                return (u16::from(frame.code), frame.reason.to_string());
            }
            Some(Ok(Message::Text(text))) => panic!("expected the close, got {text}"),
            Some(Ok(_)) => {}
            other => panic!("expected a close frame, got {other:?}"),
        }
    }
}

async fn send_json(socket: &mut Socket, frame: Value) {
    socket
        .send(Message::Text(frame.to_string().into()))
        .await
        .unwrap();
}

fn durable(user: &str, n: u32) -> Notification {
    Notification::builder()
        .tenant("t")
        .target(Target::user(user))
        .event_type("ORDER_COMPLETED")
        .durable()
        .payload(json!({ "n": n }))
        .build()
        .unwrap()
}

fn cursor(frame: &Value) -> u64 {
    frame["data"]["cursor"].as_str().unwrap().parse().unwrap()
}

#[tokio::test]
async fn hello_then_notifications_in_the_sse_data_shape_and_resume() {
    let notify = engine().await;
    let url = serve(&notify, InsecureDevAuthenticator).await;
    let mut alice = connect(&format!("{url}?tenant=t&user=alice")).await;

    let hello = next_json(&mut alice).await;
    assert_eq!(hello["op"], "hello");
    let base: u64 = hello["position"].as_str().unwrap().parse().unwrap();

    let receipt = notify.send(durable("alice", 1)).await.unwrap();
    let frame = next_json(&mut alice).await;
    assert_eq!(frame["op"], "notification");
    assert_eq!(frame["data"]["id"], receipt.id.to_string());
    assert_eq!(frame["data"]["type"], "ORDER_COMPLETED");
    assert_eq!(frame["data"]["payload"], json!({ "n": 1 }));
    assert_eq!(cursor(&frame), base + 1);
    assert!(
        frame["data"].get("tenant").is_none(),
        "never sent to clients"
    );

    // Missed while disconnected, replayed after the last cursor received.
    drop(alice);
    notify.send(durable("alice", 2)).await.unwrap();
    let mut alice = connect(&format!(
        "{url}?tenant=t&user=alice&last_event_id={}",
        base + 1
    ))
    .await;
    assert_eq!(
        next_json(&mut alice).await["position"],
        (base + 1).to_string()
    );
    let replayed = next_json(&mut alice).await;
    assert_eq!(
        (cursor(&replayed), &replayed["data"]["payload"]["n"]),
        (base + 2, &json!(2))
    );
}

#[tokio::test]
async fn refusals_happen_before_the_upgrade_as_http_errors() {
    let notify = engine().await;
    let url = serve(&notify, InsecureDevAuthenticator).await;
    let status = |result: Result<_, tungstenite::Error>| match result {
        Err(tungstenite::Error::Http(response)) => response.status().as_u16(),
        Err(other) => panic!("expected an HTTP error, got {other}"),
        Ok(_) => panic!("expected the handshake to fail"),
    };
    assert_eq!(status(connect_async(&url).await), 401, "no credentials");
    assert_eq!(
        status(connect_async(format!("{url}?tenant=t&user=alice&last_event_id=nope")).await),
        400
    );
    // Well formed, but ahead of anything this store issued.
    let ahead = format!("{url}?tenant=t&user=alice&last_event_id={}", u64::MAX);
    assert_eq!(status(connect_async(ahead).await), 400);
}

/// The tenant's connection limit is checked before the upgrade too, and a
/// closed socket frees its place.
#[tokio::test]
async fn a_tenant_at_its_connection_limit_gets_429() {
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::new(1024))
        .storage(MemoryStore::new(10_000))
        .config(EngineConfig {
            limits: TenantLimits {
                connections: 1,
                ..TenantLimits::default()
            },
            ..EngineConfig::default()
        })
        .build()
        .await
        .unwrap();
    let url = serve(&notify, InsecureDevAuthenticator).await;
    let alice = format!("{url}?tenant=t&user=alice");

    let mut first = connect(&alice).await;
    assert_eq!(next_json(&mut first).await["op"], "hello");
    match connect_async(format!("{url}?tenant=t&user=bob")).await {
        Err(tungstenite::Error::Http(response)) => {
            assert_eq!(response.status().as_u16(), 429);
            assert_eq!(response.headers()["retry-after"], "5");
        }
        Err(other) => panic!("expected an HTTP error, got {other}"),
        Ok(_) => panic!("expected the handshake to fail"),
    }
    let _other_tenant = connect(&format!("{url}?tenant=u&user=alice")).await;

    first.close(None).await.unwrap();
    drop(first);
    timeout(WAIT, async {
        loop {
            if connect_async(&alice).await.is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the closed socket's place is free again");
}

/// Cookies ride along on cross-site WebSocket handshakes and CORS doesn't
/// apply, so a page from another origin must not get a socket.
#[tokio::test]
async fn browsers_from_other_origins_are_refused_unless_listed() {
    let notify = engine().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = StreamConfig {
        allowed_origins: vec!["https://app.example.com".into()],
        ..StreamConfig::default()
    };
    let app = websocket_router_with_config(notify.clone(), InsecureDevAuthenticator, config);
    tokio::spawn(async move { axum::serve(listener, app).await });
    let url = format!("ws://{addr}/ws?tenant=t&user=alice");

    let open = |origin: Option<String>| {
        let mut request = url.as_str().into_client_request().unwrap();
        if let Some(origin) = origin {
            request
                .headers_mut()
                .insert("origin", HeaderValue::from_str(&origin).unwrap());
        }
        async move {
            match connect_async(request).await {
                Ok(_) => 101,
                Err(tungstenite::Error::Http(response)) => response.status().as_u16(),
                Err(other) => panic!("unexpected failure: {other}"),
            }
        }
    };
    assert_eq!(open(None).await, 101, "non-browser clients send no Origin");
    assert_eq!(
        open(Some(format!("http://{addr}"))).await,
        101,
        "same origin"
    );
    assert_eq!(
        open(Some("https://app.example.com".into())).await,
        101,
        "listed"
    );
    assert_eq!(open(Some("https://evil.example".into())).await, 403);
    assert_eq!(open(Some(format!("http://{addr}.evil.example"))).await, 403);
    assert_eq!(
        open(Some("null".into())).await,
        403,
        "sandboxed frames, files"
    );
}

#[tokio::test]
async fn ping_and_bad_frames_get_answers_and_keep_the_socket() {
    let notify = engine().await;
    let url = serve(&notify, InsecureDevAuthenticator).await;
    let mut alice = connect(&format!("{url}?tenant=t&user=alice")).await;
    next_json(&mut alice).await; // hello

    send_json(&mut alice, json!({ "op": "ping" })).await;
    assert_eq!(next_json(&mut alice).await, json!({ "op": "pong" }));
    send_json(&mut alice, json!({ "op": "subscribe_everything" })).await;
    let refused = next_json(&mut alice).await;
    assert_eq!(
        (&refused["op"], &refused["code"]),
        (&json!("error"), &json!("bad_frame"))
    );
    send_json(&mut alice, json!({ "op": "ping" })).await;
    assert_eq!(next_json(&mut alice).await["op"], "pong", "still open");
}

/// `authorization: Bearer <user>:<ms>`: valid for `ms` milliseconds.
struct ShortLived;

#[async_trait]
impl Authenticator for ShortLived {
    async fn authenticate(
        &self,
        request: &axum::http::request::Parts,
    ) -> Result<Identity, AuthError> {
        let token = request
            .headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or(AuthError::Missing)?;
        let (user, ms) = token
            .split_once(':')
            .ok_or_else(|| AuthError::Invalid("bad token".into()))?;
        let ms: i64 = ms
            .parse()
            .map_err(|_| AuthError::Invalid("bad token".into()))?;
        Ok(Identity {
            recipient: Recipient::new("t", user),
            expires_at: Some(Utc::now() + chrono::Duration::milliseconds(ms)),
        })
    }
}

async fn connect_with_token(url: &str, token: &str) -> Socket {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert(
        "authorization",
        HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
    );
    connect_async(request).await.expect("handshake").0
}

#[tokio::test]
async fn renewing_in_band_extends_the_session_and_expiry_closes_with_4001() {
    let notify = engine().await;
    let url = serve(&notify, ShortLived).await;
    let mut alice = connect_with_token(&url, "alice:400").await;
    next_json(&mut alice).await; // hello

    // Someone else's token is refused; the session is unchanged.
    send_json(
        &mut alice,
        json!({ "op": "authenticate", "token": "bob:5000" }),
    )
    .await;
    assert_eq!(next_json(&mut alice).await["code"], "forbidden");
    send_json(
        &mut alice,
        json!({ "op": "authenticate", "token": "garbage" }),
    )
    .await;
    assert_eq!(next_json(&mut alice).await["code"], "invalid_token");

    send_json(
        &mut alice,
        json!({ "op": "authenticate", "token": "alice:1200" }),
    )
    .await;
    let renewed = next_json(&mut alice).await;
    assert_eq!(renewed["op"], "authenticated");
    assert!(renewed["expires_at"].is_string());

    // Past the first token's expiry: still open, and still delivering.
    tokio::time::sleep(Duration::from_millis(600)).await;
    notify.send(durable("alice", 1)).await.unwrap();
    assert_eq!(next_json(&mut alice).await["op"], "notification");

    // The renewed credentials expire too.
    let frame = next_json(&mut alice).await;
    assert_eq!(
        frame,
        json!({ "op": "reauthenticate", "reason": "token_expired" })
    );
    let (code, _) = close_frame(&mut alice).await;
    assert_eq!(code, CLOSE_TOKEN_EXPIRED);
}

#[tokio::test]
async fn shutdown_closes_with_4002_and_the_cursor_to_resume_from() {
    let notify = engine().await;
    let url = serve(&notify, InsecureDevAuthenticator).await;
    let mut alice = connect(&format!("{url}?tenant=t&user=alice")).await;
    next_json(&mut alice).await; // hello
    let receipt = notify.send(durable("alice", 1)).await.unwrap();
    next_json(&mut alice).await;

    notify.shutdown().await;
    let (code, reason) = close_frame(&mut alice).await;
    assert_eq!(code, CLOSE_RECONNECT);
    assert_eq!(code, u16::from(CloseCode::Library(4002)));
    assert_eq!(
        reason,
        format!("reconnect with last_event_id={}", receipt.cursor.unwrap())
    );
}
