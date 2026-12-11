//! `GET /ws`: the user's notifications over a WebSocket.
//!
//! Same delivery as the SSE stream: missed durable notifications are
//! replayed after `?last_event_id=<cursor>`, then live ones follow. In
//! addition, the client can renew its credentials in-band, so an expiring
//! token doesn't cost a reconnect.
//!
//! Text frames, JSON, each with an `op`:
//!
//! | Direction | Frame | Meaning |
//! |---|---|---|
//! | server → | `{"op":"hello","position":"<cursor>"}` | First frame. Resume from `position` if the socket drops before any durable notification. |
//! | server → | `{"op":"notification","data":{…}}` | `data` is the SSE `data:` object: `id`, `cursor` (durable only), `type`, `created_at`, `payload`. Keep the last `cursor`. |
//! | server → | `{"op":"reauthenticate","reason":"token_expired"}` | Credentials expired; the socket closes with 4001. |
//! | ← client | `{"op":"authenticate","token":"<jwt>"}` | Fresh credentials for the same user: answered with `{"op":"authenticated","expires_at":…}` and the session goes on. |
//! | ← client | `{"op":"ping"}` | Answered with `{"op":"pong"}`, for clients that can't see WebSocket pings (browsers). |
//! | server → | `{"op":"error","code":…,"message":…}` | A client frame was refused; the socket stays open. |
//!
//! Close codes: **4001** credentials expired, **4002** closed by the server
//! (shutdown, or the client read too slowly): reconnect with
//! `?last_event_id=<last cursor>`; **1011** replay failed: reconnect later.
//!
//! The server pings every `keep_alive` and closes a socket that has shown
//! no sign of life for two intervals.
//!
//! Browsers may only open sockets from the server's own origin or one listed
//! in [`StreamConfig::allowed_origins`]; others get `403 forbidden_origin`.

use std::{pin::Pin, sync::Arc, time::Duration};

use axum::{
    Router,
    extract::{
        State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderValue, StatusCode, header, request::Parts},
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::{DateTime, Utc};
use notifykit_core::{ConnectError, Connection, NotifyKit};
use serde::Deserialize;
use serde_json::json;
use tokio::time::{Instant, Sleep};
use tracing::warn;

use crate::{
    Authenticator, StreamConfig,
    error::{CONNECTION_RETRY_AFTER, json_error, too_many},
    stream::{cursor_ahead, resume_cursor},
};

/// Client frames are small; anything bigger is refused by the socket.
const MAX_CLIENT_MESSAGE: usize = 16 * 1024;

pub const CLOSE_TOKEN_EXPIRED: u16 = 4001;
pub const CLOSE_RECONNECT: u16 = 4002;

#[derive(Clone)]
struct WsState {
    notify: NotifyKit,
    auth: Arc<dyn Authenticator>,
    config: StreamConfig,
}

/// `GET /ws`. Uses `keep_alive` (ping interval) and `close_on_token_expiry`
/// from [`StreamConfig`].
pub fn websocket_router<S>(notify: NotifyKit, auth: impl Authenticator) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    websocket_router_with_config(notify, auth, StreamConfig::default())
}

pub fn websocket_router_with_config<S>(
    notify: NotifyKit,
    auth: impl Authenticator,
    config: StreamConfig,
) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/ws", get(ws_handler))
        .with_state(WsState {
            notify,
            auth: Arc::new(auth),
            config,
        })
}

/// Authenticates and opens the connection *before* upgrading, so failures
/// are ordinary HTTP errors (401, 400, 503) the client can read.
async fn ws_handler(
    State(state): State<WsState>,
    upgrade: WebSocketUpgrade,
    parts: Parts,
) -> Response {
    if let Some(origin) = parts.headers.get(header::ORIGIN)
        && !origin_allowed(origin, &parts, &state.config.allowed_origins)
    {
        return json_error(
            StatusCode::FORBIDDEN,
            "forbidden_origin",
            "this origin may not open WebSockets here; list it in the server's allowed origins",
        );
    }
    let identity = match state.auth.authenticate(&parts).await {
        Ok(identity) => identity,
        Err(err) => return err.into_response(),
    };
    let resume_after = match resume_cursor(&parts) {
        Ok(cursor) => cursor,
        Err(response) => return response,
    };
    let connection = match state.notify.connect(identity.recipient, resume_after).await {
        Ok(connection) => connection,
        Err(err @ ConnectError::Invalid(_)) => {
            return json_error(StatusCode::BAD_REQUEST, "invalid_recipient", err);
        }
        Err(err @ ConnectError::ShutDown) => {
            return json_error(StatusCode::SERVICE_UNAVAILABLE, "shutting_down", err);
        }
        Err(err @ ConnectError::NotGateway) => {
            return json_error(StatusCode::SERVICE_UNAVAILABLE, "not_a_gateway", err);
        }
        Err(ConnectError::UnknownCursor { .. }) => return cursor_ahead(),
        Err(err @ ConnectError::TooManyConnections { .. }) => {
            return too_many("too_many_connections", err, CONNECTION_RETRY_AFTER);
        }
        Err(err @ (ConnectError::Broker(_) | ConnectError::Storage(_))) => {
            warn!(%err, "could not open a websocket session");
            return json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "live delivery temporarily unavailable",
            );
        }
    };
    let expires_at = identity
        .expires_at
        .filter(|_| state.config.close_on_token_expiry);
    let session = Session {
        connection,
        auth: state.auth,
        keep_alive: state.config.keep_alive,
        expiry: expires_at.map(deadline),
        close_on_token_expiry: state.config.close_on_token_expiry,
    };
    upgrade
        .max_message_size(MAX_CLIENT_MESSAGE)
        .on_upgrade(move |socket| session.run(socket))
}

struct Session {
    connection: Connection,
    auth: Arc<dyn Authenticator>,
    keep_alive: Duration,
    expiry: Option<Pin<Box<Sleep>>>,
    close_on_token_expiry: bool,
}

/// What the client sends.
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum ClientFrame {
    Ping,
    Authenticate { token: String },
}

impl Session {
    async fn run(mut self, mut socket: WebSocket) {
        let hello = json!({ "op": "hello", "position": self.connection.position().to_string() });
        if send(&mut socket, hello.to_string()).await.is_err() {
            return;
        }
        let mut pings = tokio::time::interval_at(Instant::now() + self.keep_alive, self.keep_alive);
        let mut last_heard = Instant::now();
        loop {
            // Every branch is cancel-safe: `Connection::next` and
            // `WebSocket::recv` lose nothing when another branch wins.
            tokio::select! {
                biased;
                () = until(self.expiry.as_mut()) => {
                    let frame = json!({ "op": "reauthenticate", "reason": "token_expired" });
                    let _ = send(&mut socket, frame.to_string()).await;
                    close(socket, CLOSE_TOKEN_EXPIRED, "credentials expired").await;
                    return;
                }
                inbound = socket.recv() => {
                    let Some(Ok(message)) = inbound else { return };
                    last_heard = Instant::now();
                    match message {
                        Message::Text(text) => {
                            let reply = self.handle(text.as_str()).await;
                            if send(&mut socket, reply.to_string()).await.is_err() {
                                return;
                            }
                        }
                        Message::Close(_) => return,
                        // Pings are answered by the socket itself; pongs
                        // and binary frames only show the client is alive.
                        _ => {}
                    }
                }
                next = self.connection.next() => match next {
                    Ok(Some(event)) => {
                        let frame = format!(r#"{{"op":"notification","data":{}}}"#, event.client_json());
                        if send(&mut socket, frame).await.is_err() {
                            return;
                        }
                    }
                    Ok(None) => {
                        let reason = format!("reconnect with last_event_id={}", self.connection.position());
                        close(socket, CLOSE_RECONNECT, &reason).await;
                        return;
                    }
                    Err(err) => {
                        warn!(%err, connection = self.connection.id().get(), "replay failed; closing websocket");
                        close(socket, 1011, "replay failed; reconnect later").await;
                        return;
                    }
                },
                _ = pings.tick() => {
                    if last_heard.elapsed() > self.keep_alive * 2 {
                        return; // gone without a close frame
                    }
                    if socket.send(Message::Ping(Default::default())).await.is_err() {
                        return;
                    }
                }
            }
        }
    }

    /// The reply to one client frame.
    async fn handle(&mut self, text: &str) -> serde_json::Value {
        let error = |code: &str, message: String| json!({ "op": "error", "code": code, "message": message });
        match serde_json::from_str::<ClientFrame>(text) {
            Ok(ClientFrame::Ping) => json!({ "op": "pong" }),
            Ok(ClientFrame::Authenticate { token }) => {
                let Ok(bearer) = HeaderValue::from_str(&format!("Bearer {token}")) else {
                    return error("invalid_token", "malformed token".into());
                };
                let (mut parts, ()) = axum::http::Request::new(()).into_parts();
                parts.headers.insert(header::AUTHORIZATION, bearer);
                match self.auth.authenticate(&parts).await {
                    Ok(identity) if identity.recipient == *self.connection.recipient() => {
                        let expires_at = identity.expires_at;
                        if self.close_on_token_expiry {
                            self.expiry = expires_at.map(deadline);
                        }
                        json!({ "op": "authenticated", "expires_at": expires_at })
                    }
                    Ok(_) => error(
                        "forbidden",
                        "the token belongs to another user; open a new socket for them".into(),
                    ),
                    Err(err) => error("invalid_token", err.to_string()),
                }
            }
            Err(err) => error("bad_frame", err.to_string()),
        }
    }
}

/// The server's own origin (the `Origin` host is the request's `Host`), a
/// listed one, or anything with `"*"`.
fn origin_allowed(origin: &HeaderValue, parts: &Parts, allowed: &[String]) -> bool {
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    if allowed
        .iter()
        .any(|entry| entry == "*" || entry.trim_end_matches('/').eq_ignore_ascii_case(origin))
    {
        return true;
    }
    let Some((scheme, authority)) = origin.split_once("://") else {
        return false; // "null" (sandboxed frames, files) and garbage
    };
    let Some(host) = parts
        .headers
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .or_else(|| parts.uri.authority().map(|authority| authority.as_str()))
    else {
        return false;
    };
    let default_port = match scheme {
        "https" | "wss" => ":443",
        _ => ":80",
    };
    let strip = |value: &str| {
        value
            .strip_suffix(default_port)
            .unwrap_or(value)
            .to_ascii_lowercase()
    };
    strip(authority) == strip(host)
}

fn deadline(at: DateTime<Utc>) -> Pin<Box<Sleep>> {
    let remaining = (at - Utc::now()).to_std().unwrap_or_default();
    Box::pin(tokio::time::sleep(remaining))
}

/// Completes at the deadline; never without one.
async fn until(deadline: Option<&mut Pin<Box<Sleep>>>) {
    match deadline {
        Some(deadline) => deadline.as_mut().await,
        None => std::future::pending().await,
    }
}

async fn send(socket: &mut WebSocket, text: String) -> Result<(), axum::Error> {
    socket.send(Message::Text(text.into())).await
}

async fn close(mut socket: WebSocket, code: u16, reason: &str) {
    let frame = CloseFrame {
        code,
        reason: reason.into(),
    };
    let _ = socket.send(Message::Close(Some(frame))).await;
}
