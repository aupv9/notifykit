use std::{
    convert::Infallible,
    hash::{BuildHasher, RandomState},
    sync::Arc,
    time::Duration,
};

use axum::{
    Router,
    extract::{Query, Request, State},
    http::{HeaderName, HeaderValue, StatusCode, request::Parts},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::get,
};
use chrono::Utc;
use futures_util::{StreamExt, stream};
use notifykit_core::{ConnectError, Connection, NotifyKit};
use notifykit_types::{Cursor, NotificationEvent};
use serde::Deserialize;
use tracing::warn;

use crate::{
    Authenticator,
    error::{CONNECTION_RETRY_AFTER, json_error, too_many},
};

#[derive(Clone, Debug)]
pub struct StreamConfig {
    /// Interval of `:heartbeat` comments that stop proxies and load balancers
    /// from closing idle streams.
    pub keep_alive: Duration,
    /// Base reconnect delay sent to clients in the SSE `retry:` field.
    pub retry_base: Duration,
    /// Random extra delay added per connection so clients that were dropped
    /// together (deploy, node failure) do not all reconnect at once.
    pub retry_jitter: Duration,
    /// End the stream when the client's credentials expire, after a
    /// `notifykit.reauthenticate` event. Without this, a stream opened with
    /// a token stays open long after the token is expired or revoked.
    pub close_on_token_expiry: bool,
    /// Browser origins allowed to open WebSockets besides the server's own
    /// (an `Origin` whose host is the request's `Host`), e.g.
    /// `https://app.example.com`; `"*"` allows any. WebSockets are not
    /// covered by CORS and browsers attach cookies to cross-site handshakes,
    /// so without this check any web page could read the notifications of
    /// a user authenticated by cookie. Requests without `Origin`
    /// (non-browser clients) are not affected.
    pub allowed_origins: Vec<String>,
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            keep_alive: Duration::from_secs(15),
            retry_base: Duration::from_secs(1),
            retry_jitter: Duration::from_secs(4),
            close_on_token_expiry: true,
            allowed_origins: Vec::new(),
        }
    }
}

impl StreamConfig {
    fn retry_delay(&self) -> Duration {
        let jitter_ms = u64::try_from(self.retry_jitter.as_millis()).unwrap_or(u64::MAX);
        if jitter_ms == 0 {
            return self.retry_base;
        }
        // RandomState is randomly seeded per instance: good enough for jitter
        // without pulling in an RNG crate.
        let random = RandomState::new().hash_one(());
        self.retry_base + Duration::from_millis(random % jitter_ms.saturating_add(1))
    }
}

#[derive(Clone)]
struct StreamState {
    notify: NotifyKit,
    auth: Arc<dyn Authenticator>,
    config: StreamConfig,
}

/// `GET /stream` — Server-Sent Events for the authenticated user.
///
/// * The first frame is `retry: <ms>` plus `id: <cursor>`, the connection's
///   starting position. It has no `data`, so browsers dispatch no event but
///   still record the id. A client that drops before its first durable event
///   can then resume without missing anything.
/// * Durable events carry `id: <cursor>`. Browsers send it back as
///   `Last-Event-ID` when they reconnect, and missed durable events are
///   replayed. Clients that cannot set headers on the first connect may pass
///   `?last_event_id=<cursor>`. A malformed cursor, or one ahead of the
///   store (after a restore from a backup), is `400 invalid_last_event_id`:
///   reconnect without it and reload the inbox.
/// * Ephemeral events carry no `id`, so they never move the resume point.
/// * When the credentials expire, the stream sends
///   `event: notifykit.reauthenticate` and ends. Reconnect with fresh
///   credentials and `?last_event_id=` (a new `EventSource` doesn't resend
///   `Last-Event-ID`) to continue without gaps.
/// * `event:` is the notification's event type; `data:` is
///   `{"id","cursor"?,"type","created_at","payload"}`.
pub fn stream_router<S>(notify: NotifyKit, auth: impl Authenticator) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    stream_router_with_config(notify, auth, StreamConfig::default())
}

pub fn stream_router_with_config<S>(
    notify: NotifyKit,
    auth: impl Authenticator,
    config: StreamConfig,
) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/stream", get(stream_handler))
        .with_state(StreamState {
            notify,
            auth: Arc::new(auth),
            config,
        })
}

async fn stream_handler(State(state): State<StreamState>, request: Request) -> Response {
    let (parts, _body) = request.into_parts();

    let identity = match state.auth.authenticate(&parts).await {
        Ok(identity) => identity,
        Err(err) => return err.into_response(),
    };
    let expires_at = identity
        .expires_at
        .filter(|_| state.config.close_on_token_expiry);
    let resume_after = match resume_cursor(&parts) {
        Ok(cursor) => cursor,
        Err(response) => return response,
    };
    let connection = match state.notify.connect(identity.recipient, resume_after).await {
        Ok(connection) => connection,
        Err(err @ ConnectError::Invalid(_)) => {
            return json_error(StatusCode::BAD_REQUEST, "invalid_recipient", err);
        }
        Err(err @ ConnectError::Broker(_)) => {
            warn!(%err, "broker could not start delivering for this stream");
            return json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "live delivery temporarily unavailable",
            );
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
        Err(err @ ConnectError::Storage(_)) => {
            warn!(%err, "replay failed while opening stream");
            return json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "replay temporarily unavailable",
            );
        }
    };

    let retry_hint = Event::default()
        .retry(state.config.retry_delay())
        .id(connection.position().to_string());
    let expiry = expires_at.map(|at| {
        let remaining = (at - Utc::now()).to_std().unwrap_or_default();
        Box::pin(tokio::time::sleep(remaining))
    });
    let events = stream::unfold(Some((connection, expiry)), next_frame);
    let body = stream::once(async move { Ok(retry_hint) }).chain(events);

    let sse = Sse::new(body).keep_alive(
        KeepAlive::new()
            .interval(state.config.keep_alive)
            .text("heartbeat"),
    );
    // Stop nginx-style proxies from buffering the stream.
    let no_buffering = (
        HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
    ([no_buffering], sse).into_response()
}

type FrameState = Option<(Connection, Option<std::pin::Pin<Box<tokio::time::Sleep>>>)>;

async fn next_frame(state: FrameState) -> Option<(Result<Event, Infallible>, FrameState)> {
    let (mut connection, mut expiry) = state?;
    let next = match expiry.as_mut() {
        // `Connection::next` is cancel-safe, so racing it loses nothing.
        Some(expiry) => tokio::select! {
            biased;
            () = expiry.as_mut() => {
                let event = Event::default()
                    .event("notifykit.reauthenticate")
                    .data(r#"{"reason":"token_expired"}"#);
                return Some((Ok(event), None));
            }
            next = connection.next() => next,
        },
        None => connection.next().await,
    };
    match next {
        Ok(Some(event)) => Some((Ok(sse_event(&event)), Some((connection, expiry)))),
        Ok(None) => None,
        Err(err) => {
            warn!(%err, connection = connection.id().get(), "replay failed; closing stream");
            None
        }
    }
}

fn sse_event(event: &NotificationEvent) -> Event {
    let sse = Event::default()
        .event(event.event_type().as_str())
        .data(event.client_json());
    match event.cursor() {
        Some(cursor) => sse.id(cursor.to_string()),
        None => sse,
    }
}

#[derive(Default, Deserialize)]
struct ResumeQuery {
    last_event_id: Option<String>,
}

/// A resume cursor above the tenant's head: the store never issued it (a
/// restored backup, another tenant's cursor). Same code as a malformed one,
/// so clients drop it, reconnect without it and reload the inbox.
pub(crate) fn cursor_ahead() -> Response {
    json_error(
        StatusCode::BAD_REQUEST,
        "invalid_last_event_id",
        "Last-Event-ID is ahead of this tenant's notifications (was the store restored \
         from a backup?): reconnect without it and reload the inbox",
    )
}

pub(crate) fn resume_cursor(parts: &Parts) -> Result<Option<Cursor>, Response> {
    let invalid = || {
        json_error(
            StatusCode::BAD_REQUEST,
            "invalid_last_event_id",
            "Last-Event-ID must be a cursor previously sent by this server",
        )
    };
    let raw = match parts.headers.get("last-event-id") {
        Some(value) => Some(value.to_str().map_err(|_| invalid())?.to_owned()),
        None => Query::<ResumeQuery>::try_from_uri(&parts.uri)
            .ok()
            .and_then(|Query(query)| query.last_event_id),
    };
    match raw.as_deref().map(str::trim) {
        None | Some("") => Ok(None),
        Some(value) => value.parse().map(Some).map_err(|_| invalid()),
    }
}
