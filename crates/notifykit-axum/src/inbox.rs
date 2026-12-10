//! The authenticated user's inbox: list, unread count, mark read.

use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{FromRequestParts, Path, Query, State, rejection::QueryRejection},
    http::{StatusCode, request::Parts},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use notifykit_core::{InboxError, InboxItem, InboxQuery, NotifyKit};
use notifykit_types::{Cursor, EventType, NotificationId, Recipient};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tracing::error;

use crate::{Authenticator, error::json_error};

const DEFAULT_PAGE: usize = 20;
const MAX_PAGE: usize = 100;

#[derive(Clone)]
struct InboxState {
    notify: NotifyKit,
    auth: Arc<dyn Authenticator>,
}

/// Routes for the authenticated user's inbox:
///
/// * `GET  /inbox?before=<cursor>&limit=<1..100>&unread=<bool>` — newest
///   first: `{"items": [{"id","cursor","type","created_at","payload","read"}],
///   "next_before": <cursor>|null}`. Pass `next_before` back as `before` for
///   the next page.
/// * `GET  /inbox/unread-count` — `{"unread": <n>}`.
/// * `POST /inbox/{id}/read` — `204`, or `404` if it isn't in this user's
///   inbox. Idempotent.
/// * `POST /inbox/read-all` — optional body `{"through": <cursor>}` (default:
///   everything so far); answers `{"read_through": <cursor>}`.
///
/// Read state is per user and shared across their devices, broadcasts
/// included.
pub fn inbox_router<S>(notify: NotifyKit, auth: impl Authenticator) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/inbox", get(list))
        .route("/inbox/unread-count", get(unread_count))
        .route("/inbox/read-all", post(read_all))
        .route("/inbox/{id}/read", post(mark_read))
        .with_state(InboxState {
            notify,
            auth: Arc::new(auth),
        })
}

/// The caller, as resolved by the authenticator.
struct User(Recipient);

impl FromRequestParts<InboxState> for User {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &InboxState,
    ) -> Result<Self, Self::Rejection> {
        state
            .auth
            .authenticate(parts)
            .await
            .map(|identity| User(identity.recipient))
            .map_err(IntoResponse::into_response)
    }
}

#[derive(Deserialize)]
struct ListParams {
    before: Option<String>,
    limit: Option<usize>,
    #[serde(default)]
    unread: bool,
}

#[derive(Serialize)]
struct Page<'a> {
    items: Vec<ItemView<'a>>,
    next_before: Option<Cursor>,
}

/// The stream's event body plus `read`.
#[derive(Serialize)]
struct ItemView<'a> {
    id: NotificationId,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<Cursor>,
    #[serde(rename = "type")]
    event_type: &'a EventType,
    created_at: DateTime<Utc>,
    payload: &'a RawValue,
    read: bool,
}

impl<'a> From<&'a InboxItem> for ItemView<'a> {
    fn from(item: &'a InboxItem) -> Self {
        Self {
            id: item.event.id(),
            cursor: item.event.cursor(),
            event_type: item.event.event_type(),
            created_at: item.event.created_at(),
            payload: item.event.payload(),
            read: item.read,
        }
    }
}

async fn list(
    State(state): State<InboxState>,
    User(user): User,
    params: Result<Query<ListParams>, QueryRejection>,
) -> Response {
    let Query(params) = match params {
        Ok(params) => params,
        Err(rejection) => {
            return json_error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                rejection.body_text(),
            );
        }
    };
    let before = match params
        .before
        .as_deref()
        .map(str::parse::<Cursor>)
        .transpose()
    {
        Ok(before) => before,
        Err(err) => return json_error(StatusCode::BAD_REQUEST, "invalid_cursor", err),
    };
    let limit = params.limit.unwrap_or(DEFAULT_PAGE).clamp(1, MAX_PAGE);
    let query = InboxQuery {
        before,
        limit,
        unread_only: params.unread,
    };
    match state.notify.inbox(&user, &query).await {
        Ok(items) => {
            // A full page may have more behind it.
            let next_before = if items.len() == limit {
                items.last().and_then(|item| item.event.cursor())
            } else {
                None
            };
            Json(Page {
                items: items.iter().map(ItemView::from).collect(),
                next_before,
            })
            .into_response()
        }
        Err(err) => inbox_error(err),
    }
}

#[derive(Serialize)]
struct UnreadCount {
    unread: u64,
}

async fn unread_count(State(state): State<InboxState>, User(user): User) -> Response {
    match state.notify.unread_count(&user).await {
        Ok(unread) => Json(UnreadCount { unread }).into_response(),
        Err(err) => inbox_error(err),
    }
}

async fn mark_read(
    State(state): State<InboxState>,
    User(user): User,
    id: Result<Path<NotificationId>, axum::extract::rejection::PathRejection>,
) -> Response {
    let Ok(Path(id)) = id else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "invalid_id",
            "id must be a notification id",
        );
    };
    match state.notify.mark_read(&user, id).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => json_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "no such notification in this inbox",
        ),
        Err(err) => inbox_error(err),
    }
}

#[derive(Default, Deserialize)]
struct ReadAll {
    through: Option<Cursor>,
}

#[derive(Serialize)]
struct ReadThrough {
    read_through: Cursor,
}

async fn read_all(State(state): State<InboxState>, User(user): User, body: Bytes) -> Response {
    let ReadAll { through } = if body.is_empty() {
        ReadAll::default()
    } else {
        match serde_json::from_slice(&body) {
            Ok(body) => body,
            Err(err) => return json_error(StatusCode::BAD_REQUEST, "invalid_request", err),
        }
    };
    match state.notify.mark_all_read(&user, through).await {
        Ok(read_through) => Json(ReadThrough { read_through }).into_response(),
        Err(err) => inbox_error(err),
    }
}

fn inbox_error(err: InboxError) -> Response {
    match err {
        InboxError::Invalid(err) => json_error(StatusCode::BAD_REQUEST, "invalid_recipient", err),
        InboxError::Storage(err) => {
            error!(%err, "inbox request failed");
            json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "inbox temporarily unavailable",
            )
        }
    }
}
