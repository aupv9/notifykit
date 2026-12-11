use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{FromRequest, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use notifykit_core::{NotifyKit, SendError};
use notifykit_types::Notification;
use tracing::error;

use crate::{
    PublishAuthorizer,
    error::{json_error, too_many},
};

#[derive(Clone)]
struct PublishState {
    notify: NotifyKit,
    authorizer: Arc<dyn PublishAuthorizer>,
}

/// `POST /notifications` — accepts a [`Notification`] and answers
/// `202 Accepted` with `{"id", "cursor"?, "duplicate"}`.
///
/// The authorizer runs before the body is read. A caller limited to one
/// tenant gets `403 forbidden_tenant` for any other tenant.
pub fn publish_router<S>(notify: NotifyKit, authorizer: impl PublishAuthorizer) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/notifications", post(publish))
        .with_state(PublishState {
            notify,
            authorizer: Arc::new(authorizer),
        })
}

async fn publish(State(state): State<PublishState>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let scope = match state.authorizer.authorize(&parts).await {
        Ok(scope) => scope,
        Err(err) => return err.into_response(),
    };
    let Json(notification) =
        match Json::<Notification>::from_request(Request::from_parts(parts, body), &()).await {
            Ok(body) => body,
            Err(rejection) => {
                return json_error(rejection.status(), "invalid_request", rejection.body_text());
            }
        };
    if !scope.allows(&notification.tenant) {
        return json_error(
            StatusCode::FORBIDDEN,
            "forbidden_tenant",
            format!("not allowed to publish to tenant {}", notification.tenant),
        );
    }
    match state.notify.send(notification).await {
        Ok(receipt) => (StatusCode::ACCEPTED, Json(receipt)).into_response(),
        Err(err) => send_error(err),
    }
}

fn send_error(err: SendError) -> Response {
    match err {
        SendError::RateLimited { retry_after } => too_many("rate_limited", err, retry_after),
        SendError::Invalid(err) => json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_notification",
            err,
        ),
        // Only `PostgresStore::send_in` returns this; listed for completeness.
        SendError::NotDurable => json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_notification",
            err,
        ),
        SendError::ChannelUnavailable(_) => {
            json_error(StatusCode::UNPROCESSABLE_ENTITY, "channel_unavailable", err)
        }
        SendError::PayloadTooLarge { .. } => {
            json_error(StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large", err)
        }
        SendError::ShutDown => json_error(StatusCode::SERVICE_UNAVAILABLE, "shutting_down", err),
        SendError::Storage(_) | SendError::Broker(_) => {
            error!(%err, "failed to accept notification");
            json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "temporarily unable to accept notifications",
            )
        }
    }
}
