//! External delivery over HTTP: the user's push devices, and a
//! notification's delivery report for publishers.

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{FromRequestParts, Path, State, rejection::JsonRejection},
    http::{StatusCode, request::Parts},
    response::{IntoResponse, Response},
    routing::{delete, get},
};
use chrono::{DateTime, Utc};
use notifykit_core::{DeliveryError, NotifyKit};
use notifykit_types::{NotificationId, Recipient};
use serde::{Deserialize, Serialize};
use tracing::error;

use crate::{Authenticator, PublishAuthorizer, error::json_error};

#[derive(Clone)]
struct DevicesState {
    notify: NotifyKit,
    auth: Arc<dyn Authenticator>,
}

/// The authenticated user's push devices:
///
/// * `PUT /devices` `{"platform": "fcm"|"apns", "token": "…"}` — registers
///   the device for this user (moving it from whoever had it); `204`.
/// * `DELETE /devices/{platform}/{token}` — `204`; `404` if it isn't theirs.
/// * `GET /devices` — `{"devices": [{"platform","token","registered_at"}]}`.
///
/// `501 not_enabled` when the server has no channels.
pub fn devices_router<S>(notify: NotifyKit, auth: impl Authenticator) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/devices", get(list).put(register))
        .route("/devices/{platform}/{token}", delete(unregister))
        .with_state(DevicesState {
            notify,
            auth: Arc::new(auth),
        })
}

struct User(Recipient);

impl FromRequestParts<DevicesState> for User {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &DevicesState,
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
#[serde(deny_unknown_fields)]
struct Registration {
    platform: String,
    token: String,
}

#[derive(Serialize)]
struct DeviceView {
    platform: String,
    token: String,
    registered_at: DateTime<Utc>,
}

#[derive(Serialize)]
struct Devices {
    devices: Vec<DeviceView>,
}

async fn register(
    State(state): State<DevicesState>,
    User(user): User,
    body: Result<Json<Registration>, JsonRejection>,
) -> Response {
    let Json(device) = match body {
        Ok(body) => body,
        Err(rejection) => {
            return json_error(rejection.status(), "invalid_request", rejection.body_text());
        }
    };
    match state
        .notify
        .register_device(&user, &device.platform, &device.token)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => delivery_error(err),
    }
}

async fn unregister(
    State(state): State<DevicesState>,
    User(user): User,
    Path((platform, token)): Path<(String, String)>,
) -> Response {
    match state
        .notify
        .unregister_device(&user, &platform, &token)
        .await
    {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => json_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "no such device for this user",
        ),
        Err(err) => delivery_error(err),
    }
}

async fn list(State(state): State<DevicesState>, User(user): User) -> Response {
    match state.notify.devices(&user).await {
        Ok(devices) => Json(Devices {
            devices: devices
                .into_iter()
                .map(|device| DeviceView {
                    platform: device.platform,
                    token: device.token,
                    registered_at: device.registered_at,
                })
                .collect(),
        })
        .into_response(),
        Err(err) => delivery_error(err),
    }
}

#[derive(Clone)]
struct ReportState {
    notify: NotifyKit,
    authorizer: Arc<dyn PublishAuthorizer>,
}

/// `GET /notifications/{id}/deliveries?tenant_id=…` — what became of a
/// durable notification's external deliveries, for publishers (the same
/// credentials and tenant scope as `POST /notifications`):
/// `{"dispatching": bool, "deliveries": [{"channel","destination","state",
/// "attempts","last_error"?,"next_attempt_at"?,"delivered_at"?,"recipient"?}]}`.
/// Push device tokens are masked.
pub fn delivery_report_router<S>(notify: NotifyKit, authorizer: impl PublishAuthorizer) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/notifications/{id}/deliveries", get(report))
        .with_state(ReportState {
            notify,
            authorizer: Arc::new(authorizer),
        })
}

async fn report(State(state): State<ReportState>, request: axum::extract::Request) -> Response {
    let (parts, _body) = request.into_parts();
    let tenant = match crate::webhooks::scoped_tenant(&*state.authorizer, &parts).await {
        Ok(tenant) => tenant,
        Err(response) => return response,
    };
    let id = match Path::<NotificationId>::from_request_parts(&mut parts.clone(), &()).await {
        Ok(Path(id)) => id,
        Err(_) => {
            return json_error(
                StatusCode::BAD_REQUEST,
                "invalid_id",
                "id must be a notification id",
            );
        }
    };
    match state.notify.delivery_report(&tenant, id).await {
        Ok(Some(report)) => Json(report).into_response(),
        Ok(None) => json_error(
            StatusCode::NOT_FOUND,
            "not_found",
            "no such durable notification in this tenant",
        ),
        Err(err) => delivery_error(err),
    }
}

fn delivery_error(err: DeliveryError) -> Response {
    match err {
        DeliveryError::Invalid(err) => json_error(StatusCode::BAD_REQUEST, "invalid_request", err),
        DeliveryError::InvalidDevice(reason) => {
            json_error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_device", reason)
        }
        DeliveryError::Disabled => json_error(
            StatusCode::NOT_IMPLEMENTED,
            "not_enabled",
            "external delivery is not enabled on this server",
        ),
        DeliveryError::Storage(err) => {
            error!(%err, "delivery request failed");
            json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "temporarily unavailable",
            )
        }
    }
}
