//! `/webhooks`: tenants manage their own webhook endpoints, with the same
//! credentials and tenant scope as publishing.
//!
//! * `POST   /webhooks?tenant_id=` `{"url","description"?,"event_types"?,"enabled"?}`
//!   → `201` with the endpoint and its `secret` (shown only here and on rotation).
//! * `GET    /webhooks?tenant_id=` → `{"endpoints": [...]}`, oldest first.
//! * `GET    /webhooks/{id}?tenant_id=`
//! * `PATCH  /webhooks/{id}?tenant_id=` with any of the fields above.
//! * `DELETE /webhooks/{id}?tenant_id=` → `204`.
//! * `POST   /webhooks/{id}/rotate-secret?tenant_id=` `{"grace_secs"?}` →
//!   the new `secret`; the old one keeps signing for `grace_secs` (default a
//!   day), so the receiver can switch without missing deliveries.

use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{FromRequestParts, Path, Query, Request, State},
    http::{StatusCode, request::Parts},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use notifykit_core::webhooks::{
    NewWebhookEndpoint, WebhookAdmin, WebhookAdminError, WebhookEndpoint, WebhookEndpointUpdate,
};
use notifykit_types::TenantId;
use serde::{Deserialize, Serialize};
use tracing::error;

use crate::{PublishAuthorizer, error::json_error};

const DEFAULT_GRACE: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_GRACE: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Clone)]
struct WebhooksState {
    admin: WebhookAdmin,
    authorizer: Arc<dyn PublishAuthorizer>,
}

pub fn webhooks_router<S>(admin: WebhookAdmin, authorizer: impl PublishAuthorizer) -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new()
        .route("/webhooks", post(create).get(list))
        .route("/webhooks/{id}", get(read).patch(update).delete(remove))
        .route("/webhooks/{id}/rotate-secret", post(rotate))
        .with_state(WebhooksState {
            admin,
            authorizer: Arc::new(authorizer),
        })
}

/// The tenant a request acts on: `?tenant_id=`, within the token's scope.
struct Tenant(TenantId);

impl FromRequestParts<WebhooksState> for Tenant {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &WebhooksState,
    ) -> Result<Self, Self::Rejection> {
        scoped_tenant(&*state.authorizer, parts).await.map(Tenant)
    }
}

#[derive(Deserialize)]
struct TenantQuery {
    tenant_id: Option<String>,
}

/// Authorizes like publishing, then reads `?tenant_id=` and checks the
/// token may act on it.
pub(crate) async fn scoped_tenant(
    authorizer: &dyn PublishAuthorizer,
    parts: &Parts,
) -> Result<TenantId, Response> {
    let scope = authorizer
        .authorize(parts)
        .await
        .map_err(IntoResponse::into_response)?;
    let Some(tenant) = Query::<TenantQuery>::try_from_uri(&parts.uri)
        .ok()
        .and_then(|Query(query)| query.tenant_id)
        .map(TenantId::new)
    else {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "tenant_id is required",
        ));
    };
    if !scope.allows(&tenant) {
        return Err(json_error(
            StatusCode::FORBIDDEN,
            "forbidden_tenant",
            format!("not allowed to act on tenant {tenant}"),
        ));
    }
    Ok(tenant)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    url: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    event_types: Vec<String>,
    #[serde(default = "enabled")]
    enabled: bool,
}

fn enabled() -> bool {
    true
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Patch {
    url: Option<String>,
    description: Option<String>,
    event_types: Option<Vec<String>>,
    enabled: Option<bool>,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rotate {
    grace_secs: Option<u64>,
}

/// An endpoint as listed: never its secrets.
#[derive(Serialize)]
struct EndpointView {
    id: String,
    url: String,
    description: String,
    event_types: Vec<String>,
    enabled: bool,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
    /// While a rotated-out secret still signs.
    #[serde(skip_serializing_if = "Option::is_none")]
    previous_secret_expires_at: Option<DateTime<Utc>>,
}

impl From<&WebhookEndpoint> for EndpointView {
    fn from(endpoint: &WebhookEndpoint) -> Self {
        let now = Utc::now();
        Self {
            id: endpoint.id.clone(),
            url: endpoint.url.clone(),
            description: endpoint.description.clone(),
            event_types: endpoint.event_types.clone(),
            enabled: endpoint.enabled,
            created_at: endpoint.created_at,
            updated_at: endpoint.updated_at,
            previous_secret_expires_at: endpoint
                .previous_secret_expires_at
                .filter(|until| *until > now),
        }
    }
}

#[derive(Serialize)]
struct WithSecret {
    #[serde(flatten)]
    endpoint: EndpointView,
    secret: String,
}

#[derive(Serialize)]
struct EndpointList {
    endpoints: Vec<EndpointView>,
}

/// Bodies are read by hand so malformed JSON is a `422` with our error shape.
fn parse<T: serde::de::DeserializeOwned>(body: &Bytes) -> Result<T, Response> {
    serde_json::from_slice(body)
        .map_err(|err| json_error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_request", err))
}

async fn create(
    State(state): State<WebhooksState>,
    Tenant(tenant): Tenant,
    body: Bytes,
) -> Response {
    let create: Create = match parse(&body) {
        Ok(create) => create,
        Err(response) => return response,
    };
    let new = NewWebhookEndpoint {
        url: create.url,
        description: create.description,
        event_types: create.event_types,
        enabled: create.enabled,
    };
    match state.admin.create(&tenant, new).await {
        Ok(endpoint) => (
            StatusCode::CREATED,
            Json(WithSecret {
                endpoint: EndpointView::from(&endpoint),
                secret: endpoint.secret,
            }),
        )
            .into_response(),
        Err(err) => admin_error(err),
    }
}

async fn list(State(state): State<WebhooksState>, Tenant(tenant): Tenant) -> Response {
    match state.admin.list(&tenant).await {
        Ok(endpoints) => Json(EndpointList {
            endpoints: endpoints.iter().map(EndpointView::from).collect(),
        })
        .into_response(),
        Err(err) => admin_error(err),
    }
}

async fn read(
    State(state): State<WebhooksState>,
    Tenant(tenant): Tenant,
    Path(id): Path<String>,
) -> Response {
    match state.admin.get(&tenant, &id).await {
        Ok(Some(endpoint)) => Json(EndpointView::from(&endpoint)).into_response(),
        Ok(None) => not_found(),
        Err(err) => admin_error(err),
    }
}

async fn update(
    State(state): State<WebhooksState>,
    Tenant(tenant): Tenant,
    Path(id): Path<String>,
    body: Bytes,
) -> Response {
    let patch: Patch = match parse(&body) {
        Ok(patch) => patch,
        Err(response) => return response,
    };
    let update = WebhookEndpointUpdate {
        url: patch.url,
        description: patch.description,
        event_types: patch.event_types,
        enabled: patch.enabled,
    };
    match state.admin.update(&tenant, &id, update).await {
        Ok(Some(endpoint)) => Json(EndpointView::from(&endpoint)).into_response(),
        Ok(None) => not_found(),
        Err(err) => admin_error(err),
    }
}

async fn remove(
    State(state): State<WebhooksState>,
    Tenant(tenant): Tenant,
    Path(id): Path<String>,
) -> Response {
    match state.admin.delete(&tenant, &id).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => not_found(),
        Err(err) => admin_error(err),
    }
}

async fn rotate(
    State(state): State<WebhooksState>,
    Tenant(tenant): Tenant,
    Path(id): Path<String>,
    request: Request,
) -> Response {
    let body = match axum::body::to_bytes(request.into_body(), 4096).await {
        Ok(body) => body,
        Err(err) => return json_error(StatusCode::BAD_REQUEST, "invalid_request", err),
    };
    let rotate: Rotate = if body.iter().all(u8::is_ascii_whitespace) {
        Rotate::default()
    } else {
        match parse(&body) {
            Ok(rotate) => rotate,
            Err(response) => return response,
        }
    };
    let grace = rotate
        .grace_secs
        .map_or(DEFAULT_GRACE, Duration::from_secs)
        .min(MAX_GRACE);
    match state.admin.rotate_secret(&tenant, &id, grace).await {
        Ok(Some(endpoint)) => Json(WithSecret {
            endpoint: EndpointView::from(&endpoint),
            secret: endpoint.secret,
        })
        .into_response(),
        Ok(None) => not_found(),
        Err(err) => admin_error(err),
    }
}

fn not_found() -> Response {
    json_error(
        StatusCode::NOT_FOUND,
        "not_found",
        "no such webhook endpoint in this tenant",
    )
}

fn admin_error(err: WebhookAdminError) -> Response {
    match err {
        WebhookAdminError::Invalid(reason) => {
            json_error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_endpoint", reason)
        }
        WebhookAdminError::TooMany { .. } => json_error(StatusCode::CONFLICT, "limit_reached", err),
        WebhookAdminError::Storage(err) => {
            error!(%err, "webhook endpoint request failed");
            json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "temporarily unavailable",
            )
        }
    }
}
