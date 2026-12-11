//! The HTTP API as an OpenAPI 3.1 document (feature `openapi`), for the
//! standalone server's layout: everything under `/v1`.
//!
//! The operations are described here, apart from the handlers, so the
//! routers stay plain Axum. Tests keep the two in step: every documented
//! operation is routed, and real responses validate against the documented
//! schemas.

use std::sync::Arc;

use axum::{Json, Router, routing::get};
use notifykit_core::{DeliveryReport, DeliveryState, DeliveryStatus, SendReceipt};
use notifykit_types::{
    Channels, Cursor, DeliveryMode, EmailMessage, EventType, Notification, NotificationId,
    PushMessage, Target, TenantId, UserId,
};
use serde::{Deserialize, Serialize};
use utoipa::{
    Modify, OpenApi, ToSchema,
    openapi::security::{ApiKey, ApiKeyValue, HttpAuthScheme, HttpBuilder, SecurityScheme},
};

/// The document.
pub fn openapi() -> utoipa::openapi::OpenApi {
    ApiDoc::openapi()
}

/// `GET /openapi.json`: the document, unauthenticated.
pub fn openapi_router<S>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    // Shared, not owned: `axum::serve` clones the router's handlers for
    // every connection, and an owned document (about 1 MB) made each open
    // stream cost that much.
    let document = Arc::new(openapi());
    Router::new().route(
        "/openapi.json",
        get(move || {
            let document = Arc::clone(&document);
            async move { Json(document) }
        }),
    )
}

#[derive(OpenApi)]
#[openapi(
    info(
        title = "NotifyKit",
        description = "Notifications: publish them, stream them live (SSE, WebSocket), \
            keep them in an inbox, and deliver them to webhooks, email and push.\n\n\
            Authentication depends on the server's `auth.mode`: in `jwt` mode, users \
            send their token (`Authorization: Bearer`, or `?access_token=` where a \
            browser can't set headers) and services publish with a token carrying the \
            `notifykit:publish` scope. In `dev` mode the server trusts the \
            `x-notifykit-tenant` / `x-notifykit-user` headers and anyone may publish.\n\n\
            Errors are `{\"error\": \"<code>\", \"message\": \"<detail>\"}`.",
        license(name = "MIT OR Apache-2.0", identifier = "MIT OR Apache-2.0"),
    ),
    servers((url = "/", description = "This server")),
    paths(
        publish, stream, websocket, inbox, unread_count, mark_read, mark_all_read,
        list_devices, register_device, unregister_device, delivery_report,
        create_webhook, list_webhooks, get_webhook, update_webhook, delete_webhook, rotate_webhook_secret,
    ),
    components(schemas(
        Notification, Target, DeliveryMode, Channels, PushMessage, EmailMessage,
        TenantId, UserId, EventType, NotificationId, Cursor,
        SendReceipt, ErrorResponse, ReceivedNotification, InboxItem, InboxPage, UnreadCount,
        ReadAll, ReadThrough, DeviceRegistration, Device, DeviceList,
        DeliveryReport, DeliveryStatus, DeliveryState,
        WebhookEndpointCreate, WebhookEndpointPatch, WebhookEndpointView, WebhookEndpointWithSecret,
        WebhookEndpointList, RotateSecret,
    )),
    modifiers(&SecuritySchemes),
    tags(
        (name = "publish", description = "For services: accept notifications, follow their delivery."),
        (name = "stream", description = "For users: live notifications."),
        (name = "inbox", description = "For users: stored notifications and read state."),
        (name = "devices", description = "For users: push devices."),
        (name = "webhooks", description = "For services: the tenant's own webhook endpoints."),
    ),
)]
struct ApiDoc;

struct SecuritySchemes;

impl Modify for SecuritySchemes {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "bearer",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .bearer_format("JWT")
                    .description(Some(
                        "A user's token (streams, inbox, devices) or a service's (publishing, \
                         delivery reports).",
                    ))
                    .build(),
            ),
        );
        components.add_security_scheme(
            "access_token",
            SecurityScheme::ApiKey(ApiKey::Query(ApiKeyValue::with_description(
                "access_token",
                "A user's token in the query, for browsers' EventSource and WebSocket \
                 (`auth.query_token`). Keep such tokens short-lived.",
            ))),
        );
        components.add_security_scheme(
            "dev_identity",
            SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::with_description(
                "x-notifykit-user",
                "Dev mode only: the claimed user, with `x-notifykit-tenant` (or `?tenant=&user=`).",
            ))),
        );
    }
}

/// `{"error", "message"}`, every error's body.
#[derive(Serialize, Deserialize, ToSchema)]
#[schema(examples(json!({"error": "invalid_notification", "message": "event_type must be between 1 and 64 characters"})))]
pub struct ErrorResponse {
    /// Machine-readable: `invalid_notification`, `unauthorized`, `forbidden_tenant`, …
    pub error: String,
    pub message: String,
}

/// A notification as users receive it: the SSE `data:`, the WebSocket
/// `data`, an inbox item without `read`. (Streams can't reference it in
/// OpenAPI 3.1, hence listed on its own.)
#[derive(Serialize, Deserialize, ToSchema)]
pub struct ReceivedNotification {
    pub id: NotificationId,
    /// Durable notifications only.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Cursor>,
    #[serde(rename = "type")]
    pub event_type: EventType,
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// The payload it was published with.
    pub payload: serde_json::Value,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct InboxItem {
    pub id: NotificationId,
    pub cursor: Cursor,
    #[serde(rename = "type")]
    pub event_type: EventType,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub payload: serde_json::Value,
    /// Read state is per user, shared by all their devices.
    pub read: bool,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct InboxPage {
    /// Newest first.
    pub items: Vec<InboxItem>,
    /// Pass as `before` for the next page; `null` on the last one.
    pub next_before: Option<Cursor>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct UnreadCount {
    pub unread: u64,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct ReadAll {
    /// Mark read up to and including this cursor; default: everything so far.
    pub through: Option<Cursor>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct ReadThrough {
    /// Everything at or below it is read.
    pub read_through: Cursor,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct DeviceRegistration {
    /// `fcm` (Android, web) or `apns` (Apple).
    #[schema(examples("fcm"))]
    pub platform: String,
    /// The token the platform's push service gave the app.
    #[schema(min_length = 1, max_length = 4096)]
    pub token: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct Device {
    pub platform: String,
    pub token: String,
    pub registered_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct DeviceList {
    /// Oldest registration first.
    pub devices: Vec<Device>,
}

/// Accept a notification.
///
/// Ephemeral notifications go to whoever is connected now. Durable ones are
/// stored first, replayed to clients that reconnect, kept in the inbox, and
/// may go out through external channels (`channels`, and webhook
/// subscriptions). A repeated `idempotency_key` returns the first receipt
/// with `duplicate: true`.
#[utoipa::path(
    post, path = "/v1/notifications", tag = "publish", operation_id = "publish",
    request_body = Notification,
    responses(
        (status = 202, description = "Accepted", body = SendReceipt),
        (status = 401, description = "No or invalid service token", body = ErrorResponse),
        (status = 403, description = "The token can't publish to this tenant (`forbidden_tenant`) or lacks the publish scope", body = ErrorResponse),
        (status = 413, description = "Payload too large (`payload_too_large`)", body = ErrorResponse),
        (status = 422, description = "Invalid (`invalid_notification`, `invalid_request`), or a channel the server doesn't have (`channel_unavailable`)", body = ErrorResponse),
        (status = 429, description = "The tenant sends faster than its limit allows (`rate_limited`); retry after the `Retry-After` header's seconds", body = ErrorResponse,
            headers(("Retry-After" = u64, description = "Seconds until the notification fits the tenant's limit."))),
        (status = 503, description = "Temporarily unable to accept (`unavailable`, `shutting_down`)", body = ErrorResponse),
    ),
    security((), ("bearer" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn publish() {}

/// The user's live notifications, as Server-Sent Events.
///
/// The first frame is `retry: <ms>` and `id: <position>` without data: the
/// stream's starting position. Each notification is `event: <type>`,
/// `data: <ReceivedNotification JSON>`, and `id: <cursor>` when durable.
/// `:heartbeat` comments keep the connection alive. When the credentials
/// expire, `event: notifykit.reauthenticate` precedes the end of the stream.
/// Reconnect with `Last-Event-ID` (or `?last_event_id=`) to get what was
/// missed.
#[utoipa::path(
    get, path = "/v1/stream", tag = "stream", operation_id = "stream",
    params(
        ("Last-Event-ID" = Option<String>, Header, description = "Resume after this cursor."),
        ("last_event_id" = Option<String>, Query, description = "The same, for clients that can't set headers."),
    ),
    responses(
        (status = 200, description = "The event stream", content_type = "text/event-stream", body = String),
        (status = 400, description = "Not a cursor this server issued, or ahead of the tenant's notifications, e.g. after a restore (`invalid_last_event_id`): reconnect without it and reload the inbox", body = ErrorResponse),
        (status = 401, description = "No or invalid credentials", body = ErrorResponse),
        (status = 429, description = "The tenant holds as many live connections on this node as its limit allows (`too_many_connections`); reconnect after `Retry-After`", body = ErrorResponse,
            headers(("Retry-After" = u64, description = "Seconds to wait before reconnecting."))),
        (status = 503, description = "Live delivery or replay temporarily unavailable", body = ErrorResponse),
    ),
    security(("bearer" = []), ("access_token" = []), ("dev_identity" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn stream() {}

/// The same notifications over a WebSocket, with in-band token renewal.
///
/// Frames are JSON text with an `op`: `hello {position}` first, then
/// `notification {data}`; the client may send `authenticate {token}` and
/// `ping`. Close codes: 4001 credentials expired, 4002 reconnect with
/// `last_event_id`, 1011 replay failed. Browsers may connect only from an
/// allowed origin (`cors.allowed_origins`).
#[utoipa::path(
    get, path = "/v1/ws", tag = "stream", operation_id = "websocket",
    params(("last_event_id" = Option<String>, Query, description = "Resume after this cursor.")),
    responses(
        (status = 101, description = "Switching to the WebSocket protocol"),
        (status = 400, description = "Not a cursor this server issued, or ahead of the tenant's notifications, e.g. after a restore (`invalid_last_event_id`): reconnect without it and reload the inbox", body = ErrorResponse),
        (status = 401, description = "No or invalid credentials", body = ErrorResponse),
        (status = 403, description = "A browser from an origin that isn't allowed (`forbidden_origin`)", body = ErrorResponse),
        (status = 429, description = "The tenant holds as many live connections on this node as its limit allows (`too_many_connections`); reconnect after `Retry-After`", body = ErrorResponse,
            headers(("Retry-After" = u64, description = "Seconds to wait before reconnecting."))),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security(("bearer" = []), ("access_token" = []), ("dev_identity" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn websocket() {}

/// The user's durable notifications, newest first, with read state.
#[utoipa::path(
    get, path = "/v1/inbox", tag = "inbox", operation_id = "inbox",
    params(
        ("before" = Option<String>, Query, description = "Only items older than this cursor (a previous page's `next_before`)."),
        ("limit" = Option<u32>, Query, minimum = 1, maximum = 100, description = "Page size, default 20."),
        ("unread" = Option<bool>, Query, description = "Only unread items."),
    ),
    responses(
        (status = 200, description = "A page", body = InboxPage),
        (status = 400, description = "Bad parameters (`invalid_cursor`, `invalid_request`)", body = ErrorResponse),
        (status = 401, description = "No or invalid credentials", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security(("bearer" = []), ("dev_identity" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn inbox() {}

/// How many of the user's notifications are unread.
#[utoipa::path(
    get, path = "/v1/inbox/unread-count", tag = "inbox", operation_id = "unreadCount",
    responses(
        (status = 200, description = "How many are unread", body = UnreadCount),
        (status = 401, description = "No or invalid credentials", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security(("bearer" = []), ("dev_identity" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn unread_count() {}

/// Mark one notification read. Idempotent.
#[utoipa::path(
    post, path = "/v1/inbox/{id}/read", tag = "inbox", operation_id = "markRead",
    params(("id" = NotificationId, Path, description = "The notification's id.")),
    responses(
        (status = 204, description = "Read"),
        (status = 400, description = "Not a notification id (`invalid_id`)", body = ErrorResponse),
        (status = 401, description = "No or invalid credentials", body = ErrorResponse),
        (status = 404, description = "Not in this user's inbox (`not_found`)", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security(("bearer" = []), ("dev_identity" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn mark_read() {}

/// Mark everything read, or everything up to a cursor. Never beyond the
/// newest notification, so a future cursor can't pre-read what comes next.
#[utoipa::path(
    post, path = "/v1/inbox/read-all", tag = "inbox", operation_id = "markAllRead",
    request_body(content = Option<ReadAll>, description = "Optional; empty means everything so far."),
    responses(
        (status = 200, description = "The watermark now in effect", body = ReadThrough),
        (status = 400, description = "Bad body (`invalid_request`)", body = ErrorResponse),
        (status = 401, description = "No or invalid credentials", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security(("bearer" = []), ("dev_identity" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn mark_all_read() {}

/// The user's push devices.
#[utoipa::path(
    get, path = "/v1/devices", tag = "devices", operation_id = "listDevices",
    responses(
        (status = 200, description = "The user's push devices", body = DeviceList),
        (status = 401, description = "No or invalid credentials", body = ErrorResponse),
        (status = 501, description = "External delivery isn't enabled (`not_enabled`)", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security(("bearer" = []), ("dev_identity" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn list_devices() {}

/// Register a push device for this user, or move it to them from whoever
/// had it. Call it whenever the platform hands the app a token.
#[utoipa::path(
    put, path = "/v1/devices", tag = "devices", operation_id = "registerDevice",
    request_body = DeviceRegistration,
    responses(
        (status = 204, description = "Registered"),
        (status = 401, description = "No or invalid credentials", body = ErrorResponse),
        (status = 422, description = "Unknown platform or bad token (`invalid_device`), bad body (`invalid_request`)", body = ErrorResponse),
        (status = 501, description = "External delivery isn't enabled (`not_enabled`)", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security(("bearer" = []), ("dev_identity" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn register_device() {}

/// Unregister one of the user's push devices.
#[utoipa::path(
    delete, path = "/v1/devices/{platform}/{token}", tag = "devices", operation_id = "unregisterDevice",
    params(
        ("platform" = String, Path, description = "`fcm` or `apns`."),
        ("token" = String, Path, description = "The device token, percent-encoded."),
    ),
    responses(
        (status = 204, description = "Unregistered"),
        (status = 401, description = "No or invalid credentials", body = ErrorResponse),
        (status = 404, description = "This user has no such device (`not_found`)", body = ErrorResponse),
        (status = 501, description = "External delivery isn't enabled (`not_enabled`)", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security(("bearer" = []), ("dev_identity" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn unregister_device() {}

/// What became of a durable notification's external deliveries (webhooks,
/// email, push). Device tokens are masked. Same credentials and tenant scope
/// as publishing.
#[utoipa::path(
    get, path = "/v1/notifications/{id}/deliveries", tag = "publish", operation_id = "deliveryReport",
    params(
        ("id" = NotificationId, Path, description = "The notification's id."),
        ("tenant_id" = TenantId, Query, description = "Its tenant."),
    ),
    responses(
        (status = 200, description = "The report", body = DeliveryReport),
        (status = 400, description = "Missing `tenant_id` or not a notification id", body = ErrorResponse),
        (status = 401, description = "No or invalid service token", body = ErrorResponse),
        (status = 403, description = "Another tenant (`forbidden_tenant`)", body = ErrorResponse),
        (status = 404, description = "No such durable notification in this tenant", body = ErrorResponse),
        (status = 501, description = "External delivery isn't enabled (`not_enabled`)", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security((), ("bearer" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn delivery_report() {}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct WebhookEndpointCreate {
    /// `https://…` on a public address (the server's policy may allow more).
    #[schema(examples("https://hooks.example.com/notifykit"), max_length = 2048)]
    pub url: String,
    #[serde(default)]
    #[schema(max_length = 256)]
    pub description: String,
    /// Event types it receives; `ORDER_*` matches a prefix; empty: all.
    #[serde(default)]
    pub event_types: Vec<String>,
    /// Default `true`.
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// Fields to change; absent ones stay.
#[derive(Serialize, Deserialize, ToSchema)]
pub struct WebhookEndpointPatch {
    pub url: Option<String>,
    pub description: Option<String>,
    pub event_types: Option<Vec<String>>,
    pub enabled: Option<bool>,
}

/// A webhook endpoint, without its secret.
#[derive(Serialize, Deserialize, ToSchema)]
pub struct WebhookEndpointView {
    /// `wh_…`; also the `destination` of its deliveries.
    pub id: String,
    pub url: String,
    pub description: String,
    pub event_types: Vec<String>,
    pub enabled: bool,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
    /// Until then, a rotated-out secret signs too.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_secret_expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// A webhook endpoint with its signing secret, shown only when it's created
/// and when the secret is rotated.
#[derive(Serialize, Deserialize, ToSchema)]
pub struct WebhookEndpointWithSecret {
    pub id: String,
    pub url: String,
    pub description: String,
    pub event_types: Vec<String>,
    pub enabled: bool,
    pub created_at: chrono::DateTime<chrono::Utc>,
    pub updated_at: chrono::DateTime<chrono::Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_secret_expires_at: Option<chrono::DateTime<chrono::Utc>>,
    /// `whsec_…`: verify `webhook-signature` with it (Standard Webhooks).
    pub secret: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct WebhookEndpointList {
    /// Oldest first.
    pub endpoints: Vec<WebhookEndpointView>,
}

#[derive(Serialize, Deserialize, ToSchema)]
pub struct RotateSecret {
    /// How long the old secret keeps signing too; default a day, at most a week.
    pub grace_secs: Option<u64>,
}

/// Register a webhook endpoint for the tenant.
///
/// Durable notifications of the tenant whose type matches `event_types` are
/// POSTed to it, signed per Standard Webhooks with the returned `secret`
/// (kept by NotifyKit, shown only now and on rotation).
#[utoipa::path(
    post, path = "/v1/webhooks", tag = "webhooks", operation_id = "createWebhook",
    params(("tenant_id" = TenantId, Query, description = "The tenant.")),
    request_body = WebhookEndpointCreate,
    responses(
        (status = 201, description = "Created", body = WebhookEndpointWithSecret),
        (status = 400, description = "Missing `tenant_id`", body = ErrorResponse),
        (status = 401, description = "No or invalid service token", body = ErrorResponse),
        (status = 403, description = "Another tenant (`forbidden_tenant`)", body = ErrorResponse),
        (status = 409, description = "The tenant has as many endpoints as allowed (`limit_reached`)", body = ErrorResponse),
        (status = 422, description = "A URL or filter the server refuses (`invalid_endpoint`), a bad body (`invalid_request`)", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security((), ("bearer" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn create_webhook() {}

/// The tenant's webhook endpoints.
#[utoipa::path(
    get, path = "/v1/webhooks", tag = "webhooks", operation_id = "listWebhooks",
    params(("tenant_id" = TenantId, Query, description = "The tenant.")),
    responses(
        (status = 200, description = "Oldest first", body = WebhookEndpointList),
        (status = 400, description = "Missing `tenant_id`", body = ErrorResponse),
        (status = 401, description = "No or invalid service token", body = ErrorResponse),
        (status = 403, description = "Another tenant (`forbidden_tenant`)", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security((), ("bearer" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn list_webhooks() {}

/// One webhook endpoint.
#[utoipa::path(
    get, path = "/v1/webhooks/{id}", tag = "webhooks", operation_id = "getWebhook",
    params(
        ("id" = String, Path, description = "The endpoint's id (`wh_…`)."),
        ("tenant_id" = TenantId, Query, description = "The tenant."),
    ),
    responses(
        (status = 200, description = "The endpoint", body = WebhookEndpointView),
        (status = 400, description = "Missing `tenant_id`", body = ErrorResponse),
        (status = 401, description = "No or invalid service token", body = ErrorResponse),
        (status = 403, description = "Another tenant (`forbidden_tenant`)", body = ErrorResponse),
        (status = 404, description = "No such endpoint in this tenant", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security((), ("bearer" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn get_webhook() {}

/// Change a webhook endpoint: its URL, description, filter, or whether it's
/// enabled. Checked like a new one.
#[utoipa::path(
    patch, path = "/v1/webhooks/{id}", tag = "webhooks", operation_id = "updateWebhook",
    params(
        ("id" = String, Path, description = "The endpoint's id (`wh_…`)."),
        ("tenant_id" = TenantId, Query, description = "The tenant."),
    ),
    request_body = WebhookEndpointPatch,
    responses(
        (status = 200, description = "The endpoint as it now is", body = WebhookEndpointView),
        (status = 400, description = "Missing `tenant_id`", body = ErrorResponse),
        (status = 401, description = "No or invalid service token", body = ErrorResponse),
        (status = 403, description = "Another tenant (`forbidden_tenant`)", body = ErrorResponse),
        (status = 404, description = "No such endpoint in this tenant", body = ErrorResponse),
        (status = 422, description = "A URL or filter the server refuses, a bad body", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security((), ("bearer" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn update_webhook() {}

/// Delete a webhook endpoint. Its pending deliveries then fail.
#[utoipa::path(
    delete, path = "/v1/webhooks/{id}", tag = "webhooks", operation_id = "deleteWebhook",
    params(
        ("id" = String, Path, description = "The endpoint's id (`wh_…`)."),
        ("tenant_id" = TenantId, Query, description = "The tenant."),
    ),
    responses(
        (status = 204, description = "Deleted"),
        (status = 400, description = "Missing `tenant_id`", body = ErrorResponse),
        (status = 401, description = "No or invalid service token", body = ErrorResponse),
        (status = 403, description = "Another tenant (`forbidden_tenant`)", body = ErrorResponse),
        (status = 404, description = "No such endpoint in this tenant", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security((), ("bearer" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn delete_webhook() {}

/// Replace the signing secret. The old one keeps signing too for
/// `grace_secs`, so receivers can switch without missing deliveries.
#[utoipa::path(
    post, path = "/v1/webhooks/{id}/rotate-secret", tag = "webhooks", operation_id = "rotateWebhookSecret",
    params(
        ("id" = String, Path, description = "The endpoint's id (`wh_…`)."),
        ("tenant_id" = TenantId, Query, description = "The tenant."),
    ),
    request_body(content = Option<RotateSecret>, description = "Optional."),
    responses(
        (status = 200, description = "The endpoint with its new secret", body = WebhookEndpointWithSecret),
        (status = 400, description = "Missing `tenant_id`", body = ErrorResponse),
        (status = 401, description = "No or invalid service token", body = ErrorResponse),
        (status = 403, description = "Another tenant (`forbidden_tenant`)", body = ErrorResponse),
        (status = 404, description = "No such endpoint in this tenant", body = ErrorResponse),
        (status = 422, description = "A bad body", body = ErrorResponse),
        (status = 503, description = "Temporarily unavailable", body = ErrorResponse),
    ),
    security((), ("bearer" = [])),
)]
#[allow(dead_code, reason = "OpenAPI stub; the router serves this route")]
fn rotate_webhook_secret() {}
