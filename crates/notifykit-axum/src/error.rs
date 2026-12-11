use std::time::Duration;

use axum::{
    Json,
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;

#[derive(Serialize)]
struct ErrorBody<'a> {
    error: &'a str,
    message: String,
}

/// Uniform JSON error body: `{"error": "<code>", "message": "<detail>"}`.
pub(crate) fn json_error(status: StatusCode, code: &str, message: impl ToString) -> Response {
    (
        status,
        Json(ErrorBody {
            error: code,
            message: message.to_string(),
        }),
    )
        .into_response()
}

/// How long a client refused for its tenant's connection limit should wait:
/// connections close at no predictable time, and the retry may land on
/// another node.
pub(crate) const CONNECTION_RETRY_AFTER: Duration = Duration::from_secs(5);

/// `429 Too Many Requests` with `Retry-After` in whole seconds (rounded up,
/// at least 1).
pub(crate) fn too_many(code: &str, message: impl ToString, retry_after: Duration) -> Response {
    let mut response = json_error(StatusCode::TOO_MANY_REQUESTS, code, message);
    let seconds = retry_after.as_secs() + u64::from(retry_after.subsec_nanos() > 0);
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from(seconds.max(1)));
    response
}
