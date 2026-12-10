//! HTTP metrics: a middleware recording every routed request.

use std::time::Instant;

use axum::{
    extract::{MatchedPath, Request},
    http::Method,
    middleware::Next,
    response::Response,
};
use metrics::{Unit, describe_counter, describe_histogram};

pub const HTTP_REQUESTS_TOTAL: &str = "notifykit_http_requests_total";
pub const HTTP_REQUEST_DURATION_SECONDS: &str = "notifykit_http_request_duration_seconds";

pub fn describe() {
    describe_counter!(
        HTTP_REQUESTS_TOTAL,
        "HTTP requests, by method, route and status."
    );
    describe_histogram!(
        HTTP_REQUEST_DURATION_SECONDS,
        Unit::Seconds,
        "Time to response headers, by method and route. For streams this is the time to \
         open them, not their lifetime."
    );
}

/// Records `notifykit_http_requests_total` and
/// `notifykit_http_request_duration_seconds`.
///
/// Install with `Router::route_layer(axum::middleware::from_fn(track_http))`
/// so it runs after routing: the `route` label is then the route template
/// (`/v1/inbox/{id}/read`), never the concrete path, which would give every
/// notification id its own time series.
pub async fn track_http(request: Request, next: Next) -> Response {
    let route = request
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "unmatched".to_owned(), |path| path.as_str().to_owned());
    let method = method_label(request.method());
    let started = Instant::now();
    let response = next.run(request).await;
    metrics::counter!(
        HTTP_REQUESTS_TOTAL,
        "method" => method,
        "route" => route.clone(),
        "status" => response.status().as_u16().to_string()
    )
    .increment(1);
    metrics::histogram!(HTTP_REQUEST_DURATION_SECONDS, "method" => method, "route" => route)
        .record(started.elapsed());
    response
}

/// Clients can send any method name; only standard ones become labels.
fn method_label(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::PATCH => "PATCH",
        Method::DELETE => "DELETE",
        Method::HEAD => "HEAD",
        Method::OPTIONS => "OPTIONS",
        _ => "other",
    }
}
