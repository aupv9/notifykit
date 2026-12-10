//! HTTP metrics labels. One test: the recorder is process-global.

use axum::{Router, body::Body, http::Request, middleware};
use metrics_exporter_prometheus::PrometheusBuilder;
use notifykit_axum::{InsecureDevAuthenticator, inbox_router, metrics::track_http};
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::NotifyKit;
use notifykit_storage_memory::MemoryStore;
use tower::ServiceExt;

#[tokio::test]
async fn routes_are_labelled_by_template_and_methods_are_bounded() {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::set_global_recorder(recorder).unwrap();

    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(MemoryStore::default())
        .build()
        .await
        .unwrap();
    let app = Router::new()
        .nest("/v1", inbox_router(notify, InsecureDevAuthenticator))
        .route_layer(middleware::from_fn(track_http));
    let call = |method: &str, uri: String| {
        let app = app.clone();
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("x-notifykit-tenant", "t")
            .header("x-notifykit-user", "alice")
            .body(Body::empty())
            .unwrap();
        async move { app.oneshot(request).await.unwrap().status().as_u16() }
    };

    let ids = [
        "0190f5a4-6e1b-7c3a-8f00-000000000001",
        "0190f5a4-6e1b-7c3a-8f00-000000000002",
        "0190f5a4-6e1b-7c3a-8f00-000000000003",
    ];
    for id in ids {
        assert_eq!(call("POST", format!("/v1/inbox/{id}/read")).await, 404);
    }
    assert_eq!(call("GET", "/v1/inbox".into()).await, 200);
    assert_eq!(call("BREW", "/v1/inbox".into()).await, 405);

    let text = handle.render();
    let has = |needle: &str| {
        text.lines()
            .any(|l| l.starts_with("notifykit_http_requests_total") && l.contains(needle))
    };
    assert!(text.contains("notifykit_http_requests_total{method=\"POST\",route=\"/v1/inbox/{id}/read\",status=\"404\"} 3"), "{text}");
    assert!(
        has(r#"method="GET",route="/v1/inbox",status="200""#),
        "{text}"
    );
    assert!(
        has(r#"method="other",route="/v1/inbox",status="405""#),
        "{text}"
    );
    for id in ids {
        assert!(
            !text.contains(id),
            "a concrete id leaked into labels: {text}"
        );
    }
    assert!(!text.contains("BREW"), "{text}");
}
