//! What a new connection costs before its first byte. `axum::serve` gives
//! every connection its own copy of the router (`Router::with_state(())`,
//! which clones each handler), so handlers must be cheap to clone: an owned
//! OpenAPI document once made every open SSE stream cost about 1 MB.

#![expect(
    clippy::unwrap_used,
    reason = "test setup helpers: a failed step should fail the test"
)]

use std::{alloc::System, sync::Arc};

use axum::Router;
use notifykit_axum::{
    InsecureDevAuthenticator, delivery_report_router, devices_router, inbox_router,
    openapi::openapi_router, publish_router, stream_router, webhooks_router, websocket_router,
};
use notifykit_broker_memory::MemoryBroker;
use notifykit_core::{
    NotificationStore, NotifyKit,
    webhooks::{WebhookAdmin, WebhookPolicy},
};
use notifykit_storage_memory::MemoryStore;
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

/// Every router, as the standalone server mounts them.
async fn app() -> Router {
    let store = MemoryStore::default();
    let admin = WebhookAdmin::new(store.webhook_endpoints().unwrap(), WebhookPolicy::default());
    let notify = NotifyKit::builder()
        .broker(MemoryBroker::default())
        .storage(store)
        .build()
        .await
        .unwrap();
    let auth = Arc::new(InsecureDevAuthenticator);
    Router::new().nest(
        "/v1",
        publish_router(notify.clone(), auth.clone())
            .merge(stream_router(notify.clone(), auth.clone()))
            .merge(websocket_router(notify.clone(), auth.clone()))
            .merge(inbox_router(notify.clone(), auth.clone()))
            .merge(devices_router(notify.clone(), auth.clone()))
            .merge(delivery_report_router(notify, auth.clone()))
            .merge(webhooks_router(admin, auth))
            .merge(openapi_router()),
    )
}

// One test in this binary: the allocation counters are process-wide.
#[tokio::test]
async fn a_connection_gets_the_router_cheaply() {
    let app = app().await;
    // What `axum::serve` does for each accepted connection. No await below,
    // so no other task allocates meanwhile.
    const CONNECTIONS: usize = 100;
    let region = Region::new(GLOBAL);
    let routers: Vec<Router> = (0..CONNECTIONS)
        .map(|_| app.clone().with_state(()))
        .collect();
    let per_connection = region.change().bytes_allocated / CONNECTIONS;
    drop(routers);
    assert!(
        per_connection < 32 * 1024,
        "each connection allocates {per_connection} bytes for its router"
    );
}
