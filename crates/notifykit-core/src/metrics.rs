//! Engine metrics.
//!
//! Recorded through the [`metrics`] facade: free when the application
//! installs no recorder, and exported by whatever recorder it does install
//! (the server uses Prometheus). Call [`describe`] once after installing a
//! recorder to attach help text and units.
//!
//! No metric carries a tenant or user label: those are unbounded and would
//! overwhelm a time-series database.

use std::time::Duration;

use chrono::Utc;
use metrics::{Unit, describe_counter, describe_gauge, describe_histogram};
use notifykit_types::{DeliveryMode, NotificationEvent};

/// Histogram buckets for every `*_seconds` metric, in seconds. They include
/// 0.05 and 0.2, the design targets for internal routing and end-to-end p99,
/// so `le="0.05"` / `le="0.2"` give the share of events within target.
/// Configure your exporter with these: without buckets, the Prometheus
/// exporter renders histograms as summaries, which can't be aggregated
/// across nodes.
pub const LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

pub const CONNECTIONS_ACTIVE: &str = "notifykit_connections_active";
pub const CONNECTIONS_OPENED_TOTAL: &str = "notifykit_connections_opened_total";
pub const CONNECTIONS_EVICTED_TOTAL: &str = "notifykit_connections_evicted_total";
pub const CONNECTIONS_REJECTED_TOTAL: &str = "notifykit_connections_rejected_total";
pub const NOTIFICATIONS_ACCEPTED_TOTAL: &str = "notifykit_notifications_accepted_total";
pub const NOTIFICATIONS_REJECTED_TOTAL: &str = "notifykit_notifications_rejected_total";
pub const SEND_DURATION_SECONDS: &str = "notifykit_send_duration_seconds";
pub const EVENTS_DISPATCHED_TOTAL: &str = "notifykit_events_dispatched_total";
pub const DELIVERIES_TOTAL: &str = "notifykit_deliveries_total";
pub const DELIVERY_LATENCY_SECONDS: &str = "notifykit_delivery_latency_seconds";
pub const BROKER_GAPS_TOTAL: &str = "notifykit_broker_gaps_total";
pub const STORE_DURATION_SECONDS: &str = "notifykit_store_duration_seconds";
pub const STORE_ERRORS_TOTAL: &str = "notifykit_store_errors_total";
pub const RELAY_LEADER: &str = "notifykit_relay_leader";
pub const RELAY_PUBLISHED_TOTAL: &str = "notifykit_relay_published_total";
pub const RELAY_LAG_SECONDS: &str = "notifykit_relay_lag_seconds";
pub const RELAY_ERRORS_TOTAL: &str = "notifykit_relay_errors_total";
pub const PRUNED_TOTAL: &str = "notifykit_pruned_total";
pub const CHANNEL_DISPATCHED_TOTAL: &str = "notifykit_channel_dispatched_total";
pub const CHANNEL_DELIVERIES_TOTAL: &str = "notifykit_channel_deliveries_total";
pub const CHANNEL_ATTEMPT_SECONDS: &str = "notifykit_channel_attempt_seconds";
pub const CHANNEL_QUEUE_LAG_SECONDS: &str = "notifykit_channel_queue_lag_seconds";
pub const CHANNEL_WORKER_ERRORS_TOTAL: &str = "notifykit_channel_worker_errors_total";

/// Registers help text and units for the engine's metrics.
pub fn describe() {
    describe_gauge!(CONNECTIONS_ACTIVE, "Live client connections on this node.");
    describe_counter!(
        CONNECTIONS_OPENED_TOTAL,
        "Client connections opened on this node."
    );
    describe_counter!(
        CONNECTIONS_EVICTED_TOTAL,
        "Connections closed because their queue was full (slow consumers)."
    );
    describe_counter!(
        CONNECTIONS_REJECTED_TOTAL,
        "Connections refused, by reason (`tenant_limit`: the tenant's connection limit)."
    );
    describe_counter!(
        NOTIFICATIONS_ACCEPTED_TOTAL,
        "Notifications accepted by `send`, by delivery mode and outcome (created, duplicate)."
    );
    describe_counter!(
        NOTIFICATIONS_REJECTED_TOTAL,
        "Notifications `send` refused, by reason."
    );
    describe_histogram!(
        SEND_DURATION_SECONDS,
        Unit::Seconds,
        "Time `send` took, by delivery mode."
    );
    describe_counter!(
        EVENTS_DISPATCHED_TOTAL,
        "Events this node received from the broker and fanned out locally."
    );
    describe_counter!(DELIVERIES_TOTAL, "Events queued to local connections.");
    describe_histogram!(
        DELIVERY_LATENCY_SECONDS,
        Unit::Seconds,
        "From notification creation to fan-out on this node, by delivery mode. Includes \
         storage, the outbox relay and the broker hop; across nodes it includes clock skew."
    );
    describe_counter!(
        BROKER_GAPS_TOTAL,
        "Times the broker reported possibly lost events (lagged, interrupted); each one \
         makes every connection re-read the store."
    );
    describe_histogram!(
        STORE_DURATION_SECONDS,
        Unit::Seconds,
        "Store calls, by operation."
    );
    describe_counter!(STORE_ERRORS_TOTAL, "Failed store calls, by operation.");
    describe_gauge!(
        RELAY_LEADER,
        "1 if this node holds the outbox relay lease and publishes durable events."
    );
    describe_counter!(
        RELAY_PUBLISHED_TOTAL,
        "Durable events published by the relay."
    );
    describe_histogram!(
        RELAY_LAG_SECONDS,
        Unit::Seconds,
        "From notification creation to relay publish: how far behind the relay is."
    );
    describe_counter!(
        RELAY_ERRORS_TOTAL,
        "Relay failures, by stage (acquire, read, publish, commit)."
    );
    describe_counter!(PRUNED_TOTAL, "Notifications deleted by retention.");
    describe_counter!(
        CHANNEL_DISPATCHED_TOTAL,
        "Notifications dispatched to an external channel, by channel."
    );
    describe_counter!(
        CHANNEL_DELIVERIES_TOTAL,
        "External delivery attempts, by channel and outcome (delivered, retry, failed, gone)."
    );
    describe_histogram!(
        CHANNEL_ATTEMPT_SECONDS,
        Unit::Seconds,
        "Time one external delivery attempt took, by channel."
    );
    describe_histogram!(
        CHANNEL_QUEUE_LAG_SECONDS,
        Unit::Seconds,
        "From a delivery becoming due to a worker picking it up, by channel: the queue lag."
    );
    describe_counter!(
        CHANNEL_WORKER_ERRORS_TOTAL,
        "Delivery worker failures, by stage: failed store calls (dispatch, claim, complete), channels that could not route a notification (destinations) and attempt tasks that panicked (attempt)."
    );
}

/// Seconds since `event` was created; 0 if clocks disagree the other way.
pub(crate) fn age_seconds(event: &NotificationEvent) -> f64 {
    (Utc::now() - event.created_at())
        .to_std()
        .map_or(0.0, |age| age.as_secs_f64())
}

pub(crate) fn delivery_label(mode: DeliveryMode) -> &'static str {
    match mode {
        DeliveryMode::Durable => "durable",
        DeliveryMode::Ephemeral => "ephemeral",
    }
}

/// Times a store call and counts its failures.
pub(crate) async fn store_call<T, E>(
    operation: &'static str,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let started = std::time::Instant::now();
    let result =
        tracing::Instrument::instrument(call, tracing::info_span!("notifykit.store", operation))
            .await;
    metrics::histogram!(STORE_DURATION_SECONDS, "operation" => operation).record(started.elapsed());
    if result.is_err() {
        metrics::counter!(STORE_ERRORS_TOTAL, "operation" => operation).increment(1);
    }
    result
}

pub(crate) fn record_duration(
    name: &'static str,
    label: &'static str,
    value: &'static str,
    elapsed: Duration,
) {
    metrics::histogram!(name, label => value).record(elapsed);
}
