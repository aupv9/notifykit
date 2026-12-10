//! The engine's background tasks: dispatching broker events to
//! connections, and pruning expired notifications.

use std::{
    sync::{Arc, atomic::AtomicU8},
    time::Duration,
};

use chrono::Utc;
use futures_util::StreamExt;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::{
    BrokerError, ConnectionRegistry, EventStream, NotificationStore, RelayStatus, StorageError,
    metrics::{self as m, store_call},
};

pub(super) async fn prune_once(
    store: &dyn NotificationStore,
    retention: Duration,
) -> Result<u64, StorageError> {
    let retention = chrono::TimeDelta::from_std(retention)
        .map_err(|err| StorageError::Backend(Box::new(err)))?;
    let pruned = store_call("prune", store.prune(Utc::now() - retention)).await?;
    metrics::counter!(m::PRUNED_TOTAL).increment(pruned);
    Ok(pruned)
}

/// Only the node in charge prunes: the relay leader, or a node without an
/// outbox (single-node store). Standby nodes would just contend for the same
/// rows.
pub(super) async fn prune_loop(
    store: Arc<dyn NotificationStore>,
    relay_status: Arc<AtomicU8>,
    retention: Duration,
    interval: Duration,
    shutdown: CancellationToken,
) {
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = ticks.tick() => {}
        }
        if RelayStatus::load(&relay_status) == RelayStatus::Standby {
            continue;
        }
        match prune_once(store.as_ref(), retention).await {
            Ok(0) => {}
            Ok(pruned) => info!(pruned, ?retention, "pruned expired notifications"),
            Err(err) => warn!(%err, "pruning expired notifications failed"),
        }
    }
}

pub(super) async fn dispatch_loop(
    mut events: EventStream,
    registry: Arc<ConnectionRegistry>,
    shutdown: CancellationToken,
) {
    loop {
        let item = tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            item = events.next() => item,
        };
        match item {
            Some(Ok(event)) => {
                // A child of the span that accepted the notification, even
                // when that was another node, minutes ago, through the relay.
                let span = tracing::info_span!(
                    "notifykit.dispatch",
                    notification.id = %event.id(),
                    delivered = tracing::field::Empty,
                );
                if let Some(traceparent) = event.trace_context() {
                    crate::trace::continue_from(&span, traceparent);
                }
                let outcome = span.in_scope(|| registry.dispatch(&event));
                span.record("delivered", outcome.delivered);
                let delivery = m::delivery_label(event.delivery_mode());
                metrics::counter!(m::EVENTS_DISPATCHED_TOTAL).increment(1);
                metrics::counter!(m::DELIVERIES_TOTAL).increment(outcome.delivered as u64);
                metrics::histogram!(m::DELIVERY_LATENCY_SECONDS, "delivery" => delivery)
                    .record(m::age_seconds(&event));
                if outcome.evicted > 0 {
                    debug!(evicted = outcome.evicted, id = %event.id(), "disconnected slow consumers");
                }
            }
            Some(Err(err)) if err.is_gap() => {
                // We can't tell whose events were lost, so every connection
                // re-reads the store from its own position. Durable events are
                // recovered in place; ephemeral ones are gone.
                warn!(%err, "broker reported a gap; resyncing live connections from the store");
                let kind = match err {
                    BrokerError::Lagged { .. } => "lagged",
                    _ => "interrupted",
                };
                metrics::counter!(m::BROKER_GAPS_TOTAL, "kind" => kind).increment(1);
                registry.resync_all();
            }
            Some(Err(err)) => error!(%err, "broker subscription error"),
            None => {
                error!("broker subscription ended; closing all connections");
                shutdown.cancel();
                registry.close_all();
                break;
            }
        }
    }
}
