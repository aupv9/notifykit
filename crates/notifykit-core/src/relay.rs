//! Publishes committed durable events from an [`Outbox`] to the broker.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};

use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::{EventBroker, Outbox, metrics as m};

/// Held while this node relays. Dropping it, on every way out of the
/// leading loop (lease lost, shutdown), reports the node as standby again,
/// so a stopped node never keeps claiming leadership in `relay_status()` or
/// in the `notifykit_relay_leader` gauge.
struct Leading<'a>(&'a AtomicU8);

impl<'a> Leading<'a> {
    fn start(status: &'a AtomicU8) -> Self {
        RelayStatus::Leading.store(status);
        metrics::gauge!(m::RELAY_LEADER).set(1.0);
        Self(status)
    }
}

impl Drop for Leading<'_> {
    fn drop(&mut self) {
        RelayStatus::Standby.store(self.0);
        metrics::gauge!(m::RELAY_LEADER).set(0.0);
    }
}

fn relay_error(stage: &'static str) {
    metrics::counter!(m::RELAY_ERRORS_TOTAL, "stage" => stage).increment(1);
}

/// What this node's relay is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayStatus {
    /// The store has no outbox. Durable events are published by the node
    /// that accepts them.
    Inline,
    /// Another node holds the relay lease, or this node is waiting to get it.
    Standby,
    /// This node publishes durable events for every node.
    Leading,
    /// This node never relays: it isn't a worker (see `Roles`).
    Disabled,
}

impl RelayStatus {
    pub(crate) fn load(cell: &AtomicU8) -> Self {
        match cell.load(Ordering::Relaxed) {
            0 => Self::Inline,
            1 => Self::Standby,
            2 => Self::Leading,
            _ => Self::Disabled,
        }
    }

    pub(crate) fn store(self, cell: &AtomicU8) {
        let value = match self {
            Self::Inline => 0,
            Self::Standby => 1,
            Self::Leading => 2,
            Self::Disabled => 3,
        };
        cell.store(value, Ordering::Relaxed);
    }
}

const BACKOFF_MIN: Duration = Duration::from_millis(100);
const BACKOFF_MAX: Duration = Duration::from_secs(5);

pub(crate) async fn run(
    outbox: Arc<dyn Outbox>,
    broker: Arc<dyn EventBroker>,
    status: Arc<AtomicU8>,
    shutdown: CancellationToken,
) {
    // Reported from the start: if no node ever wins the lease, the sum over
    // nodes is 0 rather than an absent series an alert can't see.
    metrics::gauge!(m::RELAY_LEADER).set(0.0);
    let mut backoff = BACKOFF_MIN;
    loop {
        RelayStatus::Standby.store(&status);
        let acquired = tokio::select! {
            () = shutdown.cancelled() => return,
            acquired = outbox.acquire() => acquired,
        };
        let mut lease = match acquired {
            Ok(lease) => lease,
            Err(err) => {
                warn!(%err, retry_in = ?backoff, "failed to acquire the relay lease");
                relay_error("acquire");
                if !pause(&shutdown, &mut backoff).await {
                    return;
                }
                continue;
            }
        };
        backoff = BACKOFF_MIN;
        let leading = Leading::start(&status);
        info!("relay lease acquired; this node publishes durable events");

        loop {
            let batch = tokio::select! {
                () = shutdown.cancelled() => return,
                batch = lease.next_batch() => batch,
            };
            let batch = match batch {
                Ok(batch) if batch.is_empty() => continue,
                Ok(batch) => batch,
                Err(err) => {
                    warn!(%err, "relay lease lost while reading the outbox");
                    relay_error("read");
                    break;
                }
            };

            // In order, and the whole batch again after a failure: anything
            // published twice is at or below the receivers' position and is
            // dropped there. Nothing is committed until every event is out.
            // Linked, not parented: one publish serves many notifications,
            // each with its own trace.
            let span = tracing::info_span!("notifykit.relay.publish", events = batch.len());
            for traceparent in batch.iter().filter_map(|event| event.trace_context()) {
                crate::trace::link(&span, traceparent);
            }
            let mut publish_backoff = BACKOFF_MIN;
            loop {
                match tracing::Instrument::instrument(broker.publish_batch(&batch), span.clone())
                    .await
                {
                    Ok(()) => break,
                    Err(err) => {
                        warn!(%err, retry_in = ?publish_backoff, "relay could not publish; retrying the batch");
                        relay_error("publish");
                        if !pause(&shutdown, &mut publish_backoff).await {
                            return;
                        }
                    }
                }
            }

            metrics::counter!(m::RELAY_PUBLISHED_TOTAL).increment(batch.len() as u64);
            for event in &batch {
                metrics::histogram!(m::RELAY_LAG_SECONDS).record(m::age_seconds(event));
            }

            if let Err(err) = lease.commit(&batch).await {
                // Not fatal for delivery: the next lease holder republishes
                // from the last stored checkpoint.
                warn!(%err, "relay lease lost while saving progress");
                relay_error("commit");
                break;
            }
        }

        drop(lease);
        drop(leading);
        if !pause(&shutdown, &mut backoff).await {
            return;
        }
    }
}

/// Sleeps for `backoff` (doubling it for next time). Returns `false` if the
/// engine shut down meanwhile.
async fn pause(shutdown: &CancellationToken, backoff: &mut Duration) -> bool {
    let delay = *backoff;
    *backoff = (*backoff * 2).min(BACKOFF_MAX);
    tokio::select! {
        () = shutdown.cancelled() => false,
        () = tokio::time::sleep(delay) => true,
    }
}
