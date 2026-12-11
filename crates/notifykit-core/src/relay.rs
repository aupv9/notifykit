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
            let published = loop {
                match tracing::Instrument::instrument(broker.publish_batch(&batch), span.clone())
                    .await
                {
                    Ok(()) => break true,
                    Err(err) => {
                        warn!(%err, retry_in = ?publish_backoff, "relay could not publish; retrying the batch");
                        relay_error("publish");
                        if !pause(&shutdown, &mut publish_backoff).await {
                            return;
                        }
                        // Waiting on the broker isn't being frozen: keep the
                        // lease, or stop if another node took it meanwhile.
                        if let Err(err) = lease.keep_alive().await {
                            warn!(%err, "relay lease lost while the broker was failing");
                            relay_error("keep_alive");
                            break false;
                        }
                    }
                }
            };
            if !published {
                break;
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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, atomic::AtomicU8};

    use chrono::Utc;
    use notifykit_types::{EventType, NotificationEvent, NotificationId, Target, TenantId};
    use serde_json::value::RawValue;

    use super::*;
    use crate::{
        BrokerError, EventStream, OutboxLease, RoutingKey, RoutingPattern, StorageError,
        async_trait,
    };

    /// What the relay did to the lease, in order.
    type Log = Arc<Mutex<Vec<&'static str>>>;

    struct OneBatch {
        log: Log,
        /// `keep_alive` fails from this call on (the lease was taken over).
        lost_after: usize,
    }

    #[async_trait]
    impl Outbox for OneBatch {
        async fn acquire(&self) -> Result<Box<dyn OutboxLease>, StorageError> {
            Ok(Box::new(Lease {
                log: Arc::clone(&self.log),
                lost_after: self.lost_after,
                kept: 0,
                served: false,
            }))
        }
    }

    struct Lease {
        log: Log,
        lost_after: usize,
        kept: usize,
        served: bool,
    }

    #[async_trait]
    impl OutboxLease for Lease {
        async fn next_batch(&mut self) -> Result<Vec<Arc<NotificationEvent>>, StorageError> {
            if std::mem::replace(&mut self.served, true) {
                std::future::pending::<()>().await;
            }
            Ok(vec![Arc::new(NotificationEvent::new(
                NotificationId::new(),
                TenantId::new("t"),
                Target::user("alice"),
                EventType::new("TEST"),
                Utc::now(),
                RawValue::NULL.to_owned(),
            ))])
        }

        async fn commit(&mut self, _: &[Arc<NotificationEvent>]) -> Result<(), StorageError> {
            self.log.lock().unwrap().push("commit");
            Ok(())
        }

        async fn keep_alive(&mut self) -> Result<(), StorageError> {
            self.kept += 1;
            if self.kept > self.lost_after {
                self.log.lock().unwrap().push("lost");
                return Err(StorageError::Backend("taken over".into()));
            }
            self.log.lock().unwrap().push("keep_alive");
            Ok(())
        }
    }

    /// Fails the first `failures` publishes.
    struct Flaky {
        failures: Mutex<usize>,
    }

    #[async_trait]
    impl EventBroker for Flaky {
        async fn publish(
            &self,
            _: &RoutingKey,
            _: Arc<NotificationEvent>,
        ) -> Result<(), BrokerError> {
            let mut failures = self.failures.lock().unwrap();
            if *failures == 0 {
                return Ok(());
            }
            *failures -= 1;
            Err(BrokerError::Closed)
        }

        async fn subscribe(&self, _: &RoutingPattern) -> Result<EventStream, BrokerError> {
            Err(BrokerError::Closed)
        }
    }

    async fn relay(failures: usize, lost_after: usize) -> Vec<&'static str> {
        let log = Log::default();
        let outbox = Arc::new(OneBatch {
            log: Arc::clone(&log),
            lost_after,
        });
        let broker = Arc::new(Flaky {
            failures: Mutex::new(failures),
        });
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(run(
            outbox,
            broker,
            Arc::new(AtomicU8::new(0)),
            shutdown.clone(),
        ));
        // Paused time: the backoffs (0.1 + 0.2 + 0.4 s) pass at once.
        tokio::time::sleep(Duration::from_secs(5)).await;
        shutdown.cancel();
        task.await.unwrap();
        let log = log.lock().unwrap();
        log.clone()
    }

    #[tokio::test(start_paused = true)]
    async fn the_lease_is_kept_alive_while_the_broker_fails() {
        assert_eq!(
            relay(3, usize::MAX).await,
            ["keep_alive", "keep_alive", "keep_alive", "commit"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_lease_lost_while_the_broker_fails_ends_the_attempt() {
        // Lost at the second retry: no commit from this lease; the relay
        // goes back to acquiring and the next lease starts over.
        let log = relay(2, 1).await;
        assert_eq!(&log[..2], ["keep_alive", "lost"]);
        assert!(log[2..].contains(&"commit"), "{log:?}");
    }
}
