//! Accepting notifications: [`NotifyKit::send`] and
//! [`NotifyKit::prepare`].

use std::sync::Arc;

use notifykit_types::{DeliveryMode, Notification, NotificationEvent};
use tracing::{Instrument, warn};

use super::{NotifyKit, SendReceipt};
use crate::{
    BrokerError, PersistOutcome, PreparedNotification, RoutingKey, SendError,
    metrics::{self as m, store_call},
};

impl NotifyKit {
    /// Accepts a notification.
    ///
    /// * Ephemeral: published to connected clients; nothing is stored.
    /// * Durable: stored first, then published: by this call, or by the
    ///   outbox relay when the store has one. Once this returns `Ok` the
    ///   notification survives client disconnects and is replayed on resume,
    ///   even if live publishing failed.
    pub async fn send(&self, notification: Notification) -> Result<SendReceipt, SendError> {
        let started = std::time::Instant::now();
        let delivery = m::delivery_label(notification.delivery_mode);
        // Tenant and event type, never the user: traces may leave the
        // system (collectors, vendors), user ids are personal data.
        let span = tracing::info_span!(
            "notifykit.send",
            tenant = %notification.tenant,
            event_type = %notification.event_type,
            delivery,
            notification.id = tracing::field::Empty,
            duplicate = tracing::field::Empty,
        );
        let result = self
            .send_unmetered(notification)
            .instrument(span.clone())
            .await;
        if let Ok(receipt) = &result {
            span.record("notification.id", tracing::field::display(receipt.id));
            span.record("duplicate", receipt.duplicate);
        }
        match &result {
            Ok(receipt) => {
                let outcome = if receipt.duplicate {
                    "duplicate"
                } else {
                    "created"
                };
                metrics::counter!(
                    m::NOTIFICATIONS_ACCEPTED_TOTAL,
                    "delivery" => delivery,
                    "outcome" => outcome
                )
                .increment(1);
            }
            Err(err) => {
                let reason = match err {
                    SendError::RateLimited { .. } => "rate_limited",
                    SendError::Invalid(_) => "invalid",
                    SendError::PayloadTooLarge { .. } => "payload_too_large",
                    SendError::Storage(_) => "storage",
                    SendError::Broker(_) => "broker",
                    SendError::ShutDown => "shutdown",
                    SendError::NotDurable => "not_durable",
                    SendError::ChannelUnavailable(_) => "channel_unavailable",
                };
                metrics::counter!(m::NOTIFICATIONS_REJECTED_TOTAL, "reason" => reason).increment(1);
            }
        }
        m::record_duration(
            m::SEND_DURATION_SECONDS,
            "delivery",
            delivery,
            started.elapsed(),
        );
        result
    }

    async fn send_unmetered(&self, notification: Notification) -> Result<SendReceipt, SendError> {
        if !self.is_running() {
            return Err(SendError::ShutDown);
        }
        let (event, delivery_mode, idempotency_key) = self.prepare(notification)?.into_parts();
        self.inner
            .limiter
            .try_send(event.tenant())
            .map_err(|retry_after| SendError::RateLimited { retry_after })?;

        match delivery_mode {
            DeliveryMode::Ephemeral => {
                let id = event.id();
                self.publish(Arc::new(event)).await?;
                Ok(SendReceipt {
                    id,
                    cursor: None,
                    duplicate: false,
                })
            }
            DeliveryMode::Durable if self.inner.relayed => {
                // Committed is all we need: the relay publishes it in order.
                let dispatch = event.channels().is_some();
                let outcome = store_call(
                    "persist",
                    self.inner.store.persist(event, idempotency_key.as_deref()),
                )
                .await?;
                if dispatch {
                    self.inner.wake.queued();
                }
                Ok(outcome.receipt())
            }
            DeliveryMode::Durable => {
                let _ordered = self.inner.durable_order.lock().await;
                let dispatch = event.channels().is_some();
                let outcome = store_call(
                    "persist",
                    self.inner.store.persist(event, idempotency_key.as_deref()),
                )
                .await?;
                if dispatch {
                    self.inner.wake.queued();
                }
                match outcome {
                    PersistOutcome::Duplicate(original) => Ok(SendReceipt {
                        id: original.id(),
                        cursor: original.cursor(),
                        duplicate: true,
                    }),
                    PersistOutcome::Created(stored) => {
                        let receipt = SendReceipt {
                            id: stored.id(),
                            cursor: stored.cursor(),
                            duplicate: false,
                        };
                        if let Err(err) = self.publish(stored).await {
                            // Stored, so not lost: clients get it on resume.
                            warn!(%err, id = %receipt.id, "durable notification stored but live publish failed");
                        }
                        Ok(receipt)
                    }
                }
            }
        }
    }

    /// Validates and stamps a notification with this engine's limits,
    /// without storing or sending it.
    ///
    /// Durable notifications are also routed to this engine's channels:
    /// refused if they ask for one it doesn't have, marked for dispatch if
    /// any channel (a webhook subscription, say) takes them.
    pub fn prepare(&self, notification: Notification) -> Result<PreparedNotification, SendError> {
        let prepared =
            PreparedNotification::new(notification, self.inner.config.max_payload_bytes)?;
        if prepared.delivery_mode() != DeliveryMode::Durable {
            return Ok(prepared);
        }
        let channels = &self.inner.channels;
        prepared.try_map_event(|event| channels.route(event))
    }

    async fn publish(&self, event: Arc<NotificationEvent>) -> Result<(), BrokerError> {
        let key = RoutingKey::for_event(&event);
        self.inner
            .broker
            .publish(&key, event)
            .instrument(tracing::info_span!("notifykit.publish"))
            .await
    }
}
