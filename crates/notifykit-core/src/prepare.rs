use std::sync::Arc;

use chrono::Utc;
use notifykit_types::{DeliveryMode, Notification, NotificationEvent, NotificationId, Target};

use crate::SendError;

/// A validated notification, stamped with its id and creation time, not yet
/// stored or sent.
///
/// [`NotifyKit::send`](crate::NotifyKit::send) prepares internally. Preparing
/// yourself lets you store a notification some other way, e.g. inside your
/// own database transaction (see `PostgresStore::send_in`), with exactly the
/// same validation rules.
#[derive(Debug, Clone)]
pub struct PreparedNotification {
    event: NotificationEvent,
    delivery_mode: DeliveryMode,
    idempotency_key: Option<String>,
}

impl PreparedNotification {
    pub fn new(notification: Notification, max_payload_bytes: usize) -> Result<Self, SendError> {
        notification.validate()?;
        let size = notification.payload.get().len();
        if size > max_payload_bytes {
            return Err(SendError::PayloadTooLarge {
                size,
                limit: max_payload_bytes,
            });
        }

        let Notification {
            tenant,
            mut target,
            event_type,
            delivery_mode,
            idempotency_key,
            payload,
            channels,
        } = notification;
        if let Target::Users { ids } = &mut target {
            ids.sort_unstable();
            ids.dedup();
        }
        Ok(Self {
            event: NotificationEvent::new(
                NotificationId::new(),
                tenant,
                target,
                event_type,
                Utc::now(),
                payload,
            )
            // Prepared inside the caller's span (or `send`'s): that span is
            // where this notification's trace starts.
            .with_trace_context(crate::trace::current())
            // What it asks for is kept even when prepared without an engine
            // (to store it in a caller's transaction); the engine's
            // `prepare` also routes it to subscriptions such as webhooks.
            .with_channels(channels.filter(|c| !c.is_empty()).map(Arc::new)),
            delivery_mode,
            idempotency_key,
        })
    }

    pub fn event(&self) -> &NotificationEvent {
        &self.event
    }

    pub fn delivery_mode(&self) -> DeliveryMode {
        self.delivery_mode
    }

    pub fn idempotency_key(&self) -> Option<&str> {
        self.idempotency_key.as_deref()
    }

    pub(crate) fn try_map_event<E>(
        mut self,
        map: impl FnOnce(NotificationEvent) -> Result<NotificationEvent, E>,
    ) -> Result<Self, E> {
        self.event = map(self.event)?;
        Ok(self)
    }

    pub fn into_parts(self) -> (NotificationEvent, DeliveryMode, Option<String>) {
        (self.event, self.delivery_mode, self.idempotency_key)
    }
}

#[cfg(test)]
mod tests {
    use notifykit_types::ValidationError;
    use serde_json::json;

    use super::*;

    fn notification(target: Target, payload: serde_json::Value) -> Notification {
        Notification::builder()
            .tenant("t")
            .target(target)
            .event_type("TEST")
            .durable()
            .idempotency_key("k")
            .payload(payload)
            .build()
            .unwrap()
    }

    #[test]
    fn dedups_targets_and_keeps_the_rest() {
        let prepared = PreparedNotification::new(
            notification(Target::users(["b", "a", "b"]), json!({})),
            1024,
        )
        .unwrap();
        assert_eq!(prepared.event().target(), &Target::users(["a", "b"]));
        assert_eq!(prepared.delivery_mode(), DeliveryMode::Durable);
        assert_eq!(prepared.idempotency_key(), Some("k"));
        assert_eq!(prepared.event().cursor(), None);
    }

    #[test]
    fn enforces_validation_and_payload_limit() {
        let mut bad = notification(Target::user("u"), json!({}));
        bad.tenant = "bad:tenant".into();
        assert!(matches!(
            PreparedNotification::new(bad, 1024),
            Err(SendError::Invalid(ValidationError::InvalidChar { .. }))
        ));
        assert!(matches!(
            PreparedNotification::new(notification(Target::user("u"), json!({"x": "y"})), 4),
            Err(SendError::PayloadTooLarge { limit: 4, .. })
        ));
    }
}
