use std::sync::{Arc, OnceLock};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::{Channels, Cursor, DeliveryMode, EventType, NotificationId, Target, TenantId};

/// An accepted notification travelling through brokers, stores and
/// connection queues.
///
/// Events are immutable once shared and are passed around as
/// `Arc<NotificationEvent>`, so fanning out to N connections costs N pointer
/// copies, not N payload copies. The client-facing JSON is serialized lazily
/// at most once per event and reused by every connection.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NotificationEvent {
    id: NotificationId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cursor: Option<Cursor>,
    tenant: TenantId,
    target: Target,
    event_type: EventType,
    created_at: DateTime<Utc>,
    payload: Box<RawValue>,
    /// W3C `traceparent` of the span that accepted the notification, so the
    /// relay and every node that delivers it continue the same trace.
    /// Never sent to clients.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trace_context: Option<String>,
    /// `Some` when the notification goes out through external channels
    /// (possibly with nothing requested, for webhooks). Kept by stores, never
    /// sent to brokers or clients.
    #[serde(skip)]
    channels: Option<Arc<Channels>>,
    #[serde(skip)]
    client_json: OnceLock<Box<str>>,
}

/// What a client receives as the event body.
#[derive(Serialize)]
struct ClientView<'a> {
    id: NotificationId,
    #[serde(skip_serializing_if = "Option::is_none")]
    cursor: Option<Cursor>,
    #[serde(rename = "type")]
    event_type: &'a EventType,
    created_at: &'a DateTime<Utc>,
    payload: &'a RawValue,
}

impl NotificationEvent {
    /// A new, not-yet-persisted event (no cursor).
    pub fn new(
        id: NotificationId,
        tenant: TenantId,
        target: Target,
        event_type: EventType,
        created_at: DateTime<Utc>,
        payload: Box<RawValue>,
    ) -> Self {
        Self {
            id,
            cursor: None,
            tenant,
            target,
            event_type,
            created_at,
            payload,
            trace_context: None,
            channels: None,
            client_json: OnceLock::new(),
        }
    }

    /// Marks the notification for external delivery, with what it asked for.
    pub fn with_channels(mut self, channels: Option<Arc<Channels>>) -> Self {
        self.channels = channels;
        self
    }

    /// `Some` if the notification goes out through external channels.
    pub fn channels(&self) -> Option<&Arc<Channels>> {
        self.channels.as_ref()
    }

    /// Attaches the trace this notification belongs to.
    pub fn with_trace_context(mut self, trace_context: Option<String>) -> Self {
        self.trace_context = trace_context;
        self
    }

    pub fn trace_context(&self) -> Option<&str> {
        self.trace_context.as_deref()
    }

    /// Stamps the durable position assigned by a store.
    pub fn with_cursor(mut self, cursor: Cursor) -> Self {
        self.cursor = Some(cursor);
        self.client_json = OnceLock::new();
        self
    }

    pub fn id(&self) -> NotificationId {
        self.id
    }

    /// `Some` for durable events that have been persisted, `None` for ephemeral ones.
    pub fn cursor(&self) -> Option<Cursor> {
        self.cursor
    }

    pub fn is_durable(&self) -> bool {
        self.cursor.is_some()
    }

    /// [`DeliveryMode::Durable`] for persisted events (those with a cursor),
    /// [`DeliveryMode::Ephemeral`] otherwise.
    pub fn delivery_mode(&self) -> DeliveryMode {
        if self.is_durable() {
            DeliveryMode::Durable
        } else {
            DeliveryMode::Ephemeral
        }
    }

    pub fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    pub fn target(&self) -> &Target {
        &self.target
    }

    pub fn event_type(&self) -> &EventType {
        &self.event_type
    }

    pub fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }

    pub fn payload(&self) -> &RawValue {
        &self.payload
    }

    /// The JSON document sent to clients:
    /// `{"id","cursor"?,"type","created_at","payload"}`.
    ///
    /// Computed on first use and cached, so a broadcast to 100k connections
    /// serializes once.
    #[expect(
        clippy::expect_used,
        reason = "ClientView holds only strings, numbers and already-valid JSON: serializing it cannot fail"
    )]
    pub fn client_json(&self) -> &str {
        self.client_json.get_or_init(|| {
            let view = ClientView {
                id: self.id,
                cursor: self.cursor,
                event_type: &self.event_type,
                created_at: &self.created_at,
                payload: &self.payload,
            };
            serde_json::to_string(&view)
                .expect("ClientView serialization cannot fail")
                .into_boxed_str()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> NotificationEvent {
        NotificationEvent::new(
            NotificationId::new(),
            TenantId::new("t"),
            Target::user("u"),
            EventType::new("ORDER_COMPLETED"),
            Utc::now(),
            serde_json::value::to_raw_value(&serde_json::json!({"order_id": "SO123"})).unwrap(),
        )
    }

    #[test]
    fn client_json_shape() {
        let event = sample().with_cursor(Cursor::new(9));
        let value: serde_json::Value = serde_json::from_str(event.client_json()).unwrap();
        assert_eq!(value["type"], "ORDER_COMPLETED");
        assert_eq!(value["cursor"], "9");
        assert_eq!(value["payload"]["order_id"], "SO123");
        assert_eq!(value["id"], event.id().to_string());
        assert!(
            value.get("tenant").is_none(),
            "tenant is not leaked to clients"
        );
        let traced = sample().with_trace_context(Some(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
        ));
        assert!(
            !traced.client_json().contains("4bf92f"),
            "trace context stays internal"
        );
    }

    #[test]
    fn with_cursor_invalidates_cached_json() {
        let event = sample();
        assert!(!event.client_json().contains("cursor"));
        let event = event.with_cursor(Cursor::new(1));
        assert!(event.client_json().contains(r#""cursor":"1""#));
    }

    #[test]
    fn round_trips_through_a_broker_encoding() {
        let event = sample()
            .with_cursor(Cursor::new(3))
            .with_trace_context(Some(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
            ));
        let bytes = serde_json::to_vec(&event).unwrap();
        let back: NotificationEvent = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(back.id(), event.id());
        assert_eq!(back.cursor(), Some(Cursor::new(3)));
        assert_eq!(back.trace_context(), event.trace_context());
        assert_eq!(back.client_json(), event.client_json());
    }

    #[test]
    fn channels_stay_internal() {
        let channels = Channels {
            push: Some(crate::PushMessage::new("Secret title", "body")),
            email: None,
        };
        let event = sample().with_channels(Some(Arc::new(channels)));
        assert!(!event.client_json().contains("Secret"));
        let wire = serde_json::to_string(&event).unwrap();
        assert!(!wire.contains("Secret"), "not carried by brokers: {wire}");
        let back: NotificationEvent = serde_json::from_str(&wire).unwrap();
        assert!(back.channels().is_none());
    }
}
