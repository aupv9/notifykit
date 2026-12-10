//! How brokers carry events between nodes: `{"v": 1, "event": {...}}`,
//! shared by every broker (Redis, NATS, Kafka) so they stay compatible.
//!
//! The version lets a rolling upgrade change the format: nodes skip versions
//! they don't understand instead of misreading them.

use notifykit_types::NotificationEvent;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

const VERSION: u8 = 1;

#[derive(Serialize)]
struct Outgoing<'a> {
    v: u8,
    event: &'a NotificationEvent,
}

#[derive(Deserialize)]
struct Incoming<'a> {
    v: u8,
    #[serde(borrow)]
    event: &'a RawValue,
}

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("malformed message: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unsupported message version {0}")]
    Version(u8),
}

pub fn encode(event: &NotificationEvent) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&Outgoing { v: VERSION, event })
}

pub fn decode(bytes: &[u8]) -> Result<NotificationEvent, DecodeError> {
    let incoming: Incoming<'_> = serde_json::from_slice(bytes)?;
    if incoming.v != VERSION {
        return Err(DecodeError::Version(incoming.v));
    }
    Ok(serde_json::from_str(incoming.event.get())?)
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use notifykit_types::{Cursor, EventType, NotificationId, Target, TenantId};

    use super::*;

    #[test]
    fn round_trip_preserves_the_event() {
        let event = NotificationEvent::new(
            NotificationId::new(),
            TenantId::new("t"),
            Target::users(["a", "b"]),
            EventType::new("ORDER_COMPLETED"),
            Utc::now(),
            RawValue::from_string(r#"{"order_id":"SO123"}"#.into()).unwrap(),
        )
        .with_cursor(Cursor::new(42));

        let decoded = decode(&encode(&event).unwrap()).unwrap();
        assert_eq!(decoded.id(), event.id());
        assert_eq!(decoded.cursor(), Some(Cursor::new(42)));
        assert_eq!(decoded.target(), event.target());
        assert_eq!(decoded.client_json(), event.client_json());
    }

    #[test]
    fn rejects_unknown_versions_and_garbage() {
        assert!(matches!(
            decode(br#"{"v":2,"event":{}}"#),
            Err(DecodeError::Version(2))
        ));
        assert!(matches!(decode(b"hello"), Err(DecodeError::Json(_))));
    }
}
