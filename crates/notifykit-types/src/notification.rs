use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::{Channels, EventType, TenantId, UserId, ValidationError};

/// Upper bound on `Target::Users` fan-out in a single request.
pub const MAX_TARGET_USERS: usize = 1_000;

/// Upper bound on idempotency key length in bytes.
pub const MAX_IDEMPOTENCY_KEY_LEN: usize = 255;

/// Who inside the tenant should receive a notification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Target {
    /// A single user: `{"type": "user", "id": "user-123"}`.
    User { id: UserId },
    /// A list of users: `{"type": "users", "ids": ["a", "b"]}`.
    Users { ids: Vec<UserId> },
    /// Every connected user of the tenant: `{"type": "broadcast"}`.
    Broadcast,
}

impl Target {
    pub fn user(id: impl Into<UserId>) -> Self {
        Self::User { id: id.into() }
    }

    pub fn users<I>(ids: I) -> Self
    where
        I: IntoIterator,
        I::Item: Into<UserId>,
    {
        Self::Users {
            ids: ids.into_iter().map(Into::into).collect(),
        }
    }

    pub fn broadcast() -> Self {
        Self::Broadcast
    }

    /// Whether `user` (already known to be in the right tenant) is addressed.
    pub fn includes(&self, user: &UserId) -> bool {
        match self {
            Self::User { id } => id == user,
            Self::Users { ids } => ids.contains(user),
            Self::Broadcast => true,
        }
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        match self {
            Self::User { id } => id.validate(),
            Self::Users { ids } => {
                if ids.is_empty() || ids.len() > MAX_TARGET_USERS {
                    return Err(ValidationError::TargetSize {
                        max: MAX_TARGET_USERS,
                    });
                }
                ids.iter().try_for_each(UserId::validate)
            }
            Self::Broadcast => Ok(()),
        }
    }
}

/// Delivery guarantee requested by the sender.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum DeliveryMode {
    /// Fire-and-forget to currently connected clients. Lost if nobody is
    /// connected or a client is too slow to keep up.
    #[default]
    Ephemeral,
    /// Persisted before delivery and replayable after reconnect.
    Durable,
}

/// A request to notify someone. This is the public input contract for both
/// the embedded API and `POST /v1/notifications`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct Notification {
    #[serde(rename = "tenant_id")]
    pub tenant: TenantId,
    pub target: Target,
    pub event_type: EventType,
    #[serde(default)]
    pub delivery_mode: DeliveryMode,
    /// Deduplicates retries within a tenant. Only honoured for durable
    /// notifications, since ephemeral ones are never stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(min_length = 1, max_length = 255))]
    pub idempotency_key: Option<String>,
    /// Application payload: any JSON value, delivered byte for byte.
    #[serde(default = "null_payload")]
    #[cfg_attr(feature = "openapi", schema(value_type = serde_json::Value))]
    pub payload: Box<RawValue>,
    /// External delivery besides streams and the inbox (durable only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channels: Option<Channels>,
}

fn null_payload() -> Box<RawValue> {
    RawValue::NULL.to_owned()
}

impl Notification {
    pub fn builder() -> NotificationBuilder {
        NotificationBuilder::default()
    }

    /// Checks everything that does not depend on engine configuration.
    /// Payload size limits are enforced by the engine.
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.tenant.validate()?;
        self.event_type.validate()?;
        self.target.validate()?;
        if let Some(channels) = self.channels.as_ref().filter(|c| !c.is_empty()) {
            if self.delivery_mode != DeliveryMode::Durable {
                return Err(ValidationError::ChannelsNeedDurable);
            }
            channels.validate()?;
        }
        if let Some(key) = &self.idempotency_key {
            if key.is_empty() || key.len() > MAX_IDEMPOTENCY_KEY_LEN {
                return Err(ValidationError::Length {
                    field: "idempotency_key",
                    max: MAX_IDEMPOTENCY_KEY_LEN,
                });
            }
            if let Some(ch) = key.chars().find(|ch| ch.is_control()) {
                return Err(ValidationError::InvalidChar {
                    field: "idempotency_key",
                    ch,
                });
            }
        }
        Ok(())
    }
}

/// Fluent builder for [`Notification`]. `build` validates the result.
#[derive(Debug, Default)]
pub struct NotificationBuilder {
    tenant: Option<TenantId>,
    target: Option<Target>,
    event_type: Option<EventType>,
    delivery_mode: DeliveryMode,
    idempotency_key: Option<String>,
    payload: Option<Result<Box<RawValue>, String>>,
    channels: Option<Channels>,
}

impl NotificationBuilder {
    pub fn tenant(mut self, tenant: impl Into<TenantId>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    pub fn target(mut self, target: Target) -> Self {
        self.target = Some(target);
        self
    }

    pub fn event_type(mut self, event_type: impl Into<EventType>) -> Self {
        self.event_type = Some(event_type.into());
        self
    }

    pub fn delivery_mode(mut self, mode: DeliveryMode) -> Self {
        self.delivery_mode = mode;
        self
    }

    pub fn durable(self) -> Self {
        self.delivery_mode(DeliveryMode::Durable)
    }

    pub fn ephemeral(self) -> Self {
        self.delivery_mode(DeliveryMode::Ephemeral)
    }

    pub fn idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// External delivery: a push to the recipients' devices, an email.
    /// Needs [`durable`](Self::durable).
    pub fn channels(mut self, channels: Channels) -> Self {
        self.channels = Some(channels);
        self
    }

    /// Serializes `payload` once, up front.
    pub fn payload(mut self, payload: impl Serialize) -> Self {
        self.payload = Some(serde_json::value::to_raw_value(&payload).map_err(|e| e.to_string()));
        self
    }

    pub fn build(self) -> Result<Notification, ValidationError> {
        let notification = Notification {
            tenant: self
                .tenant
                .ok_or(ValidationError::Missing { field: "tenant_id" })?,
            target: self
                .target
                .ok_or(ValidationError::Missing { field: "target" })?,
            event_type: self.event_type.ok_or(ValidationError::Missing {
                field: "event_type",
            })?,
            delivery_mode: self.delivery_mode,
            idempotency_key: self.idempotency_key,
            payload: match self.payload {
                Some(payload) => payload.map_err(ValidationError::Payload)?,
                None => null_payload(),
            },
            channels: self.channels,
        };
        notification.validate()?;
        Ok(notification)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn deserializes_the_documented_rest_contract() {
        let body = json!({
            "tenant_id": "company-001",
            "target": { "type": "user", "id": "user-123" },
            "event_type": "ORDER_COMPLETED",
            "delivery_mode": "durable",
            "idempotency_key": "order-SO123-completed",
            "payload": { "order_id": "SO123" }
        });
        let n: Notification = serde_json::from_value(body).unwrap();
        assert_eq!(n.tenant.as_str(), "company-001");
        assert_eq!(n.target, Target::user("user-123"));
        assert_eq!(n.delivery_mode, DeliveryMode::Durable);
        assert_eq!(n.payload.get(), r#"{"order_id":"SO123"}"#);
        assert_eq!(n.validate(), Ok(()));
    }

    #[test]
    fn defaults_to_ephemeral_with_null_payload() {
        let n: Notification = serde_json::from_str(
            r#"{"tenant_id":"t","target":{"type":"broadcast"},"event_type":"PING"}"#,
        )
        .unwrap();
        assert_eq!(n.delivery_mode, DeliveryMode::Ephemeral);
        assert_eq!(n.payload.get(), "null");
    }

    #[test]
    fn builder_validates() {
        let err = Notification::builder()
            .tenant("bad:tenant")
            .target(Target::user("u"))
            .event_type("X")
            .build()
            .unwrap_err();
        assert!(matches!(
            err,
            ValidationError::InvalidChar {
                field: "tenant_id",
                ..
            }
        ));

        let err = Notification::builder()
            .tenant("t")
            .target(Target::users(Vec::<String>::new()))
            .event_type("X")
            .build()
            .unwrap_err();
        assert!(matches!(err, ValidationError::TargetSize { .. }));

        assert_eq!(
            Notification::builder()
                .tenant("t")
                .event_type("X")
                .build()
                .unwrap_err(),
            ValidationError::Missing { field: "target" }
        );
    }

    #[test]
    fn channels_need_a_durable_notification() {
        let channels = Channels {
            push: Some(crate::PushMessage::new("Order completed", "SO123")),
            email: None,
        };
        let build = |durable: bool| {
            let builder = Notification::builder()
                .tenant("t")
                .target(Target::user("u"))
                .event_type("X")
                .channels(channels.clone());
            if durable { builder.durable() } else { builder }.build()
        };
        assert_eq!(
            build(false).unwrap_err(),
            ValidationError::ChannelsNeedDurable
        );
        assert_eq!(build(true).unwrap().channels, Some(channels));

        // An empty object asks for nothing, so it's fine anywhere.
        let n: Notification = serde_json::from_str(
            r#"{"tenant_id":"t","target":{"type":"broadcast"},"event_type":"PING","channels":{}}"#,
        )
        .unwrap();
        assert_eq!(n.validate(), Ok(()));
    }

    #[test]
    fn target_includes() {
        let alice = UserId::new("alice");
        assert!(Target::user("alice").includes(&alice));
        assert!(!Target::user("bob").includes(&alice));
        assert!(Target::users(["bob", "alice"]).includes(&alice));
        assert!(Target::broadcast().includes(&alice));
    }
}
