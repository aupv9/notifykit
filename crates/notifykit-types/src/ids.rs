use std::{fmt, sync::Arc};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::ValidationError;

/// Characters allowed in tenant and user ids.
///
/// `:` is excluded on purpose: it is the separator in routing keys
/// (`t:{tenant}:u:{user}`), so allowing it would make keys ambiguous.
/// Wildcards (`*`, `?`, `[`) and whitespace are excluded so ids can be embedded
/// in broker channel names and patterns without escaping.
fn is_identifier_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | '@')
}

/// Event types end up in the SSE `event:` field, so they must never contain
/// line breaks. The allowed set is stricter than that to keep them portable.
fn is_event_type_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.')
}

fn validate(
    field: &'static str,
    value: &str,
    max: usize,
    allowed: fn(char) -> bool,
) -> Result<(), ValidationError> {
    if value.is_empty() || value.len() > max {
        return Err(ValidationError::Length { field, max });
    }
    match value.chars().find(|ch| !allowed(*ch)) {
        Some(ch) => Err(ValidationError::InvalidChar { field, ch }),
        None => Ok(()),
    }
}

macro_rules! string_id {
    ($(#[$meta:meta])* $name:ident, field = $field:literal, max = $max:expr, allowed = $allowed:expr) => {
        $(#[$meta])*
        ///
        /// Construction is infallible so ids are cheap to build in code;
        /// call [`validate`](Self::validate) (or [`Notification::validate`](crate::Notification::validate))
        /// before trusting input that came from outside the process.
        #[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(Arc<str>);

        impl $name {
            /// Maximum length in bytes.
            pub const MAX_LEN: usize = $max;

            pub fn new(value: impl Into<Arc<str>>) -> Self {
                Self(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }

            pub fn validate(&self) -> Result<(), ValidationError> {
                validate($field, &self.0, Self::MAX_LEN, $allowed)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Debug::fmt(&*self.0, f)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl From<&str> for $name {
            fn from(value: &str) -> Self {
                Self::new(value)
            }
        }

        impl From<String> for $name {
            fn from(value: String) -> Self {
                Self::new(value)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }
    };
}

string_id!(
    /// Identifies an isolated tenant. Every notification and connection belongs to exactly one.
    TenantId, field = "tenant_id", max = 128, allowed = is_identifier_char
);

string_id!(
    /// Identifies an end user inside a tenant.
    UserId, field = "user_id", max = 128, allowed = is_identifier_char
);

string_id!(
    /// Application-defined event name, e.g. `ORDER_COMPLETED`.
    EventType, field = "event_type", max = 64, allowed = is_event_type_char
);

/// Globally unique notification id. UUIDv7, so ids sort by creation time.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NotificationId(Uuid);

impl NotificationId {
    /// Generates a new time-ordered id.
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    pub const fn as_uuid(&self) -> &Uuid {
        &self.0
    }
}

impl Default for NotificationId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for NotificationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl fmt::Display for NotificationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// A single end user, scoped to a tenant. This is the unit that connections
/// are registered under and that durable notifications are replayed for.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Recipient {
    pub tenant: TenantId,
    pub user: UserId,
}

impl Recipient {
    pub fn new(tenant: impl Into<TenantId>, user: impl Into<UserId>) -> Self {
        Self {
            tenant: tenant.into(),
            user: user.into(),
        }
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        self.tenant.validate()?;
        self.user.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_common_id_shapes() {
        for id in [
            "user-123",
            "a",
            "first.last@example.com",
            "0190f5a4-6e1b-7c3a",
        ] {
            assert_eq!(UserId::new(id).validate(), Ok(()), "{id}");
        }
    }

    #[test]
    fn rejects_routing_key_separator_and_wildcards() {
        for (id, ch) in [("a:b", ':'), ("a*", '*'), ("a b", ' '), ("a\nb", '\n')] {
            assert_eq!(
                TenantId::new(id).validate(),
                Err(ValidationError::InvalidChar {
                    field: "tenant_id",
                    ch
                })
            );
        }
    }

    #[test]
    fn rejects_empty_and_oversized() {
        let too_long = "x".repeat(UserId::MAX_LEN + 1);
        for id in ["", too_long.as_str()] {
            assert!(matches!(
                UserId::new(id).validate(),
                Err(ValidationError::Length { .. })
            ));
        }
    }

    #[test]
    fn event_type_cannot_break_sse_framing() {
        assert!(EventType::new("ORDER_COMPLETED").validate().is_ok());
        assert!(EventType::new("a\r\nevent: forged").validate().is_err());
        assert!(EventType::new("has@at").validate().is_err());
    }
}
