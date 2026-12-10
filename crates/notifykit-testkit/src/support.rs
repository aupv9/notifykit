//! Shared helpers.

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use notifykit_types::{EventType, NotificationEvent, NotificationId, Target, TenantId};
use serde_json::value::RawValue;

/// How long anything may take to show up.
pub(crate) const WAIT: Duration = Duration::from_secs(15);

/// How long to watch for something that must not show up.
pub(crate) const QUIET: Duration = Duration::from_millis(500);

/// A tenant no other check (or run) uses.
pub(crate) fn tenant(label: &str) -> TenantId {
    let id = NotificationId::new().as_uuid().simple().to_string();
    TenantId::new(format!("kit-{label}-{}", &id[id.len() - 12..]))
}

/// Now, to the millisecond: what every store keeps exactly.
pub(crate) fn now() -> DateTime<Utc> {
    DateTime::from_timestamp_millis(Utc::now().timestamp_millis()).unwrap()
}

/// A notification of `tenant` with `{"n": n}` as payload.
pub(crate) fn event(tenant: &TenantId, target: Target, n: u64) -> NotificationEvent {
    event_at(tenant, target, n, now())
}

pub(crate) fn event_at(
    tenant: &TenantId,
    target: Target,
    n: u64,
    created_at: DateTime<Utc>,
) -> NotificationEvent {
    NotificationEvent::new(
        NotificationId::new(),
        tenant.clone(),
        target,
        EventType::new("KIT_EVENT"),
        created_at,
        RawValue::from_string(format!(r#"{{"n":{n}}}"#)).unwrap(),
    )
}

/// The `n` of a payload made by [`event`].
pub(crate) fn n<E: std::borrow::Borrow<NotificationEvent>>(event: &E) -> u64 {
    let payload: serde_json::Value = serde_json::from_str(event.borrow().payload().get()).unwrap();
    payload["n"].as_u64().unwrap()
}

/// A time limit for retrying something until it shows up.
pub(crate) struct Deadline {
    at: tokio::time::Instant,
    what: &'static str,
}

impl Deadline {
    /// [`WAIT`] from now, for `what`.
    pub(crate) fn new(what: &'static str) -> Self {
        Self {
            at: tokio::time::Instant::now() + WAIT,
            what,
        }
    }

    /// Pauses before the next try; fails the check once the time is up.
    pub(crate) async fn tick(&self) {
        assert!(
            tokio::time::Instant::now() < self.at,
            "timed out waiting for {}",
            self.what
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(crate) fn ids(events: &[Arc<NotificationEvent>]) -> Vec<NotificationId> {
    events.iter().map(|event| event.id()).collect()
}
