use chrono::{DateTime, Utc};
use notifykit_core::{InboxItem, StorageError};
use notifykit_types::{Cursor, EventType, NotificationEvent, NotificationId, Target, TenantId};
use serde_json::value::RawValue;
use sqlx::types::Json;
use uuid::Uuid;

use std::sync::Arc;

use crate::backend;

/// One `notifications` row, as selected by `sql::EVENT_COLUMNS`.
#[derive(sqlx::FromRow)]
pub(crate) struct EventRow {
    id: Uuid,
    seq: i64,
    tenant_id: String,
    target: Json<Target>,
    event_type: String,
    payload: String,
    created_at: DateTime<Utc>,
    trace_context: Option<String>,
}

impl EventRow {
    pub fn into_event(self) -> Result<NotificationEvent, StorageError> {
        let cursor = u64::try_from(self.seq).map_err(backend)?;
        let payload = RawValue::from_string(self.payload).map_err(backend)?;
        Ok(NotificationEvent::new(
            NotificationId::from_uuid(self.id),
            TenantId::new(self.tenant_id),
            self.target.0,
            EventType::new(self.event_type),
            self.created_at,
            payload,
        )
        .with_cursor(Cursor::new(cursor))
        .with_trace_context(self.trace_context))
    }
}

/// An `EventRow` and the idempotency key it was stored under, as selected
/// by `sql.find_by_keys`.
#[derive(sqlx::FromRow)]
pub(crate) struct KeyedEventRow {
    pub idempotency_key: String,
    #[sqlx(flatten)]
    pub event: EventRow,
}

/// An `EventRow` plus the reader's read state, as selected by `sql::inbox`.
#[derive(sqlx::FromRow)]
pub(crate) struct InboxRow {
    #[sqlx(flatten)]
    event: EventRow,
    read: bool,
}

impl InboxRow {
    pub fn into_item(self) -> Result<InboxItem, StorageError> {
        Ok(InboxItem {
            event: Arc::new(self.event.into_event()?),
            read: self.read,
        })
    }
}
