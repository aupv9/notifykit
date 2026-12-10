//! [`DeliveryQueue`] in PostgreSQL: the dispatch queue, deliveries and the
//! push device registry (migration `0004_channels.sql`).

use std::{future::Future, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use notifykit_core::{
    Completion, DeliveryJob, DeliveryQueue, DeliveryReport, DeliveryState, DeliveryStatus,
    Destinations, Device, Dispatched, StorageError, async_trait,
};
use notifykit_types::{Channels, NotificationEvent, NotificationId, Recipient, TenantId, UserId};
use sqlx::AssertSqlSafe;
use tracing::warn;

use crate::{Inner, backend, row::EventRow};

pub(crate) struct PgDeliveries {
    inner: Arc<Inner>,
}

impl PgDeliveries {
    pub fn new(inner: Arc<Inner>) -> Self {
        Self { inner }
    }

    /// `statement_timeout` can't help when the server is unreachable.
    async fn bounded<T>(
        &self,
        query: impl Future<Output = Result<T, sqlx::Error>>,
    ) -> Result<T, StorageError> {
        let limit = self.inner.config.statement_timeout + Duration::from_secs(1);
        match tokio::time::timeout(limit, query).await {
            Ok(result) => result.map_err(backend),
            Err(elapsed) => Err(backend(elapsed)),
        }
    }
}

/// A notification with what it asked of external channels.
#[derive(sqlx::FromRow)]
struct ChanneledRow {
    #[sqlx(flatten)]
    event: EventRow,
    channels: Option<String>,
}

impl ChanneledRow {
    fn into_event(self) -> Result<NotificationEvent, StorageError> {
        let channels: Channels = match self.channels {
            Some(json) => serde_json::from_str(&json).map_err(backend)?,
            None => Channels::default(),
        };
        Ok(self
            .event
            .into_event()?
            .with_channels(Some(Arc::new(channels))))
    }
}

#[derive(sqlx::FromRow)]
struct ClaimedRow {
    delivery_id: i64,
    channel: String,
    destination: String,
    recipient: Option<String>,
    attempts: i32,
    due_at: DateTime<Utc>,
    owned: bool,
    #[sqlx(flatten)]
    notification: ChanneledRow,
}

#[derive(sqlx::FromRow)]
struct StatusRow {
    channel: String,
    destination: String,
    recipient: Option<String>,
    state: String,
    attempts: i32,
    last_error: Option<String>,
    next_attempt_at: DateTime<Utc>,
    delivered_at: Option<DateTime<Utc>>,
}

fn millis(lease: Duration) -> f64 {
    lease.as_secs_f64() * 1000.0
}

fn seq(cursor: notifykit_types::Cursor) -> Result<i64, StorageError> {
    i64::try_from(cursor.get()).map_err(backend)
}

#[async_trait]
impl DeliveryQueue for PgDeliveries {
    async fn claim_dispatches(
        &self,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Arc<NotificationEvent>>, StorageError> {
        let rows: Vec<ChanneledRow> = self
            .bounded(
                sqlx::query_as(AssertSqlSafe(self.inner.sql.claim_dispatches.as_str()))
                    .bind(i64::try_from(limit).map_err(backend)?)
                    .bind(millis(lease))
                    .fetch_all(&self.inner.pool),
            )
            .await?;
        rows.into_iter()
            .map(|row| row.into_event().map(Arc::new))
            .collect()
    }

    async fn record_dispatched(&self, dispatched: Vec<Dispatched>) -> Result<(), StorageError> {
        if dispatched.is_empty() {
            return Ok(());
        }
        let (mut fixed_tenants, mut fixed_seqs, mut fixed_channels, mut fixed_destinations) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut device_tenants, mut device_seqs, mut device_channels) =
            (Vec::new(), Vec::new(), Vec::new());
        let (mut done_tenants, mut done_seqs) = (Vec::new(), Vec::new());
        for item in &dispatched {
            let seq = seq(item.cursor)?;
            for (channel, destinations) in &item.deliveries {
                match destinations {
                    Destinations::None => {}
                    Destinations::Fixed(list) => {
                        for destination in list {
                            fixed_tenants.push(item.tenant.as_str());
                            fixed_seqs.push(seq);
                            fixed_channels.push(channel.as_str());
                            fixed_destinations.push(destination.as_str());
                        }
                    }
                    Destinations::Devices => {
                        device_tenants.push(item.tenant.as_str());
                        device_seqs.push(seq);
                        device_channels.push(channel.as_str());
                    }
                }
            }
            done_tenants.push(item.tenant.as_str());
            done_seqs.push(seq);
        }
        self.bounded(
            sqlx::query(AssertSqlSafe(self.inner.sql.record_dispatched.as_str()))
                .bind(&fixed_tenants)
                .bind(&fixed_seqs)
                .bind(&fixed_channels)
                .bind(&fixed_destinations)
                .bind(&device_tenants)
                .bind(&device_seqs)
                .bind(&device_channels)
                .bind(&done_tenants)
                .bind(&done_seqs)
                .execute(&self.inner.pool),
        )
        .await?;
        Ok(())
    }

    async fn claim_deliveries(
        &self,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<DeliveryJob>, StorageError> {
        let rows: Vec<ClaimedRow> = self
            .bounded(
                sqlx::query_as(AssertSqlSafe(self.inner.sql.claim_deliveries.as_str()))
                    .bind(i64::try_from(limit).map_err(backend)?)
                    .bind(millis(lease))
                    .fetch_all(&self.inner.pool),
            )
            .await?;
        let mut jobs = Vec::with_capacity(rows.len());
        let mut stale = Vec::new();
        for row in rows {
            if !row.owned {
                stale.push(row.delivery_id);
                continue;
            }
            jobs.push(DeliveryJob {
                id: u64::try_from(row.delivery_id).map_err(backend)?,
                channel: row.channel,
                destination: row.destination,
                recipient: row.recipient.map(UserId::new),
                attempt: u32::try_from(row.attempts).map_err(backend)?,
                due_at: row.due_at,
                event: Arc::new(row.notification.into_event()?),
            });
        }
        // Dispatched to a device that has since changed hands.
        if !stale.is_empty()
            && let Err(err) = self
                .bounded(
                    sqlx::query(AssertSqlSafe(self.inner.sql.stale_deliveries.as_str()))
                        .bind(&stale)
                        .execute(&self.inner.pool),
                )
                .await
        {
            // Their leases expire and the next claim tries again.
            warn!(%err, "could not drop deliveries to reassigned devices");
        }
        Ok(jobs)
    }

    async fn complete(&self, completions: Vec<(u64, u32, Completion)>) -> Result<(), StorageError> {
        if completions.is_empty() {
            return Ok(());
        }
        let n = completions.len();
        let (mut ids, mut attempts, mut states) = (
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
        );
        let (mut next, mut errors, mut gone) = (
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
        );
        for (id, attempt, completion) in completions {
            ids.push(i64::try_from(id).map_err(backend)?);
            attempts.push(i32::try_from(attempt).map_err(backend)?);
            let (state, at, error, is_gone) = match completion {
                Completion::Delivered => ("delivered", None, None, false),
                Completion::Retry { at, error } => ("pending", Some(at), Some(error), false),
                Completion::Failed { error } => ("failed", None, Some(error), false),
                Completion::Gone { error } => ("failed", None, Some(error), true),
            };
            states.push(state);
            next.push(at);
            errors.push(error);
            gone.push(is_gone);
        }
        self.bounded(
            sqlx::query(AssertSqlSafe(self.inner.sql.complete.as_str()))
                .bind(&ids)
                .bind(&attempts)
                .bind(&states)
                .bind(&next)
                .bind(&errors)
                .bind(&gone)
                .execute(&self.inner.pool),
        )
        .await?;
        Ok(())
    }

    async fn report(
        &self,
        tenant: &TenantId,
        id: NotificationId,
    ) -> Result<Option<DeliveryReport>, StorageError> {
        let head: Option<(i64, bool)> = self
            .bounded(
                sqlx::query_as(AssertSqlSafe(self.inner.sql.report_head.as_str()))
                    .bind(tenant.as_str())
                    .bind(id.as_uuid())
                    .fetch_optional(&self.inner.pool),
            )
            .await?;
        let Some((seq, dispatching)) = head else {
            return Ok(None);
        };
        let rows: Vec<StatusRow> = self
            .bounded(
                sqlx::query_as(AssertSqlSafe(self.inner.sql.report_rows.as_str()))
                    .bind(tenant.as_str())
                    .bind(seq)
                    .fetch_all(&self.inner.pool),
            )
            .await?;
        let deliveries = rows
            .into_iter()
            .map(|row| {
                let state = match row.state.as_str() {
                    "pending" => DeliveryState::Pending,
                    "delivered" => DeliveryState::Delivered,
                    _ => DeliveryState::Failed,
                };
                Ok(DeliveryStatus {
                    channel: row.channel,
                    destination: row.destination,
                    recipient: row.recipient.map(UserId::new),
                    state,
                    attempts: u32::try_from(row.attempts).map_err(backend)?,
                    last_error: row.last_error,
                    next_attempt_at: (state == DeliveryState::Pending)
                        .then_some(row.next_attempt_at),
                    delivered_at: row.delivered_at,
                })
            })
            .collect::<Result<_, StorageError>>()?;
        Ok(Some(DeliveryReport {
            dispatching,
            deliveries,
        }))
    }

    async fn register_device(
        &self,
        owner: &Recipient,
        platform: &str,
        token: &str,
    ) -> Result<(), StorageError> {
        self.bounded(
            sqlx::query(AssertSqlSafe(self.inner.sql.register_device.as_str()))
                .bind(platform)
                .bind(token)
                .bind(owner.tenant.as_str())
                .bind(owner.user.as_str())
                .execute(&self.inner.pool),
        )
        .await?;
        Ok(())
    }

    async fn unregister_device(
        &self,
        owner: &Recipient,
        platform: &str,
        token: &str,
    ) -> Result<bool, StorageError> {
        self.bounded(
            sqlx::query_scalar(AssertSqlSafe(self.inner.sql.unregister_device.as_str()))
                .bind(platform)
                .bind(token)
                .bind(owner.tenant.as_str())
                .bind(owner.user.as_str())
                .fetch_one(&self.inner.pool),
        )
        .await
    }

    async fn devices(&self, owner: &Recipient) -> Result<Vec<Device>, StorageError> {
        let rows: Vec<(String, String, DateTime<Utc>)> = self
            .bounded(
                sqlx::query_as(AssertSqlSafe(self.inner.sql.devices.as_str()))
                    .bind(owner.tenant.as_str())
                    .bind(owner.user.as_str())
                    .fetch_all(&self.inner.pool),
            )
            .await?;
        Ok(rows
            .into_iter()
            .map(|(platform, token, registered_at)| Device {
                platform,
                token,
                registered_at,
            })
            .collect())
    }
}
