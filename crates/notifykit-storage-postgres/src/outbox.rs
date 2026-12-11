//! Outbox relay lease backed by a Postgres advisory lock.

use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use notifykit_core::{Outbox, OutboxLease, StorageError, async_trait};
use notifykit_types::NotificationEvent;
use sqlx::{
    AssertSqlSafe, ConnectOptions, Connection, PgConnection,
    postgres::{PgConnectOptions, PgListener},
};
use tracing::{debug, warn};

use crate::{Inner, backend, row::EventRow};

pub(crate) struct PgOutbox {
    inner: Arc<Inner>,
}

/// The lock connection makes the server notice a vanished leader in about
/// 25 s and release the lock, instead of hours later:
///
/// * keepalives (10 s, then 5 s × 3) when the connection is idle;
/// * `tcp_user_timeout` (PostgreSQL 12+) when the server was sending, as it
///   is during most relay queries. Keepalives don't apply then: the kernel
///   retransmits for up to `tcp_retries2` (about 15 minutes on Linux). A
///   load test partitioning the leader mid-query showed it: the lock stayed
///   held until the partition healed and a retransmission met a reset.
///
/// Servers without `TCP_USER_TIMEOUT` (not Linux) log and ignore it.
///
/// None of that helps with a frozen leader, whose kernel keeps answering:
/// see [`PgOutbox::bound_idle`].
pub(crate) fn lock_options(options: &PgConnectOptions) -> PgConnectOptions {
    options.clone().options([
        ("tcp_keepalives_idle", "10"),
        ("tcp_keepalives_interval", "5"),
        ("tcp_keepalives_count", "3"),
        ("tcp_user_timeout", "25000"),
    ])
}

impl PgOutbox {
    pub fn new(inner: Arc<Inner>) -> Self {
        Self { inner }
    }

    /// `Some` if this node now holds the relay lock.
    async fn try_acquire(&self) -> Result<Option<PgOutboxLease>, StorageError> {
        let inner = &self.inner;
        // A dedicated connection, never returned to the pool: the lock lives
        // exactly as long as it does.
        let mut connection = lock_options(&inner.options)
            .connect()
            .await
            .map_err(backend)?;
        self.bound_idle(&mut connection).await?;
        let locked: bool = sqlx::query_scalar(inner.sql.try_lock)
            .bind(inner.lock_key)
            .fetch_one(&mut connection)
            .await
            .map_err(backend)?;
        if !locked {
            let _ = connection.close().await;
            return Ok(None);
        }

        let mut listener = PgListener::connect_with(&inner.pool)
            .await
            .map_err(backend)?;
        listener.listen(&inner.channel).await.map_err(backend)?;
        Ok(Some(PgOutboxLease {
            inner: Arc::clone(inner),
            connection,
            listener,
        }))
    }
}

impl PgOutbox {
    /// A frozen leader (a stopped process, a paused VM) keeps its sockets
    /// open, and its kernel answers keepalives: the lock would stay with it
    /// for as long as it is frozen, and durable events would stop going
    /// live. With `idle_session_timeout` PostgreSQL ends the session once
    /// the leader has been silent for `relay_idle_timeout`, which releases
    /// the lock. A live leader is never that quiet: it reads the outbox at
    /// least every `relay_poll_interval` and keeps the lease alive while the
    /// broker fails.
    async fn bound_idle(&self, connection: &mut PgConnection) -> Result<(), StorageError> {
        let config = &self.inner.config;
        if config.relay_idle_timeout.is_zero() {
            return Ok(());
        }
        let floor = config.relay_poll_interval * 2 + Duration::from_secs(1);
        let timeout = config.relay_idle_timeout.max(floor);
        let set = sqlx::query("SELECT set_config('idle_session_timeout', $1, false)")
            .bind(format!("{}ms", timeout.as_millis()))
            .execute(&mut *connection)
            .await;
        match set {
            Ok(_) => Ok(()),
            // 42704 undefined_object: PostgreSQL 13 and older.
            Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42704") => {
                if !self
                    .inner
                    .idle_timeout_unsupported
                    .swap(true, Ordering::Relaxed)
                {
                    warn!(
                        "PostgreSQL before 14 has no idle_session_timeout: a frozen relay leader \
                         keeps the lease, and durable events stop going live, until it resumes"
                    );
                }
                Ok(())
            }
            Err(err) => Err(backend(err)),
        }
    }
}

#[async_trait]
impl Outbox for PgOutbox {
    async fn acquire(&self) -> Result<Box<dyn OutboxLease>, StorageError> {
        loop {
            if let Some(lease) = self.try_acquire().await? {
                return Ok(Box::new(lease));
            }
            debug!("another node holds the relay lock");
            tokio::time::sleep(self.inner.config.relay_retry_interval).await;
        }
    }
}

struct PgOutboxLease {
    inner: Arc<Inner>,
    /// Holds the advisory lock. Every relay query runs on it, so losing it
    /// surfaces as an error and the lease is given up.
    connection: PgConnection,
    listener: PgListener,
}

impl PgOutboxLease {
    async fn pending(&mut self) -> Result<Vec<Arc<NotificationEvent>>, StorageError> {
        let config = &self.inner.config;
        let rows: Vec<EventRow> = bounded(
            self.limit(),
            sqlx::query_as(AssertSqlSafe(self.inner.sql.pending.as_str()))
                .bind(i64::from(config.relay_batch_tenants.max(1)))
                .bind(i64::from(config.relay_batch_events.max(1)))
                .fetch_all(&mut self.connection),
        )
        .await?;
        rows.into_iter()
            .map(|row| row.into_event().map(Arc::new))
            .collect()
    }

    fn limit(&self) -> Duration {
        self.inner.config.statement_timeout + Duration::from_secs(1)
    }
}

/// `statement_timeout` is enforced by the server, so it can't help when the
/// server is unreachable. This bounds the wait on our side too.
async fn bounded<T>(
    limit: Duration,
    query: impl Future<Output = Result<T, sqlx::Error>>,
) -> Result<T, StorageError> {
    match tokio::time::timeout(limit, query).await {
        Ok(result) => result.map_err(backend),
        Err(elapsed) => Err(backend(elapsed)),
    }
}

#[async_trait]
impl OutboxLease for PgOutboxLease {
    async fn next_batch(&mut self) -> Result<Vec<Arc<NotificationEvent>>, StorageError> {
        let batch = self.pending().await?;
        if !batch.is_empty() {
            return Ok(batch);
        }
        // Nothing to do: sleep until a writer's NOTIFY, or poll anyway in
        // case one was lost while the listener reconnected.
        let wait = self.inner.config.relay_poll_interval;
        if let Ok(received) = tokio::time::timeout(wait, self.listener.recv()).await {
            received.map_err(backend)?;
            // One query covers every commit so far; drop the other wake-ups.
            while self.listener.next_buffered().is_some() {}
        }
        self.pending().await
    }

    async fn keep_alive(&mut self) -> Result<(), StorageError> {
        bounded(
            self.limit(),
            sqlx::query("SELECT 1").execute(&mut self.connection),
        )
        .await?;
        Ok(())
    }

    async fn commit(&mut self, batch: &[Arc<NotificationEvent>]) -> Result<(), StorageError> {
        let mut last_per_tenant: BTreeMap<&str, u64> = BTreeMap::new();
        for event in batch {
            if let Some(cursor) = event.cursor() {
                let last = last_per_tenant.entry(event.tenant().as_str()).or_default();
                *last = (*last).max(cursor.get());
            }
        }
        let tenants: Vec<&str> = last_per_tenant.keys().copied().collect();
        let cursors = last_per_tenant
            .values()
            .map(|cursor| i64::try_from(*cursor))
            .collect::<Result<Vec<i64>, _>>()
            .map_err(backend)?;
        bounded(
            self.limit(),
            sqlx::query(AssertSqlSafe(self.inner.sql.checkpoint.as_str()))
                .bind(&tenants)
                .bind(&cursors)
                .execute(&mut self.connection),
        )
        .await?;
        Ok(())
    }
}
