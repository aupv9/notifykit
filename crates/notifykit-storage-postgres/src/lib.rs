//! PostgreSQL [`NotificationStore`] for NotifyKit, shared by every node.
//!
//! * **Ordering.** Cursors are per tenant and come from a counter row whose
//!   lock is held until commit, so cursors become visible in the order they
//!   were assigned. Readers never see N+1 before N.
//! * **Group commit.** That lock serializes a tenant's writes, so each
//!   process queues them per tenant and one writer stores everything queued
//!   in a single statement (see `tenant_queue`): a busy tenant writes in
//!   batches, and holds at most one pool connection per process.
//! * **Outbox.** The store provides an [`Outbox`]. Nodes only persist
//!   durable notifications; the one node holding a Postgres advisory lock
//!   publishes them in cursor order, woken by `NOTIFY` and resuming from a
//!   stored checkpoint after failover.
//! * **Isolation.** Tables, including the migrations table, live in their own
//!   schema (default `notifykit`).
//!
//! The relay's lock is a session-level advisory lock, so the relay needs a
//! real session: connect directly or through a session-mode pooler, not a
//! transaction-mode pgbouncer.

mod deliveries;
pub mod metrics;
mod outbox;
mod row;
mod sql;
mod tenant_queue;
mod webhooks;
mod write;

use std::{fmt, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use notifykit_core::{
    DeliveryQueue, InboxItem, InboxQuery, NotificationStore, Outbox, PersistOutcome,
    PreparedNotification, SendError, SendReceipt, StorageError, async_trait,
};
use notifykit_types::{
    Cursor, DeliveryMode, NotificationEvent, NotificationId, Recipient, TenantId,
};
use sqlx::{
    AssertSqlSafe, PgPool, Postgres, Transaction,
    postgres::{PgConnectOptions, PgPoolOptions},
};

use crate::{
    outbox::PgOutbox,
    row::{EventRow, InboxRow},
    sql::Sql,
    tenant_queue::{TenantQueues, Write},
    write::{WriteError, WriteScope, tenant_busy},
};

/// Rows deleted per retention statement, to keep each one short.
const PRUNE_BATCH: i64 = 5_000;

#[derive(Clone)]
pub struct PostgresConfig {
    /// `postgres://user:password@host:5432/db`; add `?sslmode=require` for TLS.
    pub url: String,
    /// Schema for NotifyKit's tables: `[a-z_][a-z0-9_]*`.
    pub schema: String,
    pub max_connections: u32,
    pub acquire_timeout: Duration,
    /// Server-side limit for every statement NotifyKit runs.
    pub statement_timeout: Duration,
    /// Apply pending migrations in [`PostgresStore::connect`].
    pub migrate: bool,
    /// How long the relay waits for a `NOTIFY` before checking anyway.
    /// Notifications can be lost while the listener reconnects.
    pub relay_poll_interval: Duration,
    /// How often a standby node tries to take over the relay.
    pub relay_retry_interval: Duration,
    /// PostgreSQL ends the relay leader's session, and with it the lease,
    /// once the leader has sent nothing for this long
    /// (`idle_session_timeout`, PostgreSQL 14+). A frozen process (stopped,
    /// a paused VM, a stalled host) keeps its sockets open and its kernel
    /// answers keepalives, so without it the lease stays with a leader that
    /// relays nothing until it resumes. At least twice
    /// `relay_poll_interval` plus a second; zero turns it off.
    pub relay_idle_timeout: Duration,
    /// Per relay batch: how many tenants, and how many events of each.
    pub relay_batch_tenants: u32,
    pub relay_batch_events: u32,
    /// Group commit, per tenant and node: the most writes stored in one
    /// statement. 1 turns batching off (one transaction per write).
    pub max_write_batch: usize,
    /// Per tenant and node: writes that may wait for their turn. Beyond
    /// that, writes fail at once instead of queueing without bound.
    pub max_queued_writes: usize,
}

impl Default for PostgresConfig {
    fn default() -> Self {
        Self {
            url: "postgres://localhost:5432/notifykit".into(),
            schema: "notifykit".into(),
            max_connections: 10,
            acquire_timeout: Duration::from_secs(5),
            statement_timeout: Duration::from_secs(5),
            migrate: true,
            relay_poll_interval: Duration::from_secs(1),
            relay_retry_interval: Duration::from_secs(2),
            relay_idle_timeout: Duration::from_secs(10),
            relay_batch_tenants: 64,
            relay_batch_events: 256,
            max_write_batch: 500,
            max_queued_writes: 10_000,
        }
    }
}

impl fmt::Debug for PostgresConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresConfig")
            .field("url", &"<redacted>")
            .field("schema", &self.schema)
            .field("max_connections", &self.max_connections)
            .field("migrate", &self.migrate)
            .finish_non_exhaustive()
    }
}

/// Cheap to clone; clones share the pool.
#[derive(Clone)]
pub struct PostgresStore {
    inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pool: PgPool,
    options: PgConnectOptions,
    sql: Sql,
    config: PostgresConfig,
    /// `NOTIFY` channel writers use to wake the relay.
    channel: String,
    /// Advisory lock key that elects the relay, one per schema.
    lock_key: i64,
    tenant_queues: TenantQueues,
    /// Set once the server turned down `idle_session_timeout` (before 14),
    /// so standby nodes polling for the lease warn only once.
    idle_timeout_unsupported: std::sync::atomic::AtomicBool,
}

impl PostgresStore {
    pub async fn connect(config: PostgresConfig) -> Result<Self, StorageError> {
        sql::validate_schema(&config.schema)?;
        let statement_timeout = config.statement_timeout.as_millis().max(1);
        let options: PgConnectOptions = config.url.parse().map_err(backend)?;
        // A session left idle inside a transaction (its node partitioned
        // mid-write) would hold the tenant's cursor lock, and stop every node
        // writing to that tenant, until PostgreSQL noticed the dead client:
        // hours, with default keepalives. NotifyKit's own transactions never
        // pause between statements.
        let options = options.application_name("notifykit").options([
            ("statement_timeout", format!("{statement_timeout}ms")),
            (
                "idle_in_transaction_session_timeout",
                format!("{}ms", statement_timeout * 2),
            ),
        ]);
        let pool = PgPoolOptions::new()
            .max_connections(config.max_connections.max(2))
            .acquire_timeout(config.acquire_timeout)
            .connect_with(options.clone())
            .await
            .map_err(backend)?;

        let store = Self {
            inner: Arc::new(Inner {
                pool,
                options,
                sql: Sql::new(&config.schema),
                channel: format!("{}_relay", config.schema),
                lock_key: lock_key(&config.schema),
                tenant_queues: TenantQueues::new(config.max_queued_writes),
                idle_timeout_unsupported: std::sync::atomic::AtomicBool::new(false),
                config,
            }),
        };
        if store.inner.config.migrate {
            store.migrate().await?;
        }
        Ok(store)
    }

    /// Creates the schema and applies pending migrations. Safe to run from
    /// several nodes at once: sqlx serializes it with an advisory lock.
    pub async fn migrate(&self) -> Result<(), StorageError> {
        let schema = self.inner.config.schema.clone();
        // The migration files use unqualified names; this connection's
        // search_path puts them in our schema. A one-connection pool rather
        // than a bare connection: the migrator's future over `&mut
        // PgConnection` isn't provably `Send` (sqlx's higher-ranked `Acquire`
        // bounds), which would make `connect` unusable wherever a `Send`
        // future is required, such as a server's backend registry.
        let migrations = PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(self.inner.config.acquire_timeout)
            .connect_with(
                self.inner
                    .options
                    .clone()
                    .options([("search_path", schema.as_str())]),
            )
            .await
            .map_err(backend)?;
        let mut migrator = sqlx::migrate!("./migrations");
        migrator.create_schema(schema.clone());
        migrator.dangerous_set_table_name(format!("{schema}._notifykit_migrations"));
        let result = migrator.run(&migrations).await.map_err(backend);
        migrations.close().await;
        result
    }

    /// The connection pool, e.g. for health checks. Its sessions run with
    /// `statement_timeout` and an `idle_in_transaction_session_timeout` of
    /// twice that.
    pub fn pool(&self) -> &PgPool {
        &self.inner.pool
    }

    /// Atomic reads only; cheap enough to run on every call.
    fn sample_pool(&self) {
        let pool = &self.inner.pool;
        let size = f64::from(pool.size());
        let idle = pool.num_idle() as f64;
        ::metrics::gauge!(crate::metrics::POOL_CONNECTIONS, "state" => "in_use").set(size - idle);
        ::metrics::gauge!(crate::metrics::POOL_CONNECTIONS, "state" => "idle").set(idle);
        ::metrics::gauge!(crate::metrics::POOL_MAX_CONNECTIONS)
            .set(f64::from(self.inner.config.max_connections.max(2)));
    }

    /// Stores a durable notification inside **your** transaction: the
    /// transactional outbox.
    ///
    /// ```ignore
    /// let prepared = notify.prepare(notification)?; // or PreparedNotification::new
    /// let mut tx = pool.begin().await?;
    /// sqlx::query("UPDATE orders SET status = 'paid' WHERE id = $1")
    ///     .bind(order_id).execute(&mut *tx).await?;
    /// store.send_in(&mut tx, prepared).await?;
    /// tx.commit().await?; // only now can the relay see and publish it
    /// ```
    ///
    /// * Commit: the notification exists and is published by the relay of
    ///   whichever node runs one. This process doesn't need a running engine.
    /// * Rollback: it never existed; nothing is published.
    /// * Duplicate idempotency key: only this call's savepoint is rolled
    ///   back, so your transaction stays usable and the original receipt is
    ///   returned with `duplicate: true`.
    ///
    /// The transaction must reach the same database and schema the engine
    /// uses. It holds the tenant's cursor lock from this call until it
    /// commits, which delays other notifications of the tenant meanwhile.
    /// Call this as late as possible and keep the transaction short. Give
    /// that pool an `idle_in_transaction_session_timeout`: if this process
    /// loses the network mid-transaction, PostgreSQL keeps the lock until it
    /// notices, which with default keepalives takes hours.
    pub async fn send_in(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        prepared: PreparedNotification,
    ) -> Result<SendReceipt, SendError> {
        let (event, delivery_mode, key) = prepared.into_parts();
        if delivery_mode != DeliveryMode::Durable {
            return Err(SendError::NotDurable);
        }
        self.sample_pool();
        let tenant = event.tenant().clone();
        let write = Write { event, key };
        // `begin` inside an open sqlx transaction issues a SAVEPOINT.
        let mut outcomes = self
            .write_on(
                &mut *transaction,
                &tenant,
                std::slice::from_ref(&write),
                WriteScope::Nested,
            )
            .await
            .map_err(WriteError::into_storage)?;
        Ok(outcomes.remove(0).receipt())
    }
}

impl fmt::Debug for PostgresStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresStore")
            .field("schema", &self.inner.config.schema)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl NotificationStore for PostgresStore {
    async fn persist(
        &self,
        event: NotificationEvent,
        idempotency_key: Option<&str>,
    ) -> Result<PersistOutcome, StorageError> {
        self.sample_pool();
        let tenant = event.tenant().clone();
        let write = Write {
            event,
            key: idempotency_key.map(str::to_owned),
        };
        let ticket = self
            .inner
            .tenant_queues
            .push(&tenant, write)
            .map_err(tenant_busy)?;
        if ticket.start_writer {
            self.spawn_writer(tenant);
        }
        ticket
            .wait(self.inner.config.acquire_timeout)
            .await
            .map_err(tenant_busy)?
    }

    async fn replay(
        &self,
        recipient: &Recipient,
        after: Option<Cursor>,
        limit: usize,
    ) -> Result<Vec<Arc<NotificationEvent>>, StorageError> {
        self.sample_pool();
        let after = i64::try_from(after.map_or(0, Cursor::get)).map_err(backend)?;
        let limit = i64::try_from(limit).map_err(backend)?;
        let rows: Vec<EventRow> = sqlx::query_as(AssertSqlSafe(self.inner.sql.replay.as_str()))
            .bind(recipient.tenant.as_str())
            .bind(recipient.user.as_str())
            .bind(after)
            .bind(limit)
            .fetch_all(&self.inner.pool)
            .await
            .map_err(backend)?;
        rows.into_iter()
            .map(|row| row.into_event().map(Arc::new))
            .collect()
    }

    async fn head(&self, tenant: &TenantId) -> Result<Cursor, StorageError> {
        self.sample_pool();
        let last: Option<i64> = sqlx::query_scalar(AssertSqlSafe(self.inner.sql.head.as_str()))
            .bind(tenant.as_str())
            .fetch_optional(&self.inner.pool)
            .await
            .map_err(backend)?;
        Ok(Cursor::new(
            u64::try_from(last.unwrap_or(0)).map_err(backend)?,
        ))
    }

    async fn inbox(
        &self,
        recipient: &Recipient,
        query: &InboxQuery,
    ) -> Result<Vec<InboxItem>, StorageError> {
        self.sample_pool();
        let before = query.before.map_or(i64::MAX, |cursor| {
            i64::try_from(cursor.get()).unwrap_or(i64::MAX)
        });
        let limit = i64::try_from(query.limit).map_err(backend)?;
        let rows: Vec<InboxRow> = sqlx::query_as(AssertSqlSafe(self.inner.sql.inbox.as_str()))
            .bind(recipient.tenant.as_str())
            .bind(recipient.user.as_str())
            .bind(before)
            .bind(limit)
            .bind(query.unread_only)
            .fetch_all(&self.inner.pool)
            .await
            .map_err(backend)?;
        rows.into_iter().map(InboxRow::into_item).collect()
    }

    async fn unread_count(&self, recipient: &Recipient) -> Result<u64, StorageError> {
        self.sample_pool();
        let count: i64 = sqlx::query_scalar(AssertSqlSafe(self.inner.sql.unread_count.as_str()))
            .bind(recipient.tenant.as_str())
            .bind(recipient.user.as_str())
            .fetch_one(&self.inner.pool)
            .await
            .map_err(backend)?;
        u64::try_from(count).map_err(backend)
    }

    async fn mark_read(
        &self,
        recipient: &Recipient,
        id: NotificationId,
    ) -> Result<bool, StorageError> {
        self.sample_pool();
        sqlx::query_scalar(AssertSqlSafe(self.inner.sql.mark_read.as_str()))
            .bind(recipient.tenant.as_str())
            .bind(recipient.user.as_str())
            .bind(id.as_uuid())
            .fetch_one(&self.inner.pool)
            .await
            .map_err(backend)
    }

    async fn mark_all_read(
        &self,
        recipient: &Recipient,
        through: Option<Cursor>,
    ) -> Result<Cursor, StorageError> {
        self.sample_pool();
        let through = through.map(|cursor| i64::try_from(cursor.get()).unwrap_or(i64::MAX));
        let watermark: i64 =
            sqlx::query_scalar(AssertSqlSafe(self.inner.sql.mark_all_read.as_str()))
                .bind(recipient.tenant.as_str())
                .bind(recipient.user.as_str())
                .bind(through)
                .fetch_one(&self.inner.pool)
                .await
                .map_err(backend)?;
        Ok(Cursor::new(u64::try_from(watermark).map_err(backend)?))
    }

    async fn prune(&self, created_before: DateTime<Utc>) -> Result<u64, StorageError> {
        self.sample_pool();
        let mut total = 0;
        loop {
            let deleted: i64 = sqlx::query_scalar(AssertSqlSafe(self.inner.sql.prune.as_str()))
                .bind(created_before)
                .bind(PRUNE_BATCH)
                .fetch_one(&self.inner.pool)
                .await
                .map_err(backend)?;
            total += u64::try_from(deleted).map_err(backend)?;
            if deleted < PRUNE_BATCH {
                return Ok(total);
            }
        }
    }

    fn outbox(&self) -> Option<Arc<dyn Outbox>> {
        Some(Arc::new(PgOutbox::new(Arc::clone(&self.inner))))
    }

    fn webhook_endpoints(&self) -> Option<Arc<dyn notifykit_core::webhooks::WebhookEndpoints>> {
        Some(Arc::new(webhooks::PgWebhooks::new(Arc::clone(&self.inner))))
    }

    fn deliveries(&self) -> Option<Arc<dyn DeliveryQueue>> {
        Some(Arc::new(deliveries::PgDeliveries::new(Arc::clone(
            &self.inner,
        ))))
    }
}

pub(crate) fn backend(err: impl std::error::Error + Send + Sync + 'static) -> StorageError {
    StorageError::Backend(Box::new(err))
}

/// FNV-1a: stable across Rust versions, unlike `std`'s hasher, so every
/// node computes the same advisory lock key for a schema.
fn lock_key(schema: &str) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in format!("notifykit-relay:{schema}").bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    i64::from_be_bytes(hash.to_be_bytes())
}

#[cfg(test)]
mod tests;
