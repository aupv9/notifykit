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

use std::{collections::HashMap, fmt, sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use notifykit_core::{
    DeliveryQueue, InboxItem, InboxQuery, NotificationStore, Outbox, PersistOutcome,
    PreparedNotification, SendError, SendReceipt, StorageError, async_trait,
};
use notifykit_types::{
    Cursor, DeliveryMode, NotificationEvent, NotificationId, Recipient, Target, TenantId,
};
use sqlx::{
    AssertSqlSafe, Connection, PgConnection, PgPool, Postgres, Transaction,
    postgres::{PgConnectOptions, PgPoolOptions},
};

use crate::{
    outbox::PgOutbox,
    row::{EventRow, InboxRow, KeyedEventRow},
    sql::Sql,
    tenant_queue::{TenantBusy, TenantQueues, Write, WriteResult},
};

/// Rows deleted per retention statement, to keep each one short.
const PRUNE_BATCH: i64 = 5_000;

/// Payload bytes per group-commit statement, roughly; a single larger
/// write still goes alone.
const MAX_BATCH_BYTES: usize = 4 << 20;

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

    /// Runs the tenant's group-commit writer until its queue is empty.
    fn spawn_writer(&self, tenant: TenantId) {
        let store = self.clone();
        tokio::spawn(async move { store.run_writer(tenant).await });
    }

    async fn run_writer(self, tenant: TenantId) {
        let queues = &self.inner.tenant_queues;
        // Should this task stop early (a panic, the runtime shutting down),
        // fail the writes still queued instead of leaving them waiting.
        struct Abandon<'a>(Option<(&'a TenantQueues, &'a TenantId)>);
        impl Drop for Abandon<'_> {
            fn drop(&mut self) {
                if let Some((queues, tenant)) = self.0 {
                    queues.abandon(tenant);
                }
            }
        }
        let mut abandon = Abandon(Some((queues, &tenant)));

        let max_writes = self.inner.config.max_write_batch;
        while let Some(batch) = queues.next_batch(&tenant, max_writes, MAX_BATCH_BYTES) {
            let taken = std::time::Instant::now();
            let mut writes = Vec::with_capacity(batch.len());
            let mut replies = Vec::with_capacity(batch.len());
            for pending in batch {
                let (write, enqueued, reply) = pending.into_parts();
                ::metrics::histogram!(crate::metrics::TENANT_WAIT_SECONDS).record(taken - enqueued);
                writes.push(write);
                replies.push(reply);
            }
            ::metrics::counter!(crate::metrics::WRITE_BATCHES_TOTAL).increment(1);
            ::metrics::counter!(crate::metrics::BATCHED_WRITES_TOTAL)
                .increment(writes.len() as u64);

            let span = tracing::info_span!("notifykit.store.batch", writes = writes.len());
            for write in &writes {
                if let Some(traceparent) = write.event.trace_context() {
                    notifykit_core::trace::link(&span, traceparent);
                }
            }
            let results =
                tracing::Instrument::instrument(self.write_batch(&tenant, writes), span).await;
            for (reply, result) in replies.into_iter().zip(results) {
                reply.send(result);
            }
        }
        // Drained: `next_batch` already forgot the tenant.
        abandon.0 = None;
    }

    /// One result per write, in order.
    async fn write_batch(&self, tenant: &TenantId, writes: Vec<Write>) -> Vec<WriteResult> {
        let fail_all = |error: WriteError| {
            let error = Arc::new(error);
            (0..writes.len())
                .map(|_| Err(backend(SharedError(Arc::clone(&error)))))
                .collect()
        };
        let mut connection = match self.inner.pool.acquire().await {
            Ok(connection) => connection,
            Err(error) => return fail_all(error.into()),
        };
        // Set when the server went silent. The connection is probably dead,
        // mid-transaction perhaps: drop it rather than make the next write
        // wait on it too.
        let mut unanswered = false;
        let results = match self.bounded_write(&mut connection, tenant, &writes).await {
            Ok(outcomes) => outcomes.into_iter().map(Ok).collect(),
            // The database refused one write's data, say a NUL byte: retry
            // one by one so it fails alone instead of taking its batch along.
            Err(error) if writes.len() > 1 && error.is_caused_by_data() => {
                ::metrics::counter!(crate::metrics::WRITE_BATCH_SPLITS_TOTAL).increment(1);
                let mut results = Vec::with_capacity(writes.len());
                for write in &writes {
                    if unanswered {
                        results.push(Err(backend(WriteError::Unanswered(Duration::ZERO))));
                        continue;
                    }
                    let result = match self
                        .bounded_write(&mut connection, tenant, std::slice::from_ref(write))
                        .await
                    {
                        Ok(mut outcomes) => Ok(outcomes.remove(0)),
                        Err(error) => {
                            unanswered = error.is_unanswered();
                            Err(error.into_storage())
                        }
                    };
                    results.push(result);
                }
                results
            }
            Err(error) => {
                unanswered = error.is_unanswered();
                fail_all(error)
            }
        };
        if unanswered {
            drop(connection.detach());
        }
        results
    }

    /// `write_on`, given up when the server goes silent (a partition, a
    /// vanished host): `statement_timeout` can't fire then, and the kernel
    /// would retransmit for many minutes while the tenant's writes queue
    /// behind. The writes may or may not have committed; publishers retrying
    /// with an idempotency key get the original back.
    async fn bounded_write(
        &self,
        connection: &mut PgConnection,
        tenant: &TenantId,
        writes: &[Write],
    ) -> Result<Vec<PersistOutcome>, WriteError> {
        // A batch waits on the tenant's cursor lock at most once.
        let limit = self.inner.config.statement_timeout * 2 + Duration::from_secs(1);
        tokio::time::timeout(
            limit,
            self.write_on(connection, tenant, writes, WriteScope::Standalone),
        )
        .await
        .unwrap_or(Err(WriteError::Unanswered(limit)))
    }

    /// Stores `writes`, all of `tenant`, in cursor order; one outcome per
    /// write.
    async fn write_on(
        &self,
        connection: &mut PgConnection,
        tenant: &TenantId,
        writes: &[Write],
        scope: WriteScope,
    ) -> Result<Vec<PersistOutcome>, WriteError> {
        let keyed = writes.iter().any(|write| write.key.is_some());
        if !keyed && scope == WriteScope::Standalone {
            // The common case: one statement, one round trip, for the batch.
            let base = self.insert(connection, tenant, writes.iter()).await?;
            return Ok(writes
                .iter()
                .enumerate()
                .map(|(i, write)| PersistOutcome::Created(Arc::new(stored(write, base, i))))
                .collect());
        }

        let sql = &self.inner.sql;
        let mut tx = connection.begin().await?;
        let mut plan = Vec::with_capacity(writes.len());
        let mut fresh: Vec<&Write> = Vec::with_capacity(writes.len());
        if keyed {
            // Lock first, then look: concurrent retries on other nodes
            // can't both miss each other's key.
            sqlx::query(AssertSqlSafe(sql.lock_head.as_str()))
                .bind(tenant.as_str())
                .execute(&mut *tx)
                .await?;
            let keys: Vec<&str> = writes.iter().filter_map(|w| w.key.as_deref()).collect();
            let rows: Vec<KeyedEventRow> = sqlx::query_as(AssertSqlSafe(sql.find_by_keys.as_str()))
                .bind(tenant.as_str())
                .bind(&keys)
                .fetch_all(&mut *tx)
                .await?;
            let mut known = HashMap::with_capacity(rows.len());
            for row in rows {
                let event = Arc::new(row.event.into_event()?);
                known.insert(row.idempotency_key, Slot::Stored(event));
            }
            for write in writes {
                if let Some(slot) = write.key.as_ref().and_then(|key| known.get(key)) {
                    plan.push(slot.as_duplicate());
                    continue;
                }
                if let Some(key) = &write.key {
                    // A second write with this key in the same batch
                    // duplicates this one.
                    known.insert(key.clone(), Slot::Fresh(fresh.len()));
                }
                plan.push(Slot::Fresh(fresh.len()));
                fresh.push(write);
            }
        } else {
            plan.extend((0..writes.len()).map(Slot::Fresh));
            fresh.extend(writes);
        }

        let created: Vec<Arc<NotificationEvent>> = if fresh.is_empty() {
            // Only duplicates: nothing to store, and the cursor stays put.
            tx.rollback().await?;
            Vec::new()
        } else {
            let base = self.insert(&mut tx, tenant, fresh.iter().copied()).await?;
            tx.commit().await?;
            fresh
                .iter()
                .enumerate()
                .map(|(i, write)| Arc::new(stored(write, base, i)))
                .collect()
        };
        Ok(plan
            .into_iter()
            .map(|slot| match slot {
                Slot::Fresh(i) => PersistOutcome::Created(Arc::clone(&created[i])),
                Slot::SameAs(i) => PersistOutcome::Duplicate(Arc::clone(&created[i])),
                Slot::Stored(event) => PersistOutcome::Duplicate(event),
            })
            .collect())
    }

    /// Runs `sql.write_batch`: allocates the cursors, inserts the rows and
    /// inbox entries, wakes the relay. Returns the cursor *before* the first
    /// write's.
    async fn insert<'w>(
        &self,
        connection: &mut PgConnection,
        tenant: &TenantId,
        writes: impl ExactSizeIterator<Item = &'w Write>,
    ) -> Result<u64, WriteError> {
        let n = writes.len();
        let mut ids = Vec::with_capacity(n);
        let mut targets = Vec::with_capacity(n);
        let mut broadcast = Vec::with_capacity(n);
        let mut event_types = Vec::with_capacity(n);
        let mut payloads = Vec::with_capacity(n);
        let mut keys = Vec::with_capacity(n);
        let mut created_at = Vec::with_capacity(n);
        let mut trace_contexts = Vec::with_capacity(n);
        let mut channels: Vec<Option<String>> = Vec::with_capacity(n);
        let mut users: Vec<&str> = Vec::new();
        let mut user_writes: Vec<i64> = Vec::new();
        for (ordinal, write) in (1_i64..).zip(writes) {
            let event = &write.event;
            ids.push(*event.id().as_uuid());
            targets.push(serde_json::to_string(event.target()).map_err(backend)?);
            broadcast.push(matches!(event.target(), Target::Broadcast));
            event_types.push(event.event_type().as_str());
            payloads.push(event.payload().get());
            keys.push(write.key.as_deref());
            created_at.push(event.created_at());
            trace_contexts.push(event.trace_context());
            channels.push(
                event
                    .channels()
                    .map(|requested| serde_json::to_string(&**requested))
                    .transpose()
                    .map_err(backend)?,
            );
            let recipients: &[_] = match event.target() {
                Target::User { id } => std::slice::from_ref(id),
                Target::Users { ids } => ids,
                Target::Broadcast => &[],
            };
            for user in recipients {
                users.push(user.as_str());
                user_writes.push(ordinal);
            }
        }
        let base: i64 = sqlx::query_scalar(AssertSqlSafe(self.inner.sql.write_batch.as_str()))
            .bind(tenant.as_str())
            .bind(i64::try_from(n).map_err(backend)?)
            .bind(&ids)
            .bind(&targets)
            .bind(&broadcast)
            .bind(&event_types)
            .bind(&payloads)
            .bind(&keys)
            .bind(&created_at)
            .bind(&trace_contexts)
            .bind(&users)
            .bind(&user_writes)
            .bind(&self.inner.channel)
            .bind(&channels)
            .fetch_one(connection)
            .await?;
        Ok(u64::try_from(base).map_err(backend)?)
    }
}

/// Where a write's outcome comes from.
#[derive(Clone)]
enum Slot {
    /// Stored now, as the i-th fresh write.
    Fresh(usize),
    /// Duplicates the i-th fresh write of this batch.
    SameAs(usize),
    /// Duplicates an event stored earlier.
    Stored(Arc<NotificationEvent>),
}

impl Slot {
    fn as_duplicate(&self) -> Self {
        match self {
            Self::Fresh(i) | Self::SameAs(i) => Self::SameAs(*i),
            Self::Stored(event) => Self::Stored(Arc::clone(event)),
        }
    }
}

/// The i-th write of a batch whose cursors start after `base`.
fn stored(write: &Write, base: u64, i: usize) -> NotificationEvent {
    write
        .event
        .clone()
        .with_cursor(Cursor::new(base + i as u64 + 1))
}

/// Where a [`PostgresStore::write_on`] call runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WriteScope {
    /// On a connection of its own.
    Standalone,
    /// Inside the caller's open transaction: work in a savepoint that a
    /// duplicate or an error can roll back.
    Nested,
}

#[derive(Debug, thiserror::Error)]
enum WriteError {
    #[error(transparent)]
    Sql(#[from] sqlx::Error),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("PostgreSQL didn't answer within {0:?}; the writes may or may not have committed")]
    Unanswered(Duration),
}

impl WriteError {
    fn is_unanswered(&self) -> bool {
        matches!(self, Self::Unanswered(_))
    }

    /// The database refused the data itself (SQLSTATE class 22, data
    /// exception, or 23, constraint violation). Retrying writes one by one
    /// isolates the culprit. Timeouts, lost connections and lock trouble
    /// would hit every write again, so they don't qualify.
    fn is_caused_by_data(&self) -> bool {
        match self {
            Self::Sql(sqlx::Error::Database(error)) => error
                .code()
                .is_some_and(|code| code.starts_with("22") || code.starts_with("23")),
            _ => false,
        }
    }

    fn into_storage(self) -> StorageError {
        match self {
            Self::Sql(error) => backend(error),
            Self::Storage(error) => error,
            unanswered @ Self::Unanswered(_) => backend(unanswered),
        }
    }
}

/// One batch's error, reported to each of its writes.
#[derive(Debug)]
struct SharedError(Arc<WriteError>);

impl fmt::Display for SharedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for SharedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

fn tenant_busy(busy: TenantBusy) -> StorageError {
    ::metrics::counter!(crate::metrics::TENANT_BUSY_TOTAL).increment(1);
    backend(busy)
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
