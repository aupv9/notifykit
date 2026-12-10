//! The write path: each tenant's group-commit writer, the batches it
//! stores in one statement, and the savepoint writes of
//! [`PostgresStore::send_in`].

use std::{collections::HashMap, fmt, sync::Arc, time::Duration};

use notifykit_core::{PersistOutcome, StorageError};
use notifykit_types::{Cursor, NotificationEvent, Target, TenantId};
use sqlx::{AssertSqlSafe, Connection, PgConnection};

use crate::{
    PostgresStore, backend,
    row::KeyedEventRow,
    tenant_queue::{TenantBusy, TenantQueues, Write, WriteResult},
};

/// Payload bytes per group-commit statement, roughly; a single larger
/// write still goes alone.
const MAX_BATCH_BYTES: usize = 4 << 20;

impl PostgresStore {
    /// Runs the tenant's group-commit writer until its queue is empty.
    pub(crate) fn spawn_writer(&self, tenant: TenantId) {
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
    pub(crate) async fn write_on(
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
pub(crate) enum WriteScope {
    /// On a connection of its own.
    Standalone,
    /// Inside the caller's open transaction: work in a savepoint that a
    /// duplicate or an error can roll back.
    Nested,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum WriteError {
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

    pub(crate) fn into_storage(self) -> StorageError {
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

pub(crate) fn tenant_busy(busy: TenantBusy) -> StorageError {
    ::metrics::counter!(crate::metrics::TENANT_BUSY_TOTAL).increment(1);
    backend(busy)
}
