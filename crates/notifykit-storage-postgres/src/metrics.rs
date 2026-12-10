//! PostgreSQL store metrics (see `notifykit_core::metrics` for conventions).

use metrics::{Unit, describe_counter, describe_gauge, describe_histogram};

pub const POOL_CONNECTIONS: &str = "notifykit_postgres_pool_connections";
pub const POOL_MAX_CONNECTIONS: &str = "notifykit_postgres_pool_max_connections";
pub const TENANT_WAIT_SECONDS: &str = "notifykit_postgres_tenant_wait_seconds";
pub const TENANT_BUSY_TOTAL: &str = "notifykit_postgres_tenant_busy_total";
pub const WRITE_BATCHES_TOTAL: &str = "notifykit_postgres_write_batches_total";
pub const BATCHED_WRITES_TOTAL: &str = "notifykit_postgres_batched_writes_total";
pub const WRITE_BATCH_SPLITS_TOTAL: &str = "notifykit_postgres_write_batch_splits_total";

pub fn describe() {
    describe_gauge!(
        POOL_CONNECTIONS,
        "Pool connections by state (in_use, idle), sampled on every store call. in_use at \
         the maximum means callers queue for a connection. Each tenant with writes in \
         flight holds at most one."
    );
    describe_gauge!(POOL_MAX_CONNECTIONS, "Configured pool size.");
    describe_histogram!(
        TENANT_WAIT_SECONDS,
        Unit::Seconds,
        "Time a durable write waited in its tenant's queue before its batch started."
    );
    describe_counter!(
        TENANT_BUSY_TOTAL,
        "Durable writes refused because their tenant's queue was full (max_queued_writes) \
         or didn't reach them within acquire_timeout. Only that tenant is affected."
    );
    describe_counter!(
        WRITE_BATCHES_TOTAL,
        "Group-commit statements run. Divide batched_writes_total by this for the mean \
         batch size: near 1 when idle, growing with a tenant's load."
    );
    describe_counter!(
        BATCHED_WRITES_TOTAL,
        "Durable writes stored through group commit."
    );
    describe_counter!(
        WRITE_BATCH_SPLITS_TOTAL,
        "Batches the database refused because of one write's data, retried write by write \
         so only that one fails."
    );
}
