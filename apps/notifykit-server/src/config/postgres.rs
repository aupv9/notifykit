//! `[postgres]`: the PostgreSQL store.

use std::{fmt, time::Duration};

use notifykit::postgres::PostgresConfig;
use serde::{Deserialize, Serialize};

use super::{millis, redact_credentials};

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PostgresSection {
    pub url: String,
    pub schema: String,
    pub max_connections: u32,
    pub statement_timeout_ms: u64,
    pub migrate: bool,
    pub relay_poll_interval_ms: u64,
    /// The relay leader's session ends, freeing the lease for another node,
    /// once it has been silent this long (PostgreSQL 14+): a frozen leader
    /// can't hold the lease. `0` turns it off.
    pub relay_idle_timeout_ms: u64,
    /// Group commit: most durable writes of one tenant per statement.
    pub max_write_batch: usize,
    /// Per tenant: durable writes that may queue; more are refused at once.
    pub max_queued_writes: usize,
}

impl Default for PostgresSection {
    fn default() -> Self {
        let defaults = PostgresConfig::default();
        Self {
            url: defaults.url,
            schema: defaults.schema,
            max_connections: defaults.max_connections,
            statement_timeout_ms: millis(defaults.statement_timeout),
            migrate: defaults.migrate,
            relay_poll_interval_ms: millis(defaults.relay_poll_interval),
            relay_idle_timeout_ms: millis(defaults.relay_idle_timeout),
            max_write_batch: defaults.max_write_batch,
            max_queued_writes: defaults.max_queued_writes,
        }
    }
}

impl PostgresSection {
    pub fn store_config(&self) -> PostgresConfig {
        PostgresConfig {
            url: self.url.clone(),
            schema: self.schema.clone(),
            max_connections: self.max_connections,
            statement_timeout: Duration::from_millis(self.statement_timeout_ms.max(1)),
            migrate: self.migrate,
            relay_poll_interval: Duration::from_millis(self.relay_poll_interval_ms.max(10)),
            relay_idle_timeout: Duration::from_millis(self.relay_idle_timeout_ms),
            max_write_batch: self.max_write_batch.max(1),
            max_queued_writes: self.max_queued_writes.max(1),
            ..PostgresConfig::default()
        }
    }
}

/// The URL may carry a password; the config is logged at startup.
impl fmt::Debug for PostgresSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresSection")
            .field("url", &redact_credentials(&self.url))
            .field("schema", &self.schema)
            .field("max_connections", &self.max_connections)
            .field("statement_timeout_ms", &self.statement_timeout_ms)
            .field("migrate", &self.migrate)
            .field("relay_poll_interval_ms", &self.relay_poll_interval_ms)
            .field("relay_idle_timeout_ms", &self.relay_idle_timeout_ms)
            .field("max_write_batch", &self.max_write_batch)
            .field("max_queued_writes", &self.max_queued_writes)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_password_never_reaches_the_log() {
        let postgres = PostgresSection {
            url: "postgres://app:s3cret@db:5432/app".into(),
            ..PostgresSection::default()
        };
        let printed = format!("{postgres:?}");
        assert!(!printed.contains("s3cret"));
        assert!(printed.contains("postgres://***@db:5432/app"));
    }
}
