//! The server's configuration: [`Config`], read by [`Config::figment`],
//! and its sections.

mod auth;
mod brokers;
mod channels;
mod http;
mod postgres;

use std::{net::SocketAddr, time::Duration};

use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};
use notifykit::EngineConfig;
use serde::{Deserialize, Serialize};

pub use self::{
    auth::{AuthMode, AuthSection},
    brokers::{KafkaSection, NatsSection, RedisConfig, RoutingMode, SaslKind},
    channels::{ChannelsSection, TenantWebhooksSection},
    http::{CorsSection, SseConfig},
    postgres::PostgresSection,
};
use crate::backends::Scope;
pub use crate::roles::RoleSet;

/// Server configuration.
///
/// Sources, later ones override earlier ones:
/// 1. built-in defaults,
/// 2. the TOML file at `$NOTIFYKIT_CONFIG` (default `notifykit.toml`, optional),
/// 3. `NOTIFYKIT_*` environment variables, `__` separating nesting levels,
///    e.g. `NOTIFYKIT_ENGINE__CONNECTION_QUEUE_CAPACITY=512`,
///    `NOTIFYKIT_BROKER=redis`, `NOTIFYKIT_REDIS__URL=redis://redis:6379`,
///    `NOTIFYKIT_STORE=postgres`, `NOTIFYKIT_POSTGRES__URL=postgres://…`.
///
/// `store` and `broker` name backends registered in the server's
/// [`Backends`](crate::Backends); a backend registered by an embedding
/// application reads its own `[<name>]` section (see
/// [`BackendContext::section`](crate::BackendContext::section)).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// `all`, or any of `api`, `gateway`, `worker` (see `roles`).
    pub role: RoleSet,
    pub listen: SocketAddr,
    /// Which broker moves events between nodes: `memory` (default),
    /// `redis`, `nats`, `kafka`, or one the application registered.
    pub broker: String,
    /// Where durable notifications are kept: `memory` (default),
    /// `postgres`, or one the application registered.
    pub store: String,
    pub engine: EngineConfig,
    pub sse: SseConfig,
    pub memory: MemoryConfig,
    pub redis: RedisConfig,
    pub nats: NatsSection,
    pub kafka: KafkaSection,
    pub postgres: PostgresSection,
    pub auth: AuthSection,
    pub metrics: MetricsSection,
    pub tracing: TracingSection,
    pub grpc: GrpcSection,
    pub cors: CorsSection,
    pub channels: ChannelsSection,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            // Loopback by default: the dev authenticator trusts clients.
            listen: SocketAddr::from(([127, 0, 0, 1], 8080)),
            broker: "memory".into(),
            role: RoleSet::ALL,
            store: "memory".into(),
            engine: EngineConfig::default(),
            sse: SseConfig::default(),
            memory: MemoryConfig::default(),
            redis: RedisConfig::default(),
            nats: NatsSection::default(),
            kafka: KafkaSection::default(),
            postgres: PostgresSection::default(),
            auth: AuthSection::default(),
            metrics: MetricsSection::default(),
            tracing: TracingSection::default(),
            grpc: GrpcSection::default(),
            cors: CorsSection::default(),
            channels: ChannelsSection::default(),
        }
    }
}

impl Config {
    /// Split roles share state through the store and the broker, so they
    /// need both to be [`Scope::Shared`]; `store` and `broker` have these
    /// scopes.
    pub fn check_roles(&self, store: Scope, broker: Scope) -> Result<(), String> {
        if self.role.is_all() {
            return Ok(());
        }
        if store != Scope::Shared {
            return Err(format!(
                "role = {:?} needs a shared store, and store = {:?} keeps its state per node: \
                 split nodes share notifications, the outbox and deliveries through it (e.g. \
                 store = postgres)",
                self.role, self.store
            ));
        }
        if broker != Scope::Shared {
            return Err(format!(
                "role = {:?} needs a shared broker, and broker = {:?} only delivers within one \
                 node: gateways receive what workers relay through it (e.g. broker = redis, \
                 nats or kafka)",
                self.role, self.broker
            ));
        }
        Ok(())
    }

    /// The configuration's sources, later ones overriding earlier ones:
    /// defaults, the TOML file (`$NOTIFYKIT_CONFIG`, default
    /// `notifykit.toml`, optional), `NOTIFYKIT_*` variables. Backends read
    /// their own sections from it.
    pub fn figment() -> Figment {
        let file = std::env::var("NOTIFYKIT_CONFIG").unwrap_or_else(|_| "notifykit.toml".into());
        Figment::from(Serialized::defaults(Self::default()))
            .merge(Toml::file(file))
            .merge(Env::prefixed("NOTIFYKIT_").ignore(&["config"]).split("__"))
    }

    pub fn load() -> Result<Self, Box<figment::Error>> {
        Self::figment().extract().map_err(Box::new)
    }
}

/// `[grpc]` / `NOTIFYKIT_GRPC__*`: the gRPC API on its own port.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GrpcSection {
    pub enabled: bool,
    /// Loopback by default, like `listen`.
    pub listen: SocketAddr,
}

impl Default for GrpcSection {
    fn default() -> Self {
        Self {
            enabled: true,
            listen: SocketAddr::from(([127, 0, 0, 1], 9090)),
        }
    }
}

/// `[tracing]` / `NOTIFYKIT_TRACING__*`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TracingSection {
    /// OTLP/HTTP collector base URL, e.g. `http://otel-collector:4318`;
    /// spans go to `{endpoint}/v1/traces`. Unset (and no
    /// `OTEL_EXPORTER_OTLP_ENDPOINT`): traces are not exported.
    pub otlp_endpoint: Option<String>,
    pub service_name: String,
    /// Share of new traces kept, 0.0 to 1.0. Traces started by a caller that
    /// sends `traceparent` follow the caller's decision.
    pub sample_ratio: f64,
}

impl Default for TracingSection {
    fn default() -> Self {
        Self {
            otlp_endpoint: None,
            service_name: "notifykit".into(),
            sample_ratio: 1.0,
        }
    }
}

/// `[metrics]` / `NOTIFYKIT_METRICS__*`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MetricsSection {
    /// Serve Prometheus metrics at `GET /metrics` on `listen`.
    pub enabled: bool,
    /// A separate port, so metrics never share the public API listener.
    /// In Kubernetes use `0.0.0.0:9464` and let Prometheus scrape the pod.
    pub listen: SocketAddr,
}

impl Default for MetricsSection {
    fn default() -> Self {
        Self {
            enabled: true,
            listen: SocketAddr::from(([127, 0, 0, 1], 9464)),
        }
    }
}

/// `[memory]`: the in-memory broker and store (one node).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MemoryConfig {
    pub broker_capacity: usize,
    pub store_max_events: usize,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            broker_capacity: 16_384,
            store_max_events: 100_000,
        }
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// `redis://user:secret@host:6379/0` -> `redis://***@host:6379/0`.
fn redact_credentials(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    match rest.rsplit_once('@') {
        Some((_, host)) => format!("{scheme}://***@{host}"),
        None => url.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure's type is figment::Jail's"
    )]
    fn split_roles_need_shared_state() {
        let backends = crate::Backends::builtin();
        figment::Jail::expect_with(|jail| {
            let config = Config::load().map_err(|err| err.to_string())?;
            assert!(config.role.is_all());
            assert_eq!(
                (config.store.as_str(), config.broker.as_str()),
                ("memory", "memory")
            );
            assert!(
                backends.resolve(&config).is_ok(),
                "all-in-one works with memory"
            );

            jail.set_env("NOTIFYKIT_ROLE", "gateway");
            let config = Config::load().map_err(|err| err.to_string())?;
            assert!(config.role.gateway && !config.role.api && !config.role.worker);
            assert!(
                backends
                    .resolve(&config)
                    .unwrap_err()
                    .contains("needs a shared store, and store = \"memory\"")
            );

            jail.set_env("NOTIFYKIT_STORE", "postgres");
            let config = Config::load().map_err(|err| err.to_string())?;
            assert_eq!(config.store, "postgres");
            assert!(
                backends
                    .resolve(&config)
                    .unwrap_err()
                    .contains("needs a shared broker")
            );

            jail.set_env("NOTIFYKIT_BROKER", "redis");
            let config = Config::load().map_err(|err| err.to_string())?;
            assert!(backends.resolve(&config).is_ok());

            jail.set_env("NOTIFYKIT_ROLE", "janitor");
            assert!(Config::load().is_err());
            Ok(())
        });
    }

    /// Tenant limits from the environment, as the Helm chart sets them, and
    /// from the TOML file.
    #[test]
    #[expect(
        clippy::result_large_err,
        reason = "the closure's type is figment::Jail's"
    )]
    fn tenant_limits_load_from_env_and_file() {
        use notifykit::{TenantLimits, TenantOverride};

        figment::Jail::expect_with(|jail| {
            assert_eq!(
                Config::load().map_err(|e| e.to_string())?.engine.limits,
                TenantLimits::default(),
                "no limits unless configured"
            );

            jail.set_env("NOTIFYKIT_ENGINE__LIMITS__PUBLISH_PER_SEC", "100");
            jail.set_env("NOTIFYKIT_ENGINE__LIMITS__CONNECTIONS", "2000");
            // As deploy/helm/notifykit renders limits.overrides.
            jail.set_env(
                "NOTIFYKIT_ENGINE__LIMITS__OVERRIDES",
                r#"[{tenant="Acme-Corp", publish_per_sec=5000, connections=0}, {tenant="internal", publish_burst=10000}]"#,
            );
            let limits = Config::load().map_err(|e| e.to_string())?.engine.limits;
            assert_eq!(
                limits,
                TenantLimits {
                    publish_per_sec: 100,
                    publish_burst: 0,
                    connections: 2000,
                    overrides: vec![
                        TenantOverride {
                            tenant: "Acme-Corp".into(),
                            publish_per_sec: Some(5000),
                            publish_burst: None,
                            connections: Some(0),
                        },
                        TenantOverride {
                            tenant: "internal".into(),
                            publish_per_sec: None,
                            publish_burst: Some(10_000),
                            connections: None,
                        },
                    ],
                }
            );

            jail.clear_env();
            jail.create_file(
                "notifykit.toml",
                r#"
                [engine.limits]
                publish_per_sec = 50
                publish_burst = 200

                [[engine.limits.overrides]]
                tenant = "internal"
                publish_per_sec = 0
                "#,
            )?;
            let limits = Config::load().map_err(|e| e.to_string())?.engine.limits;
            assert_eq!((limits.publish_per_sec, limits.publish_burst), (50, 200));
            assert_eq!(limits.overrides[0].tenant.as_str(), "internal");
            assert_eq!(limits.overrides[0].publish_per_sec, Some(0));
            Ok(())
        });
    }

    #[test]
    fn redacts_url_credentials() {
        assert_eq!(
            redact_credentials("redis://:s3cret@cache:6379/0"),
            "redis://***@cache:6379/0"
        );
        assert_eq!(redact_credentials("rediss://user:p@ss@h"), "rediss://***@h");
        assert_eq!(
            redact_credentials("redis://cache:6379"),
            "redis://cache:6379"
        );
    }
}
