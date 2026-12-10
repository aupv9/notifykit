//! `[redis]`, `[nats]` and `[kafka]`: the brokers NotifyKit ships.

use std::{fmt, time::Duration};

use notifykit::{
    kafka::{KafkaBrokerConfig, KafkaSasl, KafkaTls, SaslMechanism},
    nats::{NatsBrokerConfig, Routing as NatsRouting},
    redis::{RedisBrokerConfig, Routing},
};
use serde::{Deserialize, Serialize};

use super::{millis, redact_credentials};

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RedisConfig {
    pub url: String,
    pub channel_prefix: String,
    pub command_timeout_ms: u64,
    pub buffer_capacity: usize,
    pub ping_interval_ms: u64,
    pub reconnect_min_ms: u64,
    pub reconnect_max_ms: u64,
    pub routing: RoutingMode,
}

impl Default for RedisConfig {
    fn default() -> Self {
        let defaults = RedisBrokerConfig::default();
        Self {
            url: defaults.url,
            channel_prefix: defaults.channel_prefix,
            command_timeout_ms: millis(defaults.command_timeout),
            buffer_capacity: defaults.buffer_capacity,
            ping_interval_ms: millis(defaults.ping_interval),
            reconnect_min_ms: millis(defaults.reconnect_min),
            reconnect_max_ms: millis(defaults.reconnect_max),
            routing: match defaults.routing {
                Routing::Targeted => RoutingMode::Targeted,
                Routing::Broadcast => RoutingMode::Broadcast,
            },
        }
    }
}

impl RedisConfig {
    pub fn broker_config(&self) -> RedisBrokerConfig {
        RedisBrokerConfig {
            url: self.url.clone(),
            channel_prefix: self.channel_prefix.clone(),
            command_timeout: Duration::from_millis(self.command_timeout_ms.max(1)),
            buffer_capacity: self.buffer_capacity,
            ping_interval: Duration::from_millis(self.ping_interval_ms.max(10)),
            reconnect_min: Duration::from_millis(self.reconnect_min_ms),
            reconnect_max: Duration::from_millis(self.reconnect_max_ms),
            routing: match self.routing {
                RoutingMode::Targeted => Routing::Targeted,
                RoutingMode::Broadcast => Routing::Broadcast,
            },
        }
    }
}

/// The URL may carry a password; the config is logged at startup.
impl fmt::Debug for RedisConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisConfig")
            .field("url", &redact_credentials(&self.url))
            .field("channel_prefix", &self.channel_prefix)
            .field("command_timeout_ms", &self.command_timeout_ms)
            .field("buffer_capacity", &self.buffer_capacity)
            .field("ping_interval_ms", &self.ping_interval_ms)
            .field("reconnect_min_ms", &self.reconnect_min_ms)
            .field("reconnect_max_ms", &self.reconnect_max_ms)
            .field("routing", &self.routing)
            .finish()
    }
}

/// `redis.routing`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RoutingMode {
    /// Nodes subscribe only to the users and tenants they have connections for.
    Targeted,
    /// Every node receives every event.
    Broadcast,
}

/// `[nats]` / `NOTIFYKIT_NATS__*`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct NatsSection {
    /// Comma-separated; may carry credentials (`nats://user:pass@host:4222`).
    pub url: String,
    pub subject_prefix: String,
    /// `broadcast` (default; any topology) or `targeted` (per tenant; a
    /// single NATS server only, see the README).
    pub routing: RoutingMode,
    pub request_timeout_ms: u64,
    pub buffer_capacity: usize,
    pub ping_interval_ms: u64,
}

impl Default for NatsSection {
    fn default() -> Self {
        let defaults = NatsBrokerConfig::default();
        Self {
            url: defaults.url,
            subject_prefix: defaults.subject_prefix,
            routing: RoutingMode::Broadcast,
            request_timeout_ms: millis(defaults.request_timeout),
            buffer_capacity: defaults.buffer_capacity,
            ping_interval_ms: millis(defaults.ping_interval),
        }
    }
}

impl NatsSection {
    pub fn broker_config(&self) -> NatsBrokerConfig {
        NatsBrokerConfig {
            url: self.url.clone(),
            subject_prefix: self.subject_prefix.clone(),
            routing: match self.routing {
                RoutingMode::Targeted => NatsRouting::Targeted,
                RoutingMode::Broadcast => NatsRouting::Broadcast,
            },
            request_timeout: Duration::from_millis(self.request_timeout_ms.max(1)),
            buffer_capacity: self.buffer_capacity,
            ping_interval: Duration::from_millis(self.ping_interval_ms.max(100)),
        }
    }
}

impl fmt::Debug for NatsSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let urls: Vec<String> = self
            .url
            .split(',')
            .map(|url| redact_credentials(url.trim()))
            .collect();
        f.debug_struct("NatsSection")
            .field("url", &urls.join(","))
            .field("subject_prefix", &self.subject_prefix)
            .field("routing", &self.routing)
            .finish_non_exhaustive()
    }
}

/// `[kafka]` / `NOTIFYKIT_KAFKA__*`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct KafkaSection {
    /// Bootstrap servers, comma-separated.
    pub brokers: String,
    pub topic: String,
    pub create_topic: bool,
    /// Only when creating the topic; fixed afterwards.
    pub partitions: i32,
    /// Only when creating the topic; 3 in production.
    pub replication_factor: i16,
    pub request_timeout_ms: u64,
    pub buffer_capacity: usize,
    pub fetch_max_wait_ms: u64,
    pub tls: bool,
    /// PEM file with extra CA certificates (with `tls`).
    pub tls_ca_file: Option<std::path::PathBuf>,
    /// `plain`, `scram-sha-256` or `scram-sha-512`; unset: no SASL.
    pub sasl_mechanism: Option<SaslKind>,
    pub sasl_username: String,
    /// Prefer `NOTIFYKIT_KAFKA__SASL_PASSWORD` from a Secret.
    pub sasl_password: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
/// Kafka's mechanism names, lowercase (kebab-case would give `scram-sha256`).
pub enum SaslKind {
    #[serde(rename = "plain")]
    Plain,
    #[serde(rename = "scram-sha-256")]
    ScramSha256,
    #[serde(rename = "scram-sha-512")]
    ScramSha512,
}

impl Default for KafkaSection {
    fn default() -> Self {
        let defaults = KafkaBrokerConfig::default();
        Self {
            brokers: defaults.brokers,
            topic: defaults.topic,
            create_topic: defaults.create_topic,
            partitions: defaults.partitions,
            replication_factor: defaults.replication_factor,
            request_timeout_ms: millis(defaults.request_timeout),
            buffer_capacity: defaults.buffer_capacity,
            fetch_max_wait_ms: millis(defaults.fetch_max_wait),
            tls: false,
            tls_ca_file: None,
            sasl_mechanism: None,
            sasl_username: String::new(),
            sasl_password: String::new(),
        }
    }
}

impl KafkaSection {
    pub fn broker_config(&self) -> KafkaBrokerConfig {
        KafkaBrokerConfig {
            brokers: self.brokers.clone(),
            topic: self.topic.clone(),
            create_topic: self.create_topic,
            partitions: self.partitions,
            replication_factor: self.replication_factor,
            request_timeout: Duration::from_millis(self.request_timeout_ms.max(1)),
            buffer_capacity: self.buffer_capacity,
            fetch_max_wait: Duration::from_millis(self.fetch_max_wait_ms.max(1)),
            tls: self.tls.then(|| KafkaTls {
                ca_file: self.tls_ca_file.clone(),
            }),
            sasl: self.sasl_mechanism.map(|kind| KafkaSasl {
                mechanism: match kind {
                    SaslKind::Plain => SaslMechanism::Plain,
                    SaslKind::ScramSha256 => SaslMechanism::ScramSha256,
                    SaslKind::ScramSha512 => SaslMechanism::ScramSha512,
                },
                username: self.sasl_username.clone(),
                password: self.sasl_password.clone(),
            }),
            ..KafkaBrokerConfig::default()
        }
    }
}

/// The SASL password must never reach the logs.
impl fmt::Debug for KafkaSection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSection")
            .field("brokers", &self.brokers)
            .field("topic", &self.topic)
            .field("partitions", &self.partitions)
            .field("tls", &self.tls)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field(
                "sasl_password",
                &(!self.sasl_password.is_empty()).then_some("<redacted>"),
            )
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[test]
    fn broker_secrets_never_reach_the_log() {
        let config = Config {
            nats: NatsSection {
                url: "nats://app:s3cret@n1:4222, nats://app:s3cret@n2:4222".into(),
                ..NatsSection::default()
            },
            kafka: KafkaSection {
                sasl_mechanism: Some(SaslKind::ScramSha512),
                sasl_username: "app".into(),
                sasl_password: "s3cret".into(),
                ..KafkaSection::default()
            },
            ..Config::default()
        };
        let printed = format!("{config:?}");
        assert!(!printed.contains("s3cret"), "{printed}");
        assert!(printed.contains("nats://***@n1:4222,nats://***@n2:4222"));

        let config = RedisConfig {
            url: "redis://:s3cret@cache:6379".into(),
            ..RedisConfig::default()
        };
        assert!(!format!("{config:?}").contains("s3cret"));
    }

    #[test]
    fn kafka_section_maps_tls_and_sasl() {
        let section: KafkaSection = serde_json::from_value(serde_json::json!({
            "brokers": "k1:9093,k2:9093",
            "tls": true,
            "sasl_mechanism": "scram-sha-256",
            "sasl_username": "app",
            "sasl_password": "pw",
        }))
        .unwrap();
        let config = section.broker_config();
        assert!(config.tls.is_some());
        let sasl = config.sasl.unwrap();
        assert_eq!(sasl.mechanism, SaslMechanism::ScramSha256);
        assert_eq!(
            (sasl.username.as_str(), sasl.password.as_str()),
            ("app", "pw")
        );
        assert!(KafkaSection::default().broker_config().sasl.is_none());
        // NATS stays on broadcast unless asked: correct with any topology.
        assert_eq!(
            NatsSection::default().broker_config().routing,
            NatsRouting::Broadcast
        );
    }
}
