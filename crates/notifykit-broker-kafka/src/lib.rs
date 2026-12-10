//! Kafka [`EventBroker`] for NotifyKit, on `rskafka` (pure Rust: no
//! librdkafka, no C toolchain or OpenSSL in the build).
//!
//! * **One topic, partitioned by tenant.** Every event of a tenant is keyed
//!   by the tenant id and lands on one partition (Kafka's default
//!   partitioner), which keeps the tenant's events in order: the property
//!   the engine relies on to skip events it already delivered by cursor.
//! * **Every node reads every partition**, from the end at subscription
//!   time, with no consumer group: each node needs all the events, and
//!   group rebalances would only pause delivery. So nodes receive
//!   everything (no targeted routing) and filter locally.
//! * **Outages lose nothing.** Kafka keeps the messages, and a consumer
//!   resumes from its own offset after a broker or network outage: the
//!   events are late, not gone, so no gap is reported. The exceptions are
//!   reported as [`BrokerError::Lagged`]: falling behind retention, or the
//!   topic being truncated.
//! * **The partition count is fixed.** More partitions change where tenants
//!   land, which can reorder a tenant's events around the change. New
//!   partitions are picked up (read from their start), and the change is
//!   reported as [`BrokerError::Interrupted`] so every connection re-reads
//!   the store.

mod consumer;
pub mod metrics;
mod partitioner;
mod producer;
mod tls;

use std::{
    collections::BTreeMap,
    fmt,
    path::PathBuf,
    sync::{Arc, RwLock, Weak},
    time::Duration,
};

use chrono::Utc;
use futures_util::future::try_join_all;
use notifykit_core::{
    BrokerError, EventBroker, EventStream, RoutingKey, RoutingPattern, async_trait, wire,
};
use notifykit_types::{NotificationEvent, TenantId};
use rskafka::{
    BackoffConfig,
    client::{
        Client, ClientBuilder, Credentials, SaslConfig,
        error::{Error as KafkaError, ProtocolError},
        partition::{PartitionClient, UnknownTopicHandling},
    },
    record::Record,
};
use tracing::{info, warn};

use crate::{partitioner::partition_for, producer::Producer};

#[derive(Clone)]
pub struct KafkaBrokerConfig {
    /// Bootstrap servers, comma-separated: `kafka-1:9092,kafka-2:9092`.
    pub brokers: String,
    pub topic: String,
    /// Create the topic at startup if it doesn't exist.
    pub create_topic: bool,
    /// Only used when creating the topic. Fixed afterwards (see the crate
    /// docs).
    pub partitions: i32,
    /// Only used when creating the topic; use 3 in production.
    pub replication_factor: i16,
    /// Connecting, producing, and each metadata request.
    pub request_timeout: Duration,
    /// Events between the consumers and the dispatcher. When it is full,
    /// consumers wait: Kafka keeps the rest.
    pub buffer_capacity: usize,
    /// How long a fetch waits for new records before returning empty.
    pub fetch_max_wait: Duration,
    /// Bytes per fetch request (at least one record is always returned).
    pub fetch_max_bytes: i32,
    /// How often the partition count is checked for changes.
    pub metadata_refresh: Duration,
    pub tls: Option<KafkaTls>,
    pub sasl: Option<KafkaSasl>,
}

impl Default for KafkaBrokerConfig {
    fn default() -> Self {
        Self {
            brokers: "127.0.0.1:9092".into(),
            topic: "notifykit-events".into(),
            create_topic: true,
            partitions: 12,
            replication_factor: 1,
            request_timeout: Duration::from_secs(10),
            buffer_capacity: 16_384,
            fetch_max_wait: Duration::from_millis(500),
            fetch_max_bytes: 4 * 1024 * 1024,
            metadata_refresh: Duration::from_secs(30),
            tls: None,
            sasl: None,
        }
    }
}

/// TLS to the brokers: the public web roots, plus your own CA if given.
#[derive(Clone, Debug, Default)]
pub struct KafkaTls {
    /// PEM file with extra trusted CA certificates (a private CA).
    pub ca_file: Option<PathBuf>,
}

#[derive(Clone)]
pub struct KafkaSasl {
    pub mechanism: SaslMechanism,
    pub username: String,
    pub password: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SaslMechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl fmt::Debug for KafkaSasl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSasl")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .finish()
    }
}

impl fmt::Debug for KafkaBrokerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaBrokerConfig")
            .field("brokers", &self.brokers)
            .field("topic", &self.topic)
            .field("tls", &self.tls)
            .field("sasl", &self.sasl)
            .finish_non_exhaustive()
    }
}

/// Cheap to clone; clones share the connections.
#[derive(Clone)]
pub struct KafkaBroker {
    inner: Arc<Inner>,
}

pub(crate) struct Inner {
    /// Metadata, and the factory for partition clients (each with its own
    /// connection to the partition's leader).
    pub(crate) client: Client,
    config: KafkaBrokerConfig,
    /// Index = partition; replaced when the topic grows.
    partitions: RwLock<Arc<Vec<Arc<Partition>>>>,
}

/// A partition, for publishing.
pub(crate) struct Partition {
    /// Concurrent publishes share requests (see `producer`).
    producer: Producer,
}

impl KafkaBroker {
    /// Connects, creates the topic if asked to, and loads its partitions.
    /// Fails within about `request_timeout` if Kafka is unreachable.
    pub async fn connect(config: KafkaBrokerConfig) -> Result<Self, BrokerError> {
        let limit = config.request_timeout;
        let client = build_client(&config).await?;

        let mut count = topic_partitions(&client, &config.topic, limit).await?;
        if count == 0 && config.create_topic {
            create_topic(&client, &config).await?;
            count = wait_for_topic(&client, &config.topic, limit).await?;
        }
        if count == 0 {
            return Err(backend(MissingTopic(config.topic.clone())));
        }
        let partitions = open_partitions(&client, &config, 0..count).await?;
        ::metrics::gauge!(crate::metrics::KAFKA_PARTITIONS).set(count as f64);
        info!(topic = %config.topic, partitions = count, "connected to Kafka");

        let inner = Arc::new(Inner {
            client,
            config,
            partitions: RwLock::new(Arc::new(partitions)),
        });
        tokio::spawn(refresh_partitions(Arc::downgrade(&inner)));
        Ok(Self { inner })
    }

    /// The partition a tenant's events go to.
    pub fn partition_for(&self, tenant: &TenantId) -> usize {
        partition_for(tenant.as_str(), self.inner.partitions().len())
    }
}

async fn build_client(config: &KafkaBrokerConfig) -> Result<Client, BrokerError> {
    let mut builder = ClientBuilder::new(
        config
            .brokers
            .split(',')
            .map(str::trim)
            .filter(|broker| !broker.is_empty())
            .map(str::to_owned)
            .collect(),
    )
    .client_id("notifykit")
    // rskafka retries internally; bounded, so a call fails instead of
    // retrying for minutes.
    .backoff_config(BackoffConfig {
        init_backoff: Duration::from_millis(50),
        max_backoff: Duration::from_secs(1),
        base: 2.0,
        deadline: Some(config.request_timeout),
    });
    if let Some(tls) = &config.tls {
        builder = builder.tls_config(tls::client_config(tls).map_err(backend)?);
    }
    if let Some(sasl) = &config.sasl {
        let credentials = Credentials::new(sasl.username.clone(), sasl.password.clone());
        builder = builder.sasl_config(match sasl.mechanism {
            SaslMechanism::Plain => SaslConfig::Plain(credentials),
            SaslMechanism::ScramSha256 => SaslConfig::ScramSha256(credentials),
            SaslMechanism::ScramSha512 => SaslConfig::ScramSha512(credentials),
        });
    }
    bounded(config.request_timeout, builder.build()).await
}

impl Inner {
    pub(crate) fn partitions(&self) -> Arc<Vec<Arc<Partition>>> {
        Arc::clone(
            &self
                .partitions
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }
}

/// Keyed by tenant, the value in NotifyKit's wire format.
fn record(event: &NotificationEvent) -> Result<Record, BrokerError> {
    Ok(Record {
        key: Some(event.tenant().as_str().as_bytes().to_vec()),
        value: Some(wire::encode(event).map_err(backend)?),
        headers: BTreeMap::new(),
        timestamp: Utc::now(),
    })
}

impl fmt::Debug for KafkaBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaBroker")
            .field("topic", &self.inner.config.topic)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl EventBroker for KafkaBroker {
    /// Acknowledged by Kafka (all in-sync replicas) when this returns.
    async fn publish(
        &self,
        key: &RoutingKey,
        event: Arc<NotificationEvent>,
    ) -> Result<(), BrokerError> {
        let partitions = self.inner.partitions();
        let partition = &partitions[partition_for(key.tenant_id().as_str(), partitions.len())];
        partition.producer.produce(vec![record(&event)?]).await
    }

    /// All partitions at once; each partition's records keep the batch order
    /// (and may share a request with concurrent publishes).
    async fn publish_batch(&self, events: &[Arc<NotificationEvent>]) -> Result<(), BrokerError> {
        let partitions = self.inner.partitions();
        let mut per_partition: BTreeMap<usize, Vec<Record>> = BTreeMap::new();
        for event in events {
            let index = partition_for(event.tenant().as_str(), partitions.len());
            per_partition.entry(index).or_default().push(record(event)?);
        }
        try_join_all(
            per_partition
                .into_iter()
                .map(|(index, records)| partitions[index].producer.produce(records)),
        )
        .await?;
        Ok(())
    }

    async fn subscribe(&self, pattern: &RoutingPattern) -> Result<EventStream, BrokerError> {
        consumer::subscribe(Arc::clone(&self.inner), pattern).await
    }
}

/// Partition count of `topic`; 0 if it doesn't exist.
async fn topic_partitions(
    client: &Client,
    topic: &str,
    limit: Duration,
) -> Result<usize, BrokerError> {
    let topics = bounded(limit, client.list_topics()).await?;
    Ok(topics
        .iter()
        .find(|candidate| candidate.name == topic)
        .map_or(0, |found| found.partitions.len()))
}

async fn create_topic(client: &Client, config: &KafkaBrokerConfig) -> Result<(), BrokerError> {
    let controller = client.controller_client().map_err(backend)?;
    let timeout_ms = i32::try_from(config.request_timeout.as_millis()).unwrap_or(i32::MAX);
    let created = bounded(
        config.request_timeout,
        controller.create_topic(
            config.topic.clone(),
            config.partitions.max(1),
            config.replication_factor.max(1),
            timeout_ms,
        ),
    )
    .await;
    match created {
        Ok(()) => {
            info!(topic = %config.topic, partitions = config.partitions, "created the Kafka topic");
            Ok(())
        }
        // Another node created it first.
        Err(BrokerError::Backend(err))
            if matches!(
                err.downcast_ref::<KafkaError>(),
                Some(KafkaError::ServerError {
                    protocol_error: ProtocolError::TopicAlreadyExists,
                    ..
                })
            ) =>
        {
            Ok(())
        }
        Err(err) => Err(err),
    }
}

/// A new topic appears in metadata shortly after creation.
async fn wait_for_topic(
    client: &Client,
    topic: &str,
    limit: Duration,
) -> Result<usize, BrokerError> {
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        let count = topic_partitions(client, topic, limit).await?;
        if count > 0 || tokio::time::Instant::now() >= deadline {
            return Ok(count);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Clients and writers for partitions `range` of the topic.
async fn open_partitions(
    client: &Client,
    config: &KafkaBrokerConfig,
    range: std::ops::Range<usize>,
) -> Result<Vec<Arc<Partition>>, BrokerError> {
    try_join_all(range.map(|index| async move {
        let client = Arc::new(open_partition(client, config, index).await?);
        let producer = Producer::start(client, config.request_timeout);
        Ok(Arc::new(Partition { producer }))
    }))
    .await
}

pub(crate) async fn open_partition(
    client: &Client,
    config: &KafkaBrokerConfig,
    index: usize,
) -> Result<PartitionClient, BrokerError> {
    let index = i32::try_from(index).map_err(backend)?;
    bounded(
        config.request_timeout,
        client.partition_client(config.topic.clone(), index, UnknownTopicHandling::Retry),
    )
    .await
}

/// Picks up partitions added to the topic, for publishing; consumers watch
/// `Inner::partitions` for the same reason. Stops with the broker.
async fn refresh_partitions(inner: Weak<Inner>) {
    loop {
        let Some(every) = inner.upgrade().map(|inner| inner.config.metadata_refresh) else {
            return;
        };
        tokio::time::sleep(every).await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        let limit = inner.config.request_timeout;
        let known = inner.partitions().len();
        let count = match topic_partitions(&inner.client, &inner.config.topic, limit).await {
            Ok(count) => count,
            Err(err) => {
                warn!(%err, "could not refresh the Kafka topic's partitions");
                continue;
            }
        };
        if count <= known {
            continue;
        }
        match open_partitions(&inner.client, &inner.config, known..count).await {
            Ok(added) => {
                warn!(
                    topic = %inner.config.topic, from = known, to = count,
                    "the Kafka topic gained partitions; tenants move, and connections resync"
                );
                let mut all = inner.partitions().as_ref().clone();
                all.extend(added);
                *inner
                    .partitions
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(all);
                ::metrics::gauge!(crate::metrics::KAFKA_PARTITIONS).set(count as f64);
            }
            Err(err) => warn!(%err, "could not open the new Kafka partitions"),
        }
    }
}

/// rskafka has no per-request timeout; a broker that accepts a request and
/// never answers would hang the caller.
pub(crate) async fn bounded<T>(
    limit: Duration,
    request: impl Future<Output = Result<T, KafkaError>>,
) -> Result<T, BrokerError> {
    match tokio::time::timeout(limit, request).await {
        Ok(result) => result.map_err(backend),
        Err(elapsed) => Err(backend(elapsed)),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("Kafka topic {0:?} does not exist (and create_topic is off)")]
struct MissingTopic(String);

pub(crate) fn backend(err: impl std::error::Error + Send + Sync + 'static) -> BrokerError {
    BrokerError::Backend(Box::new(err))
}
