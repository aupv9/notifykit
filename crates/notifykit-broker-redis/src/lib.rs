//! Redis Pub/Sub [`EventBroker`] for running NotifyKit on several nodes.
//!
//! Every node publishes accepted notifications to Redis and subscribes to
//! them, so a user connected to node A receives events accepted by node B.
//!
//! Pub/Sub is fire-and-forget: Redis keeps nothing for a subscriber that is
//! disconnected or too slow. This broker never hides that. A lost and then
//! restored subscription is reported as [`BrokerError::Interrupted`], and
//! falling behind as [`BrokerError::Lagged`]. The engine then re-reads durable
//! events from the store for every live connection.
//!
//! Channels are `{prefix}:t:{tenant}` and `{prefix}:t:{tenant}:u:{user}`.
//! Each node pattern-subscribes to `{prefix}:t:*`, so every node sees every
//! event. That is fine for a handful of gateway nodes. Routing only to nodes
//! that hold the user is a later optimisation.
//!
//! With Redis Cluster, classic Pub/Sub messages are broadcast to every shard.
//! That works, but cluster-bus traffic grows with the shard count.

mod channels;
pub mod metrics;
mod subscriber;

use std::{fmt, sync::Arc, time::Duration};

use notifykit_core::{
    BrokerError, EventBroker, EventStream, RoutingKey, RoutingPattern, async_trait, wire,
};
use notifykit_types::NotificationEvent;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use tokio::sync::{mpsc, oneshot};

use crate::{
    channels::Channels,
    subscriber::{Subscriber, WatchCommand},
};

/// How events reach nodes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Routing {
    /// Each node subscribes to the channels of the users and tenants it has
    /// connections for, and only receives their events.
    #[default]
    Targeted,
    /// Every node receives every event and filters locally. Simpler, and
    /// fine for a few nodes; traffic grows with nodes × events.
    Broadcast,
}

#[derive(Clone, Debug)]
pub struct RedisBrokerConfig {
    /// `redis://[[user]:password@]host[:port][/db]`.
    pub url: String,
    /// Prefix of every channel, so several deployments can share one Redis.
    pub channel_prefix: String,
    /// Upper bound for connecting, for each PUBLISH and for each PING.
    pub command_timeout: Duration,
    /// Events buffered between the Redis reader and the dispatcher. When it
    /// is full, further events are dropped and reported as `Lagged`.
    pub buffer_capacity: usize,
    /// How often the subscription connection is PINGed. Without it, a
    /// connection that dies without a TCP FIN (network partition, NAT
    /// timeout) would wait forever for messages that never come.
    pub ping_interval: Duration,
    /// First delay before re-subscribing after the connection is lost.
    /// Doubles on every failed attempt, up to `reconnect_max`.
    pub reconnect_min: Duration,
    pub reconnect_max: Duration,
    pub routing: Routing,
}

impl Default for RedisBrokerConfig {
    fn default() -> Self {
        Self {
            url: "redis://127.0.0.1:6379".into(),
            channel_prefix: "notifykit".into(),
            command_timeout: Duration::from_secs(2),
            buffer_capacity: 16_384,
            ping_interval: Duration::from_secs(15),
            reconnect_min: Duration::from_millis(100),
            reconnect_max: Duration::from_secs(5),
            routing: Routing::default(),
        }
    }
}

/// Cheap to clone; clones share connections.
#[derive(Clone)]
pub struct RedisBroker {
    inner: Arc<Inner>,
}

struct Inner {
    client: redis::Client,
    publisher: ConnectionManager,
    channels: Channels,
    config: RedisBrokerConfig,
    /// Commands for the `Watched` subscription's task, once there is one.
    watcher: std::sync::Mutex<Option<mpsc::UnboundedSender<WatchCommand>>>,
}

/// Events per pipeline in `publish_batch`: large enough to amortize the
/// round trip, small enough to stay well within the response timeout.
pub const PUBLISH_PIPELINE: usize = 512;

impl RedisBroker {
    /// Connects the publishing connection. Fails if Redis is unreachable, so
    /// a misconfigured node fails at startup rather than on first use.
    pub async fn connect(config: RedisBrokerConfig) -> Result<Self, BrokerError> {
        let client = redis::Client::open(config.url.as_str()).map_err(backend)?;
        let publisher = client
            .get_connection_manager_with_config(
                // Few retries: an unreachable Redis should fail startup in
                // about a second, not ~9 s with the default six. At runtime
                // the manager reconnects again on the next command anyway.
                ConnectionManagerConfig::new()
                    .set_connection_timeout(Some(config.command_timeout))
                    .set_response_timeout(Some(config.command_timeout))
                    .set_number_of_retries(2)
                    .set_max_delay(config.reconnect_max),
            )
            .await
            .map_err(backend)?;
        Ok(Self {
            inner: Arc::new(Inner {
                client,
                publisher,
                channels: Channels::new(&config.channel_prefix),
                config,
                watcher: std::sync::Mutex::new(None),
            }),
        })
    }

    /// The Redis channel an event with `key` is published on.
    pub fn channel_for(&self, key: &RoutingKey) -> String {
        self.inner.channels.channel(key)
    }
}

impl fmt::Debug for RedisBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisBroker")
            .field("channel_prefix", &self.inner.config.channel_prefix)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl EventBroker for RedisBroker {
    async fn publish(
        &self,
        key: &RoutingKey,
        event: Arc<NotificationEvent>,
    ) -> Result<(), BrokerError> {
        let payload = wire::encode(&event).map_err(backend)?;
        let mut connection = self.inner.publisher.clone();
        // The receiver count is useless here: nodes subscribe by pattern, and
        // zero receivers just means no node is up.
        let _receivers: i64 = redis::cmd("PUBLISH")
            .arg(self.inner.channels.channel(key))
            .arg(payload)
            .query_async(&mut connection)
            .await
            .map_err(backend)?;
        Ok(())
    }

    /// Pipelined: one round trip per [`PUBLISH_PIPELINE`] events instead of
    /// one per event. Commands on one connection run in the order sent, so
    /// receivers see the batch in order.
    async fn publish_batch(&self, events: &[Arc<NotificationEvent>]) -> Result<(), BrokerError> {
        for chunk in events.chunks(PUBLISH_PIPELINE) {
            let mut pipeline = redis::pipe();
            for event in chunk {
                let channel = self.inner.channels.channel(&RoutingKey::for_event(event));
                let payload = wire::encode(event).map_err(backend)?;
                pipeline.cmd("PUBLISH").arg(channel).arg(payload).ignore();
            }
            let mut connection = self.inner.publisher.clone();
            let () = pipeline
                .query_async(&mut connection)
                .await
                .map_err(backend)?;
        }
        Ok(())
    }

    fn supports_watch(&self) -> bool {
        self.inner.config.routing == Routing::Targeted
    }

    /// Needs a prior `subscribe(&RoutingPattern::Watched)`.
    async fn watch(&self, keys: &[RoutingKey]) -> Result<(), BrokerError> {
        self.send_watch_command(keys, |channels, done| WatchCommand::Watch {
            channels,
            done,
        })
        .await
    }

    async fn unwatch(&self, keys: &[RoutingKey]) -> Result<(), BrokerError> {
        self.send_watch_command(keys, |channels, done| WatchCommand::Unwatch {
            channels,
            done,
        })
        .await
    }

    /// Establishes the subscription before returning, so nothing published
    /// after `subscribe` returns can be missed. A background task keeps it
    /// alive, re-subscribing with backoff whenever the connection is lost.
    /// The task stops when the returned stream is dropped.
    async fn subscribe(&self, pattern: &RoutingPattern) -> Result<EventStream, BrokerError> {
        let subscription = self.inner.channels.subscription(pattern);
        let config = &self.inner.config;
        let pubsub = subscriber::open(&self.inner.client, &subscription, config.command_timeout)
            .await
            .map_err(backend)?;

        let (tx, mut rx) = mpsc::channel(config.buffer_capacity.max(1));
        let commands = matches!(pattern, RoutingPattern::Watched).then(|| {
            let (commands, receiver) = mpsc::unbounded_channel();
            *self
                .inner
                .watcher
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(commands);
            receiver
        });
        let subscriber =
            Subscriber::new(self.inner.client.clone(), subscription, config.clone(), tx);
        tokio::spawn(subscriber.run(pubsub, commands));

        Ok(Box::pin(futures_util::stream::poll_fn(move |cx| {
            rx.poll_recv(cx)
        })))
    }
}

impl RedisBroker {
    async fn send_watch_command(
        &self,
        keys: &[RoutingKey],
        command: impl FnOnce(Vec<String>, oneshot::Sender<()>) -> WatchCommand,
    ) -> Result<(), BrokerError> {
        let watcher = self
            .inner
            .watcher
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or(BrokerError::Closed)?;
        let channels = keys
            .iter()
            .map(|key| self.inner.channels.channel(key))
            .collect();
        let (done, confirmed) = oneshot::channel();
        watcher
            .send(command(channels, done))
            .map_err(|_| BrokerError::Closed)?;
        confirmed.await.map_err(|_| BrokerError::Closed)
    }
}

fn backend(err: impl std::error::Error + Send + Sync + 'static) -> BrokerError {
    BrokerError::Backend(Box::new(err))
}
