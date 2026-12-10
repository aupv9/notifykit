//! NATS (core pub/sub) [`EventBroker`] for NotifyKit.
//!
//! * **Subjects.** One per tenant, `{prefix}.t.{tenant}`. Every event of a
//!   tenant, whether for one user, several or all, goes there.
//! * **Why per tenant, not per user like Redis.** async-nats hands each
//!   subscription its own channel, so the order *between* subscriptions is
//!   lost on the client. A user's direct events and their tenant's
//!   broadcasts share one cursor sequence; if they arrived on two
//!   subscriptions, a later cursor could overtake an earlier one, and the
//!   earlier one would then be skipped as already seen. One subscription
//!   per tenant keeps a tenant's events in publish order.
//! * **Routing.** `Broadcast` (default): every node subscribes to
//!   `{prefix}.t.*` and receives everything. `Targeted`: a node subscribes
//!   only to the tenants it holds streams for. Targeted is safe with a
//!   single NATS server (or every node on the same one). In a NATS cluster,
//!   interest spreads between servers asynchronously, so a node's first
//!   stream of a tenant could miss events published elsewhere in that
//!   window; use `Broadcast` there.
//! * **Confirmation.** `flush` in async-nats only empties the socket buffer.
//!   Where a guarantee is needed (a watch has taken effect, a relay batch
//!   was accepted, re-subscriptions after a reconnect), a request to a
//!   subject nobody serves makes the server answer "no responders": a real
//!   round trip, after everything sent before it on this connection.
//! * **Gaps.** Core NATS doesn't keep messages. A reconnect, a slow
//!   consumer inside async-nats, or a full dispatcher queue all lose
//!   events, and each is reported on the subscription as
//!   [`BrokerError::Interrupted`] or [`BrokerError::Lagged`], so the engine
//!   re-reads the store.

pub mod metrics;
mod subjects;
mod subscriber;

use std::{fmt, sync::Arc, time::Duration};

use async_nats::{Client, ConnectOptions, Event, RequestErrorKind, connection::State};
use notifykit_core::{
    BrokerError, EventBroker, EventStream, RoutingKey, RoutingPattern, async_trait, wire,
};
use notifykit_types::NotificationEvent;
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::{
    subjects::Subjects,
    subscriber::{Command, Subscription},
};

/// Which nodes receive an event (see the crate docs).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Routing {
    /// Every node receives every event. Correct with any NATS topology.
    #[default]
    Broadcast,
    /// Nodes receive the events of tenants they hold streams for. Use with a
    /// single NATS server only.
    Targeted,
}

#[derive(Clone)]
pub struct NatsBrokerConfig {
    /// Server URLs, comma-separated: `nats://user:pass@host:4222,nats://…`.
    pub url: String,
    /// First subject tokens, dot-separated, e.g. `notifykit`.
    pub subject_prefix: String,
    pub routing: Routing,
    /// Connecting, and each confirming round trip.
    pub request_timeout: Duration,
    /// Events between the NATS reader and the dispatcher. Beyond that,
    /// events are dropped and the subscription reports `Lagged`.
    pub buffer_capacity: usize,
    /// Keepalive pings; a dead connection is noticed after two missed.
    pub ping_interval: Duration,
}

impl Default for NatsBrokerConfig {
    fn default() -> Self {
        Self {
            url: "nats://127.0.0.1:4222".into(),
            subject_prefix: "notifykit".into(),
            routing: Routing::default(),
            request_timeout: Duration::from_secs(2),
            buffer_capacity: 16_384,
            ping_interval: Duration::from_secs(10),
        }
    }
}

/// The URL may carry credentials.
impl fmt::Debug for NatsBrokerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsBrokerConfig")
            .field("url", &"<redacted>")
            .field("subject_prefix", &self.subject_prefix)
            .field("routing", &self.routing)
            .finish_non_exhaustive()
    }
}

/// Cheap to clone; clones share the connection.
#[derive(Clone)]
pub struct NatsBroker {
    inner: Arc<Inner>,
}

pub(crate) struct Inner {
    client: Client,
    subjects: Subjects,
    config: NatsBrokerConfig,
    /// Connection events, for every subscription to turn into gaps.
    events: broadcast::Sender<Event>,
    /// The `Watched` subscription's command channel, once it exists.
    watcher: std::sync::Mutex<Option<mpsc::UnboundedSender<Command>>>,
}

impl NatsBroker {
    /// Connects; fails if no server answers within `request_timeout`, so a
    /// misconfigured node fails at startup. Afterwards async-nats
    /// reconnects on its own, forever.
    pub async fn connect(config: NatsBrokerConfig) -> Result<Self, BrokerError> {
        let subjects = Subjects::new(&config.subject_prefix).map_err(backend)?;
        let (events, _) = broadcast::channel(256);
        let forward = events.clone();
        let was_disconnected = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let client = ConnectOptions::new()
            .name("notifykit")
            .connection_timeout(config.request_timeout)
            .request_timeout(Some(config.request_timeout))
            .ping_interval(config.ping_interval)
            .event_callback(move |event| {
                let (forward, was_disconnected) = (forward.clone(), Arc::clone(&was_disconnected));
                async move {
                    use std::sync::atomic::Ordering::Relaxed;
                    match &event {
                        Event::Disconnected => {
                            was_disconnected.store(true, Relaxed);
                            ::metrics::gauge!(crate::metrics::NATS_CONNECTED).set(0.0);
                        }
                        Event::Connected => {
                            ::metrics::gauge!(crate::metrics::NATS_CONNECTED).set(1.0);
                            if was_disconnected.swap(false, Relaxed) {
                                ::metrics::counter!(crate::metrics::NATS_RECONNECTS_TOTAL)
                                    .increment(1);
                            }
                        }
                        Event::SlowConsumer(_) => {
                            ::metrics::counter!(crate::metrics::NATS_SLOW_CONSUMER_TOTAL)
                                .increment(1);
                        }
                        _ => {}
                    }
                    let _ = forward.send(event);
                }
            })
            .connect(config.url.as_str())
            .await
            .map_err(backend)?;
        let broker = Self {
            inner: Arc::new(Inner {
                client,
                subjects,
                config,
                events,
                watcher: std::sync::Mutex::new(None),
            }),
        };
        broker.inner.round_trip().await?;
        ::metrics::gauge!(crate::metrics::NATS_CONNECTED).set(1.0);
        Ok(broker)
    }

    /// The subject an event with this key is published on.
    pub fn subject_for(&self, key: &RoutingKey) -> String {
        self.inner.subjects.tenant(key.tenant_id())
    }

    async fn send_watch_command(
        &self,
        keys: &[RoutingKey],
        make: impl FnOnce(Vec<RoutingKey>, oneshot::Sender<Result<(), BrokerError>>) -> Command,
    ) -> Result<(), BrokerError> {
        let sender = self
            .inner
            .watcher
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| backend(NotSubscribed))?;
        let (done, confirmed) = oneshot::channel();
        sender
            .send(make(keys.to_vec(), done))
            .map_err(|_| backend(NotSubscribed))?;
        confirmed.await.map_err(|_| backend(NotSubscribed))?
    }
}

impl Inner {
    /// While disconnected, async-nats queues publishes until its buffer is
    /// full and then waits; bounded here so a send fails instead of hanging.
    async fn publish(&self, subject: String, payload: Vec<u8>) -> Result<(), BrokerError> {
        match tokio::time::timeout(
            self.config.request_timeout,
            self.client.publish(subject, payload.into()),
        )
        .await
        {
            Ok(result) => result.map_err(backend),
            Err(elapsed) => Err(backend(elapsed)),
        }
    }

    /// Proves the server has processed everything this connection sent
    /// before: a request nobody serves is answered "no responders". While
    /// disconnected it returns `Ok(false)` at once: the reconnect will
    /// report a gap that covers whatever this was meant to confirm.
    pub(crate) async fn round_trip(&self) -> Result<bool, BrokerError> {
        if self.client.connection_state() != State::Connected {
            return Ok(false);
        }
        let probe = self.subjects.probe();
        match self.client.request(probe, bytes::Bytes::new()).await {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == RequestErrorKind::NoResponders => Ok(true),
            Err(_) if self.client.connection_state() != State::Connected => Ok(false),
            Err(err) => Err(backend(err)),
        }
    }
}

impl fmt::Debug for NatsBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NatsBroker")
            .field("subject_prefix", &self.inner.config.subject_prefix)
            .field("routing", &self.inner.config.routing)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
#[error("watch needs an active `Watched` subscription")]
struct NotSubscribed;

#[async_trait]
impl EventBroker for NatsBroker {
    /// Queued on the connection: at most once, like the delivery itself.
    async fn publish(
        &self,
        key: &RoutingKey,
        event: Arc<NotificationEvent>,
    ) -> Result<(), BrokerError> {
        let payload = wire::encode(&event).map_err(backend)?;
        self.inner.publish(self.subject_for(key), payload).await
    }

    /// Publishes in order, then confirms with a round trip: when this
    /// returns `Ok`, the server has routed every event. The relay only
    /// moves its checkpoint after that.
    async fn publish_batch(&self, events: &[Arc<NotificationEvent>]) -> Result<(), BrokerError> {
        for event in events {
            let payload = wire::encode(event).map_err(backend)?;
            self.inner
                .publish(self.inner.subjects.tenant(event.tenant()), payload)
                .await?;
        }
        if self.inner.round_trip().await? {
            Ok(())
        } else {
            // Disconnected: what was queued may be lost. Fail, so the relay
            // retries the batch once the connection is back.
            Err(BrokerError::Interrupted)
        }
    }

    async fn subscribe(&self, pattern: &RoutingPattern) -> Result<EventStream, BrokerError> {
        let (subscription, commands) =
            Subscription::start(Arc::clone(&self.inner), pattern).await?;
        if let Some(commands) = commands {
            *self
                .inner
                .watcher
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(commands);
        }
        Ok(subscription)
    }

    fn supports_watch(&self) -> bool {
        self.inner.config.routing == Routing::Targeted
    }

    /// Subscribes to the keys' tenants (if not yet) and confirms with a round
    /// trip before returning.
    async fn watch(&self, keys: &[RoutingKey]) -> Result<(), BrokerError> {
        self.send_watch_command(keys, |keys, done| Command::Watch { keys, done })
            .await
    }

    async fn unwatch(&self, keys: &[RoutingKey]) -> Result<(), BrokerError> {
        self.send_watch_command(keys, |keys, done| Command::Unwatch { keys, done })
            .await
    }
}

pub(crate) fn backend(err: impl std::error::Error + Send + Sync + 'static) -> BrokerError {
    BrokerError::Backend(Box::new(err))
}
