//! The background task behind a subscription stream.
//!
//! redis-rs reads Pub/Sub messages into an *unbounded* in-process queue, so
//! Redis' own `client-output-buffer-limit` never applies to a slow consumer.
//! This task drains that queue immediately and applies a bounded policy of
//! its own: a fixed-size channel to the dispatcher, and an explicit `Lagged`
//! marker when anything had to be dropped.

use std::{
    collections::BTreeSet,
    hash::{BuildHasher, RandomState},
    sync::Arc,
    time::Duration,
};

use futures_util::StreamExt;
use notifykit_core::BrokerError;
use notifykit_types::NotificationEvent;
use redis::{Client, Msg, RedisError, aio::PubSub};
use tokio::{
    sync::{
        mpsc::{self, error::TrySendError},
        oneshot,
    },
    time::{Instant, MissedTickBehavior, interval_at, sleep, timeout},
};
use tracing::{info, warn};

use notifykit_core::wire;

use crate::{RedisBrokerConfig, channels::Subscription, metrics as m};

type Item = Result<Arc<NotificationEvent>, BrokerError>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum OpenError {
    #[error(transparent)]
    Redis(#[from] RedisError),
    #[error("timed out connecting and subscribing to redis")]
    Timeout,
}

/// Changes to a `Watched` subscription, applied by the subscriber task so
/// they are ordered with (re)subscribing.
pub(crate) enum WatchCommand {
    /// `done` fires once the channels are confirmed subscribed, or once the
    /// connection is known to be lost; a reconnect then re-subscribes them
    /// and reports `Interrupted`, which covers anything missed meanwhile.
    Watch {
        channels: Vec<String>,
        done: oneshot::Sender<()>,
    },
    Unwatch {
        channels: Vec<String>,
        done: oneshot::Sender<()>,
    },
}

type Commands = Option<mpsc::UnboundedReceiver<WatchCommand>>;

async fn next_command(commands: &mut Commands) -> Option<WatchCommand> {
    match commands {
        Some(commands) => commands.recv().await,
        None => std::future::pending().await,
    }
}

/// Opens a Pub/Sub connection and waits for every subscription to be
/// confirmed.
pub(crate) async fn open(
    client: &Client,
    subscription: &Subscription,
    limit: Duration,
) -> Result<PubSub, OpenError> {
    let connect = async {
        let mut pubsub = client.get_async_pubsub().await?;
        if !subscription.channels.is_empty() {
            pubsub.subscribe(&subscription.channels).await?;
        }
        if !subscription.patterns.is_empty() {
            pubsub.psubscribe(&subscription.patterns).await?;
        }
        Ok::<_, RedisError>(pubsub)
    };
    match timeout(limit, connect).await {
        Ok(result) => Ok(result?),
        Err(_) => Err(OpenError::Timeout),
    }
}

pub(crate) struct Subscriber {
    client: Client,
    subscription: Subscription,
    config: RedisBrokerConfig,
    tx: mpsc::Sender<Item>,
    /// Events dropped since the last `Lagged` marker went out.
    lagged: u64,
    /// Channels added through `watch`, on top of `subscription`.
    watched: BTreeSet<String>,
}

impl Subscriber {
    pub fn new(
        client: Client,
        subscription: Subscription,
        config: RedisBrokerConfig,
        tx: mpsc::Sender<Item>,
    ) -> Self {
        Self {
            client,
            subscription,
            config,
            tx,
            lagged: 0,
            watched: BTreeSet::new(),
        }
    }

    /// Runs until the stream's receiver is dropped.
    pub async fn run(mut self, mut pubsub: PubSub, mut commands: Commands) {
        metrics::gauge!(m::REDIS_SUBSCRIBED).set(1.0);
        loop {
            let Some(reason) = self.pump(pubsub, &mut commands).await else {
                return;
            };
            warn!(%reason, "redis subscription lost; re-subscribing");
            metrics::gauge!(m::REDIS_SUBSCRIBED).set(0.0);
            let Some(restored) = self.reconnect(&mut commands).await else {
                return;
            };
            pubsub = restored;
            // Redis kept nothing for us while we were away. The marker must go
            // out before any newer event, so that consumers resync from their
            // last position before that position moves past the gap.
            self.lagged = 0;
            if self.tx.send(Err(BrokerError::Interrupted)).await.is_err() {
                return;
            }
            info!("redis subscription restored");
            metrics::counter!(m::REDIS_RECONNECTS_TOTAL).increment(1);
            metrics::gauge!(m::REDIS_SUBSCRIBED).set(1.0);
        }
    }

    /// Forwards messages until the connection is lost (returns why) or the
    /// stream's receiver is dropped (returns `None`).
    async fn pump(&mut self, pubsub: PubSub, commands: &mut Commands) -> Option<String> {
        let (mut sink, mut messages) = pubsub.split();
        let period = self.config.ping_interval.max(Duration::from_millis(10));
        let mut ping = interval_at(Instant::now() + period, period);
        ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let tx = self.tx.clone();

        loop {
            tokio::select! {
                () = tx.closed() => return None,
                message = messages.next() => match message {
                    Some(message) => self.forward(&message),
                    None => return Some("connection closed".to_owned()),
                },
                // Flush a pending gap marker as soon as there is room, even if
                // no further message arrives to carry it.
                permit = tx.reserve(), if self.lagged > 0 => {
                    let Ok(permit) = permit else { return None };
                    permit.send(Err(BrokerError::Lagged { skipped: self.lagged }));
                    self.lagged = 0;
                }
                command = next_command(commands) => match command {
                    // The broker is gone; keep delivering what we have.
                    None => *commands = None,
                    Some(WatchCommand::Watch { channels, done }) => {
                        let new: Vec<String> = channels
                            .into_iter()
                            .filter(|channel| self.watched.insert(channel.clone()))
                            .collect();
                        if !new.is_empty() {
                            let subscribed =
                                timeout(self.config.command_timeout, sink.subscribe(&new)).await;
                            if !matches!(subscribed, Ok(Ok(()))) {
                                // Reconnecting re-subscribes `watched` and
                                // reports a gap, which covers this window.
                                let _ = done.send(());
                                return Some(format!("subscribe failed: {subscribed:?}"));
                            }
                        }
                        let _ = done.send(());
                    }
                    Some(WatchCommand::Unwatch { channels, done }) => {
                        for channel in &channels {
                            self.watched.remove(channel);
                        }
                        // Best effort: a leftover subscription only costs
                        // traffic, and a reconnect drops it.
                        let _ = timeout(self.config.command_timeout, sink.unsubscribe(&channels)).await;
                        let _ = done.send(());
                    }
                },
                _ = ping.tick() => {
                    match timeout(self.config.command_timeout, sink.ping::<redis::Value>()).await {
                        Ok(Ok(_)) => {}
                        Ok(Err(err)) => return Some(format!("ping failed: {err}")),
                        Err(_) => return Some("ping timed out".to_owned()),
                    }
                }
            }
        }
    }

    fn forward(&mut self, message: &Msg) {
        let event = match wire::decode(message.get_payload_bytes()) {
            Ok(event) => event,
            Err(err) => {
                warn!(channel = message.get_channel_name(), %err, "skipping undecodable message");
                metrics::counter!(m::REDIS_UNDECODABLE_TOTAL).increment(1);
                return;
            }
        };
        // A pending gap marker goes first; until it fits, newer events are
        // dropped too (and counted), never reordered ahead of it.
        if self.lagged > 0 {
            match self.tx.try_send(Err(BrokerError::Lagged {
                skipped: self.lagged,
            })) {
                Ok(()) => self.lagged = 0,
                Err(_) => {
                    self.dropped();
                    return;
                }
            }
        }
        match self.tx.try_send(Ok(Arc::new(event))) {
            Ok(()) | Err(TrySendError::Closed(_)) => {}
            Err(TrySendError::Full(_)) => self.dropped(),
        }
    }

    /// An event that couldn't be handed to the dispatcher; reported as a gap.
    fn dropped(&mut self) {
        self.lagged += 1;
        metrics::counter!(m::REDIS_DROPPED_TOTAL).increment(1);
    }

    /// Re-subscribes with jittered exponential backoff. `None` if the stream's
    /// receiver was dropped meanwhile.
    async fn reconnect(&mut self, commands: &mut Commands) -> Option<PubSub> {
        let mut delay = self.config.reconnect_min;
        loop {
            let wait = sleep(jitter(delay));
            tokio::pin!(wait);
            loop {
                tokio::select! {
                    () = self.tx.closed() => return None,
                    () = &mut wait => break,
                    // Keep accepting watch changes while Redis is away: they
                    // apply when we re-subscribe, and the `Interrupted` sent
                    // then covers the outage. Waiting callers don't hang.
                    command = next_command(commands) => match command {
                        None => *commands = None,
                        Some(WatchCommand::Watch { channels, done }) => {
                            self.watched.extend(channels);
                            let _ = done.send(());
                        }
                        Some(WatchCommand::Unwatch { channels, done }) => {
                            for channel in &channels {
                                self.watched.remove(channel);
                            }
                            let _ = done.send(());
                        }
                    },
                }
            }
            let mut subscription = self.subscription.clone();
            subscription.channels.extend(self.watched.iter().cloned());
            match open(&self.client, &subscription, self.config.command_timeout).await {
                Ok(pubsub) => return Some(pubsub),
                Err(err) => {
                    warn!(%err, retry_in = ?delay, "re-subscribing to redis failed");
                    delay = (delay * 2).min(self.config.reconnect_max);
                }
            }
        }
    }
}

/// A random duration in `[delay / 2, delay]`, so nodes that lost Redis at the
/// same moment don't reconnect in lockstep.
fn jitter(delay: Duration) -> Duration {
    let half = delay / 2;
    let span = u64::try_from(half.as_micros()).unwrap_or(u64::MAX);
    if span == 0 {
        return delay;
    }
    let random = RandomState::new().hash_one(());
    half + Duration::from_micros(random % (span + 1))
}
