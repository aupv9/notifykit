//! The task behind a subscription stream.
//!
//! It owns the NATS subscriptions (one per tenant subject), turns connection
//! events into gaps, and hands events to the dispatcher through a bounded
//! channel: when that is full, events are dropped, counted, and followed by
//! a `Lagged` marker instead of blocking the reader (which would only move
//! the drop into async-nats, where it can't be counted per event).

use std::{collections::HashMap, pin::Pin, sync::Arc};

use async_nats::{Event, Message};
use futures_util::{Stream, StreamExt, stream::SelectAll};
use notifykit_core::{BrokerError, EventStream, RoutingKey, RoutingPattern, wire};
use notifykit_types::NotificationEvent;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::{Inner, metrics as m};

type Item = Result<Arc<NotificationEvent>, BrokerError>;
type Messages = Pin<Box<dyn Stream<Item = Message> + Send>>;

/// Changes to a `Watched` subscription, applied in order by the task.
pub(crate) enum Command {
    Watch {
        keys: Vec<RoutingKey>,
        done: oneshot::Sender<Result<(), BrokerError>>,
    },
    Unwatch {
        keys: Vec<RoutingKey>,
        done: oneshot::Sender<Result<(), BrokerError>>,
    },
}

/// Which decoded events this subscription passes on.
enum Filter {
    Everything,
    Key(RoutingKey),
    /// Keys from `watch`, counted; a tenant subject carries other users'
    /// events too.
    Watched(HashMap<RoutingKey, usize>),
}

/// A subscribed subject, shared by the keys that need it.
struct Subject {
    keys: usize,
    /// Cancelling ends its stream in `messages`, which drops the async-nats
    /// subscriber and so unsubscribes.
    stop: CancellationToken,
}

pub(crate) struct Subscription {
    inner: Arc<Inner>,
    tx: mpsc::Sender<Item>,
    filter: Filter,
    /// Polled together; only woken streams are polled, so thousands of
    /// tenant subjects cost nothing while idle.
    messages: SelectAll<Messages>,
    subjects: HashMap<String, Subject>,
    events: broadcast::Receiver<Event>,
    /// Dropped since the last `Lagged` marker went out.
    lagged: u64,
}

impl Subscription {
    /// Subscribes, confirms with a round trip, and starts the task.
    pub async fn start(
        inner: Arc<Inner>,
        pattern: &RoutingPattern,
    ) -> Result<(EventStream, Option<mpsc::UnboundedSender<Command>>), BrokerError> {
        let (tx, mut rx) = mpsc::channel(inner.config.buffer_capacity.max(1));
        // Before subscribing, so a reconnect from here on is never missed.
        let events = inner.events.subscribe();
        let filter = match pattern {
            RoutingPattern::Key(key) => Filter::Key(key.clone()),
            RoutingPattern::Watched => Filter::Watched(HashMap::new()),
            RoutingPattern::All | RoutingPattern::Tenant(_) => Filter::Everything,
        };
        let mut task = Self {
            inner,
            tx,
            filter,
            messages: SelectAll::new(),
            subjects: HashMap::new(),
            events,
            lagged: 0,
        };
        for subject in task.inner.subjects.subscriptions(pattern) {
            task.add(subject).await?;
        }
        task.inner.round_trip().await?;

        let (commands_tx, commands) = match pattern {
            RoutingPattern::Watched => {
                let (tx, rx) = mpsc::unbounded_channel();
                (Some(tx), Some(rx))
            }
            _ => (None, None),
        };
        tokio::spawn(task.run(commands));
        let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
        Ok((Box::pin(stream), commands_tx))
    }

    async fn add(&mut self, subject: String) -> Result<(), BrokerError> {
        let subscriber = self
            .inner
            .client
            .subscribe(subject.clone())
            .await
            .map_err(crate::backend)?;
        let stop = CancellationToken::new();
        self.messages.push(Box::pin(
            subscriber.take_until(stop.clone().cancelled_owned()),
        ));
        self.subjects.insert(subject, Subject { keys: 1, stop });
        ::metrics::gauge!(m::NATS_SUBSCRIPTIONS).set(self.subjects.len() as f64);
        Ok(())
    }

    fn remove(&mut self, subject: &str) {
        if let Some(entry) = self.subjects.get_mut(subject) {
            entry.keys -= 1;
            if entry.keys == 0 {
                entry.stop.cancel();
                self.subjects.remove(subject);
                ::metrics::gauge!(m::NATS_SUBSCRIPTIONS).set(self.subjects.len() as f64);
            }
        }
    }

    async fn run(mut self, mut commands: Option<mpsc::UnboundedReceiver<Command>>) {
        loop {
            tokio::select! {
                biased;
                () = self.tx.closed() => break,
                // Owned: a borrowed permit would hold `self` across every arm.
                permit = self.tx.clone().reserve_owned(), if self.lagged > 0 => {
                    let Ok(permit) = permit else { break };
                    permit.send(Err(BrokerError::Lagged { skipped: self.lagged }));
                    self.lagged = 0;
                }
                event = self.events.recv() => match event {
                    // async-nats has re-subscribed everything; once the
                    // server has those (round trip), report the outage.
                    Ok(Event::Connected) => {
                        if let Err(err) = self.inner.round_trip().await {
                            debug!(%err, "confirming re-subscriptions failed; reporting the gap anyway");
                        }
                        self.forward(Err(BrokerError::Interrupted));
                    }
                    Ok(Event::SlowConsumer(_)) => self.lagged += 1,
                    Ok(_) => {}
                    // Connection events were missed: assume the worst.
                    Err(broadcast::error::RecvError::Lagged(_)) => self.lagged += 1,
                    Err(broadcast::error::RecvError::Closed) => {}
                },
                command = next_command(&mut commands) => match command {
                    Some(Command::Watch { keys, done }) => {
                        let _ = done.send(self.watch(keys).await);
                    }
                    Some(Command::Unwatch { keys, done }) => {
                        self.unwatch(keys);
                        let _ = done.send(Ok(()));
                    }
                    // The broker is gone; keep delivering what we have.
                    None => commands = None,
                },
                message = self.messages.next(), if !self.messages.is_empty() => {
                    if let Some(message) = message {
                        self.receive(&message);
                    }
                }
            }
        }
        for subject in self.subjects.values() {
            subject.stop.cancel();
        }
        ::metrics::gauge!(m::NATS_SUBSCRIPTIONS).set(0.0);
    }

    /// Adds keys; on failure nothing is left half-applied, so the engine's
    /// own bookkeeping (rolled back on error) stays in step.
    async fn watch(&mut self, keys: Vec<RoutingKey>) -> Result<(), BrokerError> {
        let mut applied = Vec::with_capacity(keys.len());
        let mut subscribed = false;
        for key in keys {
            let Filter::Watched(counts) = &mut self.filter else {
                return Err(crate::backend(NotWatched));
            };
            let count = counts.entry(key.clone()).or_insert(0);
            *count += 1;
            if *count == 1 {
                let subject = self.inner.subjects.tenant(key.tenant_id());
                let result = match self.subjects.get_mut(&subject) {
                    Some(entry) => {
                        entry.keys += 1;
                        Ok(())
                    }
                    None => self.add(subject).await.map(|()| subscribed = true),
                };
                if let Err(err) = result {
                    self.unwatch(vec![key]);
                    self.unwatch(applied);
                    return Err(err);
                }
            }
            applied.push(key);
        }
        if subscribed {
            // `Ok(false)` (disconnected) is fine: the reconnect re-subscribes
            // and reports a gap that covers this.
            if let Err(err) = self.inner.round_trip().await {
                self.unwatch(applied);
                return Err(err);
            }
        }
        Ok(())
    }

    fn unwatch(&mut self, keys: Vec<RoutingKey>) {
        for key in keys {
            let Filter::Watched(counts) = &mut self.filter else {
                return;
            };
            let Some(count) = counts.get_mut(&key) else {
                continue;
            };
            *count -= 1;
            if *count == 0 {
                counts.remove(&key);
                let subject = self.inner.subjects.tenant(key.tenant_id());
                self.remove(&subject);
            }
        }
    }

    fn receive(&mut self, message: &Message) {
        let event = match wire::decode(&message.payload) {
            Ok(event) => event,
            Err(err) => {
                ::metrics::counter!(m::NATS_UNDECODABLE_TOTAL).increment(1);
                warn!(%err, subject = %message.subject, "skipping undecodable message");
                return;
            }
        };
        let wanted = match &self.filter {
            Filter::Everything => true,
            Filter::Key(key) => RoutingKey::for_event(&event) == *key,
            Filter::Watched(counts) => counts.contains_key(&RoutingKey::for_event(&event)),
        };
        if wanted {
            self.forward(Ok(Arc::new(event)));
        }
    }

    /// Never blocks: a full channel drops the item and owes a `Lagged`
    /// marker, which is sent before anything else gets through.
    fn forward(&mut self, item: Item) {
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
        if self.tx.try_send(item).is_err() {
            self.dropped();
        }
    }

    fn dropped(&mut self) {
        self.lagged += 1;
        ::metrics::counter!(m::NATS_DROPPED_TOTAL).increment(1);
    }
}

async fn next_command(commands: &mut Option<mpsc::UnboundedReceiver<Command>>) -> Option<Command> {
    match commands {
        Some(commands) => commands.recv().await,
        None => std::future::pending().await,
    }
}

#[derive(Debug, thiserror::Error)]
#[error("watch needs a `Watched` subscription")]
struct NotWatched;
