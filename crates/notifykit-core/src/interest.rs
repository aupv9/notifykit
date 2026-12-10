//! Which routing keys this node needs from a broker that supports watching.
//!
//! A single task owns the reference counts, so watch/unwatch for a key are
//! applied in order without locks. Commands that arrive together are
//! batched into one `watch` call, which keeps a reconnect storm (thousands
//! of clients at once) to a handful of broker round trips. A key whose last
//! connection leaves stays watched for `linger`, so clients that reconnect
//! (token refresh, network blip) don't cause unsubscribe/subscribe churn.

use std::{collections::HashMap, sync::Arc, time::Duration};

use notifykit_types::Recipient;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::{BrokerError, EventBroker, RoutingKey};

enum Command {
    Acquire {
        recipient: Recipient,
        done: oneshot::Sender<Result<(), BrokerError>>,
    },
    Release {
        recipient: Recipient,
    },
}

/// Cheap to clone.
#[derive(Clone)]
pub(crate) struct Interest {
    commands: mpsc::UnboundedSender<Command>,
}

fn keys(recipient: &Recipient) -> [RoutingKey; 2] {
    [
        RoutingKey::user(recipient.tenant.clone(), recipient.user.clone()),
        RoutingKey::tenant(recipient.tenant.clone()),
    ]
}

impl Interest {
    pub fn start(
        broker: Arc<dyn EventBroker>,
        linger: Duration,
        shutdown: CancellationToken,
    ) -> (Self, JoinHandle<()>) {
        let (commands, rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(run(broker, rx, linger, shutdown));
        (Self { commands }, task)
    }

    /// Returns once the broker delivers this recipient's keys (see
    /// [`EventBroker::watch`]).
    pub async fn acquire(&self, recipient: &Recipient) -> Result<(), BrokerError> {
        let (done, wait) = oneshot::channel();
        self.commands
            .send(Command::Acquire {
                recipient: recipient.clone(),
                done,
            })
            .map_err(|_| BrokerError::Closed)?;
        wait.await.map_err(|_| BrokerError::Closed)?
    }

    /// Never blocks: called from `Drop`.
    pub fn release(&self, recipient: Recipient) {
        let _ = self.commands.send(Command::Release { recipient });
    }

    /// Acquires, and releases when the returned guard is dropped, on every
    /// path, including a `connect` that fails after the watch.
    pub async fn watch_for(&self, recipient: &Recipient) -> Result<Watching, BrokerError> {
        self.acquire(recipient).await?;
        Ok(Watching {
            interest: self.clone(),
            recipient: recipient.clone(),
        })
    }
}

/// Keeps a recipient's keys watched while it lives.
pub(crate) struct Watching {
    interest: Interest,
    recipient: Recipient,
}

impl Drop for Watching {
    fn drop(&mut self) {
        self.interest.release(self.recipient.clone());
    }
}

#[derive(Default)]
struct State {
    counts: HashMap<RoutingKey, usize>,
    /// Watched keys nobody uses any more, and when to unwatch them.
    lingering: HashMap<RoutingKey, Instant>,
}

async fn run(
    broker: Arc<dyn EventBroker>,
    mut commands: mpsc::UnboundedReceiver<Command>,
    linger: Duration,
    shutdown: CancellationToken,
) {
    let mut state = State::default();
    loop {
        let next_expiry = state.lingering.values().min().copied();
        tokio::select! {
            () = shutdown.cancelled() => return,
            command = commands.recv() => {
                let Some(command) = command else { return };
                let mut batch = vec![command];
                while let Ok(command) = commands.try_recv() {
                    batch.push(command);
                }
                state.apply(broker.as_ref(), batch, linger).await;
            }
            () = sleep_until(next_expiry), if next_expiry.is_some() => {
                state.expire(broker.as_ref()).await;
            }
        }
    }
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

impl State {
    async fn apply(&mut self, broker: &dyn EventBroker, batch: Vec<Command>, linger: Duration) {
        let mut newly_watched = Vec::new();
        let mut waiting = Vec::new();
        for command in batch {
            match command {
                Command::Acquire { recipient, done } => {
                    for key in keys(&recipient) {
                        let count = self.counts.entry(key.clone()).or_default();
                        *count += 1;
                        // A lingering key is still watched.
                        if *count == 1
                            && self.lingering.remove(&key).is_none()
                            && !newly_watched.contains(&key)
                        {
                            newly_watched.push(key);
                        }
                    }
                    waiting.push((recipient, done));
                }
                Command::Release { recipient } => {
                    for key in keys(&recipient) {
                        self.release(key, Instant::now() + linger);
                    }
                }
            }
        }
        if newly_watched.is_empty() {
            for (_, done) in waiting {
                let _ = done.send(Ok(()));
            }
            return;
        }
        match broker.watch(&newly_watched).await {
            Ok(()) => {
                for (_, done) in waiting {
                    let _ = done.send(Ok(()));
                }
            }
            Err(err) => {
                warn!(%err, keys = newly_watched.len(), "broker watch failed; refusing those connections");
                // Their connections won't be created, so nobody will release
                // their keys later: undo the counts now. Keys whose watch
                // failed aren't watched, so they don't linger either.
                for (recipient, done) in waiting {
                    for key in keys(&recipient) {
                        if newly_watched.contains(&key) {
                            if let Some(count) = self.counts.get_mut(&key) {
                                *count -= 1;
                                if *count == 0 {
                                    self.counts.remove(&key);
                                }
                            }
                        } else {
                            self.release(key, Instant::now() + linger);
                        }
                    }
                    let _ = done.send(Err(BrokerError::Backend(err.to_string().into())));
                }
            }
        }
    }

    fn release(&mut self, key: RoutingKey, unwatch_at: Instant) {
        if let Some(count) = self.counts.get_mut(&key) {
            *count -= 1;
            if *count == 0 {
                self.counts.remove(&key);
                self.lingering.insert(key, unwatch_at);
            }
        }
    }

    async fn expire(&mut self, broker: &dyn EventBroker) {
        let now = Instant::now();
        let expired: Vec<RoutingKey> = self
            .lingering
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(key, _)| key.clone())
            .collect();
        for key in &expired {
            self.lingering.remove(key);
        }
        if !expired.is_empty()
            && let Err(err) = broker.unwatch(&expired).await
        {
            warn!(%err, keys = expired.len(), "broker unwatch failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::{EventStream, RoutingPattern, async_trait};

    #[derive(Default)]
    struct Recording {
        calls: Mutex<Vec<(&'static str, Vec<String>)>>,
        fail_watch: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl EventBroker for Recording {
        async fn publish(
            &self,
            _key: &RoutingKey,
            _event: Arc<notifykit_types::NotificationEvent>,
        ) -> Result<(), BrokerError> {
            Ok(())
        }
        async fn subscribe(&self, _pattern: &RoutingPattern) -> Result<EventStream, BrokerError> {
            unreachable!()
        }
        fn supports_watch(&self) -> bool {
            true
        }
        async fn watch(&self, keys: &[RoutingKey]) -> Result<(), BrokerError> {
            let mut keys: Vec<String> = keys.iter().map(ToString::to_string).collect();
            keys.sort();
            self.calls.lock().unwrap().push(("watch", keys));
            if self.fail_watch.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(BrokerError::Closed);
            }
            Ok(())
        }
        async fn unwatch(&self, keys: &[RoutingKey]) -> Result<(), BrokerError> {
            let mut keys: Vec<String> = keys.iter().map(ToString::to_string).collect();
            keys.sort();
            self.calls.lock().unwrap().push(("unwatch", keys));
            Ok(())
        }
    }

    fn calls(broker: &Recording) -> Vec<(&'static str, Vec<String>)> {
        std::mem::take(&mut *broker.calls.lock().unwrap())
    }

    fn strings(keys: &[&str]) -> Vec<String> {
        keys.iter().map(|k| (*k).to_owned()).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn watches_once_per_key_and_lingers_before_unwatching() {
        let broker = Arc::new(Recording::default());
        let (interest, _task) = Interest::start(
            broker.clone(),
            Duration::from_secs(30),
            CancellationToken::new(),
        );
        let alice = Recipient::new("t", "alice");
        let bob = Recipient::new("t", "bob");

        interest.acquire(&alice).await.unwrap();
        assert_eq!(
            calls(&broker),
            vec![("watch", strings(&["t:t", "t:t:u:alice"]))]
        );
        // Second tab for Alice, and Bob in the same tenant: only Bob's key.
        interest.acquire(&alice).await.unwrap();
        interest.acquire(&bob).await.unwrap();
        assert_eq!(calls(&broker), vec![("watch", strings(&["t:t:u:bob"]))]);

        // Alice leaves both tabs, then comes back within the linger time.
        interest.release(alice.clone());
        interest.release(alice.clone());
        tokio::time::sleep(Duration::from_secs(10)).await;
        interest.acquire(&alice).await.unwrap();
        assert_eq!(calls(&broker), vec![], "still watched, no churn");

        // Bob leaves for good: unwatched after the linger time, tenant kept.
        interest.release(bob.clone());
        tokio::time::sleep(Duration::from_secs(31)).await;
        assert_eq!(calls(&broker), vec![("unwatch", strings(&["t:t:u:bob"]))]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_watch_refuses_the_connection_and_leaves_no_trace() {
        let broker = Arc::new(Recording::default());
        let (interest, _task) = Interest::start(
            broker.clone(),
            Duration::from_secs(1),
            CancellationToken::new(),
        );
        broker
            .fail_watch
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(
            interest
                .acquire(&Recipient::new("t", "alice"))
                .await
                .is_err()
        );

        // The next attempt watches again instead of assuming it is watched.
        broker
            .fail_watch
            .store(false, std::sync::atomic::Ordering::SeqCst);
        calls(&broker);
        interest
            .acquire(&Recipient::new("t", "alice"))
            .await
            .unwrap();
        assert_eq!(
            calls(&broker),
            vec![("watch", strings(&["t:t", "t:t:u:alice"]))]
        );
    }
}
