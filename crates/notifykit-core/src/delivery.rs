//! The workers behind [`crate::channel`]: dispatch, deliver, record.

use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::Utc;
use notifykit_types::NotificationEvent;
use tokio::{
    sync::{Notify, mpsc},
    task::{JoinError, JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, warn};

use crate::{
    BuildError, Channel, Completion, DeliveryConfig, DeliveryJob, DeliveryQueue, DeliveryResult,
    Destinations, Dispatched, SendError,
    metrics::{self as m, store_call},
};

/// After a failed store call, wait this long before the next one.
const STORE_RETRY: Duration = Duration::from_secs(1);
/// Completions are written in batches of up to this many…
const COMPLETION_BATCH: usize = 200;
/// …or after this long, whichever comes first.
const COMPLETION_LINGER: Duration = Duration::from_millis(20);
/// On shutdown, attempts in flight get this long to finish and be recorded.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// The configured channels, by name.
pub(crate) struct ChannelSet {
    ordered: Vec<Arc<dyn Channel>>,
    by_name: HashMap<String, Arc<dyn Channel>>,
}

impl ChannelSet {
    pub(crate) fn new(channels: Vec<Arc<dyn Channel>>) -> Result<Self, BuildError> {
        let mut by_name = HashMap::new();
        for channel in &channels {
            if by_name
                .insert(channel.name().to_owned(), Arc::clone(channel))
                .is_some()
            {
                return Err(BuildError::DuplicateChannel(channel.name().to_owned()));
            }
        }
        Ok(Self {
            ordered: channels,
            by_name,
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.ordered.is_empty()
    }

    /// For a durable notification: refuses requested channels this engine
    /// doesn't have, and marks the event for dispatch if any channel takes
    /// it (or clears the mark if none does).
    pub(crate) fn route(&self, event: NotificationEvent) -> Result<NotificationEvent, SendError> {
        let requested = event.channels().cloned();
        if let Some(missing) = requested
            .iter()
            .flat_map(|channels| channels.requested())
            .find(|name| !self.by_name.contains_key(*name))
        {
            return Err(SendError::ChannelUnavailable(missing.to_owned()));
        }
        let probe = event.with_channels(Some(requested.unwrap_or_default()));
        let taken = self.ordered.iter().any(|channel| channel.accepts(&probe));
        if taken {
            Ok(probe)
        } else {
            Ok(probe.with_channels(None))
        }
    }

    /// Where a claimed notification goes; `None` if a channel couldn't
    /// tell (the notification stays queued and is dispatched again).
    async fn dispatch(&self, event: &NotificationEvent) -> Option<Dispatched> {
        let cursor = event.cursor()?;
        let mut deliveries = Vec::new();
        for channel in self.ordered.iter().filter(|channel| channel.accepts(event)) {
            let destinations = match channel.destinations(event).await {
                Ok(destinations) => destinations,
                Err(err) => {
                    metrics::counter!(m::CHANNEL_WORKER_ERRORS_TOTAL, "stage" => "destinations")
                        .increment(1);
                    warn!(%err, channel = channel.name(), id = %event.id(), "could not route a notification; will retry");
                    return None;
                }
            };
            match destinations {
                Destinations::None => {}
                Destinations::Fixed(list) if list.is_empty() => {}
                destinations => {
                    metrics::counter!(m::CHANNEL_DISPATCHED_TOTAL, "channel" => channel.name().to_owned())
                        .increment(1);
                    deliveries.push((channel.name().to_owned(), destinations));
                }
            }
        }
        Some(Dispatched {
            tenant: event.tenant().clone(),
            cursor,
            deliveries,
        })
    }
}

/// Wakes the workers when this node queued something.
#[derive(Default)]
pub(crate) struct Wake {
    dispatch: Notify,
    deliver: Notify,
}

impl Wake {
    pub(crate) fn queued(&self) {
        self.dispatch.notify_one();
    }
}

/// Starts the dispatch, delivery and completion loops.
pub(crate) fn start(
    queue: Arc<dyn DeliveryQueue>,
    channels: Arc<ChannelSet>,
    config: DeliveryConfig,
    wake: Arc<Wake>,
    shutdown: CancellationToken,
) -> Vec<JoinHandle<()>> {
    let config = DeliveryConfig {
        concurrency: config.concurrency.max(1),
        batch: config.batch.max(1),
        max_attempts: config.max_attempts.max(1),
        lease: config.lease.max(Duration::from_secs(1)),
        ..config
    };
    let (completions, received) = mpsc::unbounded_channel();
    vec![
        tokio::spawn(dispatch_loop(
            Arc::clone(&queue),
            Arc::clone(&channels),
            config.clone(),
            Arc::clone(&wake),
            shutdown.clone(),
        )),
        tokio::spawn(deliver_loop(
            Arc::clone(&queue),
            channels,
            config,
            wake,
            completions,
            shutdown,
        )),
        tokio::spawn(complete_loop(queue, received)),
    ]
}

async fn dispatch_loop(
    queue: Arc<dyn DeliveryQueue>,
    channels: Arc<ChannelSet>,
    config: DeliveryConfig,
    wake: Arc<Wake>,
    shutdown: CancellationToken,
) {
    loop {
        let pause = match dispatch_once(&*queue, &channels, &config).await {
            Ok(full) => {
                if full {
                    wake.deliver.notify_one();
                    continue;
                }
                config.poll_interval
            }
            Err(()) => STORE_RETRY,
        };
        wake.deliver.notify_one();
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = wake.dispatch.notified() => {}
            () = tokio::time::sleep(pause) => {}
        }
    }
}

/// One batch. `Ok(true)` if it was full, so more may be waiting.
async fn dispatch_once(
    queue: &dyn DeliveryQueue,
    channels: &ChannelSet,
    config: &DeliveryConfig,
) -> Result<bool, ()> {
    let events = store_call(
        "claim_dispatches",
        queue.claim_dispatches(config.batch, config.lease),
    )
    .await
    .map_err(|err| worker_error("dispatch", &err))?;
    if events.is_empty() {
        return Ok(false);
    }
    let full = events.len() >= config.batch;
    let mut dispatched = Vec::with_capacity(events.len());
    for event in &events {
        dispatched.extend(channels.dispatch(event).await);
    }
    store_call("record_dispatched", queue.record_dispatched(dispatched))
        .await
        .map_err(|err| worker_error("dispatch", &err))?;
    Ok(full)
}

async fn deliver_loop(
    queue: Arc<dyn DeliveryQueue>,
    channels: Arc<ChannelSet>,
    config: DeliveryConfig,
    wake: Arc<Wake>,
    completions: mpsc::UnboundedSender<(u64, u32, Completion)>,
    shutdown: CancellationToken,
) {
    let mut in_flight = JoinSet::new();
    // Claim small batches only when the pipeline is nearly empty, so a
    // saturated worker doesn't query once per finished attempt.
    let refill = (config.concurrency / 4).max(1);
    let mut look = true;
    let mut pause = config.poll_interval;
    loop {
        let free = config.concurrency - in_flight.len();
        if look && (free >= refill || in_flight.is_empty()) {
            let want = free.min(config.batch);
            match store_call(
                "claim_deliveries",
                queue.claim_deliveries(want, config.lease),
            )
            .await
            {
                Ok(jobs) => {
                    look = jobs.len() == want;
                    pause = config.poll_interval;
                    for job in jobs {
                        let channel = channels.by_name.get(&job.channel).cloned();
                        in_flight.spawn(attempt(channel, job, config.clone()));
                    }
                }
                Err(err) => {
                    worker_error("claim", &err);
                    look = false;
                    pause = STORE_RETRY;
                }
            }
        }
        tokio::select! {
            () = shutdown.cancelled() => break,
            () = wake.deliver.notified() => look = true,
            () = tokio::time::sleep(pause), if !look => look = true,
            Some(done) = in_flight.join_next(), if !in_flight.is_empty() => {
                finished(done, &completions);
            }
        }
    }
    // Attempts in flight may already have reached their destination: let
    // them finish and be recorded rather than sending them again later.
    let drain = async {
        while let Some(done) = in_flight.join_next().await {
            finished(done, &completions);
        }
    };
    if tokio::time::timeout(SHUTDOWN_GRACE, drain).await.is_err() {
        debug!(
            abandoned = in_flight.len(),
            "shutting down with deliveries in flight; their leases will expire"
        );
    }
}

/// Writes completions in batches; keeps them across store failures, since a
/// lost completion means sending again once the lease expires.
async fn complete_loop(
    queue: Arc<dyn DeliveryQueue>,
    mut received: mpsc::UnboundedReceiver<(u64, u32, Completion)>,
) {
    let mut pending = Vec::new();
    loop {
        if pending.is_empty() {
            match received.recv().await {
                Some(first) => pending.push(first),
                None => return,
            }
        }
        let deadline = tokio::time::sleep(COMPLETION_LINGER);
        tokio::pin!(deadline);
        let mut closed = false;
        while pending.len() < COMPLETION_BATCH {
            tokio::select! {
                () = &mut deadline => break,
                next = received.recv() => match next {
                    Some(next) => pending.push(next),
                    None => { closed = true; break; }
                },
            }
        }
        let batch = std::mem::take(&mut pending);
        if let Err(err) = store_call("complete_deliveries", queue.complete(batch.clone())).await {
            worker_error("complete", &err);
            pending = batch;
            if closed {
                return; // shutting down: the leases will expire
            }
            tokio::time::sleep(STORE_RETRY).await;
        } else if closed {
            return;
        }
    }
}

async fn attempt(
    channel: Option<Arc<dyn Channel>>,
    job: DeliveryJob,
    config: DeliveryConfig,
) -> (u64, u32, Completion) {
    let label = job.channel.clone();
    let lag = (Utc::now() - job.due_at).to_std().unwrap_or_default();
    metrics::histogram!(m::CHANNEL_QUEUE_LAG_SECONDS, "channel" => label.clone()).record(lag);
    let span = tracing::info_span!(
        "notifykit.deliver",
        channel = %job.channel,
        notification.id = %job.event.id(),
        attempt = job.attempt,
    );
    let started = Instant::now();
    // Finish well within the lease, so nobody else takes the job over while
    // this attempt may still reach the destination.
    let limit = config.lease * 3 / 4;
    let result = match &channel {
        None => DeliveryResult::Retry {
            error: format!("channel {:?} is not configured on this node", job.channel),
            after: None,
        },
        Some(channel) => {
            tokio::time::timeout(limit, channel.deliver(&job).instrument(span.clone()))
                .await
                .unwrap_or_else(|_| DeliveryResult::Retry {
                    error: format!("timed out after {} s", limit.as_secs()),
                    after: None,
                })
        }
    };
    metrics::histogram!(m::CHANNEL_ATTEMPT_SECONDS, "channel" => label.clone())
        .record(started.elapsed());
    let outcome = match &result {
        DeliveryResult::Delivered => "delivered",
        DeliveryResult::Retry { .. } if job.attempt >= config.max_attempts => "failed",
        DeliveryResult::Retry { .. } => "retry",
        DeliveryResult::Failed { .. } => "failed",
        DeliveryResult::Gone { .. } => "gone",
    };
    metrics::counter!(m::CHANNEL_DELIVERIES_TOTAL, "channel" => label, "outcome" => outcome)
        .increment(1);
    let completion = schedule(&config, job.attempt, result);
    if let Completion::Retry { error, .. }
    | Completion::Failed { error }
    | Completion::Gone { error } = &completion
    {
        span.in_scope(|| debug!(%error, outcome, "delivery attempt failed"));
    }
    (job.id, job.attempt, completion)
}

/// What to record after attempt number `attempt`.
pub(crate) fn schedule(
    config: &DeliveryConfig,
    attempt: u32,
    result: DeliveryResult,
) -> Completion {
    match result {
        DeliveryResult::Delivered => Completion::Delivered,
        DeliveryResult::Failed { error } => Completion::Failed { error },
        DeliveryResult::Gone { error } => Completion::Gone { error },
        DeliveryResult::Retry { error, .. } if attempt >= config.max_attempts => {
            Completion::Failed {
                error: format!("gave up after {attempt} attempts: {error}"),
            }
        }
        DeliveryResult::Retry { error, after } => {
            let delay = after
                .unwrap_or_else(|| backoff(config, attempt))
                .min(config.retry_max);
            let at =
                Utc::now() + chrono::Duration::from_std(delay).unwrap_or(chrono::TimeDelta::MAX);
            Completion::Retry { at, error }
        }
    }
}

/// `retry_base × 2^(attempt − 1)`, at most `retry_max`, with equal jitter.
fn backoff(config: &DeliveryConfig, attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1).min(30);
    let ceiling = config
        .retry_base
        .saturating_mul(1 << exponent)
        .min(config.retry_max);
    let half = ceiling / 2;
    half + half.mul_f64(jitter())
}

/// A number in [0, 1) without an RNG dependency.
fn jitter() -> f64 {
    use std::hash::{BuildHasher, RandomState};
    let random = RandomState::new().hash_one(Instant::now());
    (random >> 11) as f64 / (1u64 << 53) as f64
}

/// Hands a finished attempt to the recorder. An attempt task that panicked
/// has no outcome to record: it is counted and logged, and claimed again
/// once its lease expires.
fn finished(
    done: Result<(u64, u32, Completion), JoinError>,
    completions: &mpsc::UnboundedSender<(u64, u32, Completion)>,
) {
    match done {
        // Fails only once the recorder has stopped, at shutdown; the
        // unrecorded attempt is claimed again when its lease expires.
        Ok(done) => drop(completions.send(done)),
        Err(err) => {
            metrics::counter!(m::CHANNEL_WORKER_ERRORS_TOTAL, "stage" => "attempt").increment(1);
            warn!(%err, "delivery attempt task failed; retried when its lease expires");
        }
    }
}

fn worker_error(stage: &'static str, err: &crate::StorageError) {
    metrics::counter!(m::CHANNEL_WORKER_ERRORS_TOTAL, "stage" => stage).increment(1);
    warn!(%err, stage, "delivery worker store call failed");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> DeliveryConfig {
        DeliveryConfig {
            max_attempts: 4,
            retry_base: Duration::from_secs(10),
            retry_max: Duration::from_secs(60),
            ..DeliveryConfig::default()
        }
    }

    fn retry(after: Option<Duration>) -> DeliveryResult {
        DeliveryResult::Retry {
            error: "503".into(),
            after,
        }
    }

    fn delay(completion: &Completion) -> Duration {
        match completion {
            Completion::Retry { at, .. } => (*at - Utc::now()).to_std().unwrap_or_default(),
            other => panic!("expected a retry, got {other:?}"),
        }
    }

    #[test]
    fn retries_back_off_with_jitter_and_give_up() {
        let config = config();
        for (attempt, ceiling) in [(1, 10), (2, 20), (3, 40)] {
            let ceiling = Duration::from_secs(ceiling);
            let wait = delay(&schedule(&config, attempt, retry(None)));
            assert!(
                wait <= ceiling && wait + Duration::from_secs(1) >= ceiling / 2,
                "attempt {attempt}: {wait:?} not within [{:?}, {ceiling:?}]",
                ceiling / 2
            );
        }
        // Capped by retry_max.
        let wait = delay(&schedule(
            &DeliveryConfig {
                max_attempts: 99,
                ..config
            },
            20,
            retry(None),
        ));
        assert!(wait <= Duration::from_secs(60));
        // The destination's own delay wins, within retry_max.
        let wait = delay(&schedule(&config, 1, retry(Some(Duration::from_secs(30)))));
        assert!((Duration::from_secs(29)..=Duration::from_secs(30)).contains(&wait));
        let wait = delay(&schedule(
            &config,
            1,
            retry(Some(Duration::from_secs(3600))),
        ));
        assert!(wait <= Duration::from_secs(60));

        assert!(matches!(
            schedule(&config, 4, retry(None)),
            Completion::Failed { error } if error.starts_with("gave up after 4 attempts")
        ));
        assert_eq!(
            schedule(
                &config,
                1,
                DeliveryResult::Gone {
                    error: "410".into()
                }
            ),
            Completion::Gone {
                error: "410".into()
            }
        );
    }

    #[test]
    fn jitter_is_spread() {
        let samples: Vec<f64> = (0..200).map(|_| jitter()).collect();
        assert!(samples.iter().all(|x| (0.0..1.0).contains(x)));
        assert!(samples.iter().any(|x| *x < 0.25) && samples.iter().any(|x| *x > 0.75));
    }
}
