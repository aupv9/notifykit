//! Subscription streams: one fetch loop per partition, from the partition's
//! end at subscription time.
//!
//! The channel to the dispatcher is bounded and consumers *wait* when it is
//! full: unlike Pub/Sub brokers, Kafka keeps what they haven't read yet, so
//! a slow dispatcher delays events instead of losing them.

use std::{sync::Arc, time::Duration};

use futures_util::future::try_join_all;
use notifykit_core::{BrokerError, EventStream, RoutingKey, RoutingPattern, wire};
use notifykit_types::{NotificationEvent, TenantId};
use rskafka::client::{
    error::{Error as KafkaError, ProtocolError},
    partition::{OffsetAt, PartitionClient},
};
use tokio::sync::mpsc;
use tracing::warn;

use crate::{Inner, bounded, metrics as m, open_partition, partitioner::partition_for};

type Item = Result<Arc<NotificationEvent>, BrokerError>;

const BACKOFF_MIN: Duration = Duration::from_millis(100);
const BACKOFF_MAX: Duration = Duration::from_secs(5);

enum Filter {
    Everything,
    Tenant(TenantId),
    Key(RoutingKey),
}

impl Filter {
    fn wants(&self, event: &NotificationEvent) -> bool {
        match self {
            Self::Everything => true,
            Self::Tenant(tenant) => event.tenant() == tenant,
            Self::Key(key) => RoutingKey::for_event(event) == *key,
        }
    }
}

pub(crate) async fn subscribe(
    inner: Arc<Inner>,
    pattern: &RoutingPattern,
) -> Result<EventStream, BrokerError> {
    let (tx, mut rx) = mpsc::channel(inner.config.buffer_capacity.max(1));
    let count = inner.partitions().len();
    let (filter, tenant) = match pattern {
        RoutingPattern::All => (Filter::Everything, None),
        RoutingPattern::Tenant(tenant) => (Filter::Tenant(tenant.clone()), Some(tenant.clone())),
        RoutingPattern::Key(key) => (Filter::Key(key.clone()), Some(key.tenant_id().clone())),
        // No watch support: nothing is ever watched, so nothing arrives.
        RoutingPattern::Watched => {
            let keep_open = tx;
            return Ok(Box::pin(futures_util::stream::poll_fn(move |cx| {
                let _ = &keep_open;
                rx.poll_recv(cx)
            })));
        }
    };
    let wanted: Vec<usize> = match &tenant {
        None => (0..count).collect(),
        Some(tenant) => vec![partition_for(tenant.as_str(), count)],
    };

    // Partition clients of their own (see `open_consumer`). The end of each
    // partition is read *before* returning: whatever is produced after
    // `subscribe` returns is read.
    let limit = inner.config.request_timeout;
    let consumers = try_join_all(wanted.iter().map(|&index| {
        let inner = Arc::clone(&inner);
        async move {
            let partition = open_consumer(&inner, index).await?;
            let start = bounded(limit, partition.get_offset(OffsetAt::Latest)).await?;
            Ok::<_, BrokerError>((partition, start))
        }
    }))
    .await?;
    let filter = Arc::new(filter);
    for (partition, start) in consumers {
        tokio::spawn(consume(
            Arc::clone(&inner),
            partition,
            start,
            Arc::clone(&filter),
            tx.clone(),
        ));
    }
    tokio::spawn(follow_new_partitions(inner, count, tenant, filter, tx));
    Ok(Box::pin(futures_util::stream::poll_fn(move |cx| {
        rx.poll_recv(cx)
    })))
}

/// A partition client for consuming, separate from the publisher's: each
/// partition client has its own connection, and Kafka answers a
/// connection's requests strictly in turn, so a fetch waiting for data
/// (up to `fetch_max_wait`) would hold up every produce behind it.
async fn open_consumer(inner: &Inner, index: usize) -> Result<Arc<PartitionClient>, BrokerError> {
    open_partition(&inner.client, &inner.config, index)
        .await
        .map(Arc::new)
}

async fn consume(
    inner: Arc<Inner>,
    partition: Arc<PartitionClient>,
    mut offset: i64,
    filter: Arc<Filter>,
    tx: mpsc::Sender<Item>,
) {
    let config = &inner.config;
    let label = partition.partition().to_string();
    let max_wait_ms = i32::try_from(config.fetch_max_wait.as_millis()).unwrap_or(i32::MAX);
    let limit = config.request_timeout + config.fetch_max_wait;
    let mut backoff = BACKOFF_MIN;
    loop {
        let fetched = tokio::select! {
            biased;
            () = tx.closed() => return,
            fetched = bounded(
                limit,
                partition.fetch_records(offset, 1..config.fetch_max_bytes.max(2), max_wait_ms),
            ) => fetched,
        };
        match fetched {
            Ok((records, high_watermark)) => {
                backoff = BACKOFF_MIN;
                for record in records {
                    if record.offset < offset {
                        continue;
                    }
                    offset = record.offset + 1;
                    let Some(value) = record.record.value else {
                        continue;
                    };
                    match wire::decode(&value) {
                        Ok(event) => {
                            if filter.wants(&event) && tx.send(Ok(Arc::new(event))).await.is_err() {
                                return;
                            }
                        }
                        Err(err) => {
                            ::metrics::counter!(m::KAFKA_UNDECODABLE_TOTAL).increment(1);
                            warn!(%err, partition = %label, offset = record.offset, "skipping undecodable record");
                        }
                    }
                }
                ::metrics::gauge!(m::KAFKA_CONSUMER_LAG, "partition" => label.clone())
                    .set((high_watermark - offset).max(0) as f64);
            }
            Err(err) if is_out_of_range(&err) => {
                match reposition(&partition, offset, limit).await {
                    Ok((next, gap)) => {
                        ::metrics::counter!(m::KAFKA_OFFSET_RESETS_TOTAL).increment(1);
                        warn!(partition = %label, from = offset, to = next, "offset out of range; events were missed");
                        offset = next;
                        if tx.send(Err(gap)).await.is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        warn!(%err, partition = %label, "could not find a valid offset");
                        if !pause(&tx, &mut backoff).await {
                            return;
                        }
                    }
                }
            }
            // Kafka still has the records: retry from the same offset; the
            // events are late, not lost.
            Err(err) => {
                ::metrics::counter!(m::KAFKA_FETCH_ERRORS_TOTAL).increment(1);
                warn!(%err, partition = %label, retry_in = ?backoff, "Kafka fetch failed; retrying");
                if !pause(&tx, &mut backoff).await {
                    return;
                }
            }
        }
    }
}

fn is_out_of_range(err: &BrokerError) -> bool {
    matches!(
        err,
        BrokerError::Backend(source) if matches!(
            source.downcast_ref::<KafkaError>(),
            Some(KafkaError::ServerError { protocol_error: ProtocolError::OffsetOutOfRange, .. })
        )
    )
}

/// The nearest valid offset, and how to report the jump: behind retention
/// skips to the oldest kept record (`Lagged`, with the count); past the end
/// (the partition was truncated) restarts at the end (`Interrupted`).
async fn reposition(
    partition: &PartitionClient,
    offset: i64,
    limit: Duration,
) -> Result<(i64, BrokerError), BrokerError> {
    let earliest = bounded(limit, partition.get_offset(OffsetAt::Earliest)).await?;
    if offset < earliest {
        let skipped = u64::try_from(earliest - offset).unwrap_or(u64::MAX);
        return Ok((earliest, BrokerError::Lagged { skipped }));
    }
    let latest = bounded(limit, partition.get_offset(OffsetAt::Latest)).await?;
    Ok((latest.min(offset), BrokerError::Interrupted))
}

/// Sleeps for `backoff` (doubling it), unless the stream is dropped first.
async fn pause(tx: &mpsc::Sender<Item>, backoff: &mut Duration) -> bool {
    let delay = *backoff;
    *backoff = (*backoff * 2).min(BACKOFF_MAX);
    tokio::select! {
        () = tx.closed() => false,
        () = tokio::time::sleep(delay) => true,
    }
}

/// When the topic gains partitions (noticed by the broker's refresh), reads
/// the new ones that concern this subscription from their start, and
/// reports a gap: tenants that moved may have had events reordered.
async fn follow_new_partitions(
    inner: Arc<Inner>,
    mut known: usize,
    tenant: Option<TenantId>,
    filter: Arc<Filter>,
    tx: mpsc::Sender<Item>,
) {
    loop {
        tokio::select! {
            () = tx.closed() => return,
            () = tokio::time::sleep(inner.config.metadata_refresh) => {}
        }
        let partitions = inner.partitions();
        if partitions.len() <= known {
            continue;
        }
        for index in known..partitions.len() {
            let concerned = tenant
                .as_ref()
                .is_none_or(|tenant| partition_for(tenant.as_str(), partitions.len()) == index);
            if !concerned {
                continue;
            }
            let partition = match open_consumer(&inner, index).await {
                Ok(partition) => partition,
                Err(err) => {
                    warn!(%err, partition = index, "could not open a new partition");
                    continue;
                }
            };
            let start = bounded(
                inner.config.request_timeout,
                partition.get_offset(OffsetAt::Earliest),
            )
            .await
            .unwrap_or(0);
            tokio::spawn(consume(
                Arc::clone(&inner),
                partition,
                start,
                Arc::clone(&filter),
                tx.clone(),
            ));
        }
        known = partitions.len();
        if tx.send(Err(BrokerError::Interrupted)).await.is_err() {
            return;
        }
    }
}
