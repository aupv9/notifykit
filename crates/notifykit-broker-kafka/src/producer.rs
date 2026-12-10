//! One writer per partition, producing whatever is queued in one request.
//!
//! Group commit, as in the PostgreSQL store: while a request is in flight,
//! new records queue up, and the next request takes all of them. An idle
//! partition's record goes out at once (no linger timer), a busy one's
//! requests grow with the load, and with one request in flight per
//! partition, records reach Kafka in the order they were queued.

use std::{fmt, sync::Arc, time::Duration};

use notifykit_core::BrokerError;
use rskafka::{
    client::partition::{Compression, PartitionClient},
    record::Record,
};
use tokio::sync::{mpsc, oneshot};

use crate::{backend, bounded};

/// Record bytes per produce request, roughly: below Kafka's default
/// `message.max.bytes` (1 MiB), which a whole request's batch must fit.
pub(crate) const MAX_PRODUCE_BYTES: usize = 512 * 1024;

/// Writes waiting for a partition's writer, at most; senders then wait.
const QUEUE: usize = 16_384;

type Outcome = Result<(), Arc<BrokerError>>;

struct Write {
    records: Vec<Record>,
    done: oneshot::Sender<Outcome>,
}

/// The sending side; the writer stops when the last one is dropped.
pub(crate) struct Producer {
    writes: mpsc::Sender<Write>,
    limit: Duration,
}

impl Producer {
    pub fn start(partition: Arc<PartitionClient>, limit: Duration) -> Self {
        let (writes, queue) = mpsc::channel(QUEUE);
        tokio::spawn(run(partition, queue, limit));
        Self { writes, limit }
    }

    /// Produces `records` in order, acknowledged by Kafka when this returns.
    pub async fn produce(&self, records: Vec<Record>) -> Result<(), BrokerError> {
        let (done, outcome) = oneshot::channel();
        let queued = self.writes.send(Write { records, done });
        // Queueing and the writer's own request are each bounded by `limit`.
        match tokio::time::timeout(self.limit * 2, async {
            queued.await.map_err(|_| backend(WriterStopped))?;
            outcome.await.map_err(|_| backend(WriterStopped))
        })
        .await
        {
            Ok(Ok(Ok(()))) => Ok(()),
            Ok(Ok(Err(shared))) => Err(backend(Shared(shared))),
            Ok(Err(err)) => Err(err),
            Err(elapsed) => Err(backend(elapsed)),
        }
    }
}

async fn run(partition: Arc<PartitionClient>, mut queue: mpsc::Receiver<Write>, limit: Duration) {
    while let Some(first) = queue.recv().await {
        let mut bytes = size(&first.records);
        let mut batch = vec![first];
        while bytes < MAX_PRODUCE_BYTES {
            let Ok(next) = queue.try_recv() else {
                break;
            };
            bytes += size(&next.records);
            batch.push(next);
        }
        let records: Vec<Record> = batch
            .iter_mut()
            .flat_map(|write| std::mem::take(&mut write.records))
            .collect();
        let outcome = produce(&partition, records, limit).await.map_err(Arc::new);
        for write in batch {
            let _ = write.done.send(outcome.clone());
        }
    }
}

/// In requests of at most `MAX_PRODUCE_BYTES`, one after another.
async fn produce(
    partition: &PartitionClient,
    records: Vec<Record>,
    limit: Duration,
) -> Result<(), BrokerError> {
    let mut chunk = Vec::new();
    let mut bytes = 0;
    for record in records {
        let record_size = record.approximate_size();
        if !chunk.is_empty() && bytes + record_size > MAX_PRODUCE_BYTES {
            send(partition, std::mem::take(&mut chunk), limit).await?;
            bytes = 0;
        }
        bytes += record_size;
        chunk.push(record);
    }
    send(partition, chunk, limit).await
}

async fn send(
    partition: &PartitionClient,
    records: Vec<Record>,
    limit: Duration,
) -> Result<(), BrokerError> {
    if records.is_empty() {
        return Ok(());
    }
    bounded(
        limit,
        partition.produce(records, Compression::NoCompression),
    )
    .await
    .map(|_offsets| ())
}

fn size(records: &[Record]) -> usize {
    records.iter().map(Record::approximate_size).sum()
}

#[derive(Debug, thiserror::Error)]
#[error("the partition's writer stopped")]
struct WriterStopped;

/// One request's failure, reported to every write in it.
#[derive(Debug)]
struct Shared(Arc<BrokerError>);

impl fmt::Display for Shared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for Shared {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}
