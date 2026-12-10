//! Group commit: per tenant and process, one writer persists everything
//! queued for that tenant in one statement.
//!
//! A tenant's writes are serialized by its cursor row lock anyway (commit
//! order = cursor order), so a tenant can only go as fast as one transaction
//! after another. Queueing here, before a pool connection is taken, does two
//! things:
//!
//! * **Throughput.** While a batch is being written, new writes pile up; the
//!   next batch takes all of them. No timer, so an idle tenant's single write
//!   isn't delayed, and a busy tenant's batches grow with the load.
//! * **Isolation.** A busy tenant holds at most one pool connection per
//!   process, so it can't starve the others.
//!
//! This module is only the queue; the store runs the writer.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU8, Ordering},
    },
    time::{Duration, Instant},
};

use notifykit_core::{PersistOutcome, StorageError};
use notifykit_types::{NotificationEvent, TenantId};
use tokio::sync::oneshot;

/// One durable write, as handed to the store.
pub(crate) struct Write {
    pub event: NotificationEvent,
    pub key: Option<String>,
}

impl Write {
    /// Roughly what it adds to the statement, to bound a batch's size.
    fn size(&self) -> usize {
        self.event.payload().get().len() + 256
    }
}

pub(crate) type WriteResult = Result<PersistOutcome, StorageError>;

// A queued write is taken by the writer or abandoned by its caller, never both.
const WAITING: u8 = 0;
const TAKEN: u8 = 1;
const ABANDONED: u8 = 2;

pub(crate) struct Pending {
    write: Write,
    enqueued: Instant,
    state: Arc<AtomicU8>,
    reply: oneshot::Sender<WriteResult>,
}

impl Pending {
    pub fn into_parts(self) -> (Write, Instant, Reply) {
        (self.write, self.enqueued, Reply(self.reply))
    }
}

/// Where the writer sends one write's result.
pub(crate) struct Reply(oneshot::Sender<WriteResult>);

impl Reply {
    pub fn send(self, result: WriteResult) {
        // The caller may have given up (its request was cancelled); the
        // write stands regardless, and a retry with its idempotency key
        // finds it.
        let _ = self.0.send(result);
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TenantBusy {
    #[error("tenant {tenant} has {capacity} durable writes queued already")]
    Full { tenant: TenantId, capacity: usize },
    #[error("tenant {tenant}'s durable writes didn't start within {waited:?}")]
    Slow { tenant: TenantId, waited: Duration },
}

#[derive(Debug, thiserror::Error)]
#[error("the tenant's writer stopped before this write completed")]
pub(crate) struct WriterStopped;

pub(crate) struct TenantQueues {
    capacity: usize,
    /// A tenant is present exactly while its writer runs.
    queues: Mutex<HashMap<TenantId, VecDeque<Pending>>>,
}

/// A queued write's claim on its result.
pub(crate) struct Ticket {
    tenant: TenantId,
    state: Arc<AtomicU8>,
    reply: oneshot::Receiver<WriteResult>,
    /// The caller must start the tenant's writer: nobody else will.
    pub start_writer: bool,
}

impl TenantQueues {
    /// `capacity`: writes one tenant may have queued; more are refused at
    /// once rather than queued without bound.
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            queues: Mutex::default(),
        }
    }

    pub fn push(&self, tenant: &TenantId, write: Write) -> Result<Ticket, TenantBusy> {
        let state = Arc::new(AtomicU8::new(WAITING));
        let (reply, receiver) = oneshot::channel();
        let pending = Pending {
            write,
            enqueued: Instant::now(),
            state: Arc::clone(&state),
            reply,
        };
        let mut queues = self.lock();
        let start_writer = match queues.get_mut(tenant) {
            Some(queue) if queue.len() >= self.capacity => {
                return Err(TenantBusy::Full {
                    tenant: tenant.clone(),
                    capacity: self.capacity,
                });
            }
            Some(queue) => {
                queue.push_back(pending);
                false
            }
            None => {
                queues.insert(tenant.clone(), VecDeque::from([pending]));
                true
            }
        };
        Ok(Ticket {
            tenant: tenant.clone(),
            state,
            reply: receiver,
            start_writer,
        })
    }

    /// The writer's next batch, in queue order: up to `max_writes`, and up
    /// to about `max_bytes` unless a single write is larger. `None` when
    /// nothing is left: the tenant is forgotten and the writer must stop (a
    /// later `push` starts a new one).
    pub fn next_batch(
        &self,
        tenant: &TenantId,
        max_writes: usize,
        max_bytes: usize,
    ) -> Option<Vec<Pending>> {
        let mut queues = self.lock();
        let queue = queues.get_mut(tenant)?;
        let mut batch = Vec::new();
        let mut bytes = 0;
        while batch.len() < max_writes.max(1) {
            let Some(next) = queue.pop_front() else {
                break;
            };
            let size = next.write.size();
            if !batch.is_empty() && bytes + size > max_bytes {
                queue.push_front(next);
                break;
            }
            if next
                .state
                .compare_exchange(WAITING, TAKEN, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                bytes += size;
                batch.push(next);
            }
        }
        if batch.is_empty() {
            queues.remove(tenant);
            None
        } else {
            Some(batch)
        }
    }

    /// The writer is gone without draining its queue (it panicked, or the
    /// runtime is shutting down): fail what's left, so callers don't wait
    /// for nothing and the next `push` starts a fresh writer.
    pub fn abandon(&self, tenant: &TenantId) {
        let orphans = self.lock().remove(tenant);
        drop(orphans); // dropping the senders wakes the callers
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<TenantId, VecDeque<Pending>>> {
        self.queues.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[cfg(test)]
    fn tenants(&self) -> usize {
        self.lock().len()
    }
}

impl Ticket {
    /// Waits for the result. If the writer hasn't *taken* the write within
    /// `limit`, the write is withdrawn and `TenantBusy` returned: it will
    /// never be written. Once taken, it waits for the outcome (bounded by
    /// the statement timeout), so an error always means "not written" or
    /// "unknown", never "written but reported as failed" by our choice.
    pub async fn wait(mut self, limit: Duration) -> Result<WriteResult, TenantBusy> {
        let reply = match tokio::time::timeout(limit, &mut self.reply).await {
            Ok(reply) => reply,
            Err(_) => {
                if self
                    .state
                    .compare_exchange(WAITING, ABANDONED, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Err(TenantBusy::Slow {
                        tenant: self.tenant,
                        waited: limit,
                    });
                }
                (&mut self.reply).await
            }
        };
        Ok(reply.unwrap_or_else(|_| Err(crate::backend(WriterStopped))))
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use notifykit_types::{EventType, NotificationId, Target};
    use serde_json::value::RawValue;

    use super::*;

    const LONG: Duration = Duration::from_secs(5);

    fn write(payload: &str) -> Write {
        Write {
            event: NotificationEvent::new(
                NotificationId::new(),
                TenantId::new("t"),
                Target::broadcast(),
                EventType::new("E"),
                Utc::now(),
                RawValue::from_string(payload.into()).unwrap(),
            ),
            key: None,
        }
    }

    fn payloads(batch: &[Pending]) -> Vec<&str> {
        batch
            .iter()
            .map(|p| p.write.event.payload().get())
            .collect()
    }

    #[test]
    fn the_first_write_starts_the_writer_which_drains_in_order() {
        let queues = TenantQueues::new(100);
        let (a, b) = (TenantId::new("a"), TenantId::new("b"));
        assert!(queues.push(&a, write("1")).unwrap().start_writer);
        assert!(!queues.push(&a, write("2")).unwrap().start_writer);
        assert!(
            queues.push(&b, write("9")).unwrap().start_writer,
            "per tenant"
        );
        assert!(!queues.push(&a, write("3")).unwrap().start_writer);

        assert_eq!(
            payloads(&queues.next_batch(&a, 2, 1 << 20).unwrap()),
            ["1", "2"]
        );
        assert_eq!(payloads(&queues.next_batch(&a, 2, 1 << 20).unwrap()), ["3"]);
        assert!(queues.next_batch(&a, 2, 1 << 20).is_none());
        // Drained: forgotten, and the next write starts a new writer.
        assert_eq!(queues.tenants(), 1);
        assert!(queues.push(&a, write("4")).unwrap().start_writer);
    }

    #[test]
    fn a_batch_stops_at_the_byte_budget_but_always_takes_one() {
        let queues = TenantQueues::new(100);
        let t = TenantId::new("t");
        let big = format!("\"{}\"", "x".repeat(2000));
        for payload in [big.as_str(), "1", "2"] {
            queues.push(&t, write(payload)).unwrap();
        }
        // Over budget on its own: taken alone rather than never.
        assert_eq!(queues.next_batch(&t, 10, 1000).unwrap().len(), 1);
        assert_eq!(
            payloads(&queues.next_batch(&t, 10, 1000).unwrap()),
            ["1", "2"]
        );
    }

    #[test]
    fn a_full_queue_refuses_instead_of_growing() {
        let queues = TenantQueues::new(2);
        let t = TenantId::new("t");
        let _first = queues.push(&t, write("1")).unwrap();
        let _second = queues.push(&t, write("2")).unwrap();
        let refused = queues.push(&t, write("3")).err().expect("full");
        assert!(matches!(refused, TenantBusy::Full { capacity: 2, .. }));
        // Other tenants are unaffected.
        assert!(queues.push(&TenantId::new("u"), write("1")).is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_not_taken_in_time_is_withdrawn_and_never_written() {
        let queues = TenantQueues::new(100);
        let t = TenantId::new("t");
        let ticket = queues.push(&t, write("1")).unwrap();
        let kept = queues.push(&t, write("2")).unwrap();

        let busy = ticket.wait(Duration::from_millis(100)).await.err();
        assert!(matches!(busy, Some(TenantBusy::Slow { .. })));
        // The writer skips the withdrawn write.
        let batch = queues.next_batch(&t, 10, 1 << 20).unwrap();
        assert_eq!(payloads(&batch), ["2"]);
        drop(kept);
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_taken_in_time_waits_for_its_outcome() {
        let queues = TenantQueues::new(100);
        let t = TenantId::new("t");
        let ticket = queues.push(&t, write("1")).unwrap();
        let (write, _, reply) = queues
            .next_batch(&t, 10, 1 << 20)
            .unwrap()
            .pop()
            .unwrap()
            .into_parts();

        let waiter = tokio::spawn(ticket.wait(Duration::from_millis(100)));
        // Well past the limit: taken writes aren't withdrawn.
        tokio::time::sleep(LONG).await;
        reply.send(Ok(PersistOutcome::Created(Arc::new(write.event))));
        let outcome = waiter.await.unwrap().expect("not busy").expect("written");
        assert!(matches!(outcome, PersistOutcome::Created(_)));
    }

    #[tokio::test]
    async fn an_abandoned_queue_fails_its_callers_and_restarts_cleanly() {
        let queues = TenantQueues::new(100);
        let t = TenantId::new("t");
        let ticket = queues.push(&t, write("1")).unwrap();
        queues.abandon(&t);
        let result = ticket.wait(LONG).await.expect("not busy");
        assert!(result.unwrap_err().to_string().contains("writer stopped"));
        assert_eq!(queues.tenants(), 0);
        assert!(queues.push(&t, write("2")).unwrap().start_writer);
    }
}
