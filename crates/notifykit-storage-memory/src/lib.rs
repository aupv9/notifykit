//! In-process [`NotificationStore`] with bounded retention.
//!
//! Data is lost on restart. Cursors start from the wall clock (microseconds
//! since the Unix epoch) rather than from 1, so a client resuming with a
//! cursor issued before a restart gets everything stored since, instead of
//! silently skipping the first N new events.

mod deliveries;
mod webhooks;

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::{SystemTime, UNIX_EPOCH},
};

use chrono::{DateTime, Utc};
use notifykit_core::{
    DeliveryQueue, InboxItem, InboxQuery, NotificationStore, PersistOutcome, StorageError,
    async_trait,
};
use notifykit_types::{Cursor, NotificationEvent, NotificationId, Recipient, TenantId};

// Cursors here are global, which also makes them increasing per tenant.

#[derive(Debug)]
pub struct MemoryStore {
    /// Shared with the delivery queue.
    state: Arc<Mutex<State>>,
    max_events: usize,
}

#[derive(Debug)]
struct State {
    /// Ordered by cursor, oldest first.
    events: VecDeque<Stored>,
    last_cursor: u64,
    idempotency: HashMap<(TenantId, Box<str>), Arc<NotificationEvent>>,
    /// Individually read notifications: cursor -> who read it. Keyed by
    /// cursor so evicting an event drops its marks in one step.
    read_marks: BTreeMap<u64, HashSet<Recipient>>,
    /// "Read all" watermarks.
    read_through: HashMap<Recipient, u64>,
    deliveries: deliveries::Deliveries,
    webhooks: BTreeMap<(TenantId, String), notifykit_core::webhooks::WebhookEndpoint>,
}

impl State {
    fn evict_oldest(&mut self) -> bool {
        let Some(evicted) = self.events.pop_front() else {
            return false;
        };
        if let Some(key) = evicted.idempotency_key {
            self.idempotency
                .remove(&(evicted.event.tenant().clone(), key));
        }
        if let Some(cursor) = evicted.event.cursor() {
            self.read_marks.remove(&cursor.get());
            self.deliveries.forget(cursor.get());
        }
        true
    }

    fn event_at(&self, cursor: u64) -> Option<&Arc<NotificationEvent>> {
        let at = self
            .events
            .partition_point(|stored| cursor_of(&stored.event) < cursor);
        self.events
            .get(at)
            .map(|stored| &stored.event)
            .filter(|event| cursor_of(event) == cursor)
    }

    fn is_read(&self, recipient: &Recipient, cursor: u64) -> bool {
        self.read_through
            .get(recipient)
            .is_some_and(|through| cursor <= *through)
            || self
                .read_marks
                .get(&cursor)
                .is_some_and(|readers| readers.contains(recipient))
    }

    /// The recipient's inbox, oldest first.
    fn addressed_to<'a>(
        &'a self,
        recipient: &'a Recipient,
    ) -> impl DoubleEndedIterator<Item = &'a Arc<NotificationEvent>> + 'a {
        self.events
            .iter()
            .map(|stored| &stored.event)
            .filter(|event| addressed(event, recipient))
    }
}

fn addressed(event: &NotificationEvent, recipient: &Recipient) -> bool {
    event.tenant() == &recipient.tenant && event.target().includes(&recipient.user)
}

fn cursor_of(event: &NotificationEvent) -> u64 {
    event.cursor().map_or(0, Cursor::get)
}

#[derive(Debug)]
struct Stored {
    event: Arc<NotificationEvent>,
    idempotency_key: Option<Box<str>>,
}

impl MemoryStore {
    /// Keeps at most `max_events` events; the oldest are dropped first, along
    /// with their idempotency keys.
    pub fn new(max_events: usize) -> Self {
        let now_micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX / 2));
        Self {
            state: Arc::new(Mutex::new(State {
                events: VecDeque::new(),
                last_cursor: now_micros,
                idempotency: HashMap::new(),
                read_marks: BTreeMap::new(),
                read_through: HashMap::new(),
                deliveries: deliveries::Deliveries::default(),
                webhooks: BTreeMap::new(),
            })),
            max_events: max_events.max(1),
        }
    }

    pub fn len(&self) -> usize {
        self.lock().events.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }
}

fn lock(state: &Mutex<State>) -> MutexGuard<'_, State> {
    // Critical sections never leave the state half-updated, so a panic
    // elsewhere while holding the lock does not make the data unusable.
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new(100_000)
    }
}

#[async_trait]
impl NotificationStore for MemoryStore {
    async fn persist(
        &self,
        event: NotificationEvent,
        idempotency_key: Option<&str>,
    ) -> Result<PersistOutcome, StorageError> {
        let mut state = self.lock();

        let dedup_key = idempotency_key.map(|key| (event.tenant().clone(), Box::<str>::from(key)));
        if let Some(original) = dedup_key.as_ref().and_then(|k| state.idempotency.get(k)) {
            return Ok(PersistOutcome::Duplicate(Arc::clone(original)));
        }

        state.last_cursor += 1;
        let event = Arc::new(event.with_cursor(Cursor::new(state.last_cursor)));
        if event.channels().is_some() {
            let cursor = state.last_cursor;
            state.deliveries.queue(cursor);
        }
        if let Some(key) = dedup_key {
            state.idempotency.insert(key.clone(), Arc::clone(&event));
            state.events.push_back(Stored {
                event: Arc::clone(&event),
                idempotency_key: Some(key.1),
            });
        } else {
            state.events.push_back(Stored {
                event: Arc::clone(&event),
                idempotency_key: None,
            });
        }

        while state.events.len() > self.max_events && state.evict_oldest() {}

        Ok(PersistOutcome::Created(event))
    }

    async fn replay(
        &self,
        recipient: &Recipient,
        after: Option<Cursor>,
        limit: usize,
    ) -> Result<Vec<Arc<NotificationEvent>>, StorageError> {
        let state = self.lock();
        let start = match after {
            Some(after) => state
                .events
                .partition_point(|stored| stored.event.cursor() <= Some(after)),
            None => 0,
        };
        Ok(state
            .events
            .range(start..)
            .map(|stored| &stored.event)
            .filter(|event| {
                event.tenant() == &recipient.tenant && event.target().includes(&recipient.user)
            })
            .take(limit)
            .cloned()
            .collect())
    }

    async fn head(&self, _tenant: &TenantId) -> Result<Cursor, StorageError> {
        Ok(Cursor::new(self.lock().last_cursor))
    }

    async fn inbox(
        &self,
        recipient: &Recipient,
        query: &InboxQuery,
    ) -> Result<Vec<InboxItem>, StorageError> {
        let state = self.lock();
        let before = query.before.map_or(u64::MAX, Cursor::get);
        Ok(state
            .addressed_to(recipient)
            .rev()
            .filter(|event| cursor_of(event) < before)
            .map(|event| InboxItem {
                read: state.is_read(recipient, cursor_of(event)),
                event: Arc::clone(event),
            })
            .filter(|item| !(query.unread_only && item.read))
            .take(query.limit)
            .collect())
    }

    async fn unread_count(&self, recipient: &Recipient) -> Result<u64, StorageError> {
        let state = self.lock();
        let unread = state
            .addressed_to(recipient)
            .filter(|event| !state.is_read(recipient, cursor_of(event)))
            .count();
        Ok(u64::try_from(unread).unwrap_or(u64::MAX))
    }

    async fn mark_read(
        &self,
        recipient: &Recipient,
        id: NotificationId,
    ) -> Result<bool, StorageError> {
        let mut state = self.lock();
        let Some(cursor) = state
            .addressed_to(recipient)
            .find(|event| event.id() == id)
            .map(|event| cursor_of(event))
        else {
            return Ok(false);
        };
        state
            .read_marks
            .entry(cursor)
            .or_default()
            .insert(recipient.clone());
        Ok(true)
    }

    async fn mark_all_read(
        &self,
        recipient: &Recipient,
        through: Option<Cursor>,
    ) -> Result<Cursor, StorageError> {
        let mut state = self.lock();
        let head = state.last_cursor;
        let through = through.map_or(head, Cursor::get).min(head);
        let watermark = state.read_through.entry(recipient.clone()).or_default();
        *watermark = (*watermark).max(through);
        let watermark = *watermark;
        // Individual marks at or below the watermark are now redundant.
        state.read_marks.retain(|cursor, readers| {
            if *cursor <= watermark {
                readers.remove(recipient);
            }
            !readers.is_empty()
        });
        Ok(Cursor::new(watermark))
    }

    async fn prune(&self, created_before: DateTime<Utc>) -> Result<u64, StorageError> {
        let mut state = self.lock();
        let mut pruned = 0;
        while state
            .events
            .front()
            .is_some_and(|stored| stored.event.created_at() < created_before)
            && state.evict_oldest()
        {
            pruned += 1;
        }
        Ok(pruned)
    }

    fn deliveries(&self) -> Option<Arc<dyn DeliveryQueue>> {
        Some(Arc::new(deliveries::MemoryDeliveries {
            state: Arc::clone(&self.state),
        }))
    }

    fn webhook_endpoints(&self) -> Option<Arc<dyn notifykit_core::webhooks::WebhookEndpoints>> {
        Some(Arc::new(webhooks::MemoryWebhooks {
            state: Arc::clone(&self.state),
        }))
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use notifykit_types::{EventType, NotificationId, Target};
    use serde_json::value::RawValue;

    use super::*;

    fn event(tenant: &str, target: Target) -> NotificationEvent {
        NotificationEvent::new(
            NotificationId::new(),
            TenantId::new(tenant),
            target,
            EventType::new("TEST"),
            Utc::now(),
            RawValue::NULL.to_owned(),
        )
    }

    async fn persist(
        store: &MemoryStore,
        e: NotificationEvent,
        key: Option<&str>,
    ) -> PersistOutcome {
        store.persist(e, key).await.unwrap()
    }

    fn created(outcome: PersistOutcome) -> Arc<NotificationEvent> {
        match outcome {
            PersistOutcome::Created(e) => e,
            PersistOutcome::Duplicate(_) => panic!("expected Created"),
        }
    }

    #[tokio::test]
    async fn prune_drops_old_events_with_their_keys_and_marks() {
        let store = MemoryStore::default();
        let alice = Recipient::new("t", "alice");
        let old = created(persist(&store, event("t", Target::user("alice")), Some("k")).await);
        store.mark_read(&alice, old.id()).await.unwrap();
        let cutoff = Utc::now();
        persist(&store, event("t", Target::user("alice")), None).await;

        assert_eq!(store.prune(cutoff).await.unwrap(), 1);
        assert_eq!(store.len(), 1);
        assert!(store.lock().read_marks.is_empty());
        created(persist(&store, event("t", Target::user("alice")), Some("k")).await);
    }

    #[tokio::test]
    async fn retention_drops_oldest_events_and_their_keys() {
        let store = MemoryStore::new(2);
        created(persist(&store, event("t", Target::user("u")), Some("old")).await);
        persist(&store, event("t", Target::user("u")), None).await;
        persist(&store, event("t", Target::user("u")), None).await;
        assert_eq!(store.len(), 2);

        // The key's event is gone, so the key no longer deduplicates.
        created(persist(&store, event("t", Target::user("u")), Some("old")).await);
    }

    #[tokio::test]
    async fn claim_skips_every_delivery_of_a_vanished_notification() {
        let store = MemoryStore::default();
        let queue = store.deliveries().unwrap();
        let e = created(persist(&store, event("t", Target::user("u")), None).await);
        queue
            .record_dispatched(vec![notifykit_core::Dispatched {
                tenant: TenantId::new("t"),
                cursor: e.cursor().unwrap(),
                deliveries: vec![(
                    "webhook".to_owned(),
                    notifykit_core::Destinations::Fixed(vec!["a".to_owned(), "b".to_owned()]),
                )],
            }])
            .await
            .unwrap();
        // Lose the event without the eviction path that forgets its
        // deliveries: the first row's claim forgets both.
        store.lock().events.clear();

        let jobs = queue
            .claim_deliveries(10, std::time::Duration::from_secs(30))
            .await
            .unwrap();
        assert!(jobs.is_empty());
    }
}
