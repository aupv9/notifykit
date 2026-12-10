//! External delivery queues and the push device registry, in memory.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{DateTime, Utc};
use notifykit_core::{
    Completion, DeliveryJob, DeliveryQueue, DeliveryReport, DeliveryState, DeliveryStatus,
    Destinations, Device, Dispatched, StorageError, async_trait, channel::device_destination,
};
use notifykit_types::{NotificationEvent, NotificationId, Recipient, TenantId, UserId};

use crate::{State, lock};

/// Delivery state, part of the store's [`State`].
#[derive(Debug, Default)]
pub(crate) struct Deliveries {
    /// Notifications waiting for dispatch: cursor → claimable from.
    dispatch: BTreeMap<u64, DateTime<Utc>>,
    rows: BTreeMap<u64, Row>,
    /// (cursor, channel, destination): one delivery each.
    keys: HashSet<(u64, String, String)>,
    by_cursor: BTreeMap<u64, Vec<u64>>,
    next_id: u64,
    /// (platform, token) → owner and registration time.
    devices: HashMap<(String, String), (Recipient, DateTime<Utc>)>,
}

#[derive(Debug)]
struct Row {
    cursor: u64,
    channel: String,
    destination: String,
    recipient: Option<UserId>,
    state: DeliveryState,
    attempts: u32,
    due: DateTime<Utc>,
    last_error: Option<String>,
    delivered_at: Option<DateTime<Utc>>,
}

impl Deliveries {
    /// A stored notification wants dispatching.
    pub(crate) fn queue(&mut self, cursor: u64) {
        self.dispatch.insert(cursor, Utc::now());
    }

    /// The notification is gone (evicted, pruned): so is its delivery state.
    pub(crate) fn forget(&mut self, cursor: u64) {
        self.dispatch.remove(&cursor);
        for id in self.by_cursor.remove(&cursor).unwrap_or_default() {
            if let Some(row) = self.rows.remove(&id) {
                self.keys
                    .remove(&(row.cursor, row.channel, row.destination));
            }
        }
    }

    fn insert(
        &mut self,
        cursor: u64,
        channel: &str,
        destination: String,
        recipient: Option<UserId>,
    ) {
        let key = (cursor, channel.to_owned(), destination);
        if !self.keys.insert(key.clone()) {
            return;
        }
        self.next_id += 1;
        let id = self.next_id;
        self.rows.insert(
            id,
            Row {
                cursor,
                channel: key.1,
                destination: key.2,
                recipient,
                state: DeliveryState::Pending,
                attempts: 0,
                due: Utc::now(),
                last_error: None,
                delivered_at: None,
            },
        );
        self.by_cursor.entry(cursor).or_default().push(id);
    }

    /// Drops pending deliveries to a device, except those to `keep`.
    fn drop_pending_to(&mut self, destination: &str, keep: Option<&Recipient>) {
        let doomed: Vec<u64> = self
            .rows
            .iter()
            .filter(|(_, row)| {
                row.state == DeliveryState::Pending
                    && row.destination == destination
                    && row.recipient.is_some()
            })
            .map(|(id, _)| *id)
            .collect();
        for id in doomed {
            let row = &self.rows[&id];
            if keep.is_some_and(|keep| row.recipient.as_ref() == Some(&keep.user)) {
                continue;
            }
            if let Some(row) = self.rows.remove(&id) {
                self.keys
                    .remove(&(row.cursor, row.channel, row.destination));
                if let Some(ids) = self.by_cursor.get_mut(&row.cursor) {
                    ids.retain(|other| *other != id);
                }
            }
        }
    }
}

/// [`DeliveryQueue`] over a [`MemoryStore`](crate::MemoryStore)'s state.
#[derive(Debug)]
pub(crate) struct MemoryDeliveries {
    pub(crate) state: Arc<Mutex<State>>,
}

fn lease_end(lease: Duration) -> DateTime<Utc> {
    Utc::now() + chrono::Duration::from_std(lease).unwrap_or(chrono::TimeDelta::MAX)
}

#[async_trait]
impl DeliveryQueue for MemoryDeliveries {
    async fn claim_dispatches(
        &self,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<Arc<NotificationEvent>>, StorageError> {
        let mut state = lock(&self.state);
        let now = Utc::now();
        let due: Vec<u64> = state
            .deliveries
            .dispatch
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(cursor, _)| *cursor)
            .take(limit)
            .collect();
        let until = lease_end(lease);
        let mut events = Vec::with_capacity(due.len());
        for cursor in due {
            match state.event_at(cursor).cloned() {
                Some(event) => {
                    state.deliveries.dispatch.insert(cursor, until);
                    events.push(event);
                }
                None => state.deliveries.forget(cursor),
            }
        }
        Ok(events)
    }

    async fn record_dispatched(&self, dispatched: Vec<Dispatched>) -> Result<(), StorageError> {
        let mut state = lock(&self.state);
        for item in dispatched {
            let cursor = item.cursor.get();
            let Some(event) = state.event_at(cursor).cloned() else {
                state.deliveries.forget(cursor);
                continue;
            };
            for (channel, destinations) in &item.deliveries {
                match destinations {
                    Destinations::None => {}
                    Destinations::Fixed(list) => {
                        for destination in list {
                            state
                                .deliveries
                                .insert(cursor, channel, destination.clone(), None);
                        }
                    }
                    Destinations::Devices => {
                        let devices: Vec<(String, UserId)> = state
                            .deliveries
                            .devices
                            .iter()
                            .filter(|(_, (owner, _))| {
                                owner.tenant == item.tenant && event.target().includes(&owner.user)
                            })
                            .map(|((platform, token), (owner, _))| {
                                (format!("{platform}:{token}"), owner.user.clone())
                            })
                            .collect();
                        for (destination, owner) in devices {
                            state
                                .deliveries
                                .insert(cursor, channel, destination, Some(owner));
                        }
                    }
                }
            }
            state.deliveries.dispatch.remove(&cursor);
        }
        Ok(())
    }

    async fn claim_deliveries(
        &self,
        limit: usize,
        lease: Duration,
    ) -> Result<Vec<DeliveryJob>, StorageError> {
        let mut state = lock(&self.state);
        let now = Utc::now();
        let mut due: Vec<(DateTime<Utc>, u64)> = state
            .deliveries
            .rows
            .iter()
            .filter(|(_, row)| row.state == DeliveryState::Pending && row.due <= now)
            .map(|(id, row)| (row.due, *id))
            .collect();
        due.sort_unstable();
        due.truncate(limit);
        let until = lease_end(lease);
        let mut jobs = Vec::with_capacity(due.len());
        for (due_at, id) in due {
            // Gone if an earlier row of this batch forgot its notification.
            let Some(cursor) = state.deliveries.rows.get(&id).map(|row| row.cursor) else {
                continue;
            };
            let Some(event) = state.event_at(cursor).cloned() else {
                state.deliveries.forget(cursor);
                continue;
            };
            let Some(row) = state.deliveries.rows.get_mut(&id) else {
                continue;
            };
            row.attempts += 1;
            row.due = until;
            jobs.push(DeliveryJob {
                id,
                channel: row.channel.clone(),
                destination: row.destination.clone(),
                recipient: row.recipient.clone(),
                attempt: row.attempts,
                due_at,
                event,
            });
        }
        Ok(jobs)
    }

    async fn complete(&self, completions: Vec<(u64, u32, Completion)>) -> Result<(), StorageError> {
        let mut state = lock(&self.state);
        let deliveries = &mut state.deliveries;
        for (id, attempt, completion) in completions {
            let Some(row) = deliveries.rows.get_mut(&id) else {
                continue;
            };
            if row.attempts != attempt || row.state != DeliveryState::Pending {
                continue; // a later claim owns it now
            }
            match completion {
                Completion::Delivered => {
                    row.state = DeliveryState::Delivered;
                    row.delivered_at = Some(Utc::now());
                    row.last_error = None;
                }
                Completion::Retry { at, error } => {
                    row.due = at;
                    row.last_error = Some(error);
                }
                Completion::Failed { error } => {
                    row.state = DeliveryState::Failed;
                    row.last_error = Some(error);
                }
                Completion::Gone { error } => {
                    row.state = DeliveryState::Failed;
                    row.last_error = Some(error);
                    let owner = row.recipient.clone();
                    let destination = row.destination.clone();
                    if let (Some(owner), Some((platform, token))) =
                        (owner, device_destination(&destination))
                    {
                        let key = (platform.to_owned(), token.to_owned());
                        if deliveries
                            .devices
                            .get(&key)
                            .is_some_and(|(current, _)| current.user == owner)
                        {
                            deliveries.devices.remove(&key);
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn report(
        &self,
        tenant: &TenantId,
        id: NotificationId,
    ) -> Result<Option<DeliveryReport>, StorageError> {
        let state = lock(&self.state);
        let Some(cursor) = state
            .events
            .iter()
            .find(|stored| stored.event.id() == id && stored.event.tenant() == tenant)
            .and_then(|stored| stored.event.cursor())
            .map(|cursor| cursor.get())
        else {
            return Ok(None);
        };
        let deliveries = &state.deliveries;
        let mut statuses: Vec<DeliveryStatus> = deliveries
            .by_cursor
            .get(&cursor)
            .into_iter()
            .flatten()
            .filter_map(|id| deliveries.rows.get(id))
            .map(|row| DeliveryStatus {
                channel: row.channel.clone(),
                destination: row.destination.clone(),
                recipient: row.recipient.clone(),
                state: row.state,
                attempts: row.attempts,
                last_error: row.last_error.clone(),
                next_attempt_at: (row.state == DeliveryState::Pending).then_some(row.due),
                delivered_at: row.delivered_at,
            })
            .collect();
        statuses.sort_by(|a, b| (&a.channel, &a.destination).cmp(&(&b.channel, &b.destination)));
        Ok(Some(DeliveryReport {
            dispatching: deliveries.dispatch.contains_key(&cursor),
            deliveries: statuses,
        }))
    }

    async fn register_device(
        &self,
        owner: &Recipient,
        platform: &str,
        token: &str,
    ) -> Result<(), StorageError> {
        let mut state = lock(&self.state);
        let deliveries = &mut state.deliveries;
        let key = (platform.to_owned(), token.to_owned());
        if deliveries
            .devices
            .get(&key)
            .is_some_and(|(current, _)| current != owner)
        {
            deliveries.drop_pending_to(&format!("{platform}:{token}"), Some(owner));
        }
        deliveries.devices.insert(key, (owner.clone(), Utc::now()));
        Ok(())
    }

    async fn unregister_device(
        &self,
        owner: &Recipient,
        platform: &str,
        token: &str,
    ) -> Result<bool, StorageError> {
        let mut state = lock(&self.state);
        let deliveries = &mut state.deliveries;
        let key = (platform.to_owned(), token.to_owned());
        if deliveries
            .devices
            .get(&key)
            .is_none_or(|(current, _)| current != owner)
        {
            return Ok(false);
        }
        deliveries.devices.remove(&key);
        deliveries.drop_pending_to(&format!("{platform}:{token}"), None);
        Ok(true)
    }

    async fn devices(&self, owner: &Recipient) -> Result<Vec<Device>, StorageError> {
        let state = lock(&self.state);
        let mut devices: Vec<Device> = state
            .deliveries
            .devices
            .iter()
            .filter(|(_, (current, _))| current == owner)
            .map(|((platform, token), (_, registered_at))| Device {
                platform: platform.clone(),
                token: token.clone(),
                registered_at: *registered_at,
            })
            .collect();
        devices.sort_by_key(|device| device.registered_at);
        Ok(devices)
    }
}
