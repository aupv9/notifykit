//! [`Connection`]: one client's stream, replayed from the store, then
//! live.

use std::{collections::VecDeque, fmt, sync::Arc};

use notifykit_types::{Cursor, NotificationEvent, Recipient};
use tracing::{Instrument, debug};

use super::NotifyKit;
use crate::{
    ConnectError, ConnectionId, Delivery, NotificationStore, Registration, StorageError,
    interest::Watching,
    limits::ConnectionPermit,
    metrics::{self as m, store_call},
};

impl NotifyKit {
    /// Opens a live connection for `recipient`.
    ///
    /// With `resume_after`, every durable event after that cursor is replayed
    /// first, then live delivery continues without gaps or duplicates
    /// between the two phases. A cursor ahead of the tenant's head is
    /// refused ([`ConnectError::UnknownCursor`]): this store never issued it,
    /// and resuming from it would skip every notification up to it.
    pub async fn connect(
        &self,
        recipient: Recipient,
        resume_after: Option<Cursor>,
    ) -> Result<Connection, ConnectError> {
        let span = tracing::info_span!(
            "notifykit.connect",
            tenant = %recipient.tenant,
            resume = resume_after.is_some(),
        );
        self.connect_inner(recipient, resume_after)
            .instrument(span)
            .await
    }

    async fn connect_inner(
        &self,
        recipient: Recipient,
        resume_after: Option<Cursor>,
    ) -> Result<Connection, ConnectError> {
        if !self.is_running() {
            return Err(ConnectError::ShutDown);
        }
        if !self.inner.roles.gateway {
            return Err(ConnectError::NotGateway);
        }
        recipient.validate()?;
        let permit = match self.inner.limiter.try_connect(&recipient.tenant) {
            Ok(permit) => permit,
            Err(limit) => {
                metrics::counter!(m::CONNECTIONS_REJECTED_TOTAL, "reason" => "tenant_limit")
                    .increment(1);
                debug!(limit, "the tenant is at its connection limit");
                return Err(ConnectError::TooManyConnections { limit });
            }
        };
        // The head only grows, so a cursor at or below it now stays valid.
        // Above it, the cursor didn't come from this store (a restored
        // backup, another tenant): live events up to it would be dropped as
        // already seen.
        if let Some(cursor) = resume_after {
            let head = store_call("head", self.inner.store.head(&recipient.tenant)).await?;
            if cursor > head {
                debug!(%cursor, %head, "resume cursor ahead of the store");
                return Err(ConnectError::UnknownCursor { cursor, head });
            }
        }

        // Register *before* reading the store. Any event persisted after the
        // read is published after this point and therefore lands in our live
        // queue, so replay and live delivery cannot leave a gap. Events seen
        // by both are dropped by cursor in `Connection::next`.
        let registration = self.inner.registry.register(recipient);
        // With targeted routing, "registered" also means "subscribed": the
        // broker must be delivering this recipient's keys before the store
        // is read, or an event published in between would be neither
        // replayed nor received.
        let watching = match &self.inner.interest {
            Some(interest) => Some(interest.watch_for(registration.recipient()).await?),
            None => None,
        };
        // A fresh connection starts at the store head, read after
        // registering for the same reason. That gives it a resume point even
        // before its first durable event arrives.
        let position = match resume_after {
            Some(cursor) => cursor,
            None => {
                store_call(
                    "head",
                    self.inner.store.head(&registration.recipient().tenant),
                )
                .await?
            }
        };
        let mut connection = Connection {
            registration,
            store: Arc::clone(&self.inner.store),
            page_size: self.inner.config.replay_page_size,
            backlog: VecDeque::new(),
            replay_after: resume_after,
            position,
            _watching: watching,
            _permit: permit,
        };
        // Fetch the first page eagerly so storage errors surface here, where
        // a transport can still answer with an error status.
        connection.fetch_page().await?;
        Ok(connection)
    }
}

/// A live connection: replays missed durable events, then streams live ones.
///
/// Dropping it unregisters the connection.
pub struct Connection {
    registration: Registration,
    store: Arc<dyn NotificationStore>,
    page_size: usize,
    backlog: VecDeque<Arc<NotificationEvent>>,
    /// `Some` while replay is still in progress: fetch the page after it.
    replay_after: Option<Cursor>,
    /// Where the client stands: the highest durable cursor it has received,
    /// or where it started (its resume cursor, or the store head for a fresh
    /// connection). Live durable events at or below it are skipped: the
    /// client already has them from replay, or they predate the connection.
    position: Cursor,
    /// Keeps this recipient's keys watched (targeted routing) while alive.
    _watching: Option<Watching>,
    /// Counts against the tenant's connection limit while alive.
    _permit: Option<ConnectionPermit>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("id", &self.id())
            .field("recipient", self.recipient())
            .field("replaying", &self.replay_after.is_some())
            .field("position", &self.position)
            .finish_non_exhaustive()
    }
}

impl Connection {
    pub fn id(&self) -> ConnectionId {
        self.registration.id()
    }

    pub fn recipient(&self) -> &Recipient {
        self.registration.recipient()
    }

    /// The cursor a client should resume from if this connection dropped now.
    ///
    /// Transports should hand it to the client before the first event (SSE:
    /// an initial `id:` field). A client that has not received any durable
    /// event yet can then still resume without missing one.
    pub fn position(&self) -> Cursor {
        self.position
    }

    /// Next event for this client. `Ok(None)` means the connection was closed
    /// (slow consumer eviction or shutdown) and the client should reconnect
    /// from [`position`](Self::position).
    ///
    /// Cancel-safe: dropping the future (e.g. in `select!`) loses nothing.
    pub async fn next(&mut self) -> Result<Option<Arc<NotificationEvent>>, StorageError> {
        loop {
            if self.registration.is_closed() {
                return Ok(None);
            }
            if let Some(event) = self.backlog.pop_front() {
                self.advance(&event);
                return Ok(Some(event));
            }
            if self.replay_after.is_some() {
                self.fetch_page().await?;
                continue;
            }
            match self.registration.recv().await {
                None => return Ok(None),
                // The broker may have dropped events meant for us: replay
                // everything after what we delivered. Live events queued behind
                // the resync are then skipped by cursor.
                Some(Delivery::Resync) => self.replay_after = Some(self.position),
                Some(Delivery::Event(event)) => {
                    if event.cursor().is_some_and(|cursor| cursor <= self.position) {
                        continue;
                    }
                    self.advance(&event);
                    return Ok(Some(event));
                }
            }
        }
    }

    fn advance(&mut self, event: &NotificationEvent) {
        if let Some(cursor) = event.cursor() {
            self.position = self.position.max(cursor);
        }
    }

    async fn fetch_page(&mut self) -> Result<(), StorageError> {
        let Some(after) = self.replay_after else {
            return Ok(());
        };
        let page = store_call(
            "replay",
            self.store
                .replay(self.registration.recipient(), Some(after), self.page_size),
        )
        .await?;
        let last = page.last().and_then(|event| event.cursor());
        // A short page means we have caught up with the store.
        self.replay_after = if page.len() < self.page_size {
            None
        } else {
            last
        };
        self.backlog.extend(page);
        Ok(())
    }
}
