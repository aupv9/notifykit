use std::{fmt, pin::Pin, sync::Arc};

use async_trait::async_trait;
use futures_core::Stream;
use notifykit_types::{NotificationEvent, Target, TenantId, UserId};

use crate::BrokerError;

/// Stream of events delivered by a broker subscription.
pub type EventStream =
    Pin<Box<dyn Stream<Item = Result<Arc<NotificationEvent>, BrokerError>> + Send + 'static>>;

/// Moves events between nodes.
///
/// A broker is *not* a source of truth: durable events are already in the
/// [`NotificationStore`](crate::NotificationStore) before they are published,
/// so a broker may lose events without losing durable data, **provided it
/// says so**. Whenever events may have been missed, the subscription stream
/// must yield an error for which [`BrokerError::is_gap`] is true
/// ([`Lagged`](BrokerError::Lagged) or [`Interrupted`](BrokerError::Interrupted)).
/// The engine reacts by re-reading the store for every live connection.
///
/// A subscription stream should only end when the broker is shut down for
/// good; transient disconnects are to be retried internally and reported as
/// [`BrokerError::Interrupted`].
#[async_trait]
pub trait EventBroker: Send + Sync + 'static {
    async fn publish(
        &self,
        key: &RoutingKey,
        event: Arc<NotificationEvent>,
    ) -> Result<(), BrokerError>;

    /// Publishes `events` in order, each under [`RoutingKey::for_event`].
    /// The outbox relay calls this with every batch.
    ///
    /// The default publishes one by one, a round trip each. Brokers with a
    /// cheaper way to send many (Redis: a pipeline) should override it,
    /// keeping the order. On error any prefix may be out already; the
    /// caller retries the whole batch, and receivers drop durable events
    /// they already have by cursor.
    async fn publish_batch(&self, events: &[Arc<NotificationEvent>]) -> Result<(), BrokerError> {
        for event in events {
            self.publish(&RoutingKey::for_event(event), Arc::clone(event))
                .await?;
        }
        Ok(())
    }

    /// Contract: once this returns `Ok`, every event later published (from
    /// any node) to a key `pattern` matches reaches the stream, **or** the
    /// stream reports a gap first. One node's events of one tenant arrive in
    /// the order it published them, across the tenant's keys.
    ///
    /// `notifykit-testkit`'s `broker_contract_tests!` checks these promises.
    async fn subscribe(&self, pattern: &RoutingPattern) -> Result<EventStream, BrokerError>;

    /// Whether this broker can deliver only the keys a node asks for.
    ///
    /// If so, the engine subscribes with [`RoutingPattern::Watched`] and
    /// calls [`watch`](Self::watch) with the user and tenant keys of every
    /// newly connected user, and [`unwatch`](Self::unwatch) a while after
    /// the last connection for a key is gone. Otherwise every node receives
    /// every event and filters locally.
    fn supports_watch(&self) -> bool {
        false
    }

    /// Adds keys to the `Watched` subscription.
    ///
    /// Contract: once this returns `Ok`, every event later published to
    /// these keys reaches the subscription stream, **or** the stream reports
    /// a gap ([`BrokerError::Interrupted`]) before delivering anything else.
    /// The engine reads the store only after `watch` returns, so nothing
    /// falls between replay and live delivery.
    async fn watch(&self, _keys: &[RoutingKey]) -> Result<(), BrokerError> {
        Ok(())
    }

    /// Removes keys from the `Watched` subscription. Best effort: an extra
    /// subscription only costs traffic.
    async fn unwatch(&self, _keys: &[RoutingKey]) -> Result<(), BrokerError> {
        Ok(())
    }
}

/// Where an event is published. Structured rather than a raw string so that
/// pattern matching can't be fooled by ids that look like separators; the
/// string form (`t:{tenant}` / `t:{tenant}:u:{user}`) is what backends use as
/// channel names.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RoutingKey {
    tenant: TenantId,
    user: Option<UserId>,
}

impl RoutingKey {
    pub fn tenant(tenant: TenantId) -> Self {
        Self { tenant, user: None }
    }

    pub fn user(tenant: TenantId, user: UserId) -> Self {
        Self {
            tenant,
            user: Some(user),
        }
    }

    /// Single-user events get a user key so a distributed broker can route
    /// them only to nodes holding that user. Everything else is tenant-wide.
    pub fn for_event(event: &NotificationEvent) -> Self {
        match event.target() {
            Target::User { id } => Self::user(event.tenant().clone(), id.clone()),
            Target::Users { .. } | Target::Broadcast => Self::tenant(event.tenant().clone()),
        }
    }

    pub fn tenant_id(&self) -> &TenantId {
        &self.tenant
    }

    pub fn user_id(&self) -> Option<&UserId> {
        self.user.as_ref()
    }
}

impl fmt::Display for RoutingKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.user {
            None => write!(f, "t:{}", self.tenant),
            Some(user) => write!(f, "t:{}:u:{}", self.tenant, user),
        }
    }
}

/// Which keys a subscription receives.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RoutingPattern {
    /// Everything. What a single gateway node subscribes to today.
    All,
    /// The tenant key and every user key inside the tenant.
    Tenant(TenantId),
    /// Exactly one key.
    Key(RoutingKey),
    /// Only the keys passed to [`EventBroker::watch`], none at first.
    Watched,
}

impl RoutingPattern {
    pub fn matches(&self, key: &RoutingKey) -> bool {
        match self {
            Self::All => true,
            Self::Tenant(tenant) => &key.tenant == tenant,
            Self::Key(expected) => expected == key,
            // Brokers that support watching filter on their side.
            Self::Watched => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_strings_are_unambiguous() {
        let k = RoutingKey::user(TenantId::new("acme"), UserId::new("u.1"));
        assert_eq!(k.to_string(), "t:acme:u:u.1");
        assert_eq!(
            RoutingKey::tenant(TenantId::new("acme")).to_string(),
            "t:acme"
        );
    }

    #[test]
    fn tenant_pattern_does_not_match_prefix_tenants() {
        let pattern = RoutingPattern::Tenant(TenantId::new("ab"));
        assert!(pattern.matches(&RoutingKey::tenant(TenantId::new("ab"))));
        assert!(pattern.matches(&RoutingKey::user(TenantId::new("ab"), UserId::new("x"))));
        assert!(!pattern.matches(&RoutingKey::tenant(TenantId::new("abc"))));
    }
}
