//! [`NotifyKitBuilder`]: what a [`NotifyKit`] is made of, and the
//! background tasks its [`Roles`] start.

use std::{
    sync::{Arc, Mutex, atomic::AtomicU8},
    time::Duration,
};

use tokio_util::sync::CancellationToken;

use super::{
    EngineConfig, Inner, NotifyKit, Roles,
    tasks::{dispatch_loop, prune_loop},
};
use crate::{
    BuildError, Channel, ConnectionRegistry, DeliveryConfig, EventBroker, NotificationStore,
    RelayStatus, RoutingPattern, delivery, interest::Interest, relay,
};

#[derive(Default)]
pub struct NotifyKitBuilder {
    broker: Option<Arc<dyn EventBroker>>,
    store: Option<Arc<dyn NotificationStore>>,
    config: EngineConfig,
    channels: Vec<Arc<dyn Channel>>,
    delivery: DeliveryConfig,
    roles: Roles,
}

impl NotifyKitBuilder {
    pub fn broker(mut self, broker: impl EventBroker) -> Self {
        self.broker = Some(Arc::new(broker));
        self
    }

    pub fn storage(mut self, store: impl NotificationStore) -> Self {
        self.store = Some(Arc::new(store));
        self
    }

    /// [`broker`](Self::broker) for an already-shared one, e.g. from a
    /// registry of backends.
    pub fn broker_arc(mut self, broker: Arc<dyn EventBroker>) -> Self {
        self.broker = Some(broker);
        self
    }

    /// [`storage`](Self::storage) for an already-shared one, e.g. from a
    /// registry of backends.
    pub fn storage_arc(mut self, store: Arc<dyn NotificationStore>) -> Self {
        self.store = Some(store);
        self
    }

    pub fn config(mut self, config: EngineConfig) -> Self {
        self.config = config;
        self
    }

    /// Adds an external delivery channel (webhooks, email, push). Needs a
    /// store with delivery queues; see [`crate::channel`].
    pub fn channel(mut self, channel: impl Channel) -> Self {
        self.channels.push(Arc::new(channel));
        self
    }

    /// Tuning for the channel workers.
    pub fn delivery_config(mut self, config: DeliveryConfig) -> Self {
        self.delivery = config;
        self
    }

    /// What this node does (default: everything).
    pub fn roles(mut self, roles: Roles) -> Self {
        self.roles = roles;
        self
    }

    /// Starts what the node's [`Roles`] call for: as a gateway, the broker
    /// subscription and its dispatcher; as a worker, the outbox relay (if the
    /// store has one), the channel workers and retention. Must be called
    /// inside a Tokio runtime.
    pub async fn build(self) -> Result<NotifyKit, BuildError> {
        let broker = self.broker.ok_or(BuildError::MissingBroker)?;
        let store = self.store.ok_or(BuildError::MissingStore)?;
        let roles = self.roles;
        let mut config = self.config;
        config.connection_queue_capacity = config.connection_queue_capacity.max(1);
        config.replay_page_size = config.replay_page_size.max(1);

        let registry = Arc::new(ConnectionRegistry::new(config.connection_queue_capacity));
        let limiter = Arc::new(crate::limits::Limiter::new(&config.limits));
        let shutdown = CancellationToken::new();
        let mut tasks = Vec::new();
        let mut interest = None;
        if roles.gateway {
            // Targeted routing: receive only the keys of local connections.
            let targeted = broker.supports_watch();
            let pattern = if targeted {
                RoutingPattern::Watched
            } else {
                RoutingPattern::All
            };
            let events = broker.subscribe(&pattern).await?;
            tasks.push(tokio::spawn(dispatch_loop(
                events,
                Arc::clone(&registry),
                shutdown.clone(),
            )));
            interest = targeted.then(|| {
                let (interest, task) = Interest::start(
                    Arc::clone(&broker),
                    Duration::from_secs(config.watch_linger_secs),
                    shutdown.clone(),
                );
                tasks.push(task);
                interest
            });
        }

        let channels = Arc::new(delivery::ChannelSet::new(self.channels)?);
        let wake = Arc::new(delivery::Wake::default());
        let deliveries = if channels.is_empty() {
            None
        } else {
            let queue = store.deliveries().ok_or(BuildError::NoDeliveryQueue)?;
            if roles.worker && self.delivery.worker {
                tasks.extend(delivery::start(
                    Arc::clone(&queue),
                    Arc::clone(&channels),
                    self.delivery.clone(),
                    Arc::clone(&wake),
                    shutdown.clone(),
                ));
            }
            Some(queue)
        };

        let outbox = store.outbox();
        let relay_status = Arc::new(AtomicU8::new(0));
        match &outbox {
            None => RelayStatus::Inline.store(&relay_status),
            Some(_) if !roles.worker => RelayStatus::Disabled.store(&relay_status),
            Some(outbox) => {
                RelayStatus::Standby.store(&relay_status);
                tasks.push(tokio::spawn(relay::run(
                    Arc::clone(outbox),
                    Arc::clone(&broker),
                    Arc::clone(&relay_status),
                    shutdown.clone(),
                )));
            }
        }

        if let Some(retention) = config.retention().filter(|_| roles.worker) {
            tasks.push(tokio::spawn(prune_loop(
                Arc::clone(&store),
                Arc::clone(&relay_status),
                retention,
                Duration::from_secs(config.prune_interval_secs.max(1)),
                shutdown.clone(),
            )));
        }

        Ok(NotifyKit {
            inner: Arc::new(Inner {
                config,
                broker,
                store,
                relayed: outbox.is_some(),
                relay_status,
                interest,
                registry,
                limiter,
                durable_order: tokio::sync::Mutex::new(()),
                channels,
                deliveries,
                wake,
                roles,
                shutdown,
                tasks: Mutex::new(tasks),
            }),
        })
    }
}
