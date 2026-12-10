//! In-process [`EventBroker`] backed by a Tokio broadcast channel.
//!
//! Every subscriber sees every published event that matches its pattern.
//! Only suitable when a single process both accepts and delivers
//! notifications; use a distributed broker for multiple nodes.

use std::sync::Arc;

use notifykit_core::{
    BrokerError, EventBroker, EventStream, RoutingKey, RoutingPattern, async_trait,
};
use notifykit_types::NotificationEvent;
use tokio::sync::broadcast;

/// Cheap to clone; clones share the same channel.
#[derive(Clone, Debug)]
pub struct MemoryBroker {
    tx: broadcast::Sender<(RoutingKey, Arc<NotificationEvent>)>,
}

impl MemoryBroker {
    /// `capacity` is how many events a subscriber may fall behind before it
    /// starts missing events (reported as [`BrokerError::Lagged`]).
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity.max(1));
        Self { tx }
    }
}

impl Default for MemoryBroker {
    fn default() -> Self {
        Self::new(16_384)
    }
}

#[async_trait]
impl EventBroker for MemoryBroker {
    async fn publish(
        &self,
        key: &RoutingKey,
        event: Arc<NotificationEvent>,
    ) -> Result<(), BrokerError> {
        // An error only means there are no subscribers right now, which is
        // not a failure: nobody is listening for live events.
        let _ = self.tx.send((key.clone(), event));
        Ok(())
    }

    async fn subscribe(&self, pattern: &RoutingPattern) -> Result<EventStream, BrokerError> {
        let state = (self.tx.subscribe(), pattern.clone());
        Ok(Box::pin(futures_util::stream::unfold(
            state,
            |(mut rx, pattern)| async move {
                loop {
                    match rx.recv().await {
                        Ok((key, event)) if pattern.matches(&key) => {
                            return Some((Ok(event), (rx, pattern)));
                        }
                        Ok(_) => continue,
                        Err(broadcast::error::RecvError::Lagged(skipped)) => {
                            return Some((Err(BrokerError::Lagged { skipped }), (rx, pattern)));
                        }
                        Err(broadcast::error::RecvError::Closed) => return None,
                    }
                }
            },
        )))
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use futures_util::StreamExt;
    use notifykit_types::{EventType, NotificationId, Target, TenantId};
    use serde_json::value::RawValue;

    use super::*;

    fn event(tenant: &str) -> Arc<NotificationEvent> {
        Arc::new(NotificationEvent::new(
            NotificationId::new(),
            TenantId::new(tenant),
            Target::broadcast(),
            EventType::new("TEST"),
            Utc::now(),
            RawValue::NULL.to_owned(),
        ))
    }

    #[tokio::test]
    async fn reports_lag_instead_of_failing_silently() {
        let broker = MemoryBroker::new(1);
        let mut sub = broker.subscribe(&RoutingPattern::All).await.unwrap();
        for _ in 0..3 {
            let e = event("a");
            broker
                .publish(&RoutingKey::tenant(e.tenant().clone()), e)
                .await
                .unwrap();
        }
        assert!(matches!(
            sub.next().await,
            Some(Err(BrokerError::Lagged { skipped: 2 }))
        ));
        assert!(sub.next().await.unwrap().is_ok());
    }
}
