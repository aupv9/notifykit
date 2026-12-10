//! Tenants' own webhook endpoints, in memory.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, Utc};
use notifykit_core::{
    StorageError, async_trait,
    webhooks::{WebhookEndpoint, WebhookEndpoints},
};
use notifykit_types::TenantId;

use crate::{State, lock};

#[derive(Debug)]
pub(crate) struct MemoryWebhooks {
    pub(crate) state: Arc<Mutex<State>>,
}

#[async_trait]
impl WebhookEndpoints for MemoryWebhooks {
    async fn create(
        &self,
        endpoint: &WebhookEndpoint,
        max_per_tenant: usize,
    ) -> Result<bool, StorageError> {
        let mut state = lock(&self.state);
        let owned = state
            .webhooks
            .keys()
            .filter(|(tenant, _)| tenant == &endpoint.tenant)
            .count();
        if owned >= max_per_tenant {
            return Ok(false);
        }
        state.webhooks.insert(
            (endpoint.tenant.clone(), endpoint.id.clone()),
            endpoint.clone(),
        );
        Ok(true)
    }

    async fn list(&self, tenant: &TenantId) -> Result<Vec<WebhookEndpoint>, StorageError> {
        let state = lock(&self.state);
        let mut endpoints: Vec<_> = state
            .webhooks
            .iter()
            .filter(|((owner, _), _)| owner == tenant)
            .map(|(_, endpoint)| endpoint.clone())
            .collect();
        endpoints.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(endpoints)
    }

    async fn get(
        &self,
        tenant: &TenantId,
        id: &str,
    ) -> Result<Option<WebhookEndpoint>, StorageError> {
        Ok(lock(&self.state)
            .webhooks
            .get(&(tenant.clone(), id.to_owned()))
            .cloned())
    }

    async fn update(
        &self,
        endpoint: &WebhookEndpoint,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let mut state = lock(&self.state);
        match state
            .webhooks
            .get_mut(&(endpoint.tenant.clone(), endpoint.id.clone()))
        {
            Some(stored) if stored.updated_at == expected_updated_at => {
                *stored = endpoint.clone();
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn delete(&self, tenant: &TenantId, id: &str) -> Result<bool, StorageError> {
        Ok(lock(&self.state)
            .webhooks
            .remove(&(tenant.clone(), id.to_owned()))
            .is_some())
    }
}
