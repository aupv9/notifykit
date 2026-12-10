//! Tenants' own webhook endpoints (migration `0005_webhook_endpoints.sql`).

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use notifykit_core::{
    StorageError, async_trait,
    webhooks::{WebhookEndpoint, WebhookEndpoints},
};
use notifykit_types::TenantId;
use sqlx::AssertSqlSafe;

use crate::{Inner, backend};

pub(crate) struct PgWebhooks {
    inner: Arc<Inner>,
}

impl PgWebhooks {
    pub fn new(inner: Arc<Inner>) -> Self {
        Self { inner }
    }

    async fn bounded<T>(
        &self,
        query: impl Future<Output = Result<T, sqlx::Error>>,
    ) -> Result<T, StorageError> {
        let limit = self.inner.config.statement_timeout + Duration::from_secs(1);
        match tokio::time::timeout(limit, query).await {
            Ok(result) => result.map_err(backend),
            Err(elapsed) => Err(backend(elapsed)),
        }
    }
}

#[derive(sqlx::FromRow)]
struct Row {
    tenant_id: String,
    id: String,
    url: String,
    description: String,
    event_types: Vec<String>,
    enabled: bool,
    secret: String,
    previous_secret: Option<String>,
    previous_secret_expires_at: Option<DateTime<Utc>>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl From<Row> for WebhookEndpoint {
    fn from(row: Row) -> Self {
        Self {
            id: row.id,
            tenant: TenantId::new(row.tenant_id),
            url: row.url,
            description: row.description,
            event_types: row.event_types,
            enabled: row.enabled,
            secret: row.secret,
            previous_secret: row.previous_secret,
            previous_secret_expires_at: row.previous_secret_expires_at,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
    }
}

#[async_trait]
impl WebhookEndpoints for PgWebhooks {
    async fn create(
        &self,
        endpoint: &WebhookEndpoint,
        max_per_tenant: usize,
    ) -> Result<bool, StorageError> {
        let sql = &self.inner.sql;
        let max = i64::try_from(max_per_tenant).map_err(backend)?;
        self.bounded(async {
            let mut tx = self.inner.pool.begin().await?;
            // Serializes creations per tenant, so the limit holds under
            // concurrent requests.
            sqlx::query(sql.lock_webhooks)
                .bind(format!(
                    "{}.webhooks:{}",
                    self.inner.config.schema, endpoint.tenant
                ))
                .execute(&mut *tx)
                .await?;
            let owned: i64 = sqlx::query_scalar(AssertSqlSafe(sql.count_webhooks.as_str()))
                .bind(endpoint.tenant.as_str())
                .fetch_one(&mut *tx)
                .await?;
            if owned >= max {
                return Ok(false);
            }
            sqlx::query(AssertSqlSafe(sql.insert_webhook.as_str()))
                .bind(endpoint.tenant.as_str())
                .bind(&endpoint.id)
                .bind(&endpoint.url)
                .bind(&endpoint.description)
                .bind(&endpoint.event_types)
                .bind(endpoint.enabled)
                .bind(&endpoint.secret)
                .bind(&endpoint.previous_secret)
                .bind(endpoint.previous_secret_expires_at)
                .bind(endpoint.created_at)
                .bind(endpoint.updated_at)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(true)
        })
        .await
    }

    async fn list(&self, tenant: &TenantId) -> Result<Vec<WebhookEndpoint>, StorageError> {
        let rows: Vec<Row> = self
            .bounded(
                sqlx::query_as(AssertSqlSafe(self.inner.sql.list_webhooks.as_str()))
                    .bind(tenant.as_str())
                    .fetch_all(&self.inner.pool),
            )
            .await?;
        Ok(rows.into_iter().map(Into::into).collect())
    }

    async fn get(
        &self,
        tenant: &TenantId,
        id: &str,
    ) -> Result<Option<WebhookEndpoint>, StorageError> {
        let row: Option<Row> = self
            .bounded(
                sqlx::query_as(AssertSqlSafe(self.inner.sql.get_webhook.as_str()))
                    .bind(tenant.as_str())
                    .bind(id)
                    .fetch_optional(&self.inner.pool),
            )
            .await?;
        Ok(row.map(Into::into))
    }

    async fn update(
        &self,
        endpoint: &WebhookEndpoint,
        expected_updated_at: DateTime<Utc>,
    ) -> Result<bool, StorageError> {
        let result = self
            .bounded(
                sqlx::query(AssertSqlSafe(self.inner.sql.update_webhook.as_str()))
                    .bind(endpoint.tenant.as_str())
                    .bind(&endpoint.id)
                    .bind(&endpoint.url)
                    .bind(&endpoint.description)
                    .bind(&endpoint.event_types)
                    .bind(endpoint.enabled)
                    .bind(&endpoint.secret)
                    .bind(&endpoint.previous_secret)
                    .bind(endpoint.previous_secret_expires_at)
                    .bind(endpoint.updated_at)
                    .bind(expected_updated_at)
                    .execute(&self.inner.pool),
            )
            .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn delete(&self, tenant: &TenantId, id: &str) -> Result<bool, StorageError> {
        let result = self
            .bounded(
                sqlx::query(AssertSqlSafe(self.inner.sql.delete_webhook.as_str()))
                    .bind(tenant.as_str())
                    .bind(id)
                    .execute(&self.inner.pool),
            )
            .await?;
        Ok(result.rows_affected() == 1)
    }
}
