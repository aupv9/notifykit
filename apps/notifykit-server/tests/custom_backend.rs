//! A store registered by the application, not shipped with NotifyKit: the
//! server selects it by name, gives it its own config section, and serves
//! the whole API on it.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use chrono::{DateTime, Utc};
use notifykit::{
    Cursor, DeliveryQueue, InboxItem, InboxQuery, NotificationEvent, NotificationId,
    NotificationStore, Outbox, PersistOutcome, Recipient, StorageError, TenantId, async_trait,
    memory::MemoryStore, webhooks::WebhookEndpoints,
};
use notifykit_server::{
    Backends, BoxError, Config, Scope, Server,
    figment::{
        Figment,
        providers::{Format, Serialized, Toml},
    },
};
use serde::Deserialize;
use serde_json::{Value, json};

/// `[counting]`.
#[derive(Default, Deserialize)]
#[serde(default)]
struct CountingSection {
    label: String,
    max_events: usize,
}

/// The in-memory store, counting what it persists.
struct Counting {
    inner: MemoryStore,
    persisted: Arc<AtomicUsize>,
}

#[async_trait]
impl NotificationStore for Counting {
    async fn persist(
        &self,
        event: NotificationEvent,
        idempotency_key: Option<&str>,
    ) -> Result<PersistOutcome, StorageError> {
        self.persisted.fetch_add(1, Ordering::SeqCst);
        self.inner.persist(event, idempotency_key).await
    }

    async fn replay(
        &self,
        recipient: &Recipient,
        after: Option<Cursor>,
        limit: usize,
    ) -> Result<Vec<Arc<NotificationEvent>>, StorageError> {
        self.inner.replay(recipient, after, limit).await
    }

    async fn head(&self, tenant: &TenantId) -> Result<Cursor, StorageError> {
        self.inner.head(tenant).await
    }

    async fn inbox(
        &self,
        recipient: &Recipient,
        query: &InboxQuery,
    ) -> Result<Vec<InboxItem>, StorageError> {
        self.inner.inbox(recipient, query).await
    }

    async fn unread_count(&self, recipient: &Recipient) -> Result<u64, StorageError> {
        self.inner.unread_count(recipient).await
    }

    async fn mark_read(
        &self,
        recipient: &Recipient,
        id: NotificationId,
    ) -> Result<bool, StorageError> {
        self.inner.mark_read(recipient, id).await
    }

    async fn mark_all_read(
        &self,
        recipient: &Recipient,
        through: Option<Cursor>,
    ) -> Result<Cursor, StorageError> {
        self.inner.mark_all_read(recipient, through).await
    }

    async fn prune(&self, created_before: DateTime<Utc>) -> Result<u64, StorageError> {
        self.inner.prune(created_before).await
    }

    fn outbox(&self) -> Option<Arc<dyn Outbox>> {
        self.inner.outbox()
    }

    fn deliveries(&self) -> Option<Arc<dyn DeliveryQueue>> {
        self.inner.deliveries()
    }

    fn webhook_endpoints(&self) -> Option<Arc<dyn WebhookEndpoints>> {
        self.inner.webhook_endpoints()
    }
}

fn figment(toml: &str) -> Figment {
    Figment::from(Serialized::defaults(Config::default())).merge(Toml::string(toml))
}

const CONFIG: &str = r#"
listen = "127.0.0.1:0"
store = "counting"

[counting]
label = "from-toml"
max_events = 100

[grpc]
enabled = false

[metrics]
enabled = false
"#;

#[tokio::test]
async fn a_registered_store_is_selected_by_name_and_serves_the_api() {
    let persisted = Arc::new(AtomicUsize::new(0));
    let label = Arc::new(Mutex::new(None));
    let backends = Backends::builtin().store("counting", Scope::Node, {
        let (persisted, label) = (Arc::clone(&persisted), Arc::clone(&label));
        move |ctx| {
            let (persisted, label) = (Arc::clone(&persisted), Arc::clone(&label));
            async move {
                let section: CountingSection = ctx.section()?;
                *label.lock().unwrap() = Some((ctx.name().to_owned(), section.label));
                Ok::<_, BoxError>(Counting {
                    inner: MemoryStore::new(section.max_events),
                    persisted,
                })
            }
        }
    });
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = Server::start(figment(CONFIG), &backends, async {
        let _ = stopped.await;
    })
    .await
    .unwrap();
    assert_eq!(
        *label.lock().unwrap(),
        Some(("counting".to_owned(), "from-toml".to_owned())),
        "the factory read its own section"
    );
    assert_eq!(server.grpc_addr(), None);

    let base = format!("http://{}", server.local_addr());
    let http = reqwest::Client::new();
    let published: Value = http
        .post(format!("{base}/v1/notifications"))
        .json(&json!({
            "tenant_id": "acme",
            "target": { "type": "user", "id": "alice" },
            "event_type": "ORDER_COMPLETED",
            "delivery_mode": "durable",
            "payload": { "order": "SO123" },
        }))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        persisted.load(Ordering::SeqCst),
        1,
        "through the custom store"
    );

    let inbox: Value = http
        .get(format!("{base}/v1/inbox"))
        .header("x-notifykit-tenant", "acme")
        .header("x-notifykit-user", "alice")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let items = inbox["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{inbox}");
    assert_eq!(items[0]["id"], published["id"]);
    assert_eq!(items[0]["payload"], json!({ "order": "SO123" }));

    stop.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), server.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(
        http.get(format!("{base}/healthz")).send().await.is_err(),
        "stopped listening"
    );
}

#[tokio::test]
async fn an_unregistered_name_is_refused_with_what_is_available() {
    let err = Server::start(
        figment("listen = \"127.0.0.1:0\"\nstore = \"mysql\"\n"),
        &Backends::builtin(),
        std::future::pending(),
    )
    .await
    .err()
    .unwrap();
    assert_eq!(
        err.to_string(),
        "store = \"mysql\" is not available in this build; available: memory, postgres"
    );
}

#[tokio::test]
async fn split_roles_need_shared_backends() {
    let backends = Backends::builtin().store("counting", Scope::Node, |_| async {
        Ok::<_, BoxError>(MemoryStore::new(10))
    });
    let err = Server::start(
        figment("listen = \"127.0.0.1:0\"\nrole = \"gateway\"\nstore = \"counting\"\n"),
        &backends,
        std::future::pending(),
    )
    .await
    .err()
    .unwrap()
    .to_string();
    assert!(
        err.contains("needs a shared store, and store = \"counting\""),
        "{err}"
    );
}
