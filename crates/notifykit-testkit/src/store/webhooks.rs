//! Tenants' webhook endpoints, when a store keeps them.

use std::sync::Arc;

use notifykit_core::{NotificationStore, webhooks::WebhookEndpoint};
use notifykit_types::TenantId;

use crate::support::{now, tenant};

fn endpoint(tenant: &TenantId, id: &str) -> WebhookEndpoint {
    let at = now();
    WebhookEndpoint {
        id: id.into(),
        tenant: tenant.clone(),
        url: format!("https://hooks.example.com/{id}"),
        description: String::new(),
        event_types: vec!["ORDER_*".into()],
        enabled: true,
        secret: "whsec_a2l0".into(),
        previous_secret: None,
        previous_secret_expires_at: None,
        created_at: at,
        updated_at: at,
    }
}

/// Endpoints are scoped to their tenant, capped atomically, and updated
/// optimistically.
pub async fn webhook_endpoints_stay_in_their_tenant_and_limit<S: NotificationStore>(store: S) {
    let Some(endpoints) = store.webhook_endpoints() else {
        return;
    };
    let (t, other) = (tenant("hooks"), tenant("other"));
    let creates: Vec<_> = (0..6)
        .map(|i| {
            let (endpoints, t) = (Arc::clone(&endpoints), t.clone());
            tokio::spawn(async move {
                endpoints
                    .create(&endpoint(&t, &format!("wh_kit{i}")), 3)
                    .await
                    .unwrap()
            })
        })
        .collect();
    let mut created = 0;
    for create in creates {
        created += usize::from(create.await.unwrap());
    }
    assert_eq!(created, 3, "the limit holds under concurrent creates");
    let listed = endpoints.list(&t).await.unwrap();
    assert_eq!(listed.len(), 3);
    assert!(endpoints.list(&other).await.unwrap().is_empty());
    let id = listed[0].id.clone();
    assert!(
        endpoints.get(&other, &id).await.unwrap().is_none(),
        "another tenant can't read it"
    );
    assert!(
        !endpoints.delete(&other, &id).await.unwrap(),
        "or delete it"
    );

    let current = endpoints.get(&t, &id).await.unwrap().unwrap();
    let mut changed = current.clone();
    changed.url = "https://hooks.example.com/changed".into();
    changed.enabled = false;
    changed.updated_at = current.updated_at + chrono::Duration::milliseconds(5);
    assert!(
        endpoints
            .update(&changed, current.updated_at)
            .await
            .unwrap()
    );
    let mut stale = current.clone();
    stale.url = "https://hooks.example.com/stale".into();
    stale.updated_at = current.updated_at + chrono::Duration::milliseconds(9);
    assert!(
        !endpoints.update(&stale, current.updated_at).await.unwrap(),
        "an update from a stale read is refused"
    );
    let stored = endpoints.get(&t, &id).await.unwrap().unwrap();
    assert_eq!(stored.url, "https://hooks.example.com/changed");
    assert!(!stored.enabled);
    assert_eq!(stored.secret, current.secret);
    assert_eq!(stored.event_types, ["ORDER_*"]);

    assert!(endpoints.delete(&t, &id).await.unwrap());
    assert!(!endpoints.delete(&t, &id).await.unwrap());
    assert!(
        endpoints
            .create(&endpoint(&t, "wh_again"), 3)
            .await
            .unwrap(),
        "a deleted endpoint frees its place"
    );
}
