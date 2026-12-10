//! What an [`EventBroker`] promises.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use futures_util::StreamExt;
use notifykit_core::{
    BrokerError, EventBroker, EventStream, RoutingKey, RoutingPattern, async_trait,
};
use notifykit_types::{
    Channels, Cursor, EmailMessage, NotificationEvent, PushMessage, Target, TenantId, UserId,
};
use serde_json::value::RawValue;

use crate::support::{QUIET, WAIT, event, n, tenant};

/// A broker deployment for the checks: every node it makes reaches the
/// others, as the nodes of one NotifyKit cluster would.
#[async_trait]
pub trait BrokerCluster: Send + Sync + 'static {
    type Broker: EventBroker;

    /// A new node: its own connection to the deployment.
    async fn node(&self) -> Self::Broker;

    /// Cuts every node's connection, as a restart or failover would, and
    /// lets them reconnect. `false` if this fixture can't, which skips the
    /// gap check.
    async fn interrupt(&self) -> bool {
        false
    }
}

async fn publish<B: EventBroker>(broker: &B, event: &Arc<NotificationEvent>) {
    broker
        .publish(&RoutingKey::for_event(event), Arc::clone(event))
        .await
        .unwrap();
}

/// The next item for one of `tenants` (subscriptions may also carry other
/// checks' traffic), within [`WAIT`].
async fn next_for(
    stream: &mut EventStream,
    tenants: &[&TenantId],
) -> Result<Arc<NotificationEvent>, BrokerError> {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let item = tokio::time::timeout_at(deadline, stream.next())
            .await
            .expect("timed out waiting for an event")
            .expect("a subscription stream ends only when the broker shuts down");
        match item {
            Ok(event) if !tenants.contains(&event.tenant()) => continue,
            other => return other,
        }
    }
}

/// The next event, skipping nothing but foreign tenants; a broker error
/// fails the check.
async fn next_event(stream: &mut EventStream, tenants: &[&TenantId]) -> Arc<NotificationEvent> {
    match next_for(stream, tenants).await {
        Ok(event) => event,
        Err(err) => panic!("unexpected broker error: {err}"),
    }
}

/// Asserts nothing for `tenants` arrives for a while.
async fn quiet(stream: &mut EventStream, tenants: &[&TenantId], what: &str) {
    let deadline = tokio::time::Instant::now() + QUIET;
    while let Ok(Some(item)) = tokio::time::timeout_at(deadline, stream.next()).await {
        if let Ok(event) = &item
            && !tenants.contains(&event.tenant())
        {
            continue;
        }
        panic!("{what}, but got {item:?}");
    }
}

/// Events published on one node reach the subscriptions of another that
/// match them, and only those: everything, one tenant (not one sharing its
/// prefix), or one key.
pub async fn delivers_by_pattern_between_nodes<C: BrokerCluster>(cluster: C) {
    let (publisher, subscriber) = (cluster.node().await, cluster.node().await);
    let a = tenant("a");
    let prefixed = TenantId::new(format!("{a}b"));
    let alice = RoutingKey::user(a.clone(), UserId::new("alice"));
    let mut all = subscriber.subscribe(&RoutingPattern::All).await.unwrap();
    let mut only_a = subscriber
        .subscribe(&RoutingPattern::Tenant(a.clone()))
        .await
        .unwrap();
    let mut only_alice = subscriber
        .subscribe(&RoutingPattern::Key(alice))
        .await
        .unwrap();

    let events = [
        Arc::new(event(&prefixed, Target::broadcast(), 1)),
        Arc::new(event(&a, Target::user("alice"), 2)),
        Arc::new(event(&a, Target::broadcast(), 3)),
        Arc::new(event(&a, Target::user("bob"), 4)),
    ];
    for e in &events {
        publish(&publisher, e).await;
    }
    let ours = [&a, &prefixed];
    let mut everything = Vec::new();
    for _ in 0..4 {
        everything.push(n(&next_event(&mut all, &ours).await));
    }
    let in_a: Vec<_> = everything.iter().copied().filter(|&n| n > 1).collect();
    assert_eq!(in_a, [2, 3, 4], "All: tenant a in publish order");
    assert!(everything.contains(&1), "All: the other tenant too");

    let mut tenant_a = Vec::new();
    for _ in 0..3 {
        tenant_a.push(n(&next_event(&mut only_a, &ours).await));
    }
    assert_eq!(
        tenant_a,
        [2, 3, 4],
        "Tenant(a): its user and tenant keys, in order"
    );
    quiet(
        &mut only_a,
        &ours,
        "Tenant(a) must not match a tenant sharing its prefix",
    )
    .await;

    assert_eq!(n(&next_event(&mut only_alice, &ours).await), 2);
    quiet(
        &mut only_alice,
        &ours,
        "Key(alice) receives alice's key only, not the tenant's",
    )
    .await;
}

/// One node's events of a tenant arrive in the order it published them,
/// across that tenant's keys, batches included: connections drop a durable
/// event that arrives below their position.
pub async fn keeps_each_tenants_order<C: BrokerCluster>(cluster: C) {
    let (publisher, subscriber) = (cluster.node().await, cluster.node().await);
    let (a, b) = (tenant("a"), tenant("b"));
    let mut all = subscriber.subscribe(&RoutingPattern::All).await.unwrap();
    let mut only_a = subscriber
        .subscribe(&RoutingPattern::Tenant(a.clone()))
        .await
        .unwrap();
    let target = |i: u64| match i % 3 {
        0 => Target::broadcast(),
        1 => Target::user("alice"),
        _ => Target::user(format!("user-{i}")),
    };
    let batch: Vec<_> = (0..120)
        .map(|i| {
            let t = if i % 2 == 0 { &a } else { &b };
            Arc::new(event(t, target(i), i))
        })
        .collect();
    publisher.publish_batch(&batch).await.unwrap();
    for i in 120..140 {
        publish(&publisher, &Arc::new(event(&a, target(i), i))).await;
    }

    let expected_a: Vec<u64> = (0..140).filter(|i| *i >= 120 || i % 2 == 0).collect();
    let expected_b: Vec<u64> = (0..120).filter(|i| i % 2 == 1).collect();
    let mut got = Vec::new();
    for _ in 0..expected_a.len() {
        got.push(n(&next_event(&mut only_a, &[&a]).await));
    }
    assert_eq!(got, expected_a, "Tenant(a): publish order");
    let (mut got_a, mut got_b) = (Vec::new(), Vec::new());
    for _ in 0..expected_a.len() + expected_b.len() {
        let event = next_event(&mut all, &[&a, &b]).await;
        if *event.tenant() == a {
            got_a.push(n(&event));
        } else {
            got_b.push(n(&event));
        }
    }
    assert_eq!(got_a, expected_a, "All: tenant a in publish order");
    assert_eq!(got_b, expected_b, "All: tenant b in publish order");
}

/// Everything a notification carries to clients survives the trip, with
/// its cursor and trace context.
pub async fn events_arrive_intact<C: BrokerCluster>(cluster: C) {
    let (publisher, subscriber) = (cluster.node().await, cluster.node().await);
    let t = tenant("intact");
    let mut stream = subscriber
        .subscribe(&RoutingPattern::Tenant(t.clone()))
        .await
        .unwrap();
    let payload =
        r#"{"text":"Đơn hàng đã giao ✓","nested":{"list":[1,2.5,null,true]},"quote":"\"x\""}"#;
    let durable = NotificationEvent::new(
        notifykit_types::NotificationId::new(),
        t.clone(),
        Target::users(["alice", "bob"]),
        notifykit_types::EventType::new("ORDER_COMPLETED"),
        crate::support::now(),
        RawValue::from_string(payload.into()).unwrap(),
    )
    .with_cursor(Cursor::new(4_242))
    .with_trace_context(Some(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
    ))
    .with_channels(Some(Arc::new(Channels {
        push: Some(PushMessage::new("Delivered", "SO123").data("order", "SO123")),
        email: Some(EmailMessage {
            to: vec!["alice@example.com".into()],
            subject: "Delivered".into(),
            text: Some("SO123".into()),
            html: Some("<p>SO123</p>".into()),
            reply_to: None,
        }),
    })));
    let durable = Arc::new(durable);
    let ephemeral = Arc::new(event(&t, Target::user("carol"), 7));
    publish(&publisher, &durable).await;
    publish(&publisher, &ephemeral).await;

    for sent in [&durable, &ephemeral] {
        let got = next_event(&mut stream, &[&t]).await;
        assert_eq!(got.id(), sent.id());
        assert_eq!(got.cursor(), sent.cursor());
        assert_eq!(got.tenant(), sent.tenant());
        assert_eq!(got.target(), sent.target());
        assert_eq!(got.event_type(), sent.event_type());
        assert_eq!(got.created_at(), sent.created_at());
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(got.payload().get()).unwrap(),
            serde_json::from_str::<serde_json::Value>(sent.payload().get()).unwrap()
        );
        assert_eq!(got.trace_context(), sent.trace_context());
        // `channels` (email addresses among them) is the store's: brokers
        // may carry it or not, and the shared wire format doesn't.
        assert_eq!(
            got.client_json(),
            sent.client_json(),
            "what clients receive"
        );
    }
}

/// With [`EventBroker::supports_watch`]: once `watch` returns, the watched
/// keys' events arrive, and unwatched keys' don't.
pub async fn watch_delivers_only_watched_keys<C: BrokerCluster>(cluster: C) {
    let (publisher, subscriber) = (cluster.node().await, cluster.node().await);
    if !subscriber.supports_watch() {
        return;
    }
    let t = tenant("watch");
    let alice = RoutingKey::user(t.clone(), UserId::new("alice"));
    let mut stream = subscriber
        .subscribe(&RoutingPattern::Watched)
        .await
        .unwrap();
    publish(&publisher, &Arc::new(event(&t, Target::user("alice"), 1))).await;
    quiet(&mut stream, &[&t], "nothing is watched yet").await;

    subscriber
        .watch(std::slice::from_ref(&alice))
        .await
        .unwrap();
    publish(&publisher, &Arc::new(event(&t, Target::user("bob"), 2))).await;
    publish(&publisher, &Arc::new(event(&t, Target::broadcast(), 3))).await;
    publish(&publisher, &Arc::new(event(&t, Target::user("alice"), 4))).await;
    assert_eq!(
        n(&next_event(&mut stream, &[&t]).await),
        4,
        "alice's key only: not bob's, not the tenant's"
    );

    subscriber
        .watch(&[RoutingKey::tenant(t.clone())])
        .await
        .unwrap();
    publish(&publisher, &Arc::new(event(&t, Target::broadcast(), 5))).await;
    assert_eq!(n(&next_event(&mut stream, &[&t]).await), 5);
    quiet(&mut stream, &[&t], "nothing else").await;
    // Best effort, so only that it doesn't fail.
    subscriber
        .unwatch(std::slice::from_ref(&alice))
        .await
        .unwrap();
}

/// After a connection loss, a subscription keeps working, and if any event
/// published meanwhile is missing, it said so with a gap error
/// ([`BrokerError::is_gap`]), which makes the engine re-read the store.
pub async fn reports_a_gap_when_events_may_be_lost<C: BrokerCluster>(cluster: C) {
    let (publisher, subscriber) = (cluster.node().await, cluster.node().await);
    let t = tenant("gap");
    let mut stream = subscriber
        .subscribe(&RoutingPattern::Tenant(t.clone()))
        .await
        .unwrap();
    publish(&publisher, &Arc::new(event(&t, Target::broadcast(), 0))).await;
    assert_eq!(n(&next_event(&mut stream, &[&t]).await), 0);
    if !cluster.interrupt().await {
        return;
    }

    // Published while the nodes reconnect: some may be lost.
    for i in 1..=5 {
        let e = Arc::new(event(&t, Target::broadcast(), i));
        let deadline = tokio::time::Instant::now() + WAIT;
        while publisher
            .publish(&RoutingKey::for_event(&e), Arc::clone(&e))
            .await
            .is_err()
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the broker never came back"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    // Then probes until one arrives: the subscription works again.
    let mut received = Vec::new();
    let mut gaps = 0;
    let deadline = tokio::time::Instant::now() + WAIT;
    let mut probe = 100;
    'probing: loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the subscription never recovered: got {received:?}, {gaps} gap(s)"
        );
        let e = Arc::new(event(&t, Target::broadcast(), probe));
        let _ = publisher
            .publish(&RoutingKey::for_event(&e), Arc::clone(&e))
            .await;
        probe += 1;
        let wait = tokio::time::Instant::now() + Duration::from_millis(300);
        while let Ok(Some(item)) = tokio::time::timeout_at(wait, stream.next()).await {
            match item {
                Ok(event) if *event.tenant() != t => {}
                Ok(event) if n(&event) >= 100 => break 'probing,
                Ok(event) => received.push(n(&event)),
                Err(err) if err.is_gap() => gaps += 1,
                Err(err) => panic!("unexpected broker error: {err}"),
            }
        }
    }
    let mut ordered = received.clone();
    ordered.sort_unstable();
    assert_eq!(received, ordered, "what arrived came in order");
    let missing: BTreeSet<u64> = (1..=5).filter(|i| !received.contains(i)).collect();
    assert!(
        missing.is_empty() || gaps > 0,
        "events {missing:?} were lost without a gap report"
    );
}
