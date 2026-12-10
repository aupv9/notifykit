//! Embedded usage: no server, no network. One user connects, misses an event
//! while offline, then resumes from their last cursor.
//!
//! cargo run -p notifykit --example embedded

use notifykit::prelude::*;
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let notify = notifykit::memory::builder().build().await?;
    let alice = Recipient::new("company-001", "user-123");

    let order = |id: &str| {
        Notification::builder()
            .tenant("company-001")
            .target(Target::user("user-123"))
            .event_type("ORDER_COMPLETED")
            .durable()
            .idempotency_key(format!("order-{id}-completed"))
            .payload(json!({ "order_id": id }))
            .build()
    };

    // Online: delivered live.
    let mut connection = notify.connect(alice.clone(), None).await?;
    notify.send(order("SO123")?).await?;
    let first = connection.next().await?.ok_or("connection closed")?;
    println!(
        "live:    cursor={:?} {}",
        first.cursor(),
        first.client_json()
    );
    drop(connection);

    // Offline: stored, plus a retried request that is deduplicated.
    let missed = notify.send(order("SO124")?).await?;
    let retried = notify.send(order("SO124")?).await?;
    println!("stored:  {missed:?}");
    println!("retried: {retried:?}");

    // Back online: resume after the last cursor we saw.
    let mut connection = notify.connect(alice, first.cursor()).await?;
    let replayed = connection.next().await?.ok_or("connection closed")?;
    println!(
        "replay:  cursor={:?} {}",
        replayed.cursor(),
        replayed.client_json()
    );

    notify.shutdown().await;
    Ok(())
}
