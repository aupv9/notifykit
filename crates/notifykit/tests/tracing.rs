//! One trace from the caller's span to delivery. One test: the tracing
//! subscriber is process-global.

use std::time::Duration;

use notifykit::prelude::*;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use serde_json::json;
use tokio::time::timeout;
use tracing::Instrument;
use tracing_subscriber::layer::SubscriberExt;

fn attribute(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_notification_is_one_trace_from_the_callers_span_to_delivery() {
    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("test")));
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let notify = notifykit::memory::builder().build().await.unwrap();
    let mut alice = notify
        .connect(Recipient::new("t", "alice"), None)
        .await
        .unwrap();

    let checkout = tracing::info_span!("checkout");
    let notification = Notification::builder()
        .tenant("t")
        .target(Target::user("alice"))
        .event_type("ORDER_COMPLETED")
        .durable()
        .payload(json!({}))
        .build()
        .unwrap();
    let receipt = notify
        .send(notification)
        .instrument(checkout.clone())
        .await
        .unwrap();
    drop(checkout);
    let delivered = timeout(Duration::from_secs(2), alice.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        delivered.trace_context().is_some(),
        "the event carries its trace"
    );

    // The dispatch span closes on the dispatcher task; give it a moment.
    tokio::time::sleep(Duration::from_millis(100)).await;
    provider.force_flush().unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let find = |name: &str, operation: Option<&str>| -> &SpanData {
        spans
            .iter()
            .find(|span| {
                span.name == name
                    && operation
                        .is_none_or(|op| attribute(span, "operation").as_deref() == Some(op))
            })
            .unwrap_or_else(|| {
                let names: Vec<_> = spans.iter().map(|s| &s.name).collect();
                panic!("no {name} span in {names:?}")
            })
    };
    let checkout = find("checkout", None);
    let send = find("notifykit.send", None);
    // `connect` read the store too, in a trace of its own; we want the write.
    let persist = find("notifykit.store", Some("persist"));
    let dispatch = find("notifykit.dispatch", None);

    let trace = checkout.span_context.trace_id();
    for span in [send, persist, dispatch] {
        assert_eq!(
            span.span_context.trace_id(),
            trace,
            "{} is in the caller's trace",
            span.name
        );
    }
    assert_eq!(send.parent_span_id, checkout.span_context.span_id());
    assert_eq!(persist.parent_span_id, send.span_context.span_id());
    // Ran on another task, after the broker: parented through the event.
    assert_eq!(dispatch.parent_span_id, send.span_context.span_id());
    assert!(dispatch.parent_span_is_remote);

    assert_eq!(
        attribute(send, "notification.id"),
        Some(receipt.id.to_string())
    );
    assert_eq!(attribute(send, "tenant"), Some("t".into()));
    assert!(
        spans.iter().all(|span| span
            .attributes
            .iter()
            .all(|kv| kv.value.to_string() != "alice")),
        "user ids never reach traces"
    );
}
