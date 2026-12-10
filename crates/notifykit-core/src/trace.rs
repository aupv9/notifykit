//! Carrying a trace across nodes (feature `otel`).
//!
//! The span that accepts a notification is recorded on the event as a W3C
//! `traceparent`. It survives Redis and PostgreSQL, so the relay links its
//! publish span to it, and every node that delivers the event starts its
//! dispatch span as a child of it. One trace then shows the whole path,
//! wherever each step ran: API → store → relay → broker → delivery.
//! Without the feature these functions do nothing.

use tracing::Span;

/// `traceparent` of the current span, if it is being traced.
pub fn current() -> Option<String> {
    imp::current()
}

/// Makes `span` a child of the trace in `traceparent`; ignores malformed input.
pub fn continue_from(span: &Span, traceparent: &str) {
    imp::continue_from(span, traceparent);
}

/// Links `span` to the trace in `traceparent`; ignores malformed input.
pub fn link(span: &Span, traceparent: &str) {
    imp::link(span, traceparent);
}

#[cfg(feature = "otel")]
mod imp {
    use opentelemetry::{
        Context,
        trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState},
    };
    use tracing::Span;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    pub fn current() -> Option<String> {
        let context = Span::current().context();
        let span = context.span();
        let span_context = span.span_context();
        span_context.is_valid().then(|| format(span_context))
    }

    pub fn continue_from(span: &Span, traceparent: &str) {
        if let Some(parent) = parse(traceparent) {
            let _ = span.set_parent(Context::new().with_remote_span_context(parent));
        }
    }

    pub fn link(span: &Span, traceparent: &str) {
        if let Some(linked) = parse(traceparent) {
            span.add_link(linked);
        }
    }

    pub(super) fn format(context: &SpanContext) -> String {
        format!(
            "00-{}-{}-{:02x}",
            context.trace_id(),
            context.span_id(),
            context.trace_flags().to_u8()
        )
    }

    /// W3C Trace Context, version 00.
    pub(super) fn parse(traceparent: &str) -> Option<SpanContext> {
        let mut parts = traceparent.trim().split('-');
        let (version, trace_id, span_id, flags) =
            (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
        if version != "00"
            || parts.next().is_some()
            || trace_id.len() != 32
            || span_id.len() != 16
            || flags.len() != 2
        {
            return None;
        }
        let context = SpanContext::new(
            TraceId::from_hex(trace_id).ok()?,
            SpanId::from_hex(span_id).ok()?,
            TraceFlags::new(u8::from_str_radix(flags, 16).ok()?),
            true,
            TraceState::default(),
        );
        context.is_valid().then_some(context)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn traceparent_round_trips_and_rejects_garbage() {
            let raw = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
            let context = parse(raw).unwrap();
            assert!(context.is_sampled() && context.is_remote());
            assert_eq!(format(&context), raw);
            for bad in [
                "",
                "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-x",
                "00-zzzz2f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            ] {
                assert!(parse(bad).is_none(), "{bad}");
            }
        }
    }
}

#[cfg(not(feature = "otel"))]
mod imp {
    use tracing::Span;

    pub fn current() -> Option<String> {
        None
    }

    pub fn continue_from(_span: &Span, _traceparent: &str) {}

    pub fn link(_span: &Span, _traceparent: &str) {}
}
