-- W3C traceparent of the span that accepted each notification, so the relay
-- and the nodes that deliver it continue the same trace.
ALTER TABLE notifications ADD COLUMN trace_context text;
