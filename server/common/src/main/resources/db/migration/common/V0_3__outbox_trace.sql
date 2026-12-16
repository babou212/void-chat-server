-- The trace of the change an outbox row describes (VOID-011): the W3C traceparent of the span that appended it, null
-- when it was appended outside any trace. The relay publishes the row in a span that continues this trace, and the
-- record carries that span's traceparent header, so the consumers' spans join the same trace.
ALTER TABLE outbox ADD COLUMN trace_parent text NULL;
