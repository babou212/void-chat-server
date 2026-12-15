-- Events each consumer has applied (VOID-007). ProcessedEvents.once inserts the event id in the same transaction as
-- the event's effect, so an event delivered again is not applied again. ProcessedEventsPruner deletes rows after
-- 7 days, the retention of the durable topics.
CREATE TABLE processed_events (
    -- The consuming service: its spring.application.name, which is also its consumer group.
    consumer text NOT NULL,
    -- The record's event-id header.
    event_id uuid NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

-- The pruner deletes by age.
CREATE INDEX processed_events_processed_at ON processed_events (processed_at);
