-- The transactional outbox (VOID-006). A service inserts a row in the same transaction as the change the event
-- describes; OutboxRelay publishes it to Kafka after the commit and then deletes it. Versions 0.x belong to
-- server/common; a service's own migrations start at V1.
CREATE TABLE outbox (
    -- Publishing order. A lower id can commit after a higher one, so the relay deletes by id, never by range.
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- Sent as the event-id header; consumers drop an event id they have already applied.
    event_id uuid NOT NULL DEFAULT uuidv7(),
    topic text NOT NULL,
    key bytea,
    payload bytea NOT NULL,
    -- Start of the appending transaction; sent as the occurred-at header.
    created_at timestamptz NOT NULL DEFAULT now()
);
