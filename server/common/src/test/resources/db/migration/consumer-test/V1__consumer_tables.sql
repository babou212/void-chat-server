-- The consumer tests' own tables. Their Flyway location is this directory alone; the processed_events table comes
-- from the common location that server/common adds.

-- One row per time a test handler applied an event, so a duplicate effect shows as a second row.
CREATE TABLE consumer_effect (
    event_id uuid NOT NULL,
    ping_id bigint NOT NULL
);

-- An entity a consumer keeps a copy of, written with versioned upserts.
CREATE TABLE versioned_entity (
    id uuid PRIMARY KEY,
    name text NOT NULL,
    version bigint NOT NULL
);
