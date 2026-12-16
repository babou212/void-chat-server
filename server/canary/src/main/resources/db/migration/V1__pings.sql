-- Pings posted through the canary's REST API (VOID-012).
CREATE TABLE pings (
    -- Snowflake id: its top 41 bits are the milliseconds since 2026-01-01T00:00:00Z when the ping was posted.
    id bigint PRIMARY KEY,
    user_id bigint NOT NULL,
    text text NOT NULL,
    -- The time in the id, computed on read (a Postgres 18 virtual column), so it cannot disagree with the id.
    -- Virtual columns allow only immutable built-in functions, which rules out timestamptz + interval (stable).
    -- to_timestamp(double precision) rounds to the microsecond; for every id the error is under half a
    -- microsecond, so the result is the id's millisecond exactly (PingStorageTest checks ids across the whole range).
    created_at timestamptz GENERATED ALWAYS AS (to_timestamp(((id >> 22) + 1767225600000) / 1000.0)) VIRTUAL
);
