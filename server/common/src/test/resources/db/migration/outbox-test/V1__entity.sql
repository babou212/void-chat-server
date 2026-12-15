-- A service's own table, for the outbox tests: an entity whose version each change bumps. The tests' Flyway location
-- is this directory alone, so the outbox table comes from the common location that server/common adds.
CREATE TABLE entity (
    id uuid PRIMARY KEY,
    version bigint NOT NULL
);
