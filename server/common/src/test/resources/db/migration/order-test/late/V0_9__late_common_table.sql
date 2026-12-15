-- A common migration that a later server/common brings to a database which already has the service's V1, for
-- MigrationOrderTest.
CREATE TABLE late_common_table (
    id bigint PRIMARY KEY
);
