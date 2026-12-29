-- Freshness targets of tables (grammar/ddl.md, ALTER TABLE ... SET
-- FRESHNESS). A table with a target is expected to get a commit at least
-- once per target_seconds; it is late once its last commit (or, before its
-- first commit, the moment the target was set) is older than that.
--
-- One row per table object: a rename keeps it, a DROP hides it with the
-- table and UNDROP brings it back, CREATE OR REPLACE makes a new table with
-- none. A gateway claims rows whose next_check_at has come, reads the
-- table's current snapshot and records it; the row that turns late in that
-- statement queues one message to integration_name, sent as set_role, keyed
-- by the table and the moment it turned late, so gateways that check the
-- same table at once queue it once. While late it is checked every minute;
-- on time it is checked when it would turn late, and at least every five
-- minutes. No table data is kept: the commit time alone.
CREATE TABLE lakespace_engine.engine_table_freshness (
    object_id        uuid        PRIMARY KEY
                                 REFERENCES lakespace_engine.engine_objects (object_id)
                                 ON DELETE CASCADE,
    target_seconds   bigint      NOT NULL CHECK (target_seconds > 0 AND target_seconds <= 31536000),
    integration_name text        CHECK (integration_name <> ''),
    set_role         text        NOT NULL CHECK (set_role <> ''),
    set_at           timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_commit_at   timestamptz,
    checked_at       timestamptz,
    late_since       timestamptz,
    next_check_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX engine_table_freshness_due ON lakespace_engine.engine_table_freshness (next_check_at);

ALTER TABLE lakespace_engine.engine_notifications DROP CONSTRAINT engine_notifications_source_check,
    ADD CONSTRAINT engine_notifications_source_check
        CHECK (source IN ('task', 'alert', 'call', 'freshness'));
