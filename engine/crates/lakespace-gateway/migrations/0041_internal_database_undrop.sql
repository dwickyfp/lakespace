-- UNDROP DATABASE (grammar/ddl.md §2, NSQL-DDL-031): a dropped internal
-- database is kept as a row here instead of being forgotten. DROP DATABASE
-- notes when it began (`drop_started_at`, set once by the first attempt),
-- and its last step moves the row here in one statement. The schemas the
-- drop removed are the schema records dropped between `drop_started_at`
-- and `dropped_at`; UNDROP DATABASE makes the catalog again and restores
-- them with their tables and views.
-- Read and written by the engine's application login only (default
-- privileges of the schema).
ALTER TABLE lakespace_engine.internal_databases
    ADD COLUMN drop_started_at timestamptz;

CREATE TABLE lakespace_engine.dropped_internal_databases (
    drop_id         uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    database_name   text        NOT NULL CHECK (database_name ~ '^[a-z][a-z0-9_]{0,62}$'),
    owner_role      text        NOT NULL CHECK (owner_role <> ''),
    created_at      timestamptz NOT NULL,
    drop_started_at timestamptz NOT NULL,
    dropped_at      timestamptz NOT NULL DEFAULT now(),
    CHECK (drop_started_at <= dropped_at)
);

CREATE INDEX dropped_internal_databases_name
    ON lakespace_engine.dropped_internal_databases (database_name, dropped_at DESC);
