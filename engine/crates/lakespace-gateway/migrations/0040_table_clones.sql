-- Zero-copy clones (grammar/ddl.md §3, NSQL-DDL-029): `CREATE TABLE t CLONE
-- s` makes a table whose data files stay in the data folder of s (its
-- `data_home`, the table's `write.data.path`). A row is written before the
-- clone is registered in the catalog and removed when the registration
-- fails, so every clone that can exist has one.
--
-- The orphan sweep of the table that owns a data folder keeps every file
-- the tables of that folder's rows reference: a clone is found by its
-- Iceberg table UUID in engine_objects, or, when its creation stopped before
-- its record, by the name it was created under.
-- Read and written by the engine's application login only (default
-- privileges of the schema).
CREATE TABLE lakespace_engine.table_clones (
    table_uuid    uuid        PRIMARY KEY,
    source_uuid   uuid        NOT NULL,
    data_home     text        NOT NULL CHECK (data_home <> '' AND data_home !~ '/$'),
    database_name text        NOT NULL CHECK (database_name <> ''),
    schema_name   text        NOT NULL CHECK (schema_name <> ''),
    table_name    text        NOT NULL CHECK (table_name <> ''),
    created_at    timestamptz NOT NULL DEFAULT now(),
    CHECK (table_uuid <> source_uuid)
);

CREATE INDEX table_clones_data_home ON lakespace_engine.table_clones (data_home);
