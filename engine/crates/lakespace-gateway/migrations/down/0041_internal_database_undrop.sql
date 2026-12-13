-- Reverses migrations/0041_internal_database_undrop.sql. Run as the schema
-- owner, in one transaction, then delete its row from the schema's
-- schema_migrations. The dropped databases recorded here can no longer be
-- restored afterwards.
DROP TABLE lakespace_engine.dropped_internal_databases;
ALTER TABLE lakespace_engine.internal_databases DROP COLUMN drop_started_at;
