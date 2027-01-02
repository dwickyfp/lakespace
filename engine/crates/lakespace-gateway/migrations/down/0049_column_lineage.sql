-- Reverses migrations/0049_column_lineage.sql. Run as the schema owner, in
-- one transaction, then delete its row from the schema's schema_migrations.
-- The column lineage recorded since is dropped; table lineage stays.
CREATE OR REPLACE FUNCTION lakespace_engine.publish_query_lineage() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $body$
BEGIN
    INSERT INTO lakespace_engine.query_write_lineage
        (query_id,target_id,statement_kind,sources,principal,active_role,session_id,committed_at)
    VALUES (NEW.query_id,(NEW.lineage->>'target_id')::uuid,NEW.lineage->>'statement_kind',
        NEW.lineage->'sources',NEW.principal,NEW.role,NEW.session_id,NEW.finished_at);
    RETURN NULL;
END
$body$;
REVOKE ALL ON FUNCTION lakespace_engine.publish_query_lineage() FROM PUBLIC, lakespace_engine_app;
ALTER TABLE lakespace_engine.query_write_lineage DROP COLUMN columns;
