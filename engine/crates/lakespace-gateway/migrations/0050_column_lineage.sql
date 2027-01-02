-- Column lineage (grammar/ddl.md §7 (column lineage), NSQL-SHOW-011): each column a write
-- filled, with the columns of the tables it read that gave the value, as
-- [{"column": c, "sources": [{"endpoint": e, "column": s}, ...]}, ...].
-- NULL for a write recorded before this migration.
ALTER TABLE lakespace_engine.query_write_lineage
    ADD COLUMN columns jsonb CHECK (columns IS NULL OR jsonb_typeof(columns) = 'array');
CREATE OR REPLACE FUNCTION lakespace_engine.publish_query_lineage() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $body$
BEGIN
    INSERT INTO lakespace_engine.query_write_lineage
        (query_id,target_id,statement_kind,sources,columns,principal,active_role,session_id,committed_at)
    VALUES (NEW.query_id,(NEW.lineage->>'target_id')::uuid,NEW.lineage->>'statement_kind',
        NEW.lineage->'sources',
        CASE WHEN jsonb_typeof(NEW.lineage->'columns') = 'array' THEN NEW.lineage->'columns' END,
        NEW.principal,NEW.role,NEW.session_id,NEW.finished_at);
    RETURN NULL;
END
$body$;
REVOKE ALL ON FUNCTION lakespace_engine.publish_query_lineage() FROM PUBLIC, lakespace_engine_app;
