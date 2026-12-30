-- Older versions recorded names only. Resolving those names now could bind
-- a published definition to a different table created under the same name.
ALTER TABLE lakespace_meta.config_semantic_view_versions ADD COLUMN source_bindings jsonb;
GRANT UPDATE (source_bindings) ON lakespace_meta.config_semantic_view_versions
    TO lakespace_meta_web,lakespace_meta_agent;

-- The version guard from 0022 freezes the definition, fingerprint and report.
-- Bind the gateway's source IDs in that same transition, never on a later read.
CREATE FUNCTION lakespace_meta.semantic_source_binding_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
BEGIN
    IF NEW.status='ACTIVE' AND OLD.status='VALIDATED' AND NEW.restored_from IS NOT NULL
       AND EXISTS (
           SELECT FROM lakespace_meta.config_semantic_view_versions original
           WHERE original.view_id=NEW.view_id AND original.version=NEW.restored_from
             AND original.source_bindings IS NOT NULL
             AND original.source_bindings IS DISTINCT FROM NEW.source_bindings
       ) THEN
        RAISE EXCEPTION 'Restored semantic source identity changed' USING ERRCODE='23514';
    END IF;
    IF NEW.source_bindings IS NOT DISTINCT FROM OLD.source_bindings THEN
        RETURN NEW;
    END IF;
    IF OLD.status<>'VALIDATED' OR NEW.status<>'ACTIVE' OR OLD.source_bindings IS NOT NULL
       OR NEW.validation->>'fingerprint' IS DISTINCT FROM NEW.fingerprint
       OR jsonb_typeof(NEW.source_bindings) IS DISTINCT FROM 'object'
       OR NEW.source_bindings='{}'::jsonb THEN
        RAISE EXCEPTION 'Invalid semantic source binding transition' USING ERRCODE='23514';
    END IF;
    IF EXISTS (SELECT FROM jsonb_each(NEW.source_bindings)
               WHERE btrim(key)='' OR jsonb_typeof(value)<>'string' OR btrim(value #>> '{}')='') THEN
        RAISE EXCEPTION 'Invalid semantic source identity' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END
$body$;
REVOKE ALL ON FUNCTION lakespace_meta.semantic_source_binding_guard() FROM PUBLIC;
CREATE TRIGGER semantic_source_binding_guard BEFORE UPDATE OF source_bindings,status
    ON lakespace_meta.config_semantic_view_versions FOR EACH ROW
    EXECUTE FUNCTION lakespace_meta.semantic_source_binding_guard();

-- Keep 0131's seven-argument call for existing clients. The new overload
-- uses the same actor, RLS scope, row and audit guards. The query login
-- still has no direct write grants.
CREATE FUNCTION lakespace_meta.create_semantic_view_from_import(
    p_database text, p_schema text, p_name text, p_view_id text,
    p_definition jsonb, p_fingerprint text, p_validation jsonb, p_source_bindings jsonb)
RETURNS text
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $body$
DECLARE
    v_valid boolean;
BEGIN
    IF NOT (session_user IN ('lakespace_meta_web','lakespace_meta_agent','lakespace_meta_query')
            AND lakespace_meta.actor_context_valid()
            AND current_setting('lakespace.principal_type',true)='USER'
            AND current_setting('lakespace.service_identity',true) IS NOT DISTINCT FROM session_user) THEN
        RAISE EXCEPTION 'Semantic view creation is not authorized' USING ERRCODE='42501';
    END IF;
    IF p_database IS NULL OR p_database !~ '^[a-z_][a-z0-9_]{0,127}$'
       OR p_schema IS NULL OR p_schema !~ '^[a-z_][a-z0-9_]{0,127}$'
       OR p_name IS NULL OR p_name !~ '^[A-Za-z_][A-Za-z0-9_]{0,127}$' THEN
        RAISE EXCEPTION 'A semantic view is named <database>.<schema>.<name>' USING ERRCODE='22023';
    END IF;
    IF p_view_id IS NULL OR p_view_id !~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' THEN
        RAISE EXCEPTION 'A semantic view id is a UUID' USING ERRCODE='22023';
    END IF;
    IF jsonb_typeof(p_validation) IS DISTINCT FROM 'object'
       OR jsonb_typeof(p_validation->'valid') IS DISTINCT FROM 'boolean' THEN
        RAISE EXCEPTION 'A check report is required' USING ERRCODE='22023';
    END IF;
    v_valid:=(p_validation->>'valid')::boolean;
    PERFORM set_config('lakespace.semantic_import',p_view_id,true);
    INSERT INTO lakespace_meta.config_semantic_views
        (catalog_name,database_name,schema_name,name,id,owner_name,visibility,status)
    VALUES ('default_catalog',p_database,p_schema,p_name,p_view_id,
            current_setting('lakespace.principal',true),'PUBLIC','DRAFT');
    INSERT INTO lakespace_meta.config_semantic_view_versions
        (view_id,version,definition,fingerprint,status)
    VALUES (p_view_id,1,p_definition,p_fingerprint,'DRAFT');
    UPDATE lakespace_meta.config_semantic_view_versions
       SET validation=p_validation, status=CASE WHEN v_valid THEN 'VALIDATED' ELSE 'DRAFT' END
     WHERE view_id=p_view_id AND version=1;
    IF v_valid THEN
        UPDATE lakespace_meta.config_semantic_view_versions SET status='ACTIVE',
            source_bindings=p_source_bindings
         WHERE view_id=p_view_id AND version=1;
        UPDATE lakespace_meta.config_semantic_views
           SET active_version=1, status='ACTIVE', metadata_revision=metadata_revision+1
         WHERE id=p_view_id;
    END IF;
    PERFORM set_config('lakespace.semantic_import','',true);
    RETURN CASE WHEN v_valid THEN 'ACTIVE' ELSE 'DRAFT' END;
END
$body$;

REVOKE ALL ON FUNCTION lakespace_meta.create_semantic_view_from_import(
    text,text,text,text,jsonb,text,jsonb,jsonb) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lakespace_meta.create_semantic_view_from_import(
    text,text,text,text,jsonb,text,jsonb,jsonb)
    TO lakespace_meta_web,lakespace_meta_agent,lakespace_meta_query;
