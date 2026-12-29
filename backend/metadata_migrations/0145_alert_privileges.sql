-- Alerts (grammar/pipelines.md §5b) are catalog objects of kind 'alert'.
-- CREATE ALERT is a schema privilege, and OPERATE and MONITOR are the
-- privileges granted on one alert (GRANT ... ON ALERT, by object ID). The
-- gateway asks for them when a role creates, runs or lists an alert. This
-- adds them to the privileges policy_store_privilege_valid allows (0069,
-- 0129) and the alert kind to the object grants' kinds. Nothing else
-- changes; existing grants are kept.
--
-- Reversal: rollback/0145_alert_privileges.sql (metadata migrator --revert 145).

CREATE OR REPLACE FUNCTION lakespace_meta.policy_store_privilege_valid(p_kind text, p_privilege text)
RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog AS $body$
    SELECT p_privilege='ALL' OR CASE p_kind
        WHEN 'account' THEN p_privilege IN ('MONITOR','CREATE DATABASE','CREATE ROLE',
                                            'CREATE USER','CREATE CONNECTION')
        WHEN 'database' THEN p_privilege IN ('USAGE','MONITOR','CREATE SCHEMA')
        WHEN 'schema' THEN p_privilege IN ('USAGE','MONITOR','CREATE TABLE','CREATE VIEW',
            'CREATE DYNAMIC TABLE','CREATE STREAM','CREATE TASK','CREATE STAGE','CREATE PIPE',
            'CREATE ALERT',
            'CREATE MODEL','CREATE SEMANTIC VIEW','CREATE ROW ACCESS POLICY',
            'CREATE MASKING POLICY')
        WHEN 'table' THEN p_privilege IN ('SELECT','INSERT','UPDATE','DELETE')
        WHEN 'view' THEN p_privilege='SELECT'
        WHEN 'stream' THEN p_privilege='SELECT'
        WHEN 'semantic_view' THEN p_privilege='SELECT'
        WHEN 'secure_view' THEN p_privilege='SELECT'
        WHEN 'dynamic_table' THEN p_privilege IN ('SELECT','OPERATE','MONITOR')
        WHEN 'stage' THEN p_privilege IN ('READ','WRITE','USAGE')
        WHEN 'task' THEN p_privilege IN ('OPERATE','MONITOR')
        WHEN 'pipe' THEN p_privilege IN ('OPERATE','MONITOR')
        WHEN 'alert' THEN p_privilege IN ('OPERATE','MONITOR')
        WHEN 'connection' THEN p_privilege='USAGE'
        WHEN 'model' THEN p_privilege='USAGE'
        WHEN 'row_access_policy' THEN p_privilege='APPLY'
        WHEN 'masking_policy' THEN p_privilege='APPLY'
        ELSE false
    END
$body$;

DO $alert_kind$
DECLARE item record;
BEGIN
    -- The inline CHECK on object_kind (0069, renamed by 0130).
    FOR item IN SELECT c.conname FROM pg_catalog.pg_constraint c
        WHERE c.conrelid = 'lakespace_meta.lakespace_object_privileges'::regclass
          AND c.contype = 'c' AND pg_catalog.pg_get_constraintdef(c.oid) ~ 'object_kind'
          AND pg_catalog.pg_get_constraintdef(c.oid) !~ 'policy_store_privilege_valid'
    LOOP
        EXECUTE format('ALTER TABLE lakespace_meta.lakespace_object_privileges DROP CONSTRAINT %I',
                       item.conname);
    END LOOP;
END $alert_kind$;
ALTER TABLE lakespace_meta.lakespace_object_privileges
    ADD CONSTRAINT lakespace_object_privileges_object_kind_check
        CHECK (object_kind IN ('schema','table','view','stream','semantic_view','secure_view',
                               'dynamic_table','stage','task','pipe','alert','connection',
                               'model','row_access_policy','masking_policy'));
