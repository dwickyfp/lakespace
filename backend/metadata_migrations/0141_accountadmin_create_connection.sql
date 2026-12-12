-- accountadmin creates connections. CREATE CONNECTION is an account
-- privilege (grammar/governance.md section 2) that the gateway asks the
-- policy store for, and the store held only the CREATE DATABASE seed of
-- 0128: SQL CREATE CONNECTION was refused for the administrator, who manages
-- connections (docs: Connections and catalogs). This seeds the grant the
-- same way. Like the seeds of 0068, 0118 and 0128 it is not a governed
-- action and writes no audit event: the audit trigger refuses a row without
-- an actor, so it is off for this statement only, inside the migration's
-- transaction. Nothing else changes; existing grants are kept.
--
-- Reversal: rollback/0141_accountadmin_create_connection.sql (metadata migrator --revert 141).

ALTER TABLE lakespace_meta.lakespace_scope_privileges
    DISABLE TRIGGER lakespace_scope_privileges_audit;
INSERT INTO lakespace_meta.lakespace_scope_privileges
    (scope,database_name,schema_name,object_kind,privilege,grantee_role,grant_option,granted_by)
VALUES ('account',NULL,NULL,NULL,'CREATE CONNECTION','accountadmin',false,'lakespace-migration')
ON CONFLICT ON CONSTRAINT lakespace_scope_privileges_grant DO NOTHING;
ALTER TABLE lakespace_meta.lakespace_scope_privileges
    ENABLE TRIGGER lakespace_scope_privileges_audit;
PERFORM lakespace_meta.policy_store_bump();
