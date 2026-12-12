-- Reverses 0140_session_role_reads.sql. Run only by the metadata migrator
-- (--revert 140), in maintenance, as the schema owner. After the reversal a
-- session whose roles changed is refreshed only by the web process again.
DROP FUNCTION lakespace_meta.users_reaching_role(text);
DROP FUNCTION lakespace_meta.session_user_roles(text);
