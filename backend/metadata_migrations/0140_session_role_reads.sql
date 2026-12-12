-- Open sessions re-read their roles in every process that serves requests.
--
-- A session whose user's roles changed (USER_STORE.md, "Sessions and role
-- changes") re-reads the user store at its next request, and the process that
-- made a role change publishes it to the affected users' sessions. Both ran
-- on the user store's tables, which only the web login may read (0065), so in
-- the query process, which serves the worksheet, every request of such a
-- session was refused (42501) and a GRANT ROLE in SQL left the grantee's
-- sessions without an active role. The query process also read the role
-- holders of a role to fence before a role statement, and fenced nobody.
--
-- * session_user_roles(u): user u's default role and role names, nothing
--   else (no password material, no lock state). Only for u themself or an
--   administrator of the user store (user_store_self, user_store_administrator,
--   0065); no row when u does not exist.
-- * users_reaching_role(r): the users who hold r or a role that inherits r at
--   any depth (lakespace_role_grants). Only for an administrator, who is the
--   only one who may change a role's grants (0136, 0139).
-- * Both are SECURITY DEFINER, read as the owner, and executable by the web
--   and query logins only: the processes that serve requests. No login gets a
--   new table privilege.
--
-- Reversal: rollback/0140_session_role_reads.sql (metadata migrator
-- --revert 140).

CREATE FUNCTION lakespace_meta.session_user_roles(p_user text)
RETURNS TABLE (user_name text, default_role text, roles text[])
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $body$
#variable_conflict use_column
BEGIN
    IF NOT (session_user IN ('lakespace_meta_web','lakespace_meta_query')
            AND (lakespace_meta.user_store_self(p_user)
                 OR lakespace_meta.user_store_administrator())) THEN
        RAISE EXCEPTION 'Session role access is not authorized' USING ERRCODE='42501';
    END IF;
    RETURN QUERY
        SELECT u.user_name::text, u.default_role::text,
               coalesce(array_agg(r.role_name::text ORDER BY r.role_name)
                        FILTER (WHERE r.role_name IS NOT NULL), '{}')
          FROM lakespace_meta.lakespace_users u
          LEFT JOIN lakespace_meta.lakespace_user_roles r ON r.user_name=u.user_name
         WHERE u.user_name=p_user
         GROUP BY u.user_name, u.default_role;
END
$body$;

CREATE FUNCTION lakespace_meta.users_reaching_role(p_role text)
RETURNS TABLE (user_name text)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $body$
#variable_conflict use_column
BEGIN
    IF NOT (session_user IN ('lakespace_meta_web','lakespace_meta_query')
            AND lakespace_meta.user_store_administrator()) THEN
        RAISE EXCEPTION 'Role holder access is not authorized' USING ERRCODE='42501';
    END IF;
    RETURN QUERY
        WITH RECURSIVE reaching(role_name) AS (
            SELECT lower(p_role)::varchar
            UNION
            SELECT g.grantee_role FROM lakespace_meta.lakespace_role_grants g
              JOIN reaching h ON g.granted_role=h.role_name)
        SELECT DISTINCT u.user_name::text
          FROM lakespace_meta.lakespace_user_roles u
          JOIN reaching h ON u.role_name=h.role_name
         ORDER BY 1;
END
$body$;

REVOKE ALL ON FUNCTION lakespace_meta.session_user_roles(text),
    lakespace_meta.users_reaching_role(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lakespace_meta.session_user_roles(text),
    lakespace_meta.users_reaching_role(text) TO lakespace_meta_web, lakespace_meta_query;
