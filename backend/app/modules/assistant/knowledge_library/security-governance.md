# Authentication, access, governance, and settings

Keywords: user, users, role, roles, ACCOUNTADMIN, grant, permission, authentication, policy store, data access, row access, masking, tag, lineage, governance, settings, admin settings, audit, audit trail.

LakeSpace authenticates users against its user store, then the engine applies their active role's privileges to data operations. Users and Roles appear under Access Control. `ACCOUNTADMIN` is LakeSpace's protected super-user role; LakeSpace blocks dropping or revoking it. A granted role must be activated for its privileges to apply to a session. Astro may inspect role access with its typed tool; granting access follows the tool's consent and authorization checks. Do not infer a caller's grants from a product description.

Data Access administers the LakeSpace policy store. The gateway enforces table, row, and column policies; a source read from AI Search, Semantic Views, or Feature Store must still use the caller's governed identity. Data Governance also includes masking, tags, and lineage concepts. Audit records actions and query history. Credentials never appear on screen, in stored records, in logs, or in assistant answers.

Admin Settings exposes configuration and settings appropriate to the user's role. `ALTER SESSION SET` changes a setting such as `STATEMENT_TIMEOUT` or `TIMEZONE` for the rest of one run; account-wide defaults (`ALTER ACCOUNT SET`) are for ACCOUNTADMIN. Password and network policy changes are administrative operations, not ordinary read-only queries.

