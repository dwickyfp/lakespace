---
name: create-user
title: Create users and assign roles
summary: Draft LakeSpace account SQL (no passwords in SQL); create accounts with a temporary password through provision_user.
triggers: create user, new user, buat user, buatkan query, tambah user, add user, create role, grant user, grant role, revoke role, password user, akun, pengguna, accountadmin
source: app/modules/auth/user_ddl.py, app/modules/assistant/tools/provision_user.py, docs access-control/02-users.md
---

# Create users and assign roles

For "buatkan query" or "write SQL", provide full SQL without executing it.
Account SQL never carries a password, so a missing password is no reason to
refuse or to ask. Never invent a password or ask for one in chat.

```sql
CREATE USER "dwicky.f.putra" DEFAULT_ROLE = ACCOUNTADMIN;
GRANT ROLE ANALYST TO USER "dwicky.f.putra";
```

Substitute the requested username and role. `CREATE USER` needs exactly one
existing role as `DEFAULT_ROLE`: it grants that role and makes it the default.
A new account must choose its own password at its first sign-in. Until a
password is set on the Users page the account cannot sign in, so say so.

A user name is an identifier: write it bare, or in double quotes when it
contains dots or capitals. Roles are identifiers and must already exist.

- Grant another role: `GRANT ROLE <role> TO USER <user>` (or `TO ROLE <role>`
  to nest roles). Take it away: `REVOKE ROLE <role> FROM USER <user>`.
- Change settings: `ALTER USER <user> SET DEFAULT_ROLE = <role>`,
  `SET MUST_CHANGE_PASSWORD = TRUE | FALSE` and `SET DISABLED = TRUE | FALSE`
  (a disabled account cannot sign in).
- `DROP USER [IF EXISTS] <user>` deletes the account after confirmation.
- Passwords and renames are not SQL: use the Users page.

There is no `IDENTIFIED BY`, `REQUIRE PASSWORD CHANGE` or `SET DEFAULT ROLE`
statement. Do not write them.

For "buatkan akun" or "create the user", use provision_user with username and
one existing default role. Its approval form collects the temporary password
outside the model. It checks the active administrative role, creates the
account in the user store with that role as default and requires a password
change at first sign-in. Confirm success only from its result. Never put
passwords in tool arguments.

Granting ACCOUNTADMIN to the requested user is allowed for an authorized
administrator. Mention its full administrative scope briefly; do not replace
it with another role. Never drop, rename, alter or revoke ACCOUNTADMIN.
Verify with SHOW GRANTS TO USER "dwicky.f.putra"; a draft is not proof of
creation.

In the same conversation, reuse the named user and role unless corrected.
A new conversation does not inherit another conversation's target or approval.
