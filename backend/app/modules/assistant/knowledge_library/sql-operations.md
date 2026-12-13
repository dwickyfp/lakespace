# SQL operations, diagnostics and administration

Keywords: sql-operations, show, describe, explain, session, setting, variable, query timeout, statement timeout, timezone, query history, cancel, task, schedule, load, pipe, table health, optimize, undrop.

Read inspection: SHOW DATABASES; SHOW SCHEMAS IN DATABASE analytics; SHOW TABLES
IN analytics.sales; SHOW COLUMNS IN TABLE analytics.sales.orders; DESCRIBE
TABLE analytics.sales.orders; DESCRIBE VIEW analytics.sales.order_totals;
DESCRIBE SESSION; SELECT CURRENT_USER(), CURRENT_ROLE();
EXPLAIN SELECT * FROM analytics.sales.orders WHERE order_id = 1;
`SHOW` returns the same rows as the matching `information_schema` view, for
example `analytics.information_schema.tables`. `DESC` and `SHOW CREATE ...`
are not LakeSpace SQL; use `DESCRIBE <kind> <name>`.

Function discovery: SHOW FUNCTIONS LIKE 'date%'; lists built-in functions, and
SHOW USER FUNCTIONS IN SCHEMA analytics.sales; lists functions made with
CREATE FUNCTION that the active role may call. A grammar-valid function call is
not proof that the function accepts the supplied types. Each function has one
name: a spelling from another database is refused and the hint names the
LakeSpace one. Never invent an overload from a name.

EXPLAIN shows a plan without running the query, and only for queries.
EXPLAIN LOGICAL is the same; EXPLAIN PHYSICAL, EXPLAIN DISTRIBUTED and
EXPLAIN ANALYZE are not available yet. A plan is not measured latency. Inspect
filters, joins and the tables read, and compare with past runs in Monitor →
Queries, before attributing a slowdown to one cause. A syntax repair is
unverified until a correlated rerun succeeds. Redact secrets in errors.

SHOW QUERIES LIMIT 10; lists the caller's recent statements with state and
error code, never their text. DESCRIBE QUERY '<query ID>' shows one and
CANCEL QUERY '<query ID>' stops one.

ALTER SESSION SET STATEMENT_TIMEOUT = 60 SECONDS; and ALTER SESSION SET
TIMEZONE = 'Asia/Jakarta'; change settings for the rest of one run; each run
starts a new session, so put them at the top of the statements that need them.
ALTER SESSION UNSET TIMEZONE; returns to the default. ALTER ACCOUNT SET is for
ACCOUNTADMIN. `SET name = value` and user variables such as `@total` are not
LakeSpace SQL. USE ROLE analyst is a standalone session role switch; the role
must be granted. Never send it mixed with unrelated SQL.

For CREATE TASK, ALTER TASK ... RESUME or SUSPEND and EXECUTE TASK, load
create-task. Use a supplied typed task tool or the Tasks page when no SQL is
provided.

Loading uses COPY INTO table FROM @stage/path, INSERT ... SELECT from a stage,
or a pipe that loads new files from a stage as they arrive. SHOW LOADS lists
load results; SHOW PIPES lists pipes. Routine Load, Broker Load (LOAD LABEL)
and Stream Load are not LakeSpace SQL. Storage and connection setup belongs to
protected configuration.

Table upkeep: SHOW TABLE HEALTH IN SCHEMA analytics.sales; then ALTER TABLE
analytics.sales.orders OPTIMIZE; merges small files. EXPIRE SNAPSHOTS and
REMOVE ORPHAN FILES delete history and ask for confirmation. UNDROP TABLE,
UNDROP SCHEMA and UNDROP DATABASE bring back a dropped object within its
retention. BACKUP, RESTORE, CREATE REPOSITORY, ANALYZE TABLE, resource groups
and plugin installation are not LakeSpace SQL. ACCOUNTADMIN is protected.
Explain missing typed capabilities concretely.
