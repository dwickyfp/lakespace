---
title: LakeSpace SQL reference
description: The statements LakeSpace SQL has, where each is explained, how errors read, and the statements of other databases it refuses.
---

## What it is

LakeSpace has its own SQL. It reads like the SQL of other databases, with
one rule throughout: **each statement, type and function has one spelling**.
Functions also accept their Snowflake names, such as `NVL`, `DATEADD` and
`YEAR(d)`. A spelling from another database is refused, and the message names
the one to use. This page lists the statements by area and where each is explained.

Every statement runs with your account and active role, and goes through the
same checks in the worksheet, in MySQL clients, in notebooks and in
LakeStudio.

## How to read the syntax

- `UPPER CASE` words are typed as shown.
- `<name>` is a value you choose.
- `[ ... ]` is optional. `a | b` means one or the other.

## Read an error

An error has a **code**, a message and often a **hint**, with the line and
column where it was found:

```text
LAKESPACE_COLUMN_NOT_FOUND (42703) at line 3, column 8: column amout does not exist in lake.sql_demo.orders
  hint: did you mean amount?
```

The SQL worksheet shows the message, the hint and the place, with the code
under **Error code**. **Copy error** copies the whole error as shown above.
The code stays the same in every version, so search for it when you need
help. Messages never contain the values from your data.

## Databases, schemas, tables and views

| Statement | More |
| --- | --- |
| `CREATE DATABASE [IF NOT EXISTS] <name>`, `SHOW DATABASES`, `USE DATABASE <name>` | [Create a database](/docs/data/iceberg-catalogs#create-a-database) |
| `DROP DATABASE [IF EXISTS] <name> [CASCADE \| RESTRICT]` | [Drop a database](/docs/data/iceberg-catalogs#drop-a-database) |
| `UNDROP DATABASE <name>`, `UNDROP SCHEMA <database>.<schema>` | [Bring back a dropped schema or database](/docs/administration/backup-and-restore#bring-back-a-dropped-schema-or-database) |
| `CREATE [OR REPLACE] TABLE <name> CLONE <table> [AT (...) \| BEFORE (...)]`, `CREATE SCHEMA <name> CLONE <schema>` | [Copy a table or schema without copying its data](/docs/administration/backup-and-restore#copy-a-table-or-schema-without-copying-its-data) |
| `CREATE SCHEMA`, `DROP SCHEMA [CASCADE]`, `SHOW SCHEMAS`, `USE SCHEMA <database>.<schema>` | [Create schemas and tables](/docs/sql/databases-and-tables#create-a-schema) |
| `CREATE [OR REPLACE] TABLE <name> (<columns>) [PARTITION BY (...)] [CLUSTER BY (...)] [COMMENT = ...] [RETENTION = <n> DAYS]` | [Create a table](/docs/sql/databases-and-tables#create-a-table) |
| `CREATE TABLE ... ([CONSTRAINT <name>] CHECK (<condition>))`, `ALTER TABLE ... ADD CONSTRAINT <name> CHECK (<condition>)`, `ALTER TABLE ... DROP CONSTRAINT [IF EXISTS] <name>` | [Check constraints](/docs/sql/databases-and-tables#check-constraints) |
| `ALTER TABLE ... PARTITION BY (<transforms>)` | [Change how a table is partitioned](/docs/sql/databases-and-tables#change-how-a-table-is-partitioned) |
| `ALTER TABLE ... CLUSTER BY (<columns>)`, `ALTER TABLE ... DROP CLUSTER BY` | [Cluster a table](/docs/sql/databases-and-tables#cluster-a-table) |
| `CREATE TABLE <name> [(<columns>)] AS <query>` | [Create a table from a query](/docs/sql/databases-and-tables#create-a-table-from-a-query) |
| `ALTER TABLE ... ADD COLUMN`, `DROP COLUMN`, `RENAME COLUMN`, `ALTER COLUMN ... SET DATA TYPE`, `SET COMMENT` | [Change a table](/docs/sql/databases-and-tables#change-a-table) |
| `ALTER TABLE ... SET RETENTION = <n> DAYS`, `... AT (...)`, `... BEFORE (...)` | [Protect and restore data](/docs/administration/backup-and-restore) |
| `ALTER TABLE ... OPTIMIZE`, `EXPIRE SNAPSHOTS`, `SHOW TABLE HEALTH` | [Keep tables fast](/docs/data/iceberg-catalogs#keep-tables-fast) |
| `ALTER TABLE ... CREATE TAG \| BRANCH`, `DROP TAG \| BRANCH`, `SHOW BRANCHES IN TABLE`, `AT (TAG => ...)` | [Name a version with a tag or branch](/docs/data/iceberg-catalogs#name-a-version-with-a-tag-or-branch) |
| `INSERT INTO ... AT (BRANCH => ...)`, `ALTER TABLE ... PUBLISH BRANCH` | [Check new rows on a branch before they go live](/docs/data/iceberg-catalogs#check-new-rows-on-a-branch-before-they-go-live) |
| `CREATE ENVIRONMENT`, `USE ENVIRONMENT`, `PROMOTE ENVIRONMENT`, `DROP ENVIRONMENT`, `SHOW ENVIRONMENTS` | [Try changes in a development environment](/docs/data/iceberg-catalogs#try-changes-in-a-development-environment) |
| `CREATE [OR REPLACE] FUNCTION`, `SHOW USER FUNCTIONS`, `DROP FUNCTION` | [Create your own functions](/docs/sql/user-defined-functions) |
| `DROP TABLE`, `UNDROP TABLE` | [Remove and restore tables](/docs/sql/databases-and-tables#remove-and-restore-tables) |
| `SHOW TABLES`, `SHOW COLUMNS IN TABLE <name>`, `information_schema` views | [Look at what exists](/docs/sql/databases-and-tables#look-at-what-exists) |
| `CREATE [OR REPLACE] VIEW`, `DESCRIBE VIEW`, `SHOW VIEWS`, `DROP VIEW` | [Views and dynamic tables](/docs/sql/views-and-materialized-views) |
| `CREATE DYNAMIC TABLE ... TARGET_LAG = ...`, `ALTER DYNAMIC TABLE ... REFRESH \| SUSPEND \| RESUME`, `DESCRIBE DYNAMIC TABLE` | [Create a dynamic table](/docs/sql/views-and-materialized-views#create-a-dynamic-table) |

## Queries and changes

| Statement | More |
| --- | --- |
| `SELECT`, `WITH`, joins, `UNION [ALL] [BY NAME]`, window functions | [Query data with SELECT](/docs/sql/querying-data) |
| `EXPLAIN <query>`, `EXPLAIN ANALYZE <query>` | [See how a query runs](/docs/sql/querying-data#see-how-a-query-runs) |
| `SELECT ... FROM DIFF (<old>, <new>) KEY (<column>, ...)` | [See what changed between two versions](/docs/sql/changing-data#see-what-changed-between-two-versions) |
| `GEOGRAPHY`, `ST_MAKEPOINT`, `TO_GEOGRAPHY`, `ST_DISTANCE`, `ST_DWITHIN`, `ST_AREA`, `ST_CONTAINS`, ... | [Places and distances](/docs/sql/querying-data#places-and-distances) |
| `VECTOR(FLOAT, n)`, `VECTOR_COSINE_SIMILARITY`, `VECTOR_L2_DISTANCE`, ... | [Find similar rows with vectors](/docs/sql/querying-data#find-similar-rows-with-vectors) |
| `INSERT [OVERWRITE] INTO`, `UPDATE [... FROM]`, `DELETE [... USING]`, `MERGE INTO` | [Add, change, and delete rows](/docs/sql/changing-data) |
| `BEGIN`, `COMMIT`, `ROLLBACK` | [Group changes in a transaction](/docs/sql/changing-data#group-changes-in-a-transaction) |

## Files in stages

| Statement | More |
| --- | --- |
| `CREATE STAGE`, `ALTER STAGE`, `DROP STAGE`, `SHOW STAGES`, `DESCRIBE STAGE` | [Stages](/docs/data/stages) |
| `LIST @<stage>[/<path>] [LIKE '<pattern>']`, `GET @<stage>/<file>`, `REMOVE @<stage>/<path>` | [Stages](/docs/data/stages#list-get-and-remove-files) |
| `SELECT ... FROM @<stage>/<path> (FORMAT => (...))` | [Query files in a stage](/docs/sql/query-files-in-stages) |
| `COPY INTO <table> FROM @<stage>/<path> [FORMAT = (...)] [PATTERN = ...]`, `SHOW LOADS` | [Load data from files](/docs/sql/load-data-from-files) |
| `COPY INTO @<stage>/<folder>/ FROM <table> \| (<query>) [FORMAT = (...)]` | [Unload data to a stage](/docs/sql/unload-data-to-stages) |
| `CREATE PIPE ... AS COPY INTO ...`, `ALTER PIPE ... REFRESH \| RESUME \| SUSPEND`, `SHOW PIPES`, `DROP PIPE` | [Load files continuously with pipes](/docs/sql/pipes) |
| `CREATE ALERT ... IF (EXISTS (<query>)) THEN <statement>`, `ALTER ALERT ... RESUME \| SUSPEND \| SET`, `EXECUTE ALERT`, `SHOW ALERTS`, `DROP ALERT` | [Alerts](/docs/tasks/alerts) |
| `COPY INTO <table> FROM @<stage>/<path> SCHEMA_EVOLUTION_MODE = ... [INFER_COLUMN_TYPES = TRUE] [INCLUDE_METADATA = TRUE]` | [Load new files with Auto Loader](/docs/sql/auto-loader) |

## Tasks and streams

`CREATE TASK`, `EXECUTE TASK`, `ALTER TASK`, `DROP TASK`, `SHOW TASKS`,
`SHOW TASK RUNS`, `SHOW PIPELINE EVENTS`, `DESCRIBE TASK`, `CREATE STREAM`, `DROP STREAM`,
`SHOW STREAMS` and `DESCRIBE STREAM` are described in the
[Tasks and streams reference](/docs/tasks/reference).

## Stream pipelines

| Statement | More |
| --- | --- |
| `CREATE STREAM PIPELINE [IF NOT EXISTS] INTO <target> [PRIMARY KEY (<columns>)] [<properties>] AS <query>` | [Create a pipeline](/docs/sql/stream-pipelines#create-a-pipeline) |
| `SHOW STREAM PIPELINES`, `DESCRIBE STREAM PIPELINE <name>`, `ALTER STREAM PIPELINE <name> SET ... \| SUSPEND \| RESUME \| REFRESH` | [Manage a pipeline](/docs/sql/stream-pipelines#manage-a-pipeline) |
| `CREATE [OR REPLACE] TEST <name> FOR STREAM PIPELINE <pipeline> AS <query>`, `EXECUTE TESTS FOR STREAM PIPELINE <pipeline>`, `SHOW TESTS FOR STREAM PIPELINE <pipeline>`, `DROP TEST <name> FOR STREAM PIPELINE <pipeline>`, `CALL SYSTEM$PIPELINE_TEST_REPORT('<pipeline>')` | [Test a pipeline](/docs/sql/stream-pipelines#test-a-pipeline) |
| `DROP STREAM PIPELINE <name>` | [Remove a pipeline](/docs/sql/stream-pipelines#remove-a-pipeline) |

## Connections and external catalogs

These manage the sources that LakeSpace reads from. The
[Connections page](/docs/data/connections-and-catalogs) does the same with
forms, and is the easier way to add a source.

| Statement | What it does |
| --- | --- |
| `CREATE CONNECTION [IF NOT EXISTS] <name> TYPE = <type> ENDPOINT = '<address>' SECRET = '<secret reference>' [COMMENT = '<text>']` | Registers a source. `SECRET` names where the credentials are kept; it is never the password itself. |
| `SHOW CONNECTIONS`, `DESCRIBE CONNECTION <name>` | Lists the connections your role may use, or shows one. |
| `ALTER CONNECTION <name> SET ENDPOINT \| SECRET \| COMMENT = ...`, `DROP CONNECTION [IF EXISTS] <name>` | Changes or removes a connection. Needs its ownership. |
| `CREATE NOTIFICATION INTEGRATION <name> TYPE = WEBHOOK URL = '<https URL>' [ALLOWED_ROLES = (<role>, ...)] [COMMENT = '<text>']` | Adds a destination for messages, such as a Slack, Teams or Discord webhook. `ACCOUNTADMIN` only; the URL is kept encrypted and never shown again. See [Get told when a task fails](/docs/tasks/manage-and-monitor-tasks#get-told-when-a-task-fails). |
| `SHOW NOTIFICATION INTEGRATIONS`, `DESCRIBE NOTIFICATION INTEGRATION <name>` | Lists the integrations your role may use, or shows one, with its host and delivery state. |
| `ALTER NOTIFICATION INTEGRATION <name> SET URL \| ALLOWED_ROLES \| COMMENT = ...`, `DROP NOTIFICATION INTEGRATION [IF EXISTS] <name>` | Changes or removes an integration. `ACCOUNTADMIN` only. |
| `CALL SYSTEM$SEND_NOTIFICATION('<integration>', '<message>')` | Sends one message to an integration your role may use. See [Alerts](/docs/tasks/alerts#send-a-message-when-the-alert-fires). |

## Semantic views

| Statement | More |
| --- | --- |
| `SELECT ... FROM SEMANTIC_VIEW(<view> [DIMENSIONS ...] [METRICS ...] [WHERE ...])` | [Query a semantic view](/docs/sql/semantic-views-from-ossie-yaml#query-a-semantic-view) |
| `CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML('<database>.<schema>', $$<yaml>$$ [, TRUE])` | [Create a semantic view from Ossie YAML](/docs/sql/semantic-views-from-ossie-yaml) |
| `CALL SYSTEM$READ_OSSIE_YAML_FROM_SEMANTIC_VIEW('<database>.<schema>.<view>')` | [Read a semantic view as Ossie YAML](/docs/sql/semantic-views-from-ossie-yaml) |
| `GRANT CREATE SEMANTIC VIEW ON SCHEMA <database>.<schema> TO ROLE <role>` | [Before you start](/docs/sql/semantic-views-from-ossie-yaml#before-you-start) |

## Roles and access

| Statement | More |
| --- | --- |
| `USE ROLE <role>` | Switches your session to another of your roles. Run it on its own. See [Use the SQL worksheet](/docs/sql/sql-workspace#switch-role-from-sql). |
| `SHOW ROLES [LIKE '<pattern>']`, `CREATE ROLE [IF NOT EXISTS] <role> [COMMENT = '<text>']`, `DROP ROLE [IF EXISTS] <role>`, `GRANT ... TO ROLE`, `REVOKE ... FROM ROLE`, `SHOW GRANTS` | [Roles](/docs/access-control/roles) |

## Session and query history

| Statement | What it does |
| --- | --- |
| `USE SCHEMA <database>.<schema>`, `USE DATABASE <database>` | Chooses the current schema or database for short names. |
| `DESCRIBE SESSION` | Shows who you are, your active role and your current database and schema. |
| `SHOW QUERIES [LIMIT <n>]` | Lists your recent statements, newest first, with their state, error code and counts. Never their text. A statement still waiting for a free slot shows as `queued`, and `CANCEL QUERY` can stop it. |
| `DESCRIBE QUERY '<query ID>'`, `CANCEL QUERY '<query ID>'` | Shows or stops one statement. For direct Parquet scans, bytes read include the blocks fetched from storage. A scan served entirely from cache can return rows with zero bytes read. |

```sql
USE SCHEMA lake.sql_demo;
DESCRIBE SESSION;
```

## Statements LakeSpace refuses

Statements of other databases are refused before anything runs. Use the
LakeSpace statement instead:

| You wrote | Message | Write instead |
| --- | --- | --- |
| `DUPLICATE KEY`, `DISTRIBUTED BY`, `PROPERTIES (...)` | `duplicate is not a LakeSpace table clause` | The columns and `PARTITION BY (...)`. |
| `CREATE MATERIALIZED VIEW` | `there is no materialized view` | `CREATE DYNAMIC TABLE`. |
| `TRUNCATE TABLE` | `TRUNCATE is not a LakeSpace statement` | `DELETE FROM <table>`. |
| `USE <database>` | `USE names the kind` | `USE SCHEMA <database>.<schema>` or `USE DATABASE <database>`. |
| `DESC <table>` | `LAKESPACE_SYNONYM_NOT_ALLOWED` | `DESCRIBE <kind> <name>`, or `SHOW COLUMNS IN TABLE <name>`. |
| `LOAD LABEL ...` (Broker Load) | `load is not a LakeSpace statement` | `COPY INTO <table> FROM @<stage>`, or a pipe; see [Moving from Broker Load](/docs/sql/load-files-with-broker-load). |
| `BACKUP`, `RESTORE`, `CREATE REPOSITORY` | `backup is not a LakeSpace statement` | `UNDROP TABLE` and time travel; see [Protect and restore data](/docs/administration/backup-and-restore). |
| `CREATE ROUTINE LOAD` | `Routine load is retired on the LakeSpace engine` | `COPY INTO` or a pipe. |
| `INSERT INTO FILES(...)`, `SELECT ... INTO OUTFILE`, `EXPORT TABLE` | | `COPY INTO @<stage>/<folder>/`. |
| `SELECT ... FROM FILES(...)` | | `SELECT ... FROM @<stage>/<path> (FORMAT => (...))`. |
| `FILE_FORMAT = (...)` | `file_format is not a LakeSpace property` | `FORMAT = (...)`. |
| `NOW()`, `GROUP_CONCAT`, `DATE_FORMAT` and other function names from other databases | `now is not LakeSpace SQL` | The function the hint names; see [Common functions](/docs/sql/querying-data#common-functions). |
| `DATETIME`, `JSON`, `STRING` and other type names | `datetime is not a LakeSpace type` | The type the message names; see [Column types](/docs/sql/databases-and-tables#column-types). |

Some statements are refused for everyone, whatever their role:

| Statement | Message |
| --- | --- |
| `DROP ROLE ACCOUNTADMIN`, `ALTER ROLE ACCOUNTADMIN ...`, `REVOKE ... FROM ROLE ACCOUNTADMIN` | `ACCOUNTADMIN is a protected role` |
| `DROP USER root` | `root is a protected user` |
