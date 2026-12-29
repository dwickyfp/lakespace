# Databases, catalogs, views and dynamic tables

Keywords: sql-views-catalog, database, schema, catalog, view, dynamic table, target lag, refresh, stream pipeline, incremental, external, iceberg, postgres, snowflake, semantic view.

LakeSpace has databases containing schemas containing tables and views. Name
an object as database.schema.name, schema.name or name. External catalogs
appear as databases. Do not invent schemas that are not in the catalog.

```sql
CREATE DATABASE IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS analytics.sales;
SHOW DATABASES;
SHOW TABLES IN analytics.sales;
SELECT name, owner_role, created_at, comment
FROM analytics.information_schema.tables
WHERE schema_name = 'sales' ORDER BY name;
CREATE VIEW analytics.sales.order_totals AS
SELECT customer_id, SUM(amount) AS total
FROM analytics.sales.orders GROUP BY customer_id;
SHOW VIEWS IN SCHEMA analytics.sales;
DESCRIBE VIEW analytics.sales.order_totals;
DROP VIEW IF EXISTS analytics.sales.order_totals;
```

`CREATE OR REPLACE VIEW` changes a view's query and keeps its grants. A view
runs as the reader, whose grants, row filters and masks apply. `SHOW CREATE`,
`ALTER VIEW ... AS` and `CREATE MATERIALIZED VIEW` are not LakeSpace SQL; use
`DESCRIBE VIEW`, `CREATE OR REPLACE VIEW` and a dynamic table.

A dynamic table stores a query's results and refreshes them so they are never
older than its target lag:

```sql
CREATE DYNAMIC TABLE analytics.sales.order_totals_dt
  TARGET_LAG = 1 HOUR
AS SELECT customer_id, SUM(amount) AS total
FROM analytics.sales.orders GROUP BY customer_id;
ALTER DYNAMIC TABLE analytics.sales.order_totals_dt REFRESH;
SHOW DYNAMIC TABLES IN SCHEMA analytics.sales;
DESCRIBE DYNAMIC TABLE analytics.sales.order_totals_dt;
```

Reading it is refused until its first refresh finishes. It is read-only; only
refreshes change it. `ALTER DYNAMIC TABLE ... SUSPEND` and `RESUME` pause and
restart refreshes. `DESCRIBE DYNAMIC TABLE` shows the state and time of the
last refresh; check it before claiming the rows are current. A view or dynamic
table cannot read a stage.

`CREATE STREAM PIPELINE INTO <target> [PRIMARY KEY (...)] AS <query>` keeps
a read-only target equal to the query, applying only the rows each source
commit changes (`refresh_mode` grouped, keyed, incremental or full in
`DESCRIBE STREAM PIPELINE`). It needs `CREATE DYNAMIC TABLE`; sources are
tables in the same database. See the Stream pipelines docs page.

External catalogs are added with Add catalog (PostgreSQL, Snowflake or
StarRocks sources); their connection properties and secrets belong to
protected configuration. Do not produce live storage credentials or expose
backend storage names or paths. Use @stage for user file operations.
Catalog and table privileges remain caller-scoped.

LakeSpace Semantic Views are governed objects, separate from SQL views.
create_semantic_view validates and publishes them, and
`CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML('<database>.<schema>', $$<yaml>$$)`
creates one from Ossie YAML. The `CREATE SEMANTIC VIEW` statement and
`SEMANTIC_VIEW(...)` queries are not available yet. Do not claim CREATE VIEW publishes a semantic
model for an agent. A published view does not grant access to its source tables.
