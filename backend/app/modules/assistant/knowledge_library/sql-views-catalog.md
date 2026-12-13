# Databases, catalogs, views and materialized views

Keywords: sql-views-catalog, database, schema, catalog, view, materialized view, mv, refresh, external, iceberg, hive.

LakeSpace has databases containing schemas containing tables and views. Name
an object as database.schema.name, schema.name or name. External catalogs
appear as databases. Do not invent schemas that are not in the catalog.

```sql
CREATE DATABASE IF NOT EXISTS analytics;
SHOW DATABASES;
SHOW TABLES FROM analytics;
SELECT TABLE_NAME FROM information_schema.views
WHERE TABLE_SCHEMA = 'analytics' ORDER BY TABLE_NAME;
SHOW CREATE TABLE analytics.orders;
CREATE VIEW analytics.order_totals AS
SELECT customer_id, SUM(amount) AS total
FROM analytics.orders GROUP BY customer_id;
SHOW CREATE VIEW analytics.order_totals;
DROP VIEW IF EXISTS analytics.order_totals;
```

List SQL views with `SHOW VIEWS IN SCHEMA db.schema`.
`SHOW CREATE VIEW db.view_name` inspects one view's definition.

A view stores a query; it is not refreshed like a materialized view. For an
asynchronous materialized view, choose explicit distribution and refresh:

```sql
CREATE MATERIALIZED VIEW analytics.order_totals_mv
DISTRIBUTED BY HASH(customer_id)
REFRESH MANUAL
AS SELECT customer_id, SUM(amount) AS total
FROM analytics.orders GROUP BY customer_id;
REFRESH MATERIALIZED VIEW analytics.order_totals_mv WITH SYNC MODE;
SHOW MATERIALIZED VIEWS FROM analytics;
```

Without synchronous refresh completion, inspect information_schema.task_runs
before claiming the MV is updated. A synchronous rollup MV has different
restrictions; do not mix its creation form with asynchronous MV options.

External catalogs are added with Add catalog; their connection properties
and secrets belong to protected configuration. Do not produce live storage credentials or expose
backend storage names/paths. Use LakeSpace's named storage connections and @stage
for user file operations. Catalog/table privileges remain caller-scoped.

LakeSpace Semantic Views are governed application objects, separate from SQL views
and materialized views. create_semantic_view validates and publishes them.
Do not invent CREATE SEMANTIC VIEW SQL or claim CREATE VIEW publishes a semantic
model for an agent. A published view does not grant access to its source tables.

