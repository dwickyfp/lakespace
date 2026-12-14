# Workspaces, Database Explorer, and database objects

Keywords: home, workspace, workspaces, SQL worksheet, editor, query, database explorer, catalog, schema, table, view, dynamic table, function, external catalog, partition, clustering, indexes, index.

Home at `/` is the LakeSpace console dashboard and starting point for warehouse work. It is separate from user-created Dashboards.

Workspaces (Data Management → Workspaces) is LakeSpace's SQL editing and result surface. Users write LakeSpace SQL, run it as their active role, inspect results and history, and work with saved queries. MySQL clients run the same LakeSpace SQL with the same checks. `@stage` references are LakeSpace SQL that the engine resolves. Astro can draft SQL without executing; a read-only query needs the authorized `query_execute` tool.

Database Explorer (Data Management → Database Explorer) is the object browser. It navigates catalogs, databases, schemas, tables, columns, views, dynamic tables, streams, pipes, stages, tasks, functions, and supported LakeSpace Intelligence metadata. A LakeSpace table is a managed Iceberg table: it has columns, optional partition transforms such as `DAY(ts)` or `BUCKET(16, id)`, and optional clustering columns; there is no key model or distribution clause. A view stores a query; a dynamic table stores a query's results and refreshes them within its target lag. Functions extend SQL: built-in functions, the `AI_*` functions, and user functions made with `CREATE FUNCTION`. External Catalogs expose connected sources such as PostgreSQL or Snowflake through the LakeSpace engine; they show the objects their source has and are administered from Explorer rather than a separate top-level sidebar entry.

LakeSpace tables have no database indexes. Partitioning, clustering and table maintenance (`ALTER TABLE ... OPTIMIZE`) are the ways to speed up selected query patterns. AI Search Indexes are separate managed Intelligence objects with their own versions and relevance evaluation; creating a table never creates an AI Search Index.

The SQL Workspace and Explorer show objects only within the user's effective privileges. A feature described in a design document may still depend on deployment configuration; use live schema tools for claims about actual objects.

