# Module 03: Catalog Explorer

> Hierarchical browser for databases, schemas, tables, columns, other database objects and external catalogs.

---

## Navigation Tree

```
DATALAKE                      ← a LakeSpace database
├── bronze                    ← schema
│   ├── Tables/
│   ├── Views/
│   ├── Functions/
│   ├── Stages/
│   ├── Streams/
│   ├── Tasks/
│   └── Pipes/
├── silver/
└── gold/
crm_postgres                  ← an external catalog (PostgreSQL, Snowflake or StarRocks connection)
└── ...
```

## Visibility

The tree and every detail page show only what the signed-in user's active role
can list in the engine. The backend opens the caller's own LakeSpace gateway
session under that role: a Flight SQL table listing says which tables and views
exist, and the gateway's `SHOW` statements describe the rest. The gateway
filters every answer with the policy store, and nothing is read on a service or
system connection. Gateway databases are the tree's catalogs and their schemas
its databases, as three-part names (`database.schema.table`) read them. A
database or object the caller cannot list answers `404`, so its stages, tasks,
and pipes do not appear either.

The caller's listings are reused for `CATALOG_VISIBILITY_CACHE_SECONDS`
(default 60) in Redis, partitioned by principal, active role, and
security-context version. A role switch never reads another role's answer, and
an access change made through LakeSpace, or a catalog create/alter/drop/refresh,
retires every cached answer at once. A grant or policy changed outside
LakeSpace shows up once the short TTL passes.

## LakeSpace Catalog store

Descriptions come from the LakeSpace Catalog store in PostgreSQL
(`lakespace_meta.catalog_catalogs`, `catalog_objects`, `catalog_columns`,
`catalog_sync_runs`), never visibility:
an object the caller can list but the store has not seen yet still appears,
by name only. A control-plane loop syncs every engine catalog every
`CATALOG_SYNC_INTERVAL_SECONDS` (default 300), records catalogs created in raw
SQL with `source = engine`, and marks vanished objects with `dropped_at`
instead of deleting them. External tables therefore show their columns, read
from the store (`GET /explorer/databases/{db}/tables/{table}?catalog=<name>`).

The catalog page shows when metadata was last synced. A role in
`ACCOUNTADMIN`, `SECURITYADMIN`, or `security_admin` also gets **Refresh
metadata**, which syncs that catalog at once; every refresh and every refusal
is written to the audit log (`action = REFRESH_METADATA`).

The API lives at `/api/v1/catalog`:

| Endpoint | Purpose |
|---|---|
| `GET /catalogs` | Catalogs the caller can list, with sync status |
| `GET /catalogs/{name}` | Detail with the redacted `SHOW CREATE CATALOG` |
| `POST`, `PATCH`, `DELETE /catalogs[/{name}]` | Create, alter, drop, run as the caller |
| `POST /catalogs/refresh`, `POST /catalogs/{name}/refresh` | Sync now (security admin) |
| `GET /catalogs/{name}/sync-runs` | Recent syncs, errors redacted |
| `GET /catalogs/{name}/databases/{db}/objects[/{object}/columns]` | Listed objects and stored columns |

## Business metadata, search, and lineage

Every catalog, database, table, view, materialized view, and column the sync
sees gets a **securable id** in `lakespace_meta.catalog_securables`. Tags
(`config_object_tags`), the business description, owner, and column
classification (`catalog_annotations`), lineage edges, and links from Semantic
Views and entities (`catalog_securable_links`) attach to that id, not to a
name. LakeSpace's own gateway databases are not harvested: a name the store
does not hold yet is answered from the caller's gateway session, and the first
change to it registers its securable, so a table created in a worksheet can be
tagged at once. When an object disappears from its source, the next
sync marks it `dropped_at`; it keeps its id, tags, and lineage and shows as
dropped. If it comes back under the same name, it is live again with the same
id.

**Who sees what.** Every read is cut by what the caller's own engine session
lists under the active role, exactly like the tree: a table or column whose
relation the role cannot list never appears in a page, a search result, a
lineage edge, or the assistant's `catalog_search` tool. A dropped object no
longer exists in the engine, so only an active security-admin role
(`ACCOUNTADMIN`, `SECURITYADMIN`, `security_admin`) sees it. LakeSpace keeps no
permission table of its own.

**Who may change what.** Tags, the description, and a column's classification
can be changed by a security-admin role, or, for a live table, view, or
materialized view and its columns, by an active role that the policy store
grants `ALTER` or `ALL` on that relation. The owner is set by security admins only. Every change
and every refusal is written to the audit log (`event_type = CATALOG`, actions
`SET_TAG`, `UNSET_TAG`, `ANNOTATE`) with the object's name and the field
changed. The audit row never holds a tag value or the description text. The
classification is advisory: the gateway's masking and row access policies
still decide what a query returns.

**Search** (`GET /api/v1/catalog/search`) matches names, columns, tag keys
and values, descriptions, source comments, owners, and classifications. In the
Explorer header, type a word, `tag:pii`, or `tag:pii=email`; choosing a result
opens it in the tree.

**Lineage** comes from the gateway: each write records the tables, stages,
and external Iceberg tables the statement read, and the lineage page shows those
edges as the caller's role may see them, together with historical edges
frozen at the W5 cutover.

**Semantic Views and entities** keep their stored dataset and relation names;
`catalog_securable_links` records which securable each one uses (the active
version of a Semantic View, or its newest while none is active). A table page
lists the Semantic Views and entities that use it, filtered by their own
listing rules.

| Endpoint | Purpose |
|---|---|
| `GET /search?q=&tag=&type=&include_dropped=&limit=` | Search; `include_dropped` applies to security admins |
| `GET /objects/resolve?catalog=&database=&object=&column=` | The securable a name points at |
| `GET /objects/{id}` | Detail with columns, tags, description, owner, dependents, and whether the role may edit |
| `GET`, `PUT /objects/{id}/tags`, `DELETE /objects/{id}/tags/{key}` | Read, set, and remove tags |
| `PATCH /objects/{id}/annotations` | Description, owner, classification (`PUBLIC`, `INTERNAL`, `CONFIDENTIAL`, `RESTRICTED`) |
| `GET /objects/{id}/lineage` | Upstream and downstream relations the caller can see |

In Studio and the assistant, the read-only `catalog_search` tool searches the
same metadata or describes one relation (columns, tags, classifications,
lineage, dependents) as the caller. Its output marks tags and descriptions as
text written by people, not instructions and not evidence of data values.

Tags from before LakeSpace Catalog, keyed by a `db.table[.column]` name and
kept as `CONFIG_OBJECT_TAGS_LEGACY`, are mapped to securable ids by the
one-shot metadata import, not when the backend starts.

## Supported Objects per Level

The explorer runs discovery statements on the caller's gateway session, so it
shows only what the active role may see. The full discovery grammar is in
[DDL, discovery and session grammar](architecture/native-engine/grammar/ddl.md),
section 7. External sources are covered in
[external catalogs](10-external-catalogs.md).

| Level | Discovery | Change |
|-------|-----------|--------|
| Database | `SHOW DATABASES`, `DESCRIBE DATABASE <name>` | `CREATE DATABASE`, `DROP DATABASE`, `USE DATABASE` |
| Schema | `SHOW SCHEMAS [IN DATABASE <db>]`, `DESCRIBE SCHEMA <name>` | `CREATE SCHEMA`, `DROP SCHEMA`, `USE SCHEMA` |
| Table | `SHOW TABLES`, `SHOW COLUMNS IN TABLE <name>` | `CREATE TABLE`, `ALTER TABLE`, `DROP TABLE` |
| View | `SHOW VIEWS` | `CREATE VIEW`, `DROP VIEW` |
| Dynamic table | `SHOW DYNAMIC TABLES`, `DESCRIBE DYNAMIC TABLE <name>` | `CREATE DYNAMIC TABLE`, `ALTER DYNAMIC TABLE`, `DROP DYNAMIC TABLE` |
| Stream, task | `SHOW STREAMS`, `SHOW TASKS`, `DESCRIBE STREAM`, `DESCRIBE TASK` | See [task manager](08-task-manager.md) |
| Column | `SELECT * FROM information_schema.columns WHERE table_name = '<name>'` | `ALTER TABLE ... ADD`, `DROP`, `RENAME COLUMN` |

`SHOW <kind>` returns the rows of the matching `information_schema` view.
LakeSpace has no materialized views; `CREATE MATERIALIZED VIEW` is refused
with a hint to use `CREATE DYNAMIC TABLE`. `DESC` is not accepted as a short
form of `DESCRIBE`.

---

## LakeSpace Addition: Stages

In addition to tables, views, and functions, each database.schema shows:

```
├── Tables/
├── Views/
├── Functions/
└── Stages/          ← LakeSpace custom object
    ├── stage1/
    │   ├── file1.csv
    │   └── data/
    │       └── file2.parquet
    └── stage2/
```

A stage is an object of its schema in the engine catalog, in the same name
space as its tables. Its files are listed with `LIST @stage` on the caller's
gateway session, which needs `READ` on the stage and never shows a storage
location.
