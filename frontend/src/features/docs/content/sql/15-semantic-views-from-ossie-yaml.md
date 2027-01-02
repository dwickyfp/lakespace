---
title: Semantic views from Ossie YAML
description: Check and publish an Apache Ossie model, query its metrics in SQL, and export the view as YAML.
---

## What it is

[Apache Ossie](https://github.com/apache/ossie) is an open format for semantic
models: the tables a model reads, how they join, and the business fields and
metrics defined on them. LakeSpace reads and writes Ossie **0.1.1**, so a
model written for another tool becomes a LakeSpace
[semantic view](/docs/ai-ml/semantic-views), and a LakeSpace view can be
taken to another tool.

Two system procedures do this in SQL:

- `SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML` checks an Ossie YAML and
  creates one semantic view from it.
- `SYSTEM$READ_OSSIE_YAML_FROM_SEMANTIC_VIEW` returns a semantic view as Ossie
  YAML.

The same actions are on the **Semantic Views** page as **Import Ossie YAML**
and **Export Ossie YAML**.

## Before you start

To create a view, your active role needs:

- the **CREATE SEMANTIC VIEW** privilege on the schema the view goes into (or
  ownership of that schema), and **USAGE** on its database and schema;
- read access to every table the model names as a `source`.

To query an existing view, you need access to its live version. Your active
role needs **USAGE** on the database and schema and **SELECT** on every source
the model names, even if your query uses only one metric. Row access policies
and column masks apply before LakeSpace groups rows and calculates totals.

An administrator grants the privilege like this:

```sql no-run
GRANT CREATE SEMANTIC VIEW ON SCHEMA retail.public TO ROLE analyst;
```

## Syntax

```sql no-run
CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML(
  '<database>.<schema>',
  $$<Ossie YAML>$$
  [, <validate_only> ]
);

CALL SYSTEM$READ_OSSIE_YAML_FROM_SEMANTIC_VIEW('<database>.<schema>.<view>');
```

- The first argument is where the view is created. The view's name is the
  `name` of the semantic model in the YAML.
- Put the YAML between `$$` and `$$` so its quotes and line breaks are kept.
- `validate_only` is `TRUE` or `FALSE` (the default). With `TRUE` every check
  runs, including your privileges and your access to each table, and nothing
  is created.
- Each procedure returns one row: `status` for create, `ossie_yaml` for read.
- Run the procedures in the SQL worksheet, a notebook or a
  [MySQL client](/docs/sql/mysql-clients).

## Example

Create two small tables for the model to read:

```sql
CREATE TABLE retail.public.stores (store_id BIGINT NOT NULL, region VARCHAR);
INSERT INTO retail.public.stores VALUES (1, 'north'), (2, 'south');
CREATE TABLE retail.public.orders (order_id BIGINT NOT NULL, store_id BIGINT, amount DECIMAL(12, 2));
INSERT INTO retail.public.orders VALUES (10, 1, 25.00), (11, 1, 15.00), (12, 2, 40.50);
```

Check the model first. Nothing is created:

```sql
CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML('retail.public', $$
version: "0.1.1"
semantic_model:
  - name: store_revenue
    description: Order revenue by store region
    datasets:
      - name: orders
        source: retail.public.orders
        primary_key: [order_id]
        fields:
          - name: order_id
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: order_id
          - name: store_id
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: store_id
          - name: amount
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: amount
      - name: stores
        source: retail.public.stores
        primary_key: [store_id]
        fields:
          - name: store_id
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: store_id
          - name: region
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: region
            dimension:
              is_time: false
            label: Region
    relationships:
      - name: orders_to_stores
        from: orders
        to: stores
        from_columns: [store_id]
        to_columns: [store_id]
    metrics:
      - name: total_amount
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: SUM(orders.amount)
        description: Sum of order amounts
$$, TRUE);
```

```text
status
The Ossie YAML is valid for creating semantic view retail.public.store_revenue. No object has been created yet.
```

Run the same call without `TRUE` to create the view. It is checked and
published, so it can be queried at once:

```sql
CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML('retail.public', $$
version: "0.1.1"
semantic_model:
  - name: store_revenue
    description: Order revenue by store region
    datasets:
      - name: orders
        source: retail.public.orders
        primary_key: [order_id]
        fields:
          - name: order_id
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: order_id
          - name: store_id
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: store_id
          - name: amount
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: amount
      - name: stores
        source: retail.public.stores
        primary_key: [store_id]
        fields:
          - name: store_id
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: store_id
          - name: region
            expression:
              dialects:
                - dialect: ANSI_SQL
                  expression: region
            dimension:
              is_time: false
            label: Region
    relationships:
      - name: orders_to_stores
        from: orders
        to: stores
        from_columns: [store_id]
        to_columns: [store_id]
    metrics:
      - name: total_amount
        expression:
          dialects:
            - dialect: ANSI_SQL
              expression: SUM(orders.amount)
        description: Sum of order amounts
$$);
```

```text
status
Semantic view retail.public.store_revenue was successfully created from Ossie YAML.
```

## Query a semantic view

Use `SEMANTIC_VIEW` in the `FROM` clause of a `SELECT`. This query groups
orders by the store's region and calculates the published `total_amount`
metric for each group. The model supplies the join and the formula.

```sql
SELECT region, total_amount
FROM SEMANTIC_VIEW(
  retail.public.store_revenue
  DIMENSIONS stores.region
  METRICS total_amount
)
ORDER BY region;
```

| region | total_amount |
| --- | ---: |
| north | 40.00 |
| south | 40.50 |

The SQL worksheet and Arrow Flight SQL use the live version. On the
view's **Overview**, you can check the same result in **Explore the numbers**
by breaking down **total_amount** by **region**.

- Use `METRICS` alone for totals or `DIMENSIONS` alone for distinct combinations.
  List several names with commas. Qualify a name with its dataset when it
  could refer to more than one field.
- A `WHERE` inside the parentheses filters dimensions before aggregation.
  A `WHERE` outside filters the result, so it can test a calculated total.
- Choose public, additive metrics. SQL supports `SUM`, `COUNT`, `MIN`,
  `MAX`, `AVG` and arithmetic. Metrics with built-in filters, dependencies on
  other metrics or a preferred join path are unavailable in this form.
- Metrics from different base datasets are each totalled on their own, by
  the same dimensions, and then joined, so neither repeats the other's rows.
  A `WHERE` inside the parentheses needs metrics from one base dataset.
- Joins only go from a dataset to the one matching row of another: along a
  many-to-one relationship, against a one-to-many one, or either way along a
  one-to-one one. A dimension that only a join to several rows could reach
  is refused, because it would count a metric more than once.
- Each dataset must be reachable by one such path. When two paths reach it,
  whatever their length, the query stops with an ambiguous path error,
  because each path can give a different total. Remove one of the
  relationships from the model. Use the model's declared dimensions and
  metrics. Raw columns and `FACTS` are unavailable.
- A view can have up to 256 datasets for this SQL query. Each source must
  be a LakeSpace table or view that LakeSpace can identify at publication.

## Read the view back as Ossie YAML

```sql
CALL SYSTEM$READ_OSSIE_YAML_FROM_SEMANTIC_VIEW('retail.public.store_revenue');
```

The `ossie_yaml` column holds the whole model. Importing it again, in another
schema, creates the same view.

## Import and export on the Semantic Views page

1. Open **AI & ML → Semantic Views**, click **...** in the page header and
   choose **Import Ossie YAML...**.
2. Choose the **Database**, such as `retail.public`. The list shows every
   database your role can see, written `<catalog>.<database>`; the view is
   created in it.
3. Click **Upload file** to pick a `.yaml` file, or paste the YAML into
   **Ossie YAML**.
4. Click **Validate**. The result lists every error and warning with its
   place in the YAML, such as `semantic_model[0].datasets[1].source`.
5. When the check passes, click **Create**. The new view opens.

Changing the database or the YAML asks for a new **Validate** before
**Create**.

To export, open a view and click **Export Ossie YAML** in its header. The
file, named `<view>.ossie.yaml`, holds the live version. A view with no
live version yet exports its latest version to the people who can edit it.

## How Ossie maps onto a semantic view

| Ossie | In the semantic view |
| --- | --- |
| `semantic_model` (exactly one) | The view: `name`, `description`, `ai_context` |
| `datasets` | Its tables: `source` (a table or view, `database.schema.table`), `primary_key`, `unique_keys`, `description`, `ai_context` |
| `fields` | Its fields; a field with `dimension` is a breakdown, and `is_time: true` makes it a date breakdown. `label` is kept. |
| `relationships` | Its joins, each from many rows of `from` to one row of `to` |
| `metrics` | Its metrics |
| `expression.dialects` | The `ANSI_SQL` expression is the one LakeSpace runs |

Settings only LakeSpace has, such as filters, a metric's format or a
dataset's grain, are exported in one `custom_extensions` entry per item with
`vendor_name: COMMON` and a `lakespace` key, so an import gives them back.

## Limits and errors

A problem is never skipped. Errors stop the call and nothing is created.
Warnings are listed after the `status` (and in the dialog), and the fields
they name are kept in the view. If the view is created but its check or
publication then fails, it stays a draft, and the `status` says so and why.

| What | Reported as |
| --- | --- |
| A key Ossie 0.1.1 does not define | Error naming the key and its place |
| More than one model in `semantic_model` | Error at `semantic_model[1]`: one call creates one view |
| A model written without the `semantic_model` list | Error at `semantic_model` |
| An expression with no `ANSI_SQL` entry | Error at its `expression.dialects` |
| Another dialect (`SNOWFLAKE`, `DATABRICKS`, `TABLEAU`, `MDX`, `MAQL`) beside `ANSI_SQL` | Warning; kept and exported again, not run |
| A `source` that is a SQL query | Error: name a table or view |
| A `custom_extensions` entry of another vendor | Warning; kept and exported again, not used |
| A `version` other than `0.1.1` | Error at `version` |
| A table your role cannot read | Error at that dataset's `source` |
| A view of the same name in the schema | Error at `semantic_model[0].name`; the view is not replaced |

A call that fails stops with the error code `procedure_refused` and lists up
to 20 problems, each as `<place in the YAML>: <message>`:

```sql fails=procedure_refused
CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML('retail.public', $$
version: "0.1.1"
semantic_model:
  - name: big_orders
    datasets:
      - name: orders
        source: SELECT * FROM retail.public.orders WHERE amount > 20
$$, TRUE);
```

A role without **CREATE SEMANTIC VIEW** on the schema gets: `The active role
may not create a semantic view in retail.public; it needs CREATE SEMANTIC VIEW
on the schema`. A schema that does not exist, or that your role cannot see,
gets: `The schema retail.missing does not exist, or the active role cannot see
it`.

Arrow Flight SQL supports the `SELECT` above. It returns
`LAKESPACE_FEATURE_UNSUPPORTED` for the two `CALL` procedures. Run those in
the SQL worksheet, a notebook or a MySQL client.

## When a source changes

Publishing records which tables the view uses. SQL follows a renamed table.
Dropping that table and creating another with the same name leaves the
published version unable to query the replacement.

Older versions that recorded only table names also cannot run through
`SEMANTIC_VIEW`. Ask the owner to review the sources and
[publish a new version](/docs/ai-ml/semantic-views#check-and-publish).
