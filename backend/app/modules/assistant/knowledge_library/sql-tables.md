# Tables, schema changes and DML

Keywords: sql-tables, create table, tabel, columns, insert, update, delete, upsert, merge, ctas, alter table, partition, distribution, cluster by, insert overwrite, transaction.

Every LakeSpace table is a managed Iceberg table: columns with LakeSpace types,
optional `PARTITION BY (...)` transforms, and the properties `COMMENT` and
`RETENTION`. There is no key model, `DISTRIBUTED BY`, `BUCKETS`,
`PROPERTIES (...)`, `DUPLICATE KEY` or `ENGINE` clause, and no uniqueness is
enforced. Load create-table for the column types and partition transforms.

```sql
CREATE TABLE analytics.sales.accounts (
  account_id BIGINT NOT NULL,
  name VARCHAR(200),
  balance DECIMAL(18,2)
);
INSERT INTO analytics.sales.accounts (account_id, name, balance)
VALUES (1, 'Example account', 10.00);
UPDATE analytics.sales.accounts SET balance = 20.00 WHERE account_id = 1;
DELETE FROM analytics.sales.accounts WHERE account_id = 1;
```

INSERT always adds rows; it never replaces a row with the same id. Name the
target columns and align the SELECT expressions; `INSERT INTO t BY NAME SELECT
...` matches columns by name. `INSERT OVERWRITE INTO t SELECT ...` replaces all
rows at once. `UPDATE ... FROM other WHERE ...` and `DELETE ... USING other
WHERE ...` use another table. For an upsert use MERGE INTO: a matched row takes
the first WHEN MATCHED clause whose condition holds, there may be one WHEN NOT
MATCHED clause, and each target row may match at most one source row:
MERGE INTO analytics.sales.accounts AS t USING crm.public.accounts AS s
ON t.account_id = s.id
WHEN MATCHED THEN UPDATE SET name = s.name
WHEN NOT MATCHED THEN INSERT (account_id, name) VALUES (s.id, s.name);
`UPDATE ALL BY NAME` and `INSERT ALL BY NAME` copy columns by name. MySQL
`ON DUPLICATE KEY UPDATE` and `REPLACE INTO` are not LakeSpace SQL.

CTAS: CREATE TABLE analytics.sales.copy_accounts AS SELECT * FROM
analytics.sales.accounts; creates and loads in one step. `CREATE TABLE ...
CLONE analytics.sales.accounts` copies a table without copying its data. `LIKE`
is not a CREATE TABLE form.

ALTER TABLE analytics.sales.accounts ADD COLUMN status VARCHAR(20);
ALTER TABLE analytics.sales.accounts RENAME COLUMN status TO account_status;
ALTER TABLE analytics.sales.accounts ALTER COLUMN name SET DATA TYPE VARCHAR(300);
ALTER TABLE analytics.sales.accounts RENAME TO accounts_v2;
A rename keeps the table in its schema. A column type changes in place only by
a widening such as INT to BIGINT; otherwise rebuild with CREATE TABLE ... AS
SELECT.

DROP TABLE IF EXISTS analytics.sales.accounts; removes a table and asks for
confirmation; UNDROP TABLE brings it back within its retention. `TRUNCATE
TABLE` is not LakeSpace SQL: DELETE FROM a table without WHERE empties it and
also asks for confirmation. Never use a destructive workaround for a syntax
error. BEGIN ... COMMIT groups changes to one table; outside a transaction a
multi-statement batch stops at its first error and earlier statements stay.

Daily partitioning is `PARTITION BY (DAY(event_time))`; YEAR, MONTH, HOUR,
BUCKET(n, col) and TRUNCATE(n, col) are the other transforms. Partitions are
created as data arrives; there are no fixed range partitions. Partitioning
and clustering (`ALTER TABLE t CLUSTER BY (col)`) depend on the access
pattern; ask for it before choosing. LakeSpace manages its own control
metadata through product services. Never write internal metadata tables
through user SQL.
