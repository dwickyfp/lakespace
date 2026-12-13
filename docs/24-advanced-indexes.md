# Module 24: Advanced Indexes

> Status of secondary indexes (inverted, bitmap, N-Gram bloom filter) on
> LakeSpace, and what to use instead.

---

## Status: not available

LakeSpace tables are managed Iceberg v3 tables, and the LakeSpace SQL
grammar has no index DDL: `CREATE INDEX`, `ALTER TABLE … ADD INDEX` /
`DROP INDEX`, `DROP INDEX … ON` and `SHOW INDEX` are not LakeSpace
statements, and there is no full-text search predicate (`MATCH`, `MATCH_ANY`,
`MATCH_ALL`).

## What LakeSpace uses instead

| Need | On LakeSpace |
|------|--------------|
| Prune data on a column | Partition the table with an Iceberg partition transform; queries skip files by partition and by the column statistics Iceberg keeps per file. |
| Compact or re-sort existing files | `ALTER TABLE … OPTIMIZE [STRATEGY = SORT]` ([Compaction Manager](26-compaction-manager.md)). `CLUSTER BY` is in the grammar but refused today. |
| Keyword or substring search | `LIKE` / `ILIKE` and string functions in the `WHERE` clause. There is no relevance ranking. |

## Index API

There is no index API and no index management page in the Console.
