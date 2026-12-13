# SELECT, joins, CTEs, windows and expressions

Keywords: sql-select, select, join, cte, with, window, ranking, row_number, tanggal, date, agregasi, json, array, subquery, union, pivot.

LakeSpace SQL: SELECT clauses follow FROM, WHERE, GROUP BY, HAVING, ORDER BY,
LIMIT. Use single quotes for strings and double quotes for identifiers that need
quoting. Names are database.schema.table; a two-part name is schema.table in the
current database, and an unqualified name resolves in the current database's
`public` schema. Confirm names and types with DESCRIBE TABLE when executing real
queries.

```sql
WITH totals AS (
  SELECT customer_id, SUM(amount) AS revenue
  FROM analytics.orders
  WHERE order_date >= DATE '2026-01-01' AND order_date < DATE '2027-01-01'
  GROUP BY customer_id
)
SELECT c.customer_name, t.revenue
FROM totals t JOIN analytics.customers c ON c.customer_id = t.customer_id
ORDER BY t.revenue DESC LIMIT 10;
```

A LEFT JOIN preserves left rows; filters on the right table in WHERE can remove
unmatched rows. Use ON for right-side restrictions when preserving unmatched rows.
Window functions operate after grouping and keep rows. Filter window results
with QUALIFY, or through a subquery:

```sql
SELECT customer_id, order_id, amount
FROM (
  SELECT customer_id, order_id, amount,
         ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY amount DESC, order_id) AS rn
  FROM analytics.orders
) ranked WHERE rn <= 3;
```

Dates: the unit is a bare word and comes first: DATE_TRUNC(MONTH, order_date),
DATE_PART(DAY, order_date), DATE_ADD(DAY, 7, order_date), DATE_DIFF(DAY,
start_date, end_date), LAST_DAY(order_date), CURRENT_DATE, CURRENT_TIMESTAMP.
Compare with typed values such as DATE '2026-05-03'; text is not turned into a
date by itself. Prefer half-open timestamp ranges to avoid losing the last
day's rows. TO_VARCHAR(d) formats and TO_DATE(text) parses. The session's
TIMEZONE setting sets the zone TIMESTAMPTZ values show in.
Use CAST(x AS DECIMAL(18,2)) or x::DECIMAL(18,2), TRY_CAST, COALESCE(x, 0),
NULLIF(denominator, 0), IFF(condition, a, b), CASE WHEN ... THEN ... ELSE ... END.
LISTAGG(name, ', ') WITHIN GROUP (ORDER BY name) joins text from many rows. COUNT(*) counts rows; COUNT(column) excludes NULL.
SUM and AVG ignore NULL; an empty input may produce NULL, not zero.

JSON lives in VARIANT columns: payload:user::VARCHAR reads a field and casts
it, GET_PATH(payload, 'a.b') is the same as payload:a.b, PARSE_JSON(text) makes
a VARIANT, TO_JSON(v) makes text. Arrays support ARRAY_SIZE, ARRAY_CONTAINS
and FLATTEN. Distinct values use SELECT DISTINCT;
UNION removes duplicates while UNION ALL preserves them. Use EXISTS for
semi-join intent and NOT EXISTS when NULL makes NOT IN misleading.

Each function has one name; another database's spelling is refused with a
hint: NOW() is CURRENT_TIMESTAMP, NVL and IFNULL are COALESCE, GROUP_CONCAT is
LISTAGG, DATEDIFF is DATE_DIFF, DATE_FORMAT is TO_VARCHAR, YEAR(d) is
DATE_PART(YEAR, d), SUBSTR is SUBSTRING. Backtick identifiers, LIMIT a, b and
the -> JSON operator are not LakeSpace SQL; write "name", LIMIT n OFFSET m and
v:field. Do not assume Snowflake TABLE(GENERATOR()) or warehouse commands. Do
not promise recursive CTE support without checking. EXPLAIN shows a plan
without running the query.

