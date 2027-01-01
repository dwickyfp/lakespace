---
title: Query data with SELECT
description: Filter, sort, join, group, and summarize data with SELECT, including CTEs, window functions, JSON values and common functions.
---

## What it is

`SELECT` reads data. It never changes anything, so you can experiment freely.
The examples on this page use the tables `customers`, `orders` and `events`
created in [Create schemas and tables](/docs/sql/databases-and-tables).

## Before you start

- Run the examples on [Create schemas and tables](/docs/sql/databases-and-tables)
  first. The results below assume that you have not yet run the examples on
  [Add, change, and delete rows](/docs/sql/changing-data).
- Your active role needs `SELECT` on the tables you query. Row filters and
  column masks on a table apply to what you read.

## Filter and sort

```sql
USE SCHEMA lake.sql_demo;

SELECT name, city
FROM customers
WHERE city = 'Jakarta'
ORDER BY name;
```

```text
name   city
Ana    Jakarta
Citra  Jakarta
```

Skip rows and limit how many come back:

```sql
SELECT order_id FROM orders ORDER BY amount DESC LIMIT 2 OFFSET 1;
```

```text
order_id
101
102
```

Write "not equal" as `<>`, and text in single quotes. Dates and times are
compared with typed values such as `DATE '2026-05-03'`; text is not turned
into a date by itself:

```sql
SELECT order_id, amount
FROM orders
WHERE order_date >= DATE '2026-05-03' AND customer_id <> 4
ORDER BY order_id;
```

## Join tables

An inner join keeps rows that match in both tables. `GROUP BY` and `HAVING`
summarize the result:

```sql
SELECT c.name, COUNT(*) AS order_count, SUM(o.amount) AS total_spent
FROM customers c
JOIN orders o ON o.customer_id = c.customer_id
GROUP BY c.name
HAVING SUM(o.amount) > 50
ORDER BY total_spent DESC;
```

```text
name   order_count  total_spent
Citra  1            310.25
Ana    2            200.50
```

A left join keeps every customer, with empty values where nothing matches:

```sql
SELECT c.name, o.order_id
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.customer_id AND o.amount > 100
ORDER BY c.name;
```

```text
name   order_id
Ana    101
Budi   NULL
Citra  104
Dewi   NULL
```

You can also join to a table of another database by its full name,
`database.schema.table`, for example a database linked to a connected
source. See [Connections and external catalogs](/docs/data/connections-and-catalogs).

## Subqueries, CTEs, and UNION

A **CTE** (`WITH ...`) names a query so you can use it like a table:

```sql
WITH spend AS (
  SELECT customer_id, SUM(amount) AS total
  FROM orders
  GROUP BY customer_id
)
SELECT c.city, AVG(s.total) AS avg_spend
FROM spend s
JOIN customers c ON c.customer_id = s.customer_id
GROUP BY c.city
ORDER BY c.city;
```

```sql
SELECT name FROM customers
WHERE customer_id IN (SELECT customer_id FROM orders WHERE amount > 100)
ORDER BY name;

SELECT city FROM customers
UNION
SELECT 'Medan'
ORDER BY city;
```

`UNION` removes repeated rows. `UNION ALL` keeps them. Both match columns
by position. Use `UNION BY NAME` or `UNION ALL BY NAME` to match columns by name.

`INTERSECT` returns rows that appear in both queries. `EXCEPT` returns rows
that appear only in the first query. Both remove duplicates. Use these
operators without modifiers.

## Window functions

A **window function** computes a value for each row from related rows,
without collapsing them into groups:

```sql
SELECT order_id, customer_id, amount,
  RANK() OVER (ORDER BY amount DESC) AS amount_rank,
  SUM(amount) OVER (PARTITION BY customer_id ORDER BY order_date) AS running_total
FROM orders
ORDER BY order_id;
```

```text
order_id  customer_id  amount  amount_rank  running_total
101       1            120.00  2            120.00
102       1            80.50   3            200.50
103       2            42.00   4            42.00
104       3            310.25  1            310.25
105       4            15.00   5            15.00
```

`LAG` reads the previous row:

```sql
SELECT order_id, amount,
  LAG(amount) OVER (ORDER BY order_date, order_id) AS previous_amount
FROM orders
ORDER BY order_date, order_id;
```

Snowflake's window functions work too. `RATIO_TO_REPORT` gives each row's
share of its partition, `CONDITIONAL_TRUE_EVENT` counts the rows so far
where a condition holds, and `INTERPOLATE_FFILL` fills a missing value
with the one before it:

```sql
SELECT order_id, amount,
  RATIO_TO_REPORT(amount) OVER (PARTITION BY customer_id) AS share_of_customer,
  CONDITIONAL_TRUE_EVENT(amount > 100) OVER (ORDER BY order_id) AS large_orders_so_far,
  INTERPOLATE_FFILL(NULLIF(status, 'new')) OVER (ORDER BY order_id) AS last_other_status
FROM orders
ORDER BY order_id;
```

## Conditions

```sql
SELECT order_id,
  CASE WHEN amount >= 100 THEN 'large'
       WHEN amount >= 40 THEN 'medium'
       ELSE 'small' END AS size,
  IFF(amount > 100, 'review', 'ok') AS check_result
FROM orders
ORDER BY order_id;
```

## Join text from many rows

`LISTAGG` joins the values of a group into one text:

```sql
SELECT city, LISTAGG(name, ', ') WITHIN GROUP (ORDER BY name) AS names
FROM customers
GROUP BY city
ORDER BY city;
```

```text
city      names
Bandung   Budi
Jakarta   Ana, Citra
Surabaya  Dewi
```

## Read JSON values

A `VARIANT` column holds JSON values. Read a field with `:` and its name, and
cast it with `::` to use it as text or a number:

```sql
SELECT event_type,
  payload:user::VARCHAR AS user_name,
  payload:amount::DECIMAL(10,2) AS amount
FROM events
ORDER BY event_time;
```

```text
event_type  user_name  amount
login       ana        NULL
purchase    budi       120.00
```

A missing field reads as `NULL`. Field names are case-sensitive.
`GET_PATH(payload, 'user')` is the same as `payload:user`, and
`PARSE_JSON('{"a": 1}')` makes a `VARIANT` from text.

A field compared with a value is read as that value's type, so you can
filter without a cast. Equal JSON values match, group and count as one,
whatever order their keys were written in:

```sql
SELECT PARSE_JSON('{"qty": 2.5}'):qty > 2 AS more_than_two,
  PARSE_JSON('{"a": 1, "b": 2}') = OBJECT_CONSTRUCT('b', 2, 'a', 1) AS same_object,
  IS_INTEGER(PARSE_JSON('7')) AS whole_number;
```

```text
more_than_two  same_object  whole_number
true           true         true
```

- `ORDER BY` a `VARIANT` sorts booleans, then numbers by value, then text,
  then arrays and objects.
- `<` and `>` between two `VARIANT` values are refused: cast both, for
  example `a:qty::DOUBLE < b:qty::DOUBLE`.
- `IS_BOOLEAN`, `IS_INTEGER`, `IS_DECIMAL`, `IS_DOUBLE`, `IS_VARCHAR`,
  `IS_DATE`, `IS_TIME`, `IS_TIMESTAMP_NTZ`, `IS_TIMESTAMP_TZ` and
  `IS_BINARY` tell what kind of value a `VARIANT` holds. `AS_INTEGER`,
  `AS_VARCHAR` and the other `AS_` functions read the value only when it is
  of that kind, and return `NULL` otherwise.

`FLATTEN` turns array elements or object fields into rows. All rows from
the same input row share a `SEQ` value. Each input row gets a unique value
within one `FLATTEN` call, even when tasks run in parallel. `SEQ` does
not indicate row order.

Array positions count from 0, as in Snowflake. `SPLIT_TO_TABLE` turns text
into one row per part, numbered from 1:

```sql
SELECT ARRAY_POSITION('b', ARRAY_CONSTRUCT('a', 'b', 'c')) AS position_of_b,
  ARRAY_EXCEPT(ARRAY_CONSTRUCT(1, 2, 2, 3), ARRAY_CONSTRUCT(2)) AS one_two_less,
  ARRAY_GENERATE_RANGE(0, 10, 3) AS steps,
  AS_INTEGER(PARSE_JSON('{"qty": 4}'):qty) AS qty;

SELECT index, value
FROM TABLE(SPLIT_TO_TABLE('north,south,east', ','))
ORDER BY index;
```

```text
position_of_b  one_two_less  steps         qty
1              [1, 2, 3]     [0, 3, 6, 9]  4

index  value
1      north
2      south
3      east
```

## Dates and times

Units such as `MONTH` and `DAY` are written as words, not in quotes, and
always come first:

```sql
SELECT order_id,
  DATE_TRUNC(MONTH, order_date) AS month_start,
  DATE_PART(DAY, order_date) AS day_of_month,
  DATE_ADD(DAY, 30, order_date) AS due_date,
  DATE_DIFF(DAY, order_date, DATE '2026-06-01') AS days_to_june
FROM orders
ORDER BY order_id;
```

`DATE_PART` also takes `DAYOFWEEK` (Sunday is 0), `DAYOFWEEKISO` (Monday
is 1), `DAYOFYEAR`, `WEEKISO`, `YEAROFWEEKISO` and `EPOCH_SECOND` (seconds
since 1970), with Snowflake's numbering:

```sql
SELECT order_id,
  DATE_PART(DAYOFWEEK, order_date) AS weekday_number,
  DAYNAME(order_date) AS weekday,
  MONTHNAME(order_date) AS month_name,
  NEXT_DAY(order_date, 'mo') AS next_monday,
  DATE_PART(EPOCH_SECOND, order_date) AS epoch_seconds
FROM orders
ORDER BY order_id;
```

Use `CURRENT_DATE` and `CURRENT_TIMESTAMP` for today and now:

```sql
SELECT CURRENT_DATE AS today, CURRENT_TIMESTAMP AS right_now,
  TIMESTAMP '2026-05-01 10:00:00' AS fixed_time;
```

## Common functions

| Kind | Functions |
| --- | --- |
| Text | `UPPER`, `LOWER`, `INITCAP`, `CONCAT(a, b)` and `a \|\| b`, `LENGTH`, `SUBSTRING(s, start, length)`, `REPLACE`, `TRIM`, `SPLIT_PART`, `TRANSLATE`, `INSERT(s, pos, len, t)`, `EDITDISTANCE`, `SOUNDEX`, `STRTOK_TO_ARRAY`, `PARSE_URL` |
| Patterns | `REGEXP_LIKE`, `REGEXP_SUBSTR`, `REGEXP_SUBSTR_ALL`, `REGEXP_INSTR`, `REGEXP_COUNT` |
| Conversion | `TO_BOOLEAN('yes')`, `TO_DOUBLE('2.5')`, `TO_BINARY(text, 'HEX')`, `TO_UUID(text)`, `TO_VARIANT`, `TO_ARRAY`, `TO_OBJECT`, and `TRY_TO_BOOLEAN`, `TRY_TO_DOUBLE`, `TRY_TO_BINARY`, `TRY_TO_UUID`, which return `NULL` instead of failing |
| Encoding | `BASE64_ENCODE`, `BASE64_DECODE_STRING`, `HEX_ENCODE`, `HEX_DECODE_STRING` and their `TRY_` forms, `MD5`, `MD5_NUMBER_LOWER64` |
| Missing values | `COALESCE(a, b)`, `NULLIF(a, b)`, `IFF(condition, a, b)`, `GREATEST_IGNORE_NULLS`, `LEAST_IGNORE_NULLS` |
| Numbers | `ROUND(310.256, 2)` gives `310.26`, `ABS`, `FLOOR`, `CEIL`, `MOD`, `SQUARE`, `CBRT`, `FACTORIAL`, `WIDTH_BUCKET`, `SIN`, `COS`, `ATAN2` and the other trigonometric functions, `PI()`, `CAST('42' AS INT)`, `TRY_CAST` |
| Bits | `BITAND`, `BITOR`, `BITXOR`, `BITNOT`, `BITSHIFTLEFT`, `BITSHIFTRIGHT`, `GETBIT` on whole numbers |
| Test data | `UNIFORM(1, 10, RANDOM())`, `NORMAL(0, 1, RANDOM())`, `ZIPF(1, 10, RANDOM())`, `RANDSTR(8, RANDOM())`; a fixed last argument gives the same value on every row |
| Dates | `DATE_TRUNC(unit, d)`, `DATE_PART(unit, d)`, `DATE_ADD(unit, n, d)`, `DATE_DIFF(unit, a, b)`, `LAST_DAY(d)`, `MONTHNAME(d)`, `DAYNAME(d)`, `NEXT_DAY(d, 'mo')`, `PREVIOUS_DAY(d, 'su')`, `TO_VARCHAR(d)`, `TO_DATE(text)` |
| Times | `CURRENT_TIME`, `TO_TIME(text)`, `TIME_FROM_PARTS(h, m, s)`, `DATE_PART(HOUR, t)` |
| Aggregates | `COUNT(*)`, `COUNT(DISTINCT city)`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT_IF`, `MEDIAN`, `MODE`, `LISTAGG`, `ARRAY_AGG`, `ARRAY_UNIQUE_AGG`, `APPROX_TOP_K`, `CORR`, `COVAR_SAMP`, `REGR_SLOPE` and the other `REGR_` functions, `SKEW`, `KURTOSIS` |
| JSON | `v:field`, `GET_PATH(v, 'a.b')`, `GET_IGNORE_CASE(v, 'Name')`, `PARSE_JSON(text)`, `CHECK_JSON(text)`, `TO_JSON(v)`, `OBJECT_CONSTRUCT(...)`, `OBJECT_PICK(v, 'a', 'b')`, `STRIP_NULL_VALUE(v)`, `IS_INTEGER(v)` and the other `IS_` checks, `AS_INTEGER(v)` and the other `AS_` reads, `FLATTEN` |
| Arrays | `ARRAY_CONSTRUCT(1, 2)`, `ARRAY_SIZE`, `ARRAY_CONTAINS`, `ARRAY_POSITION`, `ARRAY_INSERT`, `ARRAY_REMOVE`, `ARRAY_EXCEPT`, `ARRAY_INTERSECTION`, `ARRAYS_OVERLAP`, `ARRAY_GENERATE_RANGE`, `ARRAY_FLATTEN`, `ARRAYS_ZIP`, `ARRAY_MAX`, `ARRAY_MIN` and others, on arrays and on JSON arrays such as `PARSE_JSON('[1, 2]')`; positions count from 0 |
| Vectors | `VECTOR_COSINE_SIMILARITY`, `VECTOR_INNER_PRODUCT`, `VECTOR_L1_DISTANCE`, `VECTOR_L2_DISTANCE`, `VECTOR_NORMALIZE`, `VECTOR_TRUNCATE`, and the aggregates `VECTOR_SUM`, `VECTOR_AVG`, `VECTOR_MIN`, `VECTOR_MAX`, on arrays of numbers |

Snowflake's names for these functions work too, so Snowflake SQL runs as
written: `NVL` and `IFNULL`, `DATEADD`, `DATEDIFF`, `YEAR(d)` and
`EXTRACT(MONTH FROM d)`, `TO_CHAR`, `SUBSTR`, `DECODE`, `DIV0`,
`ADD_MONTHS`, `MONTHS_BETWEEN` and others behave as they do in Snowflake:

```sql
SELECT order_id,
  YEAR(order_date) AS order_year,
  DATEADD(DAY, 30, order_date) AS due_date,
  DECODE(MONTH(order_date), 1, 'January', 'Other') AS month_label,
  DIV0(order_id, 0) AS safe_ratio
FROM orders
ORDER BY order_id;
```

Snowflake's text, pattern and encoding functions take Snowflake's
arguments:

```sql
SELECT name,
  SOUNDEX(name) AS sounds_like,
  EDITDISTANCE(name, 'Anna') AS edits_from_anna,
  HEX_ENCODE(name) AS name_hex,
  BASE64_ENCODE(name) AS name_base64,
  INSERT(city, 1, 0, 'Kota ') AS city_label,
  REGEXP_SUBSTR_ALL(city, '[aeiou]') AS vowels,
  REGEXP_INSTR(city, 'a', 1, 2) AS second_a
FROM customers
ORDER BY customer_id;
```

`WIDTH_BUCKET` sorts values into buckets of equal width, and
`GREATEST_IGNORE_NULLS` picks the largest value that is not missing:

```sql
SELECT order_id, amount,
  WIDTH_BUCKET(amount, 0, 400, 4) AS amount_band,
  GREATEST_IGNORE_NULLS(amount, NULL, 100) AS at_least_100,
  UNIFORM(1, 6, RANDOM()) AS dice_roll
FROM orders
ORDER BY order_id;
```

Snowflake's conversion functions read text the way Snowflake does. A
`TRY_` form returns `NULL` for text it cannot read:

```sql
SELECT
  TO_BOOLEAN('yes') AS approved,
  TRY_TO_BOOLEAN('maybe') AS unknown,
  TO_DOUBLE('2.5e3') AS amount,
  TRY_TO_DOUBLE('n/a') AS missing_amount,
  TO_ARRAY('Jakarta') AS one_city,
  TO_JSON(TO_VARIANT(42)) AS as_json;
```

`PARSE_URL` reads a web address into a JSON object, and `STRTOK_TO_ARRAY`
splits text on any of the given characters:

```sql
SELECT
  PARSE_URL('https://shop.example.com/orders/101?status=new'):host::VARCHAR AS host,
  PARSE_URL('https://shop.example.com/orders/101?status=new'):parameters:status::VARCHAR AS status,
  STRTOK_TO_ARRAY('Jakarta, Bandung;Surabaya', ',; ') AS cities;
```

A name from another database is refused, and the message names the one to
use: `NOW()` is `CURRENT_TIMESTAMP`, `GROUP_CONCAT` is `LISTAGG` and
`DATE_FORMAT` is `TO_VARCHAR`.

## Places and distances

A `GEOGRAPHY` column holds a point, line or shape on the earth, written
in longitude and latitude. Make points with `ST_MAKEPOINT(longitude,
latitude)`, or read text with `TO_GEOGRAPHY`, which takes WKT such as
`'POINT(106.8272 -6.1754)'` or GeoJSON:

```sql
CREATE TABLE store_locations (
  store_id INT,
  name VARCHAR(50),
  location GEOGRAPHY
);

INSERT INTO store_locations VALUES
  (1, 'Monas', TO_GEOGRAPHY('POINT(106.8272 -6.1754)')),
  (2, 'Blok M', ST_MAKEPOINT(106.7990, -6.2443)),
  (3, 'Bogor', ST_MAKEPOINT(106.7942, -6.5971));
```

Distances, lengths and areas are measured on the earth, in metres and
square metres. This finds the stores within 10 km of a point:

```sql
SELECT name,
  ROUND(ST_DISTANCE(location, ST_MAKEPOINT(106.8456, -6.2088)) / 1000, 1) AS km_away,
  ST_ASWKT(location) AS wkt
FROM store_locations
WHERE ST_DWITHIN(location, ST_MAKEPOINT(106.8456, -6.2088), 10000)
ORDER BY km_away;
```

Shapes work the same way:

```sql
SELECT
  ROUND(ST_AREA(TO_GEOGRAPHY('POLYGON((106.8 -6.2, 106.9 -6.2, 106.9 -6.1, 106.8 -6.1, 106.8 -6.2))')) / 1000000, 1) AS square_km,
  ST_CONTAINS(
    TO_GEOGRAPHY('POLYGON((106.8 -6.2, 106.9 -6.2, 106.9 -6.1, 106.8 -6.1, 106.8 -6.2))'),
    ST_MAKEPOINT(106.8272, -6.1754)) AS monas_inside;
```

The other functions are `TRY_TO_GEOGRAPHY` (gives `NULL` for text it
cannot read), `ST_ASGEOJSON`, `ST_ASWKB`, `ST_X`, `ST_Y`, `ST_NPOINTS`,
`ST_DIMENSION`, `ST_LENGTH`, `ST_PERIMETER`, `ST_INTERSECTS`, `ST_WITHIN`,
`ST_DISJOINT`, `ST_CENTROID` and `ST_ENVELOPE`. A value that is not a
place, or a longitude outside -180 to 180 or latitude outside -90 to 90,
is refused. `GEOMETRY` (flat coordinates) is not available yet; use
`GEOGRAPHY`.

## Find similar rows with vectors

A `VECTOR(FLOAT, n)` column holds exactly `n` numbers, such as an
embedding of a text. Write a vector as the text of a JSON array, or cast
an array of numbers:

```sql
CREATE TABLE support_articles (
  article_id INT,
  title VARCHAR(100),
  embedding VECTOR(FLOAT, 3)
);

INSERT INTO support_articles VALUES
  (1, 'Reset a password', '[0.9, 0.1, 0.0]'::VECTOR(FLOAT, 3)),
  (2, 'Change the sign-in email', CAST(ARRAY_CONSTRUCT(0.8, 0.3, 0.1) AS VECTOR(FLOAT, 3))),
  (3, 'Download an invoice', '[0.0, 0.2, 0.9]'::VECTOR(FLOAT, 3));
```

A value with the wrong number of elements, or with a `NULL` element, is
refused. To find the rows closest to a question, order by similarity and
keep the first few:

```sql
SELECT title,
  ROUND(VECTOR_COSINE_SIMILARITY(embedding, '[1.0, 0.2, 0.0]'::VECTOR(FLOAT, 3)), 3) AS similarity
FROM support_articles
ORDER BY similarity DESC
LIMIT 2;
```

`VECTOR_L2_DISTANCE`, `VECTOR_INNER_PRODUCT` and `VECTOR_L1_DISTANCE`
work the same way. They also take arrays of numbers. The search reads
every row your role can see, so filter first when the table is large.

## See how a query runs

`EXPLAIN` shows the plan of a query without running it:

```sql
EXPLAIN SELECT city, COUNT(*) FROM customers GROUP BY city;
```

**Explain plan** (**Cmd+E**) in the worksheet does the same for the query
you run. See [Use the SQL worksheet](/docs/sql/sql-workspace).

`EXPLAIN ANALYZE` runs the query, without returning its rows, and shows each
step it took with what that step measured: the rows it passed on, the time it
spent and what it wrote to disk when memory ran short:

```sql
EXPLAIN ANALYZE SELECT city, COUNT(*) FROM customers GROUP BY city;
```

The first row, `analyzed_plan`, lists the steps, the last one first, with the
steps that feed it indented under it. The `summary` row gives the rows the
query returned and its total time. Use it to find the step that takes the
time or reads more rows than you expect.

- A step is shown by its name only, never its conditions or the files it
  reads.
- When a row access policy or a masking policy applies to a table, the rows
  read from that table before the policy are not counted: those steps show
  `rows=not shown`, and a `lakespace_policy` row names the table.
- `EXPLAIN ANALYZE` runs the whole query, so it takes as long as the query
  does. It runs on one server, so a query that is usually spread across the
  cluster can take a different time.

## Query files and other sources

- Read files from a stage as if they were tables:
  [Query files in a stage](/docs/sql/query-files-in-stages).
- Read tables from connected databases:
  [Connections and external catalogs](/docs/data/connections-and-catalogs).

## Limits and errors

| Message | What it means |
| --- | --- |
| `now is not LakeSpace SQL` | The function has another name in LakeSpace. The hint under the message names it. |
| `the -> operator is not LakeSpace SQL` | Read JSON fields with `v:field` or `GET_PATH`. |
| `table ... does not exist` | Check the name and the current schema, or write the full `database.schema.table` name. A table your role may not read is answered the same way. |
| `LAKESPACE_AMBIGUOUS_NAME` | Two columns of a result, or of a new table, have one name. Give each its own name with `AS`. |

- The worksheet shows at most 500 rows per query. See
  [Use the SQL worksheet](/docs/sql/sql-workspace#read-the-results).
- Dividing a whole number by a whole number gives a `DECIMAL`, never a
  rounded-down whole number. Dividing by zero is an error; write
  `a / NULLIF(b, 0)` to get `NULL` instead.
