# Module 07: Function Manager

> Built-in functions, SQL functions and AI functions.

---

## Built-in Functions

The built-in scalar, aggregate and window functions are those of the LakeSpace
engine: DataFusion's functions plus the functions LakeSpace registers (the AI
functions below, `TABLE(PREDICT(...))` and `TABLE(FORECAST(...))`). Function
calls follow the expression grammar in
[query.md](architecture/native-engine/grammar/query.md), section 3. There is no
`FILES()` table function: files are read through `@stage`
([02 — Stage Queries](sql_docs/02-stage-queries.md)).

---

## User-Defined Functions

### SQL Function

A LakeSpace SQL function names one scalar expression of its arguments. It is a
schema object with an owner and a revision
([SQL function grammar](architecture/native-engine/grammar/ddl.md)):

```sql
CREATE FUNCTION sales.public.net_price(price DECIMAL(12,2), tax DECIMAL(4,2))
  RETURNS DECIMAL(12,2)
  COMMENT = 'price with tax'
  AS 'price * (1 + tax)';

SELECT order_id, net_price(price, tax) AS net FROM sales.public.orders;

SHOW USER FUNCTIONS IN SCHEMA sales.public;
DROP FUNCTION sales.public.net_price;
```

**Characteristics:**
- The body is one expression: arguments, literals, built-in functions and
  other SQL functions (at most 8 deep, never recursive). No table reads,
  subqueries, aggregates, window functions or AI functions.
- Creating needs `CREATE FUNCTION` on the schema; calling needs `USAGE` on the
  function. The body is planned again under the caller's active role at every
  call, so a function never carries its creator's rights.
- An unqualified built-in name always calls the built-in.

### Other function languages

LakeSpace serves `LANGUAGE SQL` functions only. Java, Python and JavaScript functions,
`RETURNS TABLE` and overloading are deferred and answer
`LAKESPACE_FEATURE_UNSUPPORTED`.

---

## AI Functions

The LakeSpace dialect registers `AI_COMPLETE`, `AI_SENTIMENT`, `AI_CLASSIFY`,
`AI_SUMMARIZE`, `AI_EXTRACT`, `AI_TRANSLATE` and `AI_FILTER`
([AI function grammar](architecture/native-engine/grammar/ai_functions.md)):

```sql
SELECT id, AI_CLASSIFY(body, 'billing,delivery,other') AS topic
FROM support.public.tickets
WHERE AI_FILTER(body, 'the customer is unhappy');
```

**Features:**
- The gateway evaluates them in batches and asks the app's AI service with the
  caller's user, active role and query ID. The model, prompt and provider key
  are chosen by an administrator in LakeStudio (AI providers, Functions); no
  endpoint or key appears in SQL.
- Each statement has its own limits on concurrent requests, rows and tokens;
  past one it fails with `LAKESPACE_RESOURCE_EXHAUSTED`.
- They are never served from the result cache, and a SQL function body may
  not call one.

There is no `ai_query()` function; use the `AI_*` functions.

