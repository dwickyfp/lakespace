---
title: AI SQL functions
description: Generate, classify, summarize, extract, translate, filter and embed text from SQL.
---

## Before you start

An administrator must configure a function alias under
[AI Providers → Functions](/docs/administration/ai-providers#the-functions-tab).
An alias selects the provider and model for that function. Merely registering
a function does not configure its model.

The examples below use short sample text. Model responses can vary. When using
a table column instead, read only the rows you need and confirm that sending
that data to the configured provider is appropriate.

## Generate text

```sql
SELECT AI_COMPLETE('Reply with the word ready.') AS answer;
```

The tested response was `ready`.

## Sentiment and classification

```sql
SELECT AI_SENTIMENT('The delivery arrived early and I am happy.') AS sentiment;
SELECT AI_CLASSIFY('Please explain this charge.', 'billing,delivery,other') AS category;
```

The sentiment result was JSON describing a positive sentiment. Classification
returned `billing`, one of the supplied labels.

## Summarize and extract

```sql
SELECT AI_SUMMARIZE('The store opened at nine. Ten orders arrived before lunch. All orders were shipped.') AS summary;
SELECT AI_EXTRACT('The total is 120.', '{"type":"object","properties":{"total":{"type":"number"}}}') AS details;
```

Extraction returned `{"total":120}`. Inspect the returned text before relying
on its structure or accuracy; model-generated content still needs validation.

## Translate and filter

```sql
SELECT AI_TRANSLATE('Good morning', 'Indonesian') AS translated;
SELECT AI_FILTER('My parcel arrived damaged.', 'mentions damage') AS matches;
```

The tested outputs were `Selamat pagi` and the text `true` respectively.
`AI_FILTER` returns text, so compare its result with `'true'` when using it in
a condition.

## Turn text into a vector

`AI_EMBED` returns the embedding of a text from the embedding model an
administrator picked for it, as an array of numbers. Cast it to a
`VECTOR` of the model's length to store it or compare it:

```sql
SELECT ARRAY_SIZE(AI_EMBED('Reset a password')) AS dimensions;
```

With a table `help_articles` whose `embedding VECTOR(FLOAT, 1536)` column
holds each article's vector, compare it with the question's:

```sql
SELECT title
FROM help_articles
ORDER BY VECTOR_COSINE_SIMILARITY(
  embedding,
  CAST(AI_EMBED('How do I change my password?') AS VECTOR(FLOAT, 1536))
) DESC
LIMIT 3;
```

Use the length your embedding model gives; the first query shows it. See
[Find similar rows with vectors](/docs/sql/querying-data#find-similar-rows-with-vectors)
for `VECTOR` columns.

## Limits and errors

- If an alias is missing, the result can contain text starting with
  `ERROR: AI_COMPLETE not configured` (or the corresponding function name).
  A successful SQL statement is not proof that the model call succeeded.
- Provider availability, limits, and response time affect these functions.
- The seven text functions above use language models; `AI_EMBED` uses the
  embedding model picked for it. [AI Search](/docs/ai-ml/ai-search) has its
  own embedding model setting.
- SQL examples use the configured function alias. Changing that alias can
  change the output for subsequent queries.

## On the LakeSpace engine

When your workspace runs SQL on the LakeSpace engine, the functions behave
a little differently:

- `AI_FILTER` returns `true` or `false`, so you can use it directly in a
  condition, for example `WHERE AI_FILTER(body, 'mentions damage')`. An
  answer the model gives in another form is empty (`NULL`) and does not
  match.
- A function with no model selected fails with an error that says so,
  instead of returning text that starts with `ERROR:`.
- A function whose model, model alias or provider an administrator turned
  off fails with an error that says which one. Ask an administrator to turn
  it on in **AI Providers**.
- Each request to the model is recorded in the audit log under your user
  and role, with the function and the number of rows, never the text.
- Each statement has limits on how many rows it sends to the model, how many
  tokens it spends and how long one request may take. A statement that goes
  past a limit stops with an error; filter the rows first, or ask an
  administrator about the limits.
- A row whose text is empty (`NULL`) is not sent, and its result is empty.
- You can't use these functions inside a function you create with
  `CREATE FUNCTION`. Call them in the query itself; creating such a function
  fails with an error that says so.
