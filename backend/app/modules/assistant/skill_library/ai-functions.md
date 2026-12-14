---
name: ai-functions
title: Use AI_* functions
summary: Call LakeSpace's seven AI_* SQL functions correctly, including the JSON/schema arguments and configuration caveats.
triggers: ai_complete, ai_sentiment, ai_classify, ai_summarize, ai_extract, ai_translate, ai_filter, llm, sentiment, summarize, translate, classify text
source: frontend/src/features/docs/content/ai-ml/09-ai-sql-functions.md
---

# Skill: ai-functions

Seven `AI_*` functions run in the LakeSpace engine, which asks LakeSpace to
answer each batch of rows. They are configured by a provider alias. If no
alias is set, or its model or provider is turned off, the statement fails
with that reason.

## Signatures

| Function | Parameters | Returns |
|---|---|---|
| `AI_COMPLETE(prompt VARCHAR)` | freeform prompt | text |
| `AI_SENTIMENT(txt VARCHAR)` | text | JSON sentiment |
| `AI_CLASSIFY(txt VARCHAR, categories VARCHAR)` | text + comma-separated labels | one label |
| `AI_SUMMARIZE(txt VARCHAR)` | text | short summary |
| `AI_EXTRACT(txt VARCHAR, json_schema VARCHAR)` | text + JSON schema | JSON |
| `AI_TRANSLATE(txt VARCHAR, target_lang VARCHAR)` | text + language | translation |
| `AI_FILTER(txt VARCHAR, criteria VARCHAR)` | text + criteria | `true`/`false` |

## Templates

```sql
SELECT AI_SUMMARIZE(review_text) AS summary FROM reviews LIMIT 10;

SELECT AI_SENTIMENT(feedback) AS sentiment, id FROM customer_feedback;

SELECT AI_CLASSIFY(ticket_body, 'billing,tech,other') AS category FROM tickets;

SELECT AI_EXTRACT(doc, '{"type":"object","properties":{"total":{"type":"number"}}}') FROM invoices;
```

Use `AI_FILTER` directly in a condition:

```sql
SELECT id, body FROM tickets WHERE AI_FILTER(body, 'mentions damage') LIMIT 20;
```

Combine with a stage read:

```sql
SELECT AI_SENTIMENT(review_text)
FROM @reviews/batch/ (FORMAT => (TYPE = PARQUET)) LIMIT 10;
```

## Caveats

- Each function needs an alias an administrator chose in AI Providers →
  Functions. A missing alias, or a turned-off model or provider, fails the
  statement with an error that names it.
- An answer the model gives in the wrong form for `AI_FILTER` is `NULL` and does
  not match. A `NULL` input row is not sent and its result is `NULL`.
- Each statement has limits on rows sent, tokens spent and time per request;
  filter rows first. Each request is audited under the caller's user and role.
- These functions cannot be used inside `CREATE FUNCTION`; call them in the
  query itself.
- Model output varies; check it before relying on its structure.
- Never emit a credential; provider keys stay in AI Providers and are never
  returned by LakeSpace.
