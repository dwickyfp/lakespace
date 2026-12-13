---
name: create-ml-model
title: Train an ML model with CREATE MODEL
summary: Author a valid CREATE MODEL worksheet statement, then score with PREDICT or look ahead with FORECAST.
triggers: create, model, ddl, worksheet, train, latih
source: docs ai-ml/10-machine-learning-sql.md
---

# Skill: create-ml-model

Author a `CREATE MODEL` statement for the user to run in a SQL file or a MySQL
client. The training query runs with the caller's active role. Do not claim
that a drafted statement has trained a model.

## Grammar

```
CREATE [OR REPLACE] MODEL [IF NOT EXISTS] <model_name>
  TYPE = CLASSIFICATION | REGRESSION | FORECAST | ANOMALY | CLUSTERING
  [TARGET = <column>]
  [TIMESTAMP_COLUMN = <column>]
  [SERIES = (<column>)]
  [OPTIONS = (ALGORITHM = <name> FEATURES = (<col>, …)
              HYPERPARAMETERS = '<json object>' TEST_SIZE = <n>
              HORIZON = <n> FREQUENCY = '<f>' MODE = FAST | BALANCED | BEST)]
AS <query>
```

- Classification, regression and forecast need `TARGET`; a forecast also
  needs `TIMESTAMP_COLUMN`. Anomaly and clustering take no target.
- Every column named in `TARGET`, `TIMESTAMP_COLUMN`, `SERIES` or `FEATURES`
  must be in the query's `SELECT` list.
- A model name has one part; the model is kept in the current database.
- `CREATE MODEL` refuses an existing name; `OR REPLACE` trains a new version;
  `IF NOT EXISTS` keeps the existing model.
- Without `ALGORITHM`, LakeSpace picks one. Keep row identifiers out of the
  training columns.

## Templates

```sql
CREATE MODEL loyalty
  TYPE = CLASSIFICATION
  TARGET = loyal
  OPTIONS = (ALGORITHM = random_forest FEATURES = (visits, spend))
AS SELECT visits, spend, loyal FROM training_examples;

CREATE MODEL daily_spend
  TYPE = FORECAST
  TARGET = spend
  TIMESTAMP_COLUMN = sale_date
  OPTIONS = (HORIZON = 3 FREQUENCY = 'D')
AS SELECT sale_date, spend FROM training_examples;
```

## Use the model

```sql
SELECT sample_id, prediction
FROM TABLE(PREDICT(MODEL => loyalty,
                   INPUT => (SELECT sample_id, visits, spend FROM training_examples)));

SELECT "timestamp", prediction, lower, upper
FROM TABLE(FORECAST(MODEL => daily_spend, HORIZON => 3, LEVEL => 80));
```

`PREDICT` returns the `INPUT` rows plus `prediction`. `FORECAST` returns
`timestamp`, `series`, `prediction`, `lower` and `upper`; pick one series of a
`SERIES` model with `SERIES => 'north'`. `MODEL` may name an alias set in
**ML Models → Aliases**.

`CREATE ML_MODEL`, `ML_PREDICT` and `ML_FORECAST` are not LakeSpace SQL. Never
write them.

## Caveats

- Training needs enough usable rows, enough rows of each class for
  classification, a numeric target for regression and a regular time step
  for a forecast.
- Draft and explain SQL when asked. For an assistant-run analysis use
  ml_execute. Claim a trained model only after a successful result.
