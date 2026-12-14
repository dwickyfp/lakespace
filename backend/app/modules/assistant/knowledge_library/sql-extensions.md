# LakeSpace extensions and compatibility boundaries

Keywords: sql-extensions, LakeSpace syntax, unsupported, extension, dialect, snowflake, stage, create model, predict, forecast, ai_complete, task, semantic view, require password change.

LakeSpace SQL is parsed by the LakeSpace engine. A few statement families are
carried out by LakeSpace's own services after the engine has checked them:

| Family | Behavior | Guidance |
| --- | --- | --- |
| SELECT ... FROM @stage/path (FORMAT => (...)) | Reads stage files as the caller, after a READ check on the stage | stage-query |
| LIST, GET, REMOVE @stage/path | Lists, returns or removes stage files | copy-into |
| COPY INTO table FROM @stage/path | Loads each file once, in one commit | copy-into |
| CREATE MODEL name TYPE = ... AS query | Authorized by the engine, trained by LakeSpace's ML service as the caller | create-ml-model |
| TABLE(PREDICT(...)), TABLE(FORECAST(...)) | Model inference inside a query | native-ml |
| CREATE TASK ... AS statement, BEGIN ... END block, or LANGUAGE = PYTHON $$ ... $$ | Task definition; LakeSpace's scheduler runs Python tasks | create-task |
| EXECUTE TASK name | Queues a run of the task's graph now | create-task |
| CREATE USER, ALTER USER, DROP USER | Applied to LakeSpace's user store; ALTER USER name SET MUST_CHANGE_PASSWORD = TRUE or FALSE sets the sign-in rule | create-user |
| CALL SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML(...) | Creates a Semantic View from Ossie YAML | sql-views-catalog |
| USE ROLE name | Changes the session's active granted role; run it on its own | sql-operations |
| GRANT, REVOKE, SHOW GRANTS | Applied to LakeSpace's policy store | security-governance |

Every other statement runs on the engine as the caller's active role. Parser
acceptance alone is not execution evidence: it does not prove a function
exists, an object exists, privileges are sufficient, or a feature is
available yet.

`COPY INTO` has one stage source and the options PATTERN, FORMAT, ON_ERROR,
MATCH_BY_NAME and FORCE. Use INSERT INTO table SELECT ... FROM @stage/path
for projections. Unloading with `COPY INTO @stage/folder/ FROM ...` runs in
the SQL worksheet with confirmation; Astro's query tools cannot run it.

Not LakeSpace SQL: `CREATE ML_MODEL`, `ML_PREDICT`, `ML_FORECAST`,
`FILES(...)`, `CREATE MATERIALIZED VIEW` (use `CREATE DYNAMIC TABLE`),
`TRUNCATE TABLE` (use `DELETE FROM`), `SET name = value` (use
`ALTER SESSION SET`), Snowflake warehouse DDL, `CREATE AGENT` and
`CREATE DASHBOARD`. Use an available typed internal service tool or state that
execution is unavailable. Never invent REST routes as tools.

AI functions are AI_COMPLETE(text), AI_SENTIMENT(text), AI_CLASSIFY(text,
categories), AI_SUMMARIZE(text), AI_EXTRACT(text, schema), AI_TRANSLATE(text,
language), AI_FILTER(text, criteria). AI_SUMMARIZE has one argument. A function
alias set by an administrator is a prerequisite; without it the statement fails
with that reason. Never include provider secrets.

CREATE MODEL takes TYPE = CLASSIFICATION, REGRESSION, FORECAST, ANOMALY or
CLUSTERING, with TARGET, TIMESTAMP_COLUMN and SERIES where the type needs them,
and AS query. Inference forms belong to native-ml. Never train or run inference
merely to draft SQL.
