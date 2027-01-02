-- Tests of a stream pipeline (grammar/pipelines.md §7a): a test is a query
-- kept with its pipeline, and it passes when the query returns no row. A
-- test belongs to its pipeline and goes with it (ON DELETE CASCADE); its
-- name is unique among the pipeline's tests.
--
-- The query is kept as written with every table named in full. It is
-- planned again at each run under the running role: the caller's for
-- EXECUTE TESTS, the pipeline's for the run after each refresh.
--
-- A run keeps its outcome and the number of rows the query returned, never
-- a value it read. Each test keeps its newest 100 runs.
-- Read and written by the engine's application login only (default
-- privileges of the schema).
CREATE TABLE lakespace_engine.engine_pipeline_tests (
    pipeline_id     uuid        NOT NULL
                                REFERENCES lakespace_engine.engine_objects (object_id) ON DELETE CASCADE,
    test_name       text        NOT NULL CHECK (test_name <> '' AND length(test_name) <= 255),
    query           text        NOT NULL CHECK (btrim(query) <> '' AND length(query) <= 65536),
    created_by_role text        NOT NULL CHECK (created_by_role <> ''),
    created_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (pipeline_id, test_name)
);

CREATE TABLE lakespace_engine.engine_pipeline_test_runs (
    run_id       uuid        PRIMARY KEY,
    pipeline_id  uuid        NOT NULL,
    test_name    text        NOT NULL,
    trigger      text        NOT NULL CHECK (trigger IN ('manual','refresh')),
    state        text        NOT NULL CHECK (state IN ('passed','failed','error')),
    violations   bigint      NOT NULL DEFAULT 0 CHECK (violations >= 0),
    error_code   text        CHECK (error_code IS NULL OR (error_code <> '' AND length(error_code) <= 100)),
    run_role     text        NOT NULL CHECK (run_role <> ''),
    started_at   timestamptz NOT NULL,
    duration_ms  bigint      NOT NULL CHECK (duration_ms >= 0),
    CHECK ((state = 'error') = (error_code IS NOT NULL)),
    FOREIGN KEY (pipeline_id, test_name)
        REFERENCES lakespace_engine.engine_pipeline_tests (pipeline_id, test_name) ON DELETE CASCADE
);

CREATE INDEX engine_pipeline_test_runs_newest
    ON lakespace_engine.engine_pipeline_test_runs (pipeline_id, started_at DESC, run_id DESC);
