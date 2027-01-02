-- Reverses migrations/0051_pipeline_tests.sql. Run as the schema owner, in
-- one transaction, then delete its row from the schema's schema_migrations.
-- Every pipeline test and its runs are dropped.
DROP TABLE lakespace_engine.engine_pipeline_test_runs;
DROP TABLE lakespace_engine.engine_pipeline_tests;
