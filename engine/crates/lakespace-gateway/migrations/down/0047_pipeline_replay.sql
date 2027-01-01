-- Reverses migrations/0047_pipeline_replay.sql. Run as the schema owner, in
-- one transaction, then delete its row from the schema's schema_migrations.
-- A downgrade cannot discard a replay that has not run yet.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM lakespace_engine.engine_dynamic_refreshes
               WHERE reason = 'replay' AND state IN ('pending', 'running', 'reconciling')) THEN
        RAISE EXCEPTION 'a pending stream pipeline replay requires migration 0047';
    END IF;
END $$;
UPDATE lakespace_engine.engine_dynamic_refreshes SET reason = 'manual' WHERE reason = 'replay';
ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    DROP CONSTRAINT engine_dynamic_refreshes_replay_from_check,
    DROP CONSTRAINT engine_dynamic_refreshes_reason_check,
    ADD CONSTRAINT engine_dynamic_refreshes_reason_check
        CHECK (reason IN ('create','manual','lag','downstream','change','compact','evolve')),
    DROP COLUMN replay_from;
