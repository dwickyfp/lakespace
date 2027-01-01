-- Stream pipeline replay (grammar/pipelines.md §7, ALTER STREAM PIPELINE
-- ... REPLAY FROM TIMESTAMP): a refresh run of reason `replay` applies the
-- sources' changes again from their snapshots at `replay_from`. The run
-- recomputes the keys or groups those changes touch; a pipeline that keeps
-- aggregate totals or appends, or a source whose history is gone,
-- recomputes in full. No data is kept here: the instant alone.
ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    ADD COLUMN replay_from timestamptz,
    DROP CONSTRAINT engine_dynamic_refreshes_reason_check,
    ADD CONSTRAINT engine_dynamic_refreshes_reason_check
        CHECK (reason IN ('create','manual','lag','downstream','change','compact','evolve','replay')),
    ADD CONSTRAINT engine_dynamic_refreshes_replay_from_check
        CHECK ((reason = 'replay') = (replay_from IS NOT NULL));
