-- Stream pipelines that keep aggregate state (grammar/pipelines.md §7): a
-- GROUP BY of sums and counts whose target keeps each group's running
-- totals, so a run adds the totals of the changed rows to them. Such a
-- pipeline's chosen mode, and the writer of its runs, is `aggregate`.
ALTER TABLE lakespace_engine.engine_dynamic_tables
    DROP CONSTRAINT engine_dynamic_tables_chosen_mode_check,
    ADD CONSTRAINT engine_dynamic_tables_chosen_mode_check
        CHECK (chosen_mode IN ('full','incremental','keyed','grouped','aggregate'));

ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    DROP CONSTRAINT engine_dynamic_refreshes_refresh_mode_check,
    ADD CONSTRAINT engine_dynamic_refreshes_refresh_mode_check
        CHECK (refresh_mode IN ('full','incremental','keyed','grouped','aggregate','compact'));
