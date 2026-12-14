-- Reverses 0144_agent_context.sql. Run only by the metadata migrator
-- (--revert 144), in maintenance, as the schema owner. Refused while any agent
-- has an explicit context: reverting would turn it into a legacy agent that
-- answers from other releases and views than its builder chose. Clear those
-- contexts (or delete the agents) first.
DO $guard$
BEGIN
    IF EXISTS (SELECT 1 FROM lakespace_meta.config_agents WHERE agent_context IS NOT NULL) THEN
        RAISE EXCEPTION 'Agents with an explicit context exist; revert refused'
            USING ERRCODE='23514';  -- a refusal, not an unknown outcome
    END IF;
END
$guard$;
ALTER TABLE lakespace_meta.config_agents DROP COLUMN agent_context;
