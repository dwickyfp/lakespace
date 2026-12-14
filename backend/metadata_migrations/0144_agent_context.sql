-- An agent's business context (multi-ontology Agent Context).
--
-- config_agents.agent_context: NULL for a legacy agent, which answers from
-- the deployment's current ontology release and its bound Semantic Views as
-- before; otherwise the builder's explicit choice, {"context_mode":
-- "EXPLICIT", "ontology_pins": [{ontology_id, release_id}], "semantic_views":
-- [{view_id, version}]}. The web process checks each pin when the agent is
-- saved; a release manifest freezes the pins with their hashes. Only the
-- owner changes it: the existing update policy and definition guard apply, so
-- a change publishes a new configuration revision. No existing row changes.
--
-- Reversal: rollback/0144_agent_context.sql (metadata migrator --revert 144).
ALTER TABLE lakespace_meta.config_agents ADD COLUMN agent_context jsonb
    CHECK (agent_context IS NULL OR (jsonb_typeof(agent_context)='object'
        AND agent_context->>'context_mode'='EXPLICIT'
        AND jsonb_typeof(coalesce(agent_context->'ontology_pins','[]'::jsonb))='array'
        AND jsonb_typeof(coalesce(agent_context->'semantic_views','[]'::jsonb))='array'
        AND octet_length(agent_context::text)<=65536));
GRANT INSERT (agent_context), UPDATE (agent_context) ON lakespace_meta.config_agents
    TO lakespace_meta_web;
