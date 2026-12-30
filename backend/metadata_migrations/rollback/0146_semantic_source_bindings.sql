-- Reverting discards source IDs. A later upgrade leaves those versions
-- unbound until a newly validated version is published.
DROP FUNCTION lakespace_meta.create_semantic_view_from_import(
    text,text,text,text,jsonb,text,jsonb,jsonb);
DROP TRIGGER semantic_source_binding_guard ON lakespace_meta.config_semantic_view_versions;
DROP FUNCTION lakespace_meta.semantic_source_binding_guard();
ALTER TABLE lakespace_meta.config_semantic_view_versions DROP COLUMN source_bindings;
