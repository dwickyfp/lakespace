-- Ontologies as independent release namespaces (multi-ontology Agent Context).
--
-- * config_ontology_registry: a thirteenth append-only kind, one record per
--   ontology (id ont_<slug>, slug, label, status ACTIVE or ARCHIVED, steward
--   roles, reader roles). ACCOUNTADMIN creates and changes it.
-- * Every domain belongs to exactly one ontology and keeps it; a concept
--   follows its domain, a representation its concept, and a proposal names
--   domains of one ontology. A relation joins two concepts of one ontology.
--   A legacy record that names a missing domain or concept stays accepted, as
--   before; a record of any other ontology must name existing ones.
-- * Releases and the current pointer are per ontology. ont_legacy, every
--   record written before this revision, keeps the deployment-wide alias
--   'current', its release ids and its v1 manifest hashes. Another ontology
--   moves the alias 'current:<ontology id>', and only to its own release
--   whose members are all its own revisions. Publishing and rolling back an
--   ontology other than ont_legacy is for ACCOUNTADMIN or one of its steward
--   roles; ont_legacy stays ACCOUNTADMIN only.
-- * Stored ontology_id columns on the domain, concept, relation,
--   representation, proposal, release and alias tables let a read select one
--   ontology before payloads are fetched: under forced RLS the planner uses
--   an index only for leakproof conditions, and jsonb ->> is not one. A row
--   without ontology_id in its payload reads as ont_legacy, so no existing
--   row is rewritten and no fingerprint or manifest hash changes.
--
-- Reader roles are enforced by the service (ontology/access.py) together
-- with the ontology_id filter, as domain visibility is; read RLS stays the
-- bound-actor check of 0020.
--
-- Reversal: rollback/0143_ontology_registry.sql (metadata migrator --revert 143).

CREATE TABLE lakespace_meta.config_ontology_registry (
    id varchar(64) NOT NULL CHECK (octet_length(id) BETWEEN 1 AND 64),
    revision bigint NOT NULL CHECK (revision>=1),
    operation_id varchar(32) NOT NULL CHECK (octet_length(operation_id)<=32),
    actor varchar(128) NOT NULL CHECK (octet_length(actor)<=128),
    active_role varchar(128) NOT NULL CHECK (octet_length(active_role)<=128),
    security_context_version bigint NOT NULL,
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload)='object'),
    created_at timestamptz NOT NULL,
    provenance varchar(16) NOT NULL DEFAULT 'imported'
        CHECK (provenance IN ('runtime','imported')),
    PRIMARY KEY (id,revision,operation_id)
);
CREATE UNIQUE INDEX config_ontology_registry_runtime_revision
    ON lakespace_meta.config_ontology_registry (id,revision) WHERE provenance='runtime';
ALTER TABLE lakespace_meta.config_ontology_registry ENABLE ROW LEVEL SECURITY;
ALTER TABLE lakespace_meta.config_ontology_registry FORCE ROW LEVEL SECURITY;
CREATE POLICY config_ontology_registry_read ON lakespace_meta.config_ontology_registry
    FOR SELECT TO lakespace_meta_web,lakespace_meta_agent,lakespace_meta_automation
    USING (lakespace_meta.ontology_actor_bound());
CREATE POLICY config_ontology_registry_insert ON lakespace_meta.config_ontology_registry
    FOR INSERT TO lakespace_meta_web WITH CHECK (lakespace_meta.ontology_actor_bound());
CREATE POLICY config_ontology_registry_import ON lakespace_meta.config_ontology_registry
    FOR ALL TO lakespace_meta_owner
    USING ((SELECT maintenance FROM lakespace_meta.deployment_state WHERE singleton))
    WITH CHECK ((SELECT maintenance FROM lakespace_meta.deployment_state WHERE singleton));
GRANT SELECT ON lakespace_meta.config_ontology_registry
    TO lakespace_meta_web,lakespace_meta_agent,lakespace_meta_automation;
GRANT INSERT (id,revision,operation_id,payload) ON lakespace_meta.config_ontology_registry
    TO lakespace_meta_web;

ALTER TABLE lakespace_meta.config_ontology_heads
    DROP CONSTRAINT config_ontology_heads_kind_check;
ALTER TABLE lakespace_meta.config_ontology_heads ADD CONSTRAINT config_ontology_heads_kind_check
    CHECK (kind IN ('config_ontology_domains','config_ontology_concepts',
        'config_ontology_relations','config_ontology_representations','config_ontology_proposals',
        'config_ontology_releases','config_ontology_aliases','config_ontology_derived',
        'config_ontology_compilations','config_ontology_eval_cases','config_ontology_eval_runs',
        'config_ontology_eval_results','config_ontology_registry'));

DO $columns$
DECLARE tbl text;
BEGIN
    FOREACH tbl IN ARRAY ARRAY['config_ontology_domains','config_ontology_concepts',
        'config_ontology_relations','config_ontology_representations','config_ontology_proposals',
        'config_ontology_releases','config_ontology_aliases'] LOOP
        EXECUTE format('ALTER TABLE lakespace_meta.%I ADD COLUMN ontology_id varchar(64) '
            'GENERATED ALWAYS AS (coalesce(payload->>''ontology_id'',''ont_legacy'')) STORED', tbl);
        EXECUTE format('CREATE INDEX %I ON lakespace_meta.%I (ontology_id,id,revision)',
            tbl||'_ontology', tbl);
    END LOOP;
END
$columns$;

-- The alias that names an ontology's current release.
CREATE FUNCTION lakespace_meta.ontology_alias_id(ontology text) RETURNS text
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog AS $body$
    SELECT CASE WHEN ontology='ont_legacy' THEN 'current' ELSE 'current:'||ontology END
$body$;
REVOKE ALL ON FUNCTION lakespace_meta.ontology_alias_id(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lakespace_meta.ontology_alias_id(text)
    TO lakespace_meta_web,lakespace_meta_agent,lakespace_meta_automation;

-- Whether the bound active role may publish and roll back this ontology:
-- ACCOUNTADMIN, or a steward role of an ACTIVE ontology other than ont_legacy.
CREATE FUNCTION lakespace_meta.ontology_role_releases(ontology text) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog AS $body$
    SELECT upper(current_setting('lakespace.active_role',true))='ACCOUNTADMIN'
        OR (ontology<>'ont_legacy' AND EXISTS (
            SELECT 1 FROM lakespace_meta.config_ontology_heads h
            JOIN lakespace_meta.config_ontology_registry o ON o.id=h.id AND o.revision=h.revision
            WHERE h.kind='config_ontology_registry' AND h.id=ontology AND h.branches=1
              AND o.payload->>'status'='ACTIVE'
              AND jsonb_typeof(o.payload->'steward_roles')='array'
              AND o.payload->'steward_roles' ? current_setting('lakespace.active_role',true)))
$body$;
REVOKE ALL ON FUNCTION lakespace_meta.ontology_role_releases(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lakespace_meta.ontology_role_releases(text)
    TO lakespace_meta_web,lakespace_meta_agent,lakespace_meta_automation;

-- The ontology of the current revision of a record, or NULL when it has none.
-- Callers read NULL as ont_legacy: a legacy record could name a domain or
-- concept that does not exist, and still can; any other ontology cannot.
CREATE FUNCTION lakespace_meta.ontology_of(record_kind text, record_id text) RETURNS text
LANGUAGE plpgsql STABLE SET search_path=pg_catalog AS $body$
DECLARE found text;
BEGIN
    IF record_kind='config_ontology_domains' THEN
        SELECT r.ontology_id INTO found FROM lakespace_meta.config_ontology_heads h
            JOIN lakespace_meta.config_ontology_domains r ON r.id=h.id AND r.revision=h.revision
            WHERE h.kind=record_kind AND h.id=record_id AND h.branches=1;
    ELSIF record_kind='config_ontology_concepts' THEN
        SELECT r.ontology_id INTO found FROM lakespace_meta.config_ontology_heads h
            JOIN lakespace_meta.config_ontology_concepts r ON r.id=h.id AND r.revision=h.revision
            WHERE h.kind=record_kind AND h.id=record_id AND h.branches=1;
    ELSE
        RAISE EXCEPTION 'Unsupported ontology kind' USING ERRCODE='22023';
    END IF;
    RETURN found;
END
$body$;
REVOKE ALL ON FUNCTION lakespace_meta.ontology_of(text,text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION lakespace_meta.ontology_of(text,text)
    TO lakespace_meta_web,lakespace_meta_agent,lakespace_meta_automation;

-- Row guard for runtime revisions: 0020's rules, plus the registry and the
-- per-ontology rules above. Imported rows are kept as they are.
CREATE OR REPLACE FUNCTION lakespace_meta.ontology_row_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $body$
DECLARE
    head_revision bigint; head_branches integer; prev jsonb; status text; proposal jsonb;
    proposal_heads integer; principal text; role text; admin boolean;
    added jsonb; review jsonb; prev_reviews integer; decided text; covered boolean;
    target jsonb; target_heads integer; alias jsonb; ontology text; owner_ontology text;
BEGIN
    IF current_user='lakespace_meta_owner' AND session_user='lakespace_meta_migrator' THEN
        NEW.provenance:='imported';
        RETURN NEW;
    END IF;
    principal:=current_setting('lakespace.principal',true);
    role:=current_setting('lakespace.active_role',true);
    admin:=upper(role)='ACCOUNTADMIN';
    IF NEW.operation_id='' OR NEW.payload->>'id' IS DISTINCT FROM NEW.id
       OR NEW.payload->'revision' IS DISTINCT FROM to_jsonb(NEW.revision) THEN
        RAISE EXCEPTION 'Invalid ontology revision' USING ERRCODE='23514';
    END IF;
    SELECT h.revision,h.branches INTO head_revision,head_branches
        FROM lakespace_meta.config_ontology_heads h WHERE h.kind=TG_TABLE_NAME AND h.id=NEW.id;
    IF head_branches>1 THEN
        RAISE EXCEPTION 'Concurrent revisions require reconciliation' USING ERRCODE='40001';
    END IF;
    IF NEW.revision<>coalesce(head_revision,0)+1 THEN
        RAISE EXCEPTION 'Record changed; reload before editing' USING ERRCODE='40001';
    END IF;
    NEW.provenance:='runtime';
    NEW.actor:=principal;
    NEW.active_role:=role;
    NEW.security_context_version:=current_setting('lakespace.security_context_version',true)::bigint;
    NEW.created_at:=clock_timestamp();
    status:=coalesce(NEW.payload->>'status','');
    -- A generated column is computed after BEFORE triggers: read the payload.
    ontology:=coalesce(NEW.payload->>'ontology_id','ont_legacy');

    IF TG_TABLE_NAME='config_ontology_registry' THEN
        IF NOT admin THEN
            RAISE EXCEPTION 'ACCOUNTADMIN must be the active role' USING ERRCODE='42501';
        END IF;
        IF NEW.id !~ '^ont_[a-z][a-z0-9_]{0,39}$' OR NEW.payload->>'slug' IS NULL
           OR NEW.id<>'ont_'||(NEW.payload->>'slug')
           OR status NOT IN ('ACTIVE','ARCHIVED')
           OR jsonb_typeof(NEW.payload->'steward_roles') IS DISTINCT FROM 'array'
           OR jsonb_array_length(NEW.payload->'steward_roles')<1
           OR jsonb_typeof(coalesce(NEW.payload->'reader_roles','[]'::jsonb))
              IS DISTINCT FROM 'array' THEN
            RAISE EXCEPTION 'Invalid ontology' USING ERRCODE='23514';
        END IF;
        IF head_revision IS NOT NULL THEN
            SELECT r.payload INTO prev FROM lakespace_meta.config_ontology_registry r
                WHERE r.id=NEW.id AND r.revision=head_revision;
            IF prev->>'slug' IS DISTINCT FROM NEW.payload->>'slug' THEN
                RAISE EXCEPTION 'An ontology keeps its slug' USING ERRCODE='23514';
            END IF;
        END IF;
        RETURN NEW;
    END IF;

    -- A record keeps its ontology; one other than ont_legacy is registered.
    IF TG_TABLE_NAME IN ('config_ontology_domains','config_ontology_concepts',
                         'config_ontology_relations','config_ontology_representations',
                         'config_ontology_proposals','config_ontology_releases',
                         'config_ontology_aliases') THEN
        IF ontology<>'ont_legacy' AND NOT EXISTS (
            SELECT 1 FROM lakespace_meta.config_ontology_heads h
            JOIN lakespace_meta.config_ontology_registry o ON o.id=h.id AND o.revision=h.revision
            WHERE h.kind='config_ontology_registry' AND h.id=ontology AND h.branches=1) THEN
            RAISE EXCEPTION 'Unknown ontology' USING ERRCODE='23514';
        END IF;
        IF head_revision IS NOT NULL THEN
            EXECUTE format('SELECT coalesce(r.payload->>''ontology_id'',''ont_legacy'') '
                'FROM lakespace_meta.%I r WHERE r.id=$1 AND r.revision=$2', TG_TABLE_NAME)
                INTO owner_ontology USING NEW.id, head_revision;
            IF owner_ontology IS DISTINCT FROM ontology THEN
                RAISE EXCEPTION 'A record keeps its ontology' USING ERRCODE='23514';
            END IF;
        END IF;
    END IF;

    -- One branch per kind: each reads only its own table.
    IF TG_TABLE_NAME='config_ontology_domains' THEN
        IF NOT admin THEN
            RAISE EXCEPTION 'ACCOUNTADMIN must be the active role' USING ERRCODE='42501';
        END IF;
        IF status NOT IN ('ACTIVE','RETIRED')
           OR jsonb_typeof(NEW.payload->'steward_roles') IS DISTINCT FROM 'array'
           OR jsonb_array_length(NEW.payload->'steward_roles')<1
           OR NEW.payload->>'parent_id'=NEW.id
           OR (NEW.payload->>'parent_id' IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM lakespace_meta.config_ontology_heads h
                WHERE h.kind='config_ontology_domains' AND h.id=NEW.payload->>'parent_id')) THEN
            RAISE EXCEPTION 'Invalid ontology domain' USING ERRCODE='23514';
        END IF;
        IF NEW.payload->>'parent_id' IS NOT NULL
           AND coalesce(lakespace_meta.ontology_of('config_ontology_domains',NEW.payload->>'parent_id')
               ,'ont_legacy')<>ontology THEN
            RAISE EXCEPTION 'A domain and its parent share an ontology' USING ERRCODE='23514';
        END IF;
    ELSIF TG_TABLE_NAME IN ('config_ontology_concepts','config_ontology_relations',
                            'config_ontology_representations') THEN
        IF (TG_TABLE_NAME='config_ontology_concepts' AND status NOT IN ('APPROVED','DEPRECATED'))
           OR (TG_TABLE_NAME='config_ontology_relations' AND status NOT IN ('ACTIVE','RETIRED'))
           OR (TG_TABLE_NAME='config_ontology_representations'
               AND status NOT IN ('VALIDATED','STALE','REVOKED')) THEN
            RAISE EXCEPTION 'Invalid ontology definition' USING ERRCODE='23514';
        END IF;
        IF TG_TABLE_NAME='config_ontology_concepts'
           AND coalesce(lakespace_meta.ontology_of('config_ontology_domains',NEW.payload->>'domain_id')
               ,'ont_legacy')<>ontology THEN
            RAISE EXCEPTION 'A concept belongs to the ontology of its domain'
                USING ERRCODE='23514';
        ELSIF TG_TABLE_NAME='config_ontology_representations'
           AND coalesce(lakespace_meta.ontology_of('config_ontology_concepts',NEW.payload->>'concept_id')
               ,'ont_legacy')<>ontology THEN
            RAISE EXCEPTION 'A representation belongs to the ontology of its concept'
                USING ERRCODE='23514';
        ELSIF TG_TABLE_NAME='config_ontology_relations' AND (
            coalesce(lakespace_meta.ontology_of('config_ontology_concepts',NEW.payload->>'source_id')
                ,'ont_legacy')<>ontology
            OR coalesce(lakespace_meta.ontology_of('config_ontology_concepts',NEW.payload->>'target_id')
                ,'ont_legacy')<>ontology) THEN
            RAISE EXCEPTION 'A relation joins concepts of one ontology' USING ERRCODE='23514';
        END IF;
        IF head_revision IS NOT NULL THEN
            IF TG_TABLE_NAME='config_ontology_concepts' THEN
                SELECT r.payload INTO prev FROM lakespace_meta.config_ontology_concepts r
                    WHERE r.id=NEW.id AND r.revision=head_revision;
            ELSIF TG_TABLE_NAME='config_ontology_relations' THEN
                SELECT r.payload INTO prev FROM lakespace_meta.config_ontology_relations r
                    WHERE r.id=NEW.id AND r.revision=head_revision;
            ELSE
                SELECT r.payload INTO prev FROM lakespace_meta.config_ontology_representations r
                    WHERE r.id=NEW.id AND r.revision=head_revision;
            END IF;
        END IF;
        -- A Semantic View publication re-pins or stales a binding under the
        -- proposal that created it; every other change applies an approved
        -- proposal, by a steward of one of its domains or ACCOUNTADMIN.
        IF TG_TABLE_NAME='config_ontology_representations' AND prev IS NOT NULL
           AND prev->>'proposal_id' IS NOT DISTINCT FROM NEW.payload->>'proposal_id' THEN
            IF prev->'concept_id' IS DISTINCT FROM NEW.payload->'concept_id' THEN
                RAISE EXCEPTION 'A binding keeps its concept' USING ERRCODE='23514';
            END IF;
        ELSE
            SELECT count(*),min(p.payload::text)::jsonb INTO proposal_heads,proposal
                FROM lakespace_meta.config_ontology_heads h
                JOIN lakespace_meta.config_ontology_proposals p ON p.id=h.id AND p.revision=h.revision
                WHERE h.kind='config_ontology_proposals' AND h.id=NEW.payload->>'proposal_id';
            IF proposal_heads<>1 OR proposal->>'status' IS DISTINCT FROM 'APPROVED' THEN
                RAISE EXCEPTION 'Only an approved proposal can be applied' USING ERRCODE='40001';
            END IF;
            IF coalesce(proposal->>'ontology_id','ont_legacy')<>ontology THEN
                RAISE EXCEPTION 'A proposal applies within its ontology' USING ERRCODE='23514';
            END IF;
            IF NOT admin AND NOT lakespace_meta.ontology_role_stewards(proposal->'domain_ids') THEN
                RAISE EXCEPTION 'Only a steward of this proposal may apply it' USING ERRCODE='42501';
            END IF;
        END IF;
    ELSIF TG_TABLE_NAME='config_ontology_proposals' THEN
        IF status NOT IN ('PENDING','APPROVED','APPLIED','REJECTED','WITHDRAWN')
           OR jsonb_typeof(NEW.payload->'domain_ids') IS DISTINCT FROM 'array'
           OR jsonb_array_length(NEW.payload->'domain_ids')<1
           OR jsonb_typeof(coalesce(NEW.payload->'reviews','[]'::jsonb)) IS DISTINCT FROM 'array' THEN
            RAISE EXCEPTION 'Invalid ontology proposal' USING ERRCODE='23514';
        END IF;
        IF head_revision IS NULL THEN
            IF status<>'PENDING' OR jsonb_array_length(coalesce(NEW.payload->'reviews','[]'::jsonb))<>0
            THEN RAISE EXCEPTION 'A proposal starts pending' USING ERRCODE='23514'; END IF;
            IF NEW.payload->>'submitter' IS DISTINCT FROM principal THEN
                RAISE EXCEPTION 'The submitter is the caller' USING ERRCODE='42501';
            END IF;
            IF EXISTS (SELECT 1 FROM jsonb_array_elements_text(NEW.payload->'domain_ids') d(v)
                       WHERE coalesce(lakespace_meta.ontology_of('config_ontology_domains',d.v)
                             ,'ont_legacy')<>ontology) THEN
                RAISE EXCEPTION 'A proposal names domains of its ontology' USING ERRCODE='23514';
            END IF;
            RETURN NEW;
        END IF;
        SELECT r.payload INTO prev FROM lakespace_meta.config_ontology_proposals r
            WHERE r.id=NEW.id AND r.revision=head_revision;
        IF (NEW.payload-ARRAY['reviews','status','actor','updated_at','revision','created_at'])
           IS DISTINCT FROM (prev-ARRAY['reviews','status','actor','updated_at','revision','created_at'])
        THEN RAISE EXCEPTION 'A proposal keeps its content' USING ERRCODE='23514'; END IF;
        prev_reviews:=jsonb_array_length(coalesce(prev->'reviews','[]'::jsonb));
        added:=coalesce(NEW.payload->'reviews','[]'::jsonb);
        IF jsonb_array_length(added)<prev_reviews OR (
            SELECT coalesce(jsonb_agg(e ORDER BY o),'[]'::jsonb)
            FROM jsonb_array_elements(added) WITH ORDINALITY t(e,o) WHERE o<=prev_reviews
        ) IS DISTINCT FROM coalesce(prev->'reviews','[]'::jsonb) THEN
            RAISE EXCEPTION 'Reviews are append-only' USING ERRCODE='23514';
        END IF;
        IF jsonb_array_length(added)=prev_reviews THEN
            -- No review: withdraw (the submitter) or finish applying.
            IF NOT ((prev->>'status' IN ('PENDING','APPROVED') AND status='WITHDRAWN')
                    OR (prev->>'status'='APPROVED' AND status='APPLIED')) THEN
                RAISE EXCEPTION 'Invalid proposal transition' USING ERRCODE='40001';
            END IF;
            IF status='WITHDRAWN' AND NEW.payload->>'submitter' IS DISTINCT FROM principal THEN
                RAISE EXCEPTION 'Only the submitter can withdraw a proposal' USING ERRCODE='42501';
            END IF;
            IF status='APPLIED' AND NOT admin
               AND NOT lakespace_meta.ontology_role_stewards(NEW.payload->'domain_ids') THEN
                RAISE EXCEPTION 'Only a steward of this proposal may apply it' USING ERRCODE='42501';
            END IF;
        ELSIF jsonb_array_length(added)=prev_reviews+1 THEN
            review:=added->prev_reviews;
            IF prev->>'status'<>'PENDING' THEN
                RAISE EXCEPTION 'Only a pending proposal is reviewed' USING ERRCODE='40001';
            END IF;
            IF review->>'principal' IS DISTINCT FROM principal
               OR review->>'active_role' IS DISTINCT FROM role
               OR principal=NEW.payload->>'submitter' THEN
                RAISE EXCEPTION 'The submitter cannot review their own proposal'
                    USING ERRCODE='42501';
            END IF;
            IF jsonb_typeof(review->'domain_ids') IS DISTINCT FROM 'array'
               OR jsonb_array_length(review->'domain_ids')<1
               OR coalesce(review->>'decision','') NOT IN ('APPROVE','REJECT') THEN
                RAISE EXCEPTION 'Invalid ontology review' USING ERRCODE='23514';
            END IF;
            IF EXISTS (SELECT 1 FROM jsonb_array_elements(review->'domain_ids') d(v)
                       WHERE NOT (NEW.payload->'domain_ids' @> jsonb_build_array(d.v))
                          OR NOT lakespace_meta.ontology_role_stewards(jsonb_build_array(d.v))) THEN
                RAISE EXCEPTION 'The active role does not steward a domain of this proposal'
                    USING ERRCODE='42501';
            END IF;
            SELECT NOT EXISTS (
                SELECT 1 FROM jsonb_array_elements(NEW.payload->'domain_ids') d(v)
                WHERE NOT EXISTS (
                    SELECT 1 FROM jsonb_array_elements(added) r(v)
                    WHERE r.v->>'decision'='APPROVE' AND r.v->'domain_ids' @> jsonb_build_array(d.v)))
                INTO covered;
            decided:=CASE WHEN review->>'decision'='REJECT' THEN 'REJECTED'
                          WHEN covered THEN 'APPROVED' ELSE 'PENDING' END;
            IF status IS DISTINCT FROM decided THEN
                RAISE EXCEPTION 'Invalid proposal transition' USING ERRCODE='23514';
            END IF;
        ELSE
            RAISE EXCEPTION 'One review per revision' USING ERRCODE='23514';
        END IF;
    ELSIF TG_TABLE_NAME='config_ontology_releases' THEN
        IF NOT lakespace_meta.ontology_role_releases(ontology) THEN
            RAISE EXCEPTION 'The active role does not release this ontology' USING ERRCODE='42501';
        END IF;
        IF status NOT IN ('PREPARED','BLOCKED','PUBLISHED') THEN
            RAISE EXCEPTION 'Invalid ontology release' USING ERRCODE='23514';
        END IF;
        IF head_revision IS NULL THEN
            IF status='PUBLISHED' THEN
                RAISE EXCEPTION 'A release is prepared before it is published' USING ERRCODE='23514';
            END IF;
            -- Every member is a revision of this ontology.
            IF ontology<>'ont_legacy' AND (
                jsonb_typeof(NEW.payload->'members') IS DISTINCT FROM 'array'
                OR EXISTS (
                    SELECT 1 FROM jsonb_array_elements(NEW.payload->'members') m(v)
                    WHERE NOT CASE m.v->>'kind'
                        WHEN 'domain' THEN EXISTS (
                            SELECT 1 FROM lakespace_meta.config_ontology_domains r
                            WHERE r.id=m.v->>'id' AND r.revision=(m.v->>'revision')::bigint
                              AND r.ontology_id=ontology)
                        WHEN 'concept' THEN EXISTS (
                            SELECT 1 FROM lakespace_meta.config_ontology_concepts r
                            WHERE r.id=m.v->>'id' AND r.revision=(m.v->>'revision')::bigint
                              AND r.ontology_id=ontology)
                        WHEN 'relation' THEN EXISTS (
                            SELECT 1 FROM lakespace_meta.config_ontology_relations r
                            WHERE r.id=m.v->>'id' AND r.revision=(m.v->>'revision')::bigint
                              AND r.ontology_id=ontology)
                        WHEN 'representation' THEN EXISTS (
                            SELECT 1 FROM lakespace_meta.config_ontology_representations r
                            WHERE r.id=m.v->>'id' AND r.revision=(m.v->>'revision')::bigint
                              AND r.ontology_id=ontology)
                        ELSE false END)) THEN
                RAISE EXCEPTION 'A release holds revisions of its ontology only'
                    USING ERRCODE='23514';
            END IF;
        ELSE
            SELECT r.payload INTO prev FROM lakespace_meta.config_ontology_releases r
                WHERE r.id=NEW.id AND r.revision=head_revision;
            IF prev->>'status'<>'PREPARED' OR status<>'PUBLISHED'
               OR (NEW.payload-ARRAY['status','published_at','actor','updated_at','revision',
                                     'created_at','publish_operation_id','publish_digest'])
                  IS DISTINCT FROM
                  (prev-ARRAY['status','published_at','actor','updated_at','revision','created_at',
                              'publish_operation_id','publish_digest'])
            THEN RAISE EXCEPTION 'A release changes only by being published' USING ERRCODE='40001';
            END IF;
            -- Publication moves the ontology's alias first, then marks the release.
            SELECT a.payload INTO alias FROM lakespace_meta.config_ontology_heads h
                JOIN lakespace_meta.config_ontology_aliases a ON a.id=h.id AND a.revision=h.revision
                WHERE h.kind='config_ontology_aliases'
                  AND h.id=lakespace_meta.ontology_alias_id(ontology) AND h.branches=1;
            IF alias->>'release_id' IS DISTINCT FROM NEW.id THEN
                RAISE EXCEPTION 'Only the current release can be marked published'
                    USING ERRCODE='40001';
            END IF;
        END IF;
    ELSIF TG_TABLE_NAME='config_ontology_aliases' THEN
        IF NOT lakespace_meta.ontology_role_releases(ontology) THEN
            RAISE EXCEPTION 'The active role does not release this ontology' USING ERRCODE='42501';
        END IF;
        IF NEW.id<>lakespace_meta.ontology_alias_id(ontology) THEN
            RAISE EXCEPTION 'An alias names its ontology''s current release'
                USING ERRCODE='23514';
        END IF;
        IF head_revision IS NOT NULL THEN
            SELECT r.payload INTO prev FROM lakespace_meta.config_ontology_aliases r
                WHERE r.id=NEW.id AND r.revision=head_revision;
        END IF;
        SELECT count(*),min(r.payload::text)::jsonb INTO target_heads,target
            FROM lakespace_meta.config_ontology_heads h
            JOIN lakespace_meta.config_ontology_releases r ON r.id=h.id AND r.revision=h.revision
            WHERE h.kind='config_ontology_releases' AND h.id=NEW.payload->>'release_id';
        IF target_heads=1 AND coalesce(target->>'ontology_id','ont_legacy')<>ontology THEN
            RAISE EXCEPTION 'An alias moves within its ontology' USING ERRCODE='23514';
        END IF;
        IF target_heads<>1 OR coalesce(target->>'status','') NOT IN ('PREPARED','PUBLISHED')
           OR NEW.payload->>'previous_release_id' IS DISTINCT FROM prev->>'release_id'
           OR (target->>'status'='PREPARED'
               AND target->>'base_release_id' IS DISTINCT FROM prev->>'release_id') THEN
            RAISE EXCEPTION 'Another release was published; prepare again' USING ERRCODE='40001';
        END IF;
    END IF;
    RETURN NEW;
END
$body$;

CREATE OR REPLACE FUNCTION lakespace_meta.ontology_advance_head() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $body$
BEGIN
    IF TG_TABLE_SCHEMA<>'lakespace_meta' OR TG_OP<>'INSERT' OR TG_TABLE_NAME NOT IN (
        'config_ontology_domains','config_ontology_concepts','config_ontology_relations',
        'config_ontology_representations','config_ontology_proposals','config_ontology_releases',
        'config_ontology_aliases','config_ontology_derived','config_ontology_compilations',
        'config_ontology_eval_cases','config_ontology_eval_runs','config_ontology_eval_results',
        'config_ontology_registry')
       OR NOT (session_user='lakespace_meta_migrator'
               OR (session_user IN ('lakespace_meta_web','lakespace_meta_agent',
                                    'lakespace_meta_automation')
                   AND lakespace_meta.ontology_actor_bound())) THEN
        RAISE EXCEPTION 'Invalid ontology head source' USING ERRCODE='42501';
    END IF;
    INSERT INTO lakespace_meta.config_ontology_heads AS h (kind,id,revision,branches)
    VALUES (TG_TABLE_NAME,NEW.id,NEW.revision,1)
    ON CONFLICT (kind,id) DO UPDATE SET
        revision=greatest(h.revision,EXCLUDED.revision),
        branches=CASE WHEN EXCLUDED.revision>h.revision THEN 1
                      WHEN EXCLUDED.revision=h.revision THEN h.branches+1
                      ELSE h.branches END;
    RETURN NULL;
END
$body$;

CREATE OR REPLACE FUNCTION lakespace_meta.audit_ontology_change() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $body$
BEGIN
    IF session_user='lakespace_meta_migrator' THEN RETURN NULL; END IF;
    IF session_user NOT IN ('lakespace_meta_web','lakespace_meta_agent','lakespace_meta_automation')
       OR NOT lakespace_meta.actor_context_valid() OR TG_TABLE_SCHEMA<>'lakespace_meta'
       OR TG_OP<>'INSERT'
       OR TG_TABLE_NAME NOT IN ('config_ontology_domains','config_ontology_concepts',
           'config_ontology_relations','config_ontology_representations',
           'config_ontology_proposals','config_ontology_releases','config_ontology_aliases',
           'config_ontology_registry') THEN
        RAISE EXCEPTION 'Invalid ontology audit source' USING ERRCODE='42501';
    END IF;
    INSERT INTO lakespace_meta.audit_log (query_id,event_type,object_type,object_name,action,status,
        decision,metadata_table,metadata_key,metadata_revision)
    VALUES (gen_random_uuid()::text,'metadata',TG_TABLE_NAME,NEW.id,
        CASE WHEN NEW.revision=1 THEN 'CREATE' ELSE 'UPDATE' END,'SUCCESS','ALLOW',TG_TABLE_NAME,
        jsonb_build_object('id',NEW.id,'revision',NEW.revision),NEW.revision);
    RETURN NULL;
END
$body$;

CREATE TRIGGER config_ontology_registry_write_guard BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
    ON lakespace_meta.config_ontology_registry FOR EACH STATEMENT
    EXECUTE FUNCTION lakespace_meta.ontology_write_guard();
CREATE TRIGGER config_ontology_registry_row_guard BEFORE INSERT
    ON lakespace_meta.config_ontology_registry FOR EACH ROW
    EXECUTE FUNCTION lakespace_meta.ontology_row_guard();
CREATE TRIGGER config_ontology_registry_head AFTER INSERT
    ON lakespace_meta.config_ontology_registry FOR EACH ROW
    EXECUTE FUNCTION lakespace_meta.ontology_advance_head();
CREATE TRIGGER config_ontology_registry_audit AFTER INSERT
    ON lakespace_meta.config_ontology_registry FOR EACH ROW
    EXECUTE FUNCTION lakespace_meta.audit_ontology_change();

-- ont_legacy holds every record written before this revision. It is
-- registered only where such records exist, once; the migrator's own
-- revision skips the row guard and writes no audit event.
INSERT INTO lakespace_meta.config_ontology_registry
    (id,revision,operation_id,actor,active_role,security_context_version,payload,created_at,
     provenance)
SELECT 'ont_legacy',1,'migration-0143','lakespace-migration','ACCOUNTADMIN',0,
    jsonb_build_object('id','ont_legacy','revision',1,'slug','legacy','label','Legacy ontology',
        'description','Every ontology record written before ontologies were separate.',
        'status','ACTIVE','steward_roles',jsonb_build_array('ACCOUNTADMIN'),
        'reader_roles','[]'::jsonb,
        'actor',jsonb_build_object('principal','lakespace-migration',
            'active_role','ACCOUNTADMIN','security_context_version',1),
        'created_at',to_jsonb(clock_timestamp()),'updated_at',to_jsonb(clock_timestamp())),
    clock_timestamp(),'imported'
WHERE EXISTS (SELECT 1 FROM lakespace_meta.config_ontology_heads
              WHERE kind IN ('config_ontology_domains','config_ontology_releases'))
  AND NOT EXISTS (SELECT 1 FROM lakespace_meta.config_ontology_registry WHERE id='ont_legacy');
