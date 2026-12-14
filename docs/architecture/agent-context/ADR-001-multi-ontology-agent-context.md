# ADR-001: Ontologies as release namespaces, and explicit agent context

Status: accepted for P0 on `feat/agent-multi-ontology-context` (local
commits, not merged). Decided by Wave, 14 December 2026. Not production-ready:
see "Open and not passed".

## Context

Before this change there was one business ontology per deployment: one set of
domains, one release sequence and one `current` alias. An agent answered from
whatever release was current and from the domains its bound Semantic Views
implied. Two teams that both call something "revenue" (Sales: booked revenue;
Finance: recognized revenue) could not keep separate definitions and
releases, and an agent's meaning changed whenever anyone published.

## Decision

1. **Ontology registry.** `config_ontology_registry` (migration 0143) holds
   each ontology: stable id `ont_<slug>`, slug (immutable), label, status
   (ACTIVE, ARCHIVED), steward roles and reader roles. Only ACCOUNTADMIN
   creates or changes an ontology.
2. **Ownership.** Every domain belongs to exactly one ontology; its concepts
   and representations follow it; a relation stays inside one ontology. The
   database row guard enforces this, and an `ontology_id` column (generated
   from the payload, indexed) lets every read filter by ontology before any
   payload is used.
3. **Releases per ontology.** A release carries `ontology_id`, a sequence of
   its own, a base release and its members. Non-legacy releases use manifest
   hash v2 (`ontology-manifest/v2`, includes the ontology id); legacy releases
   keep the v1 hash. One alias per ontology (`current` for legacy,
   `current:<id>` otherwise). Publishing takes an advisory lock per ontology,
   checks base, state and hash in one transaction, answers 409 on a stale
   base, and is idempotent by `operation_id`. Rollback stays inside the
   ontology. The ontology's steward roles (and ACCOUNTADMIN) prepare, publish
   and roll back; `ont_legacy` stays ACCOUNTADMIN-only.
4. **Legacy.** Existing records are `ont_legacy`; the `current` alias, v1
   hashes and the old release routes are kept. Nothing is split
   automatically.
5. **Agent context.** `config_agents.agent_context` (migration 0144) is NULL
   for a legacy agent. An explicit agent stores
   `{context_mode: "EXPLICIT", ontology_pins: [{ontology_id, release_id}],
   semantic_views: [{view_id, version}]}`. Saving checks every pin as the
   caller (422) and sets `semantic_view_ids` to exactly the pinned views. A
   release manifest freezes each release's manifest hash and each view
   version's fingerprint (`dependencies.agent_context`) and no longer takes
   the legacy `current` pin for an explicit agent. Loading the manifest
   checks every pinned release again (409). There is no fallback between
   LEGACY and EXPLICIT in either direction.
6. **One scope per run.** `agents/context_scope.py` builds a `ContextScope`
   (actor, active role, security-context version, manifest id and hash,
   readable pins, pinned view refs, surface, purpose, `scope_hash`) after the
   caller is authorized and before the first business-term hint. The hint,
   `ontology_resolve`, `ontology_explain` and `semantic_query` read through
   it. It is cached on the run only and checked again before each query (a
   role change builds it anew), on Mission resume, and for automation and
   evaluation runs. A pinned ontology the caller's role may not read is
   withheld from the scope, never shown.
7. **Resolution and gate.** In an explicit scope, resolution reads only the
   pinned releases: qualified names (optionally after the ontology slug)
   first, then the longest exact alias. Naming a pinned ontology narrows the
   scope; naming another never widens it. Two or more candidates give
   CLARIFICATION_REQUIRED with server-made choice ids bound to the term, the
   thread and the scope hash. An exact purpose ranks before a general one.
   Models load exactly the pinned view versions, checked against their
   frozen fingerprints.
8. **Terminal codes.** Every `semantic_query` call records one of:
   RESOLVED_DEFINITION, CLARIFICATION_REQUIRED, NO_GROUNDED_CONCEPT,
   NO_AUTHORIZED_REPRESENTATION, STALE_DEPENDENCY, RECONCILIATION_REQUIRED,
   CONTEXT_UNAVAILABLE, NO_ROWS, EXECUTION_FAILED, EXECUTED.
9. **Owner decisions (14 December 2026).** Creating an ontology stays
   ACCOUNTADMIN. With no certified reconciliation view, metrics from different
   views end in RECONCILIATION_REQUIRED. Dataviz stays legacy in P0;
   dashboard pins are P1. An explicit agent whose question names no approved
   concept stops with NO_GROUNDED_CONCEPT and queries nothing. Ontology
   reader roles are enforced in Python plus the `ontology_id` SQL filter;
   there is no new RLS policy.

An explicit agent with no ontology pins answers from its pinned view versions
only, with no ontology scope.

## Rejected alternatives

- One global ontology with domain-level ownership only: no separate releases,
  so one team's publish still moves every agent.
- Splitting existing data into Sales and Finance during migration: guesses
  ownership and rewrites history; owners split by hand instead.
- Fallback from EXPLICIT to LEGACY when a pin is unusable: answers from
  meaning the builder did not choose.
- A new RLS policy for ontology readers in P0: the existing read RLS is
  actor-bound only; reader roles are enforced where domain visibility already
  is (decision 6 above).

## API

Ontology (`/api/v1/ontology`): `GET|POST /ontologies`, `PUT /ontologies/{id}`,
`GET /ontologies/{id}/releases`, `GET .../releases/current`,
`POST .../releases/prepare`, `GET .../releases/{release_id}`,
`POST .../releases/{release_id}/publish` (body `operation_id`,
`expected_base_release_id`), `POST .../releases/{release_id}/rollback`;
`GET /domains?ontology_id=`, `GET /concepts?ontology_id=`;
`POST /bootstrap/preview` and `POST /bootstrap` (several views; diff rows
create, exists, collision; idempotent by `operation_id`). The legacy
`/releases...` routes serve `ont_legacy` only.

Agents (`/api/v1/agents`): `agent_context` on create, update, draft and
view; `POST /context/preview` returns a draft context's scope and how a sample
question resolves in it (meaning only, nothing saved, no data read).

## Legacy left as it is

- The `current` alias, v1 hashes, earlier releases and the old release routes.
- `dependencies.ontology_release` and `authorize_ontology_pin` for manifests
  without `agent_context`.
- Legacy resolution (`ConceptResolver.resolve`), including deriving domains
  from the agent's views and naming a domain widening the scope.
- `load_authorized_models` with its `list_active_for_agent` fallback and the
  `semantic_query` "official view" lookup, for legacy agents.
- The visibility TTL cache in `ontology/representations.py` and
  `get_active_for_agent` swallowing errors (both affect every agent; to fix
  separately).
- The `ONTOLOGY_UNAVAILABLE` and `VIEW_CHOICE_REQUIRED` error classes (mapped
  to CONTEXT_UNAVAILABLE and CLARIFICATION_REQUIRED in terminal codes).
- Dataviz assistant and dashboards (legacy in P0), News consumers.
- The Rust engine and gateway: no change.
- No migration moves any agent to EXPLICIT.

## Rollout and rollback

Order: apply 0143 and 0144 (no behaviour change for any agent); create the
ontologies in a test environment and run the matrix; one new pilot agent in
EXPLICIT mode, watching clarification rate and latency; other agents move one
by one on their owners' decision.

| Risk | Effect | Mitigation |
| --- | --- | --- |
| Reverting 0143 while non-legacy ontologies exist | Their records would fall into the legacy catalogue | The reversal refuses while any non-legacy registry row, domain, release or alias exists |
| Reverting 0144 while an agent has an explicit context | The agent would silently become legacy | The reversal refuses while any `agent_context` is set; owners clear it first |
| Application rollback to code without ontology filters | A later legacy release could include other ontologies' records | Freeze legacy prepare during an application rollback; existing releases are snapshots and do not change |
| Two hash versions | Verifying an old release with the wrong formula fails | `release_hash_matches` picks v1 or v2 from the release; PG tests cover upgrade, rerun and revert |
| Stricter row guard | A legacy write that used to pass is refused | New rules compare with `coalesce(..., 'ont_legacy')`, so legacy rows keep legacy behaviour; cross-ontology relations are refused |
| More clarifications | Users of two-pin agents are asked more often | Qualified names and naming an ontology narrow; the builder preview shows what will be asked |
| Re-checking the scope before each query | Extra latency | The scope is cached per run and rebuilt only on a role change; see the A/B timings below |
| Explicit path fails for a pilot agent | The agent stops answering | Switch the agent's draft back to Legacy and publish; no data is deleted |

## Evidence (local, 14 December 2026)

Base `41dafc8ab`; commits `bb416b351` (registry, 0143), `15800dcc9` (agent
context, 0144), `e1a9f7220` (scope and gate), `d7b74d088` (bootstrap),
`67cc2bd29` (builder preview), `7d8aa9cf6` (tests), `b864b54bc` (A/B),
`6c65d0403` (UI), `494c899c2` (user docs).

- PG17 disposable fixture (`metadata_pg`): registry, agent context, ontology,
  agents and agent-pause suites, 113 tests passed. Includes concurrent
  publish (one winner), upgrade/rerun/revert of 0143, refused reverts.
- Unit: the 24-case context matrix and builder preview (27 tests), bootstrap
  (5); full unit suite 11954 passed. 5 ML tests fail here and 3 ML files do
  not import, all with the local scipy `dlopen` error on macOS 27
  (unrelated, known).
- Gateway (`requires_gateway`, debug gateway built from this engine source):
  5 explicit-context scenarios passed, with real SQL analysis and execution
  replaced by fixture rows and counted. Sales 120 (Jakarta 70), Finance 80
  (Jakarta 50), January 2026 from a 15 February 2026 12:00 Asia/Jakarta
  clock; zero executions on CLARIFICATION_REQUIRED and NO_GROUNDED_CONCEPT.
  Existing gateway suites for ontology, agents and semantic views: 173 passed,
  24 expected failures (the caller-session list), none failed.
- Frontend (API mocked): `pnpm lint` 0 errors, `pnpm build`,
  `pnpm test:coverage` 342 files and 2620 tests passed, `pnpm test:perf`
  4 passed. Full-application mypy: no issues in 783 files.
- A/B of the grounding gate (`backend/tests/benchmark/agent_context_ab.py`,
  report [ab-gate-2026-12-14.json](ab-gate-2026-12-14.json)): no model call;
  30 questions in six categories, before and after a new release that adds a
  third "revenue"; n = 60 per mode; warm figures are the median of 20 repeats.

| Category (n per mode) | Legacy matches contract | Explicit matches contract |
| --- | --- | --- |
| Single ontology (20) | 20 | 20 |
| Ambiguous alias (12) | 12 | 12 |
| Definitions (10) | 10 | 10 |
| Cross ontology (4) | 0 (asks which one) | 4 (RECONCILIATION_REQUIRED) |
| Access revoked (6) | 2 | 6 |
| No business term (8) | 0 (queries with no definition) | 8 (stops, no query) |

  Legacy drift seen: after the new release, a SALES_ONLY caller of a
  Finance-only agent went from blocked to being asked to choose between
  booked and deferred revenue, because legacy resolution falls back to every
  visible domain when the role sees none of the agent's. Gate latency p50/p95
  in milliseconds, in-memory doubles: legacy cold 0.44/0.55, warm 0.30/0.41;
  explicit cold 0.47/0.75, warm 0.33/0.61. The proposed gate "explicit p95 at
  most 1.2 times legacy" is not met on these sub-millisecond figures (1.36
  cold, 1.48 warm). Per-turn latency on PostgreSQL was not measured.

## Open and not passed

- Agent/Dashboard parity gate: not passed (Dataviz is legacy in P0).
- A live-model A/B (model version, per-turn p50/p95, real stack): not run.
- A gateway end-to-end run that reads real Iceberg data for the fixture:
  not run locally (SQL analysis is real, execution is replaced).
- The UI and the `/docs` pages are checked with component and docs tests and
  a production build; neither has been viewed against a running stack.
- No UI yet to create or edit an ontology (the API exists); proposals are not
  filtered by ontology.
