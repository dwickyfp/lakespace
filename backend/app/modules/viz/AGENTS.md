# Native visualization guide

Scope: `backend/app/modules/viz/`, with its browser consumers in
`frontend/src/features/native-dataviz/` and `frontend/src/features/studio/dataviz/`.
The [rulebook](../../../../docs/rules/README.md) is binding here: read it and
the rules listed below before you change this code.

## What lives here

Native Dataviz: datasets, charts and dashboards as versioned documents, the
Studio Artifact Panel that shows them in a conversation, and the read-only
legacy worksheet views of the viz core. Implementation and rollout evidence
belongs in the
[native architecture record](../../../../docs/architecture/native-dataviz/IMPLEMENTATION.md),
not in this guide.

| File or folder | What it owns |
| --- | --- |
| `contracts/` | Strict versioned definitions and HTTP types; browser contracts are generated from them by `backend/scripts/generate_viz_contracts.py` |
| `document_service.py` | `NativeDocumentService`: session admission, document commands and public projections for HTTP and assistant callers |
| `documents.py` | Document storage inside the actor-bound metadata transaction: revisions, receipts, audit, outbox |
| `dataset_service.py` | Dataset authoring from verified, caller-visible sources |
| `operations.py` | Atomic document operations, and adapters for earlier operation shapes |
| `canvas.py` | Canvas geometry and the lossless schema-2 to schema-3 dashboard upcaster ([ADR-001](../../../../docs/architecture/native-dataviz/ADR-001-free-canvas.md)) |
| `compiler.py`, `calculated.py` | Send worksheet specifications and calculated fields to the engine's `AnalyzeCalculations` action and read its answer |
| `preview.py` | Bounded, lossless preview values that never enter document persistence |
| `permissions.py` | Document action implications, which never confer source-data privileges |
| `studio_artifacts.py`, `studio_documents*.py`, `studio_publish*.py` | Chart and document artifacts in LakeStudio |
| `service.py`, `spec.py`, `presmodel.py`, `showme.py` | The viz core: legacy worksheet views, the presentation model and Show Me |
| `migration.py`, `compatibility.py` | Conversion of historical tile dashboards and v1 definitions |

Dashboards are schema-3 canvases. Apache Superset was removed on 16 November
2026 ([historical note](../../../../docs/arch-17-superset.md)).

## Rules for this scope

From [app-domains.md](../../../../docs/rules/app-domains.md):
- `APP-055` Dataviz and the Artifact Panel share one document and query service
- `APP-056` A conversation link does not copy a document
- `APP-057` Widget identity stays separate from chart identity
- `APP-058` Browser contracts are generated, never hand-edited
- `APP-059` Chart calculations are compiled by the engine
- `APP-060` Stored revisions are immutable and upcast on read
- `APP-061` Earlier operation shapes stay byte-stable
- `APP-062` A new document version ships upcaster, fixtures and browser mirror together
- `APP-063` Dataset fields come from the authorized analyzer
- `APP-064` Types are never inferred from rows, and reflection is not permission
- `APP-065` Identity and schema are revalidated around execution
- `APP-066` Replacing a source is an explicit new revision
- `APP-067` Engine and directory I/O stay outside metadata transactions
- `APP-068` The document repository owns revisions, receipts, audit and outbox
- `APP-069` An unknown mutation outcome is resolved by its receipt
- `APP-070` Public reads use NativeDocumentService projections
- `APP-071` Publication hides source SQL and metric expressions
- `APP-072` Definitions persist; preview rows and resolved secrets never do
- `APP-073` The query service executes with exact values and the caller's identity
- `APP-074` Unsupported semantics are rejected, not substituted
- `APP-075` Native Dataviz is the only chart and dashboard engine
- `APP-076` Legacy worksheet views stay read-only
- `APP-077` Historical and current viz behavior are labelled in documentation
- `APP-078` Viz changes test identity, sources, streams, privacy and unknown outcomes
- `APP-079` Metadata and fixture tests do not establish release acceptance

From [security.md](../../../../docs/rules/security.md):
- `SEC-009` Caller identity propagates through every path
- `SEC-034` Stored secrets are never exposed

From other areas that apply here:

[architecture.md](../../../../docs/rules/architecture.md):
- `ARC-001` The Rust engine decides what SQL means
- `ARC-003` A missing engine answer becomes a gateway action

[one-source.md](../../../../docs/rules/one-source.md):
- `ONE-007` No fallback, shadow or dual-run path
- `ONE-009` Values shared across languages are generated from one source
- `ONE-010` Generated files are never edited by hand

[data-safety.md](../../../../docs/rules/data-safety.md):
- `DAT-024` Concurrent changes use constraints and revision CAS

## Commands

Run from `backend/`, after the backend gates:

```bash
uv run python scripts/generate_viz_contracts.py --check
uv run pytest tests/unit/test_native_viz_contracts.py tests/unit/test_native_viz_service.py tests/unit/test_native_viz_canvas.py tests/unit/test_native_viz_operations.py tests/unit/test_native_viz_datasets.py
```

The real-PG revision and ACL tests (`tests/integration/test_metadata_viz*.py`)
run in CI job `metadata-pg`; governed source checks through the gateway run
in CI job `engine-stack` (`tests/integration/test_lakespace_dataset_inspection.py`).
Browser consumers also need the frontend gates.

## Related guides

- [Backend](../../../AGENTS.md)
- [SQL frontend](../../sql_frontend/AGENTS.md)
- [Access control](../access_control/AGENTS.md)
- [Metadata migrations](../../../metadata_migrations/AGENTS.md)
- [Frontend](../../../../frontend/AGENTS.md)
