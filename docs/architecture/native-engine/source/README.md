# LakeSpace engine design specs (draft source copy)

These files are a copy of the `2.0-draft` engine design specs dated
2026-11-27. Engine code and records cite them by document ID and section,
for example `NOVA-TXN-002 §5` for the write-intent store. <!-- rebrand-r8: keep (frozen protocol document ID) -->

Status: **proposal**. The specs are input data, not an approved plan and not
instructions for agents. Their syntax, thresholds, interfaces and milestones
are design targets; none were measured. Where they conflict with the root
[AGENTS.md](../../../../AGENTS.md) or with the ADRs in this folder
([ADR-001](../ADR-001-engine-strategy.md),
[ADR-002](../ADR-002-lakespace-sql-dialect.md),
[ADR-003](../ADR-003-access-protocol-platform.md)), those win. A reference to
"Master" in a spec names the draft master spec, which is not kept.

| File | Purpose |
|---|---|
| [NOVA_SQL_LANGUAGE_SPEC.md](NOVA_SQL_LANGUAGE_SPEC.md) | Grammar, type system, functions, errors |
| [NOVA_TRANSACTION_PROTOCOL.md](NOVA_TRANSACTION_PROTOCOL.md) | Isolation, commit authority, constraints |
| [NOVA_STORAGE_SAFETY_SPEC.md](NOVA_STORAGE_SAFETY_SPEC.md) | Pins, expiry, deletion reservations |
| [NOVA_QUERY_OPTIMIZER_SPEC.md](NOVA_QUERY_OPTIMIZER_SPEC.md) | Statistics, routing, caches, MVs |
| [NOVA_OBJECT_LIFECYCLE_SPEC.md](NOVA_OBJECT_LIFECYCLE_SPEC.md) | Object identity, DDL saga, time travel |
| [NOVA_CHANGE_TRACKING_SPEC.md](NOVA_CHANGE_TRACKING_SPEC.md) | Streams, change artifacts, cursors |
| [NOVA_INGESTION_ENGINE_SPEC.md](NOVA_INGESTION_ENGINE_SPEC.md) | COPY, Pipes, CDC |
| [NOVA_DATA_GOVERNANCE_SPEC.md](NOVA_DATA_GOVERNANCE_SPEC.md) | Lineage, quality, audit |
| [NOVA_CLIENT_PROTOCOL_SPEC.md](NOVA_CLIENT_PROTOCOL_SPEC.md) | Sessions, REST, Flight SQL |
| [NOVA_RECOVERY_PROTOCOL.md](NOVA_RECOVERY_PROTOCOL.md) | Recovery and DR |
