"""Publication identities and the metadata projection used by the SQL gateway."""

from __future__ import annotations

import re
from typing import Any

from fastapi import HTTPException

from app.modules.agents.semantic.ir import Additivity, FieldKind, SemanticModelIR

_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}")


def _sources(ir: SemanticModelIR, database: str) -> list[str]:
    sources = []
    for dataset in ir.datasets:
        parts = dataset.source.split(".")
        if len(parts) == 2:
            parts.insert(0, database)
        if len(parts) != 3 or not all(_IDENT.fullmatch(part) for part in parts):
            raise ValueError("Invalid semantic source")
        sources.append(".".join(parts).lower())
    return sources


def _complete(bindings: Any, sources: list[str]) -> bool:
    return (
        bool(sources)
        and isinstance(bindings, dict)
        and bindings.keys() == set(sources)
        and all(isinstance(value, str) and value.strip() for value in bindings.values())
    )


async def publication_bindings(
    ir: SemanticModelIR, database: str, schema: str, user: dict,
) -> dict[str, str]:
    from app.sql_frontend.engine.semantic_bindings import bind_sources

    try:
        sources = list(dict.fromkeys(_sources(ir, database)))
        bindings = await bind_sources(user, database, schema or "public", sources)
        if _complete(bindings, sources):
            return bindings
    except Exception as exc:
        raise HTTPException(403, "Semantic source is unavailable") from exc
    raise HTTPException(403, "Semantic source is unavailable")


def sql_model(view: dict, ir: SemanticModelIR) -> dict[str, Any] | None:
    """Return only the fields the gateway needs. It checks every identity before planning."""
    bindings = view["source_bindings"]
    sources = _sources(ir, view["database_name"])
    if not _complete(bindings, sources):
        return None
    datasets = [
        {
            "name": dataset.name,
            "source": source,
            "object_id": bindings[source],
            "dimensions": [
                {"name": field.name, "expression": field.expression}
                for field in dataset.fields if field.kind == FieldKind.DIMENSION
            ],
        }
        for dataset, source in zip(ir.datasets, sources, strict=True)
    ]
    metrics = [
        {
            "name": metric.name,
            "expression": metric.expression,
            "base_dataset": metric.base_dataset,
            "allowed_dimensions": list(metric.allowed_dimensions),
            "non_additive_dimensions": list(metric.non_additive_dimensions),
        }
        for metric in ir.metrics
        if metric.visibility == "public" and metric.base_dataset and metric.expression
        and not metric.filters and not metric.dependencies
        and not metric.preferred_relationship_path
        and metric.additivity == Additivity.ADDITIVE
    ]

    def keys(dataset: str, names: tuple[str, ...]) -> list[str]:
        owner = ir.dataset(dataset)
        if owner is None:
            raise ValueError("Unknown relationship dataset")
        expressions = []
        for name in names:
            field = owner.field(name)
            if field is None:
                raise ValueError("Unknown relationship key")
            expressions.append(field.expression)
        return expressions

    relationships = []
    for rel in ir.relationships:
        cardinality = rel.cardinality.replace("-", "_").lower()
        if cardinality in {"many_to_1", "n:1"}:
            cardinality = "many_to_one"
        elif cardinality == "1:1":
            cardinality = "one_to_one"
        relationships.append({
            "from_dataset": rel.from_dataset,
            "to_dataset": rel.to_dataset,
            "from_columns": keys(rel.from_dataset, rel.from_columns),
            "to_columns": keys(rel.to_dataset, rel.to_columns),
            "cardinality": cardinality,
        })
    return {
        "view_id": view["id"],
        "version": view["active_version"],
        "fingerprint": ir.fingerprint,
        "datasets": datasets,
        "metrics": metrics,
        "relationships": relationships,
    }
