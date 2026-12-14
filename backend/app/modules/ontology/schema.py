"""Logical tables of the Supernova Business Ontology.

Every table is append-only: a change is a new revision row, so approved
versions stay immutable and releases can pin exact revisions. The ontology's
tables live in PostgreSQL (revision ``0020_ontology.sql``), installed by the
metadata migrator.
"""

ONTOLOGY_TABLES = {
    # Ontologies: independent release namespaces (revision 0143).
    "registry": "CONFIG_ONTOLOGY_REGISTRY",
    "domains": "CONFIG_ONTOLOGY_DOMAINS",
    "concepts": "CONFIG_ONTOLOGY_CONCEPTS",
    "relations": "CONFIG_ONTOLOGY_RELATIONS",
    "representations": "CONFIG_ONTOLOGY_REPRESENTATIONS",
    "proposals": "CONFIG_ONTOLOGY_PROPOSALS",
    "releases": "CONFIG_ONTOLOGY_RELEASES",
    "aliases": "CONFIG_ONTOLOGY_ALIASES",
    # The derived layer the compiler writes from published Semantic Views.
    "derived": "CONFIG_ONTOLOGY_DERIVED",
    "compilations": "CONFIG_ONTOLOGY_COMPILATIONS",
    # Measured accuracy: gold cases, evaluation runs and their per-case results.
    "eval_cases": "CONFIG_ONTOLOGY_EVAL_CASES",
    "eval_runs": "CONFIG_ONTOLOGY_EVAL_RUNS",
    "eval_results": "CONFIG_ONTOLOGY_EVAL_RESULTS",
}

#: Kinds whose table stores the ontology of each row (revision 0143), so a
#: read can select one ontology before payloads are fetched.
ONTOLOGY_SCOPED = frozenset({
    "domains", "concepts", "relations", "representations", "proposals", "releases", "aliases",
})

