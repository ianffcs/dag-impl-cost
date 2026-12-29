"""Family: dag_document + dag_revisions — validation, canonicalization, digest."""
import copy

# The DAG/routing inputs and negative validation cases are part of the contract
# under test, so they live here (not read back from the fixture) and are
# re-derived from the oracle on every capture/check.
_DAG_INPUT = {
    "nodes": [
        {"id": "a", "deps": [], "writes": ["docs/a.md"], "brief": "node a brief"},
        {"id": "b", "deps": ["a"], "writes": ["docs/b.md"], "brief": "node b brief"},
    ]
}
_ROUTING_INPUT = {"profile": "cost", "strategy": "risk-first"}
_DAG_VALIDATE_CASES = [
    ("dag_ok", None),
    ("dag_missing_dep", {"nodes": [{"id": "a", "deps": ["missing"], "brief": "x", "writes": []}]}),
    ("dag_cycle", {"nodes": [{"id": "a", "deps": ["b"], "brief": "x", "writes": []},
                             {"id": "b", "deps": ["a"], "brief": "x", "writes": []}]}),
    ("dag_overlap", {"nodes": [{"id": "a", "deps": [], "brief": "x", "writes": ["p"]},
                               {"id": "b", "deps": [], "brief": "x", "writes": ["p"]}]}),
    ("dag_bad_id", {"nodes": [{"id": "a b", "deps": [], "brief": "x", "writes": []}]}),
    ("dag_not_list", {"nodes": {"a": {}}}),
]


def derive_dag_document_revisions(oracle):
    dag_document = oracle.load("dag_document")
    dag_revisions = oracle.load("dag_revisions")
    validate_cases = []
    for name, document in _DAG_VALIDATE_CASES:
        entry = {"name": name}
        if document is not None:
            entry["input"] = document
        try:
            dag_document.validate_dag_document(copy.deepcopy(document if document is not None else _DAG_INPUT))
            entry["expected"] = "OK"
        except Exception as exc:  # noqa: BLE001
            entry["expected_error"] = f"{type(exc).__name__}: {exc}"
        validate_cases.append(entry)
    canonical = dag_revisions._canonical({"dag": _DAG_INPUT, "routing": _ROUTING_INPUT})
    digest = dag_revisions.digest(_DAG_INPUT, _ROUTING_INPUT)
    reversed_dag = {"nodes": list(reversed(_DAG_INPUT["nodes"]))}
    reversed_digest = dag_revisions.digest(reversed_dag, _ROUTING_INPUT)
    return {
        "dag_input": _DAG_INPUT,
        "routing_input": _ROUTING_INPUT,
        "validate_cases": validate_cases,
        "canonical_json": canonical,
        "digest": digest,
        "digest_keyorder_note": (
            "digest is order-sensitive over the nodes LIST; reversing the node list changes the "
            f"digest ({reversed_digest}) — canonicalization sorts object KEYS, not array elements"
        ),
    }


def project(fixture, derived):
    return {
        "dag_input": derived["dag_input"],
        "routing_input": derived["routing_input"],
        "validate_cases": derived["validate_cases"],
        "canonical_json": derived["canonical_json"],
        "digest": derived["digest"],
        "digest_keyorder_note": derived["digest_keyorder_note"],
    }


FAMILY = {
    "fixture": "dag_document_revisions.json",
    "derive": lambda oracle, tmp: derive_dag_document_revisions(oracle),
    "project": project,
}
