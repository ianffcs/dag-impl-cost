"""Family: judgment_contract — contract tables and parse_verdict.

The corpus renamed the judgment-model concept from the oracle's "laya"
branding to "judgment". This family still derives from the oracle's
`laya_contract` module (the oracle is retired and keeps the old names); only
the family and fixture names carry the new branding.
"""
from ._shared import normalize_feature_id  # noqa: F401 - shared namespace parity

# Verdict inputs are part of the contract under test; they live here so the
# fixture can be regenerated from the oracle alone.
_VERDICT_CASES = [
    ("verdict_ok", {"implemented": True, "evidence": "tests pass", "issues": []}),
    ("verdict_no_implemented", {"evidence": "x"}),
    ("verdict_empty_evidence", {"implemented": True, "evidence": "  ", "issues": []}),
    ("verdict_object_evidence", {"implemented": True, "evidence": {"a": 1}, "issues": []}),
    ("verdict_not_object", "nope"),
]


def derive_judgment_contract(oracle):
    oracle_contract = oracle.load("laya_contract")
    consts = {
        "PROFILES": list(oracle_contract.PROFILES),
        "STRATEGIES": list(oracle_contract.STRATEGIES),
        "TIME_BUCKETS": list(oracle_contract.TIME_BUCKETS),
        "DISPATCH_MODES": list(oracle_contract.DISPATCH_MODES),
        "COST_ESTIMATE_STATUSES": list(oracle_contract.COST_ESTIMATE_STATUSES),
        "DOMAINS": list(oracle_contract.DOMAINS),
        "SIZES": list(oracle_contract.SIZES),
        "LEVELS": list(oracle_contract.LEVELS),
        "BET_OUTCOMES": list(oracle_contract.BET_OUTCOMES),
    }
    verdict_cases = []
    for name, document in _VERDICT_CASES:
        entry = {"name": name, "input": document}
        try:
            parsed = oracle_contract.parse_verdict(document)
            # Verdict is a namedtuple; record its JSON-stable field values.
            entry["expected"] = {"implemented": parsed.implemented, "evidence": parsed.evidence,
                                 "issues": list(parsed.issues)}
        except Exception as exc:  # noqa: BLE001 - we record the exact oracle error
            entry["expected_error"] = f"{type(exc).__name__}: {exc}"
        verdict_cases.append(entry)
    return {"consts": consts, "verdict_cases": verdict_cases}


def project(fixture, derived):
    return {
        "consts": derived["consts"],
        "verdict_cases": derived["verdict_cases"],
    }


FAMILY = {
    "fixture": "judgment_contract.json",
    "derive": lambda oracle, tmp: derive_judgment_contract(oracle),
    "project": project,
}
