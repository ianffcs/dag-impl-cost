"""Family: bet_ledger — duplicate, verification, classification, prediction."""
import copy


def _bet_entry(domain="api", size="s", minutes=10, cost=0.5, profile="cost", bets=(), feature_id="f"):
    return {
        "feature_id": feature_id, "profile": profile,
        "classification": {"domain": domain, "size": size},
        "actual": {"duration_seconds": minutes * 60, "cost_usd": cost},
        "model_bets": list(bets),
    }


def _bet(model="m", outcome="good", weight=2, duration=60, cost=None):
    return {"model": model, "outcome": outcome, "weight": weight,
            "duration_seconds": duration, "cost_usd": cost}


def derive_bet_ledger(oracle, tmp):
    bet_ledger = oracle.load("bet_ledger")
    laya = oracle.load("laya_contract")
    cases = {}
    # Duplicate: append_if_absent refuses a feature already recorded.
    ledger_path = tmp / "ledger.jsonl"
    store = bet_ledger.LedgerStore(ledger_path)
    entry = _bet_entry(feature_id="feat-dup")
    store.append_if_absent(entry)
    try:
        store.append_if_absent(entry)
        cases["duplicate"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["duplicate"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    cases["duplicate"]["line_count"] = len(ledger_path.read_text().splitlines())
    # Verification: only an independently verified done feature enters the ledger.
    for label, feature, status in (
        ("unverified", {"status": "done"}, {"verification": {"state": "failed"}}),
        ("not_done", {"status": "running"}, {"verification": {"state": "passed"}}),
        ("verified", {"status": "done"}, {"verification": {"state": "passed"}}),
    ):
        try:
            bet_ledger.require_verified_done(feature, status)
            cases[f"verification_{label}"] = {"expected": "accepted"}
        except Exception as exc:  # noqa: BLE001
            cases[f"verification_{label}"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    # Classification: valid completed classification; each invalid shape is refused.
    valid = {"domain": "api", "size": "s", "risk": "low", "complexity": "low",
             "feature_weight": 3, "model_bets": {"m": {"outcome": "good", "weight": 2, "rationale": "r"}}}
    cases["classification_valid"] = bet_ledger.validate_classification(copy.deepcopy(valid), True)
    for label, mutation in (
        ("missing_domain", lambda v: v.pop("domain")),
        ("bad_size", lambda v: v.update(size="huge")),
        ("bad_weight", lambda v: v.update(feature_weight=9)),
        ("bad_bet_outcome", lambda v: v["model_bets"]["m"].update(outcome="meh")),
        ("no_rationale", lambda v: v["model_bets"]["m"].update(rationale="")),
    ):
        broken = copy.deepcopy(valid)
        mutation(broken)
        try:
            bet_ledger.validate_classification(broken, True)
            cases[f"classification_{label}"] = {"expected_error": None}
        except Exception as exc:  # noqa: BLE001
            cases[f"classification_{label}"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    # Prediction: match tiers, medians, confidence, and cost status.
    want = {"domain": "api", "size": "s"}
    exact = bet_ledger.predict_from_entries(
        [_bet_entry("api", "s", 10, 1.0), _bet_entry("api", "m", 99, 9.0), _bet_entry("ui", "s", 99, 9.0)],
        want, "cost")
    domain = bet_ledger.predict_from_entries(
        [_bet_entry("api", "m", 10, 1.0), _bet_entry("api", "l", 20, 3.0), _bet_entry("ui", "s", 99, 9.0)],
        want, "cost")
    global_ = bet_ledger.predict_from_entries(
        [_bet_entry("ui", "s", 10, 1.0), _bet_entry("db", "m", 30, 3.0)], want, "cost")
    cases["prediction_exact"] = _prediction_view(exact)
    cases["prediction_domain"] = _prediction_view(domain)
    cases["prediction_global"] = _prediction_view(global_)
    cases["confidence_thresholds"] = {
        str(count): bet_ledger.confidence(count) for count in (0, 2, 3, 4, 5, 6)
    }
    return cases


def _prediction_view(prediction):
    """Prediction fields that are contract values (drop generated_at and model stats)."""
    return {
        key: prediction[key]
        for key in ("profile", "match", "sample_size", "confidence",
                    "predicted_minutes", "predicted_cost_usd", "cost_status")
    }


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "bet_ledger.json",
    "derive": derive_bet_ledger,
    "project": project,
}
