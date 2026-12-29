"""Family: report — DATA numbers that the HTML template reads, derived from
cost_accounting.report_figures.

Captures the three report-figures sections (totals, prior, node_deviations)
plus the pinned top-level key list and the template-no-arithmetic assertion.
Every payload is built from in-process fixtures and temp files — no network, no
paid calls, no live router/judgment model.

Normalization: the shared policy maps wall-clock timestamps to ``<TS>`` and
temp paths to ``<TMP>``. Every number (minutes, USD, deltas, percents) is
compared byte-exact — they are the contract. The ``totals``, ``prior``, and
``node_deviations`` dicts are never normalized because they contain only
deterministic numeric/string values.

Cases map to ``tests/test_report.py`` test functions:

  totals_sum_time_estimates   -> test_serial_totals_sum_time_estimates
  totals_pending_unavailable  -> test_totals_count_pending_and_unavailable_nodes
  totals_empty_dag            -> test_totals_empty_dag_and_missing_routing
  prior_prefers_actual        -> test_known_prior_prefers_actual_cost_then_trusted_status_cost
  prior_combined_none         -> test_combined_prior_is_none_when_node_estimates_incomplete
  prior_legacy_stage_count    -> test_prior_legacy_stage_count_becomes_iteration_count
  prior_missing_costs_file    -> test_prior_missing_costs_file_is_empty
  deviation_pending           -> test_deviation_pending_without_measurement
  deviation_unavailable       -> test_deviation_unavailable_when_cost_or_estimate_missing
  deviation_delta_percent     -> test_deviation_delta_and_percent
  deviation_zero_estimate     -> test_deviation_zero_estimate_has_no_percent
  deviation_measured_by_bet   -> test_deviation_measured_by_recorded_bet_even_if_not_done
  template_pinned_keys        -> test_template_reads_exactly_the_pinned_top_level_keys
  template_no_arithmetic      -> test_template_does_no_arithmetic_on_costs

The unavailable-vs-zero distinction: a node with a zero cost estimate and a
node with no cost estimate produce different ``node_deviations`` entries — the
former has ``status: "ok"`` with a delta and percent, the latter has
``status: "unavailable"`` with null delta/percent. This is asserted in the
derive function.
"""
import pathlib
import re


def _payload(nodes=("a", "b"), decisions=None, states=None, bets=None,
             measurements=None, prior=None):
    return {
        "dag": {"nodes": [{"id": n} for n in nodes]},
        "routing": {"decisions": decisions or {}},
        "status": {"nodes": states or {}},
        "ledger_entry": {"model_bets": bets or []} if bets is not None else None,
        "node_measurements": measurements or {},
        "prior_costs": {"items": prior} if prior is not None else None,
    }


def _decision(cost=None, fast=None, usd="absent"):
    d = {"time_estimates": {}}
    if cost is not None:
        d["time_estimates"]["cost"] = cost
    if fast is not None:
        d["time_estimates"]["fast"] = fast
    if usd != "absent":
        d["cost_estimate"] = {"usd": usd}
    return d


def _deviation(measurement, usd, state="done", bets=None):
    return _payload(
        nodes=("a",),
        decisions={"a": _decision(1, 1, usd)} if usd != "nodecision" else {},
        states={"a": {"state": state}},
        bets=bets or [],
        measurements={"a": measurement} if measurement else {},
    )


def derive_report(oracle, tmp):
    cost_accounting = oracle.load("cost_accounting")
    cases = {}

    # totals_sum_time_estimates
    payload = _payload(decisions={
        "a": _decision(5, 2, 0.5),
        "b": _decision(7, None, 0.25),
    })
    figures = cost_accounting.report_figures(payload)
    cases["totals_sum_time_estimates"] = {
        "totals": figures["totals"],
    }

    # totals_pending_unavailable
    decisions = {"a": _decision(1, 1, 0.5), "b": _decision(1, 1, None)}
    payload = _payload(nodes=("a", "b", "c"), decisions=decisions)
    figures = cost_accounting.report_figures(payload)
    cases["totals_pending_unavailable"] = {
        "totals": figures["totals"],
    }

    # totals_empty_dag
    figures = cost_accounting.report_figures({"dag": {"nodes": []}})
    cases["totals_empty_dag"] = {
        "totals": figures["totals"],
        "prior": figures["prior"],
        "node_deviations": figures["node_deviations"],
    }

    # prior_prefers_actual
    prior = [
        {"label": "k1", "cost_status": "mixed", "actual_cost_usd": 0.1, "cost_usd": 9},
        {"label": "k2", "cost_status": "actual", "cost_usd": 0.2},
        {"label": "k3", "cost_status": "partial", "cost_usd": 0.3},
        {"label": "k4", "cost_status": "estimated", "cost_usd": 0.4},
        {"label": "k5", "cost_status": "actual", "cost_usd": None},
    ]
    payload = _payload(
        decisions={"a": _decision(1, 1, 1.0), "b": _decision(1, 1, 2.0)},
        prior=prior,
    )
    figures = cost_accounting.report_figures(payload)
    cases["prior_prefers_actual"] = {
        "known_usd": figures["prior"]["known_usd"],
        "combined_usd": figures["prior"]["combined_usd"],
    }

    # prior_combined_none
    prior = [{"label": "k", "cost_status": "actual", "cost_usd": 0.2}]
    payload = _payload(
        decisions={"a": _decision(1, 1, 1.0)},
        prior=prior,
    )
    figures = cost_accounting.report_figures(payload)
    cases["prior_combined_none"] = {
        "combined_usd": figures["prior"]["combined_usd"],
        "known_usd": figures["prior"]["known_usd"],
    }

    # prior_legacy_stage_count
    prior = [
        {"label": "old", "cost_status": "actual", "cost_usd": 0.1, "stage_count": 3},
        {"label": "new", "cost_status": "actual", "cost_usd": 0.1, "iteration_count": 2, "stage_count": 9},
        {"label": "none", "cost_status": "estimated", "cost_usd": None},
    ]
    payload = _payload(prior=prior)
    figures = cost_accounting.report_figures(payload)
    cases["prior_legacy_stage_count"] = {
        "items": figures["prior"]["items"],
    }

    # prior_missing_costs_file
    payload = _payload(prior=None)
    figures = cost_accounting.report_figures(payload)
    cases["prior_missing_costs_file"] = {
        "items": figures["prior"]["items"],
        "known_usd": figures["prior"]["known_usd"],
    }

    # deviation_pending
    payload = _deviation(None, 0.5)
    cases["deviation_pending_no_measurement"] = {
        "status": cost_accounting.report_figures(payload)["node_deviations"]["a"]["status"],
    }
    payload = _deviation({"minutes": 1, "cost_usd": 0.5}, 0.5, state="running")
    cases["deviation_pending_running"] = {
        "status": cost_accounting.report_figures(payload)["node_deviations"]["a"]["status"],
    }

    # deviation_unavailable
    payload = _deviation({"minutes": 1, "cost_usd": None}, 0.5)
    cases["deviation_unavailable_no_cost"] = {
        "status": cost_accounting.report_figures(payload)["node_deviations"]["a"]["status"],
    }
    payload = _deviation({"minutes": 1, "cost_usd": 0.5}, None)
    cases["deviation_unavailable_no_estimate"] = {
        "status": cost_accounting.report_figures(payload)["node_deviations"]["a"]["status"],
    }
    payload = _deviation({"minutes": 1, "cost_usd": 0.5}, "nodecision")
    cases["deviation_unavailable_no_decision"] = {
        "status": cost_accounting.report_figures(payload)["node_deviations"]["a"]["status"],
    }

    # deviation_delta_percent
    payload = _deviation({"minutes": 1, "cost_usd": 0.75}, 0.5)
    figures = cost_accounting.report_figures(payload)["node_deviations"]["a"]
    cases["deviation_delta_percent_positive"] = {
        "status": figures["status"],
        "delta_usd": figures["delta_usd"],
        "percent": figures["percent"],
    }
    payload = _deviation({"minutes": 1, "cost_usd": 0.25}, 0.5, state="failed")
    figures = cost_accounting.report_figures(payload)["node_deviations"]["a"]
    cases["deviation_delta_percent_negative"] = {
        "status": figures["status"],
        "delta_usd": figures["delta_usd"],
        "percent": figures["percent"],
    }

    # deviation_zero_estimate
    payload = _deviation({"minutes": 1, "cost_usd": 0.1}, 0)
    figures = cost_accounting.report_figures(payload)["node_deviations"]["a"]
    cases["deviation_zero_estimate"] = {
        "status": figures["status"],
        "percent": figures["percent"],
    }

    # deviation_measured_by_bet
    payload = _deviation({"minutes": 1, "cost_usd": 0.5}, 0.5, state="running",
                         bets=[{"node_id": "a"}])
    figures = cost_accounting.report_figures(payload)["node_deviations"]["a"]
    cases["deviation_measured_by_bet"] = {
        "status": figures["status"],
        "delta_usd": figures["delta_usd"],
    }

    # template_pinned_keys — the top-level keys the template reads from DATA
    template_path = pathlib.Path(oracle.path) / "dag-template.html"
    template_text = template_path.read_text()
    template_keys = sorted(set(re.findall(r"DATA\??\.(\w+)", template_text)))
    cases["template_pinned_keys"] = {
        "keys": template_keys,
    }

    # template_no_arithmetic
    cases["template_no_arithmetic"] = {
        "has_reduce": "reduce(" in template_text,
        "has_knownPrior": "knownPrior" in template_text,
        "has_stage_count": "item.stage_count" in template_text,
        "has_estimatedCost_plus": "estimatedCost+" in template_text,
    }

    # Assert the unavailable-vs-zero distinction is present
    # Zero estimate: status "ok" with a delta and percent (which is None)
    zero_payload = _deviation({"minutes": 1, "cost_usd": 0.1}, 0)
    zero_dev = cost_accounting.report_figures(zero_payload)["node_deviations"]["a"]
    assert zero_dev["status"] == "ok", (
        f"zero-estimate deviation should be 'ok', got {zero_dev['status']!r}")
    assert zero_dev["percent"] is None, (
        f"zero-estimate deviation percent should be None, got {zero_dev['percent']!r}")
    # Missing estimate: status "unavailable" with null delta/percent
    missing_payload = _deviation({"minutes": 1, "cost_usd": 0.1}, None)
    missing_dev = cost_accounting.report_figures(missing_payload)["node_deviations"]["a"]
    assert missing_dev["status"] == "unavailable", (
        f"missing-estimate deviation should be 'unavailable', got {missing_dev['status']!r}")
    assert missing_dev["delta_usd"] is None, (
        f"missing-estimate delta_usd should be None, got {missing_dev['delta_usd']!r}")

    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "report.json",
    "derive": derive_report,
    "project": project,
}