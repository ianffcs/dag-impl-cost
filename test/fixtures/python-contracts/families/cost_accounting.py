"""Family: cost_accounting — priced_metric over a fixed pricing sample."""

# Pricing sample and priced-metric inputs are contract fixtures; they live here
# so the corpus can be regenerated from the oracle alone.
_PRICING_SAMPLE = {
    "deepseek-v4-1-flash": {"input_per_million": 0.14, "output_per_million": 0.42, "provider": "deepinfra"},
    "deepseek-v4-flash-0731": {"input_per_million": 0.06, "output_per_million": 0.18, "provider": "deepinfra"},
}
_PRICED_METRIC_CASES = [
    {"model": "deepseek-v4-1-flash", "input_tokens": 1000, "output_tokens": 500, "cached_tokens": 0},
    {"model": "unknown-model", "input_tokens": 10, "output_tokens": 10, "cached_tokens": 0},
    {"model": "deepseek-v4-1-flash", "input_tokens": None, "output_tokens": None, "cached_tokens": None},
]


def derive_cost_accounting(oracle):
    cost_accounting = oracle.load("cost_accounting")
    priced_cases = []
    for case in _PRICED_METRIC_CASES:
        priced_cases.append({
            "input": case,
            "expected": cost_accounting.priced_metric(case, _PRICING_SAMPLE),
        })
    return {"pricing_sample": _PRICING_SAMPLE, "priced_metric_cases": priced_cases}


def project(fixture, derived):
    return {
        "pricing_sample": derived["pricing_sample"],
        "priced_metric_cases": derived["priced_metric_cases"],
    }


FAMILY = {
    "fixture": "cost_accounting.json",
    "derive": lambda oracle, tmp: derive_cost_accounting(oracle),
    "project": project,
}
