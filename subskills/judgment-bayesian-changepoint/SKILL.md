---
name: judgment-bayesian-changepoint
description: Use when detecting abrupt mean or variance regime shifts in numeric judgment model judgment sequences rather than merely smoothing gradual fluctuations via the shared impl-dag state-tracking command. Use when the user asks for change-point detection of judgment model judgment sequences, run-length posterior tracking, regime shift detection, or requests the judgment-bayesian-changepoint subskill.
---

# judgment model Bayesian Change-Point Detection — subskill

Detect **abrupt regime shifts** in numeric judgment model judgment sequences using an online Bayesian change-point detection filter with a conjugate Normal-Inverse-Gamma prior. Delegates to `impl-dag state-tracking`.

## When to use

- judgment model judgments shift between distinct regimes (e.g., normal → degraded → critical) and you need to detect **when** the shift occurs.
- You need the **run-length posterior** — the probability distribution over how many steps since the last change point.
- The Kalman filter's gradual smoothing is insufficient; you need explicit change-point attribution.

## Input schema (stdin, `changepoint` subcommand)

```json
{"prior_hyperparams":{"mu0":0.0,"kappa0":1.0,"alpha0":1.0,"beta0":1.0},"hazard_rate":0.01,"observations":[0.1,0.2,0.15,4.8,5.1,4.9]}
```

| Field | Type | Description |
|-------|------|-------------|
| `prior_hyperparams` | dict | NIG prior: `mu0` (finite), `kappa0` (>0), `alpha0` (>0), `beta0` (>0). Vague default: `{"mu0":0,"kappa0":1,"alpha0":1,"beta0":1}`. |
| `hazard_rate` | float | Prior probability of a change at each step. Must be in (0, 1]. |
| `observations` | list[float] | Non-empty sequence of numeric observations. All must be finite. |

## Output schema (stdout)

```json
{
  "results": [
    {
      "most_probable_run_length": 5,
      "change_prob": 0.87,
      "predictive_log_prob": -3.14
    }
  ],
  "final_most_probable_run_length": 5,
  "final_change_prob": 0.87,
  "final_run_length_probs": [0.87, 0.10, 0.03, ...]
}
```

| Field | Type | Description |
|-------|------|-------------|
| `results` | list[dict] | Per-step: `most_probable_run_length` (int), `change_prob` (float in [0,1]), `predictive_log_prob` (float) |
| `final_most_probable_run_length` | int | Most probable run length at the final step |
| `final_change_prob` | float | P(change at final step) |
| `final_run_length_probs` | list[float] | Full run-length posterior at the final step |

## Usage

```bash
# Detect a regime shift in a short sequence
echo '{"prior_hyperparams":{"mu0":0.0,"kappa0":1.0,"alpha0":1.0,"beta0":1.0},"hazard_rate":0.01,"observations":[0.1,0.2,0.15,4.8,5.1,4.9]}' \
  | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking changepoint

# Higher hazard rate = more sensitive to changes
echo '{"prior_hyperparams":{"mu0":0.0,"kappa0":1.0,"alpha0":1.0,"beta0":1.0},"hazard_rate":0.1,"observations":[0.1,0.2,0.15,4.8,5.1,4.9]}' \
  | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking changepoint
```

## Parameter tuning

- **`hazard_rate`:** Lower values (0.001–0.01) → more conservative (fewer false positives). Higher values (0.05–0.1) → more sensitive but more false alarms. Start at 0.01.
- **`kappa0`:** Larger → prior mean is more influential. Smaller → data dominates faster. Start at 1.0.
- **`alpha0`, `beta0`:** Control prior variance uncertainty. `alpha0 = beta0 = 1` is a vague prior. Larger `alpha0`/`beta0` → stronger prior on variance.
- **`mu0`:** Set to the expected mean of the first regime. If unknown, 0.0 is a reasonable default.

## Caveats

- **judgment model judgments are heuristics.** A change-point detection result is only as reliable as the judgment sequence.
- **Hazard rate is fixed.** This filter does not learn the hazard rate from data. Use an HMM with learned transition probabilities for that.
- **Run-length posterior grows linearly** with the number of steps since the last change. Truncated at 200 entries to bound memory. After truncation, the tail mass is merged into the last bin.
- **Numerical underflow** is handled by assigning a uniform run-length posterior when all predictive probabilities vanish. This is a safe fallback but produces no change signal.
- **State persistence** uses `--save-state`/`--load-state` like the other modes (atomic temp+rename). Single-process only. A continued run equals one uninterrupted run; `prior_hyperparams` in the new input is then ignored.
- **Not a smoother.** The filter is online (causal); it cannot retroactively revise past change-point probabilities after seeing future data.

## Reference

The implementation lives in `src/impl_dag/state_tracking.clj` in the source repository.
