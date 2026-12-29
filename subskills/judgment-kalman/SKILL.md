---
name: judgment-kalman
description: Use when tracking continuous latent health, risk, position, or velocity from judgment model heuristic judgments under linear-Gaussian dynamics with the shared impl-dag state-tracking command. Use when the user asks for Kalman filtering of judgment model confidence sequences, state estimation from scalar observations, or requests the judgment-kalman subskill.
---

# judgment model Kalman Filter — subskill

Track a continuous latent scalar state from a sequence of judgment model heuristic judgments using a standard linear-Gaussian Kalman filter. Delegates computation to `impl-dag state-tracking`.

## When to use

- A judgment model `ordinal` or `score` judgment sequence needs smoothing into a latent health, risk, or position estimate.
- The underlying dynamics are approximately linear with Gaussian noise (no abrupt regime shifts — use BCPD; no categorical latent states — use HMM).
- You need per-step uncertainty (covariance) and model-fit diagnostics (log-likelihood).

## Input schema (JSON, stdin)

```json
{
  "mean": 0.0, "variance": 1.0,
  "F": 1.0, "H": 1.0, "Q": 0.1, "R": 0.5,
  "observations": [
    {"value": 0.5, "confidence": 0.8, "timestamp": "t=1"}
  ]
}
```

| Field | Type | Description |
|-------|------|-------------|
| `mean` | float | Prior state mean (default 0) |
| `variance` | float | Prior state variance, > 0 (default 1) |
| `F` | float | State transition scalar (default 1.0) |
| `H` | float | Observation scalar (default 1.0) |
| `Q` | float | Process noise variance, >= 0 (default 0.01) |
| `R` | float | Observation noise variance, > 0 (default 0.5) |
| `observations` | list[dict] | Each: `{value: float, confidence?: float, timestamp?: str}` |

## Output schema (stdout)

```json
{
  "results": [{"mean": 0.375, "variance": 0.2857, "residual": -0.5, "log_likelihood": -1.265}],
  "state": {"mean": 0.375, "variance": 0.2857}
}
```

## Usage

```bash
# One-shot
echo '{"mean":0,"variance":1,"F":1,"H":1,"Q":0.1,"R":0.5,"observations":[{"value":0.5}]}' \
  | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking

# Chained with atomic state-file persistence
echo '{"mean":0,"variance":1,"F":1,"H":1,"Q":0.1,"R":0.5,"observations":[{"value":0.5}]}' \
  | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking --save-state /tmp/kf-state.json
echo '{"F":1,"H":1,"Q":0.1,"R":0.5,"observations":[{"value":0.9}]}' \
  | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking --load-state /tmp/kf-state.json
```

`--load-state` overrides `mean`/`variance` with saved values. On error, exits code 1 with `{"error": "reason"}`.

## Parameter tuning

- **Q (process noise)**: Higher = more responsive but noisier. Stable process: 0.01. Drifting: 0.1+.
- **R (observation noise)**: Lower = more weight on measurement. judgment model confidence is a **heuristic** — do not mechanically map to R. Default 0.5 for 0-10 ordinal scores.
- **variance (prior)**: Set high (1.0) when prior mean is a guess. Converges quickly.
- **F (transition)**: 1.0 for random-walk. > 1.0 for known drift.

## Caveats

- **judgment model confidence is a heuristic.** It must not silently become calibrated observation variance. The command accepts `confidence` for metadata only — map it to R explicitly at the call site.
- **Positive-definite variance required.** Zero or negative prior variance produces an error.
- **Scalar only.** For multi-dimensional state tracking, use the full `judgment-kalman-filter` skill.
- **Linear-Gaussian only.** Not for nonlinear systems, multimodal distributions, or categorical states.
- **State file persistence is atomic** (temp+rename). Single-process only.

## Reference

The implementation lives in `src/impl_dag/state_tracking.clj` in the source repository.
