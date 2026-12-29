---
name: judgment-hmm
description: Use when tracking categorical latent states such as normal, degraded, or critical from discrete judgment model judgments with known transition and emission matrices via the shared impl-dag state-tracking command. Use when the user asks for HMM filtering of judgment model judgment sequences, categorical state estimation from discrete observations, or requests the judgment-hmm subskill.
---

# judgment model Hidden Markov Model — subskill

Track categorical latent state (e.g., `normal`, `degraded`, `critical`) from discrete judgment model observations via scaled forward filter + Viterbi decoding. Delegates to `impl-dag state-tracking`.

## When to use

- judgment model judgment sequence needs smoothing into a **categorical** latent state (not continuous — use Kalman).
- Markovian dynamics with known transition/emission probabilities.
- Need most likely state path (Viterbi), per-step beliefs, and uncertainty (entropy).

## Input schema (stdin, `hmm` subcommand)

```json
{
  "pi": [0.6, 0.3, 0.1],
  "A": [[0.8, 0.15, 0.05], [0.1, 0.7, 0.2], [0.05, 0.15, 0.8]],
  "B": [[0.9, 0.1], [0.5, 0.5], [0.1, 0.9]],
  "observations": [0, 1, 0, 1, 1],
  "previous_state": [0.6, 0.3, 0.1]
}
```

| Field | Type | Description |
|-------|------|-------------|
| `pi` | list[float] | Initial state distribution (sums to 1.0) |
| `A` | list[list[float]] | N×N transition matrix (each row sums to 1.0) |
| `B` | list[list[float]] | N×M emission matrix (each row sums to 1.0) |
| `observations` | list[int] | Symbol indices (0..M-1) |
| `previous_state` | list[float] or object | (Optional) Overrides `pi`. A list is the belief at the first observation; `{"final_state": [...]}` is the belief after the last observation of an earlier run, so one transition is applied first |

All probabilities must be non-negative and finite. Invalid probabilities, non-stochastic rows, and out-of-range symbols return actionable errors.

## Output schema (stdout)

```json
{
  "filtered_probs": [{"state_probs": [0.947, 0.053, 0.0], "most_likely_state": 0, "entropy": 0.206}],
  "state_sequence": [0, 0, 0, 1, 1],
  "log_likelihood": -3.142,
  "entropy": 0.206,
  "final_state": [0.947, 0.053, 0.0]
}
```

| Field | Type | Description |
|-------|------|-------------|
| `filtered_probs` | list[dict] | Per-step: `state_probs` (normalized), `most_likely_state`, `entropy` (nats) |
| `state_sequence` | list[int] | Viterbi most-likely state path |
| `log_likelihood` | float | Log-likelihood of observations given model |
| `entropy` | float | Final-step Shannon entropy (nats) |
| `final_state` | list[float] | Final posterior — pass `{"final_state": [...]}` as `previous_state` for chaining |

## Usage

```bash
# One-shot
echo '{"pi":[0.6,0.4],"A":[[0.7,0.3],[0.4,0.6]],"B":[[0.8,0.2],[0.3,0.7]],"observations":[0,1,0]}' \
  | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking hmm

# Chained with state persistence
echo '<input>' | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking hmm --save-state /tmp/hmm-state.json
echo '<input>' | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking hmm --load-state /tmp/hmm-state.json
```

`--load-state` starts from the saved `final_state` instead of `pi` and applies one transition before the first new observation, so `filtered_probs` and `final_state` equal those of one uninterrupted run. `log_likelihood` covers the new observations only; add up the runs for the total. `state_sequence` is the best path through the new observations only and can differ from the uninterrupted one.

## Parameter tuning

- **A**: Diagonal-dominant (0.8–0.95) for systems that mostly stay in current state.
- **B**: Row `i` = `P(observation | state=i)`. For a normal state emitting mostly symbol 0, use `B[0] = [0.9, 0.1]`.
- **pi**: Uniform or domain-informed prior. Converges quickly with observations.
- **N**: Keep 2–5 states. Each adds N² + N×M parameters.
- **M**: Match distinct judgment model outcomes. Binary pass/fail → M=2.

## Caveats

- **judgment model judgments are heuristics.** Misspecified emission matrix gives systematically wrong beliefs.
- **No parameter learning.** All matrices user-supplied. Use Baum-Welch (not here) for learning.
- **Scaled forward pass** prevents underflow. `log_likelihood` is exact.
- **Viterbi** gives single most likely path, not marginal probabilities — use `filtered_probs` for those.
- **State file persistence is atomic** (temp+rename). Single-process only.

## Reference

The implementation lives in `src/impl_dag/state_tracking.clj` in the source repository.
