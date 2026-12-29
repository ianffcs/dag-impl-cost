---
name: judgment-particle-filter
description: Use when tracking nonlinear or multimodal continuous latent states from judgment model judgments when linear-Gaussian Kalman assumptions are inadequate via the shared impl-dag state-tracking command. Use when the user asks for particle filtering of judgment model judgment sequences, non-Gaussian state estimation, multimodal belief tracking, or requests the judgment-particle-filter subskill.
---

# judgment model Particle Filter — subskill

Track continuous latent state with **non-Gaussian** or **multimodal** observation models via bootstrap particle filtering. Delegates to `impl-dag state-tracking`.

## When to use

- judgment model judgments follow a **nonlinear** transition (e.g., pendulum dynamics) or **multimodal** observation likelihood (e.g., two distinct regimes could explain the same judgment).
- Kalman filter assumptions (linear-Gaussian) are inadequate.
- Need **effective sample size (ESS)** diagnostics to detect particle degeneracy.

## Input schema (stdin, `particle` subcommand)

```json
{"initial_particles":[[0.0],[1.0],[2.0]],"transition_fn":{"type":"linear","params":{"A":[[1.0]],"Q":[[0.01]]}},"likelihood_fn":{"type":"gaussian","params":{"std":0.5}},"observations":[0.0,0.5,1.0],"seed":42}
```

| Field | Type | Description |
|-------|------|-------------|
| `initial_particles` | list[list[float]] | N×D array (N particles, D dims). Non-empty, all finite. |
| `transition_fn` | dict | Declarative transition model. |
| `likelihood_fn` | dict | Declarative observation likelihood. |
| `observations` | list[float\|list[float]] | Observation sequence. Scalars or D-vectors. |
| `seed` | int | (Optional, default 42) Random seed for reproducibility. |

### Transition types: `linear` (`A @ x + N(0,Q)`) or `nonlinear` (`pendulum` with dt/g).
### Likelihood types: `gaussian` (`N(obs; state[0], std)`) or `bimodal` (mixture of two Gaussians with mean1/mean2/std1/std2/weight1).

## Output schema (stdout)

```json
{"results":[{"state_estimate":[0.123],"covariance":[[0.456]],"ess":2.5,"log_marginal_likelihood":-1.234}],"final_estimate":[0.123],"final_covariance":[[0.456]],"final_ess":2.5}
```

| Field | Type | Description |
|-------|------|-------------|
| `results` | list[dict] | Per-step: state_estimate, covariance, ess, log_marginal_likelihood |
| `final_estimate` | list[float] | Final-step weighted mean |
| `final_covariance` | list[list[float]] | Final-step weighted covariance |
| `final_ess` | float | Final-step effective sample size |

## Usage

```bash
echo '{"initial_particles":[[0.0],[1.0],[2.0]],"transition_fn":{"type":"linear","params":{"A":[[1.0]],"Q":[[0.01]]}},"likelihood_fn":{"type":"gaussian","params":{"std":0.5}},"observations":[0.0,0.5],"seed":42}' | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking particle
echo '{"initial_particles":[[-5.0],[-4.0],[-3.0],[3.0],[4.0],[5.0]],"transition_fn":{"type":"linear","params":{"A":[[1.0]],"Q":[[0.01]]}},"likelihood_fn":{"type":"bimodal","params":{"mean1":-3.0,"std1":0.5,"mean2":3.0,"std2":0.5,"weight1":0.5}},"observations":[-3.0],"seed":42}' | "$IMPL_DAG_SKILL/bin/impl-dag" state-tracking particle
```

## Parameter tuning

- **N:** Start with 100–500. < 10 emits a warning.
- **Q:** Larger → particles spread more, better at tracking rapid changes.
- **Likelihood std:** Smaller → faster degeneracy (resample more often).
- **Resampling:** Systematic resampling at ESS < N/2.
- **Seed:** Always set for reproducibility.

## Caveats

- **judgment model judgments are heuristics.** Misspecified likelihood gives systematically wrong posteriors.
- **Curse of dimensionality.** Need exponentially more particles as D grows. Keep D ≤ 3.
- **Degeneracy.** When ESS < N/2, resampling adds Monte Carlo variance. Monitor `final_ess`.
- **No parameter learning.** Transition/likelihood models are user-supplied.
- **Raw particles omitted from CLI output.** `--save-state` writes them.
- **State persistence** uses atomic temp+rename (single-process only). `--load-state` restores particles, weights and the random generator, so a continued run equals one uninterrupted run; `initial_particles` and `seed` are then ignored.

## Reference

The implementation lives in `src/impl_dag/state_tracking.clj` in the source repository.
