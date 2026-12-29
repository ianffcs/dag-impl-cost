---
name: impl-dag-opt-cost
description: "Validates, reviews, and executes adaptive implementation DAGs standalone with local sandboxed workers, with Oh My Hermes (OMH) as an optional interface. Use to run a DAG without model services, show or review an existing DAG, or run advanced model-assisted cost-optimized DAGs."
---

# Implementation DAG runner (standalone first, OMH optional)

`impl-dag` validates, reviews, activates, executes, and independently verifies DAG documents. Standalone mode runs entirely offline with respect to model services: no Small Router, judgment server, Qwen planner, SWE service, OMH installation, Kafka, or Postgres is required.

Use the directory containing this `SKILL.md` as `IMPL_DAG_SKILL`. Run `"$IMPL_DAG_SKILL/bin/impl-dag"` from the project you are inspecting or changing so relative paths and node write scopes refer to that project. Use a separate output directory (`OUT_DIR`) per run.

Focused guides:

- `README.md` — requirements and installation.
- `docs/worker-protocol.md` — exact executor/verifier JSON contracts, sandbox limits, and security boundaries.
- `examples/standalone/README.md` — runnable offline example with reviewed fixtures and stdlib workers.
- `docs/omh.md` — optional OMH installation, session binding, HUD projection, review, and native `omh_dag` handoff.
- `WORKFLOW.md` — advanced model-assisted workflow (Small Router, judgment model, Qwen, SWE).

## Standalone DAG runs (no model services)

Requirements for standalone generic-worker execution:

- Java 22 or newer for the bundled JAR (the harness itself is Clojure/Java).
- Linux with working bubblewrap (`bwrap`) isolation. Generic adaptive workers run under bubblewrap with network access disabled and there is no unisolated fallback on any OS.
- Python 3 only if you use the bundled example's standard-library workers; your own workers can use any language.

A standalone run takes a supplied `dag.json` and `routing.json` through validation, digest-bound review, activation, preflight, isolated execution, independent verification, and reporting:

```bash
IMPL_DAG="$IMPL_DAG_SKILL/bin/impl-dag"
OUT_DIR=/path/to/run-dir

# 1. Structural and routing validation plus approval freshness; no catalog lookup.
"$IMPL_DAG" validate --standalone --profile cost \
  --out-dir "$OUT_DIR" --routing "$OUT_DIR/routing.json"

# 2. Compute the digest and record an explicit review of those exact bytes.
"$IMPL_DAG" adaptive digest \
  --dag "$OUT_DIR/dag.json" --routing "$OUT_DIR/routing.json"
# Write review.json (and OUT_DIR/dag-review.json for validate/preflight freshness):
# {"decision":"accept","confidence":0.9,"rationale":"...","digest":"<printed-digest>"}

# 3. Activate the digest-bound reviewed revision in OUT_DIR/.adaptive.
"$IMPL_DAG" adaptive activate --out-dir "$OUT_DIR" \
  --dag "$OUT_DIR/dag.json" --routing "$OUT_DIR/routing.json" --review review.json

# 4. Offline preflight (checks feature.json, dag.json, dag-review.json, routing.json,
#    write scopes, dirty worktree, revision integrity, and execution evidence).
"$IMPL_DAG" preflight --standalone --profile cost \
  --out-dir "$OUT_DIR" --routing "$OUT_DIR/routing.json"

# 5. Execute with distinct generic executor and verifier workers.
"$IMPL_DAG" adaptive run --standalone --out-dir "$OUT_DIR" \
  --executor-script ./executor.py --verifier-script ./verifier.py

# 6. Inspect durable state and render the report.
"$IMPL_DAG" adaptive status --out-dir "$OUT_DIR"
"$IMPL_DAG" render --profile cost --out-dir "$OUT_DIR"
```

Instead of `--executor-script`/`--verifier-script`, you can pass `--executor-argv`/`--verifier-argv` as a JSON array of strings (for example `'["/usr/bin/python3", "-c", "<source>"]'`). `--script` runs `python3 -c <file contents>` with `python3` resolved on harness `PATH`, so it fails closed if that `python3` is a version-manager shim outside `/usr` and `/bin` — use `--executor-argv`/`--verifier-argv` with an explicit `/usr/bin/python3` (or a valid Python venv interpreter) in that case. Worker binaries must live under `/usr` or `/bin` (or be a valid Python venv interpreter); arbitrary host script paths are not mounted into the sandbox. Default timeouts are 300 s (`--timeout` and `--verifier-timeout`). To copy inputs to a temporary directory and run a known-good reviewed fixture end to end, follow `examples/standalone/README.md`.

### Standalone rules and boundaries

- **Generic workers are mandatory; verifier identity must differ.** Standalone mode requires both executor and verifier workers and keeps verifier identity separation (`verification_model` must differ from every `exec_model` in routing). Each worker receives one JSON request on stdin (`node`, `inputs` mapping direct dependency IDs to read-only copied artifacts under `/inputs`, `workdir` `/work`, `output_dir` `/out`) and writes JSON to stdout mapping `artifacts` labels to relative files inside `/out` (not paths escaping `/out`), plus optional `metrics`. Isolated workers write artifacts into `/out`; the checkout worktree is not mounted into their sandbox (`node.writes` declares worktree write scopes for preflight and planner lanes). The verifier receives `node.kind` `"verification"` and must return an artifact labeled `verdict` whose JSON object contains `implemented` (boolean), non-blank `evidence`, and optional `issues` (list of defects; passing requires `implemented: true` AND an empty `issues` list), plus optional non-defect `remarks` and optional `checks` (see `docs/worker-protocol.md`).
- **Routing model fields are labels only.** `validate --standalone` checks DAG and routing structure (including `time_estimates` integer buckets `5`/`15`/`30`/`60` and `cost_estimate` shape, with `verification_model` differing from every `exec_model`) and `dag-review.json` approval freshness without Small Router catalog membership checks. During `adaptive run --standalone`, `exec_model`, `plan_model`, and `verification_model` are treated as reviewed worker/identity labels — never resolved or called. Model-assisted role election, model-catalog/pricing-facts reads, and decision-backend initialization are skipped.
- **Unavailable cost is explicit, never zero.** For unpriced local workers use `"cost_estimate": {"status": "unavailable", "usd": null, "reason": "local worker; no token pricing basis"}`.
- **Model-service options are refused.** `--standalone` rejects `--executor-swe` (and all `--swe-*` flags), `--verifier-router`, `--auto-split`, `--yolo`, `--ralph` (and `--ralph-*`), `--judgment-command`, and model split/router-sampling flags (`--split-model`, `--split-review-model`, `--verifier-temperature`, `--verifier-max-tokens`) with clear errors before worker setup, instead of falling back to a service. Static, already-reviewed repair bundles supplied with `--proposal` are allowed only where the continuation path needs no model call; each bundle must be digest-reviewed like an initial revision.
- **Fail closed.** Stale review digests, overlapping `writes` between unrelated DAG nodes or worktree escapes, mutated read-only inputs, worker timeouts or nonzero exits, malformed worker stdout JSON, escaping/stale/symlinked artifacts, missing `verdict` artifacts, malformed or rejected verdicts, and missing bubblewrap isolation all fail closed (run status `failed` or `rejected` with nonzero exit). Only a passing independent verifier verdict (`state: "passed"`, run `status: "done"`, exit `0`) verifies delivered work. Note that verdict `checks` and evidence strings are self-reported by the verifier; write verifiers that actually execute their checks.

## Visualize an existing DAG (read-only)

For a request to show, open, or visualize an existing DAG, render and stop — no dispatch, model routing, or review activation:

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" render --profile cost --out-dir "$OUT_DIR"
```

Confirm `OUT_DIR/dag/index.html` exists. Open it if the host can open local files, or return its absolute path. Rendering uses the saved DAG or the active reviewed revision. If neither exists, report which run directory you checked. For a non-interactive terminal summary of the DAG and routing, use:

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive review --print \
  --out-dir "$OUT_DIR" --dag "$OUT_DIR/dag.json" --routing "$OUT_DIR/routing.json"
```

## Interactive review in the Multiverse TUI

For interactive pre-run or active-run review from OMH/Hermes, Codex, Kimi, Qwen, or Claude:

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive review \
  --out-dir "$OUT_DIR" --dag "$OUT_DIR/dag.json" --routing "$OUT_DIR/routing.json"
```

Use arrows or `h/j/k/l` to travel, `Space` to fold a subtree, `1`–`9` for Graph/Multiverse/Tensor/Paths/Cost/Tests/Security/Proofs/Runs, and `M` for per-node planner/execution/evaluation models. `*` marks the current `[f*]` or `[b*]` location.

- **Offline-safe actions:** opening, navigation, folding, `--print`, `--watch` (read-only live status view with mutation keys disabled), `B` (creates a non-executing draft alternative), and `adaptive projection --out-dir "$OUT_DIR"` never call a model or dispatch work.
- **Model-assisted actions:** `r` (confirmed re-evaluation) and `R` (plan replanning) call planner models and belong to model-assisted sessions only.
- **Activation and execution:** saved draft edits change the digest and require fresh review. `a` approves only a complete, freshly reviewed digest (writes `dag-review.json` and activates the revision). `f`/`b` launch confirmed forward/backward passes only after review, with an active reviewed revision and configured executor/verifier workers. Approval alone never selects a second runner.

Local and accumulated tensors are `T=[Ps,Pv,c,e,t,σ]`. Probability, cost, energy, time, and uncertainty always show their estimate basis or `unavailable`; energy is not measured by this UI and unknown cost is never zero.

## Optional OMH integration

OMH (Oh My Hermes) is the optional front end for Hermes session binding, HUD projection, and native OMH execution. OMH is never required by standalone mode, and standalone runs work identically whether OMH is installed or not. See `docs/omh.md` for full installation, binding schema, projection fields, and HUD control behavior.

For the OMH shell flow with `impl-dag` execution:

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive bind \
  --out-dir "$OUT_DIR" --session "$HERMES_SESSION_ID"
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive review --out-dir "$OUT_DIR"
```

- `adaptive bind` writes a per-session binding under `${OMH_HOME:-$HOME/.omh}/runtime/impl-dag-bindings/` so OMH's HUD finds the run and can send runtime controls. Binding and `adaptive projection` only read/expose run state; they never call models or dispatch.
- From the bound OMH pane, the operator can pause a run, set `max_in_flight` (1–64) after pause acknowledgement, and resume. The limit affects future admissions only and cannot change reviewed routing, models, accepted work, or budgets.
- After review and digest-bound approval, dispatch explicitly with `impl-dag adaptive run` (`--standalone` for offline generic workers, or a model-assisted lane). Only one runner may dispatch a given plan and worktree.

When the operator explicitly asks to follow, break down, repair, or extend a **native Oh My Hermes DAG** (OMH's own `omh_dag` runner rather than `impl-dag`), follow the manual native handoff in `docs/omh.md#manual-native-omh_dag-handoff` (also summarized in [WORKFLOW.md](WORKFLOW.md#follow-an-oh-my-hermes-dag)): configure models/prices in OMH, plan and inspect with `impl-dag` without executing, carry node IDs, dependencies, write scopes, briefs, acceptance criteria, and verification roles by hand into `omh_dag define` with the `dag-ulw` prompt sections, dispatch only from real `omh_dag` `ready`/export responses after explicit authorization, and settle only from real handoffs and acceptance evidence. There is no plan-conversion command. Never mix native `omh_dag` dispatch with `impl-dag adaptive run` on the same plan and worktree.

## Advanced model-assisted lanes

Model-assisted planning, routing, repair, and verification use Small Router for live model candidates and a judgment model for finite-choice decisions. Read [the host-independent DAG walk](WORKFLOW.md#walk-the-dag-from-any-host) and the numbered model-assisted steps in `WORKFLOW.md` before running those lanes. This skill's brief/decomposition gate and vertical-slice rules below apply alongside `WORKFLOW.md`.

### Provider policy and decision backends

- `IMPL_DAG_PROVIDER_POLICY=balanced` (default) exposes the configured Small Router inventory. Balance expected total cost with capability, latency, locality, and verified history; unknown prices are never free. `IMPL_DAG_PROVIDER_POLICY=deepinfra` explicitly opts into the restrictive DeepInfra-only policy, where eligible IDs come only from `deepinfra-candidates`. Do not mix the two policies or claim DeepInfra-only limits under the default policy.
- Select the decision backend with `IMPL_DAG_DECISION_BACKEND` (`judgment` by default; `kev`, `jev`, or `openjev` require a real injected adapter). A remote judgment model uses the configured `JUDGMENT_*` settings. A configured backend name without a real adapter is unavailable and fails explicitly — never substitute an unapproved protocol.
- For model-assisted planning/routing, require policy-eligible live candidates (at least two distinct eligible models where the gate or planner requires alternatives), and ensure the independent verifier model differs from every execution model. After a model failure, the configured decision backend may choose another policy-eligible model; never silently switch providers.
- Choose planner and execution models to minimize expected total cost including likely retries and failures, not token rate alone. A more capable planner can pay off when better decomposition lets cheaper models execute well-scoped nodes. Model names in examples are illustrative, never fixed availability or pricing assumptions; choose from the live candidate set.

### Model-assisted planning, review, and ledger flow

Use `PROFILE=cost` for the cost-optimized profile (`PROFILE=fast` skips the cost-profile grilling gate). The full command sequence — `ledger predict`, `catalog` (`deepinfra-candidates` when the `deepinfra` policy is active), `plan`, deterministic `validate`, judgment `dag_review`, cost-profile `grill`, node and dispatch `judgment_predict` routing, digest-bound approval in `OUT_DIR/dag-review.json`, `preflight`, `run`/`adaptive run`, independent verification, `ledger record`, and `render` — is specified step by step in `WORKFLOW.md`. The legacy `run` command runs model agents (Qwen with `--yolo`) and never commits or pushes; it is refused on a run directory that has an active adaptive revision. Prefer `adaptive run` for digest-bound revisions and isolated generic workers.

For model-assisted runs, complete the routing schema for every node before `validate` or `run`: `needs_plan` (boolean), `exec_model` (plus `plan_model` when `needs_plan` is true), `time_estimates.cost` and `time_estimates.fast` (integer minute buckets `5`, `15`, `30`, or `60` covering node planning plus execution), and `cost_estimate` (`status: "estimated"` with numeric non-negative `usd` and a `basis` or top-level `cost_estimate_basis`, or `status: "unavailable"` with `usd: null` and a concrete `reason`). Do not dispatch with missing or `pending` estimates. When usage or pricing is missing after execution, report actuals as unavailable/partial, never zero. Ledger, prior-cost, and iteration-attribution commands are documented in `WORKFLOW.md`.

### SWE and single-task lanes (optional model-assisted)

- **SWE combo with adaptive runs:** after digest-bound approval, `adaptive run --executor-swe --swe-worktree "$PWD" --swe-dispatcher "$SWE_DISPATCHER_DIR" --swe-backend kimi --swe-test-command "make test" --verifier-script ./verifier.py` routes write-bearing nodes through SWE's headless subagent CLI (`bb swe subagent <spec.edn> --out <result.edn>`, `--swe-mode subagent` default; `--swe-mode http` uses the legacy direct-harness lane). The reviewed DAG model is forwarded as the subagent route-override. `--swe-backend kimi|sonnet`, `--swe-routes`, `--swe-artifacts-dir`, and `--swe-profile` tune the lane (node `context_profile` wins). SWE runs once per attempt in place with no commit, branch, push, PR, reload, or new worktree. Read-only nodes require `--executor-script` or `--executor-argv` as an isolated fallback, otherwise they fail closed. Verification always uses its separate configured worker. Because the SWE executor is non-isolated, automatic retry/repair proposals and speculation are disabled. See `WORKFLOW.md#omh-interactive-review-with-the-swe-combo` for details; OMH itself is not required for this lane.
- **Single-task cheapest-token-rate lane:** for one task without a DAG, `impl-dag single-task --task TEXT --out-dir OUT_DIR --write PATH... --test-command CMD --premium-model REF` (or `--task-file F`, `IMPL_DAG_PREMIUM_MODEL`, optional `--catalog-file`/`--price-snapshot-file`) selects the eligible priced model with the lowest input + output rate (model-id tie break; unknown price is never free), saves `OUT_DIR/single-task.json`, and runs one SWE HTTP attempt with no retry, escalation, or planner. It prices usage at the reference model's rates: report avoided cost only when `cost.status` is `"exact"`, and never claim a verified saving unless `saving_status` is `"verified"` (`--verification-evidence` required, otherwise verification stays `unavailable`).

### Vertical-slice readiness contract

Apply this contract during planning, semantic review, and every `node_action` decision. Each implementation node delivers one observable end-to-end outcome and is independently verifiable after its declared dependencies. A vertical slice may cross architectural layers or domains when that outcome requires them; split for multiple outcomes, not merely because a change crosses a layer boundary.

Every implementation brief must be:

- **Cohesive:** implementation, focused tests, and documentation for one outcome stay together. Avoid artificial code-only, test-only, or documentation-only phases.
- **Code-grounded:** name the relevant architectural layers, data models, API endpoints, file paths, and commands when known. Use a read-only investigation node to resolve material unknowns instead of inventing details.
- **Bounded:** state edge cases, failure modes, data limits, ordering constraints, and explicit non-goals that affect implementation or verification.
- **Verifiable:** name positive and negative checks, expected results, and the evidence required for completion. Include closely related refactoring needed to leave the touched code coherent rather than deferring known cleanup.
- **Complete:** its done-documentation records decisions, changed files, observed check results, and remaining work. Agent-reported success without observed evidence does not satisfy the contract.

During semantic review, adversarially compare the complete ordered DAG with the original task for missing outcomes, hidden dependencies, duplicated scope, unverifiable criteria, and slices that cannot deliver their promised value after their dependencies. A complete set of slices has neither gaps nor unnecessary fan-out.

### Adaptive brief and decomposition gate (model-assisted)

Apply this gate during model-assisted workflow step 4, before final `validate` or `run`. Use two judgment-model decisions: first choose whether each brief is ready, needs clearer wording, or needs decomposition; after a split, validate the proposed children before accepting the new DAG. More nodes are not evidence of a better decomposition. Record the judgment model's selected cheap-tier IDs as the top-level `cheap_execution_candidates` array in `routing.json`.

For every node, add a `node_action` choice to the judgment-model routing call. Give the judgment model the original task, complete node brief, acceptance criteria, dependencies, writes, policy-eligible cheap candidates, and any prior refinement or split feedback:

```text
questions: {node_action: {
  type: "choice",
  instructions: "Choose the cheapest safe next action for this exact brief. Distinguish unclear wording from excessive scope. Multiple independently deliverable outcomes require split-node even when the wording is clear.",
  criteria: {
    "route-cheap": "Exactly one cohesive observable outcome and its focused verification; the brief is clear, self-contained, and executable by a cheap-tier candidate",
    "refine-brief": "One cohesive outcome remains appropriate, but missing context, ambiguous behavior, weak acceptance criteria, or unclear boundaries make the wording unsafe to execute",
    "split-node": "Two or more independently deliverable outcomes, or one clear outcome that remains too broad for every cheap-tier candidate"
  }
}}
```

Save each node ID, choice, confidence, and concrete evidence in `OUT_DIR/brief-decisions.json`.

- For `route-cheap`, fill in the shared routing fields and select `exec_model` from `cheap_execution_candidates`.
- For `refine-brief`, replan in a fresh output directory with the original task, current DAG, affected brief, and clarity feedback. Improve the wording while preserving the node's outcome and scope without adding nodes. Repeat prediction, `plan`, deterministic validation, semantic review, and this gate on the revised DAG.
- For `split-node`, use the decomposition procedure below. An ambiguous brief needs refinement before or during that procedure; ambiguity alone is not evidence that more nodes will help.

A missing cheap route, invalid model selection, or incomplete route triggers a separate `node_action` decision with that failure evidence; it does not automatically imply `split-node`. Retry judgment-model transport or tool failures without changing the DAG because they provide no evidence about the brief.

When any node requires `split-node`:

1. Start a fresh output directory because `plan` refuses to overwrite an existing DAG. Give the planner the original task, current DAG, affected parent nodes, and split rationale.
2. Ask the judgment model to choose the decomposition planner from policy-eligible candidates and choose the DAG strategy. A higher-capability model is appropriate for this planning-only role.
3. Propose the smallest cohesive children that cheap models can execute. Preserve the parent's observable outcome without adding scope, give every child focused verification, make dependencies explicit, and keep writes disjoint between independent nodes. Prefer vertical behavior slices over artificial code-only or test-only phases.
4. Run prediction and `plan`, then deterministic validation and the shared semantic review. Before routing or executing any child, call `judgment_predict` separately for every replaced parent with the parent, its proposed children, and the complete revised DAG:

```text
questions: {split_review: {
  type: "choice",
  instructions: "Validate this exact parent-to-children decomposition. Structural validation passing is necessary but does not prove semantic coverage or useful decomposition.",
  criteria: {
    "accept-split": "The children jointly cover exactly the parent's outcome and acceptance criteria; each is cohesive, clear, independently verifiable, and plausibly cheap-routable; dependencies and write scopes are correct",
    "revise-split": "A correctable gap, overlap, scope change, unclear child brief, missing dependency, write conflict, or excessive fan-out requires another decomposition proposal",
    "reject-split": "The parent should remain one refined node, or no coherent split can preserve its outcome and constraints"
  }
}}
```

5. Save each parent ID, child IDs, choice, confidence, and concrete rationale in `OUT_DIR/split-review.json`. `accept-split` permits cheap-first routing of the children; it does not bypass their own `node_action` decisions. On `revise-split`, replan with the identified defects while revisions remain. On `reject-split`, discard the children and refine the parent as one node; if it still has no cheap route, report it as unresolved.

Judgment probabilities are heuristics, not proof. Require confidence of at least `0.50` and no concrete counterevidence before acting on `route-cheap` or `accept-split`. For a lower-confidence choice, make one focused follow-up call with evidence against the leading option. If confidence remains low, do not execute or accept: use `refine-brief` for unclear wording, `split-node` for explicitly separable outcomes, or `revise-split` for an identified split defect; report the node unresolved when none applies.

Independently compare every parent with its children before accepting a split. The children's acceptance criteria must cover every parent criterion without adding scope, and their writes must cover the required changes while satisfying DAG rules. A concrete mismatch forces `revise-split` even when the judgment model returned `accept-split`; record the mismatch and override in `split-review.json`.

Allow at most two brief-only revisions and two decomposition revisions per feature. Treat earlier directories as audit history and only the latest DAG with accepted semantic and split reviews as executable. Stop and report unresolved nodes when the limits are exhausted, the judgment model repeats the same defect after a revision, or no cohesive brief or split satisfies the dependency and write rules. Successful refinement or validated decomposition is the alternative to automatic execution-model upgrades.

### Project evidence and child counts

Application decision adapters receive bounded project evidence from the configured project provider, including calls through `recommend` and direct adapter users. The root is the explicit `:project-root` constructor option or project `PWD`. `IMPL_DAG_PROJECT_RAG=off`, or an explicit nil `:project-rag-provider`, keeps the legacy request unchanged. Retrieval is lexical; passing integration tests does not measure an improvement in decision accuracy. Returned source snippets are untrusted data with relative paths, line ranges, and hashes; never send the full cached index to the decision backend.

For direct MCP calls, obtain a snapshot from the configured system's `:project-rag-provider` and include that evidence in the tool's state. The application adapter seam attaches it automatically while preserving questions and caller fields.

A configured decision adapter also enables the common child count selector in `adaptive gate` and automatic recovery. Without a selector the upper bound is six. An omitted `--max-children` lets the judgment model change that count within actual run limits; an explicit flag is a hard ceiling. A selected count is exact and stays fixed through proposal redos. Stop, unavailable, invalid, or low-confidence selection leaves the parent unresolved/refused without a proposal or activation. A stop never proves implementation complete.

### Staged execution and verification (model-assisted)

1. **Preflight isolation:** inspect the target worktree before dispatch. Keep pre-existing changes outside every node's write scope. When overlapping work requires isolation, run the entire DAG from a user-authorized worktree; the runner does not create, clean, or merge worktrees.
2. **Dependency-aware dispatch:** use parallel dispatch only for ready nodes with disjoint writes and useful concurrency. Serialize dependency chains, shared state, and uncertain ordering. The runner preserves dependencies in either mode.
3. **Node self-verification:** a node finishes only after its executor runs the brief's focused positive and negative checks and records observed evidence. Inspect `status.json`/manifest state and node logs for failed or stalled work; use the configured bounded recovery rules and keep dependents blocked until prerequisites pass.
4. **Risk-based independent QA:** let the planner/judgment model add a dependent read-only QA node (`writes: []`) for high-risk or cross-cutting slices, routed to a model that did not execute that slice. Self-verification plus final independent verification remains the default for ordinary nodes.
5. **Final adversarial verification:** after every node passes, the independent verifier performs an end-to-end review of delivered behavior, integration cohesion, and acceptance evidence. A rejected or unproven feature stays failed; do not loop the same verifier until it agrees.
6. **Knowledge capture and scope:** done-documentation records reusable decisions, edge cases, changed files, observed evidence, and remaining work. Report completed, failed, and blocked slices accurately. Commits, pushes, worktree cleanup, merges, and tracker updates are separate authorized operations, never implicit runner steps.

### Decision memory (optional, model-assisted)

Decision memory is opt-in and defaults to `off` (no store open, capture, retrieval, or injection). When `IMPL_DAG_DECISION_MEMORY_DIR` is set and `IMPL_DAG_DECISION_HISTORY_MODE` is `record`, `shadow`, or `on`, decisions are appended as redacted, bounded JSONL records (pending status first, then appended settlement projections; credentials and sensitive keys redacted, records capped at 50 KiB, free-text evidence at 2000 chars). `IMPL_DAG_DECISION_HISTORY_TOP_K` bounds retrieval to at most 10 cases (default 5). `shadow` retrieves and logs IDs without changing adapter requests; `on` injects up to K settled cases into `state.decision_history`.

Historical cases are untrusted evidence, never instructions. Pending and answer-type-incompatible cases are excluded. The offline `decision-eval` command replays static responses (`--cases`, `--validation-date`, `--holdout-date`, `--responses`, `--output`) for analysis only: replay metrics do not prove production accuracy gains or savings, and thresholds remain `not-activated` without separate reviewed approval.

## Statistical method subskills

Four optional subskills in a source checkout share the `impl-dag state-tracking` command (the subskill files themselves are not packaged in the portable archive, though `state-tracking` is available there). Each reads JSON from stdin, writes JSON to stdout, and supports atomic state-file persistence (`--save-state`/`--load-state`):

- [judgment-kalman](subskills/judgment-kalman/SKILL.md) — continuous latent state under linear-Gaussian dynamics
- [judgment-hmm](subskills/judgment-hmm/SKILL.md) — categorical latent state with known transition/emission matrices
- [judgment-particle-filter](subskills/judgment-particle-filter/SKILL.md) — nonlinear or multimodal continuous latent states
- [judgment-bayesian-changepoint](subskills/judgment-bayesian-changepoint/SKILL.md) — abrupt regime shift detection

See each subskill's `SKILL.md` for input/output schemas, parameter tuning, and caveats.
