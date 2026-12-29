# Model-assisted implementation DAG workflow

This is the advanced model-assisted reference: planning, routing, and repair decisions use Small Router candidates and a judgment model, and model-assisted execution uses Qwen agents or optional SWE workers. Use it only for authorized implementation work.

- For offline standalone execution without model services, use [Standalone offline operation](#standalone-offline-operation---standalone), `SKILL.md`, and `examples/standalone/README.md`.
- For optional OMH skill installation, session binding, HUD projection, digest review, and the full native `omh_dag` procedure, use `docs/omh.md`.
- For exact generic worker JSON contracts, sandbox rules, and security boundaries, use `docs/worker-protocol.md`. For requirements and general installation, see `README.md`.

Model-assisted runs execute Qwen headless with `--yolo` in legacy `run`; the runner never commits or pushes. Run commands from the target repository and use a new output directory per feature. Every prompt requires done-documentation with decisions, changed files, evidence, and remaining work. Planning gives the feature a durable ID. Only the final independent verifier can mark that feature done.

## Walk the DAG from any host

Load `impl-dag-opt-cost` through the current host's skill picker or open its `SKILL.md` by absolute path. Use its containing directory for `IMPL_DAG_SKILL` and retain the same absolute `OUT_DIR` throughout a walk. An OMH session running in Hermes loads the Hermes skill registration; when using OMH tools from another client, load the skill in that client. OMH is optional and is never needed for standalone mode. The host's shell or an explicitly authorized executor runs the commands.

Discover tools by capability in the current session. Use the available shell for `bin/impl-dag` commands and the exposed typed decision invocation for `judgment_predict` (or its configured decision-backend equivalent) in model-assisted steps. Host prefixes vary. Check the available tool and its input contract before calling. If a required tool is missing, report which step is blocked. Use the shared CLI for `impl-dag` execution even on hosts that also offer their own subagents; the reviewed routing controls worker and verifier selection.

1. For new model-assisted work, classify, plan, and validate using steps 1–5a below. For an existing adaptive run, inspect `bin/impl-dag adaptive status --out-dir OUT_DIR` and the active reviewed revision before choosing the next action. Read the per-node Markdown and accepted dependency evidence for the node under inspection. Opening a graph or Markdown file is a read step. For the client-side Multiverse, use `bin/impl-dag adaptive review --out-dir OUT_DIR --dag DAG.json --routing ROUTING.json`; navigation, folding, path ranking, `B` (draft alternative), `--print`, and `adaptive projection` never call a model or dispatch work. Model changes and re-evaluation affect only the durable draft until fresh digest-bound approval. `f`/`b` launch confirmed forward/backward passes only with an active reviewed revision and configured executor/verifier workers.
2. Walk forward from prerequisites to dependents. Dispatch through the runner with the reviewed routing. Use persisted node status and artifacts to decide what is ready and what is blocked. Do not execute dependent work while a prerequisite is unresolved.
3. Walk backward from results to prerequisites when diagnosing or verifying. Use the live adaptive graph for a configured backward pass. Preserve stored per-node model and retry settings unless the operator changes them. Review and authorization still govern revision activation.
4. Check the durable result and the independent verifier before reporting completion. A host message, delegation receipt, graph screenshot, or outbox append alone establishes only the observed step.

## Standalone offline operation (--standalone)

`--standalone` is an explicit opt-in mode for running a supplied DAG without any model service. It never requires OMH, Small Router, a judgment server, SWE, Qwen, Kafka, or Postgres. Standalone generic workers require Linux with working bubblewrap (`bwrap`) isolation, with network access disabled inside the sandbox; there is no unisolated fallback. Java 22+ runs the JAR; Python 3 is needed only for the bundled Python example workers.

```bash
IMPL_DAG="$IMPL_DAG_SKILL/bin/impl-dag"

"$IMPL_DAG" validate --standalone --profile cost \
  --out-dir OUT_DIR --routing OUT_DIR/routing.json

"$IMPL_DAG" adaptive digest --dag OUT_DIR/dag.json --routing OUT_DIR/routing.json
# Record review.json with {"decision":"accept","digest":"<digest>","confidence":0.9,"rationale":"..."}
# and save the same accepted review as OUT_DIR/dag-review.json for preflight freshness checks.

"$IMPL_DAG" adaptive activate --out-dir OUT_DIR \
  --dag OUT_DIR/dag.json --routing OUT_DIR/routing.json --review review.json

"$IMPL_DAG" preflight --standalone --profile cost \
  --out-dir OUT_DIR --routing OUT_DIR/routing.json

"$IMPL_DAG" adaptive run --standalone --out-dir OUT_DIR \
  --executor-script ./executor.py --verifier-script ./verifier.py

"$IMPL_DAG" adaptive status --out-dir OUT_DIR
"$IMPL_DAG" render --profile cost --out-dir OUT_DIR
```

Standalone guarantees and limits:

- `--standalone` requires both generic executor and verifier workers (`--executor-script`/`--executor-argv` and `--verifier-script`/`--verifier-argv`; `--executor-argv` takes a JSON array of strings) and runs each under bubblewrap. Verifier identity separation is preserved: `verification_model` must differ from every `exec_model` in routing.
- Workers write artifacts into `/out` (relative paths in stdout `artifacts`, plus optional `metrics`); the checkout worktree is not mounted inside the sandbox, so node `writes` scopes are checked by validation/preflight while worker outputs are artifact-based. See `docs/worker-protocol.md` for interpreter resolution rules (`--executor-script` uses `python3` from harness `PATH`, which must resolve under `/usr` or `/bin`).
- Role election, model-catalog/pricing-facts reads, and decision-backend initialization are skipped. Routing `exec_model`, `plan_model`, and `verification_model` values are treated as reviewed worker/identity labels and are never resolved or called.
- `validate --standalone` validates DAG and routing structure and `dag-review.json` approval freshness without catalog membership checks. `preflight --standalone` keeps required-artifact (`feature.json`, `dag.json`, `dag-review.json`, `routing.json`), write-path, dirty-worktree, revision-integrity, and execution-evidence checks, replacing live Small Router eligibility with the standalone routing identity check.
- Model-service options are refused with clear errors before worker setup: `--executor-swe` (and any `--swe-*`), `--verifier-router`, `--auto-split`, `--yolo`, `--ralph` (and `--ralph-*`), `--judgment-command`, `--split-model`, `--split-review-model`, `--verifier-temperature`, and `--verifier-max-tokens`. Static, already-reviewed repair proposals passed with `--proposal` are allowed only where the continuation path needs no model call.
- Dependency scheduling, write scopes, attempt limits, read-only input checks, and independent verdict validation are unchanged. Invocations without `--standalone` keep their model-assisted role-election and Small Router behavior.

A complete runnable fixture with reviewed inputs and Python standard-library workers is in `examples/standalone/README.md` (the runner script copies inputs to a temporary run directory rather than mutating the source example). Full worker/verifier schemas are in `docs/worker-protocol.md`.

## OMH interactive review with the SWE combo

OMH is optional. For OMH skill installation, session binding internals, and read-only projection fields, see `docs/omh.md`. In the cost-first interactive flow, plan and route with `PROFILE=cost`, then bind the current Hermes session and open the Multiverse review. Do not dispatch while the DAG or routing is still being edited.

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive bind --out-dir OUT_DIR --session HERMES_SESSION_ID
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive review --out-dir OUT_DIR
```

`bind` writes the exact session/run binding consumed by OMH's HUD projection and runtime controls. It calls no model or worker. The OMH pane can pause the bound run, choose `max_in_flight` from 1 through 64 after the pause is acknowledged, then resume it. Pause drains admitted work before blocking later admissions. The limit restricts future admissions and cannot alter reviewed routing, models, accepted work, or budgets. Use review to inspect layers, replan or split nodes, compare alternatives, change models, and re-evaluate cost, time, energy, and uncertainty. `a` approval requires a fresh digest-bound accepted review and activates that revision in `OUT_DIR/.adaptive`; it never dispatches native OMH work. `adaptive projection --out-dir OUT_DIR` exposes the bounded read-only HUD mirror without creating a store, calling models, or dispatching.

After approval and preflight, dispatch explicitly. To route implementation writes through SWE's CGE + Small Router pipeline in the approved worktree (model-assisted; `--standalone` cannot be combined with SWE):

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive run --out-dir OUT_DIR \
  --executor-swe --swe-worktree "$PWD" --swe-dispatcher SWE_DISPATCHER_DIR \
  --swe-backend kimi --swe-test-command "make test" --verifier-script ./verifier.py
```

Every write-bearing node uses SWE's explicit subagent mode (`--swe-mode subagent`, the default): `bb swe subagent <spec.edn> --out <result.edn>` runs in place with the node's brief as objective, its scoped `writes` as strict target files, the reviewed DAG model forwarded as the route-override (never a placeholder id), CGE profile (`context_profile`, default `architecture`), and verification command (`test_command` or `--swe-test-command`). `--swe-backend kimi|sonnet` selects the headless backend route; `--swe-mode http` keeps the direct-harness lane (`bb swe run`). `--swe-routes <edn|file>`, `--swe-artifacts-dir`, and `--swe-profile` override routes, artifacts location, and repo-index profile (node `context_profile` wins). Structured EDN evidence and usage tokens are parsed and propagated when present; `result.md` keeps bounded evidence and reports unavailable metrics honestly. SWE runs once per attempt in place, without creating a worktree, committing, branching, pushing, opening a PR, or reloading a service. Read-only nodes use the isolated generic fallback only when `--executor-script` or `--executor-argv` is also supplied; otherwise they fail closed. Independent verification remains a separate configured worker (`--verifier-script`/`--verifier-argv` or, outside standalone, `--verifier-router`).

This SWE executor is not isolated and therefore does not enable automatic transient retry, repair proposal generation, or speculation. Use a generic bubblewrap-isolated executor instead when those capabilities are required. Never run native OMH `omh_dag` and `impl-dag adaptive run` for the same plan and worktree.

## Follow an Oh My Hermes DAG

Use native OMH execution only when the operator explicitly selects OMH's own runner over `impl-dag`. Load OMH's `dag-ulw` skill, discover the native `omh_dag` tool, and check `status` first in the same Hermes conversation if a run already exists. The canonical step-by-step procedure, OMH model-pricing rules, and operator choice table are in `docs/omh.md#manual-native-omh_dag-handoff`.

Summary of the rules that must hold on every native handoff:

1. Configure providers, prices, and model chains in OMH (`/omh-model`, `omh model-chains`, `routing/model-prices.json`). Unknown pricing is never zero; subscription is not free; provider service, quota, and readiness are separate checks.
2. Plan and inspect with `impl-dag` without execution (`plan`, `validate`, semantic review, `render`, or read-only `adaptive review --print`).
3. Carry the reviewed plan by hand into `omh_dag define` — there is no plan-conversion command. Preserve node IDs, dependency edges, write scopes, briefs, acceptance criteria, and verification roles, and give every native node the `dag-ulw` prompt sections `TASK`, `DELIVERABLE`, `SCOPE`, `VERIFY`, and `STOP WHEN`.
4. Dispatch only work returned by actual `omh_dag` `ready` calls or exports, and only after explicit operator authorization. A `ready` call from `define`, `repair`, or `extend` is a delegation request.
5. Read each handoff and check criterion evidence before `settle`; never settle from receipts, projections, or screenshots, and never settle a node as failed merely to make it repairable.

Only one runner may dispatch a given plan and working tree. If `omh_dag` is unavailable in the session, report the missing capability and keep the plan as a draft.

## 1. Classify, predict, and get live candidates

Before planning, ask the judgment model to classify the requested feature as `domain` (`api`, `ui`, `fullstack`, `refactor`, `infra`, `docs`, `data`, or `other`), `size` (`xs`, `s`, `m`, `l`, or `xl`), and `risk` and `complexity` (`low`, `medium`, or `high`). Save those four fields as JSON, then run:

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" ledger predict \
  --classification upcoming.json --profile PROFILE --out-dir OUT_DIR
"$IMPL_DAG_SKILL/bin/impl-dag" catalog --profile PROFILE
```

`PROFILE` is `cost` or `fast`. Prediction uses completed features from the same profile, preferring exact domain+size matches, then domain matches, then all history. It reports sample size and confidence; empty or sparse history is a low-confidence estimate, not a promise. `plan` snapshots `OUT_DIR/prediction.json` into the feature record.

The catalog reads `SMALL_ROUTER_URL` (default `http://127.0.0.1:8081`) and returns a bounded candidate shortlist (at most 14 candidates) plus historical `model_stats`. Model-ID shortlists are heuristics, not measured pricing or latency data. Give both candidates and model statistics to the judgment model for planner, node-route, dispatch, and verifier decisions. Historical outcomes inform routing but do not override task fit or independent-verification rules.

Provider policy is set by `IMPL_DAG_PROVIDER_POLICY`: `balanced` (default) uses the full configured Small Router inventory; `deepinfra` is an explicit restrictive opt-in. Only when the operator or policy selects `deepinfra`, generate the restrictive candidate list with `"$IMPL_DAG_SKILL/bin/impl-dag" deepinfra-candidates > OUT_DIR/deepinfra-candidates.json` and use only historical `model_stats` whose keys are in that candidate set. Under the default `balanced` policy, filter candidates by the configured policy-eligible inventory instead of applying a DeepInfra-only rule.

## 2. Let the judgment model choose planner and decomposition

Call the discovered `judgment_predict` tool with the task, profile, and policy-eligible candidates. Ask:

- `planner_model`: choice among candidate IDs, using a `criteria` option-to-description map.
- `dag_strategy`: choice among:
  - `single-node`: one cohesive change is safer and cheaper than artificial decomposition.
  - `vertical`: independently deliverable behavior slices with implementation and verification together.
  - `risk-first`: read-only investigation nodes resolve material unknowns before dependent implementation.

Use the returned choices. Do not split by default when one node is enough.

For directional budgets, also ask the judgment model for three integer counts based on the original brief's acceptance criteria and independent work areas: `forward_rounds` (initial planning and later forward revisions), `backward_rounds` (failure or verifier driven repair), and `forward_nodes` (the maximum size of the active DAG). Save those fields as one JSON object and pass `--judgment-budget-decision PATH` to `plan`. The planner clamps the decision to `--max-forward-rounds`, `--max-backward-rounds`, and `IMPL_DAG_MAX_NODES`. RunStore retains the first decision for that brief.

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" plan \
  --profile PROFILE --model PLANNER_MODEL --strategy DAG_STRATEGY \
  --task-file TASK_FILE --out-dir OUT_DIR
```

The command creates `feature.json`, a unique feature ID, `dag.json`, `planning-done.md`, and `dag/index.html`. It refuses to overwrite an existing DAG.

## 3. Validate structure and review semantics

Run `validate --profile PROFILE --out-dir OUT_DIR`. Deterministic validation rejects cycles, unknown dependencies, and overlapping writes between unrelated nodes, and checks write paths against the target worktree (`--repo` for preflight; never relative to `OUT_DIR`).

Then call `judgment_predict` with the task, strategy, and complete DAG:

```text
questions: {dag_review: {
  type: "choice",
  instructions: "Review whether this DAG is the smallest correct decomposition of the feature. Check missing semantic dependencies, node cohesion, acceptance criteria, ontology vocabulary, and unnecessary fan-out; structural validation has already passed.",
  criteria: {
    "accept": "The graph is implementation-ready and every node has a clear observable result",
    "revise": "A concrete semantic defect requires replanning before dispatch"
  }
}}
```

Save the choice, confidence, and concrete rationale in `OUT_DIR/dag-review.json` as `decision`, `confidence`, and `rationale`. On `revise`, replan with that feedback in a fresh output directory; cap review loops at two. The runner refuses execution without `accept`. This file does not open dispatch yet: routing does not exist at this point, so the approval is bound to the routed DAG in step 5a.

Refresh and open the report:

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" render --profile PROFILE --out-dir OUT_DIR
```

Open `OUT_DIR/dag/index.html` with an available desktop opener, or provide its absolute path.

## 3b. Cost-profile grilling gate (cost profile only)

After semantic DAG review is accepted and before cheap routing/execution, run the cost-profile grilling gate. The fast profile bypasses it entirely.

The orchestrator supplies a concise set of concrete, high-risk questions grounded in the original task, complete DAG, briefs, dependencies, writes, acceptance criteria, and failure modes. A cheapest-capable live eligible model other than the question author answers those questions in a structured artifact. The judgment model then acts only as a finite-choice judge of the actual questions and answers.

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" grill --profile PROFILE --out-dir OUT_DIR
```

The grilling gate produces three artifacts in the output directory:
- `grilling-questions.md` — the questions generated
- `grilling-answers.md` — the respondent model's answers
- `grilling-verdict.json` — the judgment with `judgment`, `confidence`, `evidence`, and `respondent_model`

The judgment must be one of:
- **accepted** — the revision is resolved; requires confidence >= `JUDGMENT_MIN_CONFIDENCE` (default 0.50)
- **refinement** — requires a focused brief refinement (feeds the existing refinement revision limits)
- **decomposition** — requires decomposition (feeds the existing decomposition revision limits)
- **stop** — no coherent route exists; stop unresolved

Only an accepted judgment with sufficient confidence allows execution to proceed. Infrastructure/transport failure is treated as a transport failure rather than a substantive semantic rejection (recorded with zero confidence by the gate's failure path).

A changed DAG requires a fresh grilling round. Concrete unresolved defects from grilling feed the existing refinement/split revision limits. Exactly one bounded question-and-answer round runs per feature revision. Grilling status and evidence appear in the HTML report under "Cost-profile grilling".

## 4. Let the judgment model route and estimate every node

For each node, call `judgment_predict` with its brief, dependencies, writes, profile, and candidates. Ask five questions in one call:

- `needs_plan`: `plan` for ambiguous or multi-step work; `execute-direct` for a concrete self-contained brief.
- `plan_model`: choice among candidate IDs for node planning; ignored for direct execution.
- `exec_model`: choice among candidate IDs for implementation and focused verification.
- `cost_minutes`: choice among `5`, `15`, `30`, and `60` for the expected cost-profile implementation time.
- `fast_minutes`: the same buckets for the fast profile.

Time choices use a `criteria` map, for example `{"5":"Tiny localized change", "15":"Small multi-file change", "30":"Moderate integration", "60":"Large or uncertain node; consider splitting"}`. Store numeric values. These are rough judgment-model estimates for the whole node, including planning and execution, not measurements.

Every node also requires a `cost_estimate` covering its planning and execution stages. Derive `usd` from expected input/output tokens and current prices for the selected models; record the token and pricing assumptions in top-level `cost_estimate_basis` or a per-node `basis`. Use `{"status":"unavailable","usd":null,"reason":"specific missing pricing or usage evidence"}` when a monetary estimate cannot be supported. Estimates exclude initial feature planning and final verification, which the feature-level actual tracks separately. Never substitute later actual spend for the original estimate.

Preserve all choices in `OUT_DIR/routing.json`:

```json
{
  "cost_estimate_basis": "Token budgets and dated pricing source used for every node",
  "dispatch_mode": "parallel",
  "dispatch_decision": "filled in step 5",
  "verification_model": "filled in step 5",
  "verification_decision": "filled in step 5",
  "decisions": {
    "node-id": {
      "needs_plan": true,
      "plan_model": "model-id",
      "exec_model": "model-id",
      "time_estimates": {"cost": 15, "fast": 5},
      "cost_estimate": {"status": "estimated", "usd": 0.025},
      "judgment_confidence": 0.0
    }
  }
}
```

When the adaptive brief/decomposition gate selects cheap execution candidates, also record them as the top-level `cheap_execution_candidates` array (see `SKILL.md`).

## 5. Let the judgment model choose dispatch and independent verifier

Call `judgment_predict` with the complete DAG and node routes. Ask:

- `dispatch_mode`: `parallel` when independent ready nodes have disjoint writes and useful concurrency; `serial` for chains, shared state, uncertain ordering, or safer economy.
- `verification_model`: choice among live candidates **excluding every `exec_model` used by the DAG**. Choose a model capable of skeptical end-to-end acceptance, not implementation.

Store both choices and confidence in `routing.json`. Parallel mode still respects dependencies; serial mode permits one active agent. The runner rejects a verifier that implemented any node.

## 5a. Approve the exact DAG and routing

An approval counts only when it names the digest of the DAG and routing it approves. Do this after the last edit to either file:

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive digest --dag OUT_DIR/dag.json --routing OUT_DIR/routing.json
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive review --print --out-dir OUT_DIR \
  --dag OUT_DIR/dag.json --routing OUT_DIR/routing.json
```

Check that the printed DAG is the one accepted in step 3 and that its routing is acceptable. If the DAG changed, repeat step 3 first. Then add the printed `digest` value to `OUT_DIR/dag-review.json`:

```json
{"decision": "accept", "confidence": 0.9, "rationale": "concrete rationale", "digest": "64 hex characters printed by adaptive digest"}
```

`run`, and `validate` with `--routing`, refuse an approval whose digest is missing or stale. Neither command fills the digest in: that would approve whatever is on disk. After any change to the DAG or routing, review it and record the new digest. Per-node approvals (`node_approvals`) are supported by approval freshness: unchanged nodes keep valid per-node digests while changed nodes require fresh approval.

The digest stops accidental and stale approvals. It is an unkeyed hash, not a signature: any process in the operator's account can compute one. In a source checkout, see the threat-model design note `docs/security/approval-authority.md` (not included in the portable archive).

## 5b. Preflight checks

Before model-assisted execution, run preflight checks to catch deterministic issues without extra model calls:

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" preflight \
  --profile PROFILE --out-dir OUT_DIR --routing OUT_DIR/routing.json [--repo REPO]
```

For model-free standalone runs, pass `--standalone` (see `preflight --standalone` above): live Small Router eligibility and profile-shortlist checks are replaced by the standalone identity check, while the remaining artifact, write-path, worktree, integrity, and evidence checks still run.

Model-assisted `preflight` checks:

### Preflight integrity
- **Required artifacts**: `feature.json`, `dag.json`, `dag-review.json`, and `routing.json` must all exist.
- **Model eligibility**: every selected model (plan, exec, verification) belongs to the live eligible set from Small Router.
- **Profile candidates**: every `exec_model` is in the profile's shortlist.
- **Write paths**: a relative path in `writes` is relative to the target worktree (the repository root of the project `impl-dag` is started in, or `--repo`), never to `OUT_DIR`. `validate`, `preflight`, and `run` refuse a missing worktree or a path escaping it. Absolute paths are used as written.
- **Dirty worktree**: no dirty tracked file intersects a planned write scope. Unrelated dirty files are allowed. Parallel nodes share one worktree — only the union of planned writes is checked.

### Policy/criteria integrity
- Runs all revision-integrity checks: feature identity, revision limits, reference consistency, criteria drift, coverage acceptance, and tuning provenance.

### Observed execution evidence
- **Actual writes vs declared scopes**: every path a completed node declared as a write must exist.
- **Structured node verdicts**: every completed node must have non-empty done-documentation and exec result.
- Nodes that have not run yet are skipped.

On success, `preflight` writes `preflight-result.json` with `status: "passed"` and prints `preflight passed` (exit 0). On failure it writes `status: "failed"` with the error message and fails with a nonzero exit.

## 6. Validate, run, and publish feature evidence

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" validate \
  --profile PROFILE --out-dir OUT_DIR --routing OUT_DIR/routing.json
"$IMPL_DAG_SKILL/bin/impl-dag" run \
  --profile PROFILE --out-dir OUT_DIR --routing OUT_DIR/routing.json
```

Legacy `run` is the model-assisted feature runner (Qwen headless with `--yolo`); it refuses a run directory that has an active adaptive revision. Each node runs plan→execute or direct execution and writes its own done-documentation. A failed node blocks only dependents. After all nodes succeed, the independent verifier inspects the actual feature, runs acceptance checks, writes `verification-verdict.json`, and on success creates `FEATURE_ID-done.md`. `feature.json` ends in `done` only with passing verification. For digest-bound adaptive revisions and generic isolated or SWE workers, use `adaptive run` (see [Adaptive reviewed DAG runs](#adaptive-reviewed-dag-runs)).

Open the refreshed `OUT_DIR/dag/index.html`. The report groups nodes by dependency layer and shows recorded outcomes. When measurements are available, it includes whole-node time, cost, and signed deviation from the estimate. Missing usage or pricing remains `unavailable`, never zero. Distinguish agent-reported evidence from checks you reran yourself. Failed, blocked, or unverified work is not done.

### After-execution write-scope auditing and structured-verdict gating (legacy `run`)

After every legacy node completes execution, the runner performs checks before allowing the next wave or verification to proceed:

1. **Per-node write-scope audit**: every path the node declared in its `writes` list must exist on disk. A missing declared write is a `WriteScopeError`.
2. **Structured node verdict**: the node must have written `<node-id>/verdict.json` containing `checks` (a list of `{what, observed, passed}` objects with at least one `passed: true`), `changed_files` (list of modified files), and `remaining_issues` (list, possibly empty). Missing verdicts are contract failures, not transport/model failures.
3. **Wave-level write-scope audit** (parallel mode only): after all nodes in a wave complete, the runner checks that no parallel node wrote to a path declared by another node in the same wave. A violation is attributed to one node only when unambiguous; otherwise the run stops without guessing.
4. **Pre-verification verdict gate**: before the independent verifier runs, every node must have a valid structured verdict with positive acceptance evidence.

(Adaptive generic workers use the separate sandboxed worker/verdict protocol in `docs/worker-protocol.md`.)

### Bounded backward repair

When legacy model-assisted self-verification (write-scope audit or structured verdict) or final verification fails, the runner may attempt bounded backward repair:

1. **Self-verification repair**: `WriteScopeError` and `VerdictError` raised during node execution trigger repair for the failing node. Transport/model failures and missing-artifact contract failures propagate without repair.
2. **Verification repair**: when the independent verifier rejects the feature, the runner extracts failure evidence from the verdict. Attributed failures (naming specific nodes) trigger repair for those nodes. Unattributed failures stop unresolved.
3. **Repair execution**: selects a cheapest eligible model, builds a repair prompt with the original brief and failure evidence, and runs the agent. After repair, write-scope and structured-verdict checks run again.
4. **Bounds**: at most 1 repair per node and 2 per feature. After a verification repair, re-verification is skipped if no attributed node's done-doc digest changed; otherwise one verification pass runs per changed feature version.
5. **Model independence**: the original executor may repair, while QA and final verification remain independent of all execution/repair models.
6. **Artifacts**: every repair attempt is recorded in `repair-attempts.json` with attempt id, node id, model, failure evidence, and outcome.

### Third-failure investigation extension

When legacy verification fails on the third changed-version attempt (initial verification plus up to 2 repair re-verifications) with an attributed verdict naming node IDs, the runner may create one linked revision with a read-only root-cause investigation node:

1. **Investigation node**: `root-cause-investigation` with no writes, depending on every prior node, examines prior done-docs, verdicts, exec results, and verification verdicts to identify root causes. Unattributed failures stop unresolved without an extension.
2. **Revalidation and lineage**: the updated DAG is revalidated; `revision-limits.json` records a brief-only revision, `criteria-drift.json` records the drift with resolution, and `parent-output-directory` preserves lineage. `feature.json` `id` and `done_documentation` path stay unchanged.
3. **Re-verification and bound**: the independent verifier runs again with the investigation node's done-doc included. Exactly one automatic extension is allowed; if re-verification fails again, the feature stops unresolved. Records are tracked in `verification-attempts.json` and `investigation-extension.json`.

### Revision-integrity artifacts

The runner reads optional revision-integrity artifacts from the output directory; each check passes when its file is absent:

- **`revision-limits.json`** — at most two brief-only and two decomposition revisions; exceptions bypass the limit when the referenced approval file exists.
- **`criteria-drift.json`** — when a planned/actual mismatch is recorded, `drift_detected` must be true and `resolution` must explain it.
- **`coverage-acceptance.json`** — decisions must name parent/child nodes, a boolean `accepted`, and a `rationale`.
- **`tuning-provenance.json`** — must record `tuning_parameters`, `user_approved`, and `approved_at`.
- **`parent-output-directory`** (text file) — points to a directory with a prior feature revision for lineage continuity.

### Report keys

The rendered HTML report exposes:

- **`gate_results`** — preflight, policy gates, write-scope audit, verdict gate, and grilling status from `<name>-result.json` files (or `{"status":"not_run"}`). Per-node flags: `has_verdict`, `has_done_doc`, `has_exec_result`, `writes_exist`.
- **`grilling`** — `not_run` when no artifacts exist, or `completed` with `question_count`, `judgment`, `confidence`, `evidence`, and `respondent_model`.
- **`revision_lineage`** — optional `limits`, `criteria_drift`, `coverage_acceptance`, `tuning_provenance`, and `parent_output` from the files above.

## 7. Classify the result and update the bet ledger

Only after passing independent verification, call the judgment model with the original prediction, DAG and routes, stage metrics, verification evidence, and final documentation. Have it supply the completed classification and judge every model used in planning, node planning, execution, and verification:

```json
{
  "domain": "api",
  "size": "m",
  "risk": "medium",
  "complexity": "medium",
  "feature_weight": 3,
  "model_bets": {
    "model-id": {
      "outcome": "good",
      "weight": 4,
      "rationale": "Concrete evidence for fit, quality, time, and cost"
    }
  }
}
```

`feature_weight` is the feature's evidence importance from 1–5. A model bet is `good` when evidence supports the routing choice and `wrong` when it does not; bet `weight` is evidence strength from 1–5, not a quality score. Judge outcomes against stage success, estimate error, and actual evidence, not model reputation.

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" ledger record \
  --out-dir OUT_DIR --classification OUT_DIR/classification.json
"$IMPL_DAG_SKILL/bin/impl-dag" render --profile PROFILE --out-dir OUT_DIR
```

The packaged skill stores the append-only ledger under `${XDG_STATE_HOME:-$HOME/.local/state}/impl-dag/`; override it with `IMPL_DAG_LEDGER` or `--ledger`. Duplicate feature IDs are rejected. Recording writes `ledger-entry.json`, updates the feature with actual duration/token/cost totals, and stores each execution node's predicted and whole-node actual minutes/USD plus estimate errors. The report displays whole-node actual time/cost and bet outcomes separately from estimates. Duplicate recording and unverified features must not be presented as new verified savings.

Monetary cost requires both model token usage and prices in the file selected by `IMPL_DAG_PRICING` or the skill's bundled `pricing.json`:

```json
{"model-id":{"input_per_million":1.0,"output_per_million":2.0}}
```

Without complete pricing, cost is `partial` or `unavailable`; never invent it and never treat unknown price as zero. Future `predict` calls estimate wall time and monetary cost from matching completed features, and future `catalog` calls expose weighted good rates, durations, and costs to the judgment model.

### Recording prior and interactive spend (optional, model-assisted only)

When model-assisted orchestration itself consumes model tokens (for example an interactive planning or supervision model), you can record spend that is not already in the DAG's stage metrics:

- Write ad-hoc items to `OUT_DIR/prior-costs.json` as `{"items":[{"label":"prior attempts","source":"prior run directory","input_tokens":0,"output_tokens":0,"cost_usd":0.0,"cost_status":"partial","unpriced_stage_count":1,"basis":"usage and pricing evidence"}]}` with `partial` whenever usage or pricing is incomplete. The report shows these separately from current node estimates and adds only measured actuals to the combined figure.
- Record individual orchestration iterations with `impl-dag kimi-cost --out-dir OUT_DIR --iteration ID --model MODEL_ID --input-tokens N --output-tokens N --usage-status actual` (use `estimated` for estimates; add `--cached-tokens N` for cached input). Iteration IDs must be unique.
- Prevent double counting when a recorded call is already in active stage metrics by passing exact attribution via `impl-dag iteration-cost`: `--stage planner --attempt 1` for a legacy planner, or `--stage exec --node-id NODE_ID --attempt-id ATTEMPT_UUID` for adaptive execution (stage requires `--attempt` or `--attempt-id`; `--stage exec` also requires `--node-id`). The two-argument `prior-cost-summary` excludes an iteration only on an exact stage/node/attempt/model/input/output match.

## Adaptive reviewed DAG runs

The adaptive runtime stores durable state under `OUT_DIR/.adaptive`. Its active revision is a digest-bound pair of DAG and routing documents. Activation, review, execution, and verification behavior are described in `src/impl_dag/revisions.clj` and summarized here; for standalone offline runs always add `--standalone` and use generic executor/verifier workers as shown above.

In model-assisted mode, after preparing `dag.json` and `routing.json` (and a matching accepted `review.json`):

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive digest --dag dag.json --routing routing.json
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive activate --out-dir OUT_DIR \
  --dag dag.json --routing routing.json --review review.json
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive run --out-dir OUT_DIR \
  --executor-script ./local-worker.py --verifier-script ./local-verifier.py
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive status --out-dir OUT_DIR
```

Each generic worker runs inside bubblewrap with network disabled and receives one JSON request on stdin (`node`, read-only copied dependency `inputs` under `/inputs`, `workdir` `/work`, `output_dir` `/out`), returning `artifacts` (labels mapped to relative paths inside `/out`) plus optional `metrics` on stdout; the checkout worktree is not mounted. The verifier receives `node.kind` `"verification"` with the reviewed bundle and must produce an artifact labeled `verdict` pointing to a JSON object with `implemented` (boolean), non-blank `evidence`, and optional `issues` (list of defects; passing requires `implemented: true` and empty `issues`), plus optional non-defect `remarks` and `checks`. Missing `verdict` artifacts or unavailable bubblewrap isolation fail closed. Successful adaptive runs publish feature, status, DAG, routing, review, verdict, and completion-document projections for report commands. See `docs/worker-protocol.md` for the complete contract and executable/venv rules.

Repair proposals are supplied as complete digest-reviewed bundle JSON and consumed in order after a failed attempt:

```bash
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive run --out-dir OUT_DIR \
  --executor-script ./local-worker.py --proposal reviewed-repair.json
```

### Review a DAG in the terminal

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive review --out-dir OUT_DIR \
    --dag dag.json --routing routing.json --review review.json
```

Navigate or click a node to inspect its brief, plan, dependencies, writes, and routing. A saved replan changes the draft digest and needs a fresh semantic review. `--print` displays the DAG without a terminal session. Approval activates the selected revision; use `adaptive run` to execute it.

Use `adaptive run --review-repairs` to pause before activating a backward proposal. In a headless run, exit code 3 signals a pending repair. Reopen it with `adaptive review --out-dir OUT_DIR --pending-repair`. Approval activates the repair, and another `adaptive run` resumes execution.

`adaptive run --auto-split` (model-assisted only; refused under `--standalone`) closes the break-down loop inside model services. When a node fails with a splittable error (non-zero exit, failed test or gate, max_tokens/context overflow, failed verification; never invalid tunables, credentials, spawn, timeout, budget, or router errors), a cheap model proposes 2+ child nodes, deterministic checks validate them (children write only inside the parent's writes, own test command, one terminal child keeps the parent's test command), and a second cheap model reviews the split, feeding rejection reasons back for up to `--max-split-redos` redos. Children reuse the parent's routing decision (`routing_source: parent`; the `:route-fn` hook in `impl-dag.auto-split` lets a configured router replace it). The new immutable revision is activated automatically under `--yolo`, or stops as a pending repair under `--review-repairs`. After the last child finishes, a judgment-model completion check asks whether the parent's obligations are implemented and covered by BDD tests; a negative or missing-obligation answer triggers another split, and an unavailable check fails closed. Flags: `--auto-split` (requires `--yolo` or `--review-repairs`), `--split-model`, `--split-review-model`, `--max-splits` (default 3), `--max-split-depth` (default 2), `--max-split-redos` (default 1), and `--judgment-command` (argv reading JSON on stdin). Router connection uses `SMALL_ROUTER_URL` and `SMALL_ROUTER_API_KEY`. Exhausted limits leave the node failed with a clear message. Each split is recorded in the manifest `splits` ledger and run result.

Agent processes receive only the environment variables listed in `impl-dag.child-env`; all others are dropped. To pass more, set `IMPL_DAG_AGENT_ENV` to a comma-separated list of exact names (for example `IMPL_DAG_AGENT_ENV=SSH_AUTH_SOCK`).

The `--judgment-command` process runs with an empty environment, so use absolute paths. To reach a stdio judgment-model MCP server (local or over SSH), use the source checkout's adapter (not included in the portable archive; requires Babashka): `--judgment-command "/abs/bb /abs/scripts/judgment-mcp-adapter.bb /abs/judgment-server.edn"`, where `judgment-server.edn` is the server argv vector (for example the ssh command printed by `impl-dag judgment-command`). It calls `judgment_predict` with `choice` questions and prints `{"answers" {id {"choice" c "probability" p}}}`.

Watch a run from a second terminal without touching it: `bin/impl-dag adaptive review --watch --out-dir OUT_DIR` (or `clojure -M:cli -m impl-dag.cli adaptive review --watch --out-dir OUT_DIR` in a checkout). The watch TUI never takes the owner lock or writes the manifest, refreshes each second, and disables mutation keys `a f b r R c B M`.

`adaptive review --yolo` explicitly skips human and semantic review for the selected forward DAG or pending repair. `adaptive run --yolo` applies that authorization to new repair proposals in that run (model-assisted only). It cannot be combined with `--review-repairs` or bypass an existing pending repair. Deterministic validation, repair limits, isolation, and independent verification still apply.

After activation, an adaptive run follows the reviewed routing's `dispatch_mode`. In `parallel` mode, ready nodes with independent write scopes can start together up to `--workers` or the profile default; `serial` uses one worker. Dependent nodes wait for accepted inputs.

To opt in to early isolated work during a parallel model-assisted adaptive run, pass `adaptive run --candidates PATH`. The JSON file is an array of `{node_id, assumptions}` objects, where each assumption is keyed by dependency node ID and contains its pinned `attempt_id`, `artifacts`, and `artifact_hashes`. Start with an empty array if IDs are assigned during the run and replace the file atomically as producer attempts finish. A candidate spends an attempt and can satisfy the DAG only when promotion checks those exact inputs against accepted producers; otherwise the node follows the ordinary scheduler. `adaptive speculate` remains available for manual candidate work.

For probabilistic retry/repair selection in model-assisted runs, pass `--cost-policy policy.json` to `adaptive run`:

```json
{
  "scope": "m",
  "policy": {
    "minimum_success_probability": 0.65,
    "max_expected_full_path_cost_usd": 0.75,
    "actions": {
      "retry": {"estimated_cost_usd": 0.10, "follow_up_cost_usd": 0.20},
      "repair": {"estimated_cost_usd": 0.30, "follow_up_cost_usd": 0.15}
    }
  },
  "evidence": [
    {"scope": "m", "failure_type": "transient", "action": "retry",
     "verification": "passed", "cost_usd": 0.27}
  ]
}
```

Use independent verification outcomes for evidence. Unknown prices can be omitted, and unknown outcomes stay out of probability estimates; sparse evidence with a conservative prior can stop the runner. A repair already queued with `--proposal` is priced from its own content: the Draft cost of the nodes it would redispatch plus `follow_up_cost_usd`, replacing evidence costs and `estimated_cost_usd` as a recorded lower bound (`repair_estimate`). Auto-split and gate proposals keep the static price, as do unreadable proposals, wrong-parent or repeated revisions, invalid DAG/routing, or unpriced redispatched nodes. Pricing checks nothing else, so an unpriced or later-refused proposal may still be priced. Decisions and stop reasons appear in `adaptive status`; the manifest binds each executed decision to its retry attempt or repair revision, and `action_attribution` records why a verifier result was credited or excluded.

Create a split proposal with `adaptive split --dag DAG.json --node NODE --children children.json --output proposed-dag.json`. A split neither chooses routing nor implies acceptance: review the new DAG and complete routing together, then activate their new digest. `adaptive gc` lists reclaimable attempt payloads without deleting them; pass `--apply` only when you intend collection. Speculative execution is opt-in and only promotes against exact pinned dependency assumptions and artifact hashes.

## Statistical method subskills

Four optional subskills in a source checkout (the subskill files are not included in the portable archive, though the `state-tracking` command is) share `impl-dag state-tracking` for tracking latent states from numeric judgment sequences. Each reads JSON from stdin and writes JSON to stdout, with `--save-state`/`--load-state` for atomic state-file persistence:

- [judgment-kalman](subskills/judgment-kalman/SKILL.md) — continuous latent state under linear-Gaussian dynamics
- [judgment-hmm](subskills/judgment-hmm/SKILL.md) — categorical latent state with known transition/emission matrices
- [judgment-particle-filter](subskills/judgment-particle-filter/SKILL.md) — nonlinear or multimodal continuous latent states
- [judgment-bayesian-changepoint](subskills/judgment-bayesian-changepoint/SKILL.md) — abrupt regime shift detection

See each subskill's `SKILL.md` for input/output schemas, parameter tuning, and caveats.

## Configuration

The skill loads bundled assets from its own directory and leaves the working directory in the caller's project. Relative task arguments and output paths still refer to that project. An explicit ledger, pricing file, or environment file overrides the corresponding skill default.

Copy `.env.example` to `.env` (git-ignored, next to the Clojure runner, or point `IMPL_DAG_ENV_FILE` elsewhere) to configure router, judgment-model location, model arrays, and thresholds from one file. Variables already set in the shell always win over `.env`. Standalone mode skips router and decision-backend configuration entirely.

`"$IMPL_DAG_SKILL/bin/impl-dag" config [--json]` shows each effective setting and its source (secret-like values are masked); `"$IMPL_DAG_SKILL/bin/impl-dag" judgment-command [--json]` prints, without running it, the MCP launch command for a local or SSH-remote judgment-model server.

`mise run build-jar` produces `target/impl-dag.jar`; `java -jar target/impl-dag.jar --help` runs it directly. For source-checkout or portable-bundle installation and optional native launcher builds, see `README.md` and `docs/omh.md`. `IMPL_DAG_LAUNCHER=source` forces source loading while editing the CLI; `IMPL_DAG_LAUNCHER=jar` or `IMPL_DAG_LAUNCHER=native` selects that artifact. The launcher selects a bundled native artifact only when it matches the host OS/CPU and its declared command coverage; otherwise it uses the JAR. Adaptive generic-worker isolation still requires Linux and bubblewrap regardless of launcher choice.

In a checkout, `state-tracking` can use the project REPL (`scripts/repl.sh serve`) when running with babashka installed, falling back to the JAR when stale or unavailable. In the installed skill it uses the JAR.
