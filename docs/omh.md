# Optional Oh My Hermes (OMH) integration

Oh My Hermes (OMH) is an optional interface to `impl-dag`. It is never required by standalone mode (`--standalone`) and is not a dependency of the planner, adaptive scheduler, generic workers, independent verifier, or HTML report. Standalone runs execute with `impl-dag` and local bubblewrap-isolated generic workers alone.

OMH can be used in two distinct ways:

1. **OMH as an optional review and HUD shell** while `impl-dag` owns activation and execution (`adaptive review`, `adaptive run`).
2. **Native OMH execution** through OMH's own `omh_dag` tool, after carrying a reviewed plan into `omh_dag define` by hand.

Never run native `omh_dag` and `impl-dag adaptive run` against the same plan and working tree. Only one runner may dispatch a given plan and worktree.

For standalone execution without OMH, see `SKILL.md`, `README.md`, `docs/worker-protocol.md`, and `examples/standalone/README.md`. Generic adaptive workers require Linux with working bubblewrap (`bwrap`) isolation; there is no unisolated fallback.

## Skill installation

Build the portable archive from a checkout with `mise run build-jar` followed by `mise run package-skill` (output: `target/impl-dag-opt-cost-portable.tar.gz`), or use a supplied `impl-dag-opt-cost-portable.tar.gz`. Extract it to a permanent directory and register the skill with the included installer. Java 22 or newer is required for installation and for commands that use the JAR.

```sh
mkdir -p "$HOME/.local/share/impl-dag"
tar -xzf impl-dag-opt-cost-portable.tar.gz -C "$HOME/.local/share/impl-dag"
export IMPL_DAG_SKILL="$HOME/.local/share/impl-dag/impl-dag-opt-cost"
"$IMPL_DAG_SKILL/install.sh"             # Preview links and backups
"$IMPL_DAG_SKILL/install.sh" --apply     # Register with supported clients
"$IMPL_DAG_SKILL/install.sh" --verify
"$IMPL_DAG_SKILL/bin/impl-dag" --help
```

The installer registers Codex, Claude, Hermes, Kimi, and Qwen. OMH uses the Hermes registration when it runs as the Hermes workflow layer. Keep the extracted directory in place because client registrations are symlinks. From a source checkout, set `IMPL_DAG_SKILL` to the checkout's absolute path, or run `mise run install` (preview) and `mise run install --apply` after reviewing the plan; `mise run install --verify` checks links without changing files. Existing link targets are backed up under `~/.local/state/impl-dag/skill-backups/`.

The portable bundle's JAR runs on Linux, macOS, and FreeBSD without mise or the Clojure CLI. Regardless of host OS, adaptive generic-worker isolation (including every `--standalone` run) requires Linux and bubblewrap.

Run `"$IMPL_DAG_SKILL/bin/impl-dag"` from the project you are inspecting or changing so relative paths and write scopes refer to that project. Use a fresh `OUT_DIR` per run.

## Session binding and read-only HUD projection

For OMH to display and attach controls to a run in a specific Hermes session, bind that session to the run directory:

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive bind \
  --out-dir "$OUT_DIR" --session "$HERMES_SESSION_ID"
```

`adaptive bind`:

- Requires `--session` and an executable `bin/impl-dag` inside `IMPL_DAG_SKILL`.
- Computes the current read-only projection, then writes an atomic binding file at `${OMH_HOME:-$HOME/.omh}/runtime/impl-dag-bindings/<sha256-of-session-id>.json`.
- Records `session_id`, `run_id`, canonical `out_dir`, canonical `cli_path`, `launcher`, and a runtime-control descriptor (`schema_version: 1`, command `adaptive control`, request schema `impl_dag_runtime_control/v1`, bound `run_id` and `revision_id`).
- Prints JSON with `status: "bound"`, the binding path, `run_id`, and the matching `review_command`.

Binding calls no model and dispatches no worker. It only exposes the run to OMH's HUD and runtime controls.

The underlying projection can be read directly:

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive projection --out-dir "$OUT_DIR"
```

`adaptive projection` prints a bounded JSON snapshot (`schema_version: 1`) containing `run_id`, `revision_id`, `digest`, `graph_version` (derived from the digest), `summary`, `layers`, `nodes`, `paths`, `controls`, `alternatives` (up to 64), `stale_nodes`, recent `attempts`, `verification` (up to 64 checks), `runtime_control`, and a `security` block. The `security.isolation` field explicitly reports that isolation is declared by the configured executor and is not observed by projection.

Projection source selection is deterministic:

1. The active reviewed revision under `OUT_DIR/.adaptive`, when one exists.
2. Otherwise the saved review draft (`.adaptive/review-draft.json`), whose digest must still match its DAG and routing.
3. Otherwise `OUT_DIR/dag.json` and `OUT_DIR/routing.json`.

If none of those is available, projection fails closed with an error rather than initializing a run. Projection never creates a run store, never calls a model or worker, and never dispatches work.

### HUD runtime controls

From the bound OMH pane, the operator can pause the run, choose `max_in_flight` from 1 through 64 after the pause is acknowledged, and resume it:

- Pause drains already-admitted work before blocking later admissions.
- `max_in_flight` limits future admissions only, bounded by the reviewed startup worker limit.
- It cannot alter reviewed routing, model choices, accepted work, or budgets.

## Review and digest flow

### Multiverse review TUI

Open the review interface in a terminal (or from an OMH/Hermes session):

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive review \
  --out-dir "$OUT_DIR" --dag "$OUT_DIR/dag.json" --routing "$OUT_DIR/routing.json"
```

Without `--dag` and `--routing`, review opens the active revision or the saved review draft for `OUT_DIR`.

- Arrows or `h/j/k/l` move between nodes; `Space` folds a subtree.
- `1`–`9` switch Graph, Multiverse, Tensor, Paths, Cost, Tests, Security, Proofs, and Runs views.
- `M` inspects per-node planner/execution/evaluation models. `*` marks the current `[f*]` or `[b*]` location.
- `B` creates a non-executing alternative.
- `r` confirms re-evaluation, and `R` requests plan replanning. Both use the configured planner/model services and belong to model-assisted sessions only, not standalone offline runs.
- Model edits, re-evaluation, and replanning change only the durable draft until fresh approval; they change the draft digest.
- `f` and `b` confirm forward/backward passes only after review, with an active reviewed revision and configured executor/verifier workers.
- `a` approves only a complete, freshly reviewed digest: it writes `OUT_DIR/dag-review.json` and activates the reviewed bundle in `OUT_DIR/.adaptive`.
- `--print` renders non-TTY output. `--watch` refreshes a read-only view every second without taking the owner lock or writing the manifest, with mutation keys disabled.

Opening, navigation, folding, `--print`, `--watch`, and `adaptive projection` never call a model or dispatch work. TUI approval activates the digest-bound revision; it does not start native `omh_dag` and does not itself run `adaptive run`.

Local and accumulated tensors are `T=[Ps,Pv,c,e,t,σ]` (probability, cost, energy, time, uncertainty). Each value carries an estimate basis or `unavailable`; energy is not measured by this UI. Unknown cost is never reported as zero.

### Digest review without a TUI

Compute the content digest of the exact DAG and routing pair:

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive digest \
  --dag "$OUT_DIR/dag.json" --routing "$OUT_DIR/routing.json"
```

Write a semantic review JSON file naming that digest:

```json
{
  "decision": "accept",
  "confidence": 0.9,
  "rationale": "Concrete review rationale for these exact nodes and routes",
  "digest": "64 hex characters printed by adaptive digest"
}
```

Activate the reviewed revision:

```sh
"$IMPL_DAG_SKILL/bin/impl-dag" adaptive activate \
  --out-dir "$OUT_DIR" \
  --dag "$OUT_DIR/dag.json" \
  --routing "$OUT_DIR/routing.json" \
  --review review.json
```

Activation refuses a review whose `decision` is not `"accept"` or whose `digest` does not match the exact DAG and routing content. Save the same accepted review (with `digest`) as `OUT_DIR/dag-review.json` so `validate` and `preflight` can verify approval freshness against the on-disk files. Any edit to `dag.json` or `routing.json` invalidates the approval and requires a new review.

The digest prevents stale or accidental approvals; it is an unkeyed hash, not a cryptographic signature or proof against a hostile process in the same account (which could compute a matching digest or edit the review file). In a source checkout, the threat-model design note is `docs/security/approval-authority.md` (not included in the portable archive).

## Explicit dispatch rule

Binding, HUD projection, review navigation, and approval never launch native OMH work or silently pick a runner. Execution starts only through an explicit dispatch step, after review/digest activation and preflight:

- **Standalone (no OMH, no model services):**

  ```sh
  "$IMPL_DAG_SKILL/bin/impl-dag" validate --standalone --profile cost \
    --out-dir "$OUT_DIR" --routing "$OUT_DIR/routing.json"
  "$IMPL_DAG_SKILL/bin/impl-dag" preflight --standalone --profile cost \
    --out-dir "$OUT_DIR" --routing "$OUT_DIR/routing.json"
  "$IMPL_DAG_SKILL/bin/impl-dag" adaptive run --standalone --out-dir "$OUT_DIR" \
    --executor-script ./executor.py --verifier-script ./verifier.py
  ```

  Standalone mode requires both generic executor and verifier workers (`--executor-script`/`--executor-argv` and `--verifier-script`/`--verifier-argv`, where `--executor-argv` is a JSON array string and `verification_model` differs from every `exec_model` in routing) and Linux with bubblewrap. Workers write artifacts into `/out` under bubblewrap with network disabled. It refuses model-service flags including `--executor-swe`/`--swe-*`, `--verifier-router`, `--auto-split`, `--yolo`, `--ralph`/`--ralph-*`, `--judgment-command`, and model split/sampling flags. See `worker-protocol.md` (or `docs/worker-protocol.md` from the bundle root) for exact schemas and interpreter rules.

- **Model-assisted `impl-dag` runner (OMH optional):** omit `--standalone` and pass generic `--executor-script`/`--verifier-script` (or `--verifier-router` in model-assisted mode). For the SWE CGE + Small Router lane, pass `--executor-swe` with its options (see `WORKFLOW.md#omh-interactive-review-with-the-swe-combo`). That SWE lane is non-isolated and disables automatic retry/repair proposals and speculation. Verification always runs as a separate configured verifier.

Check `adaptive status --out-dir "$OUT_DIR"` and the independent verification verdict before reporting completion. A host message, binding receipt, projection, or graph screenshot is not completion evidence.

## Manual native omh_dag handoff

Use this path only when the operator explicitly chooses native Oh My Hermes execution instead of `impl-dag adaptive run`. It is a skill-level procedure in Hermes chat using OMH's `dag-ulw` skill and native `omh_dag` tool, and the existing Hermes `/dag` panel displays the native run and its repairs.

Model chains and effort are configured in OMH itself: `/omh-model` and `omh model-chains` are the primary configuration surfaces. OMH prices models from its shipped approximate table plus the user `routing/model-prices.json`:

- Free requires explicit zero input and output rates; subscription pricing is not free; unknown pricing is never zero.
- OMH provider detection marks a model served or unserved; it does not prove quota.
- Model price, quota, and readiness are separate checks; passing one does not establish the other two.
- Small Router is a separate model source until it is registered as a Hermes/OMH provider; Kimi CLI aliases are not router IDs.

### Operator sequence

If a native run already exists for this work, call `omh_dag` `status` in the same Hermes conversation before proposing changes. Then:

1. Configure providers, prices, and model chains in OMH (`/omh-model`, `omh model-chains`, `routing/model-prices.json`).
2. Plan and inspect with `impl-dag` without execution: prediction, `plan`, `validate`, semantic review, and `render` (or `adaptive review --print` for an existing adaptive DAG). Reading, reviewing, printing, and projecting never dispatch work.
3. Define the reviewed plan natively with `omh_dag define`. There is no plan-conversion command. Read the saved reviewed DAG, routing, and relevant node Markdown, and carry over by hand:
   - node IDs;
   - dependency edges;
   - write scopes;
   - briefs;
   - acceptance criteria;
   - verification roles.
4. Include the `dag-ulw` prompt sections `TASK`, `DELIVERABLE`, `SCOPE`, `VERIFY`, and `STOP WHEN` on every native node.
5. Dispatch only work returned by actual `omh_dag` responses (`ready` calls or exports) and only after explicit operator authorization. A `ready` call returned by `define`, `repair`, or `extend` is a delegation request, not an automatic dispatch.
6. Settle each node only after reading its real handoff and checking acceptance-criterion evidence. Never settle from receipts, projections, or screenshots alone.

When reviewing a plan, present the operator choices below. If the operator already named a choice and supplied the scope, act on it directly.

| Choice | Action in OMH |
| --- | --- |
| **Follow DAG** | Define the reviewed plan with `omh_dag define` if no native run exists, or ask the existing run for ready work (`ready` / export). Use only the delegation calls returned by OMH, after explicit authorization. |
| **Break down node** | Propose smaller vertical slices with explicit edges, write scopes, and verification. Before `define`, substitute the children in the draft and remap dependents to its terminal children. For a failed node in an existing run, submit the approved slices with `repair`, preserving the original failure and handoff. |
| **Extend verification** | When OMH permits `extend` after an all-passed run reveals a gap, attach the smallest set of nodes that covers the missing criterion. Include a verification node when needed to prove the result. |
| **Inspect only** | Read statuses, handoffs, and the relevant node Markdown. Leave the run and its dispatch queue unchanged. |

For a waiting or running node in an existing native run, show the proposed split and explain that OMH actions do not replace that node in place. Keep the proposal separate until the operator chooses whether to continue the current run or authorize a replacement. Respect OMH's refusal and repair limits. Never settle a node as failed just to make it eligible for repair.

If `omh_dag` is unavailable in the session, report the missing capability and keep the plan as a draft. Check model price, provider service, quota, and authentication readiness separately in the operator's environment rather than assuming any model is free or unlimited.
