# dag-impl-cost (`impl-dag`)

`impl-dag` is a Clojure harness that validates, reviews, activates, executes,
and independently verifies adaptive DAGs (directed acyclic graphs of work
nodes). Its standalone mode runs DAGs with local, bubblewrap-isolated generic
workers and independent verification, with no model or observability service
calls.

## What it demonstrates — and non-goals

What the harness provides:

- **Digest-bound review and activation.** An accepted review names the SHA-256
  digest of exact DAG and routing JSON documents (`adaptive digest`). Changing
  either document makes the review stale and fails closed. Activation uses
  compare-and-swap against the expected parent revision.
- **Deterministic validation and preflight.** DAG/dependency/schema checks,
  declared write scopes, approval freshness, required artifacts, dirty-git
  worktree intersection checks, and revision-integrity checks run before
  dispatch and never call a model.
- **Isolated generic workers.** Executor and verifier workers run under
  `bubblewrap` (`bwrap`) with unshared user, PID, and network namespaces, a
  read-only `/usr` and read-only `/inputs`, writable `/work` and `/out`, and a
  cleared environment. There is no unisolated fallback.
- **Independent verification.** A separate verifier worker inspects accepted
  node outputs and must produce a structured verdict (`implemented`,
  `evidence`, and `issues`). A run completes only when `implemented` is `true`
  and `issues` is empty. The example verifier also demonstrates structured
  positive and negative `checks`.
- **Durable local run state and inspection.** Canonical state lives in
  `<out-dir>/.adaptive/manifest.json` with content-hashed artifacts, projected
  JSON status/verdict views, a local JSONL outbox, and HTML report/graph output.

Non-goals:

- Not a model provider, model router, or model benchmark by itself. Model-assisted
  planning, Small Router routing, and judgment/decision services are optional
  integrations, and this project does not claim measured model-cost savings.
- Not an autonomous, unreviewed Git delivery or merge system. Standalone
  workers write sandboxed artifacts, not Git commits or pushes.
- Not a defense against a hostile process already running as the same OS user
  with write access to the run directory (approval digests are unkeyed; see
  `SECURITY.md`).

## Status and capabilities

- The harness and CLI are implemented in Clojure (`src/impl_dag/`) and packaged
  as a single portable uberjar with a POSIX shell launcher (`bin/impl-dag`) and
  an optional agent-skill installer.
- Standalone lanes are explicit opt-in: `validate --standalone`,
  `preflight --standalone`, and `adaptive run --standalone`. Default
  (non-`--standalone`) invocations keep their model-assisted Small Router and
  role-election gates.
- Current limitations:
  - Isolated generic workers require **Linux with working `bubblewrap`**.
    macOS/other hosts can run non-worker CLI commands (and read/render state),
    but isolated generic execution fails closed without `bwrap` namespaces.
  - Python 3 is needed for the example workers and the `--executor-script` /
    `--verifier-script` convenience wrapper. It is not a harness runtime
    dependency when `--executor-argv` / `--verifier-argv` invoke another
    eligible binary. `--executor-script` runs `python3 -c <source>`: if `python3`
    on your `PATH` is a version-manager shim outside `/usr` or `/bin` (such as
    mise or pyenv), the sandbox executable check refuses it — put `/usr/bin`
    first on `PATH` or pass `--executor-argv '["/usr/bin/python3", ...]'`.
  - Costs and token counts for local workers are reported as `unavailable` /
    `null`, never zero-filled.

## Requirements and installation

Common requirements:

- **Java 22 or newer** (Java 25 is pinned in `mise.toml` and used for release
  builds). Java is not needed only when running from a prebuilt native binary
  on a command that has native coverage.
- For isolated generic execution and the example: **Linux** with
  **`bubblewrap` (`bwrap`)** able to create namespaces, and **Python 3**.

### Option A — Portable archive (no Clojure CLI or mise needed)

Build or obtain `impl-dag-opt-cost-portable.tar.gz`, extract it to a permanent
directory, and run its `bin/impl-dag`:

```sh
mkdir -p "$HOME/.local/share/impl-dag"
tar -xzf impl-dag-opt-cost-portable.tar.gz -C "$HOME/.local/share/impl-dag"
export PATH="$HOME/.local/share/impl-dag/impl-dag-opt-cost/bin:$PATH"
impl-dag --help
```

Inside the archive the launcher automatically uses `lib/impl-dag.jar`
(`IMPL_DAG_LAUNCHER=jar` forces JAR mode). To register the optional coding-agent
skill for Codex, Claude, Hermes/OMH, Kimi, and Qwen, preview and apply the
included installer:

```sh
impl-dag-opt-cost/install.sh             # dry-run preview of symlinks/backups
impl-dag-opt-cost/install.sh --apply     # write links
impl-dag-opt-cost/install.sh --verify    # check links
```

Keep the extracted directory in place after installing: client skill links
point into it. Details for OMH users are in [`docs/omh.md`](docs/omh.md).

### Option B — Source checkout

Requirements: Clojure CLI (`clojure`) and Java 22+. Optional: `mise` for task
shortcuts.

```sh
clojure -X:build uber          # or: mise run build-jar -> target/impl-dag.jar
bin/impl-dag --help            # runs target/impl-dag.jar via java
```

To run from source without building a JAR (from the checkout root):

```sh
IMPL_DAG_LAUNCHER=source bin/impl-dag --help
# or: clojure -M:cli -m impl-dag.cli --help
```

In a checkout, `bin/impl-dag` may prefer a matching native executable for
commands with demonstrated native coverage and verified artifact identity;
set `IMPL_DAG_LAUNCHER=jar` to pin JAR execution.

## Five-minute standalone example

The shipped example in [`examples/standalone/`](examples/standalone/README.md)
is a two-node DAG (`draft` -> `report`) with a pre-bound accepted review and two
Python-standard-library workers. Run it from a checkout (after `build-jar`):

```sh
examples/standalone/run.sh
```

Or from an extracted portable bundle:

```sh
impl-dag-opt-cost/examples/standalone/run.sh
```

`run.sh` never mutates the example directory. It copies the inputs into a
temporary run directory (kept on exit and printed to stdout; set
`KEEP_RUN_DIR=0` to remove it on exit) and runs the real sequence:

1. `validate --standalone --profile cost` — structure, routing labels,
   identity separation, and approval digest freshness, with no catalog lookup.
2. `preflight --standalone --profile cost` — required artifacts, write scopes,
   dirty worktree, revision integrity, and observed evidence.
3. `adaptive activate` — activates the digest-reviewed DAG/routing revision.
4. `adaptive run --standalone` — bubblewrap execution of `draft` then `report`,
   followed by independent bubblewrap verification.
5. `adaptive status` — prints the durable manifest (`verification.state`:
   `passed`).

Inspect the results in the printed run directory (paths shown by `run.sh`):

```sh
# Set RUN_DIR to the path printed at the end of run.sh:
cat "$RUN_DIR/verification-verdict.json"
cat "$RUN_DIR/status.json"   # per-node state under .nodes; verification under .verification
# Render the static HTML report (writes $RUN_DIR/dag/index.html):
impl-dag render --profile cost --out-dir "$RUN_DIR"
```

`examples/standalone/README.md` documents the input schemas, the
`cost_estimate.status: "unavailable"` convention, and how to test fail-closed
negative cases (stale digest, rejected verdict, malformed worker output).
To pass your own DAG, run `impl-dag adaptive digest --dag dag.json --routing
routing.json`, put the printed `digest` into a `dag-review.json` with
`"decision": "accept"`, and review the briefs and write scopes yourself before
activating.

## Command map

Run `impl-dag --help` or `impl-dag adaptive --help` for the full action list.

| Command | Purpose |
|---|---|
| `impl-dag validate --standalone --profile cost --out-dir DIR --routing PATH` | Offline DAG, write-scope, routing, and review-digest validation |
| `impl-dag preflight --standalone --profile cost --out-dir DIR --routing PATH` | Offline pre-dispatch artifact, worktree, integrity, and evidence checks (`preflight-result.json`) |
| `impl-dag adaptive digest --dag FILE --routing FILE` | Print the canonical SHA-256 digest to put in a review |
| `impl-dag adaptive review --out-dir DIR --dag FILE --routing FILE [--print]` | Interactive review TUI, or deterministic `--print` snapshot without a TTY |
| `impl-dag adaptive activate --out-dir DIR --dag FILE --routing FILE --review FILE` | Activate a digest-bound reviewed revision (CAS) |
| `impl-dag adaptive run --standalone --out-dir DIR --executor-script E --verifier-script V` | Execute and verify a standalone run (or use `--executor-argv`/`--verifier-argv` JSON arrays) |
| `impl-dag adaptive status --out-dir DIR` | Print the durable `.adaptive/manifest.json` state |
| `impl-dag adaptive projection --out-dir DIR` | Bounded read-only projection (never initializes or dispatches) |
| `impl-dag render --profile cost --out-dir DIR` | Render HTML report into the run directory |
| `impl-dag adaptive graph --out-dir DIR --executor-script E --verifier-script V` | Serve the live local graph over loopback (URL carries a session secret) |
| `impl-dag adaptive control --out-dir DIR --request FILE` | Apply durable runtime control (pause/resume/in-flight limit) |
| `impl-dag config` | Show resolved harness settings and where each value came from |

Note on paths: `preflight` resolves a relative `--routing` under `--out-dir`,
whereas `validate` resolves `--routing` relative to your current working
directory. Passing absolute paths avoids surprises.

Worker JSON contracts, environment, sandbox mounts, timeouts, and verdict
rules: [`docs/worker-protocol.md`](docs/worker-protocol.md).

## Focused guides

- [`docs/worker-protocol.md`](docs/worker-protocol.md) — executor/verifier
  stdin/stdout JSON, artifacts, checks, sandbox limits, and security boundary.
- [`docs/omh.md`](docs/omh.md) — optional OMH skill installation, session
  binding, read-only HUD projection, explicit dispatch rule, and native
  `omh_dag` handoff.
- [`docs/architecture.md`](docs/architecture.md) — module boundaries, durable
  run state, standalone vs model-assisted lanes, and shared local modules.
- [`docs/releasing.md`](docs/releasing.md) — build/package/checksum/release
  verification and secret/Git-history audit guide.
- [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`SECURITY.md`](SECURITY.md) —
  contribution conventions and security reporting/model.
- [`WORKFLOW.md`](WORKFLOW.md) and [`SKILL.md`](SKILL.md) — advanced
  model-assisted workflow reference and agent skill entry point.
- [`CHANGELOG.md`](CHANGELOG.md) and [`LICENSE`](LICENSE) — release notes and
  MIT license.

In the source repository (not bundled in the portable archive):

- `docs/observability.md` — optional Kafka/Schema Registry/Postgres
  observability subsystem design and operations.
- `.env.observability.example` — optional observability environment settings.
- `docs/security/audit-copy.md` — off-account ledger/outbox audit checkpoints.

## Optional integrations (never needed by `--standalone`)

- **OMH (Oh My Hermes)**: preferred optional HUD and session-binding layer
  (`adaptive bind`, `adaptive projection`, `adaptive control`). OMH is not
  required to plan, review, activate, run, verify, or render a standalone DAG.
  Never run native OMH `omh_dag` and `impl-dag adaptive run` against the same
  plan and worktree at once. See [`docs/omh.md`](docs/omh.md).
- **Small Router and role election**: model catalog and model-assisted routing
  (`SMALL_ROUTER_URL`, default `http://127.0.0.1:8081`). Used by default
  `validate`/`preflight` and `adaptive run` without `--standalone`, and by
  `--verifier-router`.
- **Qwen CLI**: model-assisted stage planning/execution (`QWEN` env setting)
  and planner lanes outside standalone mode.
- **Decision backends**: judgment service (local binary or remote SSH) or an
  explicitly injected adapter (`IMPL_DAG_DECISION_BACKEND`, e.g. `kev`) for
  model-assisted decisions. Disabled/skipped in standalone mode.
- **SWE**: non-isolated model-assisted subagent execution (`--executor-swe`),
  refused by `--standalone`.
- **Observability stack**: optional developer infrastructure (`mise run
  infra-up` starts Kafka, Schema Registry, and Postgres via Docker Compose;
  `mise run dev` starts `observability.core`). The harness writes its local
  JSONL outbox without Kafka; local DB intake only runs when `OBS_JDBC_URL` is
  set. Harness `.env.example` settings do not require observability variables.

## Development and tests

From a source checkout with `clojure` and `mise` (or run the `clojure` commands
directly):

```sh
mise run test-cli               # harness unit tests: clojure -M:dev -m cognitect.test-runner -d test/impl_dag
mise run test-standalone        # focused standalone/execution/example/package tests
mise run lint                   # clj-kondo static check (errors fail)
mise run build-jar              # target/impl-dag.jar
mise run package-skill          # target/impl-dag-opt-cost-portable.tar.gz
mise run verify-release         # test-standalone + package + extracted-bundle offline verification
```

`mise run test-observability` is a separate offline unit suite and needs no
Docker services. The Docker/Kafka/Postgres integration checks require `mise run
infra-up` before `mise run test-integration`. Neither is required for standalone
use or release archive verification. See [`CONTRIBUTING.md`](CONTRIBUTING.md) for conventions and
[`docs/releasing.md`](docs/releasing.md) before preparing any public release.
