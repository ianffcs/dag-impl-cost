# Architecture

`dag-impl-cost` ships the `impl-dag` CLI: a Clojure harness that validates,
reviews, activates, executes, and independently verifies adaptive DAGs.
Standalone mode runs entirely on local files and local bubblewrap-isolated
generic workers. Model-assisted planning, Small Router routing, OMH session
integration, and Kafka/Postgres observability are optional lanes around that
core.

## High-level boundaries

```text
                         (optional model-assisted lane)
   Small Router catalog <--> role election / planner (Qwen) / decision backends
                 |                      |
                 v                      v
          DAG + Routing  <--------- review / revision proposals
          documents               (model or human/TUI)
                 |
                 |  SHA-256 canonical digest + accepted review
                 v
   +----------------------------------------------------------+
   | Local control plane (always local, no broker required)   |
   | validate -> activate (CAS) -> preflight -> adaptive run  |
   |                .adaptive/manifest.json                   |
   +----------------------------------------------------------+
                 |                                 |
                 v                                 v
   bubblewrap executor workers          bubblewrap verifier worker
   stdin: node, inputs, /work, /out     runs __verification__ node
   stdout: {artifacts, metrics}         -> verdict JSON artifact
                 |                                 |
                 +----------------+----------------+
                                  v
                  run manifest, projected JSON views,
                  local outbox JSONL, HTML report/graph
```

## CLI and system seams

- `bin/impl-dag` is a POSIX shell launcher. It selects a verified native
  executable only for commands declared in `scripts/native/impl-dag.capabilities`
  and whose recorded binary identity matches `lib/impl-dag.jar`; otherwise it
  runs `java --enable-native-access=ALL-UNNAMED -jar <impl-dag.jar>`.
  `IMPL_DAG_LAUNCHER=jar` forces the JAR, `IMPL_DAG_LAUNCHER=source` runs
  `clojure -M -m impl-dag.cli` from a checkout root. A checkout can also
  forward eligible `state-tracking` calls to a running local nREPL via a
  Babashka client; it never uses an nREPL for normal runs by default.
- `impl-dag.cli` maps command names to lazily resolved handlers so a JAR
  startup does not load Kafka/Postgres classes for a standalone command.
- `impl-dag.system/config->system` is the primary constructor (`make-system`
  remains a compatibility delegate) and returns a closeable map of injected
  seams: `:env`, `:fs` (`observability.io/FileSystem`), `:clock`, `:fetch`
  (Small Router `/v1/models` client), `:fetch-facts`, `:fetch-pricing`,
  `:process`, and optional adapters such as `:agent`,
  `:decision-memory-store`, `:manager-recommender`, and `:local-intake`.
  With `:load-env? true` it loads the config file through
  `impl-dag.config/load-config` before building adapters, merges shell
  `:env` over file values, and records `:env-from-file` provenance.
- The system is an `observability.system/closeable-map` (a
  `java.io.Closeable` and associative map). Closing it runs its close
  action at most once (atom-guarded; `assoc`/`dissoc` copies share that
  guard). Ownership is strict: close releases only internally created
  resources — today an internally opened decision-memory store via
  `impl-dag.decision-memory/close-store` (and rolls that store back if
  construction fails partway). Injected adapters (stores, filesystems,
  clocks, providers, clients) are caller-owned and are never closed just
  because they implement `AutoCloseable`; project-RAG stays lazy and
  caller-owned.
- Side-effecting public operations are system-first: they receive `system`
  as their first argument and cross effects through `(:fs system)`,
  `(:env system)`, `(:clock system)`, `(:fetch system)`, `(:process system)`,
  etc., never ambient globals or a raw filesystem handle passed in place of
  `system`. Pure document, parsing, and digest logic takes values only (no
  system, filesystem, network, or clock).
- Config files are owned by `impl-dag.config`, with two deliberately
  distinct text grammars: `.env` (`parse-env`: shell-style `export`,
  single/double quotes, inline comments, Python-parity error messages) and
  `.properties` (`parse-properties`: `java.util.Properties` over an
  in-memory reader with standard `=`/`:`/whitespace separators, escapes,
  continuations, `#`/`!` comments, and `\uxxxx` Unicode escapes). Format
  comes from an explicit `:format` option or the `.properties` filename
  suffix (otherwise `:env`); the two formats never share quoting rules.
  Both pure parsers take `(text label)` and touch no IO. The system-first
  `load-config` reads the file via `(:fs system)` from an explicit path,
  `IMPL_DAG_ENV_FILE`, or `<skill-root>/.env`, returns `{:env :from-file
  :loaded-path}` with shell environment variables taking precedence
  (setdefault semantics, raw string values), and treats a missing file as
  a no-op. `impl-dag.settings/parse-env` and `load-env` remain compatibility
  delegates. Sandbox worker processes do not receive the harness environment
  (see below).

## Planner, router, runner, worker, and verifier boundaries

- **Planner (model-assisted only):** stage planners (`impl-dag.plan`,
  `impl-dag.grilling`, `impl-dag.breaking-gate`, multiverse revision flows)
  propose DAG briefs and routing decisions. They are not called by
  standalone execution; a standalone DAG and routing arrive as reviewed JSON
  documents (or from the example inputs).
- **Router:** Small Router is reached over HTTP through
  `impl-dag.router-client` (catalog `fetch` and router calls) and
  `impl-dag.router-verifier` (`--verifier-router`, host-side adapter outside
  the sandbox because sandboxes have no network). In standalone execution
  `:fetch`, `:fetch-facts`, and `:fetch-pricing` are dissociated from `system`
  before worker setup and dispatch.
- **Runner:** `impl-dag.adaptive-run` (`src/impl_dag/adaptive_run.clj`) prepares
  the execution context
  (`standalone-run-context` or `model-assisted-run-context`) and the runner
  options behind the command dispatch in `impl-dag.adaptive-cli`, and
  `impl-dag.runner` plus `impl-dag.scheduler` drive dependency scheduling,
  attempts, acceptance, budgets, and final verification. The runner trusts
  only accepted attempt artifacts whose recorded hashes still match, never a
  worker's prose summary alone.
- **Worker and verifier:** both use the same `impl-dag.executor` bubblewrap
  boundary with separate processes and attempts, but have distinct roles
  (produce node artifacts vs. attest over all accepted artifacts), enforced
  label separation (`verification_model` differs from every `exec_model`),
  and distinct output contracts (arbitrary artifact labels vs. the required
  `verdict` JSON artifact). Executor/verifier selection and construction —
  generic script/argv workers, the SWE lane, reviewed tunable propagation,
  and the host-side router verifier — live in `impl-dag.worker-config`
  (`src/impl_dag/worker_config.clj`; also see
  [`worker-protocol.md`](worker-protocol.md)); standalone mode
  selects only generic isolated adapters. Worker code is supplied by the
  caller and is not part of the DAG/routing review digest; see `SECURITY.md`.

## Document contracts and digest-bound review

- **DAG** (`dag.json`): an object with `nodes`, each having a unique
  `[A-Za-z0-9_-]+` `id`, non-blank `brief`, optional `deps` (DAG edges), and
  `writes` (declared write paths). Checked by
  `impl-dag.document/validate-dag-document`, including dependency validity,
  cycle rejection, and optional node-count ceiling (`IMPL_DAG_MAX_NODES`).
  Parsing/transforms are separated from IO: `parse-dag` (text + label +
  optional ceiling) and `validate-dag-document` are pure and return
  `[dag nodes]`, while `load-dag` is system-first (`[system out-dir]`),
  reads `<out-dir>/dag.json` through `(:fs system)` with `IMPL_DAG_MAX_NODES`
  from `(:env system)`, and delegates to `parse-dag`. The same split holds
  for graph and revision transforms: `judgment/parse-routing`,
  `revisions/digest`, `build-bundle`, and `split-dag` are pure over values,
  whereas `revisions/activate!` is system-first (`[system run-store ...]`)
  and publishes through compare-and-swap inside a locked
  `run-store/with-transaction!`.
- **Routing** (`routing.json`): `dispatch_mode` (`serial` or `parallel`),
  `verification_model`, and a `decisions` entry per node with boolean
  `needs_plan`, `exec_model`, `time_estimates` (`cost`/`fast` in minute buckets
  `5`, `15`, `30`, `60`), `cost_estimate` (`status: "unavailable"` with `usd:
  null` and a `reason`, or `"estimated"` with non-negative `usd` and a basis),
  and optional tunables. `verification_model` must differ from every
  `exec_model`. Optional `"version": 1` envelopes are checked by
  `impl-dag.contract-versions` and stripped for content hashing.
- **Digest**: `impl-dag.revisions/digest` computes SHA-256 over compact,
  codepoint-sorted canonical UTF-8 JSON of `{"dag": ..., "routing": ...}`
  (ignoring envelope `"version"`).
- **Review and revisions**: `impl-dag.revisions/build-bundle` requires a valid
  review with `"decision": "accept"` and `"digest"` equal to that digest.
  `activate!` performs compare-and-swap activation against the expected
  parent revision (head must still equal the expected parent, bundle parent
  must match, depth limits apply, and no attempt may be left unresolved).
  Revisions, attempts, and approvals are persisted by
  `impl-dag.revisions` / `impl-dag.run-store` under `<out-dir>/.adaptive/`.
  Per-node `node_approvals` allow unchanged nodes to keep prior approvals
  across a revision while changed nodes require fresh approval.

## Validation and preflight

`impl-dag.validate` and `impl-dag.preflight` share the routing loader but have
distinct jobs:

- `validate --profile cost|fast --out-dir <dir> [--routing <path>] [--standalone]`
  loads `<out-dir>/dag.json`, checks declared write scopes against the
  worktree, checks recorded planner freshness (offline subset in standalone
  mode), checks `dag-review.json` approval freshness against the current
  digest when routing is supplied, and validates routing shape.
  `--routing` is resolved relative to the current working directory.
- `preflight --profile cost|fast --out-dir <dir> --routing <path>
  [--repo <dir>] [--standalone]` writes `preflight-result.json` and checks:
  1. required artifacts in `out-dir` (`feature.json`, `dag.json`,
     `dag-review.json`, and `routing.json` — relative `--routing` resolves
     under `out-dir`);
  2. write-path resolution, then routing eligibility (Small Router catalog
     membership by default; routing schema and identity separation only in
     `--standalone`, recorded as `routing-identity` instead of
     `model-eligibility`);
  3. dirty git worktree intersections with planned write paths;
  4. revision/policy/criteria integrity (`impl-dag.revision-integrity`);
  5. observed execution evidence for nodes that already have `exec` or `done`
     files (declared writes present, non-blank `done.md` and `exec` results).

Neither command calls a model in either mode; outside `--standalone` they do
read Small Router model inventory (`:fetch`) for catalog membership.

## Standalone versus model-assisted execution

| Aspect | Standalone (`adaptive run --standalone`) | Model-assisted (`adaptive run` default) |
|---|---|---|
| Executor | Required generic worker (`--executor-script` or `--executor-argv`) | Generic worker or `--executor-swe` (SWE lane) |
| Verifier | Required generic worker (`--verifier-script` or `--verifier-argv`) | Generic worker or host-side `--verifier-router` |
| Role election / model catalog / facts | Skipped | Mandatory startup role election (`impl-dag.role-election`), catalog/facts reads, model labels filled from election |
| Decision backends (judgment/kev, repair proposals) | Not initialized; judgment-command recovery refused | Initialized and used by continuation/repair policy |
| Routing `exec_model` / `verification_model` | Reviewed labels only; never resolved or called | Resolved against router models; used for routing and dispatch |
| Refused flags | `--executor-swe` / any `--swe-*`, `--verifier-router` (also `--verifier-temperature`/`--verifier-max-tokens`), `--auto-split` (also `--split-model`/`--split-review-model`), `--yolo`, `--ralph` / any `--ralph-*`, `--judgment-command` | Allowed according to lane rules |
| Repair | Deterministic/attempt retry limits; static, already-reviewed repair proposals only where continuation needs no model call | Model-driven repair/auto-split/review proposals |

In both modes the runner (`impl-dag.runner` + `impl-dag.scheduler`) enforces:

- dependency scheduling (`deps`) and parallel admission bounded by
  `--workers` / reviewed startup worker cap, plus durable pause/limit state
  (`impl-dag.runtime-control`);
- per-node attempt caps (`--max-attempts`, default 2), total attempt ceiling
  (`--max-total-attempts`, default 32), and repair budgets;
- execution through isolated workers with validated artifact hashes recorded
  on each accepted attempt;
- independent final verification: the verifier runs on a synthetic node
  `{"id": "__verification__", "kind": "verification", "bundle": ...}` with
  accepted attempt records as inputs, must produce a JSON artifact named by
  label `verdict`, and must pass `impl-dag.judgment/parse-verdict`. A run
  passes verification only when `implemented` is `true` and `issues` is empty.

## Worker and verifier sandbox boundary

`impl-dag.executor` spawns only `bwrap` (never an unisolated fallback). A
worker invocation receives a single JSON object on stdin:

```json
{"node": {...}, "inputs": {"<dependency-id>": {...}}, "workdir": "/work", "output_dir": "/out"}
```

and prints exactly one JSON object on stdout:

```json
{"artifacts": {"label": "relative/path"}, "metrics": {}}
```

Mount and environment essentials (full contract in
[`worker-protocol.md`](worker-protocol.md)):

- `--unshare-user --unshare-pid --unshare-net`, read-only `/usr`, symlinked
  `/bin`, `/lib`, `/lib64`, `/proc`, `/dev`, tmpfs `/tmp`;
- staged dependency artifacts read-only at `/inputs`, writable `/work` and
  `/out`, cwd `/work`;
- `--clearenv` with only `PATH=/usr/bin:/bin`, `HOME=/nonexistent`,
  `TMPDIR=/tmp` (optional read-only virtualenv mounts for a venv interpreter);
- timeout = `min(node.timeout_seconds, executor timeout)` where executor
  timeout defaults to `--timeout` / `--verifier-timeout` (300 s), plus 1 s
  grace for process-tree shutdown. Timeout, non-zero exit, surviving child
  processes, unparseable/trailing stdout JSON, symlink/escape artifact paths,
  or mutated `/inputs` fail the attempt.

`--executor-script` / `--verifier-script` wrap the script file with
`python3 -c`, so that flag requires `python3` on the harness `:env` `PATH` to
resolve to an executable under `/usr` or `/bin` (version-manager shims in
`$HOME` fail closed; pass explicit `--executor-argv` with `/usr/bin/python3`
on such hosts). `--executor-argv` / `--verifier-argv` take a JSON array of
strings and do not require Python if the chosen interpreter/binary is a
system binary under `/usr` or `/bin` (or a valid Python virtualenv executable).

## Durable run state and local projections

- **Canonical state**: `<out-dir>/.adaptive/manifest.json` (`schema_version` 1)
  holds revisions, active revision head, attempts and their artifact hashes
  and metrics, accepted attempt ids per node, final `verification`, directional
  and repair limits, control state, and run identity. Lock files
  (`manifest.lock`, `owner.lock`) serialize writers. Directories are created
  owner-only (`0700`-style private permissions) and symlinks in owned paths are
  rejected.
- **Attempt records**: `<out-dir>/.adaptive/attempts/<attempt-id>/output/...`
  store worker outputs; verification writes `verdict.json` alongside its
  attempt record. Manifest updates record SHA-256 artifact fingerprints and
  revalidate them before accepting results.
- **Projected JSON views**: during `adaptive run`, `before-run!` projects the
  active revision into `<out-dir>` (`feature.json`, `dag.json`, `routing.json`,
  `dag-review.json`, `planner-decision.json`, `status.json` with per-node and
  `verification` views) and establishes durable file-only run/user identity
  (`run-lifecycle/ensure-run-identity!`). `after-run!` projects the terminal
  feature status, `verification-verdict.json`, and (when status is `done`)
  the completion Markdown documents.
- **Local outbox facts**: node/run lifecycle events are appended as JSONL to a
  local outbox directory (`<out-dir>/.observability` by default or
  `OBS_OUTBOX_DIR`). Writing this directory requires no Kafka broker.
- **Inspection and rendering**:
  - `adaptive status --out-dir <dir>` prints the durable manifest JSON.
  - `adaptive projection --out-dir <dir>` returns a bounded, read-only
    projection for external mirrors (such as OMH); it never initializes a
    missing run or dispatches work.
  - `render --profile cost|fast --out-dir <dir>` writes `<out-dir>/dag/index.html`, and
    `adaptive graph --out-dir <dir> ...` writes `<out-dir>/dag/live.html` from
    `dag-template.html` and serves it over a loopback HTTP server with a
    per-session secret fragment.

## What is shared with observability — and what is not required

The CLI and the observability application share code and local formats, which
is why classes such as `observability.boundary` are compiled into the uberjar.
Sharing classes is not a runtime service dependency:

- **Shared local-only modules**:
  - `observability.io` and `observability.filesystem`: `FileSystem`, `Clock`,
    `UuidGenerator` protocols and local filesystem implementations, including
    atomic writes, private directory creation, ownership checks, and synced
    file writes.
  - `observability.events` (and `impl-dag.adaptive-facts` on top of it):
    formatting local lifecycle fact records and bounded error text into the
    local JSONL outbox.
  - `observability.intake`: after-run local intake hook. Its default
    `after-run-local-intake!` is a no-op unless `OBS_JDBC_URL` is set; if JDBC
    is configured and intake fails, it prints a warning to stderr and leaves
    the outbox intact for later replay rather than failing the completed run.
  - `observability.user-runs` / `run-lifecycle` file paths: used to persist
    local run/user identity files without a database repository when no
    repository adapter is injected.
- **Optional observability service (not required for standalone)**:
  - `observability.core` and `observability.system`: one application JVM
    running the outbox publisher, Kafka Streams topology, Postgres consumers,
    MCP Streamable HTTP server, and nREPL server.
  - Kafka brokers, Schema Registry, Avro serde, and Kafka Streams state stores
    (`observability.streams`, `observability.schema-registry`, `src/observability`
    topic aggregation).
  - PostgreSQL storage and JDBC pools (`observability.db`,
    `observability.rollup-store`, Ragtime migrations) and local DB intake
    (`observability.local-consumer`, enabled only when `OBS_JDBC_URL` is set).
  - Start and test that stack only via its own developer tasks (`mise run
    infra-up`, `mise run dev`, `mise run test-observability`, `mise run
    test-integration`). In the source repository, `docs/observability.md`
    describes its design and acceptance evidence and
    `docs/pricing-authority.md` defines cost-pricing rules; observability env
    settings live in `.env.observability.example`. These files are developer
    material and are not bundled in the portable archive.

## Optional integrations map

- **OMH (Oh My Hermes)**: preferred optional HUD and session-binding
  interface (`adaptive bind`, `adaptive projection`, `adaptive control`).
  Never required by standalone mode. See [`omh.md`](omh.md).
- **Small Router and decision backends**: used by default `validate` /
  `preflight` catalog checks, role election, `--verifier-router`, breaking
  gate, and repair decisions. Skipped by `--standalone`.
- **SWE**: non-isolated model-assisted subagent execution (`--executor-swe`),
  refused in standalone mode.
- **Audit checkpoints**: optional local export of ledger/outbox hashes for
  off-account comparison (see `docs/security/audit-copy.md` in the source
  repository). Approval digests are unkeyed and protect against stale or
  mismatched approvals, not against a process that already has write access
  to the run directory as the same OS user (analyzed in
  `docs/security/approval-authority.md` in the source repository).

Historical design reviews of durable attempts, self-splitting revisions,
bounded repair, garbage collection, and speculative execution live under
`docs/architecture/adaptive-dags/` in the source repository. They are design
history, not setup prerequisites.
