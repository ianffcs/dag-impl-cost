# Generic worker and verifier protocol

Generic workers let `impl-dag adaptive run` execute reviewed DAG nodes and verify
the result with local programs instead of model calls. In `--standalone` mode
these workers are the *only* execution and verification lane: role election,
model catalog lookups, pricing fetches, and model-backed planning/recovery are
not started or called.

This document specifies the exact stdin/stdout JSON contracts, artifact rules,
sandbox limits, environment, timeouts, and failure semantics. The source of truth
is `src/impl_dag/executor.clj`, `src/impl_dag/worker_config.clj` (`worker-executor`,
`json-worker`, `verifier-fn`), `src/impl_dag/adaptive_run.clj`
(`standalone-run-context`), and `src/impl_dag/runner.clj`.

A complete runnable pair of workers lives in `examples/standalone/` (see its
`README.md` and `run.sh`).

## 1. Requirements and fail-closed isolation

- **Linux with bubblewrap (`bwrap`)** and working user namespaces are mandatory for
  generic workers. Each isolated executor instance probes bubblewrap before its
  first worker run (once for the executor and once for the verifier in a run) and
  caches success on that instance. The `--unshare-user --unshare-pid
  --unshare-net` smoke test has a 15-second budget.
- **There is no unisolated fallback.** If `bwrap` is missing, cannot create
  namespaces, or its probe fails, the attempt fails with `isolation unavailable: ...`
  before the worker command is spawned. Non-isolated `--executor-swe` is refused in
  standalone mode.
- **Python 3 is only an example dependency.** The harness itself is Clojure/Java.
  A generic worker can be written in any language that can be launched under the
  executable rules below and speaks the JSON stdin/stdout protocol.

## 2. Configuring workers

`adaptive run` accepts two mutually exclusive ways to specify each worker role:

| Role | Script option | Argv option | Timeout option (default 300 s) |
|---|---|---|---|
| Executor | `--executor-script FILE` | `--executor-argv JSON_ARRAY` | `--timeout SECONDS` |
| Verifier | `--verifier-script FILE` | `--verifier-argv JSON_ARRAY` | `--verifier-timeout SECONDS` |

Supplying both `--executor-script` and `--executor-argv` (or both verifier options)
is refused before dispatch. `--verifier-router` is mutually exclusive with script
workers and refused entirely in `--standalone`. In `--standalone` mode both an
executor and a verifier must be configured; missing either fails with
`--standalone requires a generic executor worker ...` or `... verifier worker ...`
before any node is dispatched.

Timeout values must be finite positive numbers (fractions allowed for generic
workers). A reviewed per-node `timeout_seconds` tunable in `routing.json` is also
honored for executor nodes, capped by the executor's `--timeout` budget:
`effective = min(node.timeout_seconds, executor timeout)` (when `timeout_seconds` is
present it must itself be positive). On timeout the worker fails with
`worker timed out` and its process tree is terminated.

### `--executor-script` / `--verifier-script`

The harness reads the script file on the host and builds:

```json
["python3", "-c", "<entire file contents>"]
```

Consequences:

- The script file itself does **not** need to exist inside the sandbox (its text is
  passed on the command line).
- `python3` is looked up on the harness process environment `PATH` (specifically
  `:env` `"PATH"` in the system map), **not** with a hardcoded `/usr/bin/python3`.
- Because `argv[0]` must then satisfy the sandbox executable rules below, `--script`
  fails closed if `python3` on `PATH` is a version-manager shim or install outside
  `/usr` and `/bin` (for example a mise or pyenv install under `$HOME`). Put
  `/usr/bin` ahead of such shims on `PATH` or use `--executor-argv` / `--verifier-argv`.

### `--executor-argv` / `--verifier-argv`

`JSON_ARRAY` must be a non-empty JSON array of non-blank strings. Example:

```sh
--executor-argv '["/usr/bin/python3", "-c", "<script source>"]'
```

If `argv[0]` is not absolute, it is resolved on the executor's configured `PATH`
(the harness `:env` `"PATH"`). Then `resolve-worker` applies one of two rules to
`argv[0]`:

1. **System binary:** the normalized absolute path starts with `/usr/` or `/bin/`,
   is a regular file, and its real path (symlinks resolved) also starts with
   `/usr/` or `/bin/`. Only `/usr` (and symlinks `/bin -> usr/bin`,
   `/lib -> usr/lib`, `/lib64 -> usr/lib64`) is mounted into the sandbox, so a path
   outside `/usr` would not exist inside it anyway.
2. **Python virtualenv executable:** the resolved interpreter basename matches
   `python` optionally followed by a version. `<venv>/pyvenv.cfg` is a regular
   non-symlink file whose absolute `executable` entry resolves to the same real
   interpreter file as `argv[0]`; its absolute, existing `home` entry resolves to
   that interpreter's containing directory. Narrow venv/runtime prefixes are
   mounted read-only into the sandbox. `pyvenv.cfg` paths under `/proc`, `/sys`,
   `/dev`, `/etc`, `/run`, `/inputs`, `/work`, or `/out` (or overlapping the host
   cwd unsafely) are refused by prefix narrowing.

Because arbitrary host directories are **not** mounted into the sandbox, passing a
script path like `["/usr/bin/python3", "/home/you/worker.py"]` fails inside the
sandbox (`No such file or directory`). Use `python3 -c <source>` (as `--script` and
`run.sh` do), or a script already under `/usr`.

## 3. Sandbox and environment

Each attempt runs a command shaped like:

```
bwrap --die-with-parent --new-session \
  --unshare-user --unshare-pid --unshare-net \
  --ro-bind /usr /usr \
  --symlink usr/bin /bin --symlink usr/lib /lib --symlink usr/lib64 /lib64 \
  --proc /proc --dev /dev --tmpfs /tmp \
  --dir /work --dir /out --ro-bind <staged-inputs> /inputs \
  --bind <attempt-work> /work --bind <attempt-output> /out \
  --chdir /work \
  --clearenv \
  --setenv PATH /usr/bin:/bin \
  --setenv HOME /nonexistent \
  --setenv TMPDIR /tmp \
  -- <resolved-argv0> <args...>
```

What the worker can and cannot see:

- **Network:** network namespace is unshared; there is no external network access
  and no host proxy. Model HTTP adapters (such as `--verifier-router`) therefore run
  on the host and are not usable for isolated verification — and are refused in
  `--standalone`.
- **Environment:** `--clearenv` wipes the host environment. The worker receives only
  `PATH=/usr/bin:/bin`, `HOME=/nonexistent`, `TMPDIR=/tmp` (plus extra read-only venv
  mounts if a venv interpreter was resolved). API keys, tokens, `HOME` dotfiles,
  and caller environment variables are not passed through.
- **`/work` (request `"workdir"`)**: fresh writable temporary directory created for
  this attempt, set as cwd. **Deleted when the attempt finishes** (success or
  failure). Do not store deliverables or cross-attempt state here.
- **`/out` (request `"output_dir"`)**: `<attempt-dir>/output` on the host, bound
  writable. This is the durable output location; artifacts declared in the response
  must live here. Undeclared files remain in the attempt directory but are not
  tracked or propagated to downstream nodes.
- **`/inputs`**: read-only bind mount of staged copies of upstream artifacts
  (verifier: all accepted node artifacts). Filenames are hashes; always use the
  exact paths from `request.inputs[...].artifacts[label]`. The harness hashes staged
  inputs before and after execution and fails the attempt if any input file was
  modified (`input artifacts were mutated by the worker`).
- **Process tree:** `--die-with-parent`, `--new-session`, `--unshare-pid` and
  process-group cleanup ensure surviving children are killed and verified; if
  descendants survive cleanup (`sandbox process tree did not stop` or
  `could not verify that the sandbox process tree stopped`) the attempt fails.
  Allow ~1 second grace on termination.

Attempt directories and `out-dir` state are created private to the owning user
(`0700` permissions are enforced/warned on). Avoid running from symlinked attempt
paths: the attempt directory's normalized absolute path must equal its real path.

## 4. Stdin request JSON

One JSON object is written to the worker's stdin. Top-level keys (exactly these four):

| Key | Type | Value |
|---|---|---|
| `node` | object | Node (or synthetic verification) descriptor — see below |
| `inputs` | object | Map of upstream node id -> input record |
| `workdir` | string | `"/work"` inside the sandbox |
| `output_dir` | string | `"/out"` inside the sandbox |

### Executor `node` and `inputs`

`node` starts from the reviewed DAG node (`id`, `brief`, `deps`, `writes`, and any
extra reviewed fields) and adds:

- `"model"`: the reviewed `exec_model` value. In `--standalone` this is an identity
  label (e.g. `"standalone-executor-label"`), never resolved or called.
- `"attempt_id"`: string id of this attempt.
- `"revision_id"`: active bundle digest/id.
- `"receipt_required"`: boolean (`false` unless SWE mode, which standalone refuses).
- Reviewed tunables from the node's routing decision, when present: `effort`,
  `temperature`, `max_tokens`, `timeout_seconds`, `max_attempts`.

Note on `writes`: `node.writes` declares worktree write scopes for preflight and
planner lanes. Isolated generic workers write into `/out`, not into the checkout;
the sandbox does not mount the worktree. Using `"writes": []` is normal for pure
artifact-producing workers.

`inputs` maps **direct dependency node id** -> record:

```json
{
  "draft": {
    "attempt_id": "…accepted-attempt-uuid…",
    "model": "standalone-executor-label",
    "artifacts": {
      "text": "/inputs/8f2c…",
      "json": "/inputs/3b91…"
    }
  }
}
```

Keys of `artifacts` are the labels the dependency worker declared; values are
sandbox paths under `/inputs`. The `artifact_hashes` field is verified internally by
the harness while staging, but is **not** included in the worker's `inputs` records.

### Verifier `node` and `inputs`

The verifier runs through the exact same isolated `executor/execute` path, with a
synthetic node and the accepted node records:

```json
{
  "node": {
    "id": "__verification__",
    "kind": "verification",
    "bundle": {
      "id": "<sha256-digest>",
      "digest": "<sha256-digest>",
      "dag": { "task": "…", "nodes": [ … ] },
      "routing": { … },
      "review": { "decision": "accept", "digest": "<sha256-digest>", … },
      "parent": null
    }
  },
  "inputs": {
    "draft": {
      "attempt_id": "…",
      "model": "standalone-executor-label",
      "artifacts": { "text": "/inputs/…", "json": "/inputs/…" }
    },
    "report": { … }
  },
  "workdir": "/work",
  "output_dir": "/out"
}
```

Unlike executor nodes, the verifier's `node` is this synthetic map only (no
`attempt_id` or `revision_id` is added to it); its harness attempt id is recorded
separately in the manifest. Because verification runs in a separate sandbox attempt with separate
identity and separate process, an executor cannot tamper with the verifier's code
or verdict file after the fact.

## 5. Stdout response and artifact validation

Both executor and verifier print **exactly one JSON object** on stdout. Leading and
trailing JSON whitespace is fine; any second JSON value or trailing non-whitespace
text fails with `invalid worker JSON response: trailing content`. Write diagnostic
logs to stderr (captured separately, surfaced in error messages only on nonzero
exit) — never mix logs into stdout.

Required response shape:

```json
{
  "artifacts": {
    "text": "result.txt",
    "summary": "nested/summary.json"
  },
  "metrics": {
    "records_processed": 2,
    "cost_usd": null
  }
}
```

- `"artifacts"` must be an object mapping non-empty string labels to non-empty
  string **relative paths** under `output_dir`:
  - Paths starting with `/` or containing a `..` path segment are rejected
    (`artifact path escapes output directory`).
  - Empty and `.` segments are ignored; separators are `/`.
  - Every path component is checked for symlinks (`artifact path contains symlink`);
    the resolved real file must exist, be a regular file, and stay under `output_dir`.
  - Across attempts into the same output directory, a declared artifact whose
    content hash and mtime are both unchanged since before the run is rejected as
    stale (`stale artifact from a previous attempt`). The runner normally gives
    each attempt a fresh directory, but never reuse untouched outputs.
  - On success, harness records store labels mapped to `"output/<rel-path>"` and
    fingerprint them with SHA-256 (`artifact_hashes` in the manifest attempt record).
- `"metrics"` must be an object (omit it only if `{}` is acceptable; always emit it).
  After validation, the harness fills in any of these keys the worker did not set:
  - `"duration_seconds"`: measured wall-clock seconds (number);
  - `"input_tokens"`: `null`;
  - `"output_tokens"`: `null`;
  - `"cost_usd"`: `null`.

  Workers should leave token/cost fields `null` (or omit them) rather than inventing
  zeros when cost or token usage is not known — matching `cost_estimate` with
  `{"status": "unavailable", "usd": null, "reason": "…"}` in routing.
- **Exit code:** must be `0`. A nonzero exit fails with
  `worker exited <code>: <last 2000 chars of stderr>`. Stdout is not parsed on
  nonzero exit.

### Verifier-specific stdout requirement

In addition to the rules above, the verifier's response `"artifacts"` **must contain
the label `"verdict"`** pointing to a JSON file inside `/out` (for example
`"verdict": "verdict.json"`). If missing, verification fails with
`verifier must produce JSON artifact 'verdict'`.

The harness reads that JSON object, parses/validates it as a verdict, writes it to
`<attempt-dir>/verdict.json` with `"metrics"` from the worker response attached, and
fingerprints it under the verification attempt's `"verdict"` artifact.

## 6. Verdict and check schema

### Verdict fields (enforced on every adaptive verification)

Validated by `impl-dag.judgment/parse-verdict`:

| Field | Required | Rule |
|---|---|---|
| `implemented` | yes | Boolean (`true` or `false`; strings like `"true"` fail) |
| `evidence` | yes | Non-blank string — required **even when `implemented` is `false`** |
| `issues` | optional (default `[]`) | List of defects; emit a list of strings |
| `remarks` | optional | Non-blank string or list of notes; non-string entries are JSON-encoded. Remarks never cause rejection |
| `checks` | optional for parser; expected by standalone example contract | Structured positive/negative check list — see below |

`verdict` JSON written inside `/out/verdict.json` must be the verdict object itself
(plus whatever extra fields you want preserved, e.g. `checks`). The harness adds
`"metrics"` and later projects `implemented`, `evidence`, `issues`, `remarks` into
`<out-dir>/verification-verdict.json` and stores the full raw verdict (including
`checks` and `metrics`) under `manifest["verification"]`.

### Pass, rejection, and malformed verdict

- **Passed** requires both `implemented == true` **and** `issues` empty
  (`issues = []`). A verdict with `implemented: true` and a non-empty `issues` list
  is treated as **rejected**. On pass, verification `state` becomes `"passed"` and
  run status `"done"` (exit code `0`).
- **Rejected** when a well-formed verdict has `implemented == false` or non-empty
  `issues`: verification `state` becomes `"rejected"`, `manifest["verification"]`
  records `"state": "rejected"` and `"revision_id"`, and — with no repair proposals
  (`--proposal` without recovery, or default standalone without `--proposal`) —
  run status is `"rejected"` and `adaptive run` exits `2`. No model proposer is
  invoked.
- **Malformed verdict or verifier failure** (verdict file not a JSON object,
  `implemented` missing/not boolean, blank `evidence`, non-list `issues`, worker
  nonzero exit/timeout, invalid stdout JSON, or missing `verdict` artifact): the
  verification attempt is marked failed (`"state": "failed"` on that attempt) and
  the error propagates — CLI prints `ERROR: ...` and exits `2`. Malformed output
  never converts into an accepted verification.

### Positive and negative `checks` schema

Each check object follows `impl-dag.judgment/parse-verdict-checks` (the native check
schema; enforced directly in lanes calling `parse-verdict-checks` and asserted for
this standalone example by `standalone_example_test.clj` — adaptive `run`'s runner
preserves `checks` verbatim in the stored verdict):

- `checks` is a non-empty list of objects with keys:
  - `"kind"`: `"positive"` or `"negative"`;
  - `"command"`: non-blank string describing the command that ran (e.g.
    `shlex.join(argv)`);
  - `"exit_code"`: integer from `0` to `255` (booleans are not integers here);
  - `"observed"`: non-blank string with observed output/evidence.
- At least one `"positive"` and at least one `"negative"` check must be present.
- A positive check **must** have `exit_code == 0`; a negative check (a command
  expected to fail) **must** have `exit_code != 0`.
- Whitespace-normalized `command` strings must be disjoint between the positive and
  negative sets (a command cannot appear as both kinds).

Important trust boundary: check evidence is **self-reported by the verifier**; the
harness does not re-execute `command`. That is why `examples/standalone/verifier.py`
actually runs both subprocesses with `subprocess.run` and records their real return
codes and outputs, and why you should write standalone verifiers that run real
checks rather than fabricating check entries.

## 7. Routing identity and review digest binding

Even offline, routing and review contracts are still enforced:

- `routing.json` requires `dispatch_mode` (`"parallel"` or `"serial"`), `decisions`
  covering every DAG node, `verification_model` non-blank, and per node:
  - boolean `needs_plan` and non-blank `exec_model` (`needs_plan: true` would require
    `plan_model`; use `needs_plan: false` for pure generic workers);
  - `time_estimates` integer buckets for `cost` and `fast` in `{5, 15, 30, 60}`
    minutes (schema-validated even though no model time estimate is acted on);
  - `cost_estimate.status` in `{"estimated", "unavailable"}`; for `"unavailable"`,
    `"usd"` must be `null` and `"reason"` must be non-blank.
- `verification_model` **must differ** from every `exec_model` — this identity
  separation check is preserved in `validate --standalone` and
  `preflight --standalone`. Outside `--standalone`, `exec_model` and
  `verification_model` must additionally be catalog model ids served by
  Small Router; inside `--standalone` they are reviewed labels only.
- `review.json` / `dag-review.json` must contain `"decision": "accept"` and
  `"digest"` equal to the canonical SHA-256 over `{"dag": …, "routing": …}` (compact
  sorted-key UTF-8 JSON with any `"version"` envelope field stripped; printed by
  `impl-dag adaptive digest --dag dag.json --routing routing.json`). Both
  `validate --standalone` (approval freshness on `<out-dir>/dag-review.json`) and
  `adaptive activate` (`build-bundle`) reject a stale or mismatched digest.
- Any edit to `dag.json` or `routing.json` changes the digest and invalidates the
  review. Re-review and re-activate rather than editing review digests by hand.

## 8. Failure and exit summary

| Condition | Runner outcome | CLI outcome (`adaptive run --standalone`) |
|---|---|---|
| All nodes accepted, verdict `implemented: true`, `issues: []` | `manifest["verification"]["state"] == "passed"`, run `status` `"done"` | Emits JSON result, exit `0` |
| Valid rejecting verdict | `verification.state` `"rejected"`, run `status` `"rejected"` (absent static `--proposal` repair) | Emits JSON result with `"stop_reason"`, exit `2` |
| Executor nonzero exit, timeout, bad JSON, escaping/stale artifact, mutated input | Attempt `"failed"` with error; without repair proposals run `status` `"failed"` | Emits JSON result, exit `2` |
| Verifier process failure, missing `verdict` artifact, malformed verdict JSON/fields | Verification attempt `"failed"`, error rethrown | `ERROR: …` on stderr, exit `2` |
| Missing `bwrap` or failed capability probe | Node attempt fails (`isolation unavailable: …`); worker never spawned unisolated | Nonzero exit (`2` via failed run result) |
| Incompatible flag with `--standalone` (`--yolo`, `--auto-split`, `--executor-swe`, `--verifier-router`, `--ralph`, `--judgment-command`, `--swe-*`, `--ralph-*`, model split/router sampling flags) | Rejected by option validation in `impl-dag.adaptive-run/standalone-run-context` before worker setup or role election | `ERROR: …` on stderr, exit `2` |
| Missing active reviewed revision | Refused in `impl-dag.adaptive-run/standalone-run-context` before dispatch | `ERROR: adaptive run requires an active reviewed revision`, exit `2` |

Local Postgres intake after an adaptive run (`after-run` hook) only activates when
`OBS_JDBC_URL` is set in the environment; with a clean environment, standalone runs
write only local files (manifest, legacy JSON projections, and local JSONL telemetry
outbox records — no Kafka broker is contacted).

## 9. Security boundaries and non-goals

- Workers are untrusted code. Sandbox isolation confines filesystem writes to `/out`
  and `/work`, prevents network calls, hides host home/checkout/env secrets, and
  kills the process tree on completion/timeout/cancellation.
- `/inputs` integrity and declared artifact hashes protect against accidental or
  in-band tampering between sandbox runs, and downstream staging verifies expected
  SHA-256 hashes before spawning the next worker.
- Isolation does not make a verifier's *claims* true: a verifier is independent at
  the process, sandbox, attempt, and model-label level, but its `checks` and
  `metrics` are self-reported. Review the verifier code with the same care you give
  the DAG, and bind it operationally (for example by running a pinned verifier
  script path) if you need it fixed across runs — `--executor-script` /
  `--verifier-script` contents are passed to the worker and are not themselves part
  of the DAG/routing review digest.
- `--executor-argv` / `--verifier-argv` script text is likewise outside the review
  digest. Changing worker code does not change `active_revision`; record worker
  versions in your own release process if that binding matters to you.
