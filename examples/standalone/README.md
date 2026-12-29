# Standalone offline example

This directory is a tiny two-node DAG (`draft` -> `report`) plus its reviewed
routing, an accepted review bound to the exact SHA-256 digest of those two JSON
documents, and two Python-standard-library workers. It runs end to end with:

- no Small Router, model API, Qwen, SWE, judgment service, OMH, Kafka, or Postgres;
- only the `impl-dag` runtime (Java 22+), Linux with `bubblewrap` (`bwrap`) and working
  user namespaces, and Python 3 on the host.

## Run it

From a source checkout (after `mise run build-jar`, or with `IMPL_DAG_LAUNCHER=source`
exported and `clojure` on `PATH`):

```sh
examples/standalone/run.sh
```

Or from an extracted portable bundle (`impl-dag-opt-cost/`):

```sh
impl-dag-opt-cost/examples/standalone/run.sh
```

`run.sh` copies `dag.json`, `routing.json`, and `review.json` (as `dag-review.json`)
into a fresh `mktemp` run directory, writes a minimal preflight-ready
`feature.json`, and runs, in order:

1. `validate --standalone --profile cost` — DAG/routing schema, verifier identity
   separation, and review digest freshness, with no catalog lookup;
2. `preflight --standalone --profile cost` — required artifacts, write scopes,
   revision integrity, and execution evidence, with offline routing identity;
3. `adaptive activate` — binds the accepted review digest into the durable store;
4. `adaptive run --standalone` with `--executor-argv` and `--verifier-argv` generic
   workers — sandboxed execution, then independent sandboxed verification;
5. `adaptive status` — prints the durable manifest (`active_revision`, `accepted`,
   `verification.state`, attempt metrics and artifact hashes).

By default the temporary run directory is kept and its path is printed so you can
inspect it. Set `KEEP_RUN_DIR=0` to delete it on exit.

Environment overrides for `run.sh`:

- `IMPL_DAG_BIN`: path to the `impl-dag` launcher (default: `../../bin/impl-dag`
  relative to this directory, which works in both the checkout and the bundle).
- `PYTHON_BIN`: Python interpreter used on the host and inside worker argv
  (default: `/usr/bin/python3`). The worker executable must resolve under `/usr`
  or `/bin` (or be a valid Python virtualenv interpreter) to run under bubblewrap.
  Passing `--executor-argv` with an explicit `/usr/bin/python3 -c ...` avoids PATH
  shims such as mise/pyenv that point outside `/usr` and `/bin`.

## What to look at

After a run in `<run-dir>`:

- `.adaptive/manifest.json` — durable state: `"active_revision"`, `"accepted"`
  attempt ids per node, and `"verification"` with `"state": "passed"`, the
  structured verdict (`implemented`, `evidence`, `issues`, `checks`), and metrics.
- `.adaptive/attempts/<attempt-id>/output/result.txt` and `result.json` — executor
  artifacts. `report`'s `result.json` records the SHA-256 and byte size of the
  `draft` input artifacts it read from `/inputs`.
- `<run-dir>/verification-verdict.json` — projected accepted verdict summary (the
  full check list including its `"checks"` array is in `manifest.json`'s
  `verification` entry). `"checks"` contains at least one `positive` check
  (exit code `0`) and one `negative` check (expected failure, nonzero exit code)
  actually executed by the verifier.
- `feature.json` and `<feature-id>-done.md` — legacy projection written on `done`.

### Unavailable cost, not zero cost

Every routing decision sets `cost_estimate` to:

```json
{"status": "unavailable", "usd": null, "reason": "..."}
```

and worker metrics report `"cost_usd": null`. The harness also fills
`input_tokens`, `output_tokens`, and `cost_usd` with `null` unless a worker reports
its own values. Zero is deliberately not claimed: local Python workers simply have
no model price to report. Model names in `routing.json` (`exec_model`,
`verification_model`) are reviewed identity labels only — they are never resolved
or called in standalone mode, and `verification_model` must still differ from every
`exec_model`.

## Negative checks (failing closed)

- **Stale review digest**: change any byte of `dag.json` or `routing.json` in a run
  copy (or edit `review.json`'s `"digest"`). `validate --standalone` and
  `adaptive activate` both refuse a digest mismatch.
- **Rejected verification**: if the verifier writes `"implemented": false` or a
  non-empty `"issues"` list, the run ends with `"verification.state": "rejected"`,
  result status `"rejected"`, and CLI exit code `2` (no automatic model repair is
  attempted without `--proposal`, `--yolo`, or `--auto-split`, which standalone mode
  refuses for model-backed recovery).
- **Malformed worker output**: non-JSON stdout, trailing text after the JSON
  object, missing `"verdict"` artifact, paths escaping `/out`, symlinks, unchanged
  stale artifacts, or nonzero worker exit all fail closed — workers are never run
  unisolated when bubblewrap is unavailable.

## Manual one-command variant

`--executor-script` / `--verifier-script` read the script file on the host and pass
its contents as `python3 -c <source>` inside the sandbox, so the script file itself
does not need to be mounted inside bubblewrap:

```sh
impl-dag adaptive run --standalone --out-dir RUN_DIR \
  --executor-script examples/standalone/executor.py \
  --verifier-script examples/standalone/verifier.py
```

This works only when `python3` on the harness `PATH` resolves to an executable
under `/usr` or `/bin` (or a valid Python venv interpreter). `run.sh` uses explicit
`--executor-argv`/`--verifier-argv` with `/usr/bin/python3 -c` instead so it also
works on machines whose default `python3` is a mise or pyenv install outside
`/usr`. See `docs/worker-protocol.md` for the full contract.
