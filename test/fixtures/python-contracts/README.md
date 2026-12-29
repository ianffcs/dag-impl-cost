# Python-contract golden corpus — capture/check helper

This directory holds the executable, source-backed golden fixture corpus for the
Python→Clojure port. Every expected value was derived by invoking the Python
oracle **in-process** (no paid model calls, no network) and is re-derivable on
demand by `capture.py`.

## The helper

`capture.py` is the retained, re-runnable capture/check tool. It replaces
fixture-self-comparison with a source-backed check: it re-runs the oracle and
compares the result to the committed fixtures.

```sh
# Re-derive every family and compare to the committed fixtures (exit 1 on any mismatch).
mise exec -- python3 capture.py --check --oracle /path/to/oracle-checkout

# Regenerate the fixtures from the oracle (writes normalized values).
mise exec -- python3 capture.py --capture --oracle /path/to/oracle-checkout

# Print every case result, not just failures.
mise exec -- python3 capture.py --check --oracle /path/to/oracle-checkout --verbose

# Restrict to one family (e.g. cli_matrix).
mise exec -- python3 capture.py --check --oracle /path/to/oracle-checkout --family cli_matrix.json

# Point at a temp copy of the corpus (for negative checks).
mise exec -- python3 capture.py --check --oracle /path/to/oracle-checkout --fixtures-dir /tmp/corpus-copy
```

`--oracle` is the checkout holding the Python modules (`impl_dag.py`,
`run_store.py`, ...). It defaults to the repo root two levels up from this file;
pass it explicitly when the corpus lives outside the oracle checkout.
Extract one from this repository with `mkdir -p DIR && git archive 83cf45a | tar -x -C DIR`.

The `stage_prompts` family also needs pytest (it uses `MonkeyPatch` and the
oracle's test helpers). It is not a project dependency; install it once with
`mise exec -- python3 -m pip install pytest`.

The oracle is loaded in-process with `sys.path` and `cwd` pointed at the oracle
and `IMPL_DAG_PRICING`/`IMPL_DAG_LEDGER` cleared, so ambient developer config
cannot leak into the captured values.

## Families module registry

Each fixture family lives in its own module under `families/` (one module per
fixture, exporting a `FAMILY` registry entry plus private helpers). The driver
discovers modules via `pkgutil.iter_modules`, sorts by fixture name, and runs
capture/check over the resulting registry. To add a new family, create
`families/<name>.py` exporting `FAMILY = {"fixture": "<name>.json", "derive": ...,
"project": ...}` — no manual registration step is needed.

- `--family NAME` restricts capture/check to the named families (matched by
  fixture filename, e.g. `--family cli_matrix.json`).
- `--fixtures-dir PATH` points read/write at an alternative directory (used for
  negative checks against a temp copy).

## Fixtures

| Fixture | Source contract | Cases |
|---|---|---|
| `judgment_contract.json` | `laya_contract` consts + `parse_verdict` | 9 contract tables, 1 positive verdict, 4 negative verdicts |
| `dag_document_revisions.json` | `dag_document.validate_dag_document`, `dag_revisions._canonical`/`digest` | 1 positive DAG, 5 negative DAGs, canonical JSON, digest, key-order note |
| `cost_accounting.json` | `cost_accounting.priced_metric` | pricing sample, 3 priced-metric cases |
| `settings_feature_run.json` | `settings.config_rows`/`is_secret`, `feature_run.new_feature_id` + path builders | 39 config rows, masking policy, feature-id format, 3 path builders |
| `run_store.json` | `run_store.RunStore` | identity/reload, dedupe guard, partial write, replay |
| `bet_ledger.json` | `bet_ledger` | duplicate, verification, classification, prediction, confidence |
| `stage_runner.json` | `stage_runner` | token-usage transcripts, last_json, Qwen argv, invalid-JSON error |
| `isolated_executor.json` | `isolated_executor` | isolation truth table, venv resolution, artifact validation |
| `speculative_dag.json` | `speculative_dag.SpeculationResolver` | reject, promote guard, promote, double-promote |
| `artifact_gc.json` | `artifact_gc.ArtifactCollector.collect` | retention dry-run/apply, corrupt root, grace, invalid grace |
| `observability_events.json` | `observability.events` | deterministic ids, envelope, sanitize, append/dedupe, reconcile |
| `cli_contracts.json` | `impl_dag`/`adaptive_cli` argparse surface | help text, command sets, exit codes |
| `installer.json` | `scripts/install_skills.install` | dry-run with explicit isolated `--home` |
| `cli_matrix.json` | `impl_dag`/`adaptive_cli` full CLI matrix | 40 (per-command --help stdout, missing-arg errors, FeatureRunError contracts, worker mutual-exclusion) |
| `adaptive_dag.json` | `adaptive_dag.AdaptiveRunner` | 7 (success, repair, blocked, resume, retry, verifier-reject, legacy-accepted) |
| `model_catalog.json` | `model_catalog` + `impl_dag` catalog/deepinfra-candidates | 24 (model_score, shortlist, ModelCatalog, CLI, RouterFetch, require_models, model_stats) |
| `stage_prompts.json` | `stage_prompts` | 15 (planner, node plan/exec/direct, verifier, markers, cmd_run characterisation) |
| `report.json` | `cost_accounting.report_figures` | 18 (totals, prior, node_deviations, template keys, no-arithmetic) |
| `user_run.json` | `observability.user_run` | 14 (valid record, idempotency, distinct users, persistence, find/update/reconcile, outbox, retry, recovery, stale-cleanup) |
| `dag_scheduler.json` | `dag_scheduler.run_dag` + `impl_dag.cmd_run` | 10 (diamond, serial, max-parallel, failure propagation, resume, write-scope, stall, state+progress) |

## Normalization policy

Nondeterministic values are normalized by explicit, documented rules (see the
`capture.py` module docstring). The committed fixtures store the normalized
(sentinel) form, so they are byte-stable across runs and machines:

- the date of `new_feature_id` → `<DATE>`, and its pid-hex suffix → `<PID-HEX>`;
- wall-clock timestamps (`occurred_at`, `recorded_at`, `generated_at`,
  `started_at`, `finished_at`, `reclaimed_at`, `completed_at`) → `<TS>`;
- `duration_seconds` measurements → `<DURATION>`;
- fresh per-run attempt UUIDs → `<ATTEMPT-UUID>`;
- the per-run temporary directory path → `<TMP>`.

**Never normalized** (compared byte-exact): canonical JSON bytes, SHA-256
digests, contract-table ordering, error message text, and event identity fields
(`event_id`, `fact_key`, `sequence_number`).

## Verification

See `manifest.md` for the per-case status table and the recorded verification
evidence (positive check, reproducibility, tamper negative, negative contract
cases, installer isolated-home check).