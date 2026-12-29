# Golden Fixture Corpus Manifest

Feature: `feat-20261114-obs-11-completion-capture-the-a8c5c` — OBS-11, node `obs11c-docs-reconcile`.

This corpus is **reproducible**: every expected value is re-derivable from the
Python oracle by `capture.py` (see `README.md`). The committed fixtures store
normalized values, so `capture.py --check` passes deterministically.

## Capture method

- Oracle: commit `83cf45a` of this repository; extract it with
  `mkdir -p DIR && git archive 83cf45a | tar -x -C DIR`. (First captured
  2026-11-14 from that commit plus the OBS-09 verified baseline patch.)
- Method: in-process invocation of the Python oracle functions with
  `sys.path`/`cwd` pointed at the oracle and the ambient env vars the oracle
  reads for contract values cleared. No paid model calls, no network.
- Helper: `capture.py` (`--capture` regenerates, `--check` re-derives and
  compares). This replaces fixture-self-comparison with a source-backed check.

### Environment sanitization (hermeticity)

The helper's `Oracle` context pops every env var the oracle source reads that
can change a captured contract value, so the fixtures are hermetic across
machines regardless of the developer's ambient shell:

- `IMPL_DAG_PRICING`, `IMPL_DAG_LEDGER` (pricing/ledger paths);
- `IMPL_DAG_ENV_FILE` (`settings.py:76`);
- `MAX_WALL_TIME`, `MAX_TOOL_CALLS`, `QWEN_EXTRA_ARGS` (`stage_runner.py:32-34`).

Without this, e.g. a shell with `MAX_WALL_TIME=20m` set makes `--check` fail on
`stage_runner.json` because the oracle derives `20m` instead of its documented
`10m` default. Popping these forces the documented defaults; the committed
fixtures store those defaults.

## Corpus and per-case status

Every family below is **captured** (its cases are re-derived and compared by
`capture.py --check`). "Cases" is the number of comparison cases the helper
re-derives.

| Fixture file | Source contract | Cases | Status |
|---|---|---|---|
| `judgment_contract.json` | `laya_contract` consts + `parse_verdict` | 2 (9 tables, 5 verdicts) | captured |
| `dag_document_revisions.json` | `dag_document.validate_dag_document`, `dag_revisions._canonical`/`digest` | 6 (1 positive, 5 negative DAGs, canonical, digest) | captured |
| `cost_accounting.json` | `cost_accounting.priced_metric` | 2 (pricing sample, 3 priced-metric cases) | captured |
| `settings_feature_run.json` | `settings.config_rows`/`is_secret`, `feature_run.new_feature_id` + path builders | 3 (39 config rows, feature-id format, 3 path builders) | captured |
| `run_store.json` | `run_store.RunStore` | 4 (identity/reload, dedupe guard, partial write, replay) | captured |
| `bet_ledger.json` | `bet_ledger` | 14 (duplicate, 3 verification, 5 classification, 3 prediction, confidence) | captured |
| `stage_runner.json` | `stage_runner` | 9 (4 token-usage transcripts, 2 last_json, 1 invalid-JSON error, 2 Qwen argv) | captured |
| `isolated_executor.json` | `isolated_executor` | 7 (isolation truth table, venv resolution, 3 artifact validation, 2 constructor guards) | captured |
| `speculative_dag.json` | `speculative_dag.SpeculationResolver` | 6 (reject, reject record, promote guard, promote, accepted set, double-promote) | captured |
| `artifact_gc.json` | `artifact_gc.ArtifactCollector.collect` | 5 (retention dry-run, retention apply, corrupt root, grace, invalid grace) | captured |
| `observability_events.json` | `observability.events` | 7 (deterministic ids, envelope keys, envelope identity, sanitize, append/dedupe, conflicting fact, reconcile) | captured |
| `cli_contracts.json` | `impl_dag`/`adaptive_cli` argparse surface | 5 (impl_dag help + no-command, adaptive help + no-action, FeatureRunError exit-2) | captured |
| `installer.json` | `scripts/install_skills.install` | 1 (dry-run with explicit isolated `--home`) | captured |
| `cli_matrix.json` | `impl_dag`/`adaptive_cli` full CLI matrix | 40 (per-command --help stdout, missing-arg errors, FeatureRunError contracts, worker mutual-exclusion) | captured |
| `adaptive_dag.json` | `adaptive_dag.AdaptiveRunner` | 7 (success, repair, blocked, resume, retry, verifier-reject, legacy-accepted) | captured |
| `model_catalog.json` | `model_catalog` + `impl_dag` catalog/deepinfra-candidates | 24 (model_score, shortlist, ModelCatalog, CLI, RouterFetch, require_models, model_stats) | captured |
| `stage_prompts.json` | `stage_prompts` | 15 (planner, node plan/exec/direct, verifier, markers, cmd_run characterisation) | captured |
| `report.json` | `cost_accounting.report_figures` | 18 (totals, prior, node_deviations, template keys, no-arithmetic) | captured |
| `user_run.json` | `observability.user_run` | 14 (valid record, idempotency, distinct users, persistence, find/update/reconcile, outbox, retry, recovery, stale-cleanup) | captured |
| `dag_scheduler.json` | `dag_scheduler.run_dag` + `impl_dag.cmd_run` | 10 (diamond, serial, max-parallel, failure propagation, resume, write-scope, stall, state+progress) | captured |

## Normalization policy

Nondeterministic values are normalized by explicit, documented rules; the
committed fixtures store the normalized (sentinel) form.

- **Normalized:** the date (`<DATE>`) and pid-hex suffix (`<PID-HEX>`) of `new_feature_id`; wall-clock
  timestamps (`<TS>`); `duration_seconds` measurements (`<DURATION>`); fresh
  per-run attempt UUIDs (`<ATTEMPT-UUID>`); the per-run temp directory path (`<TMP>`).
- **Branding normalization:** the judgment-model concept was renamed from the
  oracle's "laya" branding to "judgment" (full breaking rename; the Python
  oracle is retired and keeps the old names). `families/_shared.rename_branding`
  maps oracle-derived text word-boundary-safe in the `cli_matrix`,
  `cli_contracts`, and `stage_prompts` projections, so `--check` still compares
  against the renamed committed fixtures. The `laya_contract` family is now
  `judgment_contract` (fixture `judgment_contract.json`); its derive still loads
  the oracle's `laya_contract` module.
- **Never normalized (compared byte-exact):** canonical JSON bytes, SHA-256
  digests, contract-table ordering, error message text, and event identity
  fields (`event_id`, `fact_key`, `sequence_number`).

### Per-family normalization notes

- `cli_matrix`: help text and error text are compared byte-exact (never
  normalized). Only temp paths in captured output are normalized to `<TMP>`.
- `adaptive_dag`: attempt UUIDs, timestamps, durations, and temp paths are
  normalized. Error text (`failure_key` is a sha256) is preserved byte-exact.
- `model_catalog`: temp paths normalized to `<TMP>`. Model ids, scores, CLI
  stdout, and error text are byte-exact.
- `stage_prompts`: prompt text is compared byte-exact (never normalized). Temp
  paths are normalized to `<TMP>`.
- `report`: timestamps and temp paths normalized. All numbers (minutes, USD,
  deltas, percents) are compared byte-exact.
- `user_run`: UUIDs, timestamps, and temp paths normalized. Error message text
  from `UserRunError` is preserved byte-exact.
- `dag_scheduler`: temp paths normalized to `<TMP>`. State transitions and error
  text are byte-exact.

## Reproducibility proof

- `capture.py --check` was run twice against the oracle; both runs report
  `all 20 families match the oracle` (identical output).
- Two consecutive `--capture` runs produced an identical corpus digest:
  (verified by the OBS-11 completion DAG — see individual node done-docs for
  per-family sha256 evidence).
- The `dag_document_revisions.json` digest
  `af3b85bde0ec3866ff6370fc14cd87ee31eaccbf83c3abad715e2b26807f41fc` matches the
  value recorded by the prior corpus, confirming cross-run stability.

## Negative checks (executed)

Each of the 7 new families was verified with a tampered-fixture negative check:
a single value in a temp copy was mutated and `capture.py --check --fixtures-dir <tmp> --family <fixture>` exited non-zero naming that family. See the per-node
done-documentation for exact results.

1. **cli_matrix** — corrupted value → exit 1 naming `cli_matrix`.
2. **adaptive_dag** — mutated `first_attempt_input_tokens` → exit 1 naming `isolated_retry`.
3. **model_catalog** — mutated value → exit 1 naming `model_catalog.json`.
4. **stage_prompts** — mutated value → exit 1 naming `stage_prompts`.
5. **report** — corrupted value → exit 1 (exact path reported).
6. **user_run** — mutated value → exit 1 naming `user_run.json`.
7. **dag_scheduler** — mutated fixture → exit 1 naming `dag_scheduler.json`.

## Families module registry

Every family is registered through `families/<name>.py` exporting a `FAMILY`
dictionary with keys `fixture`, `derive`, and `project`. The registry is
auto-discovered by `capture.py` via `pkgutil.iter_modules`. No manual
registration step is needed when adding a new family module.

- `--family NAME` restricts capture/check to the named families (matched by
  fixture filename, e.g. `--family cli_matrix.json`).
- `--fixtures-dir PATH` points read/write at an alternative directory (used for
  negative checks against a temp copy).