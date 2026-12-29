# Architecture behavior baseline (Stage 0)

Golden, versioned fixtures capturing the observable behavior of the
configuration and DAG surfaces **before** the configuration/I/O architecture
refactor. Regenerated and compared by `impl-dag.architecture-boundary-test`.

## Files

- `env.edn` — `.env` grammar parsing (`settings/parse-env`) with exact error
  texts, `settings/load-env` results (shell-over-file precedence, missing
  file), and source attribution/masking.
- `config-cli.edn` — the `config` command's text and `--json` output
  (byte-exact) and exit code for a fixed env + fake filesystem.
- `dag.edn` — `document/validate-dag-document` normalized results (exact JSON
  shapes, node ordering) and exact error texts; `document/load-dag` success,
  missing-file, and `IMPL_DAG_MAX_NODES` cases.
- `routing.edn` — `judgment/parse-routing` and `validate/load-routing` success
  values (`{:raw .. :models ..}`), standalone mode proving `fetch` is never
  called, and exact wrapped/unwrapped error texts; `validate/require-models`
  missing/fetch-failure errors.
- `revisions.edn` — `revisions/split-dag` results (entry/exit gate retention,
  node ordering) and error texts; `build-bundle` success and review errors;
  `authorize-yolo` shape.
- `digests.edn` — `revisions/digest`, `node-content-digest(s)`, and
  `sha256-hex` for fixed content.

## Determinism policy

All inputs are fully fixed: fake-filesystem paths such as `/baseline-out`,
no temporary directories, UUIDs, timestamps, or process ids. No output
normalization is applied; every fixture is byte-stable by construction.

## Regenerating

```sh
# rewrite the fixtures from current behavior (review the diff carefully)
ARCH_BASELINE_CAPTURE=1 clojure -M:dev -m cognitect.test-runner \
  -n impl-dag.architecture-boundary-test
```

Normal runs byte-compare against the checked-in files; any drift fails the
test and must be explained as intentional or fixed. After each migration
stage, re-run the characterization and require no unexplained diff.
