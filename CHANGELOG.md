# Changelog

All notable changes to this project are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-28

Initial standalone-first public release.

### Added

- Explicit `--standalone` execution on `impl-dag adaptive run`: requires a
  generic executor and a generic verifier worker, skips model role election,
  model-catalog/model-facts reads, and decision-backend initialization, and
  treats routing model fields as reviewed identity labels only. Model-service
  options such as `--executor-swe`, `--verifier-router`, `--auto-split`,
  `--yolo`, `--ralph`, and judgment-command recovery are refused with explicit
  errors rather than silently falling back to a service.
- Offline `--standalone` validation and preflight on `impl-dag validate` and
  `impl-dag preflight`: retain DAG/routing structure, version, approval digest
  freshness, write-scope, artifact, dirty-worktree, revision-integrity, and
  execution-evidence checks while skipping Small Router catalog membership and
  live model inventory/pricing reads. Existing invocations without
  `--standalone` keep model-assisted role-election and Small Router behavior.
- Runnable no-model example in `examples/standalone/` with a small DAG,
  routing document with unavailable cost estimates, digest-bound review
  fixture, Python-standard-library executor and verifier workers, and a
  runner script that copies inputs into a temporary run directory.
- Public documentation set: standalone-first `README.md`, worker protocol
  contract (`docs/worker-protocol.md`), optional OMH integration (`docs/omh.md`),
  architecture (`docs/architecture.md`), release and history-audit guide
  (`docs/releasing.md`), `CONTRIBUTING.md`, and `SECURITY.md`.
- MIT license (`LICENSE`) and release verification task
  (`mise run verify-release`) that checks the portable archive from a fresh
  extraction directory.

### Changed

- Public documentation and quick start are organized around standalone DAG
  review and execution. OMH is documented as an optional HUD/session-binding
  integration, never a standalone runtime dependency.
- Observability (Kafka, Schema Registry, Postgres, and the observability
  application) is documented as optional developer infrastructure, separate
  from the standalone quick start and excluded from portable runtime assets.
- Portable skill archive packaging now carries the public README, license,
  focused public docs, subskills, and the standalone example alongside the
  launcher, JAR, skill files, pricing data, DAG HTML template, and installer.
- Org cost projection no longer discovers a private per-user default file;
  pass `--org-file` or set `IMPL_DAG_ORG_FILE` explicitly.

### Known limitations

- Isolated generic workers require Linux with working `bubblewrap` (`bwrap`)
  user/pid/network namespaces. There is no unisolated fallback; on macOS or
  hosts without namespace support the isolated worker path fails closed.
- The harness itself is Clojure/Java (Java 22+; Java 25 recommended). Python 3
  is needed for the `--executor-script` convenience wrapper and for the shipped
  example workers; arbitrary binaries can be passed with `--executor-argv`.
- Worker executables must resolve to a system binary under `/usr` or `/bin`
  (for example `/usr/bin/python3`) or to a valid Python virtualenv executable.
- Verifier `checks` evidence is self-reported by the verifier worker and is not
  re-executed by the harness; isolation and independent verdict validation do
  not prove that a worker's checks are honest or complete.
- Model-assisted lanes (role election, Qwen planning, Small Router verification,
  judgment/decision backends, SWE) still require their respective external
  services and credentials and are not covered by `--standalone` offline
  guarantees.
- Existing repository Git history contains internal planning, history notes,
  machine-local configuration, and historical author metadata. Current-file
  checks do not make that history safe to publish; follow
  `docs/releasing.md` and use a fresh public repository or an audited history
  rewrite before publication.
