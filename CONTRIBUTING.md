# Contributing to dag-impl-cost

Thanks for contributing. This project is a Clojure harness (`impl-dag`) for
reviewing, activating, executing, and independently verifying adaptive DAGs.
Its primary public workflow is standalone execution with local, bubblewrap-isolated
generic workers and no model service calls.

## Ground rules

- Keep `--standalone` genuinely offline with respect to model services: never
  call Small Router, judgment/decision backends, Qwen, or planner adapters from
  a standalone path.
- Standalone mode is explicit opt-in. Do not silently change model-assisted
  defaults, role election, or catalog-membership validation for existing
  invocations.
- Fail closed. Missing bubblewrap isolation, a stale or missing review digest,
  malformed worker JSON, a mutated `/inputs` tree, a missing verifier `verdict`
  artifact, or a rejected verdict must fail the run rather than fall back to an
  unisolated or unverified execution.
- Missing evidence is reported as unavailable (for example
  `cost_estimate.status: "unavailable"` with `usd: null` and a `reason`), never
  zero-filled or invented.
- Keep documentation and code honest: do not claim unmeasured cost savings,
  unverified model-quality improvements, or unrun tests.

## Development environment

- Java 22 or newer (Java 25 is the version pinned in `mise.toml` and used for
  release builds) and Clojure CLI.
- `bubblewrap` (`bwrap`) on Linux for isolated worker tests and the example.
  Namespace creation must be permitted by the host kernel/security settings.
- Python 3 for the example workers and for tests that exercise
  `--executor-script`. Python is not a harness runtime dependency.
- Babashka (`bb`) for the judgment-cascade adapter tests in the full harness
  suite. It is not needed for the standalone example or portable runtime.
- Optional: [`mise`](https://mise.jdx.dev/) to run the project tasks below.
  Every `mise` task listed here also shows its underlying command or can be
  run through `clojure` directly.

## Build, test, and lint

```sh
# Harness unit suite (all namespaces under test/impl_dag)
mise run test-cli
# Equivalent without mise:
clojure -M:dev -m cognitect.test-runner -d test/impl_dag

# One focused namespace
clojure -M:dev -m cognitect.test-runner -n impl-dag.standalone-example-test

# Static lint (errors fail; warnings are reported)
mise run lint

# Build the portable uberjar into target/impl-dag.jar
mise run build-jar
# Equivalent: clojure -X:build uber

# Standalone-only unit/integration tests (no external services)
mise run test-standalone

# Build and verify the portable archive, including the extracted standalone example
mise run package-skill
mise run verify-release
# (mise run verify-release runs test-standalone, package-skill, and scripts/verify-release.sh)
```

Observability unit tests are separate and run offline. The optional integration
suite needs Kafka, Schema Registry, and Postgres via Docker Compose (settings in
`.env.observability.example`):

```sh
mise run test-observability # offline unit suite; no Docker needed
mise run infra-up
mise run test-integration   # requires mise run infra-up
mise run infra-down
```

If you cannot run an optional integration suite, say so in the change
description instead of implying it passed.

## Dependency lock

Maven artifacts resolved by the build and test aliases are pinned by SHA-256 in
`deps-lock.edn`, and `build.clj` enforces the lock during `uber`. After an
intentional dependency change in `deps.edn`, refresh and verify the lock:

```sh
clojure -M:build -m scripts.deps-lock write
clojure -M:build -m scripts.deps-lock check
```

Commit `deps.edn` and `deps-lock.edn` together.

## Code conventions

- Namespaces live under `src/impl_dag/` as `impl-dag.*`. Some local namespaces
  still carry historical docstring references to an earlier Python
  implementation; update stale docstrings/comments when you touch the code,
  without broad cosmetic namespace renames.
- Use closeable map-like components and explicit constructors for lifecycle
  (`impl-dag.system/config->system`, with `make-system` as a compatibility
  delegate). Do not add a lifecycle framework or global service locator.
  The result is a `java.io.Closeable` (`with-open` works); its close action is
  guarded to run once and is shared by `assoc`/`dissoc` copies. Respect
  closeable ownership: closing a system releases only internally created
  resources (such as an internally opened decision-memory store). Never close
  an injected `:fs`, `:decision-memory-store`, provider, or other caller-owned
  adapter merely because it implements `AutoCloseable`, and never call
  `close-store` on an injected store. Clean up internally owned resources on
  constructor failure too.
- Pass `system` as the first argument to side-effecting public operations and
  use the injected seams (`:fs`, `:clock`, `:env`, `:fetch`, `:process`, etc.)
  rather than reading ambient global state (`System/getenv`, `slurp`, `spit`)
  directly, so tests can inject fakes and count calls. Pass the whole `system`
  to system-first functions — never a raw `fs` handle into a `[system ...]`
  parameter (for example `feature/write-json` or `node-audit/*` functions).
- Keep pure parsers and DAG transforms free of system and IO. Config-file
  parsing lives in `impl-dag.config`: `parse-env` (`.env` shell grammar) and
  `parse-properties` (`.properties` via `java.util.Properties`) are pure
  `(text label)` functions with separate quoting rules — do not mix them.
  Format is chosen by explicit `:format` or the `.properties` suffix.
  System-first `load-config` owns file reading and shell-over-file precedence.
  Similarly, `document/parse-dag` and `validate-dag-document` (and revision
  `digest`/`build-bundle`/`split-dag`) are pure over values; system-first
  wrappers such as `document/load-dag` and `revisions/activate!` do the IO and
  delegate the pure parse/transform step.
- Keep JSON boundary maps string-keyed; convert to keywords only at internal
  boundaries where that is the local convention.
- Contract versions are checked through `impl-dag.contract-versions`; routing
  and verdict shapes go through `impl-dag.judgment`.
- Tests use `clojure.test` under `test/impl_dag/`. Prefer injected fakes over
  real network or model calls. Add regression tests for every bug fix and
  prove that standalone tests fail if any model-service adapter is invoked.

## Worker and verifier contract changes

The generic worker protocol is a public interface. Any change to the stdin
request, stdout response, artifact validation, sandbox mounts/environment,
timeout handling, or verdict schema must update
`docs/worker-protocol.md`, the runnable example in `examples/standalone/`, and
the corresponding contract tests in the same change. Never weaken artifact
path/symlink checks or the executor/verifier separation rules for convenience.

## Documentation and public hygiene

- Public docs must not contain personal absolute home-directory paths,
  private hosts or SSH aliases, tokens/credentials, local machine readiness
  notes, historical cost reports, or internal task/run claims.
- Keep OMH, Small Router, SWE, judgment services, and Kafka/Postgres explicitly
  labeled as optional integrations, not standalone prerequisites.
- Check that relative Markdown links resolve before submitting.

## Submitting a change

1. Keep the change focused and explain the behavior or contract affected.
2. Run `mise run test-cli` and `mise run lint`. For release, packaging, or
   worker-protocol changes, also run `mise run build-jar`, `mise run
   package-skill`, and `mise run verify-release`.
3. Note in your report which suites ran and which optional suites (if any)
   were not run.
4. Do not commit local run output (`OUT_DIR/`, `*.adaptive` state, `target/`),
   `.env`, ledgers (`bet-ledger.jsonl*`), or machine-local config.

For security vulnerabilities, do not open a public issue first; follow
`SECURITY.md`.
