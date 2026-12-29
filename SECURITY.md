# Security Policy

## Supported versions

This project is pre-1.0. Only the latest public release (or the current head
of the public release branch before 1.0) receives security fixes. Older tags
and snapshots are not maintained.

## Reporting a vulnerability

Do not report unpatched vulnerabilities in public issues, pull requests, or
public chat.

Report them privately through the security advisory feature of the public
repository hosting this project, or through a private contact channel listed
by the maintainers on that repository. Include:

- affected version or commit hash and how you obtained it;
- the component and mode (`--standalone` vs model-assisted, launcher/JAR vs
  native binary, OMH/skill, optional observability);
- a minimal reproduction and the observed vs expected behavior;
- impact assessment (for example sandbox escape, network access from a
  sandboxed worker, approval/digest bypass, cross-run state corruption, or
  credential disclosure);
- any suggested mitigation.

Maintainers will acknowledge and coordinate disclosure privately. Never send
real credentials in a report; use redacted placeholders. If you believe a
credential committed to this repository may be live, rotate it immediately.

## Security model and trust boundaries

### Sandboxed generic workers

Isolated executor and verifier workers run under `bubblewrap` (`bwrap`) with:

- user, PID, and network namespaces unshared (`--unshare-user --unshare-pid
  --unshare-net`); sandboxed workers have no network access;
- read-only `/usr` and read-only staged dependency artifacts at `/inputs`;
  only `/work`, `/out`, and a tmpfs `/tmp` are writable;
- `--die-with-parent`, a new session, environment cleared (`--clearenv`) with
  only minimal `PATH=/usr/bin:/bin`, `HOME=/nonexistent`, and `TMPDIR=/tmp`;
- process-group cleanup on completion, cancellation, or timeout, with
  verification that surviving children are gone.

Fail-closed rules:

- If `bwrap` is missing or cannot create namespaces, execution fails. There is
  no unisolated fallback for generic workers.
- The worker executable must resolve to a regular binary under `/usr` or
  `/bin` (after symlink resolution) or a valid Python virtualenv executable.
- Declared artifacts must be relative paths inside `/out`, must not traverse
  symlinks, must be regular files, and (where a pre-run snapshot applies) must
  not be unchanged files left over from a previous attempt. Mutating
  `/inputs` fails the attempt.

Limits of the sandbox:

- `/usr` is mounted read-only, so workers can read system binaries and
  libraries visible there; do not place secrets in world-readable paths
  under `/usr`.
- A verifier's reported `checks` (`command`, `exit_code`, `observed`) are
  self-reported evidence. The harness validates their shape and exit-code
  semantics, not by re-running the commands. Treat a compromised verifier as
  able to attest false evidence.
- `--executor-swe` and `--verifier-router` are model-assisted lanes outside
  the generic bwrap worker contract (SWE is non-isolated; router verification
  runs on the host to reach the network). They are refused by
  `--standalone` and must not be treated as sandboxed.

See `docs/worker-protocol.md` for the exact protocol and mount/env contract.

### Review, digest, and activation integrity

- Dispatch requires an active reviewed revision whose review has
  `"decision": "accept"` and a `"digest"` equal to the SHA-256 of the
  canonical DAG and routing documents (`impl-dag adaptive digest`).
- Activation uses compare-and-swap against the expected parent revision, and
  attempts/repairs are bounded by per-node and total attempt budgets.
- Editing `dag.json` or `routing.json` after approval makes the digest stale
  and is refused by validation, activation, and dispatch paths.
- The review digest binds only the DAG and routing JSON documents. Worker
  script files passed via `--executor-script` / `--verifier-script` (and code
  inside `--executor-argv` / `--verifier-argv`) are **not** part of that
  digest; changing worker code does not change `active_revision`. Pin and
  review worker scripts operationally (for example a read-only path outside
  worker-writable directories) if you rely on a specific verifier version.
- Review is an operator boundary, not a cryptographic defense against a
  hostile process in the same OS account. The digest is unkeyed: any process
  that can read `dag.json` and `routing.json` can recompute it, and a process
  running as the same user can also write `dag-review.json`, edit the runner,
  or alter its environment. What the digest guarantees is that an approval
  names an exact DAG/routing version and does not go stale silently. Protect
  approval evidence against a hostile agent only by keeping approvals and
  verifier code in a location or account that the agent cannot write (and
  run model-assisted agents with least privilege). A sandbox cannot make an
  intentionally destructive reviewed brief safe.

### Run state, permissions, and projections

- Adaptive state lives under `<out-dir>/.adaptive/` in owner-only directories
  with lock files and atomic/synced manifest writes. Do not share a writable
  `--out-dir` with untrusted users or put it in a world-writable directory.
- Attempt output paths are validated against symlinks and traversal before
  artifacts are accepted or projected into run documents.
- The local outbox and cost ledger belong to the same OS account that runs the
  harness. A process with write access to that account can rewrite them.
  `audit-checkpoint` / `audit-verify` only detect tampering when the
  checkpoint is stored outside that account (see `docs/security/audit-copy.md`
  in the source repository).

### Configuration, environment, and services

- `.env` and `.env.*` (except `.env.example` and `.env.observability.example`)
  are git-ignored. `.env` is loaded from the runtime home or
  `IMPL_DAG_ENV_FILE`; shell environment variables take precedence. Never
  commit `.env` or real tokens. `.env.example` contains documented defaults
  and placeholders only.
- Sandboxed generic workers do not inherit host environment variables because
  bwrap runs with `--clearenv`. Non-isolated model-assisted agent lanes pass
  host environment and only forward extra names listed in
  `IMPL_DAG_AGENT_ENV`; audit that setting before passing credential names.
- Agent route configuration (`IMPL_DAG_AGENT_CONFIG`) rejects inline
  credential values; use `credential_ref` values such as `env:MY_TOKEN`.
- `adaptive graph` binds a local loopback HTTP server whose URL carries a
  per-session secret in the `#session=` fragment. Treat that URL as private
  and restart the server if it leaks (reloading a tab keeps the old fragment).

## Out of scope

- Model output quality, model hallucination, or economic savings from model
  routing (deterministic checks and review digests are authoritative).
- Bugs in third-party services or runtimes themselves (bubblewrap, Linux
  kernel, JVM, Qwen, Small Router, OMH, Kafka, Postgres), though reports of
  unsafe integration by this project are welcome.
