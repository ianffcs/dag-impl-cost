# Releasing and history audit

This guide covers building and verifying the local portable artifacts, auditing
file contents and Git history, and publishing to a fresh public repository.
Preparing and verifying artifacts never creates a remote repository, pushes a
branch or tag, or publishes a release; those steps require explicit owner
action.

Companion documents: [architecture](architecture.md),
[worker protocol](worker-protocol.md), [OMH integration](omh.md),
[contributing](../CONTRIBUTING.md), and [changelog](../CHANGELOG.md).

## 1. Prerequisites and clean tree

Release builds and the real isolated smoke test run on Linux and need:

- Java 22 or newer (Java 25 is pinned in `mise.toml`) and Clojure CLI;
- `mise` (optional for direct commands, required for `mise run ...` tasks);
- Python 3 (the shipped example workers and `--executor-script` wrapper use it);
- Babashka (`bb`) for judgment-cascade adapter tests in the full harness suite;
- `bubblewrap` (`bwrap`) with user/PID/network namespace creation allowed;
- POSIX shell, `tar`, `grep`, `awk`, and `sha256sum` or `shasum` on `PATH`;
- `git` for tree and history inspection (Docker Compose only for the optional
  observability suites).

Start from a clean checkout at the commit you intend to release. Check status
before and after verification so you can tell deliverables from test byproducts:

```sh
git status --short
git diff --stat
```

Do not delete pre-existing untracked operator files such as `OUT_DIR/` or
`bet-ledger.jsonl.lock` during cleanup. Remove only verification artifacts your
own run generated (under `target/`).

## 2. Build, test, and lint

Run the offline harness checks first, then the broader unit suite. Keep
observability suites separate because they are optional developer
infrastructure:

```sh
# Standalone lanes (execution, offline validation, example, packaging)
mise run test-standalone

# Full harness unit suite and static lint
mise run test-cli
mise run lint

# Direct equivalents without mise
clojure -M:dev -m cognitect.test-runner -d test/impl_dag
clojure -M:lint
```

Optional observability verification (the unit suite is offline; integration
requires Docker and pulls Kafka/Postgres images):

```sh
mise run test-observability # offline unit suite
mise run infra-up
mise run test-integration
mise run infra-down
```

## 3. Package and checksums

Build the uberjar and portable archive (the package task depends on `build-jar`):

```sh
mise run build-jar
mise run package-skill
```

Output: `target/impl-dag-opt-cost-portable.tar.gz`. GNU tar builds are sorted
and use normalized ownership and `SOURCE_DATE_EPOCH` (default `0`) for
reproducible metadata. Other tar implementations still normalize ownership;
use GNU tar when byte-for-byte reproducible archives are required. A native
archive for the
current host can also be built with `mise run package-skill-native` when GraalVM
and native trace capabilities are available; it is optional and never a
prerequisite for the portable JAR archive.

Run the release verification gate:

```sh
mise run verify-release
# or, against an already built archive:
sh scripts/verify-release.sh target/impl-dag-opt-cost-portable.tar.gz
```

`verify-release` (`scripts/verify-release.sh`) checks and proves:

1. Archive members are regular files/directories under `impl-dag-opt-cost/`
   with normalized `0/0` ownership — no symlinks, special files, absolute/`..`
   paths, `.env`, `OUT_DIR`,
   `bet-ledger*`, `.ai-factory`, `.claude`, `.git*`, bytecode caches, virtualenvs,
   or internal `docs/{history,plans,baseline,migration,security,architecture}`
   directories.
2. Required public files exist: `README.md`, `LICENSE`, `SKILL.md`,
   `WORKFLOW.md`, `pricing.json`, `dag-template.html`, `.env.example`,
   executable `bin/impl-dag` and `install.sh`, `lib/impl-dag.jar`,
   `lib/capabilities.sh`, `lib/impl-dag.capabilities`, `docs/worker-protocol.md`,
   `docs/omh.md`, `docs/architecture.md`, `docs/releasing.md`,
   `CONTRIBUTING.md`, `SECURITY.md`, `CHANGELOG.md`, all four linked subskills,
   and `examples/standalone/` including its README and runner script.
3. After every smoke check passes, it writes
   `target/impl-dag-opt-cost-portable.tar.gz.sha256` next to the archive and
   verifies it with `sha256sum -c` where available. Record that SHA-256 in the
   release notes or attach both files when publishing.
4. It extracts into a fresh temporary directory and runs, with `env -i`, a fresh
   `HOME`/`XDG_STATE_HOME`/`TMPDIR`, an empty `IMPL_DAG_ENV_FILE`,
   `IMPL_DAG_LAUNCHER=jar`, and `SMALL_ROUTER_URL=http://127.0.0.1:1` as an
   unreachable router tripwire:
   - `bin/impl-dag --help`;
   - `bin/impl-dag validate --standalone --profile cost ...` on a temporary
     copy of the example JSON inputs;
   - the example runner script from the extracted bundle, verifying its source
     directory checksums did not change.

## 4. Inspect artifact contents yourself

Automated checks are a floor, not a substitute for reading the member list:

```sh
archive=target/impl-dag-opt-cost-portable.tar.gz
tar -tzf "$archive" | sort
(cd target && sha256sum -c "$(basename "$archive").sha256")
```

Confirm by eye:

- Only public harness assets are present: launcher, native helper scripts,
  uberjar, skill workflow docs, pricing data, DAG HTML template,
  `.env.example`, installer, top-level public docs, the four focused docs in
  `docs/`, `examples/standalone/`, and the four `subskills/*/SKILL.md` guides
  linked from `SKILL.md` and `WORKFLOW.md`.
- No `.env`, `.env.local`, `.env.observability`, `.adaptive/`, `.observability/`,
  `manifest.json` from a real run, `bet-ledger*`, `OUT_DIR/`, `target/` build
  caches inside the archive, `.git/`, `.ai-factory/`, `.claude/`, `.codex/`,
  `.mcp.json`, `mise.local.toml`, `todo.org`, `CONTEXT.md`, `CLAUDE.md`, or
  internal planning/history directories.

For a **source repository release** (as opposed to the binary skill bundle),
remember that `git archive` exports tracked files, including internal files
that are currently tracked in this repository (`CONTEXT.md`, `todo.org`,
`.codex/config.toml`, `docs/plans/`, `docs/history/`, `docs/migration/`,
`docs/baseline/`). Do not run a blind `git archive` of the internal branch into
a public repo. Use the `scripts/export-public.sh` allowlist in section 6, Option A.

## 5. Secret and personal-data audit (current files)

Audit the exact tree that will be published, with caches and local run output
excluded. Adapt patterns and investigate every hit — some matches are
intentional placeholders (for example `judgment.example.internal` and
`~/.ssh/id_judgment` in `.env.example`), but confirm each one is a placeholder
and not a real value:

```sh
# Private keys, common token formats, and credentials in URLs
grep -RInE --exclude-dir=.git --exclude-dir=target --exclude-dir=.venv \
  --exclude-dir=OUT_DIR --exclude='bet-ledger.jsonl*' \
  -e 'BEGIN [A-Z ]*PRIVATE KEY' -e 'gh[pousr]_[A-Za-z0-9_]{20,}' \
  -e 'sk-[A-Za-z0-9]{20,}' -e 'AKIA[0-9A-Z]{16}' \
  -e 'xox[baprs]-[A-Za-z0-9-]+' -e '[A-Za-z][A-Za-z0-9+.-]*://[^/@: ]+:[^/@ ]+@' \
  .

# Personal absolute paths, user homes, and SSH hosts/identities
grep -RInE --exclude-dir=.git --exclude-dir=target --exclude-dir=.venv \
  --exclude-dir=OUT_DIR --exclude='bet-ledger.jsonl*' \
  -e '/home/[A-Za-z0-9._-]+/' -e '/Users/[A-Za-z0-9._-]+/' \
  -e 'ssh://|ssh -' . docs/ README.md SKILL.md WORKFLOW.md .env.example
```

Also review:

- `git remote -v` (the internal checkout points at a private remote; never
  copy private remote URLs into public release notes, scripts, or configs);
- `.env.example` and `.env.observability.example`: every value must be a safe
  default or obvious placeholder. `.env` itself must never be tracked
  (`git ls-files .env` must print nothing);
- tracked file list (`git ls-files`) and untracked files (`git status --short
  --ignored`) so local config like `mise.local.toml` or `.claude/settings.local.json`
  is not swept into a release commit.

## 6. Git history audit — current history is not safe to publish as-is

**Passing current-file checks does not make existing Git history safe.**

The internal repository's history contains hundreds of commits with internal
task/organization notes, personal author names and email addresses, internal
planning paths (`docs/plans/`, `docs/history/`, `todo.org`, `CONTEXT.md`),
machine-local configuration, and potentially secrets that were added and later
removed. Deleting a file in `HEAD` leaves it in every earlier tree and blob.
Pushing existing branches or tags to a public host exposes all of it.

Choose one of two publication strategies:

### Option A — Fresh public repository with no prior history (recommended)

Build a brand-new Git repository from an explicit allowlist of public paths.
Never copy the internal `.git` directory.

1. Use the reviewed, executable allowlist; never copy the internal `.git`
   directory or clone-and-delete history in place:

   ```sh
   export_dir=$(mktemp -d /tmp/dag-impl-cost-public.XXXXXX)
   scripts/export-public.sh "$export_dir"
   ```

   `scripts/export-public.sh` refuses a nonempty destination and copies the
   runtime, tests, optional observability development files, public docs,
   examples, subskills, and sanitized generic MCP configuration. It excludes
   internal planning/history, local state, secrets, caches, build outputs, and
   personal task files. Review the script itself whenever the tree changes.
2. Inspect the exported file list and run the file/secret audit inside
   `$export_dir`. Confirm `test ! -e "$export_dir/.git"`; do not treat the
   allowlist as a substitute for reviewing copied fixtures and scripts.
3. Initialize a fresh local worktree without committing, then prove the actual
   export. Some existing validation tests require a Git worktree:

   ```sh
   cd "$export_dir"
   git init -b main
   mise run test-cli
   mise run lint
   mise run verify-release
   ```

   Babashka is required by the full harness suite. Keep optional integration
   tests separate and report whether they ran.
4. Only after those checks pass, commit with the public-facing author identity
   you intend to publish
   (check `git config user.name` and `user.email`), then inspect:

   ```sh
   git log --stat
   git remote -v        # must be empty until you add the public URL deliberately
   git tag -l           # must be empty before the release tag
   ```

5. Add the fresh public remote URL explicitly and push only when the owner has
   authorized publication.

### Option B — Full history rewrite with allowlist and secret scrubbing

Choose this only if preserving history is a hard requirement and you have time
for a thorough audit.

1. Work on a disposable mirror clone on a separate machine or directory, never
   on your only checkout.
2. Use `git filter-repo` (install and verify it explicitly; it is not part of
   Git) with a strict **path allowlist** for public files plus `--replace-text`
   rules for known secrets, personal emails, and private hostnames. Rewrite
   tags or drop all tags (`git tag -l` review; prefer dropping old tags).
3. Inspect commit messages, author/committer names and emails, and tree
   contents across **every** rewritten commit (`git log --all --stat`,
   `git grep` across historical blobs for secret patterns), not just `HEAD`.
4. Run `git gc --prune=now` and `git fsck --full --unreachable` to confirm no
   unreferenced private blobs remain before pushing.
5. Rotate every credential that was ever committed to the internal history.
   Rewriting history does **not** make a previously exposed credential safe.
6. Push to a newly created, still-empty public repository. Never force-push
   rewritten history over a repository other people have already cloned
   without coordinating with them.

## 7. Publication checklist

Complete every box on the exact source export and archive you intend to ship:

- [ ] `LICENSE` (MIT, neutral `dag-impl-cost contributors` copyright),
      `README.md`, `CONTRIBUTING.md`, `SECURITY.md`, and `CHANGELOG.md` are
      present and mutually consistent.
- [ ] No personal/company owner names, personal absolute paths, internal hosts,
      or local readiness notes appear in public docs or examples.
- [ ] All relative Markdown links in public docs resolve both in the source
      export and (for bundled docs) inside the extracted archive. Files in
      `docs/` bundled in the archive link only to bundled files; source-only
      docs such as `docs/observability.md` are referenced by plain path.
- [ ] `.env` and `.env.*` (other than the two `.example` files) are untracked
      and absent from archives; `.gitignore` covers `.env*`, `OUT_DIR/`,
      `bet-ledger.jsonl*`, `.adaptive/`, and build directories as intended.
- [ ] `mise run test-cli`, `mise run lint`, and `mise run verify-release` pass
      on the release tree; observability suites are either run and green or
      explicitly reported as unrun in the release notes.
- [ ] Archive contents inspected by hand and SHA-256 checksum file verified.
- [ ] Fresh public repository (or fully audited rewritten history): `git log`
      contains no private history, author metadata is intentional, `git remote
      -v` has no internal remotes, and `git tag -l` lists only intended tags.
- [ ] Owner explicitly authorizes remote creation, push, tag creation/push, and
      any GitHub release. None of these are performed by build/test scripts or
      coding agents.
- [ ] After an authorized push, clone the public repository fresh into an
      empty directory (and download the release archive fresh) and re-run
      `--help`, `validate --standalone`, and the extracted standalone example.
      Confirm the resulting SHA-256 matches the published checksum.
