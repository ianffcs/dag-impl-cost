#!/bin/sh
# Verify the portable release archive without touching the checkout or calling
# external model/observability services:
#   1. Check archive member paths/types and release hygiene (no .env, run output,
#      private planning/history, or bytecode caches).
#   2. Check required public files are present, write and verify SHA-256 sums.
#   3. Extract into a fresh temporary directory and run --help, standalone
#      offline validation, and the standalone example runner from the extracted
#      bundle with an isolated HOME and no inherited service configuration.
set -eu

root=$(CDPATH= cd -P -- "$(dirname -- "$0")/.." && pwd)

fail() {
    printf '%s\n' "verify-release: ERROR: $*" >&2
    exit 1
}

usage() {
    printf '%s\n' 'Usage: verify-release.sh [path-to-portable-tar.gz]' >&2
}

case "${1:-}" in
    -h|--help)
        usage
        exit 0
        ;;
esac
if [ "$#" -gt 1 ]; then
    usage
    exit 2
fi

archive=${1:-$root/target/impl-dag-opt-cost-portable.tar.gz}
[ -f "$archive" ] || fail "archive not found: $archive"
archive_dir=$(CDPATH= cd -P -- "$(dirname -- "$archive")" && pwd)
archive="$archive_dir/$(basename -- "$archive")"

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{print $1}'
    else
        fail 'neither sha256sum nor shasum is available to compute checksums'
    fi
}

tmp=$(mktemp -d "${TMPDIR:-/tmp}/impl-dag-verify-release.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

tar -tzf "$archive" > "$tmp/members.txt" 2>"$tmp/tar-list.err" ||
    fail "cannot read archive: $(cat "$tmp/tar-list.err")"

while IFS= read -r entry; do
    [ -n "$entry" ] || continue
    case "$entry" in
        /*|../*|*/../*|*/..) fail "unsafe archive member path: $entry" ;;
        impl-dag-opt-cost|impl-dag-opt-cost/*) ;;
        *) fail "unexpected top-level archive member: $entry" ;;
    esac
done < "$tmp/members.txt"

if tar -tvzf "$archive" 2>/dev/null | awk '$1 !~ /^[-d]/ { bad = 1 } END { exit !bad }'; then
    fail 'archive contains links or special files (regular files and directories only)'
fi
if tar -tvzf "$archive" 2>/dev/null | awk '$2 != "0/0" { bad = 1 } END { exit !bad }'; then
    fail 'archive contains non-normalized owner/group metadata'
fi

if grep -E '(^|/)\.env$|OUT_DIR|bet-ledger|\.ai-factory|\.claude|(^|/)\.git|__pycache__|\.pyc$|\.venv|\.cpcache|\.lsp|\.clj-kondo' "$tmp/members.txt" > "$tmp/forbidden.txt"; then
    cat "$tmp/forbidden.txt" >&2
    fail 'archive contains forbidden local state, environment, or run output entries'
fi
if grep -E '^impl-dag-opt-cost/docs/(history|plans|baseline|migration|security|architecture)(/|$)' "$tmp/members.txt" > "$tmp/forbidden-docs.txt"; then
    cat "$tmp/forbidden-docs.txt" >&2
    fail 'archive contains internal planning/history documentation directories'
fi

mkdir -p "$tmp/extract"
tar -xzf "$archive" -C "$tmp/extract" 2>"$tmp/tar-extract.err" ||
    fail "cannot extract archive: $(cat "$tmp/tar-extract.err")"
bundle="$tmp/extract/impl-dag-opt-cost"
[ -d "$bundle" ] || fail "extracted archive is missing impl-dag-opt-cost/ root"

required_files="
README.md
LICENSE
CONTRIBUTING.md
SECURITY.md
CHANGELOG.md
SKILL.md
WORKFLOW.md
pricing.json
dag-template.html
.env.example
bin/impl-dag
install.sh
lib/impl-dag.jar
lib/capabilities.sh
lib/impl-dag.capabilities
docs/worker-protocol.md
docs/omh.md
docs/architecture.md
docs/releasing.md
subskills/judgment-kalman/SKILL.md
subskills/judgment-hmm/SKILL.md
subskills/judgment-particle-filter/SKILL.md
subskills/judgment-bayesian-changepoint/SKILL.md
"
for rel in $required_files; do
    [ -f "$bundle/$rel" ] || fail "archive is missing required public file: $rel"
done
[ -x "$bundle/bin/impl-dag" ] || fail 'archive bin/impl-dag is not executable'
[ -x "$bundle/install.sh" ] || fail 'archive install.sh is not executable'
[ -d "$bundle/examples/standalone" ] || fail 'archive is missing examples/standalone directory'

example_dir="$bundle/examples/standalone"
ls "$example_dir"/README* >/dev/null 2>&1 || fail 'archive examples/standalone is missing its README'

runner=
if [ -n "${IMPL_DAG_EXAMPLE_RUNNER:-}" ]; then
    [ -f "$IMPL_DAG_EXAMPLE_RUNNER" ] || fail "IMPL_DAG_EXAMPLE_RUNNER not found: $IMPL_DAG_EXAMPLE_RUNNER"
    runner="$IMPL_DAG_EXAMPLE_RUNNER"
else
    for candidate in run.sh run-example.sh; do
        if [ -f "$example_dir/$candidate" ]; then
            runner="$example_dir/$candidate"
            break
        fi
    done
    if [ -z "$runner" ]; then
        for candidate in "$example_dir"/*.sh; do
            if [ -f "$candidate" ]; then
                runner="$candidate"
                break
            fi
        done
    fi
fi
[ -n "$runner" ] || fail 'archive examples/standalone has no runner shell script'

# Isolated runtime environment: fresh HOME/state/TMPDIR, an empty env file, JAR
# launcher only, and an unreachable Small Router tripwire so any accidental
# router call fails immediately instead of reaching a local service.
mkdir -p "$tmp/home" "$tmp/state" "$tmp/tmp" "$tmp/work"
: > "$tmp/empty.env"
run_clean() {
    env -i \
        PATH="$bundle/bin:$PATH" \
        HOME="$tmp/home" \
        XDG_STATE_HOME="$tmp/state" \
        TMPDIR="$tmp/tmp" \
        LANG=C \
        LC_ALL=C \
        PYTHONDONTWRITEBYTECODE=1 \
        IMPL_DAG_ENV_FILE="$tmp/empty.env" \
        IMPL_DAG_LAUNCHER=jar \
        IMPL_DAG_BIN="$bundle/bin/impl-dag" \
        SMALL_ROUTER_URL=http://127.0.0.1:1 \
        "$@"
}

printf '%s\n' 'verify-release: running extracted bundle --help ...'
(cd "$tmp/work" && run_clean "$bundle/bin/impl-dag" --help) > "$tmp/help.out" 2>&1 ||
    { cat "$tmp/help.out" >&2; fail 'extracted bundle --help failed'; }
grep -q 'adaptive' "$tmp/help.out" || fail 'extracted bundle --help output does not mention adaptive'

# Offline validation on a temporary working copy of the example inputs so the
# extracted example source files are never mutated.
validate_dir="$tmp/validate"
mkdir -p "$validate_dir"
for f in "$example_dir"/*.json; do
    if [ -f "$f" ]; then
        cp "$f" "$validate_dir/"
    fi
done
dag_file=
if [ -f "$validate_dir/dag.json" ]; then
    dag_file="$validate_dir/dag.json"
else
    for f in "$validate_dir"/*dag*.json; do
        case "${f##*/}" in *review*) continue ;; esac
        if [ -f "$f" ]; then
            dag_file="$f"
            cp "$f" "$validate_dir/dag.json"
            break
        fi
    done
fi
routing_file="$validate_dir/routing.json"
if [ ! -f "$routing_file" ]; then
    routing_file=
    for f in "$validate_dir"/*routing*.json; do
        if [ -f "$f" ]; then
            routing_file="$f"
            break
        fi
    done
fi
[ -n "$dag_file" ] && [ -f "$validate_dir/dag.json" ] || fail 'example has no DAG JSON input for offline validation'
[ -n "$routing_file" ] || fail 'example has no routing JSON input for offline validation'

printf '%s\n' 'verify-release: running offline validate --standalone ...'
if ! (cd "$tmp/work" && run_clean "$bundle/bin/impl-dag" validate --standalone \
        --profile cost --out-dir "$validate_dir" --routing "$routing_file") > "$tmp/validate.out" 2>&1; then
    cat "$tmp/validate.out" >&2
    fail 'standalone offline validation failed in extracted bundle'
fi

printf '%s\n' "verify-release: running standalone example ($runner) ..."
(cd "$example_dir" && find . -type f -exec cksum {} + | LC_ALL=C sort) > "$tmp/example.before"
if ! (cd "$tmp/work" && run_clean sh "$runner") > "$tmp/example.out" 2>&1; then
    cat "$tmp/example.out" >&2
    fail 'standalone example runner failed in extracted bundle'
fi
(cd "$example_dir" && find . -type f -exec cksum {} + | LC_ALL=C sort) > "$tmp/example.after"
if ! cmp -s "$tmp/example.before" "$tmp/example.after"; then
    diff -u "$tmp/example.before" "$tmp/example.after" >&2 || true
    fail 'standalone example runner mutated the source example directory'
fi

# Publish a checksum only after every archive and smoke check has passed.
archive_name=$(basename -- "$archive")
digest=$(sha256_of "$archive")
printf '%s  %s\n' "$digest" "$archive_name" > "$archive.sha256"
if command -v sha256sum >/dev/null 2>&1; then
    (cd "$archive_dir" && sha256sum -c "$archive_name.sha256" >/dev/null) ||
        fail 'sha256sum check of written checksum file failed'
fi

printf '%s\n' "OK: verified $archive ($(wc -l < "$tmp/members.txt" | tr -d ' ') archive entries)"
printf '%s\n' "SHA-256: $digest (written to $archive.sha256)"
printf '%s\n' 'OK: extracted bundle --help, standalone validation, and standalone example passed offline'
