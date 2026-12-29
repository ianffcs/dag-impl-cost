#!/bin/sh
# Run the standalone example end to end in a temporary copy of the inputs.
# The source examples/standalone directory is never mutated.
set -eu

example_dir=$(CDPATH= cd -P -- "$(dirname -- "$0")" && pwd)
impl_dag=${IMPL_DAG_BIN:-"$example_dir/../../bin/impl-dag"}
python_bin=${PYTHON_BIN:-/usr/bin/python3}

if [ ! -x "$python_bin" ]; then
    printf '%s\n' "run.sh: Python 3 is required at $python_bin (set PYTHON_BIN to override; must be under /usr or /bin or a Python venv executable)" >&2
    exit 1
fi

run_dir=$(mktemp -d "${TMPDIR:-/tmp}/impl-dag-standalone.XXXXXX")
run_dir=$(CDPATH= cd -P -- "$run_dir" && pwd)

cleanup() {
    if [ "${KEEP_RUN_DIR:-1}" = "0" ]; then
        rm -rf -- "$run_dir"
    fi
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

cp "$example_dir/dag.json" "$run_dir/dag.json"
cp "$example_dir/routing.json" "$run_dir/routing.json"
cp "$example_dir/review.json" "$run_dir/dag-review.json"

feature_id="feat-20261228-standalone-0a11ce"
"$python_bin" - "$run_dir/feature.json" "$feature_id" "$run_dir/$feature_id-done.md" <<'PY'
import json, sys
with open(sys.argv[1], "w", encoding="utf-8") as fh:
    json.dump({
        "id": sys.argv[2],
        "task": "Standalone example run",
        "profile": "cost",
        "done_documentation": sys.argv[3],
    }, fh, indent=2)
    fh.write("\n")
PY

# Explicit /usr/bin/python3 -c argv avoids PATH shims (mise/pyenv) that point
# outside /usr and /bin and are refused inside the bubblewrap sandbox.
executor_argv=$("$python_bin" -c 'import json, sys; print(json.dumps([sys.argv[1], "-c", open(sys.argv[2], encoding="utf-8").read()]))' "$python_bin" "$example_dir/executor.py")
verifier_argv=$("$python_bin" -c 'import json, sys; print(json.dumps([sys.argv[1], "-c", open(sys.argv[2], encoding="utf-8").read()]))' "$python_bin" "$example_dir/verifier.py")

printf '%s\n' "== validate --standalone =="
"$impl_dag" validate --standalone --profile cost --out-dir "$run_dir" --routing "$run_dir/routing.json"

printf '%s\n' "== preflight --standalone =="
"$impl_dag" preflight --standalone --profile cost --out-dir "$run_dir" --routing "$run_dir/routing.json"

printf '%s\n' "== adaptive activate (digest-bound review) =="
"$impl_dag" adaptive activate --out-dir "$run_dir" \
    --dag "$run_dir/dag.json" --routing "$run_dir/routing.json" --review "$run_dir/dag-review.json"

printf '%s\n' "== adaptive run --standalone (bubblewrap workers, no model calls) =="
"$impl_dag" adaptive run --standalone --out-dir "$run_dir" \
    --executor-argv "$executor_argv" --verifier-argv "$verifier_argv"

printf '%s\n' "== adaptive status =="
"$impl_dag" adaptive status --out-dir "$run_dir"

printf '%s\n' "Standalone run complete. Inspect outputs under: $run_dir"
if [ "${KEEP_RUN_DIR:-1}" = "0" ]; then
    printf '%s\n' "(KEEP_RUN_DIR=0 set; temporary run directory removed on exit)"
else
    printf '%s\n' "Remove it when done with: rm -rf -- $run_dir"
fi
