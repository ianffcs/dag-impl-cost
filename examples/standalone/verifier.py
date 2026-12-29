#!/usr/bin/env python3
"""Independent standalone example verifier (Python standard library only).

Runs in its own sandbox attempt with a synthetic node carrying "bundle" and
inputs mapping each accepted DAG node id to its artifacts under /inputs. Writes
a JSON verdict artifact labeled "verdict" and prints the executor-style summary
object on stdout. The positive and negative checks are real subprocess runs.
"""

import hashlib
import json
import pathlib
import shlex
import subprocess
import sys

POSITIVE_PROG = (
    "import hashlib, pathlib, sys\n"
    "for raw in sys.argv[1:]:\n"
    "    data = pathlib.Path(raw).read_bytes()\n"
    "    if not data:\n"
    "        sys.exit(1)\n"
    "    print(hashlib.sha256(data).hexdigest())\n"
)

NEGATIVE_PROG = (
    "import pathlib, sys\n"
    "body = pathlib.Path(sys.argv[1]).read_text(encoding='utf-8')\n"
    "sentinel = 'TAMPER-SENTINEL-MUST-BE-ABSENT'\n"
    "sys.exit(0 if sentinel in body else 1)\n"
)


def run_check(kind, argv):
    proc = subprocess.run(argv, capture_output=True, text=True, timeout=30, check=False)
    output = (proc.stdout + proc.stderr).strip()
    observed = output if output else f"process exited with code {proc.returncode}"
    return proc.returncode, observed, {
        "kind": kind,
        "command": shlex.join(argv),
        "exit_code": proc.returncode,
        "observed": observed,
    }


def main():
    request = json.loads(sys.stdin.read())
    node = request["node"]
    inputs = request.get("inputs") or {}
    output_dir = pathlib.Path(request["output_dir"])
    output_dir.mkdir(parents=True, exist_ok=True)

    bundle = node.get("bundle") or {}
    dag = bundle.get("dag") or {}
    routing = bundle.get("routing") or {}
    expected_nodes = {n["id"]: n for n in dag.get("nodes") or []}

    issues = []
    missing_nodes = sorted(set(expected_nodes) - set(inputs))
    extra_nodes = sorted(set(inputs) - set(expected_nodes))
    for node_id in missing_nodes:
        issues.append(f"missing accepted node: {node_id}")
    for node_id in extra_nodes:
        issues.append(f"unexpected accepted node: {node_id}")

    text_hashes = {}
    text_paths = []
    files_checked = 0
    for node_id, expected in sorted(expected_nodes.items()):
        record = inputs.get(node_id)
        if not isinstance(record, dict):
            continue
        artifacts = record.get("artifacts") or {}
        for label in ("text", "json"):
            if label not in artifacts:
                issues.append(f"node {node_id} is missing artifact label {label}")
        if "text" not in artifacts or "json" not in artifacts:
            continue
        text_bytes = pathlib.Path(artifacts["text"]).read_bytes()
        text_hashes[node_id] = hashlib.sha256(text_bytes).hexdigest()
        text_paths.append(artifacts["text"])
        files_checked += 2
        if f"hello from node {node_id}".encode("utf-8") not in text_bytes:
            issues.append(f"node {node_id} text artifact lacks its greeting marker")
        try:
            detail = json.loads(pathlib.Path(artifacts["json"]).read_text(encoding="utf-8"))
        except Exception as exc:
            issues.append(f"node {node_id} result.json is not valid JSON: {exc}")
            continue
        if detail.get("node_id") != node_id:
            issues.append(f"node {node_id} result.json records wrong node_id")
        recorded_inputs = detail.get("inputs") or {}
        for dep_id in expected.get("deps") or []:
            dep_recorded = ((recorded_inputs.get(dep_id) or {}).get("artifacts") or {}).get("text")
            if not dep_recorded:
                issues.append(f"node {node_id} did not record dependency text from {dep_id}")
            elif dep_recorded.get("sha256") != text_hashes.get(dep_id):
                issues.append(f"node {node_id} recorded dependency digest mismatch for {dep_id}")

    checks = []
    positive_rc = 0
    negative_rc = 1
    if text_paths:
        positive_rc, _, positive_check = run_check(
            "positive", [sys.executable, "-c", POSITIVE_PROG, *text_paths]
        )
        expected_lines = sorted(text_hashes.values())
        observed_lines = sorted(line for line in positive_check["observed"].splitlines() if line.strip())
        checks.append(positive_check)
        if positive_rc != 0 or observed_lines != expected_lines:
            issues.append("positive digest check subprocess failed or disagreed with verifier hashes")

        negative_rc, _, negative_check = run_check(
            "negative", [sys.executable, "-c", NEGATIVE_PROG, text_paths[0]]
        )
        checks.append(negative_check)
        if negative_rc == 0:
            issues.append("negative sentinel check unexpectedly succeeded on clean input")

    implemented = not issues
    cost_statuses = sorted({
        (decision.get("cost_estimate") or {}).get("status")
        for decision in (routing.get("decisions") or {}).values()
    })
    evidence = (
        f"checked {files_checked} artifacts across {len(expected_nodes)} DAG nodes; "
        f"positive check exit {positive_rc}; negative check exit {negative_rc}; "
        f"routing cost_estimate statuses: {', '.join(str(s) for s in cost_statuses) or 'none'}"
    )
    verdict = {
        "implemented": implemented,
        "evidence": evidence,
        "issues": issues,
        "checks": checks,
        "remarks": ["Cost is unavailable because standalone workers call no priced model."],
    }

    verdict_path = output_dir / "verdict.json"
    verdict_path.write_text(json.dumps(verdict, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    response = {
        "artifacts": {"verdict": "verdict.json"},
        "metrics": {
            "artifacts_checked": files_checked,
            "positive_exit_code": positive_rc,
            "negative_exit_code": negative_rc,
            "cost_usd": None,
        },
    }
    sys.stdout.write(json.dumps(response))


if __name__ == "__main__":
    main()
