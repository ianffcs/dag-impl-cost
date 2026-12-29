#!/usr/bin/env python3
"""Standalone example executor using only the Python standard library.

Reads one JSON request on stdin and prints one JSON response on stdout. Under
the impl-dag sandbox, workdir is /work, output_dir is /out, and dependency
artifact paths in inputs point at read-only files under /inputs.
"""

import hashlib
import json
import pathlib
import sys


def read_inputs(inputs):
    """Read every dependency artifact and record its digest and byte count."""
    summary = {}
    texts = {}
    files_read = 0
    for dep_id, record in sorted(inputs.items()):
        files_read += len(record.get("artifacts") or {})
        labels = {}
        for label, raw_path in sorted((record.get("artifacts") or {}).items()):
            data = pathlib.Path(raw_path).read_bytes()
            labels[label] = {
                "sha256": hashlib.sha256(data).hexdigest(),
                "bytes": len(data),
            }
            if label == "text":
                texts.setdefault(dep_id, {})[label] = data.decode("utf-8")
        summary[dep_id] = {
            "attempt_id": record.get("attempt_id"),
            "model_label": record.get("model"),
            "artifacts": labels,
        }
    return summary, texts, files_read


def main():
    request = json.loads(sys.stdin.read())
    node = request["node"]
    node_id = node["id"]
    output_dir = pathlib.Path(request["output_dir"])
    output_dir.mkdir(parents=True, exist_ok=True)

    input_summary, dep_texts, files_read = read_inputs(request.get("inputs") or {})

    greeting = f"hello from node {node_id}\n"
    sections = [greeting]
    for dep_id in sorted(dep_texts):
        for body in dep_texts[dep_id].values():
            sections.append(f"from {dep_id}:\n{body}")

    text_body = "".join(sections)
    record = {
        "node_id": node_id,
        "model_label": node.get("model"),
        "attempt_id": node.get("attempt_id"),
        "brief": node.get("brief"),
        "workdir": request.get("workdir"),
        "inputs": input_summary,
    }

    text_path = output_dir / "result.txt"
    json_path = output_dir / "result.json"
    text_path.write_text(text_body, encoding="utf-8")
    json_path.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    response = {
        "artifacts": {"text": "result.txt", "json": "result.json"},
        "metrics": {
            "input_files_read": files_read,
            "output_bytes_written": len(text_body.encode("utf-8")) + json_path.stat().st_size,
            "cost_usd": None,
        },
    }
    sys.stdout.write(json.dumps(response))


if __name__ == "__main__":
    main()
