"""Shared machinery for the Python-contract golden corpus families.

This module holds everything the per-family modules have in common:

* the normalization policy (`normalize`, `normalize_feature_id`, the sentinels
  and the key sets) — see the `capture.py` module docstring for the policy;
* the `Oracle` loader and `oracle_context` context manager;
* fixture IO (`read_fixture` / `write_fixture`), which honor the active
  fixtures directory set by `set_fixtures_dir`;
* the `_diff` comparison helper and the `CaseRunner` result collector;
* the `_run_cli` subprocess helper and the `BYTE_EXACT_FIELDS` list.

Semantics are unchanged from the pre-split `capture.py`.
"""
import contextlib
import hashlib  # noqa: F401 - re-exported for family modules that may need it
import json
import os
import pathlib
import re
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
CORPUS_DIR = HERE.parent
# Default oracle checkout: the repo root when the corpus lives at
# <root>/test/fixtures/python-contracts; otherwise fall back to CORPUS_DIR so the
# helper still runs (an explicit --oracle is expected when it is elsewhere).
DEFAULT_ORACLE = CORPUS_DIR.parents[1] if len(CORPUS_DIR.parents) > 1 else CORPUS_DIR

# The directory the fixture files are read from / written to. Defaults to the
# corpus directory; `--fixtures-dir` overrides it (see capture.py).
_FIXTURES_DIR = CORPUS_DIR


def set_fixtures_dir(path):
    """Point read_fixture/write_fixture at `path` (default: the corpus dir)."""
    global _FIXTURES_DIR
    _FIXTURES_DIR = pathlib.Path(path).resolve()


def fixtures_dir():
    return _FIXTURES_DIR


# Sentinel values used by the normalization policy.
TS = "<TS>"
DURATION = "<DURATION>"
PID_HEX = "<PID-HEX>"
ATTEMPT_UUID = "<ATTEMPT-UUID>"
TMP = "<TMP>"

# Keys whose values are wall-clock timestamps and are normalized to TS.
_TIMESTAMP_KEYS = frozenset({
    "occurred_at", "recorded_at", "generated_at", "started_at", "finished_at",
    "reclaimed_at", "completed_at", "captured_at",
})
# Keys whose values measure elapsed time and are normalized to DURATION.
_DURATION_KEYS = frozenset({"duration_seconds"})
# Keys whose values are fresh per-run attempt UUIDs, normalized to ATTEMPT_UUID.
_ATTEMPT_KEYS = frozenset({
    "attempt_id", "recover_ids", "reclaimable_attempts", "reclaimed_attempts",
    "accepted_attempt_ids",
})

_FEATURE_ID_RE = re.compile(r"^feat-\d{8}-[a-z0-9-]+-[0-9a-f]+$")
# The day in a generated feature id, before or after its pid-hex is normalized.
_FEATURE_DATE_RE = re.compile(r"\bfeat-\d{8}-(?=[a-z0-9-]+-(?:[0-9a-f]+|<PID-HEX>))")
_UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_TMP_PATH_RE = re.compile(r"/tmp/corpus-(?:check|capture)-[A-Za-z0-9_]+")


def normalize(value, key=None):
    """Return a copy of `value` with nondeterministic fields replaced by sentinels.

    Applies the documented normalization policy (see the capture.py module
    docstring). Only the feature-id date and pid-hex suffix, wall-clock timestamps,
    elapsed-time measurements, fresh attempt UUIDs, and per-run temp paths are
    normalized; everything else is preserved byte-exact.
    """
    if isinstance(value, dict):
        return {k: normalize(v, k) for k, v in value.items()}
    if isinstance(value, list):
        return [normalize(v, key) for v in value]
    if isinstance(value, str):
        if key == "feature_id" or (key is None and _FEATURE_ID_RE.match(value)):
            value = _FEATURE_ID_RE.sub(lambda m: m.group(0)[: m.group(0).rfind("-") + 1] + PID_HEX, value)
        if key in _TIMESTAMP_KEYS:
            return TS
        if key in _ATTEMPT_KEYS and _UUID_RE.fullmatch(value):
            return ATTEMPT_UUID
        value = _TMP_PATH_RE.sub(TMP, value)
        return _FEATURE_DATE_RE.sub("feat-<DATE>-", value)
    if key in _ATTEMPT_KEYS and isinstance(value, str):
        return ATTEMPT_UUID
    if key in _DURATION_KEYS and isinstance(value, (int, float)):
        return DURATION
    return value


def normalize_feature_id(value):
    """Normalize only the pid-hex suffix of a feature id string."""
    if isinstance(value, str) and _FEATURE_ID_RE.match(value):
        return value[: value.rfind("-") + 1] + PID_HEX
    return value


# Branding normalization: the corpus renamed the judgment-model concept from
# the oracle's "laya" branding to "judgment" (full breaking rename; the Python
# oracle is retired and keeps the old names). Families whose derived oracle
# text carries the branding apply this mapping in `project` so `--check`
# compares oracle-derived values against the renamed committed fixtures.
# Word boundaries guard against substrings like "replayable" ("p-laya-ble").
_BRAND_RULES = [
    # Sentence-level phrasing first (generic word swaps would leave awkward
    # prose in prompt text); the generic word-boundary rules follow.
    (re.compile(r"Laya supplies those later"), "the judgment model supplies those later"),
    (re.compile(r"(?<![A-Za-z])LAYA(?![A-Za-z])"), "JUDGMENT"),
    (re.compile(r"(?<![A-Za-z])Laya(?![A-Za-z])"), "Judgment"),
    (re.compile(r"(?<![A-Za-z])laya(?![A-Za-z])"), "judgment"),
]


def rename_branding(value):
    """Recursively map oracle 'laya' branding to 'judgment' in strings.

    Applies to dict keys as well as values (CLI-matrix case keys embed the
    oracle command name). Non-string scalars pass through unchanged.
    """
    if isinstance(value, str):
        for pattern, repl in _BRAND_RULES:
            value = pattern.sub(repl, value)
        return value
    if isinstance(value, dict):
        return {rename_branding(k): rename_branding(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [rename_branding(v) for v in value]
    return value


class Oracle:
    """Loads the Python oracle modules from a checkout directory."""

    def __init__(self, path):
        self.path = pathlib.Path(path).resolve()
        if not (self.path / "impl_dag.py").is_file():
            raise SystemExit(f"oracle checkout {self.path} does not contain impl_dag.py")
        self._saved_path = list(sys.path)
        self._saved_cwd = os.getcwd()
        self._saved_env = dict(os.environ)
        sys.path.insert(0, str(self.path))
        os.chdir(self.path)
        # Keep the oracle from reading the developer's ambient config. These
        # are the only env vars the oracle source reads that can change
        # captured contract values; popping them forces the documented
        # defaults so the fixtures are hermetic across machines.
        for _env in (
            "IMPL_DAG_PRICING",
            "IMPL_DAG_LEDGER",
            "IMPL_DAG_ENV_FILE",
            "MAX_WALL_TIME",
            "MAX_TOOL_CALLS",
            "QWEN_EXTRA_ARGS",
            "SMALL_ROUTER_URL",
            "SMALL_ROUTER_API_KEY",
        ):
            os.environ.pop(_env, None)
        self.modules = {}

    def load(self, name):
        if name not in self.modules:
            import importlib
            self.modules[name] = importlib.import_module(name)
        return self.modules[name]

    def close(self):
        sys.path[:] = self._saved_path
        os.chdir(self._saved_cwd)
        os.environ.clear()
        os.environ.update(self._saved_env)


@contextlib.contextmanager
def oracle_context(path):
    oracle = Oracle(path)
    try:
        yield oracle
    finally:
        oracle.close()


def read_fixture(name):
    return json.loads((_FIXTURES_DIR / name).read_text())


def write_fixture(name, value):
    (_FIXTURES_DIR / name).write_text(json.dumps(value, indent=2, sort_keys=False) + "\n")


def _diff(expected, actual, path="$"):
    """Yield human-readable differences between expected and actual values."""
    if isinstance(expected, dict) and isinstance(actual, dict):
        for key in sorted(set(expected) | set(actual)):
            if key not in expected:
                yield f"{path}.{key}: unexpected {actual[key]!r}"
            elif key not in actual:
                yield f"{path}.{key}: missing (expected {expected[key]!r})"
            else:
                yield from _diff(expected[key], actual[key], f"{path}.{key}")
    elif isinstance(expected, list) and isinstance(actual, list):
        if len(expected) != len(actual):
            yield f"{path}: length {len(actual)} != expected {len(expected)}"
        for index, (e, a) in enumerate(zip(expected, actual)):
            yield from _diff(e, a, f"{path}[{index}]")
    elif expected != actual:
        yield f"{path}: {actual!r} != expected {expected!r}"


class CaseRunner:
    """Collects per-case results for one fixture family."""

    def __init__(self, name):
        self.name = name
        self.cases = []

    def record(self, case_id, status, detail=""):
        self.cases.append({"case": case_id, "status": status, "detail": detail})

    def compare(self, case_id, expected, actual):
        diffs = list(_diff(expected, actual))
        if diffs:
            self.record(case_id, "mismatch", "; ".join(diffs[:5]))
        else:
            self.record(case_id, "ok")

    def error(self, case_id, message):
        self.record(case_id, "error", message)

    def summary(self):
        counts = {}
        for case in self.cases:
            counts[case["status"]] = counts.get(case["status"], 0) + 1
        return counts


def _run_cli(oracle, argv):
    """Run one CLI invocation as a subprocess and capture stdout/stderr/exit code."""
    completed = subprocess.run([sys.executable, *argv], cwd=str(oracle.path),
                               capture_output=True, text=True)
    return {"exit_code": completed.returncode,
            "stdout": completed.stdout, "stderr": completed.stderr}


# Fixtures whose identity/integrity-sensitive bytes are compared byte-exact.
# These are listed in the manifest as the never-normalized set.
BYTE_EXACT_FIELDS = [
    "canonical_json", "digest", "consts", "verdict_cases", "validate_cases",
    "priced_metric_cases", "row_keys", "secret_rows_sample", "paths",
]
