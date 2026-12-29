#!/usr/bin/env python3
"""Source-backed capture/check helper for the Python-contract golden corpus.

This is the RETAINED, re-runnable tool that makes the corpus reproducible. It
re-derives every fixture's expected values by invoking the Python oracle
IN-PROCESS (no paid model calls, no network) and compares them to the committed
fixtures. It replaces fixture-self-comparison with a source-backed check.

Each fixture family lives in its own module under `families/` (one module per
fixture, exporting a `FAMILY` registry entry plus its private helpers). This
driver discovers those modules, sorts them by fixture name, and runs
capture/check over the resulting registry. The shared machinery (normalization
policy, oracle loader, fixture IO, case runner, CLI runner) lives in
`families/_shared.py`.

Usage
-----
    python3 capture.py --check   --oracle /path/to/oracle-checkout
    python3 capture.py --capture --oracle /path/to/oracle-checkout

`--check`   re-derives every captured case and fails (exit 1) on any mismatch.
`--capture` regenerates the fixture files from the oracle and writes them.

`--family NAME` (repeatable) restricts all work to the named families, matched
by fixture name (e.g. `--family judgment_contract.json`). With no `--family`, every
discovered family is covered (the unchanged default). `--capture --family X`
writes ONLY X's fixture and touches no other fixture file.

`--fixtures-dir PATH` (default: this directory) points read/write at a temp copy
of the corpus, so `--check`/`--capture` can run against a copy.

The oracle checkout is the directory holding the Python modules
(impl_dag.py, run_store.py, ...). It defaults to the repo root two levels up
from this file, but must be passed explicitly when the corpus lives outside the
oracle checkout (e.g. the Clojure port worktree).

Normalization policy (recorded in manifest.md)
----------------------------------------------
Nondeterministic values are normalized by explicit, documented rules:

* the date and the pid-hex suffix of `feature_run.new_feature_id`;
* any wall-clock timestamp (`occurred_at`, `recorded_at`, `generated_at`,
  `started_at`, `finished_at`, `reclaimed_at`, `completed_at`) is replaced by
  the sentinel `<TS>`;
* a `duration_seconds` measurement is replaced by the sentinel `<DURATION>`
  (it measures real elapsed time, not a contract value);
* a randomly generated attempt UUID (`uuid.uuid4`) is replaced by the sentinel
  `<ATTEMPT-UUID>` — attempt ids are fresh per run and are not contract values;
* the per-run temporary directory path is replaced by the sentinel `<TMP>`.

Identity/integrity-sensitive bytes are NEVER normalized: canonical JSON bytes,
SHA-256 digests, contract-table ordering, error message text, and event
identity fields (event_id, fact_key, sequence_number) are compared byte-exact.
"""
import argparse
import importlib
import pathlib
import pkgutil
import sys
import tempfile

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from families._shared import (
    DEFAULT_ORACLE,
    CaseRunner,
    normalize,
    oracle_context,
    read_fixture,
    set_fixtures_dir,
    write_fixture,
)

FAMILIES_PKG = "families"


def discover_families():
    """Import every family module and return their registry entries.

    Modules are discovered under `families/`, excluding the package `__init__`
    and the shared machinery module `_shared`. The result is sorted by fixture
    name so capture/check order is deterministic.
    """
    package = importlib.import_module(FAMILIES_PKG)
    families = []
    for module_info in pkgutil.iter_modules(package.__path__):
        name = module_info.name
        if name.startswith("_"):
            continue
        module = importlib.import_module(f"{FAMILIES_PKG}.{name}")
        family = getattr(module, "FAMILY", None)
        if family is None:
            continue
        families.append(family)
    families.sort(key=lambda family: family["fixture"])
    return families


def select_families(families, names):
    """Restrict `families` to those whose fixture is in `names` (if any)."""
    if not names:
        return families
    wanted = set(names)
    selected = [family for family in families if family["fixture"] in wanted]
    missing = wanted - {family["fixture"] for family in selected}
    if missing:
        raise SystemExit(f"unknown family/families: {', '.join(sorted(missing))}")
    return selected


def run_family(oracle, family, tmp):
    """Derive one family's expected values from the oracle."""
    return family["derive"](oracle, tmp)


def check(oracle_path, families, verbose=False):
    """Re-derive every family and compare to the committed fixtures."""
    results = []
    with oracle_context(oracle_path) as oracle:
        for family in families:
            name = family["fixture"]
            runner = CaseRunner(name)
            fixture = read_fixture(name)
            with tempfile.TemporaryDirectory(prefix="corpus-check-") as raw_tmp:
                tmp = pathlib.Path(raw_tmp)
                try:
                    derived = run_family(oracle, family, tmp)
                except Exception as exc:  # noqa: BLE001
                    runner.error("derive", f"{type(exc).__name__}: {exc}")
                    results.append((name, runner))
                    continue
            expected = family["project"](fixture, derived)
            # Compare the derived projection against the committed fixture.
            for key in expected:
                if key not in fixture:
                    runner.record(key, "missing-in-fixture")
                    continue
                runner.compare(key, normalize(expected[key], key), normalize(fixture[key], key))
            results.append((name, runner))
    return results


def capture(oracle_path, families):
    """Regenerate every fixture file from the oracle.

    Nondeterministic values are written in normalized (sentinel) form so the
    committed fixtures are byte-stable across runs and machines.
    """
    written = []
    with oracle_context(oracle_path) as oracle:
        for family in families:
            name = family["fixture"]
            fixture = read_fixture(name)
            with tempfile.TemporaryDirectory(prefix="corpus-capture-") as raw_tmp:
                tmp = pathlib.Path(raw_tmp)
                derived = run_family(oracle, family, tmp)
            updated = family["project"](fixture, derived)
            merged = dict(fixture)
            merged.update({key: normalize(value, key) for key, value in updated.items()})
            write_fixture(name, merged)
            written.append(name)
    return written


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="re-derive and compare to committed fixtures")
    mode.add_argument("--capture", action="store_true", help="regenerate fixtures from the oracle")
    parser.add_argument("--oracle", type=pathlib.Path, default=DEFAULT_ORACLE,
                        help="oracle checkout directory (default: repo root)")
    parser.add_argument("--family", action="append", default=None, metavar="NAME",
                        help="restrict to the named fixture family (repeatable; default: all)")
    parser.add_argument("--fixtures-dir", type=pathlib.Path, default=HERE,
                        help="directory holding the fixture files (default: this directory)")
    parser.add_argument("--verbose", action="store_true", help="print every case result")
    args = parser.parse_args(argv)

    set_fixtures_dir(args.fixtures_dir)

    families = select_families(discover_families(), args.family)

    if args.capture:
        written = capture(args.oracle, families)
        print(f"captured {len(written)} fixtures from oracle {args.oracle}")
        for name in written:
            print(f"  wrote {name}")
        return 0

    results = check(args.oracle, families, verbose=args.verbose)
    failures = 0
    for name, runner in results:
        counts = runner.summary()
        bad = counts.get("mismatch", 0) + counts.get("error", 0) + counts.get("missing-in-fixture", 0)
        failures += bad
        status = "OK" if bad == 0 else f"FAIL ({bad})"
        print(f"[{status}] {name}: {counts}")
        if args.verbose or bad:
            for case in runner.cases:
                if args.verbose or case["status"] != "ok":
                    detail = f" — {case['detail']}" if case["detail"] else ""
                    print(f"    {case['status']:>18} {case['case']}{detail}")
    if failures:
        print(f"\n{failures} case(s) failed across {len(results)} families")
        return 1
    print(f"\nall {len(results)} families match the oracle")
    return 0


if __name__ == "__main__":
    sys.exit(main())
