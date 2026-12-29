"""Family: installer — dry-run negative check."""
import json
import subprocess
import sys


def derive_installer(oracle, tmp):
    cases = {}
    home = tmp / "isolated-home"
    home.mkdir()
    before = sorted(str(p.relative_to(home)) for p in home.rglob("*"))
    report = subprocess.run(
        [sys.executable, str(oracle.path / "scripts" / "install_skills.py"),
         "--home", str(home), "--source", str(oracle.path)],
        capture_output=True, text=True)
    after = sorted(str(p.relative_to(home)) for p in home.rglob("*"))
    payload = json.loads(report.stdout)
    cases["dry_run"] = {
        "exit_code": report.returncode,
        "mode": payload["mode"],
        "ok": payload["ok"],
        "statuses": sorted({row["status"] for row in payload["targets"]}),
        "writes_outside_home": after != before,
    }
    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "installer.json",
    "derive": derive_installer,
    "project": project,
}
