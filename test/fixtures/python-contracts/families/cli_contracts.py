"""Family: CLI help-text and exit-code contracts.

Oracle-derived text carries the retired "laya" branding; the committed
fixture stores the renamed "judgment" branding (see project()).
"""
import re

from ._shared import _run_cli, rename_branding


def derive_cli_contracts(oracle, tmp):
    cases = {}
    # impl_dag top-level help: the exact command set and exit 0.
    top = _run_cli(oracle, ["impl_dag.py", "--help"])
    cases["impl_dag_help"] = {
        "exit_code": top["exit_code"],
        "commands": re.findall(r"\{([a-z0-9,\-]+)\}", top["stdout"])[:1],
    }
    # impl_dag with no command: argparse error, exit 2, usage on stderr.
    missing = _run_cli(oracle, ["impl_dag.py"])
    cases["impl_dag_no_command"] = {
        "exit_code": missing["exit_code"],
        "stderr_has_usage": "usage:" in missing["stderr"],
        "stderr_last_line": missing["stderr"].strip().splitlines()[-1] if missing["stderr"].strip() else "",
    }
    # adaptive help: the exact nine subcommands and exit 0.
    adaptive = _run_cli(oracle, ["impl_dag.py", "adaptive", "--help"])
    cases["adaptive_help"] = {
        "exit_code": adaptive["exit_code"],
        "subcommands": re.findall(r"\{([a-z0-9,\-]+)\}", adaptive["stdout"])[:1],
    }
    # adaptive with no action: argparse error, exit 2.
    adaptive_missing = _run_cli(oracle, ["impl_dag.py", "adaptive"])
    cases["adaptive_no_action"] = {
        "exit_code": adaptive_missing["exit_code"],
        "stderr_has_usage": "usage:" in adaptive_missing["stderr"],
    }
    # A FeatureRunError path prints `ERROR: ...` and exits 2.
    # `adaptive digest` with a missing --dag file is a FeatureRunError (exit 2).
    error = _run_cli(oracle, ["impl_dag.py", "adaptive", "digest",
                              "--dag", str(tmp / "missing.json"), "--routing", str(tmp / "missing.json")])
    cases["error_exit_contract"] = {
        "exit_code": error["exit_code"],
        "stderr_prefix": error["stderr"].split(":")[0],
    }
    return cases


def project(fixture, derived):
    return rename_branding(derived)


FAMILY = {
    "fixture": "cli_contracts.json",
    "derive": derive_cli_contracts,
    "project": project,
}
