"""Family: isolated_executor — env/venv isolation truth table."""


def derive_isolated_executor(oracle, tmp):
    isolated_executor = oracle.load("isolated_executor")
    cases = {}
    # is_isolated: only an explicit isolated = True declaration counts.
    class _Isolated:
        isolated = True

    class _NotIsolated:
        isolated = False

    class _Bare:
        pass

    cases["is_isolated"] = {
        "declared_true": isolated_executor.is_isolated(_Isolated()),
        "declared_false": isolated_executor.is_isolated(_NotIsolated()),
        "bare": isolated_executor.is_isolated(_Bare()),
    }
    # _resolve_venv_executable truth table: only a real virtualenv is accepted.
    cases["venv_resolution"] = {
        "non_bin_parent": isolated_executor._resolve_venv_executable("/usr/bin/python3") is not None,
        "missing_pyvenv": isolated_executor._resolve_venv_executable(str(tmp / "bin" / "python")) is not None,
        "relative_path": isolated_executor._resolve_venv_executable("bin/python") is not None,
    }
    # _validate_artifacts: safe artifacts accepted; traversal and missing refused.
    output = tmp / "out"
    output.mkdir()
    (output / "result.txt").write_text("safe")
    cases["validate_artifacts_ok"] = isolated_executor.IsolatedCommandExecutor._validate_artifacts(
        {"artifacts": {"result": "result.txt"}, "metrics": {"output_tokens": 0}}, output)
    for label, artifacts in (("traversal", {"x": "../escape"}), ("missing", {"x": "nope.txt"})):
        try:
            isolated_executor.IsolatedCommandExecutor._validate_artifacts(
                {"artifacts": artifacts, "metrics": {}}, output)
            cases[f"validate_artifacts_{label}"] = {"expected_error": None}
        except Exception as exc:  # noqa: BLE001
            cases[f"validate_artifacts_{label}"] = {"expected_error_type": type(exc).__name__,
                                                    "message_prefix": str(exc).split(":")[0]}
    # Constructor guards.
    try:
        isolated_executor.IsolatedCommandExecutor([])
        cases["empty_argv"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["empty_argv"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    try:
        isolated_executor.IsolatedCommandExecutor(["/bin/true"], timeout_seconds=0)
        cases["zero_timeout"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["zero_timeout"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "isolated_executor.json",
    "derive": derive_isolated_executor,
    "project": project,
}
