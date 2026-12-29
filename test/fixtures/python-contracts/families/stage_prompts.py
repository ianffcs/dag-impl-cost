"""Family: stage_prompts — prompt text contracts for every agent stage.

Reproduces the prompt text the oracle's ``stage_prompts`` module builds for
every stage type — planner, node plan, node exec, node direct, verifier —
and the characterisation tests in ``tests/test_stage_prompts.py`` that drive
``impl_dag.cmd_plan`` / ``impl_dag.cmd_run`` through ``ScriptedAgent``.

Every builder is a pure function (no network, no paid calls, no filesystem
access beyond what the characterisation tests already do). The fixture captures
the exact prompt text for each stage variant so the Clojure port can reproduce
the same prompts byte-for-byte.

Cases
-----
  planner_prompt               Full planner prompt from ``cmd_plan`` (vertical strategy)
  planner_prompt_single_node   ``planner_prompt`` with single-node strategy (fixed paths)
  planner_prompt_risk_first    ``planner_prompt`` with risk-first strategy (fixed paths)
  done_doc_suffix              ``done_doc_suffix('/p/done.md')``
  node_common                  ``node_common('fid', 'T', '/f.md', 'n1', 'brief', ['w'], ['/d'])``
  node_plan_prompt             ``node_plan_prompt(common, '/p/plan.md')``
  node_exec_prompt             ``node_exec_prompt(common, '/p/plan.md')``
  node_direct_prompt           ``node_direct_prompt(common)``
  verifier_prompt              ``verifier_prompt`` with non-empty result/done paths
  verifier_prompt_empty_paths  ``verifier_prompt`` with empty result/done paths
  markers                      The five ``*_MARKER`` constants
  cmd_run_plan_prompt          Characterised plan prompt from ``cmd_run`` (ScriptedAgent)
  cmd_run_exec_a_prompt        Characterised exec prompt for node a (needs_plan)
  cmd_run_exec_b_prompt        Characterised direct prompt for node b (no needs_plan)
  cmd_run_verify_prompt        Characterised verification prompt from ``cmd_run``

Normalization
-------------
The ``planner_prompt``, ``planner_prompt_single_node``, ``planner_prompt_risk_first``,
``done_doc_suffix``, ``node_*``, ``verifier_*``, and ``markers`` cases use fixed paths
(``/p/done.md``, ``/dag.json``, etc.) — they are byte-exact and never normalized.

The ``cmd_run_*`` cases use real temp directories (``/tmp/corpus-capture-*``) whose
paths are normalized to ``<TMP>``. The ``planner_prompt`` case also uses a real temp
path and is normalized to ``<TMP>``.

The ``feature_id`` in the ``planner_prompt`` case is a live oracle-generated id whose
pid-hex suffix is normalized to ``<PID-HEX>``. The ``cmd_run_*`` cases use the
hard-coded ``feat-1`` from the test fixture and are never normalized.
"""
import json
import pathlib
import tempfile
import types

from ._shared import rename_branding


def _derive_planner_prompt(oracle):
    """Full planner prompt via cmd_plan with ScriptedAgent."""
    import impl_dag
    from tests.fakes import ScriptedAgent, Step
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="corpus-capture-"))
    out = tmp / "plan-out"
    out.mkdir()
    monkeypatch = __import__("pytest").MonkeyPatch()
    monkeypatch.setattr(impl_dag, "MODEL_SOURCE", lambda: ["pm"])
    monkeypatch.setenv("IMPL_DAG_PRICING", str(tmp / "pricing.json"))
    (tmp / "pricing.json").write_text("{}")
    dag = {"task": "T", "nodes": [{"id": "a", "brief": "b", "deps": [], "writes": ["x"]}]}
    agent = ScriptedAgent({"planner": lambda call: Step(writes={str(out / "dag.json"): json.dumps(dag)})})
    monkeypatch.setattr(impl_dag, "AGENT", agent)
    args = types.SimpleNamespace(model="pm", task="build the thing", task_file=None, out_dir=str(out),
                                 profile="cost", strategy="vertical")
    impl_dag.cmd_plan(args)
    planner = agent.calls[0]
    feature = json.loads((out / "feature.json").read_text())
    return {
        "feature_id": feature["id"],
        "feature_done_doc": feature["done_documentation"],
        "dag_path": str(out.resolve() / "dag.json"),
        "done_path": str(out.resolve() / "planning-done.md"),
        "prompt": planner.prompt,
    }


def _derive_cmd_run_prompts(oracle):
    """Characterised plan/exec/direct/verify prompts via cmd_run with ScriptedAgent."""
    import impl_dag
    from tests.fakes import ScriptedAgent
    from tests.test_stage_runner import build_out_dir, run_args
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="corpus-capture-"))
    monkeypatch = __import__("pytest").MonkeyPatch()
    out, feature_doc = build_out_dir(tmp, monkeypatch)
    agent = ScriptedAgent()
    monkeypatch.setattr(impl_dag, "AGENT", agent)
    impl_dag.cmd_run(run_args(out))
    plan_call = agent.calls[0]
    exec_a_call = agent.calls[1]
    exec_b_call = agent.calls[2]
    verify_call = agent.calls[3]
    return {
        "cmd_run_plan_prompt": {"prompt": plan_call.prompt},
        "cmd_run_exec_a_prompt": {"prompt": exec_a_call.prompt},
        "cmd_run_exec_b_prompt": {"prompt": exec_b_call.prompt},
        "cmd_run_verify_prompt": {"prompt": verify_call.prompt},
    }


def derive_stage_prompts(oracle, tmp):
    import laya_contract
    import stage_prompts

    cases = {}

    # Fixed-path cases (byte-exact, never normalized)
    cases["done_doc_suffix"] = {"prompt": stage_prompts.done_doc_suffix("/p/done.md")}
    cases["planner_prompt_single_node"] = {
        "prompt": stage_prompts.planner_prompt("fid", "/f.md", "single-node",
                                                laya_contract.STRATEGIES["single-node"],
                                                "/dag.json", "do it"),
    }
    cases["planner_prompt_risk_first"] = {
        "prompt": stage_prompts.planner_prompt("fid", "/f.md", "risk-first",
                                                laya_contract.STRATEGIES["risk-first"],
                                                "/dag.json", "do it"),
    }
    common = stage_prompts.node_common("fid", "T", "/f.md", "n1", "brief", ["w"], ["/d"])
    cases["node_common"] = {"prompt": common}
    cases["node_plan_prompt"] = {"prompt": stage_prompts.node_plan_prompt(common, "/p/plan.md")}
    cases["node_exec_prompt"] = {"prompt": stage_prompts.node_exec_prompt(common, "/p/plan.md")}
    cases["node_direct_prompt"] = {"prompt": stage_prompts.node_direct_prompt(common)}
    cases["verifier_prompt"] = {
        "prompt": stage_prompts.verifier_prompt("fid", "T", "/dag.json",
                                                 ["/r1", "/r2"], ["/d1", "/d2"],
                                                 "/v.json", "/fd.md"),
    }
    cases["verifier_prompt_empty_paths"] = {
        "prompt": stage_prompts.verifier_prompt("fid", "T", "/dag.json",
                                                 [], [], "/v.json", "/fd.md"),
    }
    cases["markers"] = {
        "FEATURE_ID_MARKER": stage_prompts.FEATURE_ID_MARKER,
        "DONE_DOC_MARKER": stage_prompts.DONE_DOC_MARKER,
        "PLAN_PATH_MARKER": stage_prompts.PLAN_PATH_MARKER,
        "VERDICT_PATH_MARKER": stage_prompts.VERDICT_PATH_MARKER,
        "FEATURE_DOC_MARKER": stage_prompts.FEATURE_DOC_MARKER,
    }

    # Temp-path cases (normalized)
    planner = _derive_planner_prompt(oracle)
    cases["planner_prompt"] = planner

    cmd_run = _derive_cmd_run_prompts(oracle)
    cases.update(cmd_run)

    # Assert each marker constant is non-empty and present in its builder output
    for name in ("FEATURE_ID_MARKER", "DONE_DOC_MARKER", "PLAN_PATH_MARKER",
                 "VERDICT_PATH_MARKER", "FEATURE_DOC_MARKER"):
        val = getattr(stage_prompts, name)
        assert val and isinstance(val, str), f"{name} is empty"

    assert stage_prompts.FEATURE_ID_MARKER in cases["planner_prompt"]["prompt"]
    assert stage_prompts.DONE_DOC_MARKER in cases["planner_prompt"]["prompt"]
    assert stage_prompts.DONE_DOC_MARKER in cases["done_doc_suffix"]["prompt"]
    assert stage_prompts.PLAN_PATH_MARKER in cases["node_plan_prompt"]["prompt"]
    assert stage_prompts.VERDICT_PATH_MARKER in cases["verifier_prompt"]["prompt"]
    assert stage_prompts.FEATURE_DOC_MARKER in cases["verifier_prompt"]["prompt"]

    return cases


def _normalize_pid_hex(value):
    """Normalize the pid-hex suffix in feature_id strings and paths containing them.

    The oracle generates a fresh feature_id (feat-<date>-<slug>-<pid-hex>) on every
    run. The pid-hex suffix is environment-dependent and must be normalized to
    ``<PID-HEX>`` so the fixture is byte-stable across runs.

    This handles:
    - bare feature_id strings
    - file paths containing the feature_id (feature_done_doc, dag_path, done_path)
    - prompt text containing the feature_id
    """
    import re
    _PID_HEX_IN_PATH = re.compile(
        r"(feat-\d{8}-[a-z0-9-]+)-([0-9a-f]+)(?![a-z0-9])"
    )

    if isinstance(value, str):
        return _PID_HEX_IN_PATH.sub(r"\1-<PID-HEX>", value)
    return value


def project(fixture, derived):
    """Normalize pid-hex in planner_prompt fields before storing.

    The ``planner_prompt`` case embeds a live oracle-generated feature_id in its
    ``feature_id``, ``feature_done_doc``, ``dag_path``, ``done_path``, and
    ``prompt`` fields. The pid-hex suffix changes every run and must be normalized.
    """
    result = dict(derived)
    planner = result.get("planner_prompt")
    if planner:
        for key in ("feature_id", "feature_done_doc", "dag_path", "done_path", "prompt"):
            if key in planner:
                planner[key] = _normalize_pid_hex(planner[key])
    # Oracle prompt text says "Laya supplies those later"; the committed
    # fixture stores the renamed "judgment" branding (see _shared.rename_branding).
    return rename_branding(result)


FAMILY = {
    "fixture": "stage_prompts.json",
    "derive": derive_stage_prompts,
    "project": project,
}