"""Family: dag_scheduler scheduler scenarios via ScriptedAgent fakes.

Captures the scheduler's observable behaviour — dependency ordering, concurrency
caps, failure propagation, resume of done nodes, write-scope enforcement, stall
detection, and state-transition/progress reporting — by driving `impl_dag.cmd_run`
and `dag_scheduler.run_dag` with `tests.fakes.ScriptedAgent`.

Hermetic: ScriptedAgent only (no paid inference, no network). Temp out dirs.
"""
import json
import threading
import time
import types

# ---- helpers shared with the derive function ----


def _node(node_id, deps=(), writes=None):
    return {"id": node_id, "brief": f"do {node_id}", "deps": list(deps),
            "writes": [node_id] if writes is None else writes}


DIAMOND = [_node("a"), _node("b", ["a"]), _node("c", ["a"]), _node("d", ["b", "c"])]


def _build(tmp, dag_nodes, mode="parallel"):
    """Create a feature output directory with the given DAG nodes."""
    out = tmp / "out"
    out.mkdir(parents=True, exist_ok=True)
    (out / "feature.json").write_text(json.dumps({
        "id": "feat-1", "done_documentation": str(tmp / "F.md")}))
    (out / "dag.json").write_text(json.dumps({"task": "T", "nodes": dag_nodes}))
    (out / "dag-review.json").write_text(json.dumps({"decision": "accept"}))
    estimate = {"cost": 5, "fast": 5}
    cost = {"status": "unavailable", "usd": None, "reason": "test"}
    decisions = {n["id"]: {"needs_plan": False, "exec_model": "em", "time_estimates": estimate,
                           "cost_estimate": cost} for n in dag_nodes}
    (out / "routing.json").write_text(json.dumps({
        "dispatch_mode": mode, "dispatch_decision": "test", "verification_model": "vm",
        "decisions": decisions}))
    pricing = tmp / "pricing.json"
    pricing.write_text(json.dumps({"em": {"input_per_million": 1, "output_per_million": 2}}))
    return out


def _args(out, max_parallel=4):
    return types.SimpleNamespace(out_dir=str(out), routing="routing.json", profile="cost",
                                 max_parallel=max_parallel)


# ---- Recorder: ScriptedAgent step that logs events and tracks concurrency ----


class _Recorder:
    """Exec-stage step that logs ("start"|"end", node) and tracks peak concurrency."""

    def __init__(self, hold=0.05, barrier=None, fail=()):
        self.events, self.fail, self.hold, self.barrier = [], set(fail), hold, barrier
        self.active = self.peak = 0
        self.lock = threading.Lock()
        self.barrier_nodes = ()

    def step(self, call):
        with self.lock:
            self.events.append(("start", call.node))
            self.active += 1
            self.peak = max(self.peak, self.active)
        if self.barrier and call.node in self.barrier_nodes:
            self.barrier.wait(timeout=5)
        time.sleep(self.hold)
        with self.lock:
            self.active -= 1
            self.events.append(("end", call.node))
        from tests.fakes import Step
        return Step(exit_code=1 if call.node in self.fail else 0)

    def agent(self):
        from tests.fakes import ScriptedAgent
        return ScriptedAgent({"exec": self.step})

    def index(self, kind, node_id):
        return self.events.index((kind, node_id))


def _run(tmp, dag_nodes, recorder, mode="parallel", max_parallel=4):
    """Run impl_dag.cmd_run with the given recorder and return status.json."""
    import impl_dag
    out = _build(tmp, dag_nodes, mode)
    monkeypatch = _MonkeyPatcher()
    monkeypatch.setattr(impl_dag, "AGENT", recorder.agent())
    monkeypatch.setenv("IMPL_DAG_PRICING", str(tmp / "pricing.json"))
    monkeypatch.setenv("IMPL_DAG_LEDGER", str(tmp / "ledger.jsonl"))
    monkeypatch.setattr(impl_dag, "MODEL_SOURCE", lambda: ["em", "vm"])
    try:
        impl_dag.cmd_run(_args(out, max_parallel))
    except impl_dag.DagError:
        pass
    finally:
        monkeypatch.restore()
    return json.loads((out / "status.json").read_text())


class _MonkeyPatcher:
    """Minimal monkey-patch helper (no pytest dependency)."""

    def __init__(self):
        self._patches = []

    def setattr(self, obj, name, value):
        old = getattr(obj, name, None)
        setattr(obj, name, value)
        self._patches.append((obj, name, old))

    def setenv(self, key, value):
        import os
        old = os.environ.get(key)
        os.environ[key] = value
        self._patches.append(("env", key, old))

    def restore(self):
        import os
        for obj, name, old in reversed(self._patches):
            if obj == "env":
                if old is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = old
            else:
                setattr(obj, name, old)


# ---- Derive function ----


def derive_dag_scheduler(oracle, tmp):
    """Capture all scheduler scenarios into a single cases dict."""
    cases = {}

    # 1. Dependency order: diamond DAG runs in dependency order
    rec = _Recorder()
    status = _run(tmp / "sc01", DIAMOND, rec)
    cases["dependency_order"] = {
        "node_states": {n: s["state"] for n, s in status["nodes"].items()},
        "a_before_b": rec.index("end", "a") < rec.index("start", "b"),
        "a_before_c": rec.index("end", "a") < rec.index("start", "c"),
        "d_after_b_and_c": rec.index("start", "d") > max(rec.index("end", "b"), rec.index("end", "c")),
    }

    # 2. Serial mode: one node at a time
    rec = _Recorder()
    status = _run(tmp / "sc02", DIAMOND, rec, mode="serial", max_parallel=4)
    cases["serial_mode"] = {
        "all_done": all(s["state"] == "done" for s in status["nodes"].values()),
        "peak_concurrency": rec.peak,
    }

    # 3. max_parallel caps workers
    nodes_abcd = [_node(i) for i in "abcd"]
    rec = _Recorder()
    _run(tmp / "sc03", nodes_abcd, rec, max_parallel=2)
    cases["max_parallel_cap"] = {"peak_concurrency": rec.peak}

    # 4. Failure blocks descendants but sibling runs
    rec = _Recorder(fail=("b",))
    status = _run(tmp / "sc04", DIAMOND, rec)
    states = {n: s["state"] for n, s in status["nodes"].items()}
    cases["failure_blocks_descendants"] = {
        "states": states,
        "d_reason": status["nodes"]["d"].get("reason", ""),
        "d_never_started": ("start", "d") not in rec.events,
    }

    # 5. Blocked propagates transitively
    chain = [_node("a"), _node("b", ["a"]), _node("c", ["b"])]
    rec = _Recorder(fail=("a",))
    status = _run(tmp / "sc05", chain, rec)
    cases["blocked_propagates"] = {
        "states": [status["nodes"][n]["state"] for n in "abc"],
    }

    # 6. Resume of done nodes: seed completed nodes without re-dispatch
    import dag_scheduler
    dispatch_log = []
    state_log = []

    def on_state(node_id, state, **extra):
        state_log.append((node_id, state, extra))
    dag_scheduler.run_dag(
        {"a": {"deps": []}, "b": {"deps": ["a"]}},
        lambda node_id: dispatch_log.append(node_id) or "ok",
        1, on_state,
        completed={"a": "attempt-a"},
    )
    cases["resume_completed"] = {
        "called_nodes": dispatch_log,
        "a_state_transitions": [s for n, s, _ in state_log if n == "a"],
        "b_state_transitions": [s for n, s, _ in state_log if n == "b"],
    }

    # 7. Unrelated overlapping writes rejected by load_dag
    from dag_document import load_dag
    overlap_nodes = [_node("a"), _node("b", ["a"], ["src"]), _node("c", ["a"], ["src/mod.py"])]
    out = _build(tmp / "sc07", overlap_nodes)
    try:
        load_dag(out)
        overlap_error = None
    except Exception as exc:
        overlap_error = str(exc)
    cases["unrelated_overlapping_writes"] = {
        "error_contains": overlap_error,
    }

    # 8. Dependent overlapping writes never overlap in time
    dep_overlap = [_node("b", [], ["src"]), _node("c", ["b"], ["src/mod.py"])]
    rec = _Recorder()
    status = _run(tmp / "sc08", dep_overlap, rec)
    cases["dependent_overlapping_writes"] = {
        "c_state": status["nodes"]["c"]["state"],
        "b_before_c": rec.index("end", "b") < rec.index("start", "c"),
        "peak_concurrency": rec.peak,
    }

    # 9. Scheduler stall raises SchedulerStalled
    import dag_scheduler as ds
    stall_log = []

    def stall_on_state(nid, state, **extra):
        stall_log.append((nid, state, extra))
    try:
        ds.run_dag(
            {"a": {"deps": ["b"]}, "b": {"deps": ["a"]}},
            lambda n: n, 1, stall_on_state,
        )
        stall_result = None
    except ds.SchedulerStalled as exc:
        stall_result = str(exc)
    cases["scheduler_stall"] = {
        "error": stall_result,
    }

    # 10. on_state transitions and on_progress reporting
    import dag_scheduler as ds2
    prog_lines = []
    state_log = []

    def prog_on_state(nid, state, **extra):
        state_log.append([nid, state])
    ds2.run_dag(
        {"a": {"deps": []}},
        lambda n: "ok", 1, prog_on_state,
        on_progress=lambda line, failed=False: prog_lines.append([line, failed]),
    )
    cases["state_and_progress"] = {
        "state_transitions": state_log,
        "progress_lines": prog_lines,
    }

    # Assert critical invariants so a broken scheduler fails loudly.
    # Failure-blocks-only-dependents: sibling (c) ran, descendant (d) did not.
    assert cases["failure_blocks_descendants"]["states"] == {"a": "done", "b": "failed", "c": "done", "d": "blocked"}, (
        f"failure_blocks_descendants: unexpected states {cases['failure_blocks_descendants']['states']}")
    assert cases["failure_blocks_descendants"]["d_never_started"] is True, (
        "failure_blocks_descendants: d was dispatched despite b failing")
    assert cases["blocked_propagates"]["states"] == ["failed", "blocked", "blocked"], (
        f"blocked_propagates: unexpected states {cases['blocked_propagates']['states']}")
    assert cases["dependency_order"]["a_before_b"] is True, "dependency_order: a did not finish before b"
    assert cases["dependency_order"]["d_after_b_and_c"] is True, "dependency_order: d started before b and c finished"
    assert cases["serial_mode"]["peak_concurrency"] == 1, f"serial_mode: peak concurrency was {cases['serial_mode']['peak_concurrency']}"
    assert cases["max_parallel_cap"]["peak_concurrency"] <= 2, f"max_parallel_cap: peak concurrency was {cases['max_parallel_cap']['peak_concurrency']}"
    assert cases["resume_completed"]["called_nodes"] == ["b"], (
        f"resume_completed: unexpected dispatch {cases['resume_completed']['called_nodes']}")
    assert cases["resume_completed"]["a_state_transitions"] == [], (
        "resume_completed: a received state transitions despite being seeded completed")
    assert cases["scheduler_stall"]["error"] is not None, "scheduler_stall: no error raised"
    assert cases["state_and_progress"]["state_transitions"] == [["a", "running"], ["a", "done"]], (
        f"state_and_progress: unexpected transitions {cases['state_and_progress']['state_transitions']}")

    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "dag_scheduler.json",
    "derive": derive_dag_scheduler,
    "project": project,
}