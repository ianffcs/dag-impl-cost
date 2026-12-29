"""Family: adaptive_dag — scheduler scenarios via scripted in-process fakes.

Reproduces the seven observable flows the oracle exercises in
``tests/test_adaptive_dag.py`` by driving ``adaptive_dag.AdaptiveRunner`` with
scripted executor/proposer/verifier callables defined here (no network, no paid
calls, no live router/judgment model). Each scenario captures the OBSERVABLE outcome as
data: node states/statuses, which nodes were (re)executed vs resumed, attempt
counts, accepted artifact labels, repair-proposal consumption count, and the
final run status.

Scenario map (oracle test -> case):
  (a) success all-nodes                 -> success_all_nodes
  (b) repair-proposal after a failure   -> repair_proposal
  (c) blocked-descendant                -> blocked_descendant
  (d) resume reuses accepted nodes      -> resume_reuses_accepted
  (e) bounded isolated retry, both costs-> isolated_retry
  (f) verifier rejection: proposer once -> verifier_rejection
  (g) legacy accepted attempt (no fp)   -> legacy_accepted_reexecuted

Normalization: the shared policy maps fresh attempt UUIDs to ``<ATTEMPT-UUID>``,
timestamps to ``<TS>``, durations to ``<DURATION>`` and temp paths to ``<TMP>``.
Every attempt id this family exposes is normalized through the shared
``normalize`` (the ``attempt_id``/``accepted_attempt_ids`` key sets), so the
committed fixture is byte-stable. Error text (``failure_key`` is a sha256 of the
error string) is preserved byte-exact.
"""

# A failure key is a sha256 over the error text; it is deterministic and is
# preserved byte-exact (identity/integrity-sensitive), never normalized.
_FAILURE_KEY_LEN = 64


def _reviewed(oracle, dag, ids, parent=None):
    """Build a digest-bound accepted revision bundle, as the oracle tests do."""
    dag_revisions = oracle.load("dag_revisions")
    routing = {"dispatch_mode": "serial", "verification_model": "verifier",
               "decisions": {node_id: {"needs_plan": False, "exec_model": f"exec-{node_id}",
                   "time_estimates": {"cost": 15, "fast": 15},
                   "cost_estimate": {"status": "estimated", "usd": 0, "basis": "test"}}
                   for node_id in ids}}
    return dag_revisions.build_bundle(dag, routing,
        {"decision": "accept", "digest": dag_revisions.digest(dag, routing)}, parent)


def _attempt_states(store):
    """{node_id: [state, ...]} in manifest order, plus the accepted map."""
    manifest = store.load()
    by_node = {}
    for attempt in manifest["attempts"].values():
        by_node.setdefault(attempt["node_id"], []).append(attempt["state"])
    return by_node


def _outcome(store, result, executed):
    """The observable outcome common to every scenario."""
    manifest = store.load()
    accepted = manifest.get("accepted", {})
    return {
        "status": result["status"],
        "attempt_states": _attempt_states(store),
        "attempt_count": len(manifest["attempts"]),
        "accepted_nodes": sorted(accepted),
        "accepted_attempt_ids": [accepted[node] for node in sorted(accepted)],
        "executed_nodes": executed,
        "adaptive_repairs": int(manifest.get("adaptive_repairs", 0)),
        "failure_keys": list(manifest.get("failure_keys", [])),
        "verification_state": (manifest.get("verification") or {}).get("state"),
        "diagnoses": [
            {"node_id": entry["node_id"], "error": entry["error"],
             "affected": entry["diagnosis"]["affected"], "causes": entry["diagnosis"]["causes"]}
            for entry in manifest.get("diagnoses", [])
        ],
    }


def _success_all_nodes(oracle, tmp):
    """(a) Every node executes once and the run verifies done."""
    adaptive_dag = oracle.load("adaptive_dag")
    run_store = oracle.load("run_store")
    dag_revisions = oracle.load("dag_revisions")
    dag = {"nodes": [
        {"id": "producer", "brief": "produce", "deps": [], "writes": []},
        {"id": "consumer", "brief": "consume", "deps": ["producer"], "writes": []},
    ]}
    store = run_store.RunStore(tmp)
    dag_revisions.RevisionManager(store).activate(_reviewed(oracle, dag, ["producer", "consumer"]), None)
    executed = []

    def executor(node, inputs, attempt_dir):
        executed.append(node["id"])
        (attempt_dir / "result.txt").write_text(node["id"])
        return {"artifacts": {"result": "result.txt"}, "metrics": {}}

    result = adaptive_dag.AdaptiveRunner(
        store, executor,
        lambda *args: {"implemented": True, "evidence": "fresh", "issues": []}).run()
    outcome = _outcome(store, result, executed)
    outcome["execution_order"] = list(executed)
    return outcome


def _repair_proposal(oracle, tmp):
    """(b) A failed node triggers one repair proposal, then the run verifies done.

    The proposer is invoked exactly once; the diagnosis names the failed node
    and its descendant; the repaired bundle re-executes both nodes.
    """
    adaptive_dag = oracle.load("adaptive_dag")
    run_store = oracle.load("run_store")
    dag_revisions = oracle.load("dag_revisions")
    dag = {"nodes": [
        {"id": "producer", "brief": "produce", "deps": [], "writes": []},
        {"id": "consumer", "brief": "consume", "deps": ["producer"], "writes": []},
    ]}
    store = run_store.RunStore(tmp)
    dag_revisions.RevisionManager(store).activate(_reviewed(oracle, dag, ["producer", "consumer"]), None)
    calls = {"producer": 0}
    proposer_calls = []

    def executor(node, inputs, attempt_dir):
        calls[node["id"]] = calls.get(node["id"], 0) + 1
        if node["id"] == "producer" and calls[node["id"]] == 1:
            raise RuntimeError("deterministic bad output")
        (attempt_dir / "result.txt").write_text(node["id"])
        return {"artifacts": {"result": "result.txt"}, "metrics": {}}
    executor.isolated = True

    def proposer(event, active, snapshot):
        proposer_calls.append({"kind": event["kind"], "node_id": event["node_id"],
                               "affected": event["diagnosis"]["affected"]})
        repaired = {"nodes": [dict(node) for node in active["dag"]["nodes"]]}
        repaired["nodes"][0]["brief"] = "produce with repair"
        return _reviewed(oracle, repaired, ["producer", "consumer"], parent=active["id"])

    result = adaptive_dag.AdaptiveRunner(
        store, executor,
        lambda active, accepted, attempt_dir: {"implemented": True, "evidence": "fresh", "issues": []},
        proposer, max_repairs=1, max_attempts=1, max_total_attempts=4).run()
    outcome = _outcome(store, result, sorted(calls))
    outcome["proposer_calls"] = proposer_calls
    outcome["exec_calls"] = dict(calls)
    outcome["verification_implemented"] = (store.load().get("verification") or {}).get("implemented")
    return outcome


def _blocked_descendant(oracle, tmp):
    """(c) A producer failure blocks only its dependents; the run fails.

    With no proposer, the failure is terminal: the producer fails, the consumer
    is never dispatched (blocked), and the run status is failed.
    """
    adaptive_dag = oracle.load("adaptive_dag")
    run_store = oracle.load("run_store")
    dag_revisions = oracle.load("dag_revisions")
    dag = {"nodes": [
        {"id": "producer", "brief": "produce", "deps": [], "writes": []},
        {"id": "consumer", "brief": "consume", "deps": ["producer"], "writes": []},
    ]}
    store = run_store.RunStore(tmp)
    dag_revisions.RevisionManager(store).activate(_reviewed(oracle, dag, ["producer", "consumer"]), None)
    executed = []

    def executor(node, inputs, attempt_dir):
        executed.append(node["id"])
        raise RuntimeError("deterministic bad output")
    executor.isolated = True

    result = adaptive_dag.AdaptiveRunner(
        store, executor,
        lambda *args: {"implemented": True, "evidence": "fresh", "issues": []},
        max_repairs=0, max_attempts=1, max_total_attempts=4).run()
    outcome = _outcome(store, result, executed)
    outcome["execution_order"] = list(executed)
    return outcome


def _resume_reuses_accepted(oracle, tmp):
    """(d) A second run reuses accepted nodes without re-executing them."""
    adaptive_dag = oracle.load("adaptive_dag")
    run_store = oracle.load("run_store")
    dag_revisions = oracle.load("dag_revisions")
    dag = {"nodes": [
        {"id": "consumer", "brief": "consumer", "deps": ["producer"], "writes": []},
        {"id": "producer", "brief": "producer", "deps": [], "writes": []},
    ]}
    store = run_store.RunStore(tmp)
    dag_revisions.RevisionManager(store).activate(_reviewed(oracle, dag, ["consumer", "producer"]), None)
    calls = []

    def executor(node, inputs, attempt_dir):
        calls.append(node["id"])
        (attempt_dir / "result.txt").write_text(node["id"])
        return {"artifacts": {"result": "result.txt"}, "metrics": {}}

    verifier = lambda *args: {"implemented": True, "evidence": "fresh", "issues": []}
    first = adaptive_dag.AdaptiveRunner(store, executor, verifier).run()
    second = adaptive_dag.AdaptiveRunner(store, executor, verifier).run()
    return {
        "first_status": first["status"],
        "second_status": second["status"],
        "execution_order": list(calls),
        "attempt_count": len(store.load()["attempts"]),
    }


def _isolated_retry(oracle, tmp):
    """(e) An isolated transient retry is bounded and records both costs.

    The first attempt fails with a RetryableError carrying input_tokens=3; the
    second succeeds with output_tokens=2. Both exec attempts and the verify
    attempt are recorded, with the failed attempt's input tokens preserved.
    """
    adaptive_dag = oracle.load("adaptive_dag")
    run_store = oracle.load("run_store")
    dag_revisions = oracle.load("dag_revisions")
    dag = {"nodes": [{"id": "a", "brief": "A", "deps": [], "writes": []}]}
    store = run_store.RunStore(tmp)
    dag_revisions.RevisionManager(store).activate(_reviewed(oracle, dag, ["a"]), None)
    calls = {"n": 0}

    def executor(node, inputs, attempt_dir):
        calls["n"] += 1
        if calls["n"] == 1:
            exc = adaptive_dag.RetryableError("temporary")
            exc.metrics = {"input_tokens": 3}
            raise exc
        (attempt_dir / "result.txt").write_text("ok")
        return {"artifacts": {"result": "result.txt"}, "metrics": {"output_tokens": 2}}
    executor.isolated = True

    result = adaptive_dag.AdaptiveRunner(
        store, executor,
        lambda *args: {"implemented": True, "evidence": "fresh", "issues": []},
        max_attempts=2, max_total_attempts=3).run()
    metrics = store.metrics()
    return {
        "status": result["status"],
        "exec_calls": calls["n"],
        "metric_states": [metric["state"] for metric in metrics],
        "first_attempt_input_tokens": metrics[0]["input_tokens"],
        "attempt_count": len(store.load()["attempts"]),
    }


def _verifier_rejection(oracle, tmp):
    """(f) A repeated verifier rejection does not re-invoke the proposer.

    Two runs both end rejected with the same verdict; the proposer is invoked
    exactly once and only one failure key is recorded.
    """
    adaptive_dag = oracle.load("adaptive_dag")
    run_store = oracle.load("run_store")
    dag_revisions = oracle.load("dag_revisions")
    dag = {"nodes": [{"id": "a", "brief": "A", "deps": [], "writes": []}]}
    store = run_store.RunStore(tmp)
    dag_revisions.RevisionManager(store).activate(_reviewed(oracle, dag, ["a"]), None)

    def executor(node, inputs, attempt_dir):
        (attempt_dir / "result.txt").write_text("ok")
        return {"artifacts": {"result": "result.txt"}, "metrics": {}}
    executor.isolated = True
    calls = {"proposer": 0}

    def proposer(*args):
        calls["proposer"] += 1

    verifier = lambda *args: {"implemented": False, "evidence": "same rejection", "issues": ["issue"]}
    statuses = []
    for _ in range(2):
        statuses.append(adaptive_dag.AdaptiveRunner(
            store, executor, verifier, proposer,
            max_repairs=2, max_total_attempts=5).run()["status"])
    return {
        "statuses": statuses,
        "proposer_calls": calls["proposer"],
        "failure_key_count": len(store.load()["failure_keys"]),
        "verification_state": (store.load().get("verification") or {}).get("state"),
    }


def _legacy_accepted_reexecuted(oracle, tmp):
    """(g) A legacy accepted attempt without fingerprints is re-executed."""
    adaptive_dag = oracle.load("adaptive_dag")
    run_store = oracle.load("run_store")
    dag_revisions = oracle.load("dag_revisions")
    dag = {"nodes": [{"id": "a", "brief": "A", "deps": [], "writes": []}]}
    store = run_store.RunStore(tmp)
    dag_revisions.RevisionManager(store).activate(_reviewed(oracle, dag, ["a"]), None)
    calls = {"n": 0}

    def executor(node, inputs, attempt_dir):
        calls["n"] += 1
        (attempt_dir / "result.txt").write_text(str(calls["n"]))
        return {"artifacts": {"result": "result.txt"}, "metrics": {}}

    verifier = lambda *args: {"implemented": True, "evidence": "fresh", "issues": []}
    first = adaptive_dag.AdaptiveRunner(store, executor, verifier).run()

    def strip_fingerprint(manifest):
        for attempt in manifest["attempts"].values():
            attempt.pop("artifact_hashes", None)
    store.update(strip_fingerprint)
    second = adaptive_dag.AdaptiveRunner(store, executor, verifier).run()
    return {
        "first_status": first["status"],
        "second_status": second["status"],
        "exec_calls": calls["n"],
        "attempt_count": len(store.load()["attempts"]),
    }


def derive_adaptive_dag(oracle, tmp):
    cases = {}
    cases["success_all_nodes"] = _success_all_nodes(oracle, tmp / "success")
    cases["repair_proposal"] = _repair_proposal(oracle, tmp / "repair")
    cases["blocked_descendant"] = _blocked_descendant(oracle, tmp / "blocked")
    cases["resume_reuses_accepted"] = _resume_reuses_accepted(oracle, tmp / "resume")
    cases["isolated_retry"] = _isolated_retry(oracle, tmp / "retry")
    cases["verifier_rejection"] = _verifier_rejection(oracle, tmp / "reject")
    cases["legacy_accepted_reexecuted"] = _legacy_accepted_reexecuted(oracle, tmp / "legacy")

    # Assert every scenario produced its expected terminal status, so a broken
    # oracle flow fails loudly here rather than capturing a wrong value.
    expected_status = {
        "success_all_nodes": "done",
        "repair_proposal": "done",
        "blocked_descendant": "failed",
        "resume_reuses_accepted": None,  # checked via first/second below
        "isolated_retry": "done",
        "verifier_rejection": None,      # checked via statuses below
        "legacy_accepted_reexecuted": None,
    }
    for case, status in expected_status.items():
        if status is not None:
            assert cases[case]["status"] == status, (
                f"{case}: expected status {status!r}, got {cases[case]['status']!r}")
    assert cases["resume_reuses_accepted"]["first_status"] == "done"
    assert cases["resume_reuses_accepted"]["second_status"] == "done"
    assert cases["verifier_rejection"]["statuses"] == ["rejected", "rejected"]
    assert cases["legacy_accepted_reexecuted"]["first_status"] == "done"
    assert cases["legacy_accepted_reexecuted"]["second_status"] == "done"
    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "adaptive_dag.json",
    "derive": derive_adaptive_dag,
    "project": project,
}
