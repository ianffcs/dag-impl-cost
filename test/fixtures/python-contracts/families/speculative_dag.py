"""Family: speculative_dag — promote/reject of speculative candidates."""
import copy


def _reviewed_store(oracle, tmp):
    dag_revisions = oracle.load("dag_revisions")
    run_store = oracle.load("run_store")
    store = run_store.RunStore(tmp)
    dag = {"nodes": [
        {"id": "producer", "brief": "produce", "deps": [], "writes": []},
        {"id": "consumer", "brief": "consume", "deps": ["producer"], "writes": []},
    ]}
    routing = {"dispatch_mode": "serial", "verification_model": "verifier", "decisions": {
        node_id: {"needs_plan": False, "exec_model": f"exec-{node_id}",
                  "time_estimates": {"cost": 15, "fast": 15},
                  "cost_estimate": {"status": "estimated", "usd": 0, "basis": "test"}}
        for node_id in ("producer", "consumer")}}
    bundle = dag_revisions.build_bundle(dag, routing,
                                        {"decision": "accept", "digest": dag_revisions.digest(dag, routing)})
    revision = dag_revisions.RevisionManager(store).activate(bundle, None)
    return store, revision, {node["id"]: node for node in dag["nodes"]}


def derive_speculative_dag(oracle, tmp):
    speculative_dag = oracle.load("speculative_dag")
    cases = {}
    # Reject: an unresolved speculative candidate can be rejected with a reason.
    store, revision, nodes = _reviewed_store(oracle, tmp / "reject")
    candidate = store.begin_attempt("consumer", revision, {}, "exec-consumer", speculative=True)
    result = speculative_dag.SpeculationResolver(store).reject(candidate["id"], "not needed")
    cases["reject"] = result
    cases["reject_record"] = {
        "speculative": store.load()["attempts"][candidate["id"]]["speculative"],
        "rejection_reason": store.load()["attempts"][candidate["id"]]["rejection_reason"],
    }
    # Promote guard: a candidate whose model does not match the reviewed routing is rejected.
    store2, revision2, nodes2 = _reviewed_store(oracle, tmp / "promote")
    candidate2 = _speculative_candidate(store2, revision2, nodes2["producer"], "wrong-model")
    cases["promote_mismatched_model"] = speculative_dag.SpeculationResolver(store2).promote(candidate2["id"])
    # Promote: a matching candidate with a valid payload is accepted.
    store3, revision3, nodes3 = _reviewed_store(oracle, tmp / "promote_ok")
    candidate3 = _speculative_candidate(store3, revision3, nodes3["producer"], "exec-producer")
    (store3.attempt_dir(candidate3["id"]) / "output").mkdir()
    (store3.attempt_dir(candidate3["id"]) / "output" / "source.txt").write_text("payload")
    store3.finish_attempt(candidate3["id"], "done", {}, {"source": "output/source.txt"})
    cases["promote_ok"] = speculative_dag.SpeculationResolver(store3).promote(candidate3["id"])
    cases["promote_ok_accepted"] = sorted(store3.load()["accepted"])
    # Non-speculative attempt cannot be promoted.
    try:
        speculative_dag.SpeculationResolver(store3).promote(candidate3["id"])
        cases["promote_twice"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["promote_twice"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    return cases


def _speculative_candidate(store, revision, reviewed_node, model):
    """Begin a speculative attempt carrying the reviewed node, as Speculator.launch does."""
    return store.begin_attempt(reviewed_node["id"], revision,
                               {"dependencies": {}, "assumptions": {},
                                "reviewed_node": copy.deepcopy(reviewed_node)},
                               model, speculative=True)


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "speculative_dag.json",
    "derive": derive_speculative_dag,
    "project": project,
}
