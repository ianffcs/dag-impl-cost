"""Family: run_store — durable identity, dedupe, partial write, replay."""


def derive_run_store(oracle, tmp):
    run_store = oracle.load("run_store")
    cases = {}
    # Identity: begin -> finish -> accept survives a reload; a failed retry is kept.
    store = run_store.RunStore(tmp / "identity")
    store.update(lambda m: m.update({"active_revision": "rev-1"}))
    inputs = {"source": "brief-a"}
    accepted = store.begin_attempt("a", "rev-1", inputs, "model-a")
    (store.attempt_dir(accepted["id"]) / "result.md").write_text("accepted output")
    store.finish_attempt(accepted["id"], "done", {"input_tokens": 10, "cost_usd": 0.02},
                         {"result": "result.md"})
    store.accept_attempt(accepted["id"], "rev-1", inputs)
    failed = store.begin_attempt("a", "rev-1", inputs, "model-b")
    store.finish_attempt(failed["id"], "failed", {"input_tokens": 4, "cost_usd": 0.01},
                         error="execution failed")
    reloaded = run_store.RunStore(tmp / "identity")
    manifest = reloaded.load()
    cases["identity"] = {
        "accepted_node_ids": sorted(manifest["accepted"]),
        "accepted_state": manifest["attempts"][manifest["accepted"]["a"]]["state"],
        "failed_state": manifest["attempts"][failed["id"]]["state"],
        "metrics_rows": [
            {k: row[k] for k in ("node_id", "stage", "input_tokens", "cost_usd")}
            for row in reloaded.metrics()
        ],
    }
    # Dedupe / unresolved-running guard: a second attempt for a running node is refused.
    store2 = run_store.RunStore(tmp / "dedupe")
    running = store2.begin_attempt("node", None, {"input": 1}, "model")
    try:
        store2.begin_attempt("node", None, {"input": 1}, "replacement")
        cases["dedupe"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["dedupe"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    cases["dedupe"]["recover_ids"] = [a["id"] for a in store2.recover()]
    cases["dedupe"]["running_state"] = store2.load()["attempts"][running["id"]]["state"]
    # Partial write: an attempt whose artifact is missing cannot be accepted.
    store3 = run_store.RunStore(tmp / "partial")
    store3.update(lambda m: m.update({"active_revision": "rev-1"}))
    incomplete = store3.begin_attempt("a", "rev-1", {"x": 1}, "model")
    store3.finish_attempt(incomplete["id"], "done", artifacts={"result": "missing.md"})
    try:
        store3.accept_attempt(incomplete["id"], "rev-1", {"x": 1})
        cases["partial_write"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["partial_write"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    # Replay: an obsolete revision cannot be accepted; a new revision clears accepted.
    store4 = run_store.RunStore(tmp / "replay")
    store4.update(lambda m: m.update({"active_revision": "rev-1"}))
    obsolete = store4.begin_attempt("b", "rev-1", {"x": 2}, "model")
    (store4.attempt_dir(obsolete["id"]) / "result.md").write_text("result")
    store4.finish_attempt(obsolete["id"], "done", artifacts={"result": "result.md"})
    store4.update(lambda m: m.update({"active_revision": "rev-2"}))
    try:
        store4.accept_attempt(obsolete["id"], "rev-1", {"x": 2})
        cases["replay"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["replay"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    cases["replay"]["accepted_after_revision_change"] = store4.load()["accepted"]
    cases["replay"]["attempts_retained"] = len(store4.load()["attempts"])
    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "run_store.json",
    "derive": derive_run_store,
    "project": project,
}
