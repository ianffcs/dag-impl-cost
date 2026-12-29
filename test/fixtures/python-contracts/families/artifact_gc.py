"""Family: artifact_gc — retention removal sets."""


def derive_artifact_gc(oracle, tmp):
    artifact_gc = oracle.load("artifact_gc")
    run_store = oracle.load("run_store")
    cases = {}

    def setup(name):
        store = run_store.RunStore(tmp / name)
        store.update(lambda m: m.update(active_revision="r1", revisions=[{"id": "r1"}]))
        return store

    def finish(store, node, *, inputs=None, data=b"payload", state="done"):
        rec = store.begin_attempt(node, "r1", inputs or {}, "model")
        path = store.attempt_dir(rec["id"]) / "result.txt"
        path.write_bytes(data)
        store.finish_attempt(rec["id"], state,
                             {"duration_seconds": 2, "input_tokens": 3, "cost_usd": 0.4},
                             {"result": "result.txt"})
        return rec["id"], path

    import datetime

    def old_finished(store, attempt_id):
        old = (datetime.datetime.now(datetime.UTC) - datetime.timedelta(hours=2)).isoformat()
        store.update(lambda m: m["attempts"][attempt_id].update(finished_at=old))

    # Retention: only terminal, unpinned, past-grace attempts are reclaimable.
    store = setup("retention")
    producer, producer_path = finish(store, "a")
    store.accept_attempt(producer, "r1", {})
    consumer, consumer_path = finish(store, "b", inputs={"dependencies": {"a": producer}})
    store.accept_attempt(consumer, "r1", {"dependencies": {"a": producer}})
    live = store.begin_attempt("live", "r1", {}, "model")["id"]
    live_path = store.attempt_dir(live) / "partial.txt"
    live_path.write_text("live")
    verifier, verifier_path = finish(store, "verify", inputs={"accepted": {"a": producer, "b": consumer}})
    store.update(lambda m: m.update(verification={"attempt_id": verifier, "accepted": {"a": producer, "b": consumer},
                                                  "revision_id": "r1", "state": "passed"}))
    discarded, discarded_path = finish(store, "retry")
    old_finished(store, discarded)
    dry = artifact_gc.ArtifactCollector(store).collect(grace_seconds=3600, dry_run=True)
    cases["retention_dry_run"] = {
        "dry_run": dry["dry_run"],
        "reclaimable_attempts": dry["reclaimable_attempts"],
        "reclaimed_attempts": dry["reclaimed_attempts"],
        "deleted_files": dry["deleted_files"],
        "discarded_payload_exists": discarded_path.exists(),
    }
    applied = artifact_gc.ArtifactCollector(store).collect(grace_seconds=3600, dry_run=False)
    cases["retention_apply"] = {
        "dry_run": applied["dry_run"],
        "reclaimed_attempts": applied["reclaimed_attempts"],
        "discarded_payload_exists": discarded_path.exists(),
        "pinned_payloads_exist": [producer_path.exists(), consumer_path.exists(),
                                  live_path.exists(), verifier_path.exists()],
    }
    # Corrupt root fails before any delete.
    store2 = setup("corrupt")
    target, target_path = finish(store2, "target")
    old_finished(store2, target)
    store2.update(lambda m: m["attempts"][target].update(inputs={"dependencies": {"bad": "../escape"}}))
    try:
        artifact_gc.ArtifactCollector(store2).collect(grace_seconds=0, dry_run=False)
        cases["corrupt_root"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["corrupt_root"] = {"expected_error_type": type(exc).__name__,
                                 "message_prefix": str(exc).split(":")[0]}
    cases["corrupt_root"]["target_payload_exists"] = target_path.exists()
    # Grace boundary: a fresh terminal attempt is not reclaimable.
    store3 = setup("grace")
    old, old_path = finish(store3, "old")
    fresh, fresh_path = finish(store3, "fresh")
    old_finished(store3, old)
    summary = artifact_gc.ArtifactCollector(store3).collect(grace_seconds=3600, dry_run=False)
    cases["grace"] = {
        "reclaimed_attempts": summary["reclaimed_attempts"],
        "old_payload_exists": old_path.exists(),
        "fresh_payload_exists": fresh_path.exists(),
    }
    # Invalid grace is a ValueError.
    try:
        artifact_gc.ArtifactCollector(store3).collect(grace_seconds=-1)
        cases["invalid_grace"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["invalid_grace"] = {"expected_error": f"{type(exc).__name__}: {exc}"}
    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "artifact_gc.json",
    "derive": derive_artifact_gc,
    "project": project,
}
