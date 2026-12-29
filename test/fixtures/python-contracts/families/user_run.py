"""Family: observability/user_run — identity flows, idempotency, recovery.

Reproduces the identity-map lifecycle the oracle exercises in
``tests/test_observability_user_run.py`` by driving
``observability.user_run`` in-process (no network, no paid calls). Each
scenario captures the OBSERVABLE outcome as data: record shape, idempotency
behaviour, identity-map persistence, find/update/reconcile operations, outbox
directory resolution, concurrent-retry determinism, and backward compatibility.

Scenario map (oracle test -> case):
  (a) create_user_run produces a valid record     -> create_valid_record
  (b) same (user_id, request_id) returns existing  -> idempotent_creation
  (c) different user, same request -> distinct     -> different_user_distinct
  (d) identity map persists across "restart"       -> identity_map_persistence
  (e) find by request id returns existing          -> find_by_request_id
  (f) find nonexistent returns None                -> find_nonexistent
  (g) update_user_run_status                       -> update_status
  (h) update nonexistent raises UserRunError       -> update_nonexistent_error
  (i) default outbox_dir                           -> outbox_dir_default
  (j) explicit outbox_dir override                 -> outbox_dir_explicit
  (k) concurrent retry same pair                   -> concurrent_retry
  (l) identity-map recovery from scan              -> identity_map_recovery
  (m) reconcile removes stale entries              -> reconcile_removes_stale
  (n) no extra directory on retry                  -> no_extra_directory_on_retry

Normalization: the shared policy maps fresh UUIDs (run_id) to
``<ATTEMPT-UUID>`` (via the ``attempt_id``/``accepted_attempt_ids`` key set),
timestamps (created_at) to ``<TS>``, and temp paths to ``<TMP>``. The error
message text from ``UserRunError`` is preserved byte-exact (it is a contract
value). Identity-map key structure (``"user_id::request_id"``) is preserved
byte-exact.
"""
import threading


def _normalize_record(record):
    """Return a copy of a user-run record with nondeterministic fields replaced
    by sentinels.

    run_id       -> <ATTEMPT-UUID>  (fresh per run)
    created_at   -> <TS>            (wall-clock timestamp)
    outbox_dir   -> <TMP>/.../<ATTEMPT-UUID>/.observability  (temp path + UUID)
    All other fields are preserved byte-exact.
    """
    import re as _re

    from ._shared import ATTEMPT_UUID, TMP, TS
    outbox = record.get("outbox_dir", "")
    # Normalise the UUID in the outbox_dir path.
    outbox = _re.sub(
        r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
        ATTEMPT_UUID, outbox)
    outbox = _re.sub(r"/tmp/[A-Za-z0-9_-]+", TMP, outbox)
    return {
        "schema_version": record["schema_version"],
        "run_id": ATTEMPT_UUID,
        "user_id": record["user_id"],
        "request_id": record["request_id"],
        "created_at": TS,
        "status": record["status"],
        "outbox_dir": outbox,
    }


def _normalize_run_id(run_id):
    """Replace a UUID run_id with the sentinel."""
    from ._shared import ATTEMPT_UUID
    return ATTEMPT_UUID


def derive_user_run(oracle, tmp):
    obsuser = oracle.load("observability.user_run")
    cases = {}

    # (a) create_user_run produces a valid record
    r1 = obsuser.create_user_run(str(tmp / "a"), "user-1", "req-1")
    cases["create_valid_record"] = _normalize_record(r1)

    # (b) same (user_id, request_id) returns existing (idempotency)
    r2a = obsuser.create_user_run(str(tmp / "b"), "user-1", "req-1")
    r2b = obsuser.create_user_run(str(tmp / "b"), "user-1", "req-1")
    cases["idempotent_creation"] = {
        "run_id_match": r2a["run_id"] == r2b["run_id"],
        "created_at_match": r2a["created_at"] == r2b["created_at"],
    }

    # (c) different user, same request_id -> distinct run
    r3 = obsuser.create_user_run(str(tmp / "c"), "user-2", "req-1")
    cases["different_user_distinct"] = {
        "run_id_distinct": r1["run_id"] != r3["run_id"],
    }

    # (d) identity map persists across simulated restart
    r4 = obsuser.create_user_run(str(tmp / "d"), "user-1", "req-1")
    r5 = obsuser.create_user_run(str(tmp / "d"), "user-1", "req-1")
    cases["identity_map_persistence"] = {
        "run_id_match": r4["run_id"] == r5["run_id"],
    }

    # (e) find by request id returns existing
    r6 = obsuser.create_user_run(str(tmp / "e"), "user-1", "req-1")
    found = obsuser.find_user_run_by_request_id(str(tmp / "e"), "user-1", "req-1")
    cases["find_by_request_id"] = {
        "found": found is not None,
        "run_id_match": found["run_id"] == r6["run_id"],
    }

    # (f) find nonexistent returns None
    found2 = obsuser.find_user_run_by_request_id(str(tmp / "f"), "user-1", "req-nonexistent")
    cases["find_nonexistent"] = {"found": found2 is None}

    # (g) update_user_run_status
    r7 = obsuser.create_user_run(str(tmp / "g"), "user-1", "req-1")
    updated = obsuser.update_user_run_status(str(tmp / "g"), r7["run_id"], "running")
    cases["update_status"] = {
        "old_status": r7["status"],
        "new_status": updated["status"],
    }

    # (h) update nonexistent raises UserRunError
    try:
        obsuser.update_user_run_status(str(tmp / "h"), "nonexistent-run-id", "running")
        cases["update_nonexistent_error"] = {"error_type": None}
    except Exception as exc:
        cases["update_nonexistent_error"] = {
            "error_type": type(exc).__name__,
            "message_prefix": str(exc).split(":")[0],
        }

    # (i) default outbox_dir
    r8 = obsuser.create_user_run(str(tmp / "i"), "user-1", "req-1")
    cases["outbox_dir_default"] = {
        "outbox_dir_suffix": r8["outbox_dir"].endswith("/.observability"),
    }

    # (j) explicit outbox_dir override
    explicit = str(tmp / "j" / "custom-outbox")
    r9 = obsuser.create_user_run(str(tmp / "j"), "user-1", "req-1", explicit_outbox_dir=explicit)
    cases["outbox_dir_explicit"] = {
        "outbox_dir": r9["outbox_dir"],
    }

    # (k) concurrent retry same pair
    root_k = str(tmp / "k")
    results_k = []
    lock_k = threading.Lock()

    def create_k():
        try:
            r = obsuser.create_user_run(root_k, "user-1", "concurrent-req")
            with lock_k:
                results_k.append(r)
        except Exception as exc:
            with lock_k:
                results_k.append(exc)

    threads = [threading.Thread(target=create_k) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    run_ids_k = [r["run_id"] for r in results_k if isinstance(r, dict)]
    cases["concurrent_retry"] = {
        "thread_count": len(run_ids_k),
        "unique_run_ids": len(set(run_ids_k)),
    }

    # (l) identity-map recovery from scan (map lost, new run created)
    root_l = str(tmp / "l")
    r10 = obsuser.create_user_run(root_l, "user-1", "req-1")
    import pathlib
    identity_map_path = pathlib.Path(root_l) / ".observability" / "identity-map.json"
    identity_map_path.unlink()
    r11 = obsuser.create_user_run(root_l, "user-1", "req-1")
    old_run_path = obsuser.user_run_path(root_l, r10["run_id"])
    cases["identity_map_recovery"] = {
        "run_id_distinct": r10["run_id"] != r11["run_id"],
        "old_run_file_exists": old_run_path.is_file(),
    }

    # (m) reconcile removes stale entries
    root_m = str(tmp / "m")
    obsuser.create_user_run(root_m, "user-1", "req-1")
    obsuser.create_user_run(root_m, "user-2", "req-2")
    identity_map = obsuser._read_identity_map(root_m)
    identity_map["stale::key"] = "stale-run-id"
    obsuser._write_identity_map(root_m, identity_map)
    reconciled = obsuser.reconcile_identity_map(root_m)
    cases["reconcile_removes_stale"] = {
        "stale_key_present": "stale::key" in reconciled,
        "entry_count": len(reconciled),
    }

    # (n) no extra directory on retry
    root_n = str(tmp / "n")
    r12 = obsuser.create_user_run(root_n, "user-1", "req-retry")
    r13 = obsuser.create_user_run(root_n, "user-1", "req-retry")
    run_dirs = [d for d in pathlib.Path(root_n).iterdir()
                if d.is_dir() and not d.name.startswith(".")]
    cases["no_extra_directory_on_retry"] = {
        "run_id_match": r12["run_id"] == r13["run_id"],
        "run_dir_count": len(run_dirs),
    }

    # Assert idempotency invariants so a broken flow fails loudly.
    assert cases["idempotent_creation"]["run_id_match"] is True
    assert cases["different_user_distinct"]["run_id_distinct"] is True
    assert cases["no_extra_directory_on_retry"]["run_dir_count"] == 1
    assert cases["concurrent_retry"]["unique_run_ids"] == 1

    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "user_run.json",
    "derive": derive_user_run,
    "project": project,
}