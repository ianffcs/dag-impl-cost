"""Family: observability/events — outbox append, dedupe, lock parity."""


def derive_observability_events(oracle, tmp):
    obsevents = oracle.load("observability.events")
    cases = {}
    # Deterministic identity: event_id is UUID v5 over the fixed namespace.
    cases["deterministic_event_id"] = {
        "run_started": str(obsevents.deterministic_event_id("run:feat-1:started")),
        "run_completed": str(obsevents.deterministic_event_id("run:feat-1:completed")),
        "node_started": str(obsevents.deterministic_event_id("node:feat-1:a:started")),
    }
    # Envelope shape and sanitization.
    envelope = obsevents.build_envelope("run:feat-1:started", "run-uuid", "user-1",
                                        "run:feat-1:started", {"feature_id": "feat-1"}, sequence_number=0)
    cases["envelope_keys"] = sorted(envelope)
    cases["envelope_identity"] = {k: envelope[k] for k in
                                  ("schema_version", "event_id", "fact_key", "event_type", "run_id", "user_id",
                                   "sequence_number", "payload")}
    cases["sanitize_payload"] = obsevents.sanitize_payload({
        "feature_id": "feat-1", "prompt": "secret prompt", "api_key": "sk-123",
        "input_tokens": 5, "nested": {"stderr": "log", "keep": "ok"},
    })
    # Append + dedupe: identical fact is a no-op; conflicting fact is refused.
    outbox = tmp / "outbox"
    seq1 = obsevents.emit_event(outbox, "run:feat-1:started", "run-uuid", "user-1",
                                "run:feat-1:started", {"feature_id": "feat-1"})
    seq2 = obsevents.emit_event(outbox, "run:feat-1:started", "run-uuid", "user-1",
                                "run:feat-1:started", {"feature_id": "feat-1"})
    events = obsevents.read_events(outbox)
    cases["append_dedupe"] = {
        "first_sequence": seq1,
        "duplicate_sequence": seq2,
        "event_count": len(events),
        "sequence_numbers": [e["sequence_number"] for e in events],
    }
    try:
        obsevents.emit_event(outbox, "run:feat-1:started", "run-uuid", "user-1",
                             "run:feat-1:started", {"feature_id": "different"})
        cases["conflicting_fact"] = {"expected_error": None}
    except Exception as exc:  # noqa: BLE001
        cases["conflicting_fact"] = {"expected_error_type": type(exc).__name__,
                                     "message_prefix": str(exc).split(":")[0]}
    # Reconcile: a missing known fact is emitted; an existing one is skipped.
    outbox2 = tmp / "outbox2"
    emitted = obsevents.reconcile_events(outbox2, [
        {"fact_key": "node:feat-1:a:started", "event_type": "node:feat-1:a:started",
         "run_id": "run-uuid", "user_id": "user-1", "payload": {"node_id": "a"}},
    ])
    cases["reconcile"] = {
        "emitted_count": len(emitted),
        "emitted_sequence": [e["sequence_number"] for e in emitted],
        "read_count": len(obsevents.read_events(outbox2)),
    }
    return cases


def project(fixture, derived):
    return derived


FAMILY = {
    "fixture": "observability_events.json",
    "derive": derive_observability_events,
    "project": project,
}
