# Observability: durable user runs

This document covers the durable, idempotent user-run creation path
(`observability.user-runs/create-user-run!`) introduced for OBS-08. It
complements the subsystem overview in the repository `README.md`.

OBS-08 end-to-end acceptance now passes locally: the live scenario
(`scripts/obs08_scenario.clj`, run via `mise run integration`) exercises the
full pipeline against real Kafka, Schema Registry and Postgres, including the
external-process restart/replay and the final `local` user-run handoff. The
feature is still pending independent verification. This document describes the
implemented behavior and the measured scenario evidence.

## Identity

The repository's **unique `request_id` is the identity**. The run id is the
UUID **persisted by the database** on the first insert:

- On a fresh insert, the run id is the UUID generated for that insert.
- On a duplicate race (two callers with the same `request_id`), the
  repository returns the already-persisted record; the caller adopts that
  persisted run and its UUID.

Every artifact converges on the persisted UUID: `user-run.json`, the outbox
event, and the `create_user_run` MCP response all report the same run id.
The uniqueness constraint remains on `request_id` alone — it is **not**
widened to `(user_id, request_id)`.

A request whose `user_id` conflicts with the persisted run's user is rejected
consistently with `{:code :conflicting-user-id}` and no new artifacts are
written.

## Durable file layout

When the system is built with a durable root, creation writes:

```
<root>/<run-id>/user-run.json
<root>/<run-id>/.observability/outbox.jsonl
<root>/.locks/<sanitized-request-id>.lock
```

`user-run.json` is the run record:

```json
{
  "schema_version": 1,
  "run_id": "uuid",
  "user_id": "local",
  "request_id": "req-1",
  "created_at": "2026-11-13T12:00:00Z",
  "status": "created"
}
```

`outbox.jsonl` holds one deterministic `run:created` event per run, conforming
to the shared `observability.events/OutboxLine` contract (the same contract
the Python outbox uses). It routes to the `:run-lifecycle` topic via
`events/classify-event-type`.

## Idempotency mechanism

1. **Process-safe lock.** Creation acquires an exclusive lock keyed on the
   sanitized `request_id` (`<root>/.locks/<request-id>.lock`) before touching
   the repository. Two concurrent calls therefore serialize; the loser sees
   the winner's persisted run.
2. **Persisted-run adoption.** If a run already exists for the `request_id`,
   it is returned (`:created? false`) rather than re-created. If the insert
   lost a race, the returned persisted run is adopted.
3. **Atomic writes.** `user-run.json` is written with a temp file + atomic
   rename, so a reader never observes a partial record.
4. **Deterministic event id.** The `run:created` event id is derived from the
   persisted run id via a name-based UUID (`UUID/nameUUIDFromBytes` over a
   fixed namespace plus the run id). The same run always yields the same
   event id, and the append is skipped when the event is already present, so
   a retry never appends a duplicate creation event.
5. **Crash reconciliation.** A crash after the database insert but before the
   files are written leaves the run persisted with no (or partial) files. A
   retry finds the existing run and completes the missing files — both writes
   are idempotent.
6. **Honest failures.** A file-write failure returns
   `{:ok? false :errors {:code :durable-write-failed ...}}`; it is never
   reported as success. The retry after the failure converges to complete
   files.

## Result shape

`create-user-run!` returns:

```clojure
{:ok? true  :run <UserRun> :created? <bool> :out-dir <dir>}  ; durable
{:ok? true  :run <UserRun> :created? <bool>}                 ; DB-only
{:ok? false :errors <error-map>}                             ; invalid/conflict/write failure
```

`out_dir` is the real created directory path (`<root>/<run-id>`). The
`create_user_run` operation result schema (`operations/CreateResult`) carries
`:out-dir` as an optional key, so existing consumers that ignore it are
unaffected.

## Wiring

Durable writes are opt-in:

- The system builder wires a real `observability.filesystem/real-filesystem`
  adapter and the `:user-run-root` when the config carries `:user-run/root`.
- Without `:user-run/root` (or without a `:filesystem` adapter in the
  system), creation is DB-only and no `:out-dir` is returned. Deterministic
  fake tests inject `observability.fakes/fake-filesystem` and stay
  deterministic.

## Verification

Focused regressions live in `test/observability/user_runs_test.clj` and cover:
retry-after-success convergence with exactly one creation event; restart
between calls; two concurrent creations converging on the persisted UUID with
no duplicate events; DB row and files agreeing; `out_dir` present in the
registry result; conflicting `user_id` rejection; crash-after-DB-before-files
reconciliation; write-failure honest error plus retry convergence; and the
deterministic event id.

## Lifecycle: ready, start, stop, restart

This section documents the lifecycle contracts the operational entrypoint
(`observability.core/start-application`, `wait-for-ready`) relies on.

### Bounded consumer close

`observability.consumer/poll-loop!` closes its consumer in a `finally` block
with an **explicit `java.time.Duration`** (`:close-timeout-ms`, default 5000 ms)
that is **strictly shorter than the async worker's join budget** (10 s in
`observability.system/async-worker` via `start-consumer!` /
`start-rollup-consumer!`). A consumer that cannot complete a graceful close —
for example because the broker is unreachable — therefore returns within the
budget instead of blocking up to Kafka's 30 s default and making the worker
join time out.

The close path is defensive:

- A pending interrupt (set when the worker thread was interrupted on stop) is
  cleared before `consumer.close` runs, so close completes rather than throwing
  `InterruptedException` and leaking the consumer. The interrupt is re-asserted
  by the worker's step function after `poll-loop!` returns, so the async loop
  still terminates.
- Close failures are caught and logged (`WARN: consumer close failed:`) — they
  never abort the remaining teardown.
- The system close remains **reverse-order, idempotent, and attempt-all**:
  every component's close is attempted even if an earlier one throws, and
  failures are aggregated.

### External-process restart and duplicate replay

The live scenario (`scripts/obs08_scenario.clj`) proves restart at the
**process** level, not merely by rebuilding components inside one JVM. The
scenario controller launches and owns an EXTERNAL application JVM, asserts
exactly ONE app JVM per phase (matched by a unique
`-Dobs08.scenario.id=<run-id>-<phase>` marker, never a broad `pkill`), stops
that PID, and starts a NEW PID with the **same** application id, state dir and
consumer group ids. It then asserts:

- a deliberately broker-ACKNOWLEDGED-but-not-yet-projected event (written to
  the durable outbox while phase 1 runs, acknowledged by the publisher
  checkpoint) survives the restart and is projected **exactly once**;
- the post-restart Postgres state equals the **expected** state (the pending
  event changes node-a's accepted head, so node-a accepted drops to `0` and
  the run/user accepted drop to `0.02`) — a quiet-time row-equality check
  alone would not catch a lost or duplicated pending event;
- an explicit replay of the known golden fixtures produces **no duplicate DB
  effects** (raw event and attempt-fact counts unchanged) and **no rollup
  change**.

### read_committed consumer isolation

`observability.consumer/consumer-config` sets `isolation.level=read_committed`
on the raw-fact consumers. The rollup topic is produced by the Kafka Streams
topology under `exactly_once_v2` (transactional writes); a `read_uncommitted`
consumer (the Kafka default) can observe records from a transaction that is
later ABORTED — e.g. a Streams task that failed and was re-processed — and
would project them into Postgres. `read_committed` filters
aborted-transaction records so only committed output reaches the database
projection. Regression: `test/observability/consumer_test.clj`
(`consumer-config-reads-committed`).

### Same-state restart

`observability.streams` closes `KafkaStreams` and **joins the close** before
returning, so the state directory lock is fully released before a restart.
Restarting with the **same application id, state directory, and group ids**
therefore succeeds — one application JVM at a time can re-open the same state
directory and report ready again. The historical failure
`Unable to initialize state, multiple instances same state directory` is
fixed at the close path, not by changing the application id.

### RUNNING-only readiness

`observability.health` reports the Streams component healthy **only when the
`KafkaStreams` state is `RUNNING`**. A `REBALANCING` state is reported as
`:error` (not ready). The Java `KafkaStreams$State` enum is normalized to a
lower-case keyword (`RUNNING` → `:running`, `REBALANCING` → `:rebalancing`) at
the health boundary so the result conforms to the `HealthResult` schema.

Consumer-group health uses the group-specific
`ListConsumerGroupOffsetsResult.partitionsToOffsetAndMetadata(group-id)` API.
A group with **no committed offsets** (empty or unqueryable) is reported as
`:unknown` → `:error`; it is **never** faked as `0`-lag healthy. `:unknown`
never maps to `:ok`.

### Single-broker transaction settings

`compose.yaml` sets `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1` and
`KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1` on the single Kafka broker. The
`__transaction_state` topic's default replication factor of 3 is rejected on a
single-broker cluster, which left Kafka Streams stuck in `REBALANCING` and
never `RUNNING`. These settings are required for the local single-broker stack.

### Postgres projection seams

Every consumer write crosses an `observability.io` store seam; the consumer
holds no inline rollup, offset, or user-run SQL:

- **Raw events** persist per event through `io/EventStore`
  (`observability.event-store/jdbc-event-store`), `ON CONFLICT (event_id) DO
  NOTHING`, inside the batch's serializable transaction.
- **Rollups** upsert their natural keys through `io/RollupStore`
  (`observability.rollup-store/jdbc-rollup-store`): `(run_id, node_id)`,
  `(run_id)`, and `(user_id, period_start)` for node, run, and user-hour
  projections; re-emission replaces metrics without duplicate rows.
- **Consumer offsets** write and recover through `io/ConsumerOffsetStore`
  (`observability.consumer-offset-store/jdbc-consumer-offset-store`), in the
  same transaction as the facts they bracket, so a DB commit is authoritative
  even when the Kafka commit fails; rebalance recovery seeks from the stored
  offset.
- **UserRun projection events** settle through `io/UserRunRepository`
  (`observability.queries/jdbc-user-run-repository`). A UserRun is keyed by
  `request_id`; run/user identity can never be overwritten: duplicate
  creation resolves the existing run, a newer event for the same identity
  advances only status, event identity, and `occurred_at`, an older event is
  ignored, and a conflicting identity is rejected without touching the stored
  row.

Production JDBC adapters and exhaustive in-memory fakes
(`observability.fakes/fake-event-store`, `fake-rollup-store`,
`fake-consumer-offset-store`, `fake-repository`) are the two adapter
implementations; `process-batch!` and `process-rollup-batch!` accept optional
store factories so tests inject the fakes without changing production
behavior. Attempt-fact staging remains a batch insert in the consumer.

### Verification

Focused lifecycle regressions live in `test/observability/consumer_test.clj`
(bounded close, rollup-branch Kafka-offset commit ordering),
`test/observability/health_test.clj` (RUNNING-only, unknown-group not healthy),
`test/observability/operations_test.clj` (health result conforms to
`HealthResult`, enum normalization), and
`test-integration/observability/entrypoint_test.clj`
(`observability.entrypoint-test`: repeated same-state start/stop/restart and
real MCP health).

## Reactive accounting: accepted spend is arrival-order independent

`observability.streams/build-topology` derives the node, run, and user-hourly
rollups from a **reactive per-node state**, not from a stream–table join.

### The defect this replaces

An earlier topology computed each node's accepted spend with a
`KStream.leftJoin` of the usage stream against a latest-attempt `KTable`. A
KStream–KTable join fires **only on the stream (left) side**: an
acceptance/promotion/rejection/supersession arriving *after* its usage record
never re-triggered the join, so the earlier contribution was never recomputed.
The accepted total therefore depended on the arrival order of usage and
disposition facts (observed live: node-a `0` vs `0.05`, node-b `0.03` vs `0`,
node-c `0` vs `0.02`, run `0.05` vs `0.07`).

### The reactive composition

Usage and disposition changes are merged into **one serializable event stream**
keyed by `run_id|node_id`, then aggregated into a state that holds **every
contribution plus the full ordered disposition history**:

1. The attempt source is deduplicated by `event_id` and reduced to a
   `latest-attempt-by-node` table (keyed `run_id|node_id`).
2. The usage source is deduplicated by `event_id` and mapped to a `:usage`
   rollup event; the latest-attempt table's change stream is mapped to a
   `:disposition` rollup event. The two are **merged** into a single
   `node-events` stream and grouped by `run_id|node_id`.
3. Each node aggregates its events into a `node-rollup-store` state
   (`RollupState`): a map of `event_id → ContributionCosts` plus a map of
   `event_id → disposition` (the **full ordered history**, not merely the
   latest). A usage event adds a contribution; a disposition event adds to the
   history. Because both event kinds flow through the same aggregate, a
   disposition arriving **after** its usage recomputes the contribution
   immediately.
4. Node rollups are derived by folding the state (`rollup-state->metrics-record`).
   Run and user-hourly rollups are derived from the **same per-node state
   stream** — a run-level accumulator keyed by `node_id`, and a 1-hour windowed
   accumulator with grace — so a node's disposition change updates every rollup
   that includes it.

### Event-time UTC user-hour windows

The user-hourly branch is driven by **event time**, not processing time:

- The `attempts`, `usage`, and `run-lifecycle` sources are consumed with the
  `occurred-at-timestamp-extractor` (`Consumed/withTimestampExtractor`), so a
  record's stream timestamp is its own `occurred_at`.
- A `process` step expands each per-node state into one `NodeHourEvent` per
  **original usage hour** (from `accounting/hour-metrics`), forwarded with that
  hour's start as the record timestamp. The 1-hour tumbling window therefore
  **is** the usage hour, and the emitted `period_start` (and the composite key
  `<user_id>|<period_start>|<hour>`) is the original usage hour.
- A late disposition re-emits the node's per-hour snapshots under their
  **original** hours, so it updates the original usage hour's window and never
  creates or charges an arrival-hour window. The accumulator replaces a node's
  hour entry (never adds), so re-emission is idempotent.

**Grace / finalization policy.** The window grace is `:streams/grace-period-ms`
(default `600000` = 10 minutes). An event whose event time falls within a
window's grace updates that window; an event whose event time falls **beyond**
the window's grace is dropped by the windowed aggregation, and the finalized
window keeps its last committed totals — a late fact can never silently corrupt
an already-closed window. Because every logical time (window assignment, grace
enforcement, stream time) is derived from the records themselves, no
wall-clock read participates in the topology's domain decisions.

### Pure domain module: `observability.accounting`

The acceptance/attribution rules live in **one pure Clojure module**,
`observability.accounting`. It holds no Kafka Streams or Avro concerns: the
topology (`observability.streams`) is the Adapter that converts Avro facts into
normalized domain events, persists the state, and serializes the derived
snapshots — every domain decision is delegated to the pure module, so the rules
are **not** duplicated across the node/run/hour branches.

The accepted head is a **pure function of the disposition history**, computed by
folding the history in **domain order** — `(seq, occurred-at, event-id)` — never
in arrival order:

- An attempt whose status is accepted/promoted/passed becomes the head,
  superseding any previous head (a promotion *replaces* the prior accepted
  result).
- A rejection of the **current** head clears the head. It does **not** resurrect
  the superseded previous head.
- A rejection of a **non-head** attempt leaves the head untouched.

Because the fold is over domain-ordered history, the result is identical whether
the facts arrive in order or out of order; dedup is by `event_id`, so a replayed
disposition updates its stored event in place and cannot change the outcome.

### Per-attempt attribution and the legacy fallback

`usage.pricing["attempt_id"]` is the **PRIMARY pointer** from a usage fact to
its attempt. `accepted` spend is the sum of contributions attributed to the
current accepted head:

When the pointer is absent, readers take the attempt id from an adaptive event
type, `stage-metric:<feature>:<node>:<attempt>:<stage>`. Legacy event types name
no attempt, so legacy usage stays pointer-less.

- A **pointered** contribution counts iff its attempt is the current head —
  per-attempt attribution, so a node's cost is never masked by the latest
  arbitrary node event.
- A **pointer-less** contribution (a legacy fact that predates
  `usage.pricing[attempt_id]`) uses the documented legacy fallback: it counts
  iff the node's **latest** disposition (by domain order) is an accepted status.
  This preserves the pre-pointer node-level semantics for old facts without
  letting a pointer-less fact mask a per-attempt head.

### Semantics preserved exactly

- **Gross** includes **all** attempts (including failed and rejected-speculative
  ones); **accepted** counts only the **current** accepted result, with a
  subtractor applied on supersession.
- **Estimated** and **actual** spend are retained separately.
- **Execution sum** and **elapsed wall-clock** remain separate measures; the run
  wall-clock follows the run lifecycle (started/completed elapsed) when present.
  Only `run:` facts set it: `running` or `started` starts the run; `done`,
  `completed` or `failed` ends it. `cancelled` and `interrupted` do not, and
  neither do node, pass or distillation facts. The Avro record keeps the raw
  status; `observability.fact-interpretation` maps it on read.
- **Run accepted** is the **SUM of per-node accepted heads**, never a single
  latest run status.
- **User-hour bucketing** uses the **original** `usage.occurred_at` hour (event
  time), so a late disposition updates the original usage hour without moving
  the whole node's cost; beyond the window grace the closed window is finalized
  and the late fact is dropped.
- Dedup is by `event_id`: duplicate usage/attempt facts do not double-count,
  and replays do not re-add contributions.

### Serialization and ownership

The production Confluent Avro **FLAT** rollup schemas and `exactly_once_v2`
are preserved. The topology stays pure (pure topology/transforms; adapters own
their IO). Internal state serdes (`RollupState`, `RollupAccumulator`,
`RollupEvent`) are explicit and backward-safe; no JSON Kafka topic payload is
substituted. Avro `map` keys deserialize as `org.apache.avro.util.Utf8`, which
is not `=` to a same-content `String`, so accumulator/state key lookups
normalize existing keys with `(str k)` to avoid duplicate map entries.

**Internal serde evolution (event-time hours).** The event-time branch adds one
internal-only record, `observability.v1.NodeHourEvent` (`node_id`, `hour`,
`occurred_at_ms`, `metrics`), used solely as the per-hour carrier between the
expansion `process` step and the windowed aggregation. It is not published and
does not change any external rollup schema. The `UserHourAccumulator` schema is
unchanged; its per-node `hour → metrics` map now holds exactly one hour per
window (the window's hour), which is a strict subset of the previous shape, so
existing changelog data remains readable and no shared state reset is required.
Rollup `event_id` is now a deterministic digest of the record's identity
(rollup type, run/user, period bounds) and rollup `occurred_at` is derived from
the record's own event time, so a re-emitted rollup is idempotent instead of a
fresh random id / wall-clock timestamp.

### Verification

Focused regressions live in `test/observability/streams_test.clj` and use
`TopologyTestDriver` (no clock or thread sleeps to force order):
usage-before-disposition and reverse-order delivery produce the same accepted
total; a later promotion and a later rejection each recompute correctly; a
superseded accepted result decrements the prior contribution; duplicate facts
do not double-count; failure/retry accounting; parallel duration vs elapsed
wall-clock; user-hour boundary and grace; and a live-scenario fixture whose
exact goldens (node-a `0.05`, node-b `0.0`, node-c `0.02`, run `0.07`) are
asserted. The event-time user-hour behavior is covered by dedicated cases: the
window key is the original usage hour (not processing time), a late acceptance
does not move cost to the arrival hour, late promotion/rejection update the
original hour, multiple users/nodes/runs/hours bucket independently, replay is
idempotent, conflicting arrival orders agree, and a beyond-grace record is
dropped without corrupting the finalized window. The pure module is
additionally exercised directly by the immutable controller probes
`controller-accounting-probe.clj` (per-attempt attribution, 8 checks; hourly
window, 3 checks; 11 checks total) and `controller-accounting-order-probe.clj`
(accepted-head ordering, 3 checks), which assert that accepted totals are
**arrival-order independent**. The publisher boundary regression
(`test/observability/publisher_test.clj`) covers actual JSON → validation →
`GenericRecord` with metrics and identity.

## Local DB intake and after-run triggers (C02/C05)

`observability.local-consumer/local-event-publisher` is an `EventPublisher`
adapter consumed by the existing `observability.outbox-publisher`
(`publish-outbox!`): it ingests raw outbox facts into the existing local
Postgres in one serializable transaction per fact — raw events through the
`EventStore` seam (idempotent by `event_id`), attempt attribution through the
shared `observability.consumer/insert-attempt-facts-batch!` persistence with
the Kafka-path derivation, UserRun settlement through `UserRunRepository`
(policy unchanged), and — via the pure `observability.accounting` folds —
replacement node/run/User-hour snapshots through the `RollupStore` seam in the
same transaction (Elapsed run wall time from the run lifecycle; User-hours
bucketed by the original usage hour). The adapter state is rebuilt by
replaying the durable outbox at construction, so at-least-once replay
converges by `event_id` dedupe and replacement semantics. The local checkpoint
is the outbox offset store the caller hands to `publish-outbox!`; the local
namespace (e.g. `<outbox-root>/local-checkpoints`) is independent of the
Kafka-side store, so one consumer never advances the other's delivery.

After every legacy or adaptive run reaches a terminal state, the command
invokes the local intake once after terminal/result projection
(`observability.local-consumer/after-run-local-intake!`), covering the run's
outbox locations (`--out-dir` plus `OBS_OUTBOX_DIR` when set). The trigger is
opt-in and telemetry-isolated: it runs only when `OBS_JDBC_URL` is set
explicitly (existing observability JDBC configuration; no second DB stack),
uses a short-lived pool, and a failure is logged and swallowed — the intake
stays replayable. `impl-dag` systems may inject `:local-intake` as a fn of
`[system out-dir]` (tests record invocations).

The observability system builder additionally starts a `local-intake-worker`
when `:jdbc/url` is configured: a closeable-map async worker that re-runs the
same local intake every 5 seconds. This is the periodic replay fallback for
interrupted runs and failed after-run triggers — it is an at-least-once
convergence mechanism, not a one-transaction-per-run correctness rule. Focused
regressions live in `test/observability/local_consumer_test.clj` (adapter,
snapshots, replay, checkpoint independence, trigger gating/idempotence),
`test/impl_dag/run_test.clj` and `test/impl_dag/adaptive_cli_test.clj`
(after-run invocation), and `test-integration/observability/persistence_test.clj`
(live-Postgres atomicity and rollback).
