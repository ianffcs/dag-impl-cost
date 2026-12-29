(ns impl-dag.producer-read-model
  "P05/C03: disposable DataScript producer read model.

  Built SOLELY by replaying existing OutboxLine facts and used by
  `impl-dag.adaptive-facts/reconcile!` to answer fact-existence queries.  The
  JSONL outbox remains the ONLY fact authority: this index is never the fact
  log, never consumer state, and never the producer→consumer handoff, and the
  local DB consumer never reads it.  Deleting or stalting the index has no
  outbox/checkpoint/DB effect — it is rebuilt by replaying the durable
  outbox.  This is the authorized A2 exception (DataScript 1.8.1,
  https://clojars.org/datascript, fetched 2026-11-21); A3 is preserved.

  The conn is caller-owned.  `reconcile!` both queries it (existence) and, on
  successful emission, transacts the emitted envelopes into it so the index
  stays fresh without another replay."
  (:require [datascript.core :as d]
            [observability.events :as events]))

(def schema
  "DataScript schema for the fact index.  The fact key is the identity."
  {:fact/key {:db/unique :db.unique/identity}
   :fact/event-id {}
   :fact/event-type {}
   :fact/run-id {}
   :fact/user-id {}
   :fact/occurred-at {}
   :fact/sequence-number {}
   :fact/schema-version {}
   :fact/node-id {}
   :fact/payload {}})

(defn empty-conn
  "A fresh, empty read model."
  []
  (d/create-conn schema))

(defn- event->fact
  "Project one outbox event map (string keys) onto an index fact.  Nil-valued
  attributes are omitted (DataScript cannot store nil values)."
  [ev]
  (let [payload (get ev "payload")]
    (into {}
          (filter (comp some? val))
          {:fact/key (get ev "fact_key")
           :fact/event-id (get ev "event_id")
           :fact/event-type (get ev "event_type")
           :fact/run-id (get ev "run_id")
           :fact/user-id (get ev "user_id")
           :fact/occurred-at (get ev "occurred_at")
           :fact/sequence-number (get ev "sequence_number")
           :fact/schema-version (get ev "schema_version")
           :fact/node-id (when (map? payload) (get payload "node_id"))
           :fact/payload payload})))

(defn build!
  "Replay every event of `outbox-dir` (through `fs`) into a fresh DataScript
  conn.  Rebuilding from the durable outbox converges regardless of any prior
  index state — deletion or staleness is recovered by replay alone."
  [fs outbox-dir]
  (let [conn (empty-conn)]
    (d/transact! conn (mapv event->fact (events/read-events fs outbox-dir)))
    conn))

(defn fact-keys
  "The set of fact keys the index knows."
  [conn]
  (into #{} (map first) (d/q '[:find ?k :where [?e :fact/key ?k]] (d/db conn))))

(defn fact-events
  "String-keyed event-shaped maps for every indexed fact — the same identity
  information a direct outbox replay returns (fact_key, event_type, run_id,
  user_id, occurred_at, sequence_number, payload), ordered by sequence
  number."
  [conn]
  (->> (d/q '[:find ?k ?eid ?t ?r ?u ?o ?s ?sv ?p
              :where
              [?e :fact/key ?k]
              [?e :fact/event-id ?eid]
              [?e :fact/event-type ?t]
              [?e :fact/run-id ?r]
              [?e :fact/user-id ?u]
              [?e :fact/occurred-at ?o]
              [?e :fact/sequence-number ?s]
              [?e :fact/schema-version ?sv]
              [?e :fact/payload ?p]]
            (d/db conn))
       (map (fn [[k eid t r u o s sv p]]
              {"fact_key" k
               "event_id" eid
               "event_type" t
               "run_id" r
               "user_id" u
               "occurred_at" o
               "sequence_number" s
               "schema_version" sv
               "payload" p}))
       (sort-by #(long (or (get % "sequence_number") 0)))))

(defn fact-info
  "One fact's identity/type/run/node information, or nil when the index does
  not know the key."
  [conn fact-key]
  (when-let [[event-type run-id node-id]
             (first (d/q '[:find ?t ?r ?n
                           :in $ ?k
                           :where
                           [?e :fact/key ?k]
                           [?e :fact/event-type ?t]
                           [?e :fact/run-id ?r]
                           [?e :fact/node-id ?n]]
                         (d/db conn) fact-key))]
    {:event-type event-type
     :run-id run-id
     :node-id node-id}))

(defn index-facts!
  "Transact emitted envelopes into the conn (incremental maintenance by the
  reconciliation consumer).  Idempotent by fact key."
  [conn envelopes]
  (d/transact! conn (mapv event->fact envelopes))
  conn)
