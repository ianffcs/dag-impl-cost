(ns observability.event-store
  "OBS-06: next.jdbc implementation of the EventStore protocol for the
  observability subsystem.

  Provides jdbc-event-store (EventStore) backed by a javax.sql.DataSource.
  The canonical UserRunRepository adapter lives in observability.queries;
  this namespace intentionally implements no UserRun persistence (the former
  divergent copy was removed in C04/P10)."
  (:require [clojure.data.json :as json]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [observability.io :as io]))

;; ---------------------------------------------------------------------------
;; EventStore implementation
;; ---------------------------------------------------------------------------

(defn- row->event
  "Convert a database result row to an event map with coerced types."
  [row]
  (when row
  (let [payload (:observability_events/payload row)]
    {:id (:observability_events/id row)
     :event_id (:observability_events/event_id row)
     :kafka_topic (:observability_events/kafka_topic row)
     :kafka_partition (:observability_events/kafka_partition row)
     :kafka_offset (:observability_events/kafka_offset row)
     :fact_key (:observability_events/fact_key row)
     :event_type (:observability_events/event_type row)
     :run_id (:observability_events/run_id row)
     :user_id (:observability_events/user_id row)
     :occurred_at (:observability_events/occurred_at row)
     :payload (when payload payload)
     :sequence_number (:observability_events/sequence_number row)
     :schema_version (:observability_events/schema_version row)})))

(defn jdbc-event-store
  "Create an EventStore backed by a next.jdbc DataSource.

  insert-event! inserts into observability_events with ON CONFLICT
  (event_id) DO NOTHING for idempotent replay.  Returns the inserted
  event map, or nil if the event_id already existed.

  find-event-by-id looks up by UUID and returns the event map, or nil."
  [datasource]
  (reify
    io/EventStore
    (insert-event! [_ event]
      (let [result (jdbc/execute-one! datasource
                     ["INSERT INTO observability_events
                       (event_id, kafka_topic, kafka_partition, kafka_offset,
                        fact_key, event_type, run_id, user_id, occurred_at,
                        sequence_number, schema_version, payload)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb)
                       ON CONFLICT (event_id) DO NOTHING
                       RETURNING *"
                      (:event_id event)
                      (:kafka_topic event)
                      (:kafka_partition event)
                      (:kafka_offset event)
                      (:fact_key event)
                      (:event_type event)
                      (:run_id event)
                      (:user_id event)
                      (:occurred_at event)
                      (:sequence_number event)
                      (:schema_version event)
                      (when (:payload event)
                        (json/write-str (:payload event)))]
                     {:builder-fn rs/as-unqualified-lower-maps})]
        (row->event result)))
    (find-event-by-id [_ event-id]
      (let [result (jdbc/execute-one! datasource
                     ["SELECT * FROM observability_events WHERE event_id = ?"
                      event-id]
                     {:builder-fn rs/as-unqualified-lower-maps})]
        (row->event result)))))
