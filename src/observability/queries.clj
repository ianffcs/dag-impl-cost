(ns observability.queries
  "OBS-07: Read-side data access for the operation registry.

  Two layers live here:

  1. Explicit JDBC adapters — take a javax.sql.DataSource directly and
     return kebab-case domain maps. These functions perform database IO.

  2. The canonical UserRunRepository adapter (jdbc-user-run-repository)
     used by observability.user-runs/create-user-run! — maps canonical
     kebab-case UserRun maps (UUID :run-id, Instant :created-at) to and
     from the user_runs table columns.

  System-first entry points (get-user-run, get-run-rollup, ...) resolve
  an injected :query-functions map (same signatures, for fakes) or the
  system's :datasource."
  (:require [clojure.data.json :as json]
            [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [observability.io :as io])
  (:import [java.util UUID]
           [org.postgresql.util PGobject]))

;; ---------------------------------------------------------------------------
;; Row → domain normalization
;; ---------------------------------------------------------------------------

(defn- user-run->row
  "Map a canonical kebab-case UserRun to the user_runs column map.
  Uses the already generated run-id as event identity when no event-id
  was supplied; this conversion does not generate identities itself.
  Maps :created-at (canonical java.time.Instant) to occurred_at
  (java.sql.Timestamp for PostgreSQL TIMESTAMPTZ).  Truncates to
  microseconds to match PostgreSQL TIMESTAMPTZ resolution."
  [run]
  {:event_id (or (:event-id run) (:run-id run))
   :run_id (str (:run-id run))
   :user_id (:user-id run)
   :request_id (:request-id run)
   :status (name (:status run))
   :occurred_at (java.sql.Timestamp/from
                 (.truncatedTo (:created-at run)
                               java.time.temporal.ChronoUnit/MICROS))})

(defn- row->canonical-run
  "Map a user_runs row to the canonical kebab-case UserRun domain map,
  matching the shape produced by create-user-run! (schema/UserRun).
  Uses occurred_at as the canonical :created-at (converting Timestamp
  to java.time.Instant for schema compatibility)."
  [row]
  (when row
    {:schema-version (:schema_version row)
     :run-id (UUID/fromString (:run_id row))
     :user-id (:user_id row)
     :request-id (:request_id row)
     :created-at (.toInstant (:occurred_at row))
     :status (keyword (:status row))}))

(defn- row->rollup
  "Normalize a rollup row (node_rollups / run_rollups / user_rollups share
  the same metric columns) to a kebab-case domain map."
  [row]
  (when row
    {:run-id (:run_id row)
     :node-id (:node_id row)
     :user-id (:user_id row)
     :period-start (:period_start row)
     :period-end (:period_end row)
     :gross-spend-usd (:gross_spend_usd row)
     :accepted-spend-usd (:accepted_spend_usd row)
     :estimated-spend-usd (:estimated_spend_usd row)
     :actual-spend-usd (:actual_spend_usd row)
     :execution-seconds (:execution_seconds row)
     :wall-seconds (:wall_seconds row)
     :updated-at (:updated_at row)}))

(defn- row->attempt
  "Normalize an attempt_facts row to a kebab-case domain map."
  [row]
  (when row
    {:id (:id row)
     :event-id (:event_id row)
     :run-id (:run_id row)
     :attempt-type (:attempt_type row)
     :revision (:revision row)
     :node-id (:node_id row)
     :status (keyword (:status row))
     :attributes (let [attributes (:attributes row)]
                   (cond
                     (instance? PGobject attributes)
                     (json/read-str (.getValue ^PGobject attributes))
                     (string? attributes) (json/read-str attributes)
                     :else attributes))
     :occurred-at (:occurred_at row)}))

;; ---------------------------------------------------------------------------
;; Pagination helpers
;; ---------------------------------------------------------------------------

(def ^:private default-limit 50)
(def ^:private max-limit 100)

(defn- bounded-limit
  "Coerce and bound a limit: default 50, max 100, positive integer only.
  Returns {:ok? true :limit n} or {:ok? false :error ...}."
  [limit]
  (cond
    (nil? limit)
    {:ok? true :limit default-limit}

    (not (integer? limit))
    {:ok? false :error {:code :invalid-limit
                        :message "limit must be an integer"
                        :details {:limit limit}}}

    (pos? limit)
    {:ok? true :limit (min limit max-limit)}

    :else
    {:ok? false :error {:code :invalid-limit
                        :message "limit must be a positive integer"
                        :details {:limit limit}}}))

(defn- bounded-limit-with-cursor
  "Validate limit and cursor together.  Cursor is a string; non-string
  cursors are rejected before IO."
  [limit cursor]
  (let [l (bounded-limit limit)]
    (if-not (:ok? l)
      l
      (cond
        (nil? cursor)
        {:ok? true :limit (:limit l) :cursor nil}

        (or (not (string? cursor)) (empty? cursor))
        {:ok? false :error {:code :invalid-cursor
                            :message "cursor must be a string"
                            :details {:cursor cursor}}}

        :else
        {:ok? true :limit (:limit l) :cursor cursor}))))

(defn- next-cursor
  "Return the cursor value for the next page (the last row's key), or nil
  when there are no more rows (we fetched limit+1 and got limit or fewer)."
  [rows key-fn limit]
  (when (> (count rows) limit)
    (key-fn (nth rows (dec limit)))))

(defn- take-page
  "Take exactly `limit` rows from a limit+1 fetch."
  [rows limit]
  (vec (take limit rows)))

;; ---------------------------------------------------------------------------
;; Low-level JDBC read functions (take a DataSource)
;; ---------------------------------------------------------------------------

(defn jdbc-get-user-run
  "Fetch a user run by run-id (UUID or string).  Returns the canonical
  UserRun domain map (schema/UserRun shape) or nil."
  [datasource run-id]
  (let [result (jdbc/execute-one! datasource
                 ["SELECT * FROM user_runs WHERE run_id = ?" (str run-id)]
                 {:builder-fn rs/as-unqualified-lower-maps})]
    (row->canonical-run result)))

(defn jdbc-get-run-rollup
  "Fetch the run-level rollup by run-id.  Returns the kebab-case domain
  map or nil."
  [datasource run-id]
  (let [result (jdbc/execute-one! datasource
                 ["SELECT * FROM run_rollups WHERE run_id = ?" (str run-id)]
                 {:builder-fn rs/as-unqualified-lower-maps})]
    (row->rollup result)))

(defn jdbc-list-node-rollups
  "List node rollups for a run-id, ordered by node_id, with keyset
  pagination on node_id.

  Returns {:ok? true :items [...] :next-cursor ...} or {:ok? false :error ...}.
  next-cursor is present only when more rows exist."
  [datasource run-id limit cursor]
  (let [check (bounded-limit-with-cursor limit cursor)]
    (if-not (:ok? check)
      check
      (let [l (:limit check)
            c (:cursor check)
            sql (if c
                  ["SELECT * FROM node_rollups WHERE run_id = ? AND node_id > ?
                    ORDER BY node_id LIMIT ?" (str run-id) c (inc l)]
                  ["SELECT * FROM node_rollups WHERE run_id = ?
                    ORDER BY node_id LIMIT ?" (str run-id) (inc l)])
            rows (jdbc/execute! datasource sql
                                {:builder-fn rs/as-unqualified-lower-maps})
            normalized (mapv row->rollup rows)]
        (merge {:ok? true :items (take-page normalized l)}
               (when-let [nc (next-cursor normalized :node-id l)]
                 {:next-cursor nc}))))))

(defn jdbc-get-user-rollup
  "Fetch a user-hourly rollup by user-id and period-start (Instant or
  ISO-8601 string).  Returns the kebab-case domain map or nil."
  [datasource user-id period-start]
  (let [result (jdbc/execute-one! datasource
                 ["SELECT * FROM user_rollups
                   WHERE user_id = ? AND period_start = ?::timestamptz"
                  (str user-id) (str period-start)]
                 {:builder-fn rs/as-unqualified-lower-maps})]
    (row->rollup result)))

(defn jdbc-list-attempts
  "List attempt facts for a run-id, ordered by numeric id, with keyset
  pagination on the numeric id.

  Returns {:ok? true :items [...] :next-cursor ...} or {:ok? false :error ...}."
  [datasource run-id limit cursor]
  (let [check (bounded-limit-with-cursor limit cursor)]
    (if-not (:ok? check)
      check
      (let [l (:limit check)
            c (:cursor check)
            ;; Cursor is a numeric id string; validate before IO.
            id (when c
                 (try
                   (if (re-matches #"[1-9][0-9]*" c)
                     (Long/parseLong c) ::bad-cursor)
                   (catch NumberFormatException _
                     ::bad-cursor)))]
        (if (= ::bad-cursor id)
          {:ok? false :error {:code :invalid-cursor
                              :message "cursor must be a numeric attempt id"
                              :details {:cursor c}}}
          (let [sql (if id
                      ["SELECT * FROM attempt_facts WHERE run_id = ? AND id > ?
                        ORDER BY id LIMIT ?" (str run-id) id (inc l)]
                      ["SELECT * FROM attempt_facts WHERE run_id = ?
                        ORDER BY id LIMIT ?" (str run-id) (inc l)])
                rows (jdbc/execute! datasource sql
                                    {:builder-fn rs/as-unqualified-lower-maps})
                normalized (mapv row->attempt rows)]
            (merge {:ok? true :items (take-page normalized l)}
                   (when-let [nc (next-cursor normalized #(str (:id %)) l)]
                     {:next-cursor nc}))))))))

;; ---------------------------------------------------------------------------
;; Canonical UserRunRepository adapter (for create-user-run!)
;; ---------------------------------------------------------------------------

(defn jdbc-user-run-repository
  "Create an io/UserRunRepository backed by a next.jdbc DataSource,
  implementing the canonical kebab-case contract consumed by
  observability.user-runs/create-user-run! and the consumer's UserRun
  projection settlement.

  insert-run! inserts into user_runs with ON CONFLICT (request_id)
  DO NOTHING.  Returns {:ok? true :run <canonical run> :created? true} on
  success, or {:ok? true :created? false :run <existing canonical run>} when
  the request-id already exists (including the Postgres 23505 race outcome —
  the existing record is returned deterministically).

  settle-run-event! implements the projection contract documented on
  io/UserRunRepository: newer same-identity events advance only status,
  event_id, and occurred_at; older events are ignored; conflicting run/user
  identity is rejected without overwriting the stored row.

  find-run and find-run-by-request-id return nil when not found."
  [datasource]
  (reify
    io/UserRunRepository
    (insert-run! [_ run]
      (try
        (let [row (user-run->row run)
              result (jdbc/execute-one! datasource
                       ["INSERT INTO user_runs
                         (event_id, run_id, user_id, request_id, status, occurred_at)
                         VALUES (?, ?, ?, ?, ?, ?)
                         ON CONFLICT (request_id) DO NOTHING
                         RETURNING *"
                        (:event_id row)
                        (:run_id row)
                        (:user_id row)
                        (:request_id row)
                        (:status row)
                        (:occurred_at row)]
                       {:builder-fn rs/as-unqualified-lower-maps})]
          (if result
            {:ok? true :run (row->canonical-run result) :created? true}
            ;; Lost the insert race — return the existing record deterministically
            {:ok? true :created? false
             :run (row->canonical-run
                   (jdbc/execute-one! datasource
                     ["SELECT * FROM user_runs WHERE request_id = ?"
                      (:request_id row)]
                     {:builder-fn rs/as-unqualified-lower-maps}))}))
        (catch org.postgresql.util.PSQLException e
          (if (= "23505" (.getSQLState e))
            (if-let [existing (jdbc/execute-one! datasource
                               ["SELECT * FROM user_runs WHERE request_id = ?"
                                (:request-id run)]
                               {:builder-fn rs/as-unqualified-lower-maps})]
              {:ok? true :created? false :run (row->canonical-run existing)}
              (throw e))
            (throw e)))))
    (find-run [_ run-id]
      (row->canonical-run
       (jdbc/execute-one! datasource
         ["SELECT * FROM user_runs WHERE run_id = ?" (str run-id)]
         {:builder-fn rs/as-unqualified-lower-maps})))
    (find-run-by-request-id [_ request-id]
      (row->canonical-run
       (jdbc/execute-one! datasource
         ["SELECT * FROM user_runs WHERE request_id = ?" request-id]
         {:builder-fn rs/as-unqualified-lower-maps})))
    (settle-run-event! [_ event]
      (let [request-id (:request-id event)
            run-id (str (:run-id event))
            user-id (:user-id event)
            status (name (:status event))
            event-id (let [id (or (:event-id event) (:run-id event))]
                       (if (instance? java.util.UUID id)
                         id
                         (java.util.UUID/fromString (str id))))
            occurred-at (java.sql.Timestamp/from
                         (.truncatedTo ^java.time.Instant (:occurred-at event)
                                       java.time.temporal.ChronoUnit/MICROS))
            existing (jdbc/execute-one! datasource
                       ["SELECT * FROM user_runs WHERE request_id = ?" request-id]
                       {:builder-fn rs/as-unqualified-lower-maps})]
        (cond
          (nil? existing)
          (let [row (jdbc/execute-one! datasource
                      ["INSERT INTO user_runs
                        (event_id, run_id, user_id, request_id, status, occurred_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        RETURNING *"
                       event-id run-id user-id request-id status occurred-at]
                      {:builder-fn rs/as-unqualified-lower-maps})]
            {:status :created :run (row->canonical-run row)})

          (or (not= (:run_id existing) run-id)
              (not= (:user_id existing) user-id))
          {:status :rejected :run (row->canonical-run existing)}

          (not (.isBefore ^java.time.Instant (:occurred-at event)
                          (.toInstant ^java.sql.Timestamp (:occurred_at existing))))
          (let [row (jdbc/execute-one! datasource
                      ["UPDATE user_runs
                        SET status = ?, event_id = ?, occurred_at = ?
                        WHERE request_id = ?
                        RETURNING *"
                       status event-id occurred-at request-id]
                      {:builder-fn rs/as-unqualified-lower-maps})]
            {:status :updated :run (row->canonical-run row)})

          :else
          {:status :ignored :run (row->canonical-run existing)})))))

;; ---------------------------------------------------------------------------
;; System-first entry points
;; ---------------------------------------------------------------------------

(defn- query-fns
  "Resolve the query-function map for a system: the injected
  :query-functions (same signatures as the low-level JDBC fns, for fakes
  and focused tests) or the default JDBC implementations bound to the
  system's :datasource."
  [system]
  (or (:query-functions system)
      (when-let [ds (:datasource system)]
        {:get-user-run (fn [run-id] (jdbc-get-user-run ds run-id))
         :get-run-rollup (fn [run-id] (jdbc-get-run-rollup ds run-id))
         :list-node-rollups (fn [run-id limit cursor]
                              (jdbc-list-node-rollups ds run-id limit cursor))
         :get-user-rollup (fn [user-id period-start]
                            (jdbc-get-user-rollup ds user-id period-start))
         :list-attempts (fn [run-id limit cursor]
                          (jdbc-list-attempts ds run-id limit cursor))})))

(defn get-user-run
  "System-first read: fetch a user run by run-id.
  Returns {:ok? true :result <run-or-nil>} or {:ok? false :error ...}."
  [system run-id]
  (if-let [f (:get-user-run (query-fns system))]
    {:ok? true :result (f run-id)}
    {:ok? false :error {:code :missing-adapter
                        :message "no query-functions or datasource in system"}}))

(defn get-run-rollup
  "System-first read: fetch the run-level rollup by run-id."
  [system run-id]
  (if-let [f (:get-run-rollup (query-fns system))]
    {:ok? true :result (f run-id)}
    {:ok? false :error {:code :missing-adapter
                        :message "no query-functions or datasource in system"}}))

(defn list-node-rollups
  "System-first read: list node rollups for a run-id with pagination."
  [system run-id limit cursor]
  (if-let [f (:list-node-rollups (query-fns system))]
    (f run-id limit cursor)
    {:ok? false :error {:code :missing-adapter
                        :message "no query-functions or datasource in system"}}))

(defn get-user-rollup
  "System-first read: fetch a user-hourly rollup by user-id and period-start."
  [system user-id period-start]
  (if-let [f (:get-user-rollup (query-fns system))]
    {:ok? true :result (f user-id period-start)}
    {:ok? false :error {:code :missing-adapter
                        :message "no query-functions or datasource in system"}}))

(defn list-attempts
  "System-first read: list attempt facts for a run-id with pagination."
  [system run-id limit cursor]
  (if-let [f (:list-attempts (query-fns system))]
    (f run-id limit cursor)
    {:ok? false :error {:code :missing-adapter
                        :message "no query-functions or datasource in system"}}))
