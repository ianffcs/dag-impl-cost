(ns observability.schema
  "OBS-02: Malli schema definitions for the observability subsystem.

  Defines the canonical schemas for configuration, user runs, and
  repository operations.  These schemas are consumed by the boundary
  layer (observability.boundary) for decode/validate at subsystem
  entry points.")

;; ---------------------------------------------------------------------------
;; Custom type schemas
;; ---------------------------------------------------------------------------

(def HttpUrlSchema
  "Malli schema for a string starting with http or https."
  [:fn (fn [s] (and (string? s) (re-matches #"^https?://.*" s)))])

(def JdbcUrlSchema
  "Malli schema for a string starting with jdbc:."
  [:fn (fn [s] (and (string? s) (re-matches #"^jdbc:.*" s)))])

;; ---------------------------------------------------------------------------
;; Configuration schemas
;; ---------------------------------------------------------------------------

(def Config
  "Schema for observability subsystem configuration.
  Keys use kebab-case keywords following Clojure convention."
  [:map
   [:kafka/bootstrap-servers [:string {:min 1}]]
   [:schema-registry/url HttpUrlSchema]
   [:jdbc/url {:optional true} JdbcUrlSchema]
   [:jdbc/user {:optional true} [:string {:min 1}]]
   [:jdbc/password {:optional true} [:string {:min 1}]]
   [:topics [:map-of :keyword [:string {:min 1}]]]
   [:outbox/path [:string {:min 1}]]
   [:user-run/root {:optional true} [:string {:min 1}]]])

;; ---------------------------------------------------------------------------
;; User run schemas
;; ---------------------------------------------------------------------------

(def UserRun
  "Schema for a persisted user run record."
  [:map
   [:schema-version [:= 1]]
   [:run-id :uuid]
   [:user-id [:string {:min 1}]]
   [:request-id [:string {:min 1}]]
   [:created-at inst?]
   [:status [:enum :created :running :succeeded :failed]]])

(def CreateUserRunInput
  "Schema for the input to create a user run."
  [:map
   [:user-id [:string {:min 1}]]
   [:request-id [:string {:min 1}]]])

(def CreateUserRunResult
  "Schema for the result of creating a user run.
  Returns either a successful run or an error map.  `:out-dir` is present
  when a durable root is configured (the real created directory path)."
  [:or
   [:map [:ok? [:= true]] [:run UserRun]
    [:created? {:optional true} :boolean]
    [:out-dir {:optional true} [:maybe [:string {:min 1}]]]]
   [:map [:ok? [:= false]] [:errors any?]]])

;; ---------------------------------------------------------------------------
;; Repository schemas
;; ---------------------------------------------------------------------------

(def RepositoryInsertResult
  "Schema for a repository insert operation result.
  Placeholder — shape TBD by OBS-04."
  [:map
   [:ok? :boolean]
   [:inserted-id any?]])

;; ---------------------------------------------------------------------------
;; Registry
;; ---------------------------------------------------------------------------

(def schema-registry
  "Map of schema name to schema for runtime look-up."
  {:config                     Config
   :user-run                   UserRun
   :create-user-run-input      CreateUserRunInput
   :create-user-run-result     CreateUserRunResult
   :repository-insert-result   RepositoryInsertResult})
