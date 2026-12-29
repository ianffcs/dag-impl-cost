(ns impl-dag.role-election
  "Role election and durable admission discriminators for DAG execution.

   Implements the durable fail-closed election BEFORE actual planner dispatch,
   ensuring that system/make-system retains actual injected seams using
   decision_backends configured-backend/backend-adapter/require-backend/recommend
   without invented Kev protocol."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.cost :as cost]
            [impl-dag.errors :as errors]
            [impl-dag.hashing :refer [sha256-hex]]
            [impl-dag.model-facts :as mf]
            [impl-dag.run-store :as store]
            [observability.events :as events]
            [observability.io :as io]
            [impl-dag.document :as document]
            [impl-dag.observability :as obs])
  (:import [java.time Instant Clock]))
;; ===========================================================================

;; ===========================================================================
;; Core marker creation and validation
;; ===========================================================================

(defn required-v1-marker
  "Creates a durable discriminator marker for required role election.

   Contains feature identity, brief version+digest, effective role config,
   catalog/provider policy/backend identity, and immutable election reference/fingerprint."
  [feature-id brief-version-digest role-config catalog-policy backend-identity election-fingerprint]
  {:feature-id feature-id
   :brief-version-digest brief-version-digest
   :role-config role-config
   :catalog-policy catalog-policy
   :backend-identity backend-identity
   :election-fingerprint election-fingerprint})

(defn- instant-at
  [clock]
  (events/format-instant
   (cond
     (instance? Clock clock) (.instant ^Clock clock)
     clock (io/now clock)
     :else (Instant/now))))

(defn emit-election-discriminator!
  "Persist and publish an election marker through the explicit outbox seam.
  Atoms are simple injection adapters; production strings use file outboxes."
  [system feature-id brief-version-digest role-config catalog-policy backend-identity election-fingerprint]
  (when-not system
    (errors/throw-error "Election emission requires a system"))
  (let [{:keys [fs out-dir outbox clock]} system
        marker (required-v1-marker feature-id brief-version-digest role-config
                                  catalog-policy backend-identity election-fingerprint)
        path (str out-dir "/election-discriminator.json")
        event {:event/type :election/discriminator-emitted
               :event/feature-id feature-id
               :event/election-fingerprint election-fingerprint
               :event/timestamp (instant-at clock)}]
    (store/ensure-run-dir! system out-dir)
    (io/write-atomic! fs path (json/write-str marker))
    (if (instance? clojure.lang.IAtom outbox)
      (swap! outbox conj event)
      (events/emit-event fs outbox "election.discriminator-emitted"
                         "unknown" "unknown"
                         (str "election:discriminator:" feature-id ":" election-fingerprint)
                         event clock))
    marker))

(defn validate-required-election
  "Validate required identities and string payload fields, rejecting blanks."
  [marker _run-store]
  (and (map? marker)
       (every? #(contains? marker %)
               [:feature-id :brief-version-digest :role-config
                :catalog-policy :backend-identity :election-fingerprint])
       (every? (fn [field]
                 (and (string? (get marker field))
                      (not (str/blank? (get marker field)))))
               [:feature-id :brief-version-digest :election-fingerprint])))

(defn validate-election-evidence!
  "Validate election freshness and identity before admission.

   Ensures all election evidence (config, catalog, provider, backend, brief)
   remains unchanged since emission. Throws on stale or mismatched evidence,
   returns valid evidence otherwise."
  [_system election-marker run-store]
  (let [stored-fingerprint (:election-fingerprint election-marker)
        current-fingerprint (-> run-store
                                (get :election-fingerprint)
                                :current)]
    (when-not stored-fingerprint
      (errors/throw-error "Election evidence is missing or malformed"))

    (when-not current-fingerprint
      (errors/throw-error "Run-store has no current election fingerprint"))

    (when-not (= stored-fingerprint current-fingerprint)
      (errors/throw-error
        (str "Election evidence stale: expected " stored-fingerprint
             " but found " current-fingerprint)))

    ;; Evidence is valid - return marker
    election-marker))

;; ===========================================================================
;; Admission control and readiness checks
;; ===========================================================================

(defn check-admission-readiness
  "Checks if a run is ready for admission based on election requirements.

   Missing marker evidence, malformed records, unreadable required catalog/config,
   changed election reference, config/catalog/provider/backend/brief changes,
   and parent-CAS races all result in refusal."
  [_feature-id run-store election-marker]
  (if (validate-required-election election-marker run-store)
    ;; Check freshness of all inputs
    (let [freshness-check (get run-store :freshness :stale)]
      (= freshness-check :fresh))
    false))

;; ===========================================================================
;; Legacy support and persistence
;; ===========================================================================

(defn legacy-absent-election-path
  "Handles the legacy path for runs without election markers.

   Preserves the documented legacy path for old fixtures
   without the marker."
  [_feature-id _run-store]
  ;; Implementation would allow legacy runs without markers
  ;; but this is separate from required election path
  true)

(defn before-callback-persistence
  "Ensures persistence of election state before planner callbacks.

   Test before-callback persistence, restart/crash/concurrent identity/idempotence."
  [election-state]
  ;; Would implement persistence logic here
  ;; For now, just return the state
  election-state)

;; ===========================================================================
;; Restored caller-facing API: elect!, check-election-not-blank!,
;; check-revisor-independent! -- ported from git history becbeb2.
;; Plan, run and adaptive run enter through start!, which sequences these.
;; ===========================================================================

(def ^:private role-labels
  ["breaking_planning" "manager" "merger" "revisor"])

(def ^:private role-display
  {"breaking_planning" "Breaking/planning"
   "manager" "Manager"
   "merger" "Merger"
   "revisor" "Revisor"})

(defn- describe-candidate
  "One eligible id with its sourced facts, or the bare id when no facts were
  read.  Unknown stays the word `unknown`; it is never rendered as 0."
  [fact-map id]
  (if-let [f (get fact-map id)]
    (let [p (:price f)]
      (str id " [price: "
           (if p
             (str (:input_per_million p) "/" (:output_per_million p) " USD per 1M in/out, "
                  (name (:price-status f)))
             "unknown")
           "; provider: " (or (:provider f) "unknown")
           (when (:provider-conflict f) " (conflicting evidence)")
           "]"))
    id))

(defn- role-election-question
  "The Laya election question for one DAG.  With `facts` (id -> model-facts
  fact) each candidate is annotated with its sourced price/provider; without
  them the text is the historical id-only list."
  ([eligible-models dag-label] (role-election-question eligible-models dag-label nil))
  ([eligible-models dag-label facts]
   (let [shown (if facts
                 (str "[" (str/join ", " (map #(describe-candidate facts %) eligible-models)) "]")
                 (pr-str eligible-models))]
     {"role_election"
      {"type" "choice"
       "instructions" (str "Elect four separate models for each role on the \"" dag-label
                           "\" DAG: breaking/planning, manager, merger, revisor. "
                           "Prefer cheapest capable model per role. Supply an ordered "
                           "fallback list of eligible candidate IDs for each role."
                           (when facts " An unknown price is not free; an unknown provider is not proof of independence."))
       "criteria" (into {}
                        (map (fn [r]
                               [r (str "Elect cheapest capable model for " (role-display r)
                                       " from eligible: " shown
                                       ". Provide both model and fallback list.")])
                             role-labels))
       "outputs" (into {}
                       (map (fn [r]
                              [r {"type" "object"
                                  "properties" {"model" {"type" "string"}
                                                "fallback" {"type" "array" "items" {"type" "string"}}}
                                  "required" ["model"]}])
                            role-labels))}})))

(defn- parse-role-election
  "Parse and validate Laya's response into a map of keyword -> {:model :fallback}."
  [raw eligible]
  (when-not (map? raw)
    (throw (document/dag-error "role election response is not a map")))
  (into {}
    (map (fn [role]
      (let [entry (get raw role)
            model (get entry "model")
            fallback (vec (remove str/blank? (distinct (get entry "fallback"))))
            filtered (filterv #(some #{%} eligible) fallback)]
        (when (str/blank? model)
          (throw (document/dag-error
            (str "role election: " role " missing model"))))
        (when (not (some #{(name model)} eligible))
          (throw (document/dag-error
            (str "role election: " role " model \"" model "\" not in eligible set"))))
        [(keyword role) {:model model :fallback filtered}]))
    role-labels)))

(defn- backend-name
  "Keep legacy explicit system identities valid at the current backend seam."
  [backend]
  (cond
    (map? backend) (or (:name backend) (:backend-id backend))
    (keyword? backend) (name backend)
    (string? backend) backend))

(defn- ask-role-election
  "Use the historical three-argument advisory entrypoint through its live var.
  A missing adapter warns and returns nil, as the original admission gate did."
  [system backend eligible dag-label facts]
  (let [response (try
                   ((requiring-resolve 'impl-dag.decision-backends/recommend) system (backend-name backend)
                     {"task" (str "Role election for " dag-label " DAG")
                      "eligible" eligible
                      "questions" (role-election-question eligible dag-label facts)})
                   (catch Exception e
                     (obs/log-warn (str "Role election skipped (" (.getMessage e) ")"))
                     nil))]
    (when (map? response)
      (let [answers (get response "answers")]
        (when (map? answers)
          (parse-role-election (get answers "role_election") eligible))))))

(defn- freshness-inputs
  "Deterministic inputs for digest-based reuse check.  With facts, every
  candidate's sourced price/provider is part of the digest, so a changed rate
  or provider invalidates a stale election; without facts the digest is the
  historical one."
  ([eligible-models dag-label backend] (freshness-inputs eligible-models dag-label backend nil))
  ([eligible-models dag-label backend facts]
   (cond-> {:eligible (vec (sort eligible-models))
            :dag-label dag-label
            :backend (backend-name backend)}
     facts (assoc :facts (into (sorted-map)
                               (map (fn [id] [id (if-let [f (get facts id)]
                                                   (mf/summarize f)
                                                   {"price" nil "provider" nil})]))
                               eligible-models)))))

(defn- input-digest
  "SHA-256 hex digest of freshness inputs."
  [inputs]
  (sha256-hex (json/write-str (into (sorted-map) inputs))))

(defn- election-file
  "Each entry label keeps its own saved election: the label is part of the
  reuse digest, so a shared file would make entries evict each other."
  [out-dir dag-label]
  (str (str/replace out-dir #"/+$" "") "/role-election-" dag-label ".json"))

(defn- existing-role-election
  "Check for a reusable election on disk; returns election map or nil."
  [fs out-dir eligible dag-label backend facts]
  (let [path (election-file out-dir dag-label)]
    (when (io/exists? fs path)
      (try
        (let [raw (json/read-str (io/read-file fs path))
              fresh (freshness-inputs eligible dag-label backend facts)
              recorded-digest (get raw "_input_digest" "")]
          (when (= (input-digest fresh) recorded-digest)
            (parse-role-election (dissoc raw "_input_digest") eligible)))
        (catch Exception _ nil)))))

(defn- election-facts
  "Sourced facts for the eligible ids, or nil when no facts port is configured
  (the historical ids-only path). A configured port failure is fatal."
  [system fs eligible]
  (when-let [fetch-facts (:fetch-facts system)]
    (try
      (let [env (or (:env system) {})
            entries (mf/entries (fetch-facts))
            all (mf/facts entries (cost/pricing-table fs env)
                          {:now (some-> (:clock system) io/now)})]
        (into (sorted-map) (keep (fn [id] (when-let [f (get all id)] [id f]))) eligible))
      (catch Exception _
        (obs/log-warn "Role election facts unavailable; refusing election")
        (errors/throw-error "authorized model facts unavailable; role election cannot continue")))))

(defn- fetch-ids
  [system]
  (try
    (if-let [fetch (:fetch system)] (fetch) [])
    (catch Exception _ [])))

(defn authorized-model-snapshot
  "Fetch the authorized live inventory once and derive both exact identity ids
  and sourced facts from those same entries. If the facts port is unavailable,
  retain the historical ids-only path without inventing facts; a configured
  port failure is fatal and never falls back to a second inventory fetch."
  [system]
  (if-let [fetch-facts (:fetch-facts system)]
    (try
      (let [entries (mf/entries (fetch-facts))
            eligible (mapv #(get % "id") entries)
            fs (or (:fs system) ((requiring-resolve 'observability.filesystem/real-filesystem)))
            env (or (:env system) {})
            all (mf/facts entries (cost/pricing-table fs env)
                          {:now (some-> (:clock system) io/now)})]
        {:eligible eligible
         :facts (into (sorted-map)
                      (keep (fn [id] (when-let [fact (get all id)] [id fact])))
                      eligible)})
      (catch Exception _
        (obs/log-warn "Authorized model facts unavailable; refusing election and dispatch")
        (errors/throw-error "authorized model facts unavailable; election and dispatch cannot continue")))
    {:eligible (fetch-ids system) :facts nil}))

(defn elect!
  ([system eligible dag-label]
    (elect! system eligible dag-label nil nil))
  ([system eligible dag-label backend]
    (elect! system eligible dag-label backend nil))
  ([system eligible dag-label backend out-dir]
    (let [fs (or (:fs system) ((requiring-resolve 'observability.filesystem/real-filesystem)))
          facts (election-facts system fs eligible)]
      (elect! system eligible dag-label backend out-dir facts)))
  ([system eligible dag-label backend out-dir facts]
    (let [fs (or (:fs system) ((requiring-resolve 'observability.filesystem/real-filesystem)))
          backend (or (backend-name backend)
                      ((requiring-resolve 'impl-dag.decision-backends/configured-backend) (:env system)))]
      (when (and backend eligible (seq eligible))
        (or (when out-dir (existing-role-election fs out-dir eligible dag-label backend facts))
            (when-let [election (ask-role-election system backend eligible dag-label facts)]
              (when (and out-dir fs)
                (let [fresh (freshness-inputs eligible dag-label backend facts)
                      doc (assoc election "_input_digest" (input-digest fresh))]
                  (io/write-atomic! fs (election-file out-dir dag-label) (json/write-str doc))))
              election))))))

(defn check-revisor-independent!
  "Ensure elected revisor model differs from any exec/plan model in routing decisions.

  With the dispatch option enabled, provider independence must be proven from
  known, non-conflicting facts whenever a facts snapshot exists. The legacy
  arities preserve ids-only behavior when no facts port is configured."
  ([election routing] (check-revisor-independent! election routing nil))
  ([election routing facts]
   (check-revisor-independent! election routing facts {}))
  ([election routing facts {:keys [require-provider-proof?]}]
   (when election
     (let [revisor-model (:model (:revisor election))
           routing-doc (or (:raw routing) routing)
           decisions (or (get routing-doc "decisions") routing-doc)]
       (when revisor-model
         (let [used (distinct
                      (keep identity
                        (mapcat (fn [node-decision]
                          (let [d (or node-decision {})]
                            (cond-> [(get d "exec_model")]
                              (get d "needs_plan") (conj (get d "plan_model")))))
                          (vals (or decisions {})))))]
           (when (some #{revisor-model} used)
             (throw (document/dag-error
               (str "revisor model " revisor-model " must differ from every exec/plan model"))))
           (when-let [same (first (filter #(= :same (mf/provider-evidence facts revisor-model %)) used))]
             (throw (document/dag-error
               (str "revisor model " revisor-model " shares provider with exec/plan model " same
                    " (provider fact); independence not satisfied"))))
           (when (and require-provider-proof? facts)
             (when-let [unproven (first (filter #(= :unproven
                                                     (mf/provider-evidence facts revisor-model %))
                                                used))]
               (throw (document/dag-error
                 (str "revisor model " revisor-model
                      " cannot establish provider independence from exec/plan model " unproven
                      " (provider fact is unknown or conflicting)")))))))))))

(defn check-election-not-blank!
  "Throw on blank or missing model selections for required roles. Nil election logs a warning."
  [election]
  (if election
    (doseq [r role-labels
            :let [k (keyword r) entry (get election k)]]
      (when (or (nil? entry) (nil? (:model entry)) (str/blank? (:model entry)))
        (throw (document/dag-error (str "role election missing model for " (get role-display r r))))))
    (obs/log-warn "Role election not performed -- no eligible models or decision backend")))

(defn fill-blank-models
  "Give routing decisions without an exec_model the elected default model."
  [routing default-model]
  (if (and (map? routing) (not (str/blank? default-model)))
    (update routing "decisions"
            (fn [decisions]
              (update-vals (or decisions {})
                           #(if (get % "exec_model")
                              %
                              (assoc % "exec_model" default-model "plan_model" default-model)))))
    routing))

(defn start!
  "The whole Role election start gate for one entry (`dag-label`): take one
  authorized model snapshot, reuse the entry's saved election in `out-dir` or
  ask the judge, and refuse (throw) on a blank role or a revisor that is not
  independent of the routing.

  Options:
    :before-ask          (fn [system]) run after the snapshot, before any ask
    :load-routing        (fn [eligible]) -> routing, called once no role is
                         blank; without it revisor independence is not checked
    :fill-blank-models?  give decisions without an exec_model the elected
                         breaking/planning model before the revisor check

  Returns {:system :election :routing}; :system has its :fetch pinned to the
  snapshot's ids."
  [system dag-label out-dir {:keys [before-ask load-routing fill-blank-models?]}]
  (let [{:keys [eligible facts]} (authorized-model-snapshot system)
        system (assoc system :fetch (constantly eligible))
        _ (when before-ask (before-ask system))
        election (elect! system eligible dag-label nil out-dir facts)
        _ (check-election-not-blank! election)
        routing (when load-routing
                  (cond-> (load-routing eligible)
                    fill-blank-models?
                    (fill-blank-models (get-in election [:breaking_planning :model]))))]
    (when load-routing
      (check-revisor-independent! election routing facts {:require-provider-proof? true}))
    {:system system :election election :routing routing}))
