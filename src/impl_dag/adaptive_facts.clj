(ns impl-dag.adaptive-facts
  "Project durable adaptive attempts to replayable, attempt-scoped telemetry."
  (:require [clojure.string :as str]
            [impl-dag.feature :as feature]
            [impl-dag.observability :as obs]
            [impl-dag.producer-read-model :as read-model]
            [observability.events :as events])
  (:import [java.time Instant]))

(defn- journal-path [outbox attempt-id]
  ;; Legacy histories use UUIDs. A journal record must never read a path
  ;; supplied directly by a manifest attempt.
  (when (and (string? attempt-id) (re-matches #"[a-zA-Z0-9_-]+" attempt-id))
    (str outbox "/.observability/verification-facts/" attempt-id ".json")))

(defn- verification-key [attempt suffix]
  (obs/verification-fact-key (get attempt "revision_id") (get attempt "id") suffix))

(defn write-terminal! [system outbox attempt suffix payload]
  (when outbox
    (obs/telemetry-isolated
      (when-let [path (journal-path outbox (get attempt "id"))]
        (let [key (verification-key attempt suffix)]
          (feature/write-json system path
                              {"schema_version" 1
                               "fact_key" key
                               "event_type" key
                               "revision_id" (get attempt "revision_id")
                               "attempt_id" (get attempt "id")
                               "suffix" suffix
                               "occurred_at" (get attempt "finished_at")
                               "payload" payload}))))))

(defn- fact [key time payload]
  (when (and (string? time) (not (str/blank? time)))
    {:fact-key key :event-type key :occurred-at time :payload payload}))

(defn- avro-attribute [value]
  (when (some? value)
    (if (keyword? value) (name value) (str value))))

(defn- terminal-pass-fact [record]
  (let [{:strs [pass_id revision_id node_id direction status markdown_version
                occurred_at distillation_id]} record
        distillation? (some? distillation_id)
        terminal-status? (#{"done" "completed" "failed" "cancelled" "rejected"
                            "blocked" "missing_evidence" "interrupted" "reused"}
                           (some-> status str))
        required [pass_id revision_id node_id direction markdown_version occurred_at]
        event-type (if distillation? "node:distill:completed" "node:pass:completed")]
    (when (and (every? some? required) terminal-status?
               (or (not distillation?) (and (string? distillation_id)
                                            (not (str/blank? distillation_id)))))
      (let [key (str "node:" (if distillation? "distill" "pass") ":"
                     pass_id ":" revision_id ":" node_id ":" direction
                     (when distillation? (str ":" distillation_id)))
            attributes (cond-> {"pass_id" pass_id
                                "revision_id" revision_id
                                "node_id" node_id
                                "direction" direction
                                "markdown_version" (avro-attribute markdown_version)}
                         distillation_id (assoc "distillation_id" distillation_id))]
        {:fact-key key
         :event-type event-type
         :occurred-at occurred_at
         :payload {"status" (avro-attribute status)
                   "attributes" attributes}}))))

(defn terminal-facts
  "Purely map durable terminal pass/distillation records to run-lifecycle facts.

  Records use string keys and include pass_id, revision_id, node_id, direction,
  status, markdown_version and occurred_at. An optional distillation_id selects
  the distillation event and is included in its distinct stable fact key."
  [records]
  (let [records (if (map? records) [records] records)]
    (->> records
         (keep terminal-pass-fact)
         (reduce (fn [by-key item]
                   (if (contains? by-key (:fact-key item))
                     by-key
                     (assoc by-key (:fact-key item) item)))
                 (array-map))
         vals
         vec)))

(defn pass-terminal-records
  "Project a durable impl-dag.passes pass map to normalized terminal records.

  The pass currently persists `id`, per-node `state`/`finished_at`, Markdown
  `version_id`s, and distillation `created_at`s. The owning lane supplies the
  revision id explicitly because the pass record does not snapshot it yet."
  [pass revision-id]
  (let [pass-id (get pass "id")
        nodes (for [[node-id node] (get pass "nodes")
                    :let [direction (get node "direction")
                          version (get-in pass ["markdown" direction node-id])]
                    :when (and (contains? #{"done" "failed" "interrupted" "cancelled"
                                            "blocked" "missing_evidence" "reused"}
                                          (get node "state"))
                               version)]
                {"pass_id" pass-id
                 "revision_id" revision-id
                 "node_id" node-id
                 "direction" direction
                 "status" (get node "state")
                 "markdown_version" (or (get node "markdown_version") (get version "version_id"))
                 "occurred_at" (get node "finished_at")})
        distillations (for [[distillation-id distillation] (get pass "distillations")
                            :let [direction (get distillation "direction")
                                  node-id (get distillation "node_id")
                                  version (get-in pass ["markdown" direction node-id])]
                            :when (and (contains? #{"done" "failed" "interrupted" "cancelled"}
                                                  (get distillation "state"))
                                       version)]
                        {"pass_id" pass-id
                         "revision_id" revision-id
                         "node_id" node-id
                         "direction" direction
                         "status" (get distillation "state")
                         "markdown_version" (or (get distillation "markdown_version") (get version "version_id"))
                         "occurred_at" (get distillation "created_at")
                         "distillation_id" distillation-id})]
    (vec (concat nodes distillations))))

(defn reconcile-terminal-facts!
  "Reconcile durable pass terminal records with the existing observability outbox.

  This is the integration seam for a durable state lane such as impl-dag.passes;
  callers supply its durable records and the usual run/user identity."
  [system {:keys [outbox-dir identity]} records]
  (when (and outbox-dir (seq records))
    (obs/telemetry-isolated
      (let [identity {:run-id (or (:run-id identity) "unknown")
                      :user-id (or (:user-id identity) "unknown")}
            facts (mapv #(merge identity %) (terminal-facts records))]
        (when (seq facts)
          (obs/safe-reconcile-events (:fs system) outbox-dir facts (:clock system)))))))

(defn reconcile-pass!
  "Integration seam for reconciling one durable impl-dag.passes pass snapshot."
  [system options pass revision-id]
  (reconcile-terminal-facts! system options
                             (pass-terminal-records pass revision-id)))

(defn- terminal-verification [system outbox attempt verification]
  (let [{:strs [id revision_id state finished_at error]} attempt
        path (journal-path outbox id)
        journal (when path
                  (obs/telemetry-isolated (feature/read-json system path false)))
        suffix (get journal "suffix")
        key (verification-key attempt suffix)
        from-manifest (when (and (= id (get verification "attempt_id"))
                                 (= revision_id (get verification "revision_id")))
                        (case (get verification "state")
                          "passed" ["passed" {"evidence" (get verification "evidence")}]
                          "rejected" ["failed" {"error" "verifier rejected implementation"}]
                          nil))
        [status payload] (or from-manifest
                             (when (= state "failed")
                               ["failed" {"error" (events/truncate-error error)}]))]
    (cond
      (and (= 1 (get journal "schema_version"))
           (or (nil? status) (= status suffix))
           (#{"passed" "failed" "stale"} suffix)
           (= id (get journal "attempt_id"))
           (= revision_id (get journal "revision_id"))
           (= key (get journal "fact_key"))
           (map? (get journal "payload")))
      (fact key (get journal "occurred_at") (get journal "payload"))

      status
      (fact (verification-key attempt status) finished_at
            (assoc payload "revision_id" revision_id)))))

(defn- stage-fact [feature-id attempt]
  (let [{:strs [id node_id stage model state finished_at metrics]} attempt
        stage (case stage "verify" "verification" "exec" "exec" nil)]
    (when-let [candidate
               (when stage
                 (fact (obs/stage-metric-fact-key feature-id (str node_id ":" id) stage)
                       finished_at
                       (merge (zipmap obs/stage-metric-fields (repeat nil))
                              (select-keys metrics obs/stage-metric-fields)
                              {"node_id" node_id "stage" stage "model" model
                               "status" (if (= state "done") "success" "failure")})))]
      (cond-> candidate
        (and (= stage "exec") (= state "done") (not (get attempt "accepted_at"))
             (map? (get attempt "artifact_hashes")))
        (assoc :legacy-key (obs/stage-metric-fact-key feature-id node_id stage))))))

(defn- attempt-facts [system outbox manifest attempt]
  (let [{:strs [id node_id revision_id model stage state started_at finished_at error
                accepted_at speculative rejection_reason metrics]} attempt
        verification? (= stage "verify")
        accepted? (or accepted_at (= id (get-in manifest ["accepted" node_id])))
        feature-id (or (get manifest "feature_id") "unknown")
        payload {"attempt_id" id "revision_id" revision_id "node_id" node_id "model" model}
        attempt-fact (fn [suffix time data]
                       (fact (obs/attempt-fact-key revision_id id suffix) time
                             (merge payload data)))
        node-fact (fn [suffix time data]
                    (fact (obs/node-fact-key revision_id node_id suffix) time
                          (merge (select-keys payload ["node_id" "model"]) data)))
        metric-data (merge payload {"state" state}
                           (select-keys metrics ["duration_seconds" "input_tokens" "output_tokens"
                                                 "estimated_cost_usd" "actual_cost_usd" "cost_usd" "pricing"]))]
    (when (and id revision_id)
      (remove nil?
              [(when (and (= stage "exec") (not speculative))
                 (node-fact "started" started_at {}))
               (attempt-fact "started" started_at {})
               (when verification?
                 (fact (verification-key attempt "started") started_at
                       (select-keys payload ["revision_id" "model"])))
               (when (#{"done" "failed" "interrupted" "cancelled"} state)
                 (attempt-fact "finished" finished_at
                               (cond-> metric-data
                                 error (assoc "error" (events/truncate-error error)))))
               (when accepted?
                 (attempt-fact "accepted" (or accepted_at finished_at started_at) {}))
               (when (and accepted? (= stage "exec"))
                 (node-fact "completed" (or accepted_at finished_at) {}))
               (when verification?
                 (terminal-verification system outbox attempt (get manifest "verification")))
               (stage-fact feature-id attempt)
               (when (and (not speculative) rejection_reason)
                 (fact (obs/reject-fact-key id "recorded") finished_at
                       {"attempt_id" id "reason" (events/truncate-error rejection_reason)}))]))))

(defn- no-later-than? [finished emitted]
  (try
    (not (.isAfter (Instant/parse finished) (Instant/parse emitted)))
    (catch Exception _ false)))

(defn- fact-order [{:keys [occurred-at fact-key]}]
  [occurred-at
   (cond
     (str/ends-with? fact-key ":started") 0
     (str/ends-with? fact-key ":finished") 1
     :else 2)
   fact-key])

(defn- legacy-metric-facts [outbox candidates]
  ;; The old stage key did not identify its producing attempt. Consume it once
  ;; for a fingerprinted legacy success with matching dimensions and usage.
  ;; The old emission followed the manifest finish, so newer attempts cannot
  ;; claim the legacy event even when their metrics happen to be identical.
  (let [candidates (group-by :legacy-key (filter :legacy-key candidates))]
    (into #{}
          (keep (fn [event]
                  (let [matching
                        (filter #(and (= (get event "payload") (events/sanitize-payload (:payload %)))
                                      (no-later-than? (:occurred-at %) (get event "occurred_at")))
                                (get candidates (get event "fact_key")))]
                    (:fact-key (last (sort-by (juxt :occurred-at :fact-key) matching))))))
          outbox)))

(defn reconcile!
  "Reconcile the durable manifest with the observability outbox.

  `options` {:outbox-dir :identity :read-model}.  `:read-model` (P05/C03) is a
  disposable `impl-dag.producer-read-model` DataScript conn: when supplied,
  fact-existence queries are answered from the index instead of a direct
  outbox replay — facts the index knows are not re-emitted, and the legacy
  stage-metric consumption check reads the indexed events.  The outbox
  remains the only fact authority: emission still dedupes by fact key, a
  stale index that misses facts is harmless (re-emission dedupes), and after
  a successful emission the emitted envelopes are transacted into the index
  so it stays fresh without another replay."
  [system {:keys [outbox-dir identity read-model]} manifest]
  (when outbox-dir
    (obs/telemetry-isolated
      (let [diagnoses (for [{:strs [revision_id node_id occurred_at error model]} (get manifest "diagnoses")
                           :when (and revision_id node_id occurred_at)]
                       (fact (obs/node-fact-key revision_id node_id "failed") occurred_at
                             {"node_id" node_id "model" model "error" (events/truncate-error error)}))
            known (when read-model (read-model/fact-keys read-model))
            facts (->> (get manifest "attempts")
                       vals
                       (sort-by (juxt #(get % "started_at") #(get % "id")))
                       (mapcat #(attempt-facts system outbox-dir manifest %))
                       (concat diagnoses)
                       (sort-by fact-order)
                       (reduce (fn [facts fact]
                                 (if (contains? facts (:fact-key fact))
                                   facts
                                   (assoc facts (:fact-key fact)
                                          (merge {:run-id (or (:run-id identity) "unknown")
                                                  :user-id (or (:user-id identity) "unknown")}
                                                 fact))))
                               (array-map))
                       vals
                       (sort-by fact-order)
                       (remove #(contains? known (:fact-key %))))
            legacy (when (some :legacy-key facts)
                     (legacy-metric-facts (if read-model
                                            (read-model/fact-events read-model)
                                            (events/read-events (:fs system) outbox-dir))
                                          facts))]
        (when (seq facts)
          (let [emitted (obs/safe-reconcile-events (:fs system) outbox-dir
                                                   (remove #(contains? legacy (:fact-key %)) facts)
                                                   (:clock system))]
            (when (and read-model (seq emitted))
              (read-model/index-facts! read-model emitted))
            emitted))))))
