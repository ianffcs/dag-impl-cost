(ns impl-dag.passes
  "Durable directional pass records and orchestration for bounded DAG work."
  (:require [observability.io :as io]
            [impl-dag.adaptive-facts :as facts]
            [impl-dag.errors :as errors]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.runtime-control :as runtime-control]
            [impl-dag.scheduler :as scheduler])
  (:import [java.util UUID]))

(def ^:private directions #{"forward" "backward"})
(def ^:private terminal-states #{"done" "failed" "interrupted" "cancelled"})

(defn- fail! [message]
  (throw (ex-info message {:pass/error true})))

(defn- uuid [store]
  (str (io/next-uuid (get-in store [:system :uuids]))))

(defn- setting-key [key]
  (if (keyword? key) (name key) key))

(defn- setting [settings string-key keyword-key]
  (cond
    (contains? settings string-key) (get settings string-key)
    (contains? settings keyword-key) (get settings keyword-key)
    :else nil))

(defn- validate-markdown [markdown]
  (when-not (string? markdown) (fail! "Markdown content must be a string"))
  markdown)

(defn start-pass!
  "Create a durable pass with a settings snapshot and immutable directional
  Markdown versions. Input shape: {direction {node-id markdown-string}}.
  Store effects take the injected system first."
  [system run-store settings markdown]
  (when-not (map? settings) (fail! "pass settings snapshot must be a map"))
  (when-not (and (map? markdown)
                 (every? directions (keys markdown))
                 (every? map? (vals markdown)))
    (fail! "Markdown versions must be grouped by forward/backward direction and node"))
  (let [max-forward (or (get-in settings [:settings :max_forward_rounds])
                        (get-in settings ["settings" "max_forward_rounds"])
                        (get-in settings [:settings :max-forward-rounds])
                        (get-in settings [:settings "max_forward_rounds"]) 1)
        max-backward (or (get-in settings [:settings :max_backward_rounds])
                            (get-in settings ["settings" "max_backward_rounds"])
                            (get-in settings [:settings :max-backward-rounds])
                            (get-in settings [:settings "max_backward_rounds"]) 1)
        max-nodes (or (get-in settings [:settings :max_nodes])
                      (get-in settings [:settings :max-nodes]))]
    (store/initialize-directional-limits!
     system run-store {:max-forward-rounds max-forward
                :max-backward-rounds max-backward
                :max-nodes max-nodes}))
  (let [id (uuid run-store)
        versions (into {}
                       (for [[direction nodes] markdown]
                         [direction
                          (into {}
                                (for [[node content] nodes]
                                  (let [body (validate-markdown content)]
                                    (when-not (and (string? node) (seq node))
                                      (fail! "Markdown node id must be a non-empty string"))
                                    [node {"version_id" (uuid run-store)
                                           "sha256" (revisions/sha256-hex body)
                                           "content" body
                                           "created_at" (store/now run-store)}])))]))
        snapshot (into {} (map (fn [[key value]] [(setting-key key) value]) settings))
        record {"id" id "settings" snapshot "markdown" versions
                "revision_id" (or (get settings "revision_id") (get settings :revision-id))
                "direction" (or (get settings "direction") (get settings :direction))
                "state" "running" "started_at" (store/now run-store)
                "attempts" {} "nodes" {} "distillations" {}}]
    (store/update! system run-store
                   (fn [manifest]
                     (when (contains? (get manifest "passes" {}) id)
                       (fail! "pass id collision"))
                     (let [direction (get record "direction")
                           reserved (if direction
                                      (store/reserve-directional-round-in-manifest run-store manifest direction id)
                                      manifest)]
                       (when (= id (get-in reserved ["directional_stop" "reservation_id"]))
                         (throw (ex-info (str direction " round limit reached") {:status 409})))
                       (assoc-in reserved ["passes" id] record))))
    record))

(defn put-markdown!
  "Add the first Markdown version for a pass/node/direction. Existing versions
  are immutable and cannot be overwritten."
  [system run-store pass-id direction node-id markdown]
  (when-not (directions direction) (fail! "direction must be forward or backward"))
  (let [body (validate-markdown markdown)
        version {"version_id" (uuid run-store) "sha256" (revisions/sha256-hex body)
                 "content" body "created_at" (store/now run-store)}]
    (store/update! system run-store
                   (fn [manifest]
                     (let [path ["passes" pass-id "markdown" direction node-id]]
                       (when-not (get-in manifest ["passes" pass-id])
                         (fail! "unknown pass"))
                       (when (get-in manifest path)
                         (fail! "Markdown version is immutable"))
                       (assoc-in manifest path version))))
    version))

(defn revise-markdown! [system run-store pass-id direction node-id markdown evidence-id]
  (let [body (validate-markdown markdown)
        path ["passes" pass-id "markdown" direction node-id]
        version-id (uuid run-store)
        timestamp (store/now run-store)
        manifest (store/update! system run-store
                                (fn [manifest]
                                  (let [parent (get-in manifest path)]
                                    (when-not parent (fail! "missing parent Markdown version"))
                                    (-> manifest
                                        (update-in ["passes" pass-id "markdown_history" direction node-id]
                                                   (fnil conj []) parent)
                                        (assoc-in path {"version_id" version-id "sha256" (revisions/sha256-hex body)
                                                        "content" body "created_at" timestamp
                                                        "parent_version_id" (get parent "version_id")
                                                        "evidence_id" evidence-id})))))]
    (get-in manifest path)))

(defn reserve-work!
  "Durably reserve directional round and node attempt before paid work. A
  repeated reservation key returns its original attempt after restart."
  ([system run-store pass-id direction node-id model]
   (reserve-work! system run-store pass-id direction node-id model 0))
  ([system run-store pass-id direction node-id model attempt-index]
  (when-not (directions direction) (fail! "direction must be forward or backward"))
  (let [reservation-id (str pass-id ":" direction ":" node-id
                           (when (pos? attempt-index) (str ":retry:" attempt-index)))
        manifest (store/load-manifest system run-store)
        pass (get-in manifest ["passes" pass-id])]
    (when-not pass (fail! "unknown pass"))
    (when-not (get-in pass ["markdown" direction node-id])
      (fail! "pass has no Markdown input for node and direction"))
    (if-let [existing (some (fn [[_ attempt]]
                              (when (and (= reservation-id (get attempt "reservation_id"))
                                         (= pass-id (get attempt "pass_id"))) attempt))
                            (get manifest "attempts"))]
      existing
      (let [attempt (store/reserve-pass-attempt!
                     system run-store direction reservation-id node-id (or (get pass "revision_id")
                                                                    (revisions/active-id manifest))
                     {"pass_id" pass-id "direction" direction
                      "markdown_sha256" (get-in pass ["markdown" direction node-id "sha256"])
                      "markdown_version" (get-in pass ["markdown" direction node-id "version_id"])}
                     model {:stage direction
                            :pass-id pass-id
                            :round-id (str pass-id ":" direction)
                            :max-total-attempts (or (setting (get pass "settings") "max_attempts" :max-attempts)
                                                    (setting (get pass "settings") "max_total_attempts" :max-total-attempts))})]
        attempt)))))

(defn- node-record-for [pass-id work finished]
  (assoc (select-keys finished ["id" "node_id" "stage" "model" "state"
                                "started_at" "finished_at" "metrics" "error"])
         "pass_id" pass-id "direction" (get work "direction")
         "attempt_id" (get work "id")
         "markdown_version" (get-in work ["inputs" "markdown_version"])))

(defn write-node-record!
  "Publish the terminal node record for an attempt ALREADY settled through the
  RunStore attempt session, skipping intermediate failures. Returns the
  record."
  [system run-store pass-id work finished details]
  (let [record (node-record-for pass-id work finished)]
    (when-not (:intermediate? details)
      (store/update! system run-store
                     #(assoc-in % ["passes" pass-id "nodes" (get work "node_id")] record)))
    record))

(defn finish-work!
  "Settle a reserved attempt directly and publish a terminal node record
  atomically in the manifest for downstream reconciliation. Production pass
  flows settle through the RunStore attempt session (`execute-attempt!`) and
  publish with `write-node-record!`; this direct-settlement entry remains for
  callers that manage the attempt lifecycle themselves."
  [system run-store pass-id work state details]
  (when-not (terminal-states state) (fail! "work state must be terminal"))
  (let [finished (store/finish-attempt! system run-store (get work "id") state details)]
    (write-node-record! system run-store pass-id work finished details)))

(defn record-distillation!
  "Persist a terminal distillation record with a stable ID for Kafka replay."
  [system run-store pass-id direction node-id content state]
  (when-not (and (directions direction) (terminal-states state))
    (fail! "distillation requires a direction and terminal state"))
  (let [content (validate-markdown content)
        id (str (UUID/nameUUIDFromBytes
                 (.getBytes (str pass-id ":" direction ":" node-id ":" (revisions/sha256-hex content)) "UTF-8")))
        record {"id" id "pass_id" pass-id "direction" direction "node_id" node-id
                "content" content "sha256" (revisions/sha256-hex content) "state" state
                "created_at" (store/now run-store)}]
    (store/update! system run-store
                   (fn [manifest]
                     (let [path ["passes" pass-id "distillations" id]
                           existing (get-in manifest path)]
                       (when (and existing (not= existing record))
                         (fail! "distillation id collision"))
                       (-> manifest
                           (assoc-in path record)
                           (assoc-in ["passes" pass-id "distillations_by_node" direction node-id] id)))))
    record))

(defn node-record [system run-store pass-id node-id]
  (get-in (store/load-manifest system run-store) ["passes" pass-id "nodes" node-id]))

(defn distillation-record [system run-store pass-id distillation-id]
  (get-in (store/load-manifest system run-store)
          ["passes" pass-id "distillations" distillation-id]))

(defn backward-order [nodes]
  (vec (reverse (scheduler/topological-order nodes))))

(defn backward-pass
  "Run diagnosis over every node in reverse topological order, including nodes
  with empty evidence."
  [nodes evidence-by-node diagnose-node]
  (let [by-id (into {} (map (juxt #(get % "id") identity)) nodes)
        outcomes
        (reduce (fn [outcomes node]
                  (let [id (get node "id")
                        evidence (vec (get evidence-by-node id []))
                        result (diagnose-node node evidence)
                        outcome {"state" (or (:state result) (get result "state") "done")
                                 "evidence" evidence
                                 "causes" (vec (or (:causes result) (get result "causes") []))
                                 "markdown" (or (:markdown result) (get result "markdown"))}]
                    (assoc outcomes id outcome)))
                {} (mapv by-id (backward-order nodes)))]
    {"direction" "backward" "nodes" outcomes
     "order" (backward-order nodes)}))

(defn require-verifier!
  "Require an explicit callable verifier, not an IFn lookup value. This checks
  the collaborator, not its independence or the freshness of its evidence."
  [verifier]
  (when-not (and (ifn? verifier)
                 (not (or (coll? verifier) (keyword? verifier) (symbol? verifier))))
    (errors/throw-error "forward pass requires an explicit independent verifier")))

(defn- passed-verdict? [verdict]
  (and (map? verdict)
       (or (contains? verdict :passed) (contains? verdict "passed"))
       (every? (fn [key]
                 (or (not (contains? verdict key)) (true? (get verdict key))))
               [:passed "passed"])))

(defn forward-pass
  "Run node work through the existing dependency scheduler, then invoke an
  independent verifier on the complete outcome map."
  ([nodes execute-node verify] (forward-pass nodes execute-node verify {}))
  ([nodes execute-node verify {:keys [workers on-progress completed admission-allowed? await-admission!]
                               :or {workers 1 on-progress (fn [& _] nil)}}]
   (require-verifier! verify)
   (let [by-id (into {} (map (juxt #(get % "id") identity)) nodes)
         outcomes (atom (or completed {}))
         run-node (fn [id]
                    (let [node (get by-id id)
                          result (execute-node node (select-keys @outcomes (get node "deps")))]
                      (swap! outcomes assoc id result)
                      (when (= "failed" (get result "state"))
                        (errors/throw-error (or (get result "error") "node failed")))
                      result))
         on-state (fn [id state details]
                    (when (contains? #{"blocked" "failed"} state)
                      (swap! outcomes update id #(or % {"state" state "error" (:error details)}))))
         stats (scheduler/run-dag
                (into {} (map (fn [[id node]] [id {:deps (get node "deps")}])) by-id)
                run-node workers on-state
                (cond-> {:on-progress on-progress :completed completed}
                  admission-allowed? (assoc :admission-allowed? admission-allowed?)
                  await-admission! (assoc :await-admission! await-admission!)))
         _ (when await-admission! (await-admission!))
         verdict (verify @outcomes)]
     {"direction" "forward" "nodes" @outcomes "counts" stats
      "verification" verdict
      "verified" (and (zero? (+ (:failed stats) (:blocked stats)))
                       (passed-verdict? verdict))})))

(defn with-distillation-cap
  "Distill once for a node in a pass, persist through `record!`, then update
  state with the immutable Markdown version."
  [state node-id distill record! update-state]
  (when (:distilled? state)
    (throw (ex-info (str "node already distilled in this pass: " node-id)
                    {:pass-controller/error :distillation-cap :node-id node-id})))
  (let [markdown (distill)
        _ (record! markdown)]
    (update-state (assoc state :distilled? true) markdown)))

(defn run-pass!
  "Create and execute a durable directional pass."
  [system run-store options]
  (let [{:keys [direction nodes settings markdown model execute-node diagnose-node
                evidence-by-node verifier workers outbox-dir identity distill]} options]
    (when-not (contains? #{"forward" "backward"} direction)
      (errors/throw-error "direction must be forward or backward"))
    (when (= direction "forward")
      (require-verifier! verifier))
    (let [settings (merge settings (or (get settings "settings") {}))
          manifest (store/load-manifest system run-store)
          active (last (filter #(and (= direction (get % "direction"))
                                     (= (revisions/active-id manifest) (get % "revision_id"))
                                     (not (contains? #{"failed" "cancelled"} (get % "state"))))
                               (vals (get manifest "passes" {}))))
          pass (or active (start-pass! system run-store
                                              (assoc settings "revision_id" (revisions/active-id manifest)
                                                             "direction" direction)
                                              markdown))
          pass-id (get pass "id")
          _ (when (and active (seq markdown))
              (doseq [[node-id content] (get markdown direction)]
                (when-not (get-in active ["markdown" direction node-id])
                  (put-markdown! system run-store pass-id direction node-id content))))
          reconcile! (fn []
                       (let [snapshot (get-in (store/load-manifest system run-store) ["passes" pass-id])]
                         (facts/reconcile-pass! system {:outbox-dir outbox-dir :identity identity}
                                                snapshot (get snapshot "revision_id"))))
          reserve-work-runnable! (fn [id node-model index]
                                   (loop []
                                     (runtime-control/await-runnable! system run-store)
                                     (let [work (try
                                                  (reserve-work! system run-store pass-id direction id node-model index)
                                                  (catch clojure.lang.ExceptionInfo error
                                                    (if (:runtime-control/paused (ex-data error))
                                                      ::paused
                                                      (throw error))))]
                                       (if (= ::paused work) (recur) work))))
          distill! (fn [id model index failure]
                     (let [path ["passes" pass-id "markdown" direction id]
                           input (get-in (store/load-manifest system run-store) path)
                           work (reserve-work-runnable! id model index)
                           result (try
                                    (when (get-in manifest ["attempts" (get work "id")])
                                      (errors/throw-error "previous distillation was interrupted"))
                                    (let [value (distill id failure (get input "content"))
                                          markdown (or (:markdown value) (get value "markdown"))]
                                      (when-not (string? markdown)
                                        (errors/throw-error "distiller returned no Markdown"))
                                      {:markdown markdown})
                                    (catch Exception error {:error (ex-message error)}))
                           state (if (:error result) "failed" "done")
                           version (when-let [body (:markdown result)]
                                     (revise-markdown! system run-store pass-id direction id body
                                                              (get failure "attempt_id")))
                           record (record-distillation! system run-store pass-id direction id
                                                               (or (:markdown result) (:error result)) state)]
                       (store/finish-attempt! system run-store (get work "id") state
                                                  {:error (:error result)})
                       (store/update! system run-store
                                          #(assoc-in % ["passes" pass-id "distillations" (get record "id") "markdown_version"]
                                                     (get (or version input) "version_id")))
                       (reconcile!)
                       version))
          execute-one (fn [node input]
                        (let [id (get node "id")
                              node-settings (get settings id)
                              node-model (or (get node-settings "model") model)
                              retries (or (get node-settings "retries") 0)]
                          (loop [index 0]
                            (let [work (reserve-work-runnable! id node-model index)]
                              (if (not= "running" (get work "state"))
                                ;; A restarted reservation returns its already-settled
                                ;; attempt: reuse the record without re-execution or
                                ;; re-settlement.
                                (assoc work "attempt_id" (get work "id"))
                                (let [outcome (try
                                                {:value (store/execute-attempt!
                                                         system run-store work
                                                         ;; The pass worker's own result
                                                         ;; contract is adapted to the
                                                         ;; canonical worker shape; the
                                                         ;; original value rides under
                                                         ;; "pass/value" for the caller.
                                                         (fn [_dir]
                                                           (when (get-in manifest ["attempts" (get work "id")])
                                                             (errors/throw-error "previous attempt was interrupted"))
                                                           (let [value (if (= direction "forward")
                                                                         (execute-node node input node-model work)
                                                                         (diagnose-node node input node-model work))]
                                                             {"artifacts" (or (get value "artifacts") {})
                                                              "metrics" (or (:metrics value) (get value "metrics"))
                                                              "pass/value" value}))
                                                         {:settle (fn [_ result]
                                                                    (let [value (get result "pass/value")]
                                                                      {:state (or (:state value) "done")
                                                                       :metrics (get result "metrics")
                                                                       :artifacts (get result "artifacts")
                                                                       :error (:error value)}))})}
                                                (catch Exception error {:error error}))
                                      settled (fn []
                                                (get-in (store/load-manifest system run-store)
                                                        ["attempts" (get work "id")]))]
                                  (if-let [_error (:error outcome)]
                                    (let [record (write-node-record!
                                                  system run-store pass-id work (settled)
                                                  {:intermediate? (or (< index retries)
                                                                      (and distill (= index retries)))})]
                                      (cond
                                        (< index retries) (recur (inc index))
                                        (and distill (= index retries)
                                             (distill! id node-model (inc index) record))
                                        (recur (+ index 2))
                                        :else record))
                                    (let [value (get-in outcome [:value "pass/value"])
                                          record (write-node-record! system run-store pass-id work (settled) nil)]
                                      (reconcile!)
                                      (merge value record {"markdown" (or (:markdown value) (get value "markdown"))})))))))))
          persisted (fn [node]
                      (let [record (node-record system run-store pass-id (get node "id"))]
                        (when (= "done" (get record "state")) record)))
          result (if (= direction "forward")
                   (forward-pass nodes (fn [node deps]
                                         (or (persisted node) (execute-one node deps)))
                                 verifier
                                 {:workers (or workers 1)
                                  :admission-allowed? (fn [_] (runtime-control/admission-allowed? system run-store))
                                  :await-admission! #(runtime-control/await-runnable! system run-store)
                                  :completed (into {} (keep (fn [node]
                                                              (when-let [r (persisted node)] [(get node "id") r])) nodes))})
                   (backward-pass nodes evidence-by-node
                                  (fn [node evidence]
                                    (if (seq evidence)
                                      (execute-one node evidence)
                                      {"state" "missing_evidence" "evidence" [] "causes" []
                                       "pass_id" pass-id "direction" direction
                                       "finished_at" (str (java.time.Instant/now))}))))]
      (runtime-control/await-runnable! system run-store)
      (doseq [[id outcome] (get result "nodes")
              :when (nil? (node-record system run-store pass-id id))]
        (store/update! system run-store
                           #(assoc-in % ["passes" pass-id "nodes" id]
                                      (merge {"direction" direction
                                              "finished_at" (str (java.time.Instant/now))}
                                             outcome))))
      (store/update! system run-store #(assoc-in % ["passes" pass-id "state"]
                                                (if (and (= direction "forward") (not (get result "verified")))
                                                  "failed" "done")))
      (reconcile!)
      (assoc result "pass_id" pass-id))))
