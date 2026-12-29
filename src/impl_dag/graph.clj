(ns impl-dag.graph
  "Application layer for the reviewed adaptive DAG graph UI."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.adaptive-facts :as facts]
            [impl-dag.passes :as passes]
            [impl-dag.revisions :as revisions]
            [impl-dag.roles :as roles]
            [impl-dag.run-store :as run-store]))

(defn application [system out-dir]
  {:system system :out-dir out-dir
   :store (run-store/run-store system out-dir)})

(declare state node start-pass!)

(defn- telemetry-options [app manifest]
  {:outbox-dir (or (get-in app [:system :env "OBS_OUTBOX_DIR"])
                   (get-in manifest ["observability" "outbox_dir"])
                   (str (:out-dir app) "/.observability"))
   :identity {:run-id (or (get manifest "run_id") (get manifest "feature_id") "unknown")
              :user-id (or (get manifest "user_id") "unknown")}})

(defn launch-pass!
  "Start one reviewed directional pass and return its record plus internal future."
  [app payload {:keys [system executor verifier distill]}]
  (when (= "forward" (get payload "direction"))
    (passes/require-verifier! verifier))
  (let [pass (start-pass! app payload)
        direction (get payload "direction")
        manifest (run-store/load-manifest (:system app) (:store app))
        [revision parsed-routing] (revisions/checked-active manifest)
        routing (:raw parsed-routing)
        nodes (get-in revision ["dag" "nodes"])
        settings (into {} (for [[id setting] (get-in pass ["settings" "settings"])]
                            [id (update setting "model"
                                        #(or % (if (= direction "forward")
                                                 (get-in routing ["decisions" id "exec_model"])
                                                 (get routing "verification_model"))))]))
        model (get routing "verification_model")
        ;; Only a backward pass reads evidence, so only it pays for hashing.
        forward-evidence (merge (when (= "backward" direction)
                                  (update-vals (run-store/accepted-attempts
                                                (:system app) (:store app) (get revision "id") manifest)
                                               #(get % "id")))
                                (into {} (for [[id attempt] (get manifest "attempts")
                                               :when (and (= "forward" (get attempt "direction"))
                                                          (= "done" (get attempt "state"))
                                                          (= (get revision "id") (get attempt "revision_id")))]
                                           [(get attempt "node_id") id])))
        work (future
               (try
                 (run-store/with-owner
                  (:system app)
                  (:store app)
                  (fn []
                    ((requiring-resolve 'impl-dag.pass-controller/run-pass!)
                     system (:store app)
                     {:direction direction :nodes nodes
                      :settings (merge {"revision_id" (get revision "id")
                                        "max_forward_rounds" 1 "max_backward_rounds" 1
                                        "max_attempts" 32 "settings" settings}
                                       settings)
                      :model model
                      :execute-node (fn [node dependencies node-model work]
                                      (executor node dependencies
                                                (or node-model (get-in routing ["decisions" (get node "id") "exec_model"]))
                                                work))
                      :diagnose-node (fn [node evidence node-model work]
                                       (executor (assoc node "evidence" evidence) evidence node-model work))
                      :evidence-by-node (into {}
                                              (for [[id attempt-id] forward-evidence
                                                    :let [attempt (get-in manifest ["attempts" attempt-id])]
                                                    :when attempt]
                                                [id [{"id" attempt-id "producer" id
                                                      "artifacts" (get attempt "artifacts")}]]))
                      :outbox-dir (:outbox-dir (telemetry-options app manifest))
                      :identity (:identity (telemetry-options app manifest))
                      :distill distill
                      :verifier (fn [outcomes] (verifier revision outcomes))})))
                 (catch Exception error
                   (run-store/update! (:system app) (:store app)
                                      #(update-in % ["passes" (get pass "id")]
                                                  assoc "state" "failed" "error" (ex-message error))))))]
    {:record {"id" (get pass "id") "state" "running"} :future work}))

(defn- split-page
  "Split a rendered graph page into the page without run data and its report."
  [html]
  (let [[_ before report after]
        (re-matches #"(?s)(.*?const DATA = await loadReport\()(\{[^\n]*\})(\);\n.*)" html)]
    (when-not report
      (throw (ex-info "graph HTML has no embedded report; render the graph again"
                      {:graph/error true})))
    {:page (str before "\"__DAG_REPORT__\"" after)
     :report (json/read-str report)}))

(defn serve!
  "Start the loopback graph transport against this reviewed run application."
  [app html & [options]]
  (let [manifest (run-store/load-manifest (:system app) (:store app))]
    (doseq [pass (vals (get manifest "passes"))]
      (facts/reconcile-pass! (:system app) (telemetry-options app manifest) pass (get pass "revision_id"))))
  (let [{:keys [page report]} (split-page html)]
    ((requiring-resolve 'impl-dag.graph-server/serve!)
     (merge (dissoc options :system :executor :verifier :distill)
            {:html page
             :report (constantly report)
             :state #(state app)
             :node #(node app %)
             :pass (fn [payload]
                     (:record (launch-pass! app payload options)))}))))

(defn- reviewed [manifest]
  (let [[revision _] (revisions/checked-active manifest)]
    (when-not revision
      (throw (ex-info "graph requires an active reviewed revision" {:graph/error true})))
    revision))

(defn- node-ids [revision]
  (set (map #(get % "id") (get-in revision ["dag" "nodes"]))))

(defn- pass-settings [revision direction settings]
  (when-not (contains? #{"forward" "backward"} direction)
    (throw (ex-info "direction must be forward or backward" {:graph/error true})))
  (when-not (and (map? settings) (seq settings))
    (throw (ex-info "settings must be a non-empty node keyed object" {:graph/error true})))
  (let [ids (node-ids revision)]
    (doseq [[node-id directions] settings]
      (when-not (and (string? node-id) (ids node-id))
        (throw (ex-info (str "unknown graph node: " node-id) {:graph/error true})))
      (when-not (and (map? directions) (map? (get directions direction))
                     (= #{direction} (set (keys directions))))
        (throw (ex-info "settings must contain the selected direction for each node" {:graph/error true})))
      (let [entry (get directions direction)]
        (when-not (and (map? entry)
                       (or (nil? (get entry "model"))
                           (and (string? (get entry "model")) (not (str/blank? (get entry "model")))))
                       (integer? (get entry "retries"))
                       (<= 0 (get entry "retries") 10))
          (throw (ex-info "each direction setting requires nullable model and integer retries from 0 to 10"
                          {:graph/error true})))))))

(defn role-routes [system]
  (into {}
        (for [[role binding] (get-in system [:role-config :roles])
              :let [provider (get-in system [:role-config :providers (:provider binding)])]]
          [(name role) (roles/route-summary-document role binding provider)])))

(defn state [{:keys [store system]}]
  (let [manifest (run-store/load-manifest system store)
        revision (reviewed manifest)
        accepted (run-store/accepted-attempts system store (get revision "id") manifest)
        integrity (run-store/check-integrity system store manifest)]
    {"revision_id" (get revision "id")
     "dag" (get revision "dag")
     "routing" (get revision "routing")
     "role_routes" (role-routes system)
     "accepted" (into {} (map (fn [[node attempt]]
                                 [node (select-keys attempt ["id" "state" "model" "artifacts" "artifact_hashes"])])
                               accepted))
     "attempts" (get manifest "attempts" {})
     "passes" (get manifest "passes" {})
     "settings" (into {} (for [direction ["forward" "backward"]]
                           [direction
                            (into {} (for [[node directions] (get-in manifest ["graph_settings" direction] {})]
                                       [node {direction directions}]))]))
     "integrity_checked" (boolean integrity)}))

(defn node [{:keys [store system]} node-id]
  (let [manifest (run-store/load-manifest system store)
        revision (reviewed manifest)]
    (when-let [node (some #(when (= node-id (get % "id")) %)
                          (get-in revision ["dag" "nodes"]))]
      (let [attempt-id (get (run-store/accepted-pointers manifest) node-id)
            _ (when (and attempt-id
                         (not (run-store/attempt-matches?
                               manifest node-id (get-in manifest ["attempts" attempt-id])
                               (get revision "id"))))
                (throw (ex-info "accepted attempt does not match the revision"
                                {:graph/error true})))
            attempt (or (get-in manifest ["attempts" attempt-id])
                        (->> (vals (get manifest "attempts"))
                             (filter #(and (= node-id (get % "node_id"))
                                           (= "forward" (get % "direction"))
                                           (= "done" (get % "state"))))
                             (sort-by #(get % "finished_at")) last))]
        (when attempt (run-store/validate-artifacts system store attempt (boolean attempt-id)))
        {"id" node-id "node" node
         "decision" (get-in revision ["routing" "decisions" node-id])
         "attempt" (when attempt (select-keys attempt ["id" "state" "model" "artifacts" "artifact_hashes"]))
         "history" (vec (sort-by #(get % "created_at")
                                 (for [[pass-id pass] (get manifest "passes" {})
                                       direction ["forward" "backward"]
                                       version (concat (get-in pass ["markdown_history" direction node-id])
                                                       [(get-in pass ["markdown" direction node-id])])
                                       :when version]
                               {"pass_id" pass-id "direction" direction
                                "version_id" (get version "version_id")
                                "content" (get version "content")
                                "created_at" (get version "created_at")})))}))))

(defn start-pass! [{:keys [store system]} payload]
  (let [{:strs [direction revision_id settings]} payload]
    (run-store/with-owner
     system
     store
     (fn []
       (let [manifest (run-store/load-manifest system store)
             revision (reviewed manifest)]
         (when-not (= revision_id (get revision "id"))
           (throw (ex-info "stale graph revision" {:graph/error true :stale true})))
         (pass-settings revision direction settings)
         (when (some #(= "running" (get % "state")) (vals (get manifest "passes" {})))
           (throw (ex-info "overlapping graph passes are not allowed" {:graph/error true :overlap true})))
         (let [direction-settings (into {} (map (fn [[id m]] [id (get m direction)]) settings))
               markdown {direction (into {} (for [node (get-in revision ["dag" "nodes"])
                                                   :let [id (get node "id")]]
                                               [id (str "# " id "\n\n" (get node "brief") "\n")]))}
               record (passes/start-pass! system store {"revision_id" revision_id
                                                 "direction" direction
                                                 "max_attempts" 32
                                                 "settings" direction-settings}
                                          markdown)]
           (run-store/update! system store #(assoc-in % ["graph_settings" direction] direction-settings))
           record))))))
