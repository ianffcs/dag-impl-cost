(ns impl-dag.runtime-control
  (:require [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as run-store]))

(defn snapshot
  "Return the durable control view; old manifests default to running v0."
  [manifest]
  (merge {"requested_state" "running"
          "observed_state" "running"
          "control_version" 0
          "acknowledged_version" 0}
         (get manifest "runtime_control")))

(defn pause-requested? [manifest]
  (= "paused" (get (snapshot manifest) "requested_state")))

(defn admission-allowed?
  "True when the run's durable control view is not paused. Reads the manifest
  under its lock, so it takes the injected system first."
  [system store]
  (not (pause-requested? (run-store/load-manifest system store))))

(defn effective-in-flight-limit
  "Bound durable admission policy by the run's reviewed/startup worker ceiling."
  [manifest worker-cap]
  (min worker-cap (get (snapshot manifest) "max_in_flight" 64)))

(defn guard-admission! [manifest]
  (when (pause-requested? manifest)
    (throw (ex-info "runtime control is paused"
                    {:runtime-control/paused true
                     :control-version (get (snapshot manifest) "control_version")}))))

(defn await-runnable!
  "Wait outside the manifest lock while paused and acknowledge only after all
  admitted attempts have settled. A system callback can make the wait
  deterministic in tests; production polls briefly for cross-process changes."
  [system store]
  (loop []
    (let [manifest (run-store/load-manifest system store)
          current (snapshot manifest)]
      (if-not (= "paused" (get current "requested_state"))
        true
        (do
          (run-store/update!
           system store
           (fn [latest]
             (let [latest-control (snapshot latest)]
               (if (= "paused" (get latest-control "requested_state"))
                 (let [unresolved? (seq (run-store/unresolved-attempts latest))]
                   (assoc latest "runtime_control"
                          (assoc latest-control
                                 "observed_state" (if unresolved? "draining" "paused")
                                 "acknowledged_version" (if unresolved?
                                                           (get latest-control "acknowledged_version")
                                                           (get latest-control "control_version")))))
                 latest))))
          ((or (:runtime-control-wait system) #(Thread/sleep 25)))
          (recur))))))

(defn command!
  "Persist a versioned pause/resume request under manifest.lock only."
  [system out-dir request]
  (when-not (and (map? request)
                 (every? #(and (string? (get request %)) (seq (get request %)))
                         ["run_id" "revision_id" "command_id"])
                 (integer? (get request "expected_control_version"))
                 (not (neg? (get request "expected_control_version")))
                 (or (contains? #{"pause" "resume"} (get request "action"))
                     (and (= "configure_rate" (get request "action"))
                          (integer? (get request "max_in_flight"))
                          (<= 1 (get request "max_in_flight") 64))))
    (throw (ex-info "invalid runtime control request" {:runtime-control/error true})))
  (let [store (run-store/open-existing system out-dir)]
    (run-store/with-transaction!
     system store
     (fn [manifest commit!]
       (when-not (and (= (get request "run_id") (get manifest "feature_id"))
                      (= (get request "revision_id") (revisions/active-id manifest)))
         (throw (ex-info "runtime control run or revision does not match" {:runtime-control/error true})))
       (let [control (snapshot manifest)
             commands (get-in manifest ["runtime_control" "commands"] {})
             prior (get commands (get request "command_id"))]
         (if prior
           (do
             (when-not (= request (get prior "request"))
               (throw (ex-info "runtime control command id was reused with a different payload"
                               {:runtime-control/error true})))
             (get prior "response"))
           (do
             (when-not (= (get request "expected_control_version")
                          (get control "control_version"))
               (throw (ex-info "runtime control version is stale" {:runtime-control/error true})))
             (let [action (get request "action")
                   configure? (= "configure_rate" action)
                   _ (when (and configure?
                                (not (and (= "paused" (get control "requested_state"))
                                          (= "paused" (get control "observed_state"))
                                          (= (get control "control_version")
                                             (get control "acknowledged_version")))))
                       (throw (ex-info "rate can only change while runtime is acknowledged paused"
                                       {:runtime-control/error true})))
                   next-control (cond-> (assoc control
                                               "requested_state" (if (= "pause" action) "paused" "running")
                                               "control_version" (inc (get control "control_version")))
                                  configure? (assoc "requested_state" "paused"
                                                    "observed_state" "paused"
                                                    "max_in_flight" (get request "max_in_flight")
                                                    "acknowledged_version" (inc (get control "control_version"))))
                   next-control (if (and (= "pause" (get request "action"))
                                         (seq (run-store/unresolved-attempts manifest)))
                                  (assoc next-control "observed_state" "draining")
                                  next-control)
                   response (select-keys next-control
                                         ["requested_state" "observed_state" "control_version"
                                          "acknowledged_version" "max_in_flight"])
                   next (assoc manifest "runtime_control"
                               (assoc next-control "commands"
                                      (assoc commands (get request "command_id")
                                             {"request" request "response" response})))]
               (commit! next)
               response))))))))
