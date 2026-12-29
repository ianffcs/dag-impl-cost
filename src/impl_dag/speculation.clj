(ns impl-dag.speculation
  "Isolated candidate attempts and conditional settlement against reviewed inputs."
  (:require [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.executor :as executor]
            [impl-dag.judgment :as judgment]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]))

(defn- reviewed-inputs [manifest node-id revision-id]
  (when-not (= revision-id (revisions/active-id manifest))
    (errors/throw-error "candidate revision is no longer active"))
  (let [[bundle routing] (revisions/checked-active manifest)
        node (some #(when (= node-id (get % "id")) %) (get-in bundle ["dag" "nodes"]))
        model (judgment/exec-model (judgment/decision routing node-id))]
    (when-not bundle
      (errors/throw-error "speculation requires an active reviewed revision"))
    (when-not node
      (errors/throw-error (str "unknown active revision node: " node-id)))
    (when (str/blank? model)
      (errors/throw-error "reviewed node has no execution model"))
    [node model]))

(defn- assumptions-for [node assumptions]
  (let [deps (get node "deps")]
    (when-not (and (map? assumptions) (= (count deps) (count assumptions))
                   (= (set deps) (set (keys assumptions))))
      (errors/throw-error "assumptions must name every declared dependency exactly once"))
    (into {}
          (map (fn [[dep assumption]]
                 (let [{:strs [attempt_id artifacts artifact_hashes]} assumption]
                   (when-not (and (map? assumption)
                                  (string? attempt_id) (not (str/blank? attempt_id))
                                  (map? artifacts) (map? artifact_hashes)
                                  (= (set (keys artifacts)) (set (keys artifact_hashes))))
                     (errors/throw-error (str "invalid artifact provenance for " dep)))
                   [dep (select-keys assumption ["attempt_id" "artifacts" "artifact_hashes"])])))
          assumptions)))

(defn- dependency-ids [assumptions]
  (into {} (map (fn [[dep assumption]] [dep (get assumption "attempt_id")])) assumptions))

(defn- producer-inputs [system store manifest revision-id assumptions promotion?]
  (into {}
        (map (fn [[dep {:strs [attempt_id artifacts artifact_hashes]}]]
               (let [producer (get-in manifest ["attempts" attempt_id])
                     state (get producer "state")]
                 (when (and promotion? (not= attempt_id (get-in manifest ["accepted" dep])))
                   (errors/throw-error (str "accepted producer changed: " dep)))
                 (when-not (and (= attempt_id (get producer "id"))
                                (= dep (get producer "node_id"))
                                (store/attempt-in-revision? manifest producer revision-id)
                                (or (= state "done")
                                    (and (not promotion?) (= state "running"))))
                   (errors/throw-error (str "invalid assumed producer for " dep)))
                 (when (and (= state "done")
                            (or (not= artifacts (get producer "artifacts"))
                                (not= artifact_hashes (get producer "artifact_hashes"))))
                   (errors/throw-error (str "producer artifact changed: " dep)))
                 (try
                   (store/validate-artifacts system store (assoc producer "artifacts" artifacts
                                                                 "artifact_hashes" artifact_hashes) true)
                   (catch clojure.lang.ExceptionInfo exc
                     (if (errors/feature-run-error? exc)
                       (errors/throw-error (str "producer artifact changed: " dep ": " (ex-message exc)))
                       (throw exc))))
                 [dep {"attempt_id" attempt_id "model" (get producer "model")
                       "artifact_hashes" artifact_hashes
                       "artifacts" (update-vals artifacts #(str (store/attempt-dir store attempt_id) "/" %))}])))
        assumptions))

(defn launch!
  "Launch an isolated candidate for one reviewed node. Inputs are JSON-shaped."
  [system store worker node-id assumptions {:keys [revision-id max-total-attempts admission-guard]
                                            :or {max-total-attempts 32}}]
  (when-not (executor/isolated? worker)
    (errors/throw-error "speculation requires an isolated executor"))
  (when-not (pos-int? max-total-attempts)
    (errors/throw-error "maximum total attempts must be positive"))
  (let [manifest (store/load-manifest system store)
        revision-id (or revision-id (revisions/active-id manifest))
        [node model] (reviewed-inputs manifest node-id revision-id)
        assumptions (assumptions-for node assumptions)
        inputs {"dependencies" (dependency-ids assumptions)
                "assumptions" assumptions "reviewed_node" node}
        worker-inputs (volatile! nil)
        attempt (store/begin-attempt!
                 system store node-id revision-id inputs model
                 {:speculative true :max-total-attempts max-total-attempts
                  :admission-guard
                  (fn [current]
                    (when admission-guard (admission-guard current))
                    (when-not (= [node model] (reviewed-inputs current node-id revision-id))
                      (errors/throw-error "candidate no longer matches the reviewed node and model"))
                    (vreset! worker-inputs
                             (producer-inputs system store current revision-id assumptions false)))})
        id (get attempt "id")]
    (store/execute-attempt!
     system store attempt
     (fn [dir] (executor/execute worker node @worker-inputs dir))
     {:settle (fn [attempt result]
                (let [artifacts (get result "artifacts")
                      metrics (get result "metrics")]
                  {:metrics metrics :artifacts artifacts
                   :artifact-hashes (store/fingerprint-artifacts system store (assoc attempt "artifacts" artifacts))}))
      :failure-extras (fn [error]
                        {:rejection-reason (or (ex-message error) "worker failed")})})
    id))

(defn promote!
  "Promote a candidate only while the accepted producers match its assumptions."
  [system store attempt-id]
  (store/settle-candidate!
   system store attempt-id
   {:promotion-guard
    (fn [manifest {:strs [revision_id node_id model inputs]}]
      (let [[node routed-model] (reviewed-inputs manifest node_id revision_id)
            assumptions (assumptions-for node (get inputs "assumptions"))]
        (when-not (= [node routed-model] [(get inputs "reviewed_node") model])
          (errors/throw-error "candidate no longer matches its reviewed node and model"))
        (when-not (= (dependency-ids assumptions) (get inputs "dependencies"))
          (errors/throw-error "candidate dependency bindings do not match its assumptions"))
        (producer-inputs system store manifest revision_id assumptions true)))}))

(defn reject!
  "Record the rejection of a current candidate without altering accepted work."
  [system store attempt-id reason]
  (store/settle-candidate! system store attempt-id {:reason (or reason "rejected")}))
