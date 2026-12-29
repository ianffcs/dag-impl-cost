(ns impl-dag.run-store
  "Locked durable adaptive history. The manifest is authoritative and its JSON
  data uses the same string keys and schema version as the Python writer.

  Every operation that performs filesystem or lock I/O takes the injected
  system first and the RunStore second, e.g. [system store ...]. Pure manifest
  transformations keep value-only signatures and never receive the system."
  (:require [clojure.data.json :as json]
            [impl-dag.errors :as errors]
            [impl-dag.persisted-schema :as schema]
            [observability.io :as io])
  (:import [java.io IOException]
           [java.nio.file Path]
           [java.util UUID]))

(def ^:private unresolved-states #{"running" "indeterminate"})
(def ^:private terminal-states #{"done" "failed" "interrupted" "cancelled"})

(defn fail! [message]
  (errors/throw-error message {:run-store/error true}))

(defn- with-lock [system store path thunk]
  (try
    (let [fs (:fs system)
          root (:root store)
          _ (when-not (io/owned-directory? fs root)
              (fail! (str "adaptive store directory is missing or is a symlink: " root)))
          lock (loop []
                 (if-let [handle (io/acquire-lock! fs path)]
                   handle
                   (do (Thread/sleep 10) (recur))))]
      (try (thunk) (finally (io/release-lock! fs lock))))
    (catch IOException exc
      (fail! (str "adaptive store IO failed at " path ": " (ex-message exc))))))

(defn- empty-manifest [system out-dir]
  (let [fs (:fs system)
        feature-id (try
                     (some-> (io/read-file fs (str out-dir "/feature.json")) json/read-str (get "id"))
                     (catch Exception _ nil))]
    {"schema_version" 1
     "feature_id" feature-id
     "active_revision" nil
     "revisions" []
     "attempts" {}
     "passes" {}
     "accepted" {}
     "directional_limits" {}
     "directional_usage" {"forward" [] "backward" []}
     "verification" {}}))

(defn- persist! [system store manifest]
  (io/write-synced! (:fs system) (:manifest-path store)
                    (str (json/write-str manifest :indent true) "\n")))

(defonce ^:private warned-open-dirs (atom #{}))

(defn- warn-open-dir! [out-dir]
  (let [[warned _] (swap-vals! warned-open-dirs conj out-dir)]
    (when-not (contains? warned out-dir)
      (binding [*out* *err*]
        (println (str "impl-dag: warning: run directory " out-dir
                      " may be readable by other accounts; close it with chmod 700"))))))

(defn- private-run-dir! [system out-dir]
  (when (false? (io/private-directory! (:fs system) out-dir))
    (warn-open-dir! out-dir)))

(defn ensure-run-dir!
  "Create a run output directory private to its owner. An existing one keeps
  its mode, with one warning when other accounts may read it."
  [system out-dir]
  (let [fs (:fs system)
        out-dir (io/canonical-path fs out-dir)]
    (try
      (private-run-dir! system out-dir)
      (catch IOException exc
        (fail! (str "cannot create run directory " out-dir ": " (ex-message exc)))))))

(defn- owned-root [system out-dir]
  (let [fs (:fs system)]
    (try
      (private-run-dir! system out-dir)
      (io/private-directory! fs (str out-dir "/.adaptive"))
      (io/owned-directory! fs out-dir ".adaptive" false)
      (catch IOException exc
        (fail! (str "cannot open owned adaptive directory in " out-dir ": " (ex-message exc)))))))

(defn with-run-owner
  "Serialize coordinators in an output directory without creating a manifest."
  [{:keys [fs] :as system} out-dir thunk]
  (let [root (owned-root system (io/canonical-path fs out-dir))]
    (with-lock system {:root root} (str root "/owner.lock") thunk)))

(defn- decode-manifest [manifest-path text]
  (let [manifest (try (schema/decode text)
                      (catch Exception exc
                        (fail! (str "invalid adaptive run manifest " manifest-path ": " (ex-message exc)))))]
    (when-not (schema/supported? :manifest manifest)
      (fail! (str "unsupported adaptive run manifest " manifest-path)))
    manifest))

(defn run-store
  "Open the store, initializing a missing manifest under the manifest lock."
  [{:keys [fs] :as system} out-dir]
  (let [out-dir (io/canonical-path fs out-dir)
        root (owned-root system out-dir)
        manifest-path (str root "/manifest.json")
        store {:system system :out-dir out-dir :root root
               :manifest-path manifest-path
               :manifest-lock (str root "/manifest.lock")
               :owner-lock (str root "/owner.lock")}]
    (with-lock system store (:manifest-lock store)
      (fn []
        (let [raw (io/read-owned-file fs manifest-path)
              _ (when (some? raw) (decode-manifest manifest-path raw))
              attempts (try (io/owned-directory! fs root "attempts" false)
                            (catch IOException exc
                              (fail! (str "cannot open owned attempts directory in " root ": " (ex-message exc)))))]
          (when (nil? raw) (persist! system store (empty-manifest system out-dir)))
          (assoc store :attempts-dir attempts))))))

(declare read-manifest)

(defn open-existing
  "Open an already initialized adaptive store without creating or repairing it."
  [{:keys [fs] :as system} out-dir]
  (let [out-dir (io/canonical-path fs out-dir)
        root (str out-dir "/.adaptive")
        _ (when-not (io/owned-directory? fs out-dir)
            (fail! (str "output directory is missing or is a symlink: " out-dir)))
        _ (when-not (io/owned-directory? fs root)
            (fail! (str "adaptive store directory is missing or is a symlink: " root)))
        attempts-dir (str root "/attempts")
        _ (when-not (io/owned-directory? fs attempts-dir)
            (fail! (str "attempts directory is missing or is a symlink: " attempts-dir)))
        manifest-path (str root "/manifest.json")
        store {:system system :out-dir out-dir :root root
               :attempts-dir attempts-dir :manifest-path manifest-path
               :manifest-lock (str root "/manifest.lock")
               :owner-lock (str root "/owner.lock")}]
    (with-lock system store (:manifest-lock store) #(read-manifest system store))
    store))

(defn- read-manifest [system store]
  (let [manifest-path (:manifest-path store)]
    (decode-manifest manifest-path
                     (try (io/read-owned-file (:fs system) manifest-path)
                          (catch IOException exc
                            (fail! (str "invalid adaptive run manifest " manifest-path ": " (ex-message exc))))))))

(defn load-manifest
  "Read the manifest under its publication lock."
  [system store]
  (with-lock system store (:manifest-lock store) #(read-manifest system store)))

(defn- revision-entry [manifest revision-id]
  (some #(when (= revision-id (get % "id")) %) (get manifest "revisions")))

(defn carried-accepted
  "Node id -> attempt id carried into the manifest's active revision from its
  parent at activation (see `impl-dag.revisions/activate!`). Empty when none."
  [manifest]
  (into {} (get (revision-entry manifest (get manifest "active_revision")) "carried")))

(defn attempt-in-revision?
  "True when `attempt` ran in `revision-id` or was carried into it unchanged."
  [manifest attempt revision-id]
  (boolean
   (or (= revision-id (get attempt "revision_id"))
       (and (get attempt "id")
            (= (get attempt "id")
               (get-in (revision-entry manifest revision-id)
                       ["carried" (get attempt "node_id")]))))))

(defn with-transaction!
  "Call f with the manifest and a durable commit! function under its lock.
  Several commits may bracket owned filesystem effects without releasing the
  publication lock. A head or accepted-set change invalidates verification."
  [system store f]
  (with-lock system store (:manifest-lock store)
    (fn []
      (let [current (atom (read-manifest system store))
            commit! (fn [next]
                      (let [prior @current
                            next (or next prior)]
                        (when-not (schema/supported? :manifest next)
                          (fail! "manifest update must preserve schema_version 1"))
                        (let [head-changed? (not= (get next "active_revision") (get prior "active_revision"))
                              committed (cond-> next
                                          head-changed? (assoc "accepted" (carried-accepted next))
                                          (or head-changed? (not= (get next "accepted" {}) (get prior "accepted" {})))
                                          (assoc "verification" {}))]
                          (when (not= prior committed)
                            (persist! system store committed))
                          (reset! current committed))))]
        (f @current commit!)))))

(defn update!
  "Run one locked manifest transaction. A nil result leaves the manifest as-is.
  A head change clears accepted work. Head or accepted-set changes clear verification."
  [system store f]
  (with-transaction! system store (fn [manifest commit!] (commit! (f manifest)))))

(defn with-owner
  "Run thunk under the run's owner lock, serializing coordinators."
  [system store thunk]
  (with-lock system store (:owner-lock store) thunk))

(declare now)

(defn persist-pending-repair!
  "Persist a proposed repair for explicit review before it can become active."
  [system store pending]
  (when-not (and (map? pending) (map? (get pending "proposal"))
                 (string? (get pending "expected_parent")))
    (fail! "pending repair must include a proposal and expected parent"))
  (with-transaction!
    system store
    (fn [manifest commit!]
      (when (get manifest "pending_repair")
        (fail! "a repair is already awaiting review"))
      (when-not (= (get manifest "active_revision") (get pending "expected_parent"))
        (fail! "active revision changed before repair review was recorded"))
      (let [next (assoc manifest "pending_repair" pending)]
        (commit! next)
        next))))

(defn reject-pending-repair!
  "Reject the currently pending repair by its stable review id."
  [system store id reason]
  (when-not (and (string? id) (seq id) (string? reason) (seq reason))
    (fail! "pending repair rejection requires an id and reason"))
  (with-transaction!
    system store
    (fn [manifest commit!]
      (let [pending (get manifest "pending_repair")]
        (when-not (= id (get pending "id"))
          (fail! "pending repair id is stale or missing"))
        (let [next (-> manifest
                       (dissoc "pending_repair")
                       (assoc "last_rejected_repair"
                              (assoc pending "rejected_at" (now store) "rejection_reason" reason)))]
          (commit! next)
          next)))))

(defn- valid-attempt-id? [id]
  (and (string? id)
       (try (= id (str (UUID/fromString id)))
            (catch IllegalArgumentException _ false))))

(defn attempt-dir
  "The owned on-disk directory of a validated attempt id."
  [store attempt-id]
  (when-not (valid-attempt-id? attempt-id)
    (fail! "invalid attempt id"))
  (str (:attempts-dir store) "/" attempt-id))

(defn unresolved-attempts [manifest]
  (filterv #(unresolved-states (get % "state")) (vals (get manifest "attempts"))))

(defn now
  "The store clock's current instant as a string. Compatibility helper: reads
  the system captured inside the RunStore; new effectful entry points take the
  system explicitly instead."
  [store]
  (str (io/now (get-in store [:system :clock]))))

(defn initialize-directional-limits!
  "Persist calculated forward and backward round caps before paid work. Existing
  caps can only tighten, so resume cannot replenish a consumed budget."
  [system store {:keys [max-forward-rounds max-backward-rounds max-nodes max-depth]}]
  (let [requested (errors/assoc-some {}
                                     "max_forward_rounds" max-forward-rounds
                                     "max_backward_rounds" max-backward-rounds
                                     "max_nodes" max-nodes
                                     "max_depth" max-depth)]
    (when-not (every? #(and (integer? %) (not (neg? %))) (vals requested))
      (fail! "directional round limits must be non-negative integers"))
    (get (update! system store
                  (fn [manifest]
                    (let [prior (get manifest "directional_limits" {})]
                      (assoc manifest "directional_limits"
                             (merge-with min prior requested)))))
         "directional_limits")))

(declare reserve-directional-round-in-manifest)

(defn- admit-attempt!
  "The one RunStore attempt admission implementation, shared by ordinary and
  directional reservation. Runs inside one locked manifest transaction:
  optional guard, total-attempt ceiling, active revision, unresolved node
  attempt, duplicate attempt id, then owned attempt-directory creation and
  commit.

  Variations are caller-supplied:
    :revision-id  revision the attempt must belong to
    :node-id      node the attempt runs
    :caller-cap   optional caller attempt ceiling merged with the stored one
    :guard        optional fn of the manifest, run before every other rule
    :existing     optional fn of the manifest -> attempt map; when it finds
                  one, that attempt is returned and nothing is spent or
                  committed (directional idempotent reuse)
    :record       fn of attempt-id -> the attempt record to store
    :commit       fn of [manifest attempt limit] -> manifest to commit"
  [system store {:keys [revision-id node-id caller-cap guard existing record commit]}]
  (let [id (str (io/next-uuid (get-in store [:system :uuids])))]
    (with-transaction!
     system store
     (fn [manifest commit!]
       (if-let [existing-attempt (and existing (existing manifest))]
         existing-attempt
         (let [_ (when (= "paused" (get-in manifest ["runtime_control" "requested_state"]))
                   (throw (ex-info "runtime control is paused" {:runtime-control/paused true})))
               _ (when guard (guard manifest))
               prior-limit (get-in manifest ["adaptive_limits" "max_total_attempts"])
               limit (if caller-cap
                       (min caller-cap (or prior-limit caller-cap))
                       prior-limit)]
           (when (and limit (>= (count (get manifest "attempts")) limit))
             (fail! "maximum total attempt dispatches reached"))
           (when-not (= revision-id (get manifest "active_revision"))
             (fail! "attempt revision is not the active revision"))
           (when (some #(= node-id (get % "node_id")) (unresolved-attempts manifest))
             (fail! (str "node " node-id " has an unresolved running attempt")))
           (when (contains? (get manifest "attempts") id)
             (fail! "attempt id already exists in history"))
           ;; If the commit fails after rename, retain the reservation.
           ;; An unreferenced empty directory is safer than a missing live attempt.
           (io/owned-directory! (:fs system) (:attempts-dir store) id true)
           (let [attempt (record id)]
             (commit! (commit manifest attempt limit))
             attempt)))))))

(defn reserve-pass-attempt!
  "Atomically reserve a directional round and create its owned attempt."
  [system store direction reservation-id node-id revision-id inputs model opts]
  (when-not (contains? #{"forward" "backward"} direction)
    (fail! "direction must be forward or backward"))
  (when-not (and (string? reservation-id) (seq reservation-id))
    (fail! "reservation id must be a non-empty string"))
  (admit-attempt!
   system store
   {:revision-id revision-id
    :node-id node-id
    :caller-cap (:max-total-attempts opts)
    :existing (fn [manifest]
                (some (fn [[_ attempt]]
                        (when (and (= reservation-id (get attempt "reservation_id"))
                                   (= (:pass-id opts) (get attempt "pass_id")))
                          attempt))
                      (get manifest "attempts")))
    :guard (fn [manifest]
             (when (= "paused" (get-in manifest ["runtime_control" "requested_state"]))
               (throw (ex-info "runtime control is paused" {:runtime-control/paused true}))))
    :record (fn [id]
              {"id" id "reservation_id" reservation-id "node_id" node-id
               "revision_id" revision-id "inputs" inputs "model" model
               "pass_id" (get opts :pass-id) "direction" direction
               "stage" (get opts :stage "exec") "speculative" false
               "state" "running" "started_at" (now store)
               "finished_at" nil "metrics" nil "artifacts" {} "error" nil})
    :commit (fn [manifest attempt limit]
              (cond-> (-> manifest
                          (assoc-in ["attempts" (get attempt "id")] attempt)
                          (cond-> limit (assoc-in ["adaptive_limits" "max_total_attempts"] limit)))
                (get opts :pass-id)
                (assoc-in ["passes" (get opts :pass-id) "attempts" reservation-id] attempt)))}))

(defn reserve-directional-round!
  "Atomically reserve one round. Reusing reservation-id is idempotent across
  retries and restart. A full budget records and returns a visible stop reason."
  [system store direction reservation-id]
  (when-not (contains? #{"forward" "backward"} direction)
    (fail! "direction must be forward or backward"))
  (when-not (and (string? reservation-id) (seq reservation-id))
    (fail! "reservation id must be a non-empty string"))
  (update! system store #(reserve-directional-round-in-manifest store % direction reservation-id)))

(defn reserve-directional-round-in-manifest
  "Pure manifest transition used when reservation must commit atomically with
  another state change, such as revision activation."
  [store manifest direction reservation-id]
  (when-not (contains? #{"forward" "backward"} direction)
    (fail! "direction must be forward or backward"))
  (when-not (and (string? reservation-id) (seq reservation-id))
    (fail! "reservation id must be a non-empty string"))
  (when (= "paused" (get-in manifest ["runtime_control" "requested_state"]))
    (throw (ex-info "runtime control is paused" {:runtime-control/paused true})))
  (let [limit-key (if (= direction "forward") "max_forward_rounds" "max_backward_rounds")
        usage (get-in manifest ["directional_usage" direction] [])
        limits (get manifest "directional_limits" {})
        reason (str direction "_round_limit_reached")]
    (cond
      (some #(= reservation-id (get % "id")) usage) manifest
      (>= (count usage) (get limits limit-key 0))
      (assoc manifest "directional_stop" {"direction" direction "reason" reason
                                          "reservation_id" reservation-id})
      :else (-> manifest
                (assoc-in ["directional_usage" direction]
                          (conj usage {"id" reservation-id "reserved_at" (now store)}))
                (dissoc "directional_stop")))))

(defn backward-round-available?
  "Return whether another backward round fits both the caller cap and the
  durable directional cap. Legacy repair counters remain part of admission."
  [manifest max-repairs]
  (let [directional-limit (get-in manifest ["directional_limits" "max_backward_rounds"])
        limit (if (some? directional-limit) (min max-repairs directional-limit) max-repairs)]
    (and (integer? limit)
         (< (count (get-in manifest ["directional_usage" "backward"] [])) limit)
         (< (get manifest "adaptive_repairs" 0) limit))))

(defn admit-backward-round!
  "Atomically charge one backward round and record its legacy repair identity.
  Duplicate reservation IDs are idempotent; old failure keys and counters still
  prevent a resumed process from spending the same repair twice."
  [system store reservation-id max-repairs]
  (when-not (and (string? reservation-id) (seq reservation-id))
    (fail! "reservation id must be a non-empty string"))
  (when-not (and (integer? max-repairs) (not (neg? max-repairs)))
    (fail! "repair limit must be a non-negative integer"))
  (with-transaction!
   system store
   (fn [manifest commit!]
     (when (= "paused" (get-in manifest ["runtime_control" "requested_state"]))
       (throw (ex-info "runtime control is paused" {:runtime-control/paused true})))
     (let [manifest (if (contains? (get manifest "directional_limits" {})
                                   "max_backward_rounds")
                      manifest
                      (assoc-in manifest ["directional_limits" "max_backward_rounds"] max-repairs))
           usage (get-in manifest ["directional_usage" "backward"] [])
           recorded? (some #(= reservation-id (get % "id")) usage)
           failure-keys (get manifest "failure_keys" [])
           duplicate? (some #{reservation-id} failure-keys)
           next (cond
                  duplicate? manifest
                  recorded? (-> manifest
                                 (update "adaptive_repairs" (fnil inc 0))
                                 (update "failure_keys" (fnil conj []) reservation-id))
                  (backward-round-available? manifest max-repairs)
                  (-> (reserve-directional-round-in-manifest store manifest "backward" reservation-id)
                      (update "adaptive_repairs" (fnil inc 0))
                      (update "failure_keys" (fnil conj []) reservation-id))
                  :else
                  (assoc manifest "directional_stop"
                         {"direction" "backward"
                          "reason" (if (>= (get manifest "adaptive_repairs" 0) max-repairs)
                                     "backward_operator_limit_reached"
                                     "backward_round_limit_reached")
                          "reservation_id" reservation-id}))
           admitted? (and (not duplicate?)
                          (some #(= reservation-id (get % "id"))
                                (get-in next ["directional_usage" "backward"])))]
       (commit! next)
       {:admitted? (boolean admitted?)
        :reason (when-not admitted? (get-in next ["directional_stop" "reason"] "duplicate_failure_key"))
        :manifest next}))))

(defn bind-action-execution
  "Validate and bind a selected action in the caller's manifest transaction."
  [store manifest decision-id expected execution-id revision-id]
  (if-not decision-id
    manifest
    (let [matches (keep-indexed (fn [index decision]
                                  (when (= decision-id (get decision "decision_id")) index))
                                (get manifest "action_decisions" []))]
      (when-not (= 1 (count matches))
        (fail! "action decision is missing or duplicated"))
      (let [path ["action_decisions" (first matches)]
            decision (get-in manifest path)]
        (when-not (and (= expected (select-keys decision (keys expected)))
                       (nil? (get decision "execution_id")))
          (fail! "action decision is no longer admissible"))
        (assoc-in manifest path
                  (assoc decision "execution_id" execution-id
                         "executed_revision_id" revision-id "executed_at" (now store)))))))

(defn begin-attempt!
  ([system store node-id revision-id inputs model]
   (begin-attempt! system store node-id revision-id inputs model {}))
  ([system store node-id revision-id inputs model
    {:keys [stage speculative max-total-attempts admission-guard action-decision-id]
     :or {stage "exec"}}]
   (when-not (every? #(and (string? %) (seq %)) [node-id model stage])
     (fail! "node_id, model, and stage must be non-empty strings"))
   (admit-attempt!
    system store
    {:revision-id revision-id
     :node-id node-id
     :caller-cap max-total-attempts
     :guard admission-guard
     :record (fn [id]
               {"id" id "node_id" node-id "revision_id" revision-id
                "inputs" inputs "model" model "stage" stage
                "speculative" (boolean speculative) "state" "running"
                "started_at" (now store) "finished_at" nil
                "metrics" nil "artifacts" {} "error" nil})
     :commit (fn [manifest attempt limit]
               (bind-action-execution
                store
                (cond-> (assoc-in manifest ["attempts" (get attempt "id")] attempt)
                  limit (assoc-in ["adaptive_limits" "max_total_attempts"] limit))
                action-decision-id
                {"action" "retry" "node_id" node-id "revision_id" revision-id}
                (get attempt "id") revision-id))})))

(defn- find-attempt [manifest id]
  (or (get-in manifest ["attempts" id])
      (fail! (str "unknown attempt " id))))

(defn finish-attempt!
  ([system store id state] (finish-attempt! system store id state {}))
  ([system store id state {:keys [metrics artifacts error artifact-hashes rejection-reason execution-receipt
                                  error-kind router-code request-id]}]
   (when-not (terminal-states state)
     (fail! "attempt finish state must be one of ['cancelled', 'done', 'failed', 'interrupted']"))
   (let [committed (update! system store
                     (fn [manifest]
                       (let [attempt (find-attempt manifest id)]
                         (when-not (= "running" (get attempt "state"))
                           (fail! (str "attempt " id " is not running")))
                         (assoc-in manifest ["attempts" id]
                                    (cond-> (errors/assoc-some
                                             (assoc attempt "state" state "finished_at" (now store)
                                                    "metrics" metrics "artifacts" (or artifacts {}) "error" error)
                                             "artifact_hashes" artifact-hashes
                                             "error_kind" (errors/error-kind-text error-kind)
                                             "router_code" router-code
                                             "request_id" request-id)
                                      (some? execution-receipt) (assoc "execution_receipt" execution-receipt)
                                      (and rejection-reason (get attempt "speculative"))
                                      (assoc "speculative" false "rejection_reason" rejection-reason))))))]
     (get-in committed ["attempts" id]))))

(defn- artifact-entries [artifacts]
  (cond
    (map? artifacts) artifacts
    (sequential? artifacts) (map-indexed vector artifacts)
    :else (fail! "corrupt artifact root")))

(defn- safe-artifact-path? [raw]
  (and (string? raw) (seq raw)
       (try
         (let [path (Path/of raw (make-array String 0))]
           (and (not (.isAbsolute path))
                (not= "." (str (.normalize path)))
                (not-any? #{".."} (map str (iterator-seq (.iterator path))))))
         (catch java.nio.file.InvalidPathException _ false))))

(defn- read-artifacts [system store attempt hash?]
  (let [root (attempt-dir store (get attempt "id"))
        fs (:fs system)
        artifacts (or (get attempt "artifacts") {})]
    (when-not (io/owned-directory? fs root)
      (fail! (str "attempt directory is missing or is a symlink: " root)))
    (into {}
          (for [[label raw] (artifact-entries artifacts)]
            (do
              (when-not (and (string? raw) (seq raw))
                (fail! (str "invalid artifact path for " label)))
              (when-not (safe-artifact-path? raw)
                (fail! (str "artifact path escapes attempt directory: " raw)))
              [(str label)
               (try
                 (io/artifact-fingerprint fs root raw hash?)
                 (catch java.io.IOException exc
                   (fail! (str "artifact is missing or escapes attempt directory (symlinks prohibited): "
                               raw " (" (ex-message exc) ")"))))])))))

(defn validate-artifacts
  ([system store attempt] (validate-artifacts system store attempt false))
  ([system store attempt require-fingerprints?]
   (when (or (get attempt "reclaimed_at") (get attempt "reclamation_pending"))
     (fail! "attempt artifacts have been reclaimed or are pending reclamation"))
   (let [hashes (get attempt "artifact_hashes")]
     (when (and require-fingerprints? (not (map? hashes)))
       (fail! "accepted artifacts lack required fingerprints"))
     (let [computed (read-artifacts system store attempt (or require-fingerprints? (some? hashes)))]
       (when (and (some? hashes) (not= hashes computed))
         (fail! "artifact fingerprint mismatch"))
       (or (get attempt "artifacts") {})))))

(defn fingerprint-artifacts
  "Hash every recorded artifact of the attempt; errors when reclaimed."
  [system store attempt]
  (when (or (get attempt "reclaimed_at") (get attempt "reclamation_pending"))
    (fail! "attempt artifacts have been reclaimed or are pending reclamation"))
  (let [computed (read-artifacts system store attempt true)]
    (when (and (some? (get attempt "artifact_hashes"))
               (not= computed (get attempt "artifact_hashes")))
      (fail! "artifact fingerprint mismatch"))
    computed))

;; ---------------------------------------------------------------------------
;; Attempt session: execution and terminal settlement (C05/P06)
;; ---------------------------------------------------------------------------

(defn execute-attempt!
  "Attempt-session execution and terminal settlement for an already-reserved
  ordinary or speculative attempt.

  Runs `worker-fn` with the attempt's owned directory and settles the attempt
  exactly once:
    success — the worker result shape is validated (a map with an artifacts
              mapping and nil-or-map metrics), artifact ownership is checked
              BEFORE the terminal write, and `settle` returns the terminal
              options for `finish-attempt!` \"done\";
    failure — the attempt finishes \"interrupted\" (InterruptedException) or
              \"failed\" with the worker's error message and any :metrics
              ex-data (and its :error-kind / :router-code / :request-id
              failure attribution, recorded as error_kind / router_code /
              request_id), plus optional :failure-extras attribution, before the
              error re-throws to the caller's retry/rejection policy.

  `opts`:
    :settle         fn [attempt worker-result] -> terminal options map; runs
                    after the shared shape and ownership checks, before the
                    terminal write. The map may carry a `:state` key for the
                    terminal state (default \"done\") and the `finish-attempt!`
                    terminal options (e.g. fingerprint for promotion, the
                    plain metrics/artifacts terminal record, or a caller
                    state such as a pass worker's result state)
    :failure-extras optional fn [error] -> map merged into the failed or
                    interrupted terminal options (caller attribution such as a
                    speculative rejection reason)

  Caller-owned variations stay at the call sites: acceptance, publish
  callbacks, cost policy, retry eligibility, and action attribution
  (AdaptiveRunner); producer assumptions, fingerprinting, and rejection
  reason (Speculative candidate)."
  [system store attempt worker-fn {:keys [settle failure-extras]}]
  (let [id (get attempt "id")]
    (try
      (let [result (worker-fn (attempt-dir store id))
            artifacts (get result "artifacts" {})
            metrics (get result "metrics")]
        (when-not (and (map? result) (map? artifacts) (or (nil? metrics) (map? metrics)))
          (errors/throw-error "executor must return artifacts and metrics mappings"
                              {:metrics metrics}))
        ;; Artifact ownership is checked ahead of the terminal write; the
        ;; worker's usage metrics stay attributed to the failed attempt when
        ;; ownership validation rejects the result.
        (try
          (validate-artifacts system store (assoc attempt "artifacts" artifacts))
          (catch clojure.lang.ExceptionInfo exc
            (throw (ex-info (ex-message exc) (assoc (ex-data exc) :metrics metrics) exc))))
        (let [terminal (settle attempt result)]
          (finish-attempt! system store id (get terminal :state "done") (dissoc terminal :state))
          result))
      (catch Exception error
        (finish-attempt! system store id
                         (if (instance? InterruptedException error) "interrupted" "failed")
                         (cond-> (merge {:metrics (:metrics (ex-data error))
                                         :error (ex-message error)}
                                        (errors/failure-attribution (ex-data error)))
                           failure-extras (merge (failure-extras error))))
        (throw error)))))

(defn verification-binding-current? [manifest revision-id accepted]
  (and (map? manifest)
       (= revision-id (get manifest "active_revision"))
       (= accepted (get manifest "accepted" {}))))

(defn accepted-pointers
  "Node id -> attempt id as recorded in `manifest`, with no checks. Use it to
  compare or report pointers; use `accepted-attempts` to rely on a result."
  [manifest]
  (get manifest "accepted" {}))

(defn attempt-matches?
  "True when `attempt` is a done attempt of `node-id` in `revision-id`.
  Reads only the manifest; artifacts are not checked."
  [manifest node-id attempt revision-id]
  (boolean (and (= node-id (get attempt "node_id"))
                (attempt-in-revision? manifest attempt revision-id)
                (= "done" (get attempt "state")))))

(defn- artifact-problem [system store attempt prefix]
  (try
    (validate-artifacts system store attempt true)
    nil
    (catch clojure.lang.ExceptionInfo exc
      (str prefix (ex-message exc)))))

(defn verification-problem [system store manifest revision-id accepted]
  (let [verification (get manifest "verification")
        attempts (get manifest "attempts")
        verifier (get attempts (get verification "attempt_id"))]
    (cond
      (or (not (map? manifest)) (not= revision-id (get manifest "active_revision")))
      "revision is not the active revision"

      (not (and (= "passed" (get verification "state"))
                (= revision-id (get verification "revision_id"))
                (= accepted (get verification "accepted"))
                (= accepted (get manifest "accepted" {}))))
      "no passing verification bound to this revision and accepted set"

      (not (and (= "verify" (get verifier "stage"))
                (= "done" (get verifier "state"))
                (= revision-id (get verifier "revision_id"))))
      "passing verification attempt is missing or stale"

      :else
      (or (artifact-problem system store verifier "verification artifact failed integrity check: ")
          (some (fn [[node-id attempt-id]]
                  (let [attempt (get attempts attempt-id)]
                    (if (attempt-matches? manifest node-id attempt revision-id)
                      (artifact-problem system store attempt "accepted artifacts failed integrity check: ")
                      "accepted attempt does not match the revision")))
                accepted)))))

(defn verification-fresh? [system store manifest revision-id accepted]
  (nil? (verification-problem system store manifest revision-id accepted)))

(defn accepted-attempts
  "Node id -> accepted attempt, only for results that `attempt-matches?` and
  whose artifacts match their fingerprints. Hashes every accepted artifact; use
  `accepted-pointers` when only the recorded ids are needed."
  ([system store revision-id] (accepted-attempts system store revision-id (load-manifest system store)))
  ([system store revision-id manifest]
   (into {}
         (keep (fn [[node-id id]]
                 (let [attempt (get-in manifest ["attempts" id])]
                   (when (and (attempt-matches? manifest node-id attempt revision-id)
                              (not (artifact-problem system store attempt "")))
                     [node-id attempt]))))
         (accepted-pointers manifest))))

(defn- dependencies [attempt]
  (get (get attempt "inputs") "dependencies" {}))

(defn- references [attempts refs description]
  (when-not (map? refs)
    (fail! (str "corrupt " description " root")))
  (doseq [[node-id id] refs]
    (when-not (= node-id (get-in attempts [id "node_id"]))
      (fail! (str "corrupt " description " reference"))))
  (vals refs))

(defn check-integrity
  "Validate the manifest's internal references and the on-disk integrity of
  pinned attempt artifacts. Returns the set of pinned attempt ids."
  ([system store] (check-integrity system store (load-manifest system store)))
  ([system store manifest]
   (let [attempts (get manifest "attempts")
         accepted (get manifest "accepted")
         revisions (get manifest "revisions")
         active (get manifest "active_revision")
         verification (or (get manifest "verification") {})
         verifying-id (get verification "attempt_id")]
     (when-not (and (map? attempts) (map? accepted) (sequential? revisions))
       (fail! "corrupt attempt, revision or accepted roots"))
     (when (and active (not-any? #(= active (get % "id")) revisions))
       (fail! "active revision is missing from revision history"))
     (when-not (map? verification)
       (fail! "corrupt verification root"))
     (when (and verifying-id (not (contains? attempts verifying-id)))
       (fail! "corrupt verification attempt reference"))
     (let [pinned-ids (concat (references attempts accepted "accepted attempt")
                              (references attempts (or (get verification "accepted") {}) "verification input")
                              (when verifying-id [verifying-id])
                              (keep (fn [[id record]]
                                      (when-not (and (= id (get record "id")) (valid-attempt-id? id))
                                        (fail! "corrupt attempt record"))
                                      (when (or (unresolved-states (get record "state"))
                                                (get record "speculative")) id))
                                    attempts))
           edges (into {} (map (fn [[id record]]
                                 [id (references attempts (dependencies record) "attempt dependency")]))
                       attempts)
           pins (loop [queue (seq pinned-ids), seen #{}]
                  (if-let [id (first queue)]
                    (if (seen id)
                      (recur (next queue) seen)
                      (recur (concat (next queue) (get edges id)) (conj seen id)))
                    seen))]
       (doseq [[id record] attempts]
         (let [paths (map second (artifact-entries (or (get record "artifacts") {})))
               pending (get record "reclamation_pending")
               reclaimed (get record "reclaimed_at")]
           (when-not (every? safe-artifact-path? paths)
             (fail! "unsafe artifact reference"))
           (when (or pending reclaimed)
             (when-not (terminal-states (get record "state"))
               (fail! "nonterminal attempt has reclamation metadata"))
             (when (pins id)
               (fail! "pinned attempt artifacts have been reclaimed or are pending reclamation")))
           (when (and pending
                      (not (and (map? pending)
                                (string? (get pending "started_at"))
                                (sequential? (get pending "files"))
                                (every? safe-artifact-path? (get pending "files"))
                                (= (count (get pending "files")) (count (set (get pending "files")))))))
             (fail! "corrupt pending reclamation record"))
           (when (and (seq paths) (not pending) (not reclaimed))
             (validate-artifacts system store record (= id (get accepted (get record "node_id")))))))
       pins))))

(defn- invalidate-consumers [attempts accepted]
  (loop [valid accepted]
    (let [next-valid (into {}
                           (filter (fn [[_ id]]
                                     (every? (fn [[node dependency-id]]
                                               (= dependency-id (get valid node)))
                                             (dependencies (get attempts id)))))
                           valid)]
      (if (= valid next-valid)
        next-valid
        (recur next-valid)))))

(defn- accept-in-manifest [system store manifest attempt revision-id inputs]
  (let [id (get attempt "id")
        accepted (get manifest "accepted")
        deps (dependencies attempt)]
    (when-not (= revision-id (get manifest "active_revision") (get attempt "revision_id"))
      (fail! "attempt revision is obsolete"))
    (when-not (= inputs (get attempt "inputs"))
      (fail! "attempt inputs do not match the active inputs"))
    (when-not (map? deps)
      (fail! "attempt dependencies must map node ids to accepted attempt ids"))
    (doseq [[node-id dep-id] deps]
      (when-not (= (get accepted node-id) dep-id)
        (fail! (str "dependency " node-id " is no longer the accepted attempt")))
      (let [producer (find-attempt manifest dep-id)]
        (when-not (and (= "done" (get producer "state"))
                       (= node-id (get producer "node_id"))
                       (attempt-in-revision? manifest producer revision-id))
          (fail! (str "dependency " node-id " has stale attempt provenance")))
        (when-let [problem (artifact-problem system store producer
                                             (str "dependency " node-id " artifacts are no longer valid: "))]
          (fail! problem))))
    (when-not (= "done" (get attempt "state"))
      (fail! "only a completed attempt can be accepted"))
    (let [updated (assoc attempt "artifact_hashes" (fingerprint-artifacts system store attempt)
                         "speculative" false
                         "accepted_at" (or (get attempt "accepted_at") (now store)))]
      (-> manifest
          (assoc-in ["attempts" id] updated)
          (assoc "accepted" (invalidate-consumers (get manifest "attempts")
                                                  (assoc accepted (get attempt "node_id") id)))))))

(defn accept-attempt!
  "Accept a completed attempt under the manifest lock, binding its artifacts."
  ([system store id revision-id inputs] (accept-attempt! system store id revision-id inputs nil))
  ([system store id revision-id inputs acceptance-guard]
   (get (update! system store
                 (fn [manifest]
                   (let [attempt (find-attempt manifest id)]
                     (when (or (get attempt "speculative") (get attempt "rejection_reason"))
                       (fail! "only the speculation resolver can accept a speculative candidate"))
                     (when acceptance-guard (acceptance-guard manifest attempt))
                     (accept-in-manifest system store manifest attempt revision-id inputs))))
        "accepted")))

(defn- reject-in-manifest [manifest id reason]
  (update-in manifest ["attempts" id] assoc
             "speculative" false "rejection_reason" reason))

(defn settle-candidate!
  "Settle a current candidate under the manifest lock. For promotion, a guard
  validates the reviewed inputs and any refusal is recorded in this transaction."
  [system store id {:keys [promotion-guard reason]}]
  (let [committed
        (update! system store
                 (fn [manifest]
                   (let [attempt (get-in manifest ["attempts" id])]
                     (when-not (and (= id (get attempt "id"))
                                    (= "exec" (get attempt "stage"))
                                    (true? (get attempt "speculative"))
                                    (not (contains? attempt "rejection_reason"))
                                    (nil? (get attempt "accepted_at"))
                                    (not-any? #{id} (vals (get manifest "accepted"))))
                       (fail! "attempt is not an unresolved speculative candidate"))
                     (if promotion-guard
                       (do
                         (when-not (= "done" (get attempt "state"))
                           (fail! "only a completed attempt can be promoted"))
                         (try
                           (when (get attempt "reclaimed_at")
                             (fail! "candidate artifacts have been reclaimed"))
                           (promotion-guard manifest attempt)
                           (accept-in-manifest system store manifest attempt
                                               (get attempt "revision_id") (get attempt "inputs"))
                           (catch clojure.lang.ExceptionInfo exc
                             (if (errors/feature-run-error? exc)
                               (reject-in-manifest manifest id (ex-message exc))
                               (throw exc)))))
                       (reject-in-manifest manifest id reason)))))
        rejected (get-in committed ["attempts" id "rejection_reason"])]
    (errors/assoc-some {"promoted" (nil? rejected) "attempt_id" id}
                       "reason" rejected)))

;; ---------------------------------------------------------------------------
;; Breaking-gate decision ledger (Candidate 3)
;; ---------------------------------------------------------------------------

(defn record-brief-decision!
  "Append one breaking-gate decision to the additive \"brief_decisions\"
  manifest ledger, under the manifest lock — the same locked-update pattern
  as the \"splits\" ledger.  A run that predates the gate simply starts an
  empty ledger (A3: additive manifest keys only; every pre-existing key
  keeps its meaning)."
  [system store entry]
  (when-not (map? entry)
    (fail! "brief decision entry must be a map"))
  (update! system store (fn [manifest] (update manifest "brief_decisions" (fnil conj []) entry))))

(defn brief-decisions
  "The recorded breaking-gate decisions in append order; empty when the run
  predates the gate."
  [manifest]
  (vec (get manifest "brief_decisions")))

(defn recover!
  "The manifest's unresolved attempts, for dispatcher recovery after a crash."
  [system store]
  (unresolved-attempts (load-manifest system store)))

(defn metrics
  "Per-attempt metrics joined with acceptance state; the one-arity form reads
  the manifest under its lock, the two-arity form projects a loaded manifest."
  ([system store] (metrics system store (load-manifest system store)))
  ([_system _store manifest]
   (let [verification (get manifest "verification")
         verifier (when (= "passed" (get verification "state")) (get verification "attempt_id"))]
     (mapv (fn [attempt]
             (let [{id "id" node-id "node_id" stage "stage" model "model" state "state"} attempt]
               (merge {"duration_seconds" nil "input_tokens" nil "output_tokens" nil "cost_usd" nil}
                      (get attempt "metrics")
                      {"attempt_id" id "node_id" node-id "stage" stage "model" model "state" state
                       "accepted" (or (= id verifier) (= id (get-in manifest ["accepted" node-id])))})))
           (vals (get manifest "attempts"))))))
