(ns impl-dag.artifact-gc
  "Conservative, restartable reclamation of unpinned attempt payloads."
  (:require [impl-dag.run-store :as run-store]
            [observability.io :as io])
  (:import [java.time Instant]))

(def ^:private terminal #{"done" "failed" "interrupted" "cancelled"})

(defn- grace-ms [value]
  (when-not (and (number? value) (Double/isFinite (double value)) (not (neg? value)))
    (run-store/fail! "grace-seconds must be a finite nonnegative number"))
  (try (long (* 1000.0 (double value)))
       (catch ArithmeticException _ (run-store/fail! "grace-seconds is out of range"))))

(defn- eligible? [record cutoff]
  (and (terminal (get record "state"))
       (not (get record "reclaimed_at"))
       (let [finished (get record "finished_at")]
         (and (string? finished)
              (try (not (.isAfter (Instant/parse finished) cutoff))
                   (catch Exception _ (run-store/fail! "invalid attempt finished_at")))))))

(defn- attempt-files [system store id]
  (let [fs (:fs system)
        root (run-store/attempt-dir store id)]
    (when-not (io/owned-directory? fs root)
      (run-store/fail! (str "attempt directory is missing or is a symlink: " root)))
    (vec (io/list-owned-payloads fs root))))

(defn- collect-locked! [system store grace dry-run?]
  (run-store/with-transaction!
   system
   store
   (fn [manifest commit!]
     (let [state (atom manifest)
           pins (run-store/check-integrity system store manifest)
           now (Instant/parse (str (io/now (:clock system))))
           cutoff (.minusMillis now grace)
           attempts (get manifest "attempts")
           resumable (->> attempts
                          (keep (fn [[id rec]] (when (get rec "reclamation_pending") id)))
                          sort vec)
           candidates (->> attempts
                           (keep (fn [[id rec]]
                                   (when (and (not (pins id)) (not (get rec "reclamation_pending"))
                                              (eligible? rec cutoff)) id)))
                           sort vec)
           ids (vec (concat resumable candidates))
           ;; Validate every candidate tree before the first mutation.
           listed (into {} (map (fn [id] [id (attempt-files system store id)]) ids))]
       (doseq [id ids :when (pins id)]
         (run-store/fail! (str "pinned attempt cannot be reclaimed: " id)))
       (if dry-run?
         {"dry_run" true "reclaimable_attempts" candidates
          "reclaimed_attempts" [] "deleted_files" []}
         (let [deleted (transient [])
               reclaimed (transient [])]
           (doseq [id ids]
             (let [rec (get-in manifest ["attempts" id])
                   pending (get rec "reclamation_pending")
                   files (get listed id)
                   recorded (when pending (vec (get pending "files")))
                   ;; Once pending is durable, a missing recorded file means a prior
                   ;; invocation deleted it. Newly appearing paths are never adopted.
                   _ (when (and pending (some #(not (some #{%} recorded)) files))
                       (run-store/fail! (str "unrecorded payload appeared during reclamation: " id)))
                   to-delete (if pending (filterv (set files) recorded) files)]
               (when-not pending
                 (let [next (assoc-in @state ["attempts" id "reclamation_pending"]
                                      {"started_at" (str now) "files" files})]
                   (commit! next)
                   (reset! state next)))
               (let [removed (try
                               (io/delete-owned-payloads! (:fs system)
                                                          (run-store/attempt-dir store id) to-delete)
                               (catch java.io.IOException exc
                                 (run-store/fail! (str "cannot delete attempt payloads for " id ": " (ex-message exc)))))]
                 (run! #(conj! deleted %) removed))
               (let [finalized (-> @state
                                   (update-in ["attempts" id] dissoc "reclamation_pending")
                                   (assoc-in ["attempts" id "reclaimed_at"] (str now))
                                   (assoc-in ["attempts" id "reclaimed_files"] (count (or recorded files))))]
                 ;; The transaction lock is held across deletion; commit! has retained
                 ;; its current manifest value after the pending marker.
                 (commit! finalized)
                 (reset! state finalized))
               (conj! reclaimed id)))
           {"dry_run" false "reclaimable_attempts" candidates
            "reclaimed_attempts" (persistent! reclaimed)
            "deleted_files" (persistent! deleted)}))))))

(defn collect!
  "Collect old, unpinned terminal attempt payloads. Dry-run is the default."
  ([system store] (collect! system store {}))
  ([system store {:keys [grace-seconds dry-run?] :or {grace-seconds 86400 dry-run? true}}]
   (let [grace (grace-ms grace-seconds)]
     (run-store/with-owner system store #(collect-locked! system store grace (boolean dry-run?))))))
