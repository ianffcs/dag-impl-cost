(ns impl-dag.swe-workspace
  "Disposable per-attempt HTTP workspace and guarded promotion.

  The compatibility HTTP lane stages all task work outside the shared
  worktree. Only declared, content-checked writes can be promoted after a
  certain clean exit; errors and uncertain outcomes discard the workspace."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.process :as process]
            [impl-dag.swe-wire :as wire]))

;; The compatibility HTTP lane now stages all task work outside the shared
;; worktree. Only declared, content-checked writes can be promoted after a
;; certain clean exit; errors and uncertain outcomes discard the workspace.

(defn relative-path [root path]
  (str/replace (str (.relativize (.toPath (io/file root)) path)) java.io.File/separator "/"))

(defn workspace-paths [root]
  (with-open [stream (java.nio.file.Files/walk
                      (.toPath (io/file root))
                      (make-array java.nio.file.FileVisitOption 0))]
    (vec (iterator-seq (.iterator stream)))))

(defn metadata-path? [root path]
  (let [relative (.relativize (.toPath (io/file root)) path)]
    (boolean (some #(= ".git" (str %)) (iterator-seq (.iterator relative))))))


(defn workspace-state
  "Content-address regular files and include directories; never follows links."
  [root]
  (into {}
        (for [^java.nio.file.Path path (workspace-paths root)
              :when (and (not= path (.toPath (io/file root)))
                         (not (metadata-path? root path)))
              :let [relative (relative-path root path)]
              :when (do
                      (when (java.nio.file.Files/isSymbolicLink path)
                        (errors/fail-closed (str "SWE workspace contains symlink: " relative)
                                     {:error-kind :workspace-symlink}))
                      true)]
          [relative (if (java.nio.file.Files/isDirectory path (make-array java.nio.file.LinkOption 0))
                      [:directory]
                      [:file (wire/content-hash (java.nio.file.Files/readAllBytes path))])])))

(defn copy-input-tree!
  "Mirror the working inputs into stage without following or preserving symlinks."
  [source destination]
  (let [dest-root (.toPath (io/file destination))
        paths (workspace-paths source)]
    ;; Remove the clone's checkout, retaining only its private .git metadata.
    (doseq [^java.nio.file.Path path (sort-by #(.getNameCount (.relativize dest-root %)) >
                                               (workspace-paths destination))
            :when (and (not= path dest-root) (not (metadata-path? destination path)))]
      (java.nio.file.Files/deleteIfExists path))
    (doseq [^java.nio.file.Path path paths
            :when (and (not= path (.toPath (io/file source)))
                       (not (metadata-path? source path)))]
      (when (java.nio.file.Files/isSymbolicLink path)
        (errors/fail-closed (str "SWE refuses symlink input: " (relative-path source path))
                     {:error-kind :workspace-symlink}))
      (let [target (.resolve dest-root (.relativize (.toPath (io/file source)) path))]
        (if (java.nio.file.Files/isDirectory path (make-array java.nio.file.LinkOption 0))
          (java.nio.file.Files/createDirectories target (make-array java.nio.file.attribute.FileAttribute 0))
          (do
            (java.nio.file.Files/createDirectories (.getParent target)
                                                   (make-array java.nio.file.attribute.FileAttribute 0))
            (java.nio.file.Files/copy path target
                                      (into-array java.nio.file.CopyOption
                                                  [java.nio.file.StandardCopyOption/REPLACE_EXISTING
                                                   java.nio.file.StandardCopyOption/COPY_ATTRIBUTES]))))))
  destination))

(defn valid-write-paths [worktree writes]
  (mapv (fn [raw]
          (when-not (string? raw)
            (errors/fail-closed "SWE write paths must be relative strings" {:error-kind :bad-write-path}))
          (let [path (.normalize (.toPath (io/file raw)))
                parent (java.nio.file.Paths/get ".." (make-array String 0))]
            (when (or (.isAbsolute path) (.startsWith path parent)
                      (some #(= ".git" (str %)) (iterator-seq (.iterator path))))
              (errors/fail-closed (str "SWE write path escapes or targets git metadata: " raw)
                           {:error-kind :bad-write-path}))
            (loop [current (.toPath (io/file worktree))
                   parts (seq (iterator-seq (.iterator path)))]
              (when-let [part (first parts)]
                (let [next-path (.resolve ^java.nio.file.Path current ^java.nio.file.Path part)]
                  (when (java.nio.file.Files/isSymbolicLink next-path)
                    (errors/fail-closed (str "SWE write path traverses symlink: " raw)
                                 {:error-kind :workspace-symlink}))
                  (recur next-path (next parts)))))
            (str path)))
        (distinct writes)))

(defn create-http-workspace! [source]
  (let [root (java.nio.file.Files/createTempDirectory
              "impl-dag-swe-attempt-" (make-array java.nio.file.attribute.FileAttribute 0))
              workspace (.resolve root "repo")
              source-exists? (.isDirectory (io/file source))
        git-entry (io/file source ".git")]
    (try
      (if (and source-exists? (.exists git-entry))
        (let [result (process/run-process {:argv ["git" "clone" "--shared" "--no-hardlinks"
                                                  "--quiet" (str (.getAbsoluteFile (io/file source)))
                                                  (str workspace)]
                                          :env {} :timeout-ms 60000})]
          (when-not (and (integer? (:exit result)) (zero? (:exit result))
                         (not (:timed-out? result)) (empty? (:survivors result)))
            (errors/fail-closed (str "could not create isolated SWE workspace: " (:stderr result))
                         {:error-kind :workspace-clone-failed})))
        (java.nio.file.Files/createDirectories workspace
                                               (make-array java.nio.file.attribute.FileAttribute 0)))
      (when source-exists? (copy-input-tree! source workspace))
      {:root root :path (str workspace) :source-exists? source-exists?}
      (catch Exception error
        (doseq [^java.nio.file.Path path (sort-by #(.getNameCount %) > (workspace-paths root))]
          (try (java.nio.file.Files/deleteIfExists path) (catch Exception _ nil)))
        (throw error)))))

(defn delete-http-workspace! [{:keys [root]}]
  (when root
    (doseq [^java.nio.file.Path path (sort-by #(.getNameCount %) > (workspace-paths root))]
      (java.nio.file.Files/deleteIfExists path))))

(defn changed-paths [before after]
  (filterv #(not= (get before %) (get after %))
           (into (set (keys before)) (keys after))))

(defn allowed-workspace-change? [path writes]
  (or (contains? (set writes) path)
      (some #(str/starts-with? % (str path "/")) writes)))

(defn ensure-no-link-ancestors! [root path]
  (let [root-path (.toPath (io/file root))]
    (loop [candidate ^java.nio.file.Path path]
      (when (and candidate (.startsWith candidate root-path))
        (when (java.nio.file.Files/isSymbolicLink candidate)
          (errors/fail-closed (str "SWE path crosses a symlink: " candidate)
                       {:error-kind :workspace-symlink :repair-safe? false}))
        (recur (.getParent candidate)))))
  )

(defn atomic-replace! [source target]
  (java.nio.file.Files/move source target
                            (into-array java.nio.file.CopyOption
                                        [java.nio.file.StandardCopyOption/ATOMIC_MOVE
                                         java.nio.file.StandardCopyOption/REPLACE_EXISTING])))

(defn path-content-state [^java.nio.file.Path path]
  (cond
    (java.nio.file.Files/isSymbolicLink path)
    (errors/fail-closed (str "SWE promotion path became a symlink: " path)
                 {:error-kind :concurrent-write :repair-safe? false})

    (java.nio.file.Files/isRegularFile path (make-array java.nio.file.LinkOption 0))
    [:file (wire/content-hash (java.nio.file.Files/readAllBytes path))]

    (java.nio.file.Files/exists path (make-array java.nio.file.LinkOption 0))
    [:non-regular]

    :else nil))

(defn path-mode [^java.nio.file.Path path]
  (when (= :file (first (path-content-state path)))
    (java.nio.file.Files/getPosixFilePermissions path
                                                 (make-array java.nio.file.LinkOption 0))))

(defn workspace-mode-state [root]
  (into {}
        (for [^java.nio.file.Path path (workspace-paths root)
              :when (and (not= path (.toPath (io/file root)))
                         (not (metadata-path? root path))
                         (java.nio.file.Files/isRegularFile path
                                                           (make-array java.nio.file.LinkOption 0)))]
          [(relative-path root path)
           (java.nio.file.Files/getPosixFilePermissions path
                                                        (make-array java.nio.file.LinkOption 0))])))

(defn http-recovery-eligibility
  [live staged before before-modes writes process-result]
  (let [unsafe (fn [reason] {"eligible" false "reason" reason})]
    (cond
      (not (integer? (:exit process-result))) (unsafe "unknown-exit")
      (zero? (:exit process-result)) (unsafe "not-a-failed-exit")
      (:timed-out? process-result) (unsafe "timeout")
      (:cancelled? process-result) (unsafe "cancelled")
      (:spawn-failed? process-result) (unsafe "spawn-failure")
      (seq (:survivors process-result)) (unsafe "surviving-processes")
      (seq (:orphans-killed process-result)) (unsafe "orphan-processes-killed")
      (:tree-unverified? process-result) (unsafe "process-tree-unverified")
      :else
      (try
        (let [after (workspace-state staged)
              changed (changed-paths before after)
              unexpected (remove #(allowed-workspace-change? % writes) changed)
              live-state (workspace-state live)
              live-modes (workspace-mode-state live)]
          (cond
            (seq unexpected) (unsafe "undeclared-workspace-residue")
            (not= before live-state) (unsafe "concurrent-worktree-change")
            (not= before-modes live-modes) (unsafe "concurrent-worktree-mode-change")
            :else {"eligible" true "reason" "clean-nonzero-exit-isolated"}))
        (catch Throwable _
          (unsafe "workspace-validation-failed"))))))

(defn remove-empty-dirs! [dirs]
  (doseq [^java.nio.file.Path dir (reverse dirs)]
    (try (java.nio.file.Files/deleteIfExists dir)
         (catch java.io.IOException _ nil))))

(defn promote-http-changes!
  "Promote verified declared writes transactionally; restore prior files on failure."
  [live staged before writes move-file! receipt]
  (let [after (workspace-state staged)
        changed (changed-paths before after)
        unexpected (remove #(allowed-workspace-change? % writes) changed)
        live-root live]
    (when (seq unexpected)
      (errors/fail-closed (str "SWE workspace left undeclared changes: " (str/join ", " unexpected))
                   {:error-kind :undeclared-write :repair-safe? false}))
    (let [live-state (workspace-state live)
          changes
          (mapv (fn [path]
                  (let [staged-state (get after path)
                        before-state (get before path)
                        stage-file (.resolve (.toPath (io/file staged)) path)
                        live-file (.resolve (.toPath (io/file live)) path)
                        bytes (when (= :file (first staged-state))
                                (java.nio.file.Files/readAllBytes stage-file))
                        captured-state (when bytes [:file (wire/content-hash bytes)])
                        original-bytes (when (= :file (first before-state))
                                         (java.nio.file.Files/readAllBytes live-file))
                        original-mode (when original-bytes
                                        (java.nio.file.Files/getPosixFilePermissions
                                         live-file (make-array java.nio.file.LinkOption 0)))
                        mode (or original-mode
                                 (when bytes
                                   (java.nio.file.Files/getPosixFilePermissions
                                    stage-file (make-array java.nio.file.LinkOption 0))))]
                    (when-not (= staged-state captured-state)
                      (errors/fail-closed (str "SWE staged bytes changed after hash check: " path)
                                   {:error-kind :staged-content-mismatch :repair-safe? false}))
                    (when-not (= (get live-state path) before-state)
                      (errors/fail-closed (str "SWE write target changed concurrently: " path)
                                   {:error-kind :concurrent-write :repair-safe? false}))
                    (when (and before-state (not= :file (first before-state)))
                      (errors/fail-closed (str "SWE refuses to replace non-file target: " path)
                                   {:error-kind :non-file-target :repair-safe? false}))
                    (when (and original-bytes
                               (not= before-state [:file (wire/content-hash original-bytes)]))
                      (errors/fail-closed (str "SWE write target changed during capture: " path)
                                   {:error-kind :concurrent-write :repair-safe? false}))
                    {:path path :live live-file :expected before-state
                     :staged staged-state :bytes bytes :mode mode
                     :original-bytes original-bytes :original-mode original-mode}))
                (filter #(not= (get before %) (get after %)) writes))
          declared (into {} (map (fn [{:keys [path state sha256]}]
                                   [path (when (= state :present) [:file sha256])]))
                         (:artifacts receipt))
          _ (when-not (= declared (into {} (map (juxt :path :staged)) changes))
              (errors/fail-closed "SWE receipt does not describe captured changes"
                           {:error-kind :receipt-contradiction :repair-safe? false}))
          temp-files (atom [])
          prepared-changes (atom [])
          made-dirs (atom [])
          committed (atom [])]
      (try
        ;; Prepare every temp file and metadata before touching any live target.
        (doseq [{:keys [path live bytes mode] :as change} changes]
          (ensure-no-link-ancestors! live-root live)
          (when-not (= (:expected change) (path-content-state live))
            (errors/fail-closed (str "SWE write target changed concurrently: " path)
                         {:error-kind :concurrent-write :repair-safe? false}))
          (let [temp
                (when bytes
            (let [parent (.getParent ^java.nio.file.Path live)
                  missing (loop [p parent acc []]
                            (if (or (nil? p) (java.nio.file.Files/exists p (make-array java.nio.file.LinkOption 0)))
                              acc
                              (recur (.getParent p) (conj acc p))))]
              (swap! made-dirs into (reverse missing))
              (java.nio.file.Files/createDirectories parent
                                                     (make-array java.nio.file.attribute.FileAttribute 0))
              (let [temp (java.nio.file.Files/createTempFile parent ".impl-dag-swe-" ".tmp"
                                                              (make-array java.nio.file.attribute.FileAttribute 0))]
                (swap! temp-files conj temp)
                (java.nio.file.Files/write temp ^bytes bytes
                                           (into-array java.nio.file.OpenOption []))
                (java.nio.file.Files/setPosixFilePermissions temp mode)
                (when-not (= (:staged change) [:file (wire/content-hash (java.nio.file.Files/readAllBytes temp))])
                  (errors/fail-closed (str "SWE prepared bytes failed verification: " path)
                               {:error-kind :staged-content-mismatch :repair-safe? false}))
                temp)))]
            (swap! prepared-changes conj (assoc change :temp temp))))
        ;; Recheck each target at commit time; a concurrent edit is never overwritten.
        (doseq [{:keys [path live expected original-mode bytes temp] :as change} @prepared-changes]
          (ensure-no-link-ancestors! live-root live)
          (when-not (and (= expected (path-content-state live))
                         (= original-mode (path-mode live)))
            (errors/fail-closed (str "SWE write target changed concurrently: " path)
                         {:error-kind :concurrent-write :repair-safe? false}))
          (if bytes
            (move-file! temp live)
            (java.nio.file.Files/deleteIfExists live))
          (swap! committed conj (assoc change :promoted? true)))
        ;; Verify all committed content and modes before declaring promotion safe.
        (doseq [{:keys [path live staged mode bytes]} changes]
          (when-not (and (= staged (path-content-state live))
                         (or (nil? bytes) (= mode (path-mode live))))
            (errors/fail-closed (str "SWE promotion did not match staged state: " path)
                         {:error-kind :promotion-mismatch :repair-safe? false})))
        true
        (catch Throwable original-error
          (let [rollback-errors
                (keep (fn [{:keys [path live bytes mode original-bytes original-mode promoted?]}]
                        (when promoted?
                          (try
                            (ensure-no-link-ancestors! live-root live)
                            (when-not (and (= (if bytes [:file (wire/content-hash bytes)] nil)
                                              (path-content-state live))
                                           (= mode (path-mode live)))
                              (throw (ex-info "live target changed after partial promotion" {:path path})))
                            (if original-bytes
                              (let [parent (.getParent ^java.nio.file.Path live)
                                    temp (java.nio.file.Files/createTempFile parent ".impl-dag-swe-rollback-" ".tmp"
                                                                            (make-array java.nio.file.attribute.FileAttribute 0))]
                                (try
                                  (java.nio.file.Files/write temp ^bytes original-bytes
                                                             (into-array java.nio.file.OpenOption []))
                                  (java.nio.file.Files/setPosixFilePermissions temp original-mode)
                                  (move-file! temp live)
                                  (finally (java.nio.file.Files/deleteIfExists temp))))
                              (java.nio.file.Files/deleteIfExists live))
                            nil
                            (catch Throwable rollback-error
                              {:path path :message (ex-message rollback-error)}))))
                      (reverse @committed))]
            (if (seq rollback-errors)
              (errors/fail-closed (str "SWE promotion failed and rollback is unsafe; manual recovery required: "
                                (pr-str (vec rollback-errors)))
                           {:error-kind :unsafe-recovery :repair-safe? false
                            :promotion-error (ex-message original-error)})
              (throw original-error))))
        (finally
          (doseq [^java.nio.file.Path temp @temp-files]
            (try (java.nio.file.Files/deleteIfExists temp)
                 (catch java.io.IOException _ nil)))
          (remove-empty-dirs! @made-dirs))))))
