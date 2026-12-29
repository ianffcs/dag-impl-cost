(ns impl-dag.swe-wire
  "CGE envelope header/digest check, node spec construction, receipt admission, receipt-id, and foundational helpers."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.errors :as errors])
  (:import [java.nio.file Files LinkOption FileVisitOption]))

(def evidence-chars 24000)
(def result-md-chars 64000)
(def list-limit 50)
(def default-timeout-seconds 300)
(def min-timeout-seconds 90)
(def default-http-max-attempts 3)

;; The --timeout budget is split before dispatch into:
;;   startup/scan/pack headroom (repo-index scan + CGE envelope generation),
;;   the subagent's own :timeout-secs budget,
;;   a 10s kill grace for the subagent process (TERM, then KILL),
;;   the gate's :gate-timeout-secs budget and its 5s `timeout -k 5` grace.
;; The outer process timeout stays the whole budget, strictly above the sum
;; of the dispatched parts because the headroom remains reserved.
;; The inner :timeout-secs budget covers ALL attempts of the HTTP lane
;; (:max-attempts, default 3): it is a wall-time cap for the whole dispatch,
;; not a per-attempt allowance, so raising max-attempts never extends the
;; node's deadline - raise timeout_seconds for that.
(def startup-headroom-secs 30)
(def subagent-kill-grace-secs 10)
(def gate-grace-secs 5)

(defn gate-timeout-secs
  "The gate budget for a `--timeout` total: one sixth of the budget, clamped
  to [10, 60] seconds.  Pure."
  [budget-secs]
  (min 60 (max 10 (long (Math/floor (/ (double budget-secs) 6))))))

(defn spec-timeout-secs
  "The subagent-internal budget (`:timeout-secs`): the total budget minus the
  30s startup/scan/pack headroom, the 10s subagent kill grace, the gate
  budget and its 5s grace.  For every accepted budget >= 90 this stays at or
  above 30.  Pure."
  [budget-secs]
  (max 1 (- (long budget-secs)
            startup-headroom-secs
            subagent-kill-grace-secs
            (gate-timeout-secs budget-secs)
            gate-grace-secs)))

(defn valid-timeout-budget?
  [x]
  (and (number? x)
       (Double/isFinite (double x))
       (== (double x) (Math/floor (double x)))
       (<= min-timeout-seconds (double x) (/ Long/MAX_VALUE 1000000000))))

(defn validate-timeout-budget!
  [where x]
  (when-not (valid-timeout-budget? x)
    (errors/throw-error (str where " must be an integer number of seconds >= "
                             min-timeout-seconds " (got " (pr-str x) ")"))))

(defn required [options key]
  (let [value (get options key)]
    (when (or (nil? value) (and (string? value) (str/blank? value)))
      (errors/throw-error (str "SWE executor requires " (name key))))
    value))

(def placeholder-models
  #{"placeholder" "tbd" "todo" "unknown" "default" "none" "null" "nil" "n/a" "model"})

(def placeholder-pattern
  #"(?i)\b(placeholder|tbd|todo|changeme|xxx)\b")

(def k1-default-models
  "K1's shipped default route models (swe.subagent/default-routes): documented there as
  placeholders, so a reviewed DAG model equal to one is still \"unreviewed\"."
  #{"kimi-k2.8" "claude-sonnet"})

(defn reviewed-model
  "The reviewed DAG model, failing closed when blank or a placeholder."
  [node]
  (let [model (required node "model")
        text (str/trim (str model))
        refuse (fn [why]
                 (errors/throw-error (str "SWE node " (get node "id")
                                          " requires model: " why ": " (pr-str text))))]
    (when (or (contains? placeholder-models (str/lower-case text))
              (re-find #"^<.*>$|\$\{|\{\{" text)
              (re-find placeholder-pattern text)
              (re-find #"^[^A-Za-z0-9]+$" text)
              (re-find #"\s" text))
      (refuse "placeholder model refused"))
    (when (contains? k1-default-models (str/lower-case text))
      (refuse "unreviewed model (K1 default placeholder route model) refused"))
    text))

(def backend-model-patterns
  "CLI model ids each K1 backend accepts (swe.subagent routes: kimi -> `kimi`, sonnet -> `claude`)."
  {"kimi" #"(?i)kimi-.+"
   "sonnet" #"(?i)(claude-.+|sonnet|opus|haiku)"})

(def router-id-pattern
  "Small-router inventory ids that are never headless CLI model ids: the
  GLM family, DeepInfra-suffixed ids, and provider/name ids.  K1's Kimi CLI
  aliases are not router ids; a reviewed router id must be mapped explicitly
  through --swe-model-aliases before it can reach a CLI backend."
  #"(?i)(^glm-|[-.]deepinfra($|[.-])|/)")

(defn validate-model-aliases!
  "Strict router-id -> CLI-id map shape: EDN map with non-blank string keys
  and values.  The CLI validates the same way before make-executor exists."
  [aliases]
  (when-not (and (map? aliases)
                 (every? (fn [[k v]]
                           (and (string? k) (not (str/blank? k))
                                (string? v) (not (str/blank? v))))
                         aliases))
    (errors/throw-error (str "SWE model-aliases must be a map of router id string to CLI model id string, got: "
                             (pr-str aliases))))
  aliases)

(defn cli-model!
  "The final CLI model for `backend`: `model` mapped through `aliases` (router id ->
  CLI model), then validated against the backend allowlist.  Router inventory
  ids (glm-*, *-deepinfra, provider/name) are refused unless an explicit alias
  maps them to a real CLI model id.  Fails closed, non-retryable, naming
  model and backend."
  [backend aliases model]
  (let [final (str (get aliases model model))]
    (when (re-find router-id-pattern final)
      (errors/fail-closed (str "SWE model " (pr-str final)
                        (when (not= final model) (str " (from " (pr-str model) ")"))
                        " is a small-router id, not a " backend
                        " CLI model id; map it explicitly with --swe-model-aliases")
                   {:error-kind :model-backend-mismatch}))
    (when-not (re-matches (get backend-model-patterns backend #"(?!)") final)
      (errors/fail-closed (str "SWE model " (pr-str final)
                        (when (not= final model) (str " (from " (pr-str model) ")"))
                        " is not compatible with backend " (pr-str backend)
                        "; kimi accepts kimi-*, sonnet accepts claude-*, sonnet, opus, haiku")
                   {:error-kind :model-backend-mismatch}))
    final))

(defn canonical [path]
  (.getCanonicalPath (io/file (str path))))

(defn inside? [child parent]
  (let [c (canonical child) p (canonical parent)]
    (or (= c p) (str/starts-with? c (str (str/replace p #"/+$" "") "/")))))

(defn absolute-normalized [path]
  (.toString (.normalize (.toAbsolutePath (.toPath (io/file (str path)))))))

(defn canonical-owned-path! [path trusted-root worktree label]
  (let [absolute (absolute-normalized path)
        canonical-path (canonical absolute)
        root (canonical trusted-root)
        tree (canonical worktree)]
    (when-not (= absolute canonical-path)
      (errors/fail-closed (str "SWE " label " uses a symlink or aliased path: " absolute)
                   {:error-kind :untrusted-path}))
    (when (inside? canonical-path tree)
      (errors/fail-closed (str "SWE " label " resolves inside the worktree " tree)
                   {:error-kind :out-dir-in-worktree}))
    (when (or (= root canonical-path) (not (inside? canonical-path root)))
      (errors/fail-closed (str "SWE " label " must be strictly inside its trusted run: " canonical-path)
                   {:error-kind :untrusted-path}))
    canonical-path))

(defn canonical-run-path! [path trusted-root worktree label]
  (let [absolute (absolute-normalized path)
        canonical-path (canonical absolute)
        root (canonical trusted-root)]
    (when-not (= absolute canonical-path)
      (errors/fail-closed (str "SWE " label " uses a symlink or aliased path: " absolute)
                   {:error-kind :untrusted-path}))
    (when-not (or (= root canonical-path) (inside? canonical-path root))
      (errors/fail-closed (str "SWE " label " must remain in its trusted run: " canonical-path)
                   {:error-kind :untrusted-path}))
    (when (inside? canonical-path worktree)
      (errors/fail-closed (str "SWE " label " resolves inside the worktree " (canonical worktree))
                   {:error-kind :out-dir-in-worktree}))
    canonical-path))

(defn index-owner-marker [index-dir]
  (str index-dir ".impl-dag-owner.edn"))

(defn validate-index-tree! [index-dir]
  (let [root (.toPath (io/file (str index-dir)))
        opts (into-array LinkOption [LinkOption/NOFOLLOW_LINKS])]
    (when-not (Files/notExists root opts)
      (with-open [entries (Files/walk root (make-array FileVisitOption 0))]
        (doseq [path (iterator-seq (.iterator entries))]
          (when-not (or (Files/isDirectory path opts)
                        (and (Files/isRegularFile path opts)
                             (= 1 (Files/getAttribute path "unix:nlink" opts))))
            (errors/fail-closed (str "SWE refuses linked or special index entry: " path)
                         {:error-kind :untrusted-path})))))))

(defn ensure-index-owner! [index-dir run-root worktree]
  (let [marker (canonical-owned-path! (index-owner-marker index-dir) run-root worktree "run-index owner")
        file (io/file marker)
        expected {:run-root (canonical run-root) :worktree (canonical worktree)}
        read-owner (fn []
                     (try (edn/read-string (slurp file))
                          (catch Exception _ nil)))]
    (when (Files/isSymbolicLink (.toPath file))
      (errors/fail-closed (str "SWE run-index owner marker is a symlink: " marker)
                   {:error-kind :untrusted-path}))
    (when-not (.exists file)
      (when (.exists (io/file index-dir))
        (errors/fail-closed (str "SWE refuses unowned existing run-index: " index-dir)
                     {:error-kind :untrusted-path}))
      (when (.createNewFile file)
        (spit file (pr-str expected))))
    (validate-index-tree! marker)
    (validate-index-tree! index-dir)
    (when-not (= expected (read-owner))
      (errors/fail-closed (str "SWE run-index ownership does not match this run/worktree: " index-dir)
                   {:error-kind :untrusted-path}))
    true))

(defn run-index-dir
  "Default run-index path: `attempts/run-index` for run-store attempts, otherwise
  attempt-local for standalone invocations."
  [attempt-dir]
  (let [attempt (io/file (str attempt-dir))
        parent (.getParentFile attempt)
        run-root (if (= "attempts" (.getName parent)) parent attempt)]
    (str (io/file run-root "run-index"))))

(defn trusted-run-root [attempt-dir]
  (let [attempt (io/file (str attempt-dir))
        parent (.getParentFile attempt)]
    (if (= "attempts" (.getName parent)) parent attempt)))

(defn content-hash [^bytes bytes]
  (apply str (map #(format "%02x" (bit-and % 0xff))
                  (.digest (java.security.MessageDigest/getInstance "SHA-256") bytes))))

(defn text-hash [text]
  (content-hash (.getBytes (str text) "UTF-8")))

(def runtime-suffix
  "=== DYNAMIC CONTEXT ===\n# Everything below this line is appended by the runtime:\n# the current task, tool outputs and conversation history.\n")

(defn header-error [text]
  ;; Only the reserved preamble is metadata. Marker lines inside files are data.
  (when (and (string? text)
             (re-find #"(?i)\A[^\n]*\n\s*(?:cge-envelope\b|[^\n]*prefix-digest=)" text))
    (let [[line header] (str/split text #"\n" 3)
          [_ expected] (re-matches #"cge-envelope/v1 prefix-digest=sha256:([0-9a-f]{64})" header)
          start (+ (count line) (count header) 2)
          end (- (count text) (count runtime-suffix))]
      (cond
        (not (and (= line "=== STATIC CONTEXT ===") expected))
        "unsupported or malformed CGE envelope header"
        (not (and (< start end) (str/ends-with? text runtime-suffix)
                  (= \newline (nth text (dec end)))))
        "incomplete CGE envelope"
        (not= expected (text-hash (str line "\n" (subs text start end))))
        "CGE prefix digest mismatch"))))

(defn check-explicit-envelope! [text]
  (when-let [reason (header-error text)]
    (errors/fail-closed reason {:error-kind :envelope-failed})))

(def static-context-marker "=== STATIC CONTEXT ===")
(def dynamic-context-marker "=== DYNAMIC CONTEXT ===")

(defn valid-cge-envelope? [text]
  (let [[static & more] (str/split-lines (str text))]
    (and (not (str/blank? (str text)))
         (nil? (header-error text))
         (boolean (re-matches (re-pattern (str "^" (java.util.regex.Pattern/quote static-context-marker) "[ \\t]*$"))
                              (or static "")))
         (some #(boolean (re-matches (re-pattern (str "^" (java.util.regex.Pattern/quote dynamic-context-marker) "[ \\t]*$")) %)) more))))

(defn credential-values
  "Env values that look like credentials: key matches TOKEN|KEY|SECRET|PASSWORD, length >= 8,
  not boolean or numeric."
  [env]
  (->> env
       (filter (fn [[k v]]
                 (let [v (str v)]
                   (and (re-find #"(?i)TOKEN|KEY|SECRET|PASSWORD" (str (name k)))
                        (>= (count v) 8)
                        (not (re-matches #"(?i)true|false|[-+]?[0-9.]+" v))))))
       (map (comp str val))
       (sort-by count >)))

(defn redact [env text]
  (reduce (fn [t secret] (str/replace t secret "[REDACTED]")) text (credential-values env)))

(defn bounded [value]
  (let [text (str (or value ""))]
    (if (> (count text) evidence-chars)
      (str (subs text (- (count text) evidence-chars)) "\n[truncated]")
      text)))

(defn context-diagnostic [{:keys [exit stdout stderr spawn-error]}]
  ;; SWE prints its redacted EDN error to stdout. Never include raw envelope
  ;; output in the attempt evidence, even if the command unexpectedly fails.
  (let [record (when (and (not= 0 exit) (string? stdout) (<= (count stdout) 65536))
                 (try (edn/read-string stdout) (catch Exception _ nil)))
        details (when (= :error (:status record))
                  (filter #(and (string? %) (not (str/blank? %)))
                          [(:message record) (:stderr record)]))]
    (bounded (or (when (seq details) (str/join "\n" details))
                 (when-not (str/blank? stderr) (last (str/split-lines (str/trim stderr))))
                 spawn-error))))

(def context-query-max-paths
  "cge turns only the 12 best matches into roots. One file, or a source file and
  its own test, fits; more or unrelated files are often crowded out."
  2)

(defn context-query
  "The context-pack query for a node's declared write paths, or nil to pack the
  whole profile. cge matches a query against path and name tokens, so the text
  is the paths themselves, never the brief. nil when there are no paths, more
  than `context-query-max-paths`, or any path is not a plain relative file in a
  subdirectory: a directory or glob does not name the files that will change,
  and a root-level name has no directory tokens to match on. Pure."
  [writes]
  (let [paths (when (sequential? writes) (distinct writes))
        file-path? (fn [path]
                     (and (string? path)
                          (re-matches #"[A-Za-z0-9_@+.-]+(?:/[A-Za-z0-9_@+.-]+)+" path)
                          (not-any? #{"." ".."} (str/split path #"/"))))]
    (when (and (<= 1 (count paths) context-query-max-paths) (every? file-path? paths))
      (str/join " " paths))))

(defn- lists-file?
  "Does the envelope have a selected-file entry for `path` at its current size?"
  [envelope path size]
  (boolean (re-find (re-pattern (str "\n#### " (java.util.regex.Pattern/quote path)
                                     "\npriority: [^\n|]* \\| size: " size " bytes[ \n]"))
                    envelope)))

(defn- context-pack! [run-process worktree index profile node query]
  (run-process {:argv (cond-> ["bb" "swe" "context-pack" "--repo" (str worktree)
                               "--index-dir" (str index) "--profile" profile]
                        query (conj (str "--query=" query)))
                :env (select-keys (:context-env node)
                                  ["PATH" "HOME" "TMPDIR" "RHIZOME_STACK_MANIFEST"])
                :cwd (:dispatcher-dir node)
                :timeout-ms (* 1000 startup-headroom-secs)}))

(defn- unscoped-reason
  "Why a scoped result must be replaced by the whole profile, or nil. A
  dispatcher that predates --query either ignores it (exit 0, whole profile) or
  rejects it (exit 1); cge without a match is exit 3. Every other failure is
  left to the normal envelope check."
  [{:keys [exit stdout] :as r} files]
  (when-not (or (:timed-out? r) (:cancelled? r) (:spawn-failed? r))
    (cond
      (contains? #{1 3} exit) (str "exit " exit ": " (context-diagnostic r))
      (and (= 0 exit) (valid-cge-envelope? stdout)
           (str/ends-with? stdout (str "\n" runtime-suffix)))
      (when-let [missing (seq (remove (fn [[path file]]
                                        (lists-file? stdout path (.length ^java.io.File file)))
                                      files))]
        (str "missing " (str/join ", " (map first missing)))))))

(defn shared-index-envelope!
  "The node's CGE envelope. When its declared writes give a query and at least
  one of them exists, ask for that scope first and keep it only if every
  existing declared file is listed; otherwise fall back once to the whole
  profile and say so on stderr."
  [run-process worktree index profile node]
  (validate-index-tree! index)
  (let [profile (or (get node "context_profile") profile "architecture")
        query (context-query (get node "writes"))
        files (when query
                (->> (distinct (get node "writes"))
                     (map (juxt identity #(io/file (str worktree) %)))
                     (filterv (fn [[_ file]] (.exists ^java.io.File file)))))
        scoped? (and (seq files) (every? (fn [[_ file]] (.isFile ^java.io.File file)) files))
        pack! #(context-pack! run-process worktree index profile node %)
        first-result (pack! (when scoped? query))
        reason (when scoped? (unscoped-reason first-result files))
        _ (when reason
            (binding [*out* *err*]
              (println (str "SWE context-pack for " (get node "id") " fell back to the whole "
                            profile " profile: " (redact (:context-env node) reason)))))
        r (if reason (pack! nil) first-result)
        out (:stdout r)]
    (when (or (:timed-out? r) (:cancelled? r) (:spawn-failed? r)
              (not= 0 (:exit r)) (not (valid-cge-envelope? out))
              (not (str/ends-with? out (str "\n" runtime-suffix))))
      (errors/fail-closed (str "SWE context-pack failed for " (get node "id"))
                   {:error-kind :envelope-failed :exit (:exit r)
                    :cge-stderr (context-diagnostic r)}))
    out))

(def usage-aliases
  {:input_tokens [:input_tokens :prompt_tokens]
   :output_tokens [:output_tokens :completion_tokens]})

(defn usage-get [usage k]
  (when (map? usage)
    (some (fn [alias-k] (or (get usage alias-k) (get usage (name alias-k))))
          (get usage-aliases k [k]))))


(defn effective-budget
  "The node's effective --timeout budget: the reviewed timeout_seconds
  governs when present, else the executor default.  An invalid reviewed value
  fails closed before any spawn (the executor default itself was validated
  at construction)."
  [{:keys [timeout-seconds]} {:strs [id] timeout-seconds* "timeout_seconds"}]
  (let [budget (or timeout-seconds* timeout-seconds)]
    (if (valid-timeout-budget? budget)
      (long budget)
      (errors/fail-closed (str "SWE node " id " has invalid tunables: timeout_seconds"
                        " must be an integer >= " min-timeout-seconds
                        " (got " (pr-str timeout-seconds*) ")")
                   {:error-kind :invalid-tunable}))))

(defn subagent-task-spec
  "Structured EDN spec for `bb swe subagent <spec.edn> --out <result.edn>`.
  The reviewed DAG model (node \"model\") is forwarded as :route-override —
  SWE merges it over the configured route, so no placeholder model id is ever
  used.  Absent :envelope lets SWE generate the CGE envelope via repo-index.
  The effective node tunables land on the spec: :effort when the review or
  the CLI set one, and the split budget (:timeout-secs subagent time,
  :gate-timeout-secs gate time; see `spec-timeout-secs`)."
  [{:keys [worktree-dir repo-dir test-command profile backend artifacts-dir run-index routes
           timeout-seconds envelope model-aliases]}
   {:strs [id brief writes effort] test-command* "test_command" context-profile "context_profile" :as node}]
  (let [test-cmd (or test-command* test-command)]

    (when (str/blank? (str test-cmd))
      (errors/throw-error (str "SWE node " id " needs test_command or --swe-test-command"))))
  (when (str/blank? (str brief))
    (errors/fail-closed (str "SWE node " id " has a blank objective (brief)")
                 {:error-kind :bad-objective}))
  (let [budget (effective-budget {:timeout-seconds timeout-seconds} node)]
    (check-explicit-envelope! envelope)
    (errors/assoc-some
     (cond-> {:version 1
              :worktree-dir worktree-dir
              :repo-dir (or repo-dir worktree-dir)
              :task-id (required node "id")
              :objective brief
              :target-files (vec writes)
              :test-cmd (or test-command* test-command)
              :backend backend
              :profile (or context-profile profile "architecture")
              :envelope-format :envelope
              :route-override {:model (cli-model! backend model-aliases (reviewed-model node))}
              :timeout-secs (spec-timeout-secs budget)
              :gate-timeout-secs (gate-timeout-secs budget)}
      (some? effort) (assoc :effort effort)
      artifacts-dir (assoc :artifacts-dir artifacts-dir)
      routes (assoc :routes routes)
      (some? run-index) (assoc :run-index run-index))
     :envelope envelope)))

(defn http-task-spec
  "Legacy direct-harness task EDN for `bb swe run <task.edn>` (small-router
  direct dispatch, kept for compatibility with :http mode).  Carries the
  effective :temperature/:max-tokens when the review or the CLI set them —
  they are meaningful only on this HTTP lane."
  [{:keys [worktree-dir repo-dir test-command profile envelope]}
   {:strs [id writes temperature brief] test-command* "test_command" context-profile "context_profile" max-attempts "max_attempts" max-tokens "max_tokens" quality-gates "quality_gates" :as node}]
  (check-explicit-envelope! envelope)
  (let [test-cmd (or test-command* test-command)]

    (when (str/blank? (str test-cmd))
      (errors/throw-error (str "SWE node " id
                               " needs test_command or --swe-test-command")))
    (cond-> {:version 1
             :repo-dir (or worktree-dir repo-dir)
             :task-id (required node "id")
             :task-profile (or context-profile profile "architecture")
             :target-files (vec writes)
             :test-cmd test-cmd
             :model (reviewed-model node)
             :max-attempts (or max-attempts default-http-max-attempts)
             :envelope-format :envelope
             :lock-existing-tests false
             :open-pr false
             :open-review false
             :quality-gates (boolean quality-gates)
             :in-place true
             :spec-instruction brief}
             (some? envelope) (assoc :envelope envelope)
             (some? temperature) (assoc :temperature temperature)
             (some? max-tokens) (assoc :max-tokens max-tokens))))

;; ---------------------------------------------------------------------------
;; structured evidence


(def receipt-fields
  [:task-id :node-id :attempt-id :revision-id :context-digest :artifact-id])

(defn value-hash [value]
  (binding [*print-namespace-maps* true] (text-hash (pr-str value))))

(defn execution-receipt-id [{:keys [identity mode status context api-request-refs scope gate artifacts]}]
  (value-hash [(mapv identity receipt-fields) mode status context api-request-refs scope gate artifacts]))

(defn receipt-spec [spec node]
  (let [task (required node "id")
        attempt (required node "attempt_id")
        revision (required node "revision_id")
        digest (value-hash [task (get node "brief") (or (get node "context_profile")
                                                       (:profile spec) (:task-profile spec))
                            (vec (:target-files spec)) (:test-cmd spec) revision])]
    (assoc spec :receipt-required? true :task-id task :node-id task
           :attempt-id attempt :revision-id revision :context-digest digest
           :artifact-id (value-hash [task task attempt revision digest]))))

(defn artifact-matches-worktree? [worktree {:keys [path state sha256]}]
  (when (and (string? path) (not (str/blank? path)))
    (let [root (.toPath (.getCanonicalFile (io/file worktree)))
          relative (java.nio.file.Paths/get path (make-array String 0))
          target (.resolve root relative)
          opts (into-array java.nio.file.LinkOption [java.nio.file.LinkOption/NOFOLLOW_LINKS])]
      (and (not (.isAbsolute relative)) (= path (str (.normalize relative)))
           (.startsWith (.normalize target) root) (not= target root)
           (not-any? #(java.nio.file.Files/isSymbolicLink %)
                     (rest (reductions #(.resolve %1 %2) root relative)))
           (case state
             :present (and (java.nio.file.Files/isRegularFile target opts)
                           (= 1 (java.nio.file.Files/getAttribute target "unix:nlink" opts))
                           (= sha256 (content-hash (java.nio.file.Files/readAllBytes target))))
             :deleted (and (nil? sha256) (java.nio.file.Files/notExists target opts))
             false)))))

(defn receipt-target? [path]
  (and (string? path) (not (str/blank? path))
       (not (re-find #"^[A-Za-z]:" path))
       (not (str/includes? path "\\"))
       (not (str/includes? path "\u0000"))
       (not-any? #{"" "." ".." ".git"} (str/split path #"/" -1))))

(defn validate-execution-receipt!
  ([receipt expected mode targets command root]
   (validate-execution-receipt! receipt expected mode targets command root nil))
  ([receipt expected mode targets command root envelope-hash]
   (let [{:keys [identity scope gate context artifacts api-request-refs]} receipt
         changed (:changed scope)
         envelope (:envelope-digest context)]
     (when-not (map? receipt)
       (errors/fail-closed "Missing SWE receipt" {:error-kind :receipt-missing}))
     (when-not (= "swe-execution-receipt/v1" (:schema receipt))
       (errors/fail-closed "Unsupported SWE receipt" {:error-kind :receipt-schema}))
     (when-not (and (= expected identity) (= mode (:mode receipt)))
       (errors/fail-closed "Mismatched SWE attempt" {:error-kind :receipt-identity-mismatch}))
     (when-not (and (= :done (:status receipt)) (vector? (:targets scope))
                    (seq targets) (every? receipt-target? targets)
                    (= (count targets) (count (set targets)) (count (:targets scope)))
                    (= (set targets) (set (:targets scope)))
                    (vector? changed) (seq changed) (every? (set targets) changed)
                    (apply distinct? changed) (= [] (:violations scope))
                    (string? command) (not (str/blank? command)) (= command (:command gate))
                    (= 0 (:exit gate)) (not (false? (:passed gate))) (not= :failed (:status gate))
                    (re-matches #"[0-9a-f]{64}" (str envelope))
                    (or (nil? envelope-hash) (= envelope-hash envelope))
                    (vector? api-request-refs)
                    (every? #(and (string? (:request-id %)) (not (str/blank? (:request-id %)))
                                  (= (:attempt-id expected) (:attempt-id %))
                                  (pos-int? (:attempt %)) (= :router-response-header (:source %)))
                            api-request-refs)
                    (vector? artifacts) (= (count artifacts) (count changed))
                    (= (set changed) (into #{} (map :path) artifacts))
                    (every? #(artifact-matches-worktree? root %) artifacts))
       (errors/fail-closed "Contradictory SWE evidence" {:error-kind :receipt-contradiction}))
     (when-not (= (:receipt-id receipt) (execution-receipt-id receipt))
       (errors/fail-closed "SWE receipt digest mismatch" {:error-kind :receipt-digest-mismatch}))
     receipt)))

(defn admit-receipt! [result spec mode root]
  (validate-execution-receipt! (:receipt result) (select-keys spec receipt-fields)
                               mode (:target-files spec) (:test-cmd spec) root
                               (when (some? (:envelope spec)) (text-hash (:envelope spec)))))
