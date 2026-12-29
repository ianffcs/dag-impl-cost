(ns impl-dag.swe-dispatch
  "Spawn the SWE dispatcher process, collect its result, and return admitted
  evidence or a typed failure.

  This is the body of impl-dag.swe's non-isolated executor: it builds the
  effective per-node dispatch tunables, serializes per-worktree access,
  spawns `bb swe subagent` or `bb swe run` under the caller's timeout
  budget, and turns the dispatcher's stdout/result file into either an
  admitted receipt (via impl-dag.swe-wire) or a typed failure (via
  impl-dag.errors), promoting or discarding the attempt workspace (via
  impl-dag.swe-workspace) along the way.  impl-dag.swe wires this module
  behind the stable `make-executor` interface."
  (:refer-clojure :exclude [run!])
  (:require [impl-dag.call-identity :as ci]
            [impl-dag.child-env :as child-env]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.cost :as cost]
            [impl-dag.errors :as errors]
            [impl-dag.judgment :as judgment]
            [impl-dag.swe-contract :as contract]
            [impl-dag.swe-wire :as wire]
            [impl-dag.swe-workspace :as workspace]))

;; Re-exported from impl-dag.swe-wire: the dispatch body below uses these
;; bare names.
(def ^:private result-md-chars wire/result-md-chars)
(def ^:private list-limit wire/list-limit)

(defn- canonical [p] (wire/canonical p))
(defn- inside? [c p] (wire/inside? c p))
(defn- absolute-normalized [p] (wire/absolute-normalized p))
(defn- canonical-owned-path! [p r w l] (wire/canonical-owned-path! p r w l))
(defn- canonical-run-path! [p r w l] (wire/canonical-run-path! p r w l))
(defn- ensure-index-owner! [d r w] (wire/ensure-index-owner! d r w))
(defn- run-index-dir [d] (wire/run-index-dir d))
(defn- trusted-run-root [d] (wire/trusted-run-root d))
(defn- redact [e t] (wire/redact e t))
(defn- bounded [v] (wire/bounded v))
(defn- shared-index-envelope! [rp wt i p n] (wire/shared-index-envelope! rp wt i p n))
(defn- usage-get [u k] (wire/usage-get u k))
(defn- effective-budget [o n] (wire/effective-budget o n))
(defn subagent-task-spec [o n] (wire/subagent-task-spec o n))
(defn http-task-spec [o n] (wire/http-task-spec o n))
(defn- receipt-spec [s n] (wire/receipt-spec s n))
(defn- admit-receipt! [r s m rt] (wire/admit-receipt! r s m rt))

(defn- read-edn-map
  "First EDN form of `text` when it is a map, else nil."
  [text]
  (when-not (str/blank? (str text))
    (try (let [value (edn/read-string {:default tagged-literal} (str text))]
           (when (map? value) value))
         (catch Exception _ nil))))

(defn parse-evidence
  "The SWE subagent's structured evidence map: the --out result file first,
  the process stdout as fallback, else nil (unavailable — reported honestly)."
  [result-path stdout]
  (or (when (and result-path (.exists (io/file result-path)))
        (read-edn-map (slurp result-path)))
      (read-edn-map stdout)))

(defn- usage-metrics [evidence]
  (merge {"input_tokens" nil "output_tokens" nil "cost_usd" nil}
         (cost/read-usage (:usage evidence))))

(defn wire-call [call]
  {"call_id" (:call-id call)
   "router_request_id" (:router-request-id call)
   "attempt" (:attempt call)
   "requested_model" (:requested-model call)
   "provider_model" (:provider-model call)
   "identity" (some-> (:identity call) name)
   "status" (:status call)
   "usage" (:usage call)
   "elapsed_ms" (:elapsed-ms call)})

(defn http-call-metrics [calls]
  (let [calls (vec calls)
        usages (map (comp cost/read-usage :usage) (filter (comp seq :usage) calls))
        sum (fn [k]
              (let [values (keep #(get % k) usages)]
                (when (seq values) (reduce + values))))
        written (sum "cache_write_tokens")
        identity-status (ci/identity-status calls {:empty "unknown"})]
    (cond-> {"calls" (mapv wire-call calls)
             "identity_status" identity-status
             ;; a call whose format cannot be told leaves the total unknown
             "call_input_tokens" (when (every? #(get % "input_tokens") usages) (sum "input_tokens"))
             "call_output_tokens" (sum "output_tokens")
             "call_cached_tokens" (sum "cached_tokens")}
      written (assoc "call_cache_write_tokens" written))))

(defn- bounded-item [s]
  (if (> (count s) 300) (str (subs s 0 300) "...") s))

(defn- evidence-text
  "Bounded human-readable evidence retained in result.md.  The Exit line is
  the evidence's own :exit when present (e.g. the subagent's 124/137 kill),
  never the dispatcher CLI's wrapper exit (10/14/15)."
  [node spec exit evidence process-result]
  (let [gate (:gate evidence)
        usage (:usage evidence)
        status (:status evidence)
        listing (fn [items]
                  (let [items (map #(bounded-item (str %)) items)]
                    (str (str/join ", " (take list-limit items))
                         (when (> (count items) list-limit)
                           (str " (+" (- (count items) list-limit) " more)")))))]
    (str "SWE subagent task: " (get node "id") "\n"
         "Backend: " (:backend spec) "\n"
         "Model (route-override, reviewed DAG): " (get-in spec [:route-override :model]) "\n"
         "Worktree (in-place): " (:worktree-dir spec) "\n"
         "Mode: subagent; no worktree creation, commit, branch, push, PR, or reload\n"
         "Exit: " (or (:exit evidence) exit "unknown")
         (when status (str "   Status: " status)) "\n"
         (when (:timed-out? process-result)
           "Process timed out (outer budget exceeded)\n")
         (when (:spawn-failed? process-result)
           (str "Process spawn failed: " (:spawn-error process-result) "\n"))
         (when-let [kind (:error-kind evidence)]
           (str "Error kind: " (name kind) "\n"))
         (when-let [msg (not-empty (str/trim (str (:message evidence))))]
           (str "Error message: " (bounded msg) "\n"))
         (when-let [ms (:duration-ms evidence)]
           (str "Subagent duration-ms: " ms "\n"))
         (when usage
           (str "Usage: input_tokens=" (or (usage-get usage :input_tokens) "unavailable")
                " output_tokens=" (or (usage-get usage :output_tokens) "unavailable")
                " cost_usd=unavailable\n"))
         (when gate
           (str "Gate: " (bounded (:cmd gate)) "\n"
                "Gate exit: " (:exit gate) "\n"))
         (when-let [changed (seq (:changed evidence))]
           (str "Changed: " (listing changed) "\n"))
         (when-let [viol (seq (get-in evidence [:scope :violations]))]
           (str "Scope violations: " (listing viol) "\n"))
         "\nRESULT TEXT\n" (bounded (:result-text evidence))
         "\n\nSTDERR (subagent)\n" (bounded (:stderr process-result))
         "\n\nSTDERR (result)\n" (bounded (:stderr evidence)))))

;; ---------------------------------------------------------------------------
;; executor

(defn parse-mode [mode]
  (let [mode (keyword (or mode "subagent"))]
    (when-not (contains? #{:subagent :http} mode)
      (errors/throw-error (str "SWE mode must be subagent or http, got: " (name mode))))
    mode))

(defn parse-backend [backend]
  (let [backend (or backend "kimi")]
    (when-not (contains? #{"kimi" "sonnet"} backend)
      (errors/throw-error (str "SWE backend must be kimi or sonnet, got: " backend)))
    backend))

(defn- cap-text
  "result.md total cap (head kept; evidence header lines come first)."
  [text]
  (if (> (count text) result-md-chars)
    (str (subs text 0 (- result-md-chars 20)) "\n[truncated]")
    text))

(defonce ^:private worktree-monitors (atom {}))

(defn- attempt-envelope! [run-process worktree index profile node env result-md]
  (letfn [(report! [e]
            (let [{:keys [cge-stderr] :as data} (ex-data e)
                  message (str "envelope-failed: " (redact env (ex-message e)))
                  report (str "Error kind: envelope-failed\nError message: " message "\n"
                              (when (seq cge-stderr) (redact env cge-stderr)))]
              (spit result-md (cap-text report))
              (errors/fail-closed message (assoc (dissoc data :cge-stderr) :error-kind :envelope-failed))))]
    (try
      (shared-index-envelope! run-process worktree index profile (assoc node :context-env env))
      (catch java.io.IOException e (report! e))
      (catch clojure.lang.ExceptionInfo e
        (if (= :envelope-failed (:error-kind (ex-data e))) (report! e) (throw e))))))

(defn- monitor-for [key]
  (get (swap! worktree-monitors (fn [m] (if (contains? m key) m (assoc m key (Object.))))) key))

(defn- sha1-hex [^String s]
  (apply str (map #(format "%02x" (bit-and % 0xff))
                  (.digest (java.security.MessageDigest/getInstance "SHA-1") (.getBytes s "UTF-8")))))

(defn- worktree-lock-file
  "External per-worktree lock. Never create lock files under shared .git metadata."
  [_run-process worktree _fallback-lock-dir]
  (io/file (System/getProperty "java.io.tmpdir") "impl-dag-swe-locks"
           (str (sha1-hex (canonical worktree)) ".lock")))

(defn- with-worktree-lock
  "Run `f` holding the per-worktree lock: an in-process monitor keyed by the
  canonical worktree path, then a FileLock on the worktree's lock file (see
  `worktree-lock-file`) so other processes serialize too."
  [run-process worktree fallback-lock-dir f]
  (let [key (canonical worktree)
        monitor (monitor-for key)]
    (locking monitor
      (let [lock-file (worktree-lock-file run-process worktree fallback-lock-dir)]
        (.mkdirs (.getParentFile lock-file))
        (with-open [channel (java.nio.channels.FileChannel/open
                             (.toPath lock-file)
                             (into-array java.nio.file.OpenOption
                                         [java.nio.file.StandardOpenOption/CREATE
                                          java.nio.file.StandardOpenOption/WRITE]))]
          (let [lock (.lock channel)]
            (try (f) (finally (.release lock)))))))))

;; ---------------------------------------------------------------------------
;; effective dispatch tunables

(defn- tunable-problems
  "Validation problems for the non-budget tunables, as message strings."
  [effort temperature max-tokens max-attempts]
  (cond-> []
    (and (some? max-attempts) (not (judgment/valid-max-attempts? max-attempts)))
    (conj (str "max_attempts must be an integer in [1, " judgment/max-attempts-limit "]"
               " (got " (pr-str max-attempts) ")"))

    (and (some? effort) (not (contains? judgment/effort-levels effort)))
    (conj (str "effort must be one of low, medium, high, xhigh, max (got " (pr-str effort) ")"))

    (and (some? temperature)
         (not (and (number? temperature)
                   (Double/isFinite (double temperature))
                   (<= 0 (double temperature) 2))))
    (conj (str "temperature must be a finite number in [0, 2] (got " (pr-str temperature) ")"))

    (and (some? max-tokens)
         (not (and (integer? max-tokens)
                   (not (instance? Boolean max-tokens))
                   (pos? max-tokens))))
    (conj (str "max_tokens must be a positive integer (got " (pr-str max-tokens) ")"))))

(defn validate-tunable-values!
  [node-id effort temperature max-tokens max-attempts]
  (let [problems (tunable-problems effort temperature max-tokens max-attempts)]
    (when (seq problems)
      (errors/fail-closed (str "SWE node " node-id " has invalid tunables: " (str/join "; " problems))
                   {:error-kind :invalid-tunable}))))

(defn- effective-tunables
  "The effective dispatch tunables for `node`: reviewed node fields win over
  the executor's CLI defaults (:effort :temperature :max-tokens
  :timeout-seconds).  Validated before any spawn.  The caller copies these
  onto the node so the spec is built purely from node fields — nothing stays
  CLI-only or test-only."
  [{:keys [effort temperature max-tokens max-attempts] :as options} node]
  (let [effort (or (get node "effort") effort)
        temperature (or (get node "temperature") temperature)
        max-tokens (or (get node "max_tokens") max-tokens)
        max-attempts (if (some? (get node "max_attempts")) (get node "max_attempts") max-attempts)
        budget (effective-budget options node)]
    (validate-tunable-values! (get node "id") effort temperature max-tokens max-attempts)
    {:effort effort
     :temperature temperature
     :max-tokens max-tokens
     :max-attempts max-attempts
     :timeout-seconds budget}))

;; ---------------------------------------------------------------------------
;; HTTP lane structured output

(defn last-edn-map
  "The last EDN map form of `text`, else nil: the concurrent SWE agent's
  final structured result contract on the HTTP lane (`bb swe run` may print
  progress lines before the final map).  Never throws on garbage output."
  [text]
  (when-not (str/blank? (str text))
    (try
      (with-open [reader (java.io.PushbackReader. (java.io.StringReader. (str text)))]
        (loop [found nil]
          (let [form (try (edn/read {:eof ::eof :default tagged-literal} reader)
                          (catch Exception _
                            ;; unreadable token (e.g. "100%"): skip the rest
                            ;; of the line and keep scanning.
                            (loop []
                              (let [c (.read reader)]
                                (when-not (or (= -1 c) (= (int \newline) c))
                                  (recur))))
                            ::skipped))]
            (cond
              (= ::eof form) found
              (= ::skipped form) (recur found)
              :else (recur (if (map? form) form found))))))
      (catch Exception _ nil))))

(defn- final-failure-map
  "The dispatcher's final failure map, else nil.  `swe.cli/handle-run` prints
  it as the last line of stdout, always with `:status :failed`, `:task-id` and
  `:message`.  Failure attribution is only taken from a map that is the last
  non-blank line AND carries those three, so an earlier map on stdout (or a
  final form that cannot be read) never supplies a stale kind."
  [stdout]
  (let [line (last (remove str/blank? (str/split-lines (str stdout))))
        m (last-edn-map line)]
    (when (and (map? m) (= :failed (:status m))
               (contains? m :task-id) (contains? m :message))
      m)))

(defn- dispatcher-attribution
  "The failure attribution for a failed dispatcher run.  impl-dag's own kill
  (`:timed-out?`) and spawn failure carry their own kind, which nothing the
  dispatcher printed can override; otherwise `child` (a parsed result or
  evidence map) supplies it, bounded by `errors/failure-attribution`.  A
  router code or request id that `redact` would change is dropped."
  [env process-result child]
  (cond
    (:timed-out? process-result) {:error-kind :dispatcher-timeout}
    (:spawn-failed? process-result) {:error-kind :dispatcher-spawn-failed}
    :else (into {}
                (remove (fn [[k v]] (and (#{:router-code :request-id} k)
                                         (not= v (redact env v)))))
                (errors/failure-attribution child))))


;; ---------------------------------------------------------------------------
;; lanes
;;
;; A lane is one way to reach the dispatcher.  `run!` owns the order; a lane
;; only fills these steps:
;;   :spec-file       spec name in the attempt dir
;;   :child-scope     impl-dag.child-env scope of the dispatcher process
;;   :argv            (fn [ctx]) -> dispatcher command line
;;   :check-tunables! (fn [node tunables]) before any path or process work
;;   :prepare!        (fn [ctx]) -> {:base-spec map, :workspace map-or-absent, ...}
;;   :settle!         (fn [ctx prepared spec r]) -> r; runs under the worktree lock
;;   :collect         (fn [ctx spec r]) -> {:text s :metrics m :result map-or-nil}
;;   :admit!          (fn [ctx spec r collected]) -> {:receipt r :metrics m}, or throws

(defn- base-metrics [started]
  {"duration_seconds" (/ (- (System/nanoTime) started) 1e9)
   "input_tokens" nil "output_tokens" nil "cost_usd" nil})

(defn- zero-exit? [{:keys [exit]}] (and (integer? exit) (zero? exit)))

(defn- process-note [r]
  (str (when (:timed-out? r) ", timed out")
       (when (:spawn-failed? r) (str ", spawn failed: " (:spawn-error r)))))

(defn- http-prepare! [{:keys [options node worktree]}]
  (let [write-paths (workspace/valid-write-paths worktree (get node "writes"))
        workspace (workspace/create-http-workspace! worktree)
        path (:path workspace)]
    {:write-paths write-paths
     :workspace workspace
     :before (workspace/workspace-state path)
     :before-modes (workspace/workspace-mode-state path)
     :base-spec (http-task-spec (assoc options :worktree-dir path :repo-dir path) node)}))

(defn- http-settle!
  "Admit, then promote, then judge recovery.  Still under the worktree lock."
  [{:keys [worktree move-file!]} {:keys [workspace before before-modes write-paths]} spec r]
  (let [staged (:path workspace)
        clean-exit? (and (zero-exit? r)
                         (not (:timed-out? r))
                         (not (:cancelled? r))
                         (empty? (:survivors r))
                         (not (:tree-unverified? r))
                         (empty? (:orphans-killed r)))
        receipt (when clean-exit?
                  (admit-receipt! (last-edn-map (:stdout r)) spec :http staged))]
    (cond
      (and clean-exit? (:source-exists? workspace))
      (workspace/promote-http-changes! worktree staged before write-paths move-file! receipt)

      clean-exit?
      (when (seq (workspace/changed-paths before (workspace/workspace-state staged)))
        (errors/fail-closed "cannot promote from a missing source worktree"
                            {:error-kind :missing-worktree :repair-safe? false}))

      (zero-exit? r)
      (errors/fail-closed "SWE completion is uncertain; staged changes discarded"
                          {:error-kind :uncertain-completion :repair-safe? false}))
    (assoc r :validated-receipt receipt
           :recovery-eligibility (workspace/http-recovery-eligibility
                                  worktree staged before before-modes write-paths r))))

(defn- http-metrics [started node result]
  (let [usage (:usage result)
        calls (:calls result)]
    (cond-> (assoc (base-metrics started)
                   "requested_model" (or (:model result) (get node "model"))
                   "resolved_model" (:resolved-model result))
      usage (merge (cost/read-usage usage))
      (seq calls)
      (as-> m
        (let [cm (http-call-metrics calls)]
          (cond-> (merge m cm)
            ;; the cached parts must belong to the same total
            (get cm "call_input_tokens") (dissoc "cached_tokens" "cache_write_tokens")
            (get cm "call_input_tokens") (assoc "input_tokens" (get cm "call_input_tokens"))
            (get cm "call_cache_write_tokens")
            (assoc "cache_write_tokens" (get cm "call_cache_write_tokens"))
            (get cm "call_output_tokens") (assoc "output_tokens" (get cm "call_output_tokens"))))))))

(defn- http-text [node spec r result]
  (let [usage (:usage result)
        exit (:exit r)]
    (str "SWE task: " (get node "id") "\n"
         "Repository: " (:repo-dir spec) "\n"
         "Model requested: " (or (:model result) (get node "model")) "\n"
         "Model resolved (actual): " (or (:resolved-model result) "unavailable") "\n"
         (when usage
           (str "Usage: input_tokens=" (or (usage-get usage :input_tokens) "unavailable")
                " output_tokens=" (or (usage-get usage :output_tokens) "unavailable")
                " cost_usd=unavailable\n"))
         "Mode: disposable HTTP attempt workspace; no commit, branch, push, PR, or worktree creation\n"
         "Exit: " exit
         (when (:timed-out? r) "   (timed out)")
         (when (:spawn-failed? r) (str "   (spawn failed: " (:spawn-error r) ")"))
         "\n\nSTDOUT\n" (bounded (:stdout r))
         "\n\nSTDERR\n" (bounded (:stderr r))
         (when-not (and (zero-exit? r) (not (:timed-out? r)))
           "\n\nIsolation: disposable workspace was discarded; no changes were promoted.\n"))))

(defn- http-collect [{:keys [node started]} spec r]
  (let [result (last-edn-map (:stdout r))]
    {:text (http-text node spec r result)
     :metrics (http-metrics started node result)
     :result result}))

(defn- http-admit! [{:keys [node env result-md]} _spec {:keys [exit] :as r} {:keys [metrics]}]
  (when-not (zero-exit? r)
    (throw (errors/feature-run-error
            (str "SWE task " (get node "id") " exited " (or exit "unknown")
                 (process-note r) "; see " result-md)
            (let [final-map (final-failure-map (:stdout r))]
              (merge {:retryable false
                      :metrics metrics
                      :recovery-eligibility (:recovery-eligibility r)}
                     (when (and (nil? final-map) (or (not (integer? exit)) (> exit 128)))
                       {:error-kind :dispatcher-crashed})
                     ;; a timeout or spawn failure overrides the above
                     (dispatcher-attribution env r final-map))))))
  {:receipt (:validated-receipt r) :metrics metrics})

(def ^:private http-lane
  {:spec-file "swe-task.edn"
   :child-scope :swe-http
   :argv (fn [{:keys [spec-path]}] ["bb" "swe" "run" spec-path])
   :check-tunables! (fn [_node _tunables])
   :prepare! http-prepare!
   :settle! http-settle!
   :collect http-collect
   :admit! http-admit!})

(defn- subagent-check-tunables! [node tunables]
  (when (some #(some? (get tunables %)) [:temperature :max-tokens :max-attempts])
    (errors/fail-closed (str "SWE node " (get node "id")
                             " sets temperature/max_tokens/max_attempts, which are HTTP-lane only;"
                             " run it with --swe-mode http or drop the tunables")
                        {:error-kind :http-only-tunables})))

(defn- subagent-prepare!
  "An explicit envelope, `false` included, skips the index and context-pack."
  [{:keys [options node worktree run-root run-index result-md]}]
  (let [{:keys [envelope run-process profile dispatcher-dir env]} options
        envelope (if (some? envelope)
                   envelope
                   (do (ensure-index-owner! run-index run-root worktree)
                       (attempt-envelope! run-process worktree run-index profile
                                          (assoc node :dispatcher-dir dispatcher-dir) env result-md)))]
    {:base-spec (subagent-task-spec (cond-> options (some? envelope) (assoc :envelope envelope))
                                    node)}))

(defn- subagent-collect [{:keys [node started result-path]} spec r]
  (let [evidence (parse-evidence result-path (:stdout r))]
    {:text (evidence-text node spec (:exit r) evidence r)
     :metrics (base-metrics started)
     :evidence evidence}))

(defn- subagent-admit! [{:keys [node env result-md worktree]} spec {:keys [exit] :as r}
                        {:keys [metrics evidence]}]
  (when-not (and (zero-exit? r) (= :done (:status evidence)))
    (throw (errors/feature-run-error
            (str "SWE subagent " (get node "id") " failed (exit " (or exit "unknown") ")"
                 (when-let [kind (:error-kind evidence)] (str ", " (name kind)))
                 (process-note r)
                 "; see " result-md)
            (merge {:retryable false
                    :metrics (merge metrics (usage-metrics evidence))}
                   (dispatcher-attribution env r evidence)))))
  {:receipt (admit-receipt! evidence spec :subagent worktree)
   :metrics (merge metrics (usage-metrics evidence))})

(def ^:private subagent-lane
  {:spec-file "swe-spec.edn"
   :child-scope :swe-subagent
   :argv (fn [{:keys [spec-path result-path]}]
           ["bb" "swe" "subagent" spec-path "--out" result-path])
   :check-tunables! subagent-check-tunables!
   :prepare! subagent-prepare!
   :settle! (fn [_ctx _prepared _spec r] r)
   :collect subagent-collect
   :admit! subagent-admit!})

(defn- lane-for [mode]
  (case mode :http http-lane :subagent subagent-lane))

;; ---------------------------------------------------------------------------
;; lifecycle

(defn- attempt-context
  "Check the tunables and every path before any effect, in this order, and
  return what the lanes read."
  [lane {:keys [env move-file!] :as options} node attempt-dir]
  (let [started (System/nanoTime)
        attempt-dir (absolute-normalized attempt-dir)
        canonical-attempt (canonical attempt-dir)
        worktree (:worktree-dir options)
        tunables (effective-tunables options node)
        budget (:timeout-seconds tunables)
        _ ((:check-tunables! lane) node tunables)
        node (cond-> (assoc node "timeout_seconds" budget)
               (some? (:effort tunables)) (assoc "effort" (:effort tunables))
               (some? (:temperature tunables)) (assoc "temperature" (:temperature tunables))
               (some? (:max-tokens tunables)) (assoc "max_tokens" (:max-tokens tunables))
               (some? (:max-attempts tunables)) (assoc "max_attempts" (:max-attempts tunables)))
        _ (when (inside? canonical-attempt worktree)
            (errors/fail-closed (str "SWE out-dir " canonical-attempt
                                     " resolves inside the worktree " (canonical worktree)
                                     "; evidence files would count as node changes")
                                {:error-kind :out-dir-in-worktree}))
        _ (when-not (= attempt-dir canonical-attempt)
            (errors/fail-closed (str "SWE attempt directory uses a symlink or aliased path: " attempt-dir)
                                {:error-kind :untrusted-path}))
        run-root (canonical (trusted-run-root canonical-attempt))
        run-index (canonical-owned-path! (or (:run-index options) (run-index-dir canonical-attempt))
                                         run-root worktree "run-index")
        _ (when (:artifacts-dir options)
            (canonical-owned-path! (:artifacts-dir options) run-root worktree "artifacts dir"))
        lock-dir (canonical-run-path! (or (:lock-dir options) run-root)
                                      run-root worktree "lock dir")]
    {:options options :node node :env env :move-file! move-file!
     :started started :budget budget
     :worktree worktree :run-root run-root :run-index run-index :lock-dir lock-dir
     :spec-path (str attempt-dir "/" (:spec-file lane))
     :result-path (str canonical-attempt "/swe-result.edn")
     :result-md (str canonical-attempt "/result.md")}))

(defn- spawn!
  "Run the dispatcher and settle its result under the worktree lock.  The lane
  workspace is removed after the lock is released, whatever happened."
  [lane {:keys [options node env started budget worktree lock-dir result-md] :as ctx} prepared spec]
  (let [{:keys [run-process dispatcher-dir]} options]
    (try
      (with-worktree-lock
        run-process worktree lock-dir
        (fn []
          ((:settle! lane) ctx prepared spec
                           (run-process {:argv ((:argv lane) ctx)
                                         :cwd dispatcher-dir
                                         :env (child-env/child-env env (:child-scope lane))
                                         :timeout-ms (Math/round (* 1000.0 budget))}))))
      (catch java.io.IOException e
        (spit result-md (cap-text (redact env (str "SWE process could not start: " (ex-message e) "\n"))))
        (throw (errors/feature-run-error
                (str "SWE task " (get node "id") " could not start the dispatcher: "
                     (ex-message e) "; see " result-md)
                {:retryable false
                 :error-kind :dispatcher-spawn-failed
                 :metrics (base-metrics started)})))
      (finally
        (when-let [workspace (:workspace prepared)]
          (workspace/delete-http-workspace! workspace))))))

(defn run!
  "Spawn the SWE dispatcher for `node` in `attempt-dir` under the normalized
  `options` make-executor built (it carries :run-process and :move-file!
  resolved), collect its result, and return admitted evidence or throw a
  typed failure.  The order is the same for both lanes: check, prepare, write
  the spec, lock, spawn, settle, unlock, clean up, write evidence, admit."
  [{:keys [mode] :as options} node attempt-dir]
  (let [lane (lane-for mode)
        {:keys [node env spec-path result-path result-md] :as ctx}
        (attempt-context lane options node attempt-dir)
        prepared ((:prepare! lane) ctx)
        spec (receipt-spec (:base-spec prepared) node)
        _ (when-let [kind (contract/validate-spec mode spec)]
            (errors/fail-closed "Invalid swe_node/v1 spec" {:error-kind kind}))
        _ (spit spec-path (pr-str spec))
        process-result (spawn! lane ctx prepared spec)
        {:keys [text result] :as collected} ((:collect lane) ctx spec process-result)]
    (spit result-md (cap-text (redact env text)))
    (when (map? result)
      (spit result-path (redact env (pr-str result))))
    (let [{:keys [receipt metrics]} ((:admit! lane) ctx spec process-result collected)]
      {:receipt receipt
       "artifacts" {"result" "result.md"}
       "metrics" metrics})))
