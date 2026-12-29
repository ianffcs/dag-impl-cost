(ns impl-dag.stage
  "OBS-14 wave 1B: port of `stage_runner.py` with a real process adapter.

  An agent is `(fn [prompt model resume json-path log-path])` returning either
  an exit code (number) or a map `{:exit :timed-out? :cancelled? :spawn-error}`
  (the Qwen adapter returns a map).  `run-stage` runs one attempt, always writes
  `<stage>.metrics.json`, never retries, and classifies a failure as

    :infrastructure  the tool did not complete (timeout, cancel, agent
                     exception, missing binary, absent/malformed JSON output)
    :stage           the stage ran and reported failure (non-zero exit,
                     missing done-documentation)

  Divergences from the Python oracle (recorded for the OBS-14 report):
    - Qwen child env: runner controls QWEN, QWEN_EXTRA_ARGS, MAX_WALL_TIME and
      MAX_TOOL_CALLS are stripped (Python leaks them via os.environ).
    - Attempt-numbered files `<stem>.attempt-N.{json,log,metrics.json}` are
      never overwritten; the canonical `<stem>.{json,log,metrics.json}` are
      copies of the latest attempt (Python overwrites in place).
    - Metrics gain `attempt`, `failure_kind` and `failure_reason`.
    - File IO is direct java.io (not the injected :fs): the agent child writes
      real files, so a fake filesystem cannot see them."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.child-env :as child-env]
            [impl-dag.cost :as cost]
            [impl-dag.errors :as errors]
            [impl-dag.process :as process]
            [impl-dag.prompts :as prompts]
            [impl-dag.settings :as settings]))

;; ---------------------------------------------------------------- errors

(defn stage-error
  "StageError: a FeatureRunError subtype carrying failure data."
  ([message] (stage-error message nil))
  ([message data]
   (errors/feature-run-error message (assoc (or data {}) ::stage-error true))))

(defn stage-error? [x]
  (and (errors/feature-run-error? x) (true? (::stage-error (ex-data x)))))

(def qwen-budget-exit-code
  "Exit code of the Qwen CLI when its own --max-wall-time / --max-tool-calls
  budget is exhausted (FatalBudgetExceededError, seen in real runs).  It is the
  tool being interrupted, not the stage failing.  55 is the only documented
  budget code; exits >= 128 are signal deaths.  These rules classify the exit
  code of ANY agent, including an injected `:agent` or a fake qwen script, not
  only the real Qwen CLI."
  55)

;; ------------------------------------------------------------- json utils

(defn last-json
  "Read the Qwen JSON file; the last element when it is a list.  The WHOLE file
  must be one JSON value (only whitespace may follow it, like Python
  `json.loads`) and the result must be a map; anything else throws StageError
  `invalid Qwen JSON in <path>: <cause>`.  (Python crashes later with an
  AttributeError on a non-object; here it is a malformed-output failure.)"
  [path]
  (try
    (let [payload (with-open [r (java.io.PushbackReader. (java.io.StringReader. (slurp (str path))) 64)]
                    (let [v (json/read r)]
                      (loop []
                        (let [c (.read r)]
                          (cond
                            (neg? c) v
                            ;; JSON whitespace only (Python json.loads parity)
                            (#{32 9 10 13} c) (recur)
                            :else (throw (ex-info (str "extra data after JSON value: " (char c)) {})))))))
          result (if (sequential? payload)
                   (if (seq payload) (last payload) (throw (ex-info "empty list" {})))
                   payload)]
      (if (map? result)
        result
        (throw (ex-info "Qwen output is not a JSON object" {}))))
    (catch Exception exc
      (throw (stage-error (str "invalid Qwen JSON in " path ": " (ex-message exc))
                          {:failure-kind :infrastructure
                           :failure-reason :malformed-output})))))

(defn token-usage
  "Depth-first search of a payload (list of events or one event) for the latest
  `usage` map; {} when none."
  [payload]
  (let [events (if (sequential? payload) (reverse payload) [payload])]
    (or (some (fn [event]
                (loop [stack [event]]
                  (when (seq stack)
                    (let [item (peek stack) stack (pop stack)]
                      (cond
                        (map? item) (let [u (get item "usage")]
                                      (if (map? u) u (recur (into stack (vals item)))))
                        (sequential? item) (recur (into stack item))
                        :else (recur stack))))))
              events)
        {})))

;; ------------------------------------------------------------- qwen argv

(defn shlex-split
  "POSIX shlex.split: whitespace separated, single quotes literal, double
  quotes with backslash escapes for \\ and \", backslash escapes outside."
  [s]
  (loop [chars (seq s) cur nil quote nil out []]
    (if-let [c (first chars)]
      (let [more (rest chars)]
        (cond
          (= quote \') (if (= c \') (recur more cur nil out) (recur more (str cur c) quote out))
          (= quote \") (cond
                         (= c \") (recur more cur nil out)
                         (and (= c \\) (#{\" \\} (first more))) (recur (rest more) (str cur (first more)) quote out)
                         :else (recur more (str cur c) quote out))
          (Character/isWhitespace ^char c) (recur more nil nil (if cur (conj out cur) out))
          (#{\' \"} c) (recur more (or cur "") c out)
          (= c \\) (recur (rest more) (str cur (first more)) nil out)
          :else (recur more (str cur c) nil out)))
      (do (when quote (throw (stage-error "No closing quotation")))
          (if cur (conj out cur) out)))))

(def runner-controls
  "Settings that steer the runner and must not reach the child."
  ["QWEN" "QWEN_EXTRA_ARGS" "MAX_WALL_TIME" "MAX_TOOL_CALLS"])

(defn qwen-command
  "argv for the Qwen CLI from typed settings in `env` (byte-match to oracle)."
  [env prompt model resume]
  (let [binary (settings/qwen-binary env)
        wall (settings/raw-setting env "MAX_WALL_TIME" (get settings/defaults "MAX_WALL_TIME"))
        tools (settings/raw-setting env "MAX_TOOL_CALLS" (get settings/defaults "MAX_TOOL_CALLS"))
        extra (some-> (settings/raw-setting env "QWEN_EXTRA_ARGS") shlex-split)]
    (-> [binary]
        (cond-> resume (into ["--resume" resume]))
        (into ["-p" prompt "--model" model "--yolo"
               "--max-wall-time" wall "--max-tool-calls" tools
               "--output-format" "json"])
        (into extra))))

(defn qwen-agent
  "Build a Qwen agent from `system` (:env, optional :process runner).  Settings
  are read from :env now.  Opts: :timeout-ms :grace-ms :cancel :cwd.  The child
  env is the `:qwen` lane of `impl-dag.child-env` without the runner controls,
  plus QWEN_CODE_SUPPRESS_YOLO_WARNING=1."
  ([system] (qwen-agent system {}))
  ([system {:keys [timeout-ms grace-ms cancel cwd]}]
   (let [env (:env system)
         run (or (:process system) process/run-process)
         child-env (-> (apply dissoc (child-env/child-env env :qwen) runner-controls)
                       (assoc "QWEN_CODE_SUPPRESS_YOLO_WARNING" "1"))]
     (fn [prompt model resume json-path log-path]
       (let [argv (qwen-command env prompt model resume)]
         (try
           (select-keys (run (cond-> {:argv argv :env child-env
                                      :stdout-path (str json-path) :stderr-path (str log-path)}
                               timeout-ms (assoc :timeout-ms timeout-ms)
                               grace-ms (assoc :grace-ms grace-ms)
                               cancel (assoc :cancel cancel)
                               cwd (assoc :cwd cwd)))
                        [:exit :timed-out? :cancelled? :duration-ms
                         :survivors :orphans-killed :tree-unverified? :spawn-failed? :spawn-error])
           (catch java.io.IOException exc
             {:exit nil :spawn-error (or (ex-message exc) (str exc))})))))))

;; -------------------------------------------------- runner-side wall time

(def default-wall-grace-ms
  "Grace added to MAX_WALL_TIME before the runner kills the Qwen process tree:
  the CLI enforces --max-wall-time itself, so the runner-side timeout is a
  backstop that only fires when the CLI hangs.  Override per system with
  :wall-grace-ms."
  60000)

(defn parse-duration-ms
  "Parse a Qwen-style duration (`90`, `45s`, `10m`, `2h`, `1h30m`) to
  milliseconds; bare numbers are seconds.  Throws a FeatureRunError."
  [text]
  (let [s (str/lower-case (str/trim (str text)))]
    (cond
      (re-matches #"\d+" s) (* 1000 (parse-long s))
      (re-matches #"(?:\d+[hms])+" s)
      (reduce + (for [[_ n unit] (re-seq #"(\d+)([hms])" s)]
                  (* (parse-long n) ({"h" 3600000 "m" 60000 "s" 1000} unit))))
      :else (throw (errors/feature-run-error (str "invalid MAX_WALL_TIME: " text))))))

(defn wall-timeout-ms
  "Runner-side kill deadline: MAX_WALL_TIME (typed setting, default 10m) plus
  the grace period."
  [system]
  (+ (parse-duration-ms (settings/raw-setting (:env system) "MAX_WALL_TIME"
                                              (get settings/defaults "MAX_WALL_TIME")))
     (or (:wall-grace-ms system) default-wall-grace-ms)))

(defn system-agent
  "The agent for `system`: an injected `:agent` (tests), else the Qwen process
  adapter bounded by `wall-timeout-ms` and cancellable via `:cancel` (a
  promise delivered to request cancellation)."
  [system]
  (or (:agent system)
      (qwen-agent system (cond-> {:timeout-ms (wall-timeout-ms system)
                                  :grace-ms (min 5000 (or (:wall-grace-ms system) 5000))}
                           (:cancel system) (assoc :cancel (:cancel system))
                           (:cwd system) (assoc :cwd (:cwd system))))))

;; ------------------------------------------------------------ run-stage

(def done-doc-suffix
  "Shared with the prompt builders (impl-dag.prompts/done-doc-suffix)."
  prompts/done-doc-suffix)

(defn- file-stem [path]
  (let [n (.getName (io/file path))
        i (.lastIndexOf n ".")]
    (if (pos? i) (subs n 0 i) n)))

(defn- with-suffix [path suffix]
  (let [f (io/file path)]
    (str (when-let [p (.getParent f)] (str p "/")) (file-stem path) suffix)))

(defn- next-attempt [json-path]
  (let [f (io/file json-path)
        dir (or (.getParentFile f) (io/file "."))
        pat (re-pattern (str "^" (java.util.regex.Pattern/quote (file-stem json-path))
                             "\\.attempt-(\\d+)\\."))]
    (inc (reduce max 0 (keep #(some-> (re-find pat (.getName ^java.io.File %)) second parse-long)
                             (.listFiles dir))))))

(defn- attempt-path [path n suffix]
  (with-suffix path (str ".attempt-" n suffix)))

(defn generation-usages
  "Per-generation usage: for each event of a payload, in order, its usage map
  (events without usage are skipped). [] when none."
  [payload]
  (let [events (if (sequential? payload) payload [payload])]
    (vec (remove empty? (map #(token-usage [%]) events)))))

(defn- read-usage [path]
  (try (token-usage (json/read-str (slurp path)))
       (catch Exception _ {})))

(defn- read-generations [path]
  (try (generation-usages (json/read-str (slurp path)))
       (catch Exception _ [])))

(defn- write-metrics! [path m]
  (spit path (str "{\n"
                  (str/join ",\n" (map (fn [[k v]] (str "  " (json/write-str (name k)) ": " (json/write-str v))) m))
                  "\n}\n")))

(defn- copy-if-exists! [from to]
  (when (.exists (io/file from)) (io/copy (io/file from) (io/file to))))

(defn- fail [kind reason message extra]
  (merge {:ok? false :failure-kind kind :failure-reason reason :message message} extra))

(def ^:private done-doc-template-markers
  #{"[Observation 1]" "[Defect 1]" "<profile>" "<out-dir>" "<profile>/<out-dir>"})

(defn- unresolved-done-doc-marker [text]
  (some (fn [[line-number line]]
          (let [line (-> line
                         str/trim
                         (str/replace-first #"^(?:[-*+]\s+|\d+\.\s+)" "")
                         (str/replace #"\s*(?::|—|-)\s*$" "")
                         (str/replace #"^\*\*(.*?)\*\*$" "$1"))]
            (when (contains? done-doc-template-markers line)
              {:line line-number :marker line})))
        (map-indexed (fn [index line] [(inc index) line]) (str/split-lines text))))

(defn run-stage*
  "Run one attempt; returns a data map and never throws for agent/stage
  failures.  Always writes the metrics files.  See ns docstring."
  ([agent prompt model json-path log-path done-path]
   (run-stage* agent prompt model json-path log-path done-path nil))
  ([agent prompt model json-path log-path done-path {:keys [resume result-path]}]
   (let [json-path (str json-path) log-path (str log-path) done-path (str done-path)
         done-file (io/file done-path)
         _ (io/make-parents json-path)
         _ (io/delete-file done-file true)
         _ (io/delete-file json-path true)
         ;; stale outputs of an earlier attempt must not survive this one
         _ (io/delete-file log-path true)
         _ (io/delete-file (or result-path (with-suffix json-path ".md")) true)
         attempt (next-attempt json-path)
         a-json (attempt-path json-path attempt ".json")
         a-log (attempt-path json-path attempt ".log")
         metrics-path (with-suffix json-path ".metrics.json")
         a-metrics (attempt-path json-path attempt ".metrics.json")
         started (System/nanoTime)
         state (atom {:exit nil})
         outcome (atom nil)]
     (try
       (let [raw (try (agent (str prompt (done-doc-suffix done-path)) model resume a-json a-log)
                      (catch InterruptedException t
                        (.interrupt (Thread/currentThread)) ; restore the flag for the caller
                        (swap! state assoc :error (or (ex-message t) (str t)))
                        ::interrupted)
                      (catch Throwable t (swap! state assoc :error (or (ex-message t) (str t))) ::threw))
             info (cond (#{::threw ::interrupted} raw) {} (map? raw) raw :else {:exit raw})
             exit (:exit info)]
         (swap! state assoc :exit exit)
         (when (contains? info :survivors)
           (swap! state assoc :survivors (:survivors info) :orphans-killed (:orphans-killed info)
                  :tree-unverified? (:tree-unverified? info)))
         (copy-if-exists! a-json json-path)
         (copy-if-exists! a-log log-path)
         (reset!
          outcome
          (cond
            (= raw ::interrupted)
            (fail :infrastructure :cancelled
                  (str "Qwen stage interrupted with model " model "; see " log-path) {})
            (= raw ::threw)
            (fail :infrastructure :agent-exception
                  (str "stage adapter failed for model " model ": " (:error @state)) {})
            (:spawn-failed? info)
            (do (swap! state assoc :error (:spawn-error info))
                (fail :infrastructure :spawn-failed
                      (str "stage adapter failed for model " model ": " (:spawn-error info)) {}))
            (:spawn-error info)
            (do (swap! state assoc :error (:spawn-error info))
                (fail :infrastructure :missing-binary
                      (str "stage adapter failed for model " model ": " (:spawn-error info)) {}))
            (:timed-out? info)
            (fail :infrastructure :timeout
                  (str "Qwen stage timed out with model " model "; see " log-path) {})
            (:cancelled? info)
            (fail :infrastructure :cancelled
                  (str "Qwen stage cancelled with model " model "; see " log-path) {})
            (= exit qwen-budget-exit-code)
            (fail :infrastructure :tool-interrupted
                  (str "Qwen stage interrupted by its own budget (exit " exit ") with model " model
                       "; see " log-path) {})
            (and exit (>= exit 128))
            (fail :infrastructure :signal
                  (str "Qwen stage killed by a signal (exit " exit ") with model " model
                       "; see " log-path) {})
            (and exit (not (zero? exit)))
            (fail :stage :nonzero-exit (str "Qwen stage failed with model " model "; see " log-path) {})
            (or (not (.isFile done-file)) (str/blank? (slurp done-file)))
            (fail :stage :missing-done-doc
                  (str "stage did not create required done-documentation " done-path) {})
            (unresolved-done-doc-marker (slurp done-file))
            (let [{:keys [line marker]} (unresolved-done-doc-marker (slurp done-file))]
              (fail :stage :unresolved-done-doc-template
                    (str "stage done-documentation contains unresolved template placeholder "
                         marker " at line " line ": " done-path) {}))
            (not (.isFile (io/file json-path)))
            (fail :infrastructure :missing-output
                  (str "Qwen produced no JSON output at " json-path) {})
            :else
            (try
              (let [result (last-json json-path)
                    session (or (errors/blank->nil (str (get result "session_id" ""))) "")]
                (spit (or result-path (with-suffix json-path ".md")) (str (or (get result "result") "")))
                {:ok? true :session-id session})
              (catch clojure.lang.ExceptionInfo e
                (if (stage-error? e)
                  (fail (:failure-kind (ex-data e)) (:failure-reason (ex-data e)) (ex-message e) {})
                  (throw e)))))))
       (finally
         (let [usage (read-usage json-path)
               usage (cost/read-usage (if (empty? usage) (read-usage a-json) usage))
               gens (let [g (read-generations json-path)]
                      (if (empty? g) (read-generations a-json) g))
               o @outcome
               ;; ordered pairs (a map past 8 keys loses insertion order)
               m (cond-> [["model" model]
                          ["stage" (file-stem json-path)]
                          ["duration_seconds" (/ (Math/round (* 1000.0 (/ (- (System/nanoTime) started) 1e9))) 1000.0)]
                          ["input_tokens" (get usage "input_tokens")]
                          ["output_tokens" (get usage "output_tokens")]
                          ["exit_code" (:exit @state)]]
                   ;; parts of input_tokens; absent when the agent did not say
                   (get usage "cached_tokens") (conj ["cached_tokens" (get usage "cached_tokens")])
                   (get usage "cache_write_tokens") (conj ["cache_write_tokens" (get usage "cache_write_tokens")])
                   ;; OBS-14: additive per-generation usage (metrics JSON only)
                   (seq gens) (conj ["generations" gens])
                   (:error @state) (conj ["error" (:error @state)])
                   true (conj ["attempt" attempt])
                   (not (:ok? o)) (conj ["failure_kind" (name (or (:failure-kind o) :infrastructure))]
                                        ["failure_reason" (name (or (:failure-reason o) :unexpected))])
                   ;; process-adapter evidence, only when the adapter reported it
                   (contains? @state :survivors) (conj ["survivors" (vec (:survivors @state))]
                                                       ["orphans_killed" (count (:orphans-killed @state))])
                       (:tree-unverified? @state) (conj ["process_tree_unverified" true]))]
           (write-metrics! a-metrics m)
           (write-metrics! metrics-path m))))
     (assoc @outcome :attempt attempt :exit-code (:exit @state)
            :json-path json-path :log-path log-path :metrics-path metrics-path
            :attempt-json-path a-json :attempt-log-path a-log))))

(defn run-stage
  "Oracle contract: returns the session id string or throws StageError (whose
  ex-data carries :failure-kind, :failure-reason, :attempt and the paths)."
  ([agent prompt model json-path log-path done-path]
   (run-stage agent prompt model json-path log-path done-path nil))
  ([agent prompt model json-path log-path done-path opts]
   (let [r (run-stage* agent prompt model json-path log-path done-path opts)]
     (if (:ok? r)
       (:session-id r)
       (throw (stage-error (:message r) (dissoc r :message)))))))
