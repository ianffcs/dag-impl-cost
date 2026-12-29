(ns impl-dag.scripted-agent
  "Port of tests/fakes.py ScriptedAgent.  An agent is (fn [prompt model resume
  json-path log-path]) -> exit code; `scripted-agent` returns {:agent f :calls
  atom-of-vector-of-Call}.  Parses stage/node/paths out of the prompt markers
  exactly like the Python fake."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.prompts :as prompts]
            [impl-dag.revisions :as revisions]))

(def default-step
  {:exit-code 0 :result "ok" :session-id nil :input-tokens 10 :output-tokens 5
   :write-json true :done "done\n" :plan "plan\n" :implemented true
   :evidence "verified"
   :checks [{"kind" "positive" "command" "make test" "exit_code" 0 "observed" "all green"}
            {"kind" "negative" "command" "make test BAD=1" "exit_code" 1 "observed" "red as expected"}]
   :write-verdict true :feature-doc true :writes {}})

(defn- after [prompt marker]
  (second (re-find (re-pattern (str (java.util.regex.Pattern/quote marker) "\n(.+)")) prompt)))

(defn- stem [path]
  ;; The Clojure stage runner hands agents attempt-numbered paths
  ;; (<stage>.attempt-N.json); the stage is the stem without the attempt.
  (let [n (.getName (io/file path))]
    (str/replace (subs n 0 (str/last-index-of n ".")) #"\.attempt-\d+$" "")))

(defn parse-call
  [prompt model resume json-path log-path number]
  (let [jf (io/file json-path)]
    {:prompt prompt :model model :resume resume :json-path (str json-path) :log-path (str log-path)
     :number number
     :stage (stem json-path)
     :node (.getName (.getParentFile jf))
     :done-path (after prompt prompts/DONE_DOC_MARKER)
     :plan-path (after prompt prompts/PLAN_PATH_MARKER)
     :verdict-path (after prompt prompts/VERDICT_PATH_MARKER)
     :feature-doc (after prompt prompts/FEATURE_DOC_MARKER)
     :feature-id (second (re-find (re-pattern (str "(?m)^" (java.util.regex.Pattern/quote prompts/FEATURE_ID_MARKER) " (.+)$")) prompt))}))

(defn- w! [path text] (io/make-parents path) (spit path text))

(defn scripted-agent
  "`script` maps [node stage] or stage -> step map or (fn [call]) -> step map."
  ([] (scripted-agent {} nil))
  ([script] (scripted-agent script nil))
  ([script default]
   (let [calls (atom [])
         default (merge default-step default)
         agent (fn [prompt model resume json-path log-path]
                 (let [call (-> (swap! calls (fn [cs] (conj cs {:placeholder true})))
                                count
                                ((fn [n] (parse-call prompt model resume json-path log-path n))))
                       _ (swap! calls (fn [cs] (assoc cs (dec (:number call)) call)))
                       step (get script [(:node call) (:stage call)] (get script (:stage call) default))
                       step (merge default (if (fn? step) (step call) step))]
                   (w! log-path "")
                   (when (:write-json step)
                     (let [payload (cond-> {"type" "result" "result" (:result step)
                                            "session_id" (or (:session-id step) (str "sess-" (:number call)))}
                                     (some? (:input-tokens step))
                                     (assoc "usage" {"input_tokens" (:input-tokens step)
                                                     "output_tokens" (:output-tokens step)}))]
                       (w! json-path (json/write-str [{"type" "system"} payload]))))
                   (when (and (some? (:done step)) (:done-path call))
                     (w! (:done-path call) (:done step)))
                   (when (and (some? (:plan step)) (:plan-path call))
                     (w! (:plan-path call) (:plan step)))
                   (when (= "verification" (:stage call))
                     (when (and (:write-verdict step) (:verdict-path call))
                       (w! (:verdict-path call)
                           (json/write-str
                            (cond-> {"implemented" (:implemented step) "evidence" (:evidence step)
                                     "issues" (if (:implemented step) [] ["not implemented"])}
                              ;; :checks :omit leaves the key out; any other value overrides
                              (not= :omit (:checks step)) (assoc "checks" (:checks step))))))
                     (when (and (not (false? (:feature-doc step))) (:feature-doc call))
                       (w! (:feature-doc call)
                           (if (string? (:feature-doc step)) (:feature-doc step) (str (:feature-id call) "\n")))))
                   ;; Node stages honour the node contract: create each declared
                   ;; write (relative to the out dir) and the structured verdict.
                   (when (and (not= "verification" (:stage call)) (not (false? (:node-contract step))))
                     (when-let [ws (second (re-find #"(?m)^ALLOWED WRITES: (\[.*\])$" prompt))]
                       (let [out-dir (.getParentFile (.getParentFile (io/file json-path)))]
                         (doseq [wr (sort-by (comp - count) (json/read-str ws))]
                           (let [f (io/file wr)
                                 f (if (.isAbsolute f) f (io/file out-dir wr))]
                             (when-not (.exists f) (when-let [par (.getParentFile f)] (when (.isFile par) (.delete par))) (io/make-parents f) (w! (str f) "w\n"))))))
                     (when (:verdict-path call)
                       (w! (:verdict-path call)
                           (json/write-str {"checks" [{"what" "node check" "observed" "ok" "passed" true}]
                                            "changed_files" [] "remaining_issues" []}))))
                   (doseq [[p t] (:writes step)] (w! p t))
                   (:exit-code step)))]
     {:agent agent :calls calls})))

;; ------------------------------------------------------------ fixtures

(def default-models ["pm" "em" "em1" "em2" "vm"])

(defn- decision [& {:as over}]
  (merge {"needs_plan" false "exec_model" "em"
          "time_estimates" {"cost" 5 "fast" 5}
          "cost_estimate" {"status" "unavailable" "usd" nil "reason" "test"}}
         over))

(def oracle-decisions
  {"a" (decision "needs_plan" true "plan_model" "pm" "exec_model" "em1")
   "b" (decision "exec_model" "em2")})

(defn node [id & {:keys [deps writes] :or {deps []}}]
  {"id" id "brief" (str "brief " id) "deps" deps "writes" (or writes [id])})

(defn approve!
  "Write an accepted dag-review.json bound to the dag.json and routing.json now
  under `dir`.  Call it again after a test edits either file.  Returns dir."
  [dir]
  (let [doc #(json/read-str (slurp (str dir "/" %)))]
    (w! (str dir "/dag-review.json")
        (json/write-str {"decision" "accept"
                         "digest" (revisions/digest (doc "dag.json") (doc "routing.json"))}))
    dir))

(defn build-out-dir!
  "Write feature.json, dag.json, dag-review.json, routing.json under `dir`
  (the layout of tests/test_stage_runner.py build_out_dir).  Returns dir."
  [dir & {:keys [nodes decisions mode verifier review? task]
          :or {nodes [(node "a" :writes ["x"]) (node "b" :deps ["a"] :writes ["y"])]
               decisions oracle-decisions mode "serial" verifier "vm" review? true task "T"}}]
  (let [p #(str dir "/" %)]
    (w! (p "feature.json") (json/write-str {"id" "feat-20261211-fixture-abcd1234" "done_documentation" (p "feat-20261211-fixture-abcd1234-done.md")}))
    (w! (p "dag.json") (json/write-str {"task" task "nodes" nodes}))
    (w! (p "routing.json")
        (json/write-str {"dispatch_mode" mode "dispatch_decision" "test"
                         "verification_model" verifier "decisions" decisions}))
    (when review? (approve! dir))
    dir))

(defn in-worktree
  "`system` whose worktree is the out dir named in `argv`: that is where the
  scripted agent creates relative writes."
  [system argv]
  (merge {:worktree (second (drop-while #(not= % "--out-dir") argv))} system))

(defonce ^:private made-dirs (atom []))

(def ^:private cleanup-hook
  (delay
    (.addShutdownHook
     (Runtime/getRuntime)
     (Thread. ^Runnable
      (fn []
        (doseq [d @made-dirs
                ^java.io.File f (reverse (file-seq (io/file d)))]
          (.delete f)))))))

(defn temp-dir
  "Fresh temp dir; deleted by a JVM shutdown hook."
  []
  @cleanup-hook
  (let [d (str (java.nio.file.Files/createTempDirectory "obs14" (make-array java.nio.file.attribute.FileAttribute 0)))]
    (swap! made-dirs conj d)
    d))

(defn call-summary
  "[node stage model] per recorded call, in call order."
  [calls]
  (mapv (juxt :node :stage :model) @calls))
