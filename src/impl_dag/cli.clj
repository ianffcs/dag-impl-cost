(ns impl-dag.cli
  "Dispatch impl-dag commands through lazily resolved, system-first handlers."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.contract-versions :as versions]
            [impl-dag.errors :as errors]
            [impl-dag.system :as system])
  (:gen-class))

(def commands
  "Command name -> fully-qualified handler symbol.  Every handler is a fn of
  [system args] returning an exit code."
  {"config" 'impl-dag.config/command
   "judgment-command" 'impl-dag.judgment-command/command
   "catalog" 'impl-dag.catalog/command
   "deepinfra-candidates" 'impl-dag.deepinfra-candidates/command
   "validate" 'impl-dag.validate/command
   "render" 'impl-dag.render/command
   "predict" 'impl-dag.predict/command
   "ledger" 'impl-dag.ledger/command
   "run-history" 'impl-dag.run-history/command
   "balanced-routing" 'impl-dag.balanced-routing/command
   "iteration-cost" 'impl-dag.iteration-cost/command
   "kimi-cost" 'impl-dag.iteration-cost/kimi-command
   "cost-org" 'impl-dag.cost-org/command
   "plan" 'impl-dag.plan/command
   "run" 'impl-dag.run/command
   "adaptive" 'impl-dag.adaptive-cli/command
   "install" 'impl-dag.installer/command
   "preflight" 'impl-dag.preflight/command
   "grill" 'impl-dag.grilling/command
   "decision-eval" 'impl-dag.decision-eval/command
   "single-task" 'impl-dag.single-task/command
   "audit-checkpoint" 'impl-dag.audit-copy/checkpoint-command
   "audit-verify" 'impl-dag.audit-copy/verify-command
   "state-tracking" 'impl-dag.state-tracking/command})

(def usage
  (str "usage: impl-dag "
       "{" (str/join "," (sort (keys commands))) "} ...\n"
       "\n"
       "Judgment-routed Qwen implementation DAG runner (Clojure port)\n"))

(defn- write! [^java.io.Writer writer ^String message]
  (.write writer message)
  (.flush writer))

(defn- print-usage!
  ([] (print-usage! *err*))
  ([writer] (write! writer usage)))

(defn resolve-handler
  "Resolve a command symbol lazily.  Throws a FeatureRunError when the
  namespace or var does not exist yet."
  [sym]
  (try
    (requiring-resolve sym)
    (catch Exception exc
      (throw (errors/feature-run-error
              (str "command not implemented: " sym " (" (ex-message exc) ")"))))))

(defn parse-args
  "Parse argv (a seq of strings) into {:command <name> :args <rest>}, {:help
  true} for --help/-h, or {:missing true} when no command was given."
  [argv]
  (let [argv (vec argv)]
    (cond
      (contains? #{"-h" "--help"} (first argv))
      {:help true}

      (empty? argv)
      {:missing true}

      (not (contains? commands (first argv)))
      {:unknown (first argv)}

      :else
      {:command (first argv) :args (subvec argv 1)})))

(defn- record-work-id!
  "Tie a run to the caller's work item: with IMPL_DAG_WORK_ID set, `single-task`
  and `adaptive run` write it to <out-dir>/work-id.json."
  [env command args]
  (let [work-id (get env "IMPL_DAG_WORK_ID")
        out-dir (second (drop-while #(not= "--out-dir" %) args))]
    (when (and (not (str/blank? work-id))
               out-dir
               (or (= "single-task" command)
                   (and (= "adaptive" command) (= "run" (first args)))))
      (let [file (io/file out-dir "work-id.json")]
        (io/make-parents file)
        (spit file (json/write-str {"schema_version" "impl_dag_work_id/v1"
                                    "work_id" work-id}))))))

(defn dispatch
  "Dispatch a parsed invocation against `system`.  Returns an exit code."
  [system {:keys [command args]}]
  (let [sym (get commands command)
        handler (resolve-handler sym)]
    (record-work-id! (:env system) command args)
    (binding [versions/*write-v1* (= "1" (get-in system [:env "IMPL_DAG_WRITE_V1"]))]
      (handler system (vec (or args []))))))

(defn main
  "Parse argv, dispatch, catch the errors base type, print `ERROR: ...` to
  stderr and return 2.  Returns 0 on success, 0 for --help."
  ([argv] (main argv nil))
  ([argv system]
   (let [parsed (parse-args argv)]
     (try
       (cond
         (:help parsed)
         (do (print-usage! *out*) 0)

         (:missing parsed)
         (do (print-usage!)
             (write! *err* "impl-dag: error: the following arguments are required: command\n")
             2)

         (:unknown parsed)
         (do (print-usage!)
             (write! *err* (str "impl-dag: error: unknown command: " (:unknown parsed) "\n"))
             2)

         :else
         (if system
           ;; Caller-owned system: main never closes it.
           (dispatch system parsed)
           (with-open [sys (system/config->system
                            {:env (into {} (System/getenv)) :load-env? true})]
             (dispatch sys parsed))))
       (catch clojure.lang.ExceptionInfo exc
         (if (errors/feature-run-error? exc)
           (do (write! *err* (str (errors/format-error exc) "\n")) 2)
           (throw exc)))))))

(defn -main
  [& args]
  (if (< (.feature (Runtime/version)) 22)
    (do (write! *err* "impl-dag requires Java 22 or newer.\n")
        (System/exit 2))
    (System/exit (main (vec args)))))
