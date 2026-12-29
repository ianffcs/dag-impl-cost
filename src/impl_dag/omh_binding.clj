(ns impl-dag.omh-binding
  "Create the read-only OMH HUD binding for one Hermes session and DAG run."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.hashing :as hashing]
            [impl-dag.paths :as paths]
            [impl-dag.projection :as projection]
            [observability.io :as io]))

(defn binding-path [omh-home session-id]
  (str (jio/file omh-home "runtime" "impl-dag-bindings"
                 (str (hashing/sha256-hex session-id) ".json"))))

(defn bind!
  [system out-dir session-id]
  (when (str/blank? (str session-id))
    (errors/throw-error "adaptive bind requires --session"))
  (let [env (:env system)
        snapshot (try
                   (projection/projection system out-dir)
                   (catch clojure.lang.ExceptionInfo exc
                     (errors/throw-error (str "cannot bind OMH projection: " (ex-message exc)))))
        {run-id "run_id" revision-id "revision_id"} snapshot
        cli (jio/file (paths/skill-root env) "bin" "impl-dag")
        _ (when-not (and (.isFile cli) (.canExecute cli))
            (errors/throw-error (str "OMH binding requires executable " cli)))
        omh-home (or (not-empty (get env "OMH_HOME"))
                     (str (jio/file (System/getProperty "user.home") ".omh")))
        target (binding-path omh-home session-id)
        cli-path (.getCanonicalPath cli)
        canonical-out-dir (.getCanonicalPath (jio/file out-dir))
        document {"schema_version" 1
                  "session_id" session-id
                  "run_id" run-id
                  "out_dir" canonical-out-dir
                  "cli_path" cli-path
                  "launcher" (or (not-empty (get env "IMPL_DAG_LAUNCHER")) "auto")
                  "control" {"schema_version" 1
                             "command" "adaptive control"
                             "request_schema" "impl_dag_runtime_control/v1"
                             "run_id" run-id
                             "revision_id" revision-id}}]
    (io/mkdirs! (:fs system) (.getParent (jio/file target)))
    (io/write-atomic! (:fs system) target (str (json/write-str document {:indent 2}) "\n"))
    (println (json/write-str {"status" "bound" "binding" target "run_id" run-id
                              "review_command" (str cli-path " adaptive review --out-dir " canonical-out-dir)}
                             {:indent 2}))
    0))

(defn command [system arg-map]
  (bind! system (get arg-map "--out-dir") (get arg-map "--session")))
