(ns impl-dag.output-lock
  "Serialize operations that read or replace a feature run's legacy documents.

  Both legacy `run` and ledger record use the same persistent lock identity,
  `<out-dir>/.ledger-record.lock`, independent of a selected ledger path."
  (:require [clojure.string :as str]
            [impl-dag.run-store :as run-store]
            [observability.io :as io]))

(defn path
  "Return the shared output lock path for `out-dir`."
  [system out-dir]
  (str (str/replace (io/canonical-path (:fs system) (str out-dir)) #"/+$" "")
       java.io.File/separator ".ledger-record.lock"))

(defn with-output-lock
  "Call `f` while holding the process-safe lock for the output directory."
  [system out-dir f]
  (run-store/ensure-run-dir! system out-dir)
  (let [fs (:fs system)
        lock-path (path system out-dir)
        handle (loop []
                 (if-let [handle (io/acquire-lock! fs lock-path)]
                   handle
                   (do (Thread/sleep 10) (recur))))]
    (try (f) (finally (io/release-lock! fs handle)))))
