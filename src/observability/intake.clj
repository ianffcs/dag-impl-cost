(ns observability.intake
  "Keep the local outbox replayable in CLI-only installations."
  (:require [clojure.string :as str]))

(defn after-run-local-intake! [system out-dir]
  (when-not (str/blank? (get-in system [:env "OBS_JDBC_URL"]))
    (try
      ((requiring-resolve 'observability.local-consumer/after-run-local-intake!) system out-dir)
      (catch Exception _
        (binding [*out* *err*]
          (println "Local intake unavailable. Replay the outbox with :observability enabled."))))))

(defn run-intake!
  "The after-run intake of `system`: its injected `:local-intake`, a fn of
  [system out-dir], else `after-run-local-intake!`."
  [system out-dir]
  ((or (:local-intake system) after-run-local-intake!) system out-dir))
