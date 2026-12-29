(ns impl-dag.predict
  "OBS-12: the `predict` command handler.

  Mirrors bet_ledger.predict_feature and the predict subcommand in
  bet_ledger.main(): reads a classification JSON, loads the ledger,
  runs predict-from-entries, optionally writes the prediction to the
  out-dir, and prints the result as JSON."
  (:require [impl-dag.args :as cli-args]
            [impl-dag.judgment :as judgment]
            [clojure.data.json :as json]
            [impl-dag.errors :as errors]
            [impl-dag.feature :as feature]
            [impl-dag.ledger :as ledger]
            [impl-dag.run-store :as run-store]
            [observability.io :as io]))

(defn run
  "Run the predict command.  `args` is the argv after the command name.
  Returns an exit code."
  [system args]
  (let [classification-path (second (drop-while #(not= % "--classification") args))
        profile (second (drop-while #(not= % "--profile") args))
        out-dir (second (drop-while #(not= % "--out-dir") args))
        ledger-arg (second (drop-while #(not= % "--ledger") args))]
    (when (or (nil? classification-path) (nil? profile))
      (errors/throw-error "predict requires --classification and --profile"))
    (let [fs (:fs system)
          env (:env system)
          classification-text (io/read-file fs classification-path)]
      (when (nil? classification-text)
        (errors/throw-error (str "invalid or missing JSON " classification-path ": file not found")))
      (let [classification (try
                             (json/read-str classification-text)
                             (catch Exception exc
                               (errors/throw-error
                                (str "invalid or missing JSON " classification-path ": " (ex-message exc)))))
            _ (ledger/validate-classification classification false)
            ledger-path (or ledger-arg (ledger/ledger-path env))
            entries (ledger/read-entries fs ledger-path)
            prediction (ledger/predict-from-entries entries classification profile
                                                       (io/now (:clock system)))]
        (when out-dir
          (let [out-path (feature/prediction-path out-dir)]
            (run-store/ensure-run-dir! system out-dir)
            (io/write-atomic! fs out-path (str (json/write-str prediction {:indent 2}) "\n"))))
        (println (json/write-str prediction {:indent 2})))
      0)))

(def ^:private cli-spec
  "argparse-equivalent options for `predict`."
  {"--ledger" {} "--classification" {:required true} "--profile" {:required true :choices judgment/profiles} "--out-dir" {}})

(defn command
  "CLI handler entry point: [system args] -> exit code.  Rejects unknown,
  missing-required, and out-of-choice arguments with exit 2, as argparse does."
  [system args]
  (run system (cli-args/canonical "predict" cli-spec args)))