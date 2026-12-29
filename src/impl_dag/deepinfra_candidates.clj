(ns impl-dag.deepinfra-candidates
  "OBS-12: the `deepinfra-candidates` command handler.

  Mirrors the deepinfra-candidates subcommand in model_catalog.py: fetches
  live model ids from the router, filters to those that route to DeepInfra
  (pricing.json marks them with provider=deepinfra, or the id contains
  'deepinfra'), and prints the sorted candidates as JSON.

  Requires at least two distinct DeepInfra models (for execution and
  independent verification)."
  (:require [impl-dag.args :as cli-args]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.cost :as cost]
            [impl-dag.errors :as errors]
            [impl-dag.model-facts :as model-facts]
            [observability.io :as obs-io]))

;; ---------------------------------------------------------------------------
;; deepinfra-models
;; ---------------------------------------------------------------------------

(defn deepinfra-models
  "Sorted live IDs that route to DeepInfra: pricing.json marks them with
  `\"provider\": \"deepinfra\"`, or the ID itself contains `deepinfra`.
  Mirrors model_catalog.deepinfra_models.

  A8: an optional third argument `facts` (id -> impl-dag.model-facts fact)
  AUGMENTS that rule without replacing it.  A producer/pinned provider fact
  of `deepinfra` for the exact id makes it eligible (a `-di` suffix alone
  proves nothing); an explicit provider fact that names another provider, or
  conflicting provider evidence, fails closed and excludes the id even when
  its name contains `deepinfra`.  An unknown provider changes nothing."
  ([models pricing] (deepinfra-models models pricing nil))
  ([models pricing facts]
   (let [eligible (fn [model-id]
                    (let [entry (get pricing model-id)
                          marked (and (map? entry)
                                      (= (str/lower-case (str (get entry "provider" ""))) "deepinfra"))
                          fact (get facts model-id)
                          fact-provider (some-> (:provider fact) str/lower-case)
                          other-provider? (or (:provider-conflict fact)
                                              (and fact-provider (not= fact-provider "deepinfra")))]
                      (cond
                        other-provider? false
                        (= fact-provider "deepinfra") true
                        :else (or marked (str/includes? (str/lower-case model-id) "deepinfra")))))]
     (sort (set (filter eligible models))))))

;; ---------------------------------------------------------------------------
;; Command
;; ---------------------------------------------------------------------------

(defn run
  "Run the deepinfra-candidates command.  Returns an exit code."
  [system _args]
  (let [fetch (:fetch system)
        fetch-facts (:fetch-facts system)
        prices (cost/system-pricing-table system)
        ;; A8: with a facts port, one authorized listing supplies ids and the
        ;; provider facts that augment (never replace) the legacy rule.
        entries (when fetch-facts (fetch-facts))
        models (if entries (mapv #(get % "id") entries) (fetch))
        facts (when entries
                (model-facts/facts entries prices
                                   {:now (some-> (:clock system) obs-io/now)}))
        candidates (deepinfra-models models prices facts)]
    (when (< (count candidates) 2)
      (errors/throw-error
       "Need at least two distinct DeepInfra models for execution and independent verification"))
    (println (json/write-str {"candidates" candidates} {:indent 2}))
    0))

(def ^:private cli-spec
  "argparse-equivalent options for `deepinfra-candidates`."
  {})

(defn command
  "CLI handler entry point: [system args] -> exit code.  Rejects unknown,
  missing-required, and out-of-choice arguments with exit 2, as argparse does."
  [system args]
  (run system (cli-args/canonical "deepinfra-candidates" cli-spec args)))