(ns impl-dag.budget-sizing
  "Pure policy for sizing a feature run's directional revision budgets.

  The judgment model is an optional recommender. This namespace owns the frozen-brief
  request, strict response validation, deterministic fallback, and ceiling
  enforcement; persistence and invoking the recommender are caller effects."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.revisions :as revisions]))

(def default-forward-rounds 2)
(def default-backward-rounds 2)

(defn brief-id
  "Stable lowercase SHA-256 identity for the exact frozen brief string."
  [brief]
  (revisions/sha256-hex brief))

(defn- recommendation-value [recommendation key]
  (or (get recommendation key)
      (get recommendation (keyword (str/replace key "_" "-")))))

(defn- valid-count? [n]
  (and (integer? n) (not (instance? Boolean n)) (<= 0 n)))

(defn- valid-ceilings! [{:keys [forward-rounds backward-rounds forward-nodes]}]
  (doseq [[label n] [["forward-rounds" forward-rounds]
                     ["backward-rounds" backward-rounds]
                     ["forward-nodes" forward-nodes]]]
    (when-not (valid-count? n)
      (throw (ex-info (str "budget ceiling " label " must be a non-negative integer")
                      {:field label :value n}))))
  {:forward-rounds forward-rounds
   :backward-rounds backward-rounds
   :forward-nodes forward-nodes})

(defn recommendation-prompt
  "Prompt for a scope estimate. Counts are independent and must stay under
  operator ceilings. Returns strict JSON with the three named integer fields."
  [brief ceilings]
  (str "Estimate implementation scope from this frozen feature brief. Use its "
       "acceptance criteria and independent work areas; ignore verbosity and "
       "raw word count. Recommend separate non-negative integer counts for "
       "forward_rounds (initial decomposition and later splits), "
       "backward_rounds (failure/verifier feedback repair rounds), and "
       "forward_nodes (maximum active DAG nodes). Do not exceed these hard "
       "ceilings: forward_rounds=" (:forward-rounds ceilings)
       ", backward_rounds=" (:backward-rounds ceilings)
       ", forward_nodes=" (:forward-nodes ceilings)
       ". Return only one JSON object with exactly those three integer fields.\n\n"
       "Frozen brief:\n" brief))

(defn- normalize-recommendation [recommendation ceilings]
  (when (map? recommendation)
    (let [forward-rounds (recommendation-value recommendation "forward_rounds")
          backward-rounds (recommendation-value recommendation "backward_rounds")
          forward-nodes (recommendation-value recommendation "forward_nodes")]
      (when (and (valid-count? forward-rounds)
                 (valid-count? backward-rounds)
                 (valid-count? forward-nodes))
        {:forward-rounds (min forward-rounds (:forward-rounds ceilings))
         :backward-rounds (min backward-rounds (:backward-rounds ceilings))
         :forward-node-cap (min forward-nodes (:forward-nodes ceilings))}))))

(defn size-budgets
  "Size directional budgets from a frozen `brief` under operator ceilings.

  Options:
    :ceilings          required map with non-negative :forward-rounds,
                       :backward-rounds, and :forward-nodes
    :recommend         optional fn receiving {:brief :brief-id :ceilings
                       :prompt} plus :brief-version when given; returns a
                       map or JSON object string
    :brief-version     optional positive integer Brief version; binds the
                       sized budgets to that version of the brief

  Missing, throwing, malformed, or incomplete recommendations use defaults
  of two forward and two backward rounds, bounded by ceilings; the node cap
  defaults to the full operator ceiling. The returned brief-id binds saved
  limits to the exact input brief; :brief-version binds them to one Brief
  version of it, so a rephrased brief re-derives fresh budgets.

  Fallbacks are explicit, never silent: when a `:recommend` fn was provided
  but threw or returned an unusable document, the result carries
  `:fallback? true` and a `:fallback-reason` string, alongside the
  historical `:source` `\"default\"`, so callers can distinguish a real
  judgment-model judgment from a default. A nil `:recommend` (standalone planning)
  records no fallback keys; numeric behavior is unchanged in every path."
  [{:keys [brief ceilings recommend brief-version]}]
  (when-not (and (string? brief) (not (str/blank? brief)))
    (throw (ex-info "budget sizing requires a non-blank frozen brief" {})))
  (when (and (some? brief-version)
             (not (and (integer? brief-version) (pos? brief-version))))
    (throw (ex-info "budget sizing :brief-version must be a positive integer"
                    {:brief-version brief-version})))
  (let [ceilings (valid-ceilings! ceilings)
        id (brief-id brief)
        request (errors/assoc-some {:brief brief
                         :brief-id id
                         :ceilings {"forward_rounds" (:forward-rounds ceilings)
                                    "backward_rounds" (:backward-rounds ceilings)
                                    "forward_nodes" (:forward-nodes ceilings)}
                         :prompt (recommendation-prompt brief ceilings)}
                  :brief-version brief-version)
        recommend-result (when recommend
                           (try {:ok (recommend request)}
                                (catch Exception e
                                  {:error (str "recommendation failed: " (ex-message e))})))
        parsed (cond
                 (nil? recommend-result) nil
                 (:error recommend-result) nil
                 (string? (:ok recommend-result))
                 (try (json/read-str (:ok recommend-result))
                      (catch Exception _ ::invalid-json))
                 :else (:ok recommend-result))
        fail-reason (cond
                      (nil? recommend-result) nil
                      (:error recommend-result) (:error recommend-result)
                      (= ::invalid-json parsed) "the recommendation was not valid JSON"
                      (nil? parsed) "the recommendation returned no document"
                      (not (map? parsed)) "the recommendation was not a JSON object"
                      :else nil)
        sized (when (nil? fail-reason)
                (normalize-recommendation parsed ceilings))
        fallback-reason (or fail-reason
                            (when (and recommend-result (nil? sized))
                              (str "the recommendation lacked valid forward_rounds, "
                                   "backward_rounds, and forward_nodes counts")))
        selected (or sized
                     {:forward-rounds (min default-forward-rounds (:forward-rounds ceilings))
                      :backward-rounds (min default-backward-rounds (:backward-rounds ceilings))
                      :forward-node-cap (:forward-nodes ceilings)})]
    (cond-> (errors/assoc-some (assoc selected :brief-id id :source (if sized "judgment" "default"))
                :brief-version brief-version)
      fallback-reason (assoc :fallback? true :fallback-reason fallback-reason))))
