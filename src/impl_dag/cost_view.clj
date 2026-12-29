(ns impl-dag.cost-view
  "Text lines for one avoided-cost projection row (impl-dag.avoided-projection) in the DAG TUI."
  (:require [clojure.string :as str]
            [impl-dag.avoided-cost :as avoided-cost]))

(def ^:private dash "—")

(defn- fmt [pattern x]
  (String/format java.util.Locale/ROOT pattern (object-array [(double x)])))

(defn- usd [x] (if (some? x) (str "$" (fmt "%.4f" x)) dash))

(defn- secs [ms] (if (some? ms) (str (fmt "%.1f" (/ ms 1000.0)) "s") dash))

(defn- or-dash [x] (if (some? x) (str x) dash))

(defn signed-usd
  "\"+$2.5000\" / \"-$1.0000\" / \"+$0.0000\"; nil -> \"—\"."
  [x]
  (cond (nil? x) dash
        (neg? x) (str "-$" (fmt "%.4f" (- x)))
        :else (str "+$" (fmt "%.4f" x))))

(defn- model-entry [{:keys [model spend-usd spend-upper-bound? done failed elapsed-ms]}]
  (str model " " (when (and spend-usd spend-upper-bound?) "≤ ") (usd spend-usd) " " done "✓/" failed "✗ " (secs elapsed-ms)))

(defn- matched-lines [matched]
  (if (nil? matched)
    ["Matched runs: none"]
    (mapv (fn [{:keys [fingerprint role by-model]}]
            (str "Matched " (subs (str fingerprint) 0 (min 8 (count (str fingerprint))))
                 " " role ": " (str/join "; " (map model-entry by-model))))
          matched)))

(defn cost-lines
  "Lines describing `row`; nil row -> [\"Cost: no projection\"]."
  [row]
  (if (nil? row)
    ["Cost: no projection"]
    (let [{:keys [idea node models runs attempts input-tokens output-tokens elapsed-ms
                  output-tokens-per-second repricing matched]} row
          {:keys [status actual-usd premium-usd avoided-usd coverage bounds]} repricing
          precision (avoided-cost/bounds-text bounds)]
      (into [(str "Cost: " idea " / " node)
             (str "Models: " (if (seq models) (str/join ", " models) dash)
                  " | runs " (or-dash runs) " | attempts " (or-dash attempts))
             (str "Tokens: in " (or-dash input-tokens) " out " (or-dash output-tokens)
                  " | elapsed " (secs elapsed-ms)
                  " | " (if (some? output-tokens-per-second) (fmt "%.2f" output-tokens-per-second) dash)
                  " tok/s")
             (str "Spend: " (usd actual-usd) " | premium " (usd premium-usd)
                  " | avoided " (signed-usd avoided-usd)
                  " (" (if status (name status) dash) " "
                  (or-dash (:priced coverage)) "/" (or-dash (:total coverage)) ")")]
            (cond->> (matched-lines matched)
              precision (cons (str "Precision: " precision)))))))
