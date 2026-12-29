(ns impl-dag.org-cost
  "Idempotent write of avoided-cost projection rows into todo.org text.
  Owns the \"* Avoided cost\" section: one \"** COST idea/node\" heading per row
  with a #+BEGIN_COST..#+END_COST block. Only the block is rewritten; human notes
  under a heading and every line outside the section are left untouched."
  (:require [clojure.string :as str]
            [impl-dag.avoided-cost :as avoided-cost]))

(def section-heading "* Avoided cost")

(def ^:private dash "—")

(defn- fmt [pattern x]
  (String/format java.util.Locale/ROOT pattern (object-array [(double x)])))

(defn- num-or-dash [digits x]
  (cond (nil? x) dash
        digits (fmt (str "%." digits "f") x)
        :else (str x)))

(defn- signed [x]
  (cond (nil? x) dash
        (neg? x) (str "-" (fmt "%.4f" (- x)))
        :else (str "+" (fmt "%.4f" x))))

(defn- heading [{:keys [idea node]}] (str "** COST " idea "/" node))

(defn cost-block
  "The #+BEGIN_COST..#+END_COST lines for one projection row; nil for a line that
  does not apply."
  [{:keys [models runs attempts input-tokens output-tokens elapsed-ms
           output-tokens-per-second repricing matched]}]
  (let [{:keys [status actual-usd premium-usd avoided-usd coverage bounds]} repricing
        precision (avoided-cost/bounds-text bounds)]
    ["#+BEGIN_COST"
     (str "models: " (if (seq models) (str/join ", " models) dash))
     (str "runs: " (num-or-dash nil runs))
     (str "attempts: " (num-or-dash nil attempts))
     (str "input_tokens: " (num-or-dash nil input-tokens))
     (str "output_tokens: " (num-or-dash nil output-tokens))
     (str "elapsed_ms: " (num-or-dash nil elapsed-ms))
     (str "tokens_per_second: " (num-or-dash 2 output-tokens-per-second))
     (str "spend_usd: " (num-or-dash 4 actual-usd))
     (str "premium_usd: " (num-or-dash 4 premium-usd))
     (str "avoided_usd: " (signed avoided-usd))
     (str "coverage: " (num-or-dash nil (:priced coverage)) "/" (num-or-dash nil (:total coverage))
          " " (if status (name status) dash))
     (when precision (str "precision: " precision))
     (str "matched: " (if (seq matched) (count matched) "none"))
     "#+END_COST"]))

(defn- index-where [pred lines from to]
  (first (filter #(pred (nth lines %)) (range from to))))

(defn- top-level? [line] (str/starts-with? line "* "))

(defn- splice [lines from to new-lines]
  (vec (concat (subvec lines 0 from) new-lines (subvec lines to))))

(defn- ensure-section [lines]
  (if (some #(= section-heading %) lines) lines (conj lines section-heading)))

(defn- upsert-row [lines row]
  (let [s (.indexOf ^java.util.List lines section-heading)
        e (or (index-where top-level? lines (inc s) (count lines)) (count lines))
        h (index-where #(= (heading row) %) lines (inc s) e)
        block (remove nil? (cost-block row))]
    (if (nil? h)
      (splice lines e e (cons (heading row) block))
      (let [subtree-end (or (index-where #(or (top-level? %) (str/starts-with? % "** "))
                                         lines (inc h) e)
                            e)
            b (index-where #(= "#+BEGIN_COST" %) lines (inc h) subtree-end)
            end (when b (index-where #(= "#+END_COST" %) lines b subtree-end))]
        (if (and b end)
          (splice lines b (inc end) block)
          (splice lines (inc h) (inc h) block))))))

(defn upsert-cost
  "Write `rows` (impl-dag.avoided-projection rows, in order) into `org-text`."
  [org-text rows]
  (let [lines (if (str/blank? org-text) [] (vec (str/split-lines org-text)))
        out (reduce upsert-row (ensure-section lines) rows)]
    (str (str/join "\n" out) "\n")))
