(ns impl-dag.run-history
  "Model performance assembled from explicitly supplied historical sources."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [impl-dag.ledger :as ledger]))

(defn ledger-adapter
  "Build a ledger source from filesystem, path, and optional project filter."
  [fs path]
  {:read (fn [project]
           (let [entries (ledger/read-entries fs path)
                 entries (if project (filterv #(= project (get % "project")) entries) entries)]
             (get (ledger/summarize entries) "models")))})

(defn ledger-entries-adapter
  "Build a ledger source from an already-read entries vector."
  [entries]
  {:read (fn [project]
           (let [selected (if project (filterv #(= project (get % "project")) entries) entries)]
             (get (ledger/summarize selected) "models")))})

(defn router-log-adapter
  "Build a streaming Small Router JSONL source. Missing files yield no stats."
  [path]
  {:read
   (fn [project]
     (try
       (with-open [reader (io/reader path)]
         (let [{:keys [rows invalid]}
               (reduce
                (fn [{:keys [rows] :as acc} line]
                  (let [row (try (json/read-str line)
                                 (catch Exception _ ::invalid))]
                    (if (= ::invalid row)
                      (update acc :invalid inc)
                      (if (and (= "chat_completion" (get row "msg"))
                               (or (nil? project) (= project (get row "project"))))
                        (let [model (or (get row "model") (get-in row ["attempt" "model"]))
                              status (or (get row "status") (get-in row ["attempt" "status"]))
                              latency (or (get row "latency_ms") (get-in row ["attempt" "latency_ms"]))]
                          (if model
                            (assoc acc :rows (update rows model (fnil conj [])
                                                    {:failed? (and (number? status) (>= status 400))
                                                     :latency (when (number? latency) latency)}))
                            acc))
                        acc))))
                {:rows {} :invalid 0} (line-seq reader))
               stats (reduce-kv
            (fn [out model xs]
              (let [latencies (sort (keep :latency xs))
                    n (count latencies)
                    median (when (pos? n)
                             (if (odd? n)
                               (nth latencies (quot n 2))
                               (/ (+ (nth latencies (dec (quot n 2)))
                                     (nth latencies (quot n 2))) 2.0)))]
                (assoc out model
                       {"router_requests" (count xs)
                        "router_failure_rate" (/ (double (count (filter :failed? xs))) (count xs))
                        "router_median_latency_ms" median})))
            {} rows)]
           (with-meta stats {::invalid-json-lines invalid})))
       (catch java.io.FileNotFoundException _ {})))})

(defn model-stats
  "Return ledger model stats enriched by independent router-log fields."
  [sources opts]
  (let [[stats invalid]
        (reduce (fn [[acc invalid] source]
                  (let [source-stats ((:read source) (get opts "project"))]
                    [(reduce-kv (fn [out model values]
                                  (update out model #(merge (or % {}) values))) acc source-stats)
                     (+ invalid (or (::invalid-json-lines (meta source-stats)) 0))]))
                [{} 0] sources)]
    (with-meta stats {::invalid-json-lines invalid})))

(defn command [system args]
  (let [args (if (= "model-stats" (first args)) (rest args) args)
        opts (loop [xs args out {}]
               (if (empty? xs) out
                 (let [[k v & more] xs]
                   (when-not (and v (contains? #{"--ledger" "--router-log" "--project"} k))
                     (throw (ex-info "run-history model-stats expects --ledger, --router-log, or --project values" {})))
                   (recur more (assoc out k v)))))
        sources (cond-> []
                  (get opts "--ledger") (conj (ledger-adapter (:fs system) (get opts "--ledger")))
                  (get opts "--router-log") (conj (router-log-adapter (get opts "--router-log"))))]
    (println (json/write-str (model-stats sources (cond-> {} (get opts "--project") (assoc "project" (get opts "--project"))))))
    0))
