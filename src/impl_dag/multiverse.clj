(ns impl-dag.multiverse
  "Pure topology, assessment, and path views for the DAG Multiverse."
  (:refer-clojure :exclude [descendants])
  (:require [clojure.math :as math]
            [clojure.string :as str]
            [impl-dag.judgment :as judgment]
            [impl-dag.ledger :as ledger]
            [impl-dag.node-status :as node-status]))

(def default-controls
  {"exploration" 1.0 "cost_weight" 0.60 "time_weight" 0.20 "energy_weight" 0.10})

(def default-path-limit 64)

(defn direction [node]
  (get node "direction" "forward"))

(defn direction-mark [node]
  (if (= "backward" (direction node)) "b" "f"))

(defn topology [dag]
  (let [nodes (get dag "nodes" [])
        by-id (into {} (map (juxt #(get % "id") identity)) nodes)
        ordered (loop [remaining (mapv #(get % "id") nodes) done #{} ordered []]
                  (if (empty? remaining)
                    ordered
                    (let [ready (filterv #(every? done (get-in by-id [% "deps"])) remaining)]
                      (recur (vec (remove (set ready) remaining)) (into done ready) (into ordered ready)))))
        children (reduce (fn [result node]
                           (reduce (fn [r dep] (update r dep (fnil conj []) (get node "id")))
                                   result (get node "deps" [])))
                         {} nodes)
        layers (vals (into (sorted-map) (group-by :depth
                                            (vals (reduce (fn [placed id]
                                                            (let [depth (inc (reduce max 0 (map (comp :depth placed) (get-in by-id [id "deps"]))))]
                                                              (assoc placed id {:id id :depth depth})))
                                                          {} ordered)))))]
    {:ordered ordered :by-id by-id :children children
     :layers (mapv (fn [members] {"index" (:depth (first members))
                                  "nodes" (mapv :id members)})
                   layers)}))

(defn descendants
  "Node ID followed by every transitive dependent in stable topological order."
  [topology node-id]
  (let [{:keys [ordered children]} topology
        below (loop [seen #{} frontier (vec (get children node-id))]
                (if-let [current (first frontier)]
                  (if (seen current)
                    (recur seen (subvec frontier 1))
                    (recur (conj seen current)
                           (into (subvec frontier 1) (get children current))))
                  seen))]
    (filterv #(or (= node-id %) (below %)) ordered)))

(defn signature [topology node-id]
  (apply str (map #(direction-mark ((:by-id topology) %))
                  (descendants topology node-id))))

(defn- finite-number? [value]
  (and (number? value) (not (instance? Boolean value))
       (Double/isFinite (double value))))

(defn- probability
  [value source sample-size basis]
  (if (finite-number? value)
    (let [p (double value)]
      (when (<= 0.0 p 1.0)
        (cond-> {"value" p "source" source
                 "confidence" (ledger/confidence (or sample-size 0))}
          sample-size (assoc "sample_size" sample-size)
          (and basis (not (str/blank? (str basis)))) (assoc "basis" (str basis)))))
    {"value" nil "source" "unavailable" "confidence" "low" "sample_size" 0}))

(defn- optional-probability [decision key]
  (let [raw (get-in decision ["assessment" key])
        value (if (map? raw) (get raw "value") raw)
        basis (when (map? raw) (get raw "basis"))]
    (probability value "heuristic" nil basis)))

(defn- historical-probability [model-stats model]
  (let [stat (get model-stats model)
        p (get stat "good_rate")
        n (get stat "bets")]
    (probability p "history" n "independently verified model bets")))

(defn- uncertainty [verified]
  (let [p (get verified "value") n (get verified "sample_size")]
    (if (and (finite-number? p) (integer? n) (pos? n))
      {"value" (math/sqrt (/ (* (double p) (- 1.0 (double p))) n))
       "source" "history" "sample_size" n
       "basis" "Bernoulli standard error from verified model bets"}
      {"value" nil "source" "unavailable" "sample_size" 0})))

(defn- cost-assessment [decision]
  (let [estimate (judgment/cost-estimate decision)
        usd (judgment/estimated-usd decision)]
    (if (finite-number? usd)
      {"status" "estimated" "usd" (double usd) "basis" (get estimate "basis")}
      {"status" (or (judgment/cost-status decision) "unavailable") "usd" nil
       "reason" (or (get estimate "reason") "no cost estimate supplied")})))

(defn- energy-assessment [decision]
  (let [estimate (get decision "energy_estimate")
        kwh (get estimate "kwh")]
    (if (and (finite-number? kwh) (not (neg? kwh))
             (not (str/blank? (str (get estimate "basis" "")))))
      {"status" "estimated" "kwh" (double kwh) "basis" (get estimate "basis")}
      {"status" "unavailable" "kwh" nil
       "reason" (or (get estimate "reason") "no based energy estimate supplied")})))

(defn local-tensor
  [_node decision model-stats]
  (let [model (judgment/exec-model decision)
        verified (historical-probability model-stats model)]
    {"P_s" (optional-probability decision "probability_success")
     "P_v" verified
     "c" (cost-assessment decision)
     "e" (energy-assessment decision)
     "t" {"cost" (get-in decision ["time_estimates" "cost"])
          "fast" (get-in decision ["time_estimates" "fast"])
          "status" (if (and (get-in decision ["time_estimates" "cost"])
                            (get-in decision ["time_estimates" "fast"]))
                     "estimated" "unavailable")}
     "sigma" (uncertainty verified)}))

(defn- sum-field [tensors path value-key unit-key]
  (let [values (keep #(get-in % (into path [value-key])) tensors)
        missing (- (count tensors) (count values))]
    (cond-> {"status" (cond (empty? values) "unavailable"
                            (pos? missing) "partial"
                            :else "estimated")
             (name unit-key) (when (seq values) (reduce + 0.0 (map double values)))
             "missing" missing}
      (= unit-key :usd) (assoc "currency" "USD"))))

(defn- modelled-probability [decision key]
  (let [field (if (= key "P_s") "subtree_probability_success" "subtree_probability_verified")
        raw (get-in decision ["assessment" field])]
    (probability (if (map? raw) (get raw "value") raw) "heuristic" nil
                 (when (map? raw) (get raw "basis")))))

(defn accumulated-tensor
  ([tensors directions] (accumulated-tensor tensors directions nil))
  ([tensors directions decision]
   (let [sigmas (keep #(get-in % ["sigma" "value"]) tensors)]
     {"P_s" (modelled-probability decision "P_s")
      "P_v" (modelled-probability decision "P_v")
     "c" (sum-field tensors ["c"] "usd" :usd)
     "e" (sum-field tensors ["e"] "kwh" :kwh)
     "t" {"cost" (when (every? #(finite-number? (get-in % ["t" "cost"])) tensors)
                   (reduce + 0 (map #(get-in % ["t" "cost"]) tensors)))
          "fast" (when (every? #(finite-number? (get-in % ["t" "fast"])) tensors)
                   (reduce + 0 (map #(get-in % ["t" "fast"]) tensors)))
          "status" (if (every? #(= "estimated" (get-in % ["t" "status"])) tensors)
                     "estimated" "partial")}
     "sigma" (if (= (count sigmas) (count tensors))
               {"value" (math/sqrt (reduce + 0.0 (map #(* % %) sigmas)))
                "source" "independence-heuristic"}
               {"value" nil "source" "unavailable"})
     "nodes" (count tensors)
      "forward" (count (filter #{"f"} directions))
      "backward" (count (filter #{"b"} directions))})))

(defn- node-path-counts [{:keys [ordered by-id children]}]
  (let [to-leaf (reduce (fn [counts id]
                          (assoc counts id (if-let [next (seq (get children id))]
                                             (reduce + 0 (map counts next))
                                             1)))
                        {} (reverse ordered))
        roots (filter #(empty? (get-in by-id [% "deps"])) ordered)]
    {:counts to-leaf :roots roots
     :total (reduce + 0 (map to-leaf roots))}))

(defn enumerate-paths
  ([topology] (enumerate-paths topology default-path-limit))
  ([topology limit]
   (let [{:keys [by-id children]} topology
         {:keys [roots total]} (node-path-counts topology)
         walk (fn walk [id prefix remaining]
                (let [path (conj prefix id)]
                  (if-let [next (seq (sort (get children id)))]
                    (reduce (fn [acc child]
                              (if (>= (count acc) remaining)
                                (reduced acc)
                                (let [budget (- remaining (count acc))]
                                  (into acc (walk child path budget)))))
                            [] next)
                    [path])))
         paths (reduce (fn [acc root]
                         (if (>= (count acc) limit)
                           (reduced acc)
                           (into acc (walk root [] (- limit (count acc))))))
                       [] (sort roots))]
     {"paths" (mapv (fn [path] {"nodes" path
                                "signature" (apply str (map #(direction-mark (by-id %)) path))})
                    paths)
      "shown" (count paths) "total" total "pruned" (- total (count paths))
      "limit" limit})))

(defn rank-paths [path-document local-by-id by-id controls]
  (let [controls (merge default-controls controls)
        paths (mapv (fn [path]
                      (let [ids (get path "nodes")
                            tensor (accumulated-tensor (map local-by-id ids)
                                                       (map #(direction-mark (by-id %)) ids))
                            modelled (get path "modelled_probability_success")
                            tensor (if modelled
                                     (assoc-in tensor ["P_s"]
                                               (probability (if (map? modelled) (get modelled "value") modelled)
                                                            "heuristic" nil (when (map? modelled) (get modelled "basis"))))
                                     tensor)]
                        (assoc path "tensor" tensor
                               :raw {:p (get-in tensor ["P_s" "value"])
                                     :c (get-in tensor ["c" "usd"])
                                     :t (get-in tensor ["t" "cost"])
                                     :e (get-in tensor ["e" "kwh"])})))
                    (get path-document "paths"))
        normalize-raw (fn [k]
                        (let [values (keep #(get (:raw %) k) paths)
                              low (when (seq values) (apply min values))
                              high (when (seq values) (apply max values))]
                          (fn [path]
                            (when-let [v (get (:raw path) k)]
                              (if (= low high) 0.0 (/ (- v low) (- high low)))))))
        nc (normalize-raw :c) nt (normalize-raw :t) ne (normalize-raw :e)
        ranked (map (fn [path]
                      (let [raw (:raw path) p (:p raw) c (nc path) t (nt path) e (ne path)
                            complete (every? some? [p c t e])
                            score (when complete
                                    (+ (* (get controls "cost_weight") c)
                                       (* (get controls "time_weight") t)
                                       (* (get controls "energy_weight") e)
                                       (* (get controls "exploration") (- (math/log (max p 1.0e-12))))))]
                        (-> path (dissoc :raw) (assoc "complete" complete "score" score))))
                    paths)
        ordered (sort-by (fn [{:strs [complete score signature]}] [(if complete 0 1)
                                     (if (some? score) score Double/POSITIVE_INFINITY)
                                     signature])
                         ranked)]
    (assoc path-document "paths" (mapv #(assoc %1 "rank" %2) ordered (range 1 (inc (count ordered))))
           "controls" controls)))

(defn- with-alternative-paths [path-document alternatives topology]
  (let [base (get path-document "paths")
        {:keys [counts]} (node-path-counts topology)
        from-root (reduce (fn [result id]
                            (let [deps (get-in (:by-id topology) [id "deps"])]
                              (assoc result id (if (seq deps) (reduce + 0 (map result deps)) 1))))
                          {} (:ordered topology))
        additions (vec (for [alternative alternatives
                             :let [parent (get alternative "parent")
                                   id (get alternative "id")]
                             path base
                             :when (some #{parent} (get path "nodes"))]
                         (let [ids (mapv #(if (= parent %) id %) (get path "nodes"))]
                           (cond-> (assoc path "nodes" ids "alternative_id" id)
                             (get alternative "probability_success")
                             (assoc "modelled_probability_success" (get alternative "probability_success"))))))
        additional-total (reduce + 0 (map (fn [alternative]
                                            (let [id (get alternative "parent")]
                                              (* (get from-root id 0) (get counts id 0))))
                                          alternatives))]
    (if (seq alternatives)
      (let [limit (get path-document "limit")
            shown (->> (concat base additions)
                       (take limit)
                       vec)
            total (+ (get path-document "total") additional-total)]
        (assoc path-document "paths" shown "shown" (count shown)
               "total" total "pruned" (- total (count shown))))
      path-document)))

(defn kalman-update
  "One scalar online update; nil when its Gaussian inputs are incomplete."
  [{:keys [estimate variance measurement measurement-variance process-variance]}]
  (when (every? finite-number? [estimate variance measurement measurement-variance process-variance])
    (when (every? #(not (neg? %)) [variance measurement-variance process-variance])
      (let [prior-variance (+ (double variance) (double process-variance))
            gain (/ prior-variance (+ prior-variance (double measurement-variance)))]
        {"estimate" (+ (double estimate) (* gain (- (double measurement) (double estimate))))
         "variance" (* (- 1.0 gain) prior-variance)
         "gain" gain "Q" process-variance "R" measurement-variance}))))

(defn node-statuses [manifest]
  (let [accepted (get manifest "accepted" {})
        latest (node-status/latest-attempts manifest)]
    (into {} (map (fn [[id attempt]]
                    [id (node-status/status-for accepted id attempt "unknown")])
                  latest))))

(defn view
  "Build the complete pure multiverse view from documents and historical stats."
  [dag routing {:keys [model-stats path-limit controls alternatives statuses node-measurements]}]
  (let [top (topology dag)
        nodes (get dag "nodes" [])
        decisions (get routing "decisions" {})
        local (into {} (for [node nodes :let [id (get node "id")]]
                         [id (assoc (local-tensor node (get decisions id {}) model-stats)
                                    "direction" (direction-mark node))]))
        records (mapv (fn [node]
                        (let [id (get node "id")
                              subtree (descendants top id)]
                          {"id" id "label" id "direction" (direction node)
                           "status" (get statuses id "planned")
                           "actual" (get node-measurements id)
                           "deps" (get node "deps" []) "writes" (get node "writes" [])
                           "route" (select-keys (get decisions id {}) ["needs_plan" "plan_model" "exec_model"])
                           "tensor" (get local id)
                           "signature" (signature top id)
                           "subtree_nodes" (count subtree)
                           "accumulated" (accumulated-tensor (map local subtree)
                                                             (map #(direction-mark ((:by-id top) %)) subtree)
                                                             (get decisions id))}))
                      nodes)
        by-id (into {} (map (fn [record] [(get record "id") record])) records)
        contributions (into {} (for [[id _] by-id]
                                 [id (mapv (fn [child]
                                             (select-keys (get by-id child)
                                                          ["id" "signature" "subtree_nodes" "accumulated"]))
                                           (get (:children top) id))]))
        records (mapv #(assoc % "contributions" (get contributions (get % "id"))) records)
        local-by-id (into {} (map (juxt #(get % "id") #(get % "tensor"))) records)
        alternative-nodes (into {} (map (fn [alternative] [(get alternative "id") (get alternative "node")])) alternatives)
        alternative-local (into {} (map (fn [alternative]
                                          (let [id (get alternative "id")]
                                            [id (assoc (local-tensor (get alternative-nodes id)
                                                                    (get alternative "decision" {}) model-stats)
                                                       "direction" (direction-mark (get alternative-nodes id)))]))
                                        alternatives))
        path-doc (enumerate-paths top (or path-limit default-path-limit))
        path-doc (with-alternative-paths path-doc alternatives top)
        path-doc (rank-paths path-doc (merge local-by-id alternative-local)
                             (merge (:by-id top) alternative-nodes) controls)]
    {"layers" (:layers top) "nodes" records "paths" path-doc
     "summary" {"nodes" (count nodes)
                "edges" (reduce + 0 (map #(count (get % "deps" [])) nodes))
                "forward" (count (filter #(= "forward" (direction %)) nodes))
                "backward" (count (filter #(= "backward" (direction %)) nodes))
                "paths" (get path-doc "total") "paths_shown" (get path-doc "shown")
                "paths_pruned" (get path-doc "pruned")}}))
