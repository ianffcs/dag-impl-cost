(ns impl-dag.draft-cost
  "Candidate 4: one pure cost objective for the loop.

  `draft-cost` reads a DRAFT DAG document and Routing document (or a judgment
  Routing record) and answers \"what would this cost?\" before any dispatch:
  a pure figure map, no IO.  Node figures come from each Node decision's
  cost_estimate, read through the judgment accessors; the time_estimates.cost
  buckets feed :serial-minutes.

  Status words follow the cost-accounting vocabulary (impl-dag.cost):
  :measured when every node estimate is measured, :estimated when at least
  one is estimated and none is unavailable, :partial when some price is
  known and some is not, :unavailable otherwise.  A node estimate is
  :measured when it records a bare numeric price (the report-fixture shape
  {\"usd\" n}) or declares itself measured, :estimated when it declares
  status estimated with a numeric usd, and :unavailable when its price is
  missing, non-numeric, or negative, or when the estimate declares anything
  else (unavailable, pending, ...).  Unknown prices are never free, never
  zero, never invented: :total-usd is nil whenever the figure is
  :unavailable."
  (:require [impl-dag.cost :as cost]
            [impl-dag.judgment :as judgment]))

(defn- finite-number?
  [x]
  (and (number? x) (not (instance? Boolean x)) (Double/isFinite (double x))))

(defn- known-usd
  "The decision's cost_estimate.usd as a double when it is a usable price,
  else nil."
  [decision]
  (let [usd (judgment/estimated-usd decision)]
    (when (and (finite-number? usd) (not (neg? (double usd))))
      (double usd))))

(defn- node-figure
  "One node's honest price figure.  A numeric usd behind a measured|estimated
  declaration (or behind no declaration at all, the bare report-fixture
  shape) is a known price; a declared non-firm status (unavailable, pending)
  or no usable number means the price is not known."
  [node-id decision]
  (let [declared (judgment/cost-status decision)
        usd (known-usd decision)]
    (cond
      (or (nil? usd) (contains? #{"unavailable" "pending"} declared))
      {:node-id node-id :usd nil :status :unavailable}

      (= "estimated" declared)
      {:node-id node-id :usd usd :status :estimated}

      :else
      {:node-id node-id :usd usd :status :measured})))

(defn- overall-status
  "The figure status from the per-node statuses: measured when every node
  estimate is measured (vacuously true for an empty DAG), estimated when at
  least one is estimated and none is unavailable, partial when some price is
  known and some is not, unavailable when no price is known."
  [figures]
  (let [statuses (map :status figures)]
    (cond
      (every? #(= :measured %) statuses) :measured
      (and (some #(= :estimated %) statuses)
           (not-any? #(= :unavailable %) statuses)) :estimated
      (some #(contains? #{:measured :estimated} %) statuses) :partial
      :else :unavailable)))

(defn- routing-raw
  "The raw routing document behind either a judgment Routing record or a plain
  document map.  Draft routing documents are string-keyed, so a keyword
  :raw key can only come from the Clojure-side record."
  [routing]
  (if (and (map? routing) (contains? routing :raw))
    (:raw routing)
    routing))

(defn draft-cost
  "The pre-dispatch cost objective for a DRAFT DAG + Routing.

  `dag` is a DAG document ({\"nodes\" [{\"id\" ..} ..]}); `routing` is a
  routing document or a judgment Routing record.  Returns the figure map
  {:status :total-usd :per-node :serial-minutes :basis}.  :per-node keeps
  DAG node order; a node without a decision answers :unavailable.  :total-usd
  is nil when :unavailable — never zero for unknown prices; for :partial it
  is the subtotal of the known node prices.  :serial-minutes sums the
  time_estimates.cost buckets and is nil when any node lacks the bucket.
  :basis carries the routing's cost_estimate_basis when present."
  [dag routing]
  (let [raw (routing-raw routing)
        decisions (get raw "decisions")
        nodes (get dag "nodes")
        figures (mapv (fn [node]
                        (node-figure (get node "id")
                                     (get decisions (get node "id") {})))
                      nodes)
        status (overall-status figures)
        total (cond
                (contains? #{:measured :estimated} status)
                (double (cost/py-sum (map :usd figures)))

                (= :partial status)
                (double (cost/py-sum (keep :usd figures)))

                :else nil)
        buckets (map #(judgment/time-estimate (get decisions (get % "id") {}) "cost")
                     nodes)]
    {:status status
     :total-usd total
     :per-node figures
     :serial-minutes (when (every? finite-number? buckets)
                       (reduce + 0 buckets))
     :basis (get raw "cost_estimate_basis")}))
