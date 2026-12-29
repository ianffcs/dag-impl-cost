(ns impl-dag.multiverse-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.document :as document]
            [impl-dag.multiverse :as multiverse]))

(defn- node
  ([id deps] (node id deps "forward"))
  ([id deps direction]
   {"id" id "brief" (str "brief " id) "deps" (vec deps) "writes" [] "direction" direction}))

(def dag
  {"task" "multiverse"
   "nodes" [(node "spec" [])
            (node "parse" ["spec"])
            (node "optimize" ["parse"])
            (node "inline" ["optimize"])
            (node "vectorize" ["optimize"])
            (node "verify" ["inline" "vectorize"] "backward")]})

(defn- routing [energy?]
  {"dispatch_mode" "serial" "verification_model" "verifier"
   "decisions"
   (into {}
         (for [n (get dag "nodes")
               :let [id (get n "id")]]
           [id (cond-> {"needs_plan" false "exec_model" (if (= id "verify") "worker-b" "worker-a")
                        "time_estimates" {"cost" 5 "fast" 5}
                        "cost_estimate" {"status" "estimated" "usd" 0.1 "basis" "test"}
                        "assessment" {"probability_success" {"value" 0.9 "basis" "test prior"}}}
                 energy? (assoc "energy_estimate" {"status" "estimated" "kwh" 0.001 "basis" "test energy model"}))]))})

(deftest directions-and-signatures-are-deterministic
  (let [top (multiverse/topology dag)]
    (is (= "spec" (get-in (multiverse/view dag (routing false) {}) ["nodes" 0 "id"])))
    (is (= "fffffb" (multiverse/signature top "spec")) "signature includes the whole descendant subtree")
    (is (= "fffb" (multiverse/signature top "optimize")))
    (is (= "b" (multiverse/signature top "verify")))
    (is (= 6 (get-in (multiverse/view dag (routing false) {}) ["summary" "nodes"])))
    (is (= 1 (get-in (multiverse/view dag (routing false) {}) ["summary" "backward"])))))

(deftest tensors-distinguish-history-heuristics-and-unavailable-energy
  (let [routing-doc (assoc-in (routing false) ["decisions" "spec" "exec_model"] "known")
        stats {"known" {"bets" 4 "good_rate" 0.75}}
        view (multiverse/view dag routing-doc {:model-stats stats})
        spec (first (get view "nodes"))
        tensor (get spec "tensor")]
    (is (= 0.9 (get-in tensor ["P_s" "value"])))
    (is (= "heuristic" (get-in tensor ["P_s" "source"])))
    (is (= 0.75 (get-in tensor ["P_v" "value"])))
    (is (= 4 (get-in tensor ["P_v" "sample_size"])))
    (is (= "medium" (get-in tensor ["P_v" "confidence"])))
    (is (number? (get-in tensor ["sigma" "value"])))
    (is (= "unavailable" (get-in tensor ["e" "status"])))
    (is (= 0.1 (get-in spec ["tensor" "c" "usd"])))
    (is (= 0.6 (get-in spec ["accumulated" "c" "usd"])))
    (is (= 6 (get-in spec ["accumulated" "nodes"])))
    (is (= "unavailable"
           (get-in (multiverse/view dag (routing true) {}) ["nodes" 2 "accumulated" "P_s" "source"])))
    (let [modelled (assoc-in (routing true) ["decisions" "optimize" "assessment" "subtree_probability_success"]
                             {"value" 0.97 "basis" "modelled subtree estimate"})]
      (is (= 0.97 (get-in (multiverse/view dag modelled {}) ["nodes" 2 "accumulated" "P_s" "value"]))))))

(deftest paths-are-bounded-and-ranked-without-zero-filling
  (let [view (multiverse/view dag (routing true) {:path-limit 1})
        paths (get view "paths")]
    (is (= 1 (get paths "shown")))
    (is (= 2 (get paths "total")))
    (is (= 1 (get paths "pruned")))
    (is (= 1 (get-in paths ["paths" 0 "rank"])))
    (is (false? (get-in paths ["paths" 0 "complete"])))
    (is (nil? (get-in paths ["paths" 0 "score"])))
    (let [incomplete (get-in (multiverse/view dag (routing false) {}) ["paths" "paths" 0])]
      (is (false? (get incomplete "complete")))
      (is (nil? (get incomplete "score"))))))

(deftest kalman-update-requires-complete-gaussian-input
  (is (nil? (multiverse/kalman-update {:estimate 1.0})))
  (let [updated (multiverse/kalman-update {:estimate 1.0 :variance 0.2
                                           :measurement 1.4 :measurement-variance 0.1
                                           :process-variance 0.05})]
    (is (< 1.0 (get updated "estimate") 1.4))
    (is (pos? (get updated "gain")))
    (is (= 0.05 (get updated "Q")))
    (is (= 0.1 (get updated "R")))))

(deftest direction-validation-is-explicit
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"direction must be forward or backward"
                        (document/validate-dag-document
                         {"nodes" [{"id" "bad" "brief" "bad" "direction" "sideways"}]})))
  (is (true? (some? (document/validate-dag-document
                     {"nodes" [{"id" "old" "brief" "old"}]})))))


(deftest alternatives-extend-paths-without-changing-active-dag
  (let [parent (second (get dag "nodes"))
        alternative {"id" "parse-alt" "parent" "parse"
                     "node" (assoc parent "id" "parse-alt")
                     "decision" (get-in (routing true) ["decisions" "parse"])
                     "probability_success" {"value" 0.94 "basis" "modelled alternative path"}}
        view (multiverse/view dag (routing true) {:alternatives [alternative] :path-limit 8})]
    (is (= 6 (get-in view ["summary" "nodes"])))
    (is (= 4 (get-in view ["paths" "total"])))
    (let [path (some #(when (= "parse-alt" (get % "alternative_id")) %) (get-in view ["paths" "paths"]))]
      (is (some? path))
      (is (true? (get path "complete")))
      (is (number? (get path "score"))))
    (is (= 6 (count (get dag "nodes"))))))


(deftest statuses-use-accepted-head-then-latest-attempt
  (let [manifest {"accepted" {"a" "a1"}
                  "attempts" {"a1" {"node_id" "a" "state" "done" "started_at" "2026-01-01"}
                              "b1" {"node_id" "b" "state" "failed" "started_at" "2026-01-01"}
                              "b2" {"node_id" "b" "state" "running" "started_at" "2026-01-02"}}}]
    (is (= {"a" "done" "b" "running"} (multiverse/node-statuses manifest))))
  (let [view (multiverse/view dag (routing false) {:statuses {"spec" "running"}
                                                   :node-measurements {"spec" {"minutes" 1.0 "cost_usd" 0.2}}})]
    (is (= "running" (get-in view ["nodes" 0 "status"])))
    (is (= 0.2 (get-in view ["nodes" 0 "actual" "cost_usd"])))))

(deftest statuses-accepted-id-without-attempt-absent
  (testing "accepted ID without attempt is absent from multiverse node-statuses"
    (let [manifest {"accepted" {"a" "some-accepted-value"} "attempts" {}}
          statuses (multiverse/node-statuses manifest)]
      (is (nil? (get statuses "a"))))))
