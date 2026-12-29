(ns impl-dag.redispatch-plan-test
  "Carry, redispatch reasons and seeded failures, computed from plain maps."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.redispatch-plan :as redispatch-plan]))

(def ^:private a-node (fx/node "A" []))
(def ^:private b-node (fx/node "B" ["A"]))

(def ^:private parent
  {"id" "r1" "dag" (fx/dag-of a-node b-node) "routing" (fx/routing-for "A" "B")})

(def ^:private manifest
  {"accepted" {"A" "a1" "B" "b1"}
   "attempts" {"a1" {"node_id" "A" "state" "done" "inputs" {"dependencies" {}}}
               "b1" {"node_id" "B" "state" "done" "inputs" {"dependencies" {"A" "a1"}}}}})

(deftest unchanged-nodes-are-carried-and-new-nodes-redispatched
  (let [c-node (fx/node "C" ["B"])
        routing (fx/routing-for "A" "B" "C")
        expected {:carried {"A" "a1" "B" "b1"}
                  :redispatched {"C" :new-node}
                  :seeded-failed {}}]
    (is (= expected (redispatch-plan/transition-plan
                     manifest parent {"id" "r2" "dag" (fx/dag-of a-node b-node c-node) "routing" routing})))
    (is (= expected (redispatch-plan/transition-plan
                     manifest parent {"id" "r2" "dag" (fx/dag-of c-node b-node a-node) "routing" routing}))
        "node order is not topological")))

(defn- redispatched [manifest parent child]
  (:redispatched (redispatch-plan/transition-plan manifest parent child)))

(deftest bookkeeping-only-changes-keep-finished-work
  (let [child (assoc parent "id" "r2")
        changed (fn [c k] (assoc-in c ["routing" "decisions" "A" k] "changed"))]
    (doseq [k ["assessment" "cost_estimate" "time_estimates" "energy_estimate"
               "judgment_confidence"]]
      (testing k
        (is (= {:carried {"A" "a1" "B" "b1"} :redispatched {} :seeded-failed {}}
               (redispatch-plan/transition-plan manifest parent (changed child k))))))
    (testing "bookkeeping beside an execution change"
      (is (= {"A" :routing-changed "B" :dependency-not-carried}
             (redispatched manifest parent
                           (-> child (changed "assessment") (changed "exec_model"))))))))

(deftest active-plan-seeds-only-failures-with-current-inputs
  (let [attempts {"A" {"id" "a1" "node_id" "A" "state" "done" "inputs" {"dependencies" {}}}}
        failure {"node_id" "B" "revision_id" "r1" "stage" "exec" "state" "failed"
                 "started_at" "2026-01-01T00:00:01Z" "error" "first"
                 "inputs" {"dependencies" {"A" "a1"}}}
        plan (fn [& failures]
               (redispatch-plan/active-plan
                {"attempts" (into {} (map-indexed (fn [i f] [(str "f" i) f])) failures)}
                parent attempts))]
    (testing "the latest failure wins"
      (is (= {:carried {"A" "a1"} :redispatched {} :seeded-failed {"B" "second"}}
             (plan (assoc failure "started_at" "2026-01-01T00:00:02Z" "error" "second")
                   failure))))
    (testing "a failure without an error still seeds"
      (is (= {"B" "previous execution failed"}
             (:seeded-failed (plan (assoc failure "error" nil))))))
    (testing "a failure that does not describe the current inputs is not seeded"
      (doseq [other [(assoc failure "revision_id" "r0")
                     (assoc-in failure ["inputs" "dependencies" "A"] "old")
                     (assoc failure "stage" "verify")
                     (assoc failure "state" "interrupted")]]
        (is (= {:carried {"A" "a1"} :redispatched {"B" :not-accepted} :seeded-failed {}}
               (plan other)))))))

(deftest node-changed-compares-the-whole-node-document
  ;; "assessment" is bookkeeping in a routing decision, not on a DAG node.
  (doseq [k ["assessment" "notes"]]
    (testing k
      (is (= {"B" :node-changed}
             (redispatched manifest parent
                           (assoc parent "id" "r2"
                                  "dag" (fx/dag-of a-node (assoc b-node k "changed")))))))))

(deftest every-redispatched-node-has-a-reason
  (let [child (assoc parent "id" "r2")
        with-nodes (fn [a b] (assoc child "dag" (fx/dag-of a b)))]
    (testing "changed brief on a leaf"
      (is (= {"B" :node-changed}
             (redispatched manifest parent (with-nodes a-node (assoc b-node "brief" "new"))))))
    (testing "changed brief on a root"
      (is (= {"A" :node-changed "B" :dependency-not-carried}
             (redispatched manifest parent (with-nodes (assoc a-node "brief" "new") b-node)))))
    (testing "changed routing decision"
      (is (= {"A" :routing-changed "B" :dependency-not-carried}
             (redispatched manifest parent
                           (assoc-in child ["routing" "decisions" "A" "exec_model"] "other")))))
    (testing "B has no usable accepted attempt"
      (doseq [unusable [(update manifest "accepted" dissoc "B")
                        (assoc-in manifest ["attempts" "b1" "state"] "failed")
                        (assoc-in manifest ["attempts" "b1" "node_id"] "A")]]
        (is (= {"B" :not-accepted} (redispatched unusable parent child)))))
    (testing "recorded inputs differ from the carried dependency ids"
      (is (= {"B" :inputs-changed}
             (redispatched (assoc-in manifest ["attempts" "b1" "inputs" "dependencies" "A"] "old")
                           parent child))))
    (testing "first activation"
      (is (= {"A" :new-node "B" :new-node} (redispatched manifest nil child))))))
