(ns impl-dag.nary-split-test
  "Regression coverage for auto-splits with more than two children."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.auto-split :as auto]
            [impl-dag.revisions :as revisions]))

(defn- chain-children [n]
  (mapv (fn [i]
          (let [id (str "p-step-" i)]
            {"id" id
             "brief" (str "Implement step " i)
             "writes" [(str "src/step-" i ".clj")]
             "deps" (if (= i 1) [] [(str "p-step-" (dec i))])
             "test_command" (if (= i n) "sh test/parent-gate.sh"
                                (str "sh test/step-" i ".sh"))}))
        (range 1 (inc n))))

(deftest n-ary-auto-splits-preserve-the-chain-and-rewrite-dependents
  (doseq [n [3 5]]
    (testing (str n " children form a valid chain and replace the parent dependency")
      (let [parent {"id" "p" "brief" "Complete all steps" "writes" ["src"]
                    "deps" ["before"] "test_command" "sh test/parent-gate.sh"}
            proposed (chain-children n)
            {:keys [errors children]} (auto/validate-children (auto/config {}) parent proposed)
            source {"nodes" [{"id" "before" "deps" [] "writes" [] "brief" "entry"}
                             parent
                             {"id" "other" "deps" [] "writes" [] "brief" "other input"}
                             {"id" "after" "deps" ["p" "other"] "writes" ["docs"]
                              "brief" "Consume the completed implementation"}]}
            result (when-not errors (revisions/split-dag source "p" children))
            nodes (into {} (map (juxt #(get % "id") identity)) (get result "nodes"))
            ids (mapv #(str "p-step-" %) (range 1 (inc n)))
            terminal (last ids)]
        (is (nil? errors) (pr-str errors))
        (is (= ids (mapv #(get % "id") children)))
        (is (= (into {} (map-indexed (fn [i id]
                                      [id (if (zero? i) [] [(nth ids (dec i))])]) ids))
               (into {} (map (juxt #(get % "id") #(get % "deps")) children)))
            "each child depends on the previous sibling, forming one terminal chain")
        (is (= (cons "before" (if (= n 1) [] [(str "p-step-" (dec n))]))
               (get-in nodes [terminal "deps"]))
            "each split child retains the entry dependency and later children depend on their sibling")
        (is (= "sh test/parent-gate.sh" (get-in nodes [terminal "test_command"]))
            "the terminal child carries the parent's gate")
        (is (every? #(not= "sh test/parent-gate.sh" (get-in nodes [% "test_command"]))
                    (butlast ids))
            "only the terminal child carries the parent's gate")
        (is (= [terminal "other"] (get-in nodes ["after" "deps"]))
            "the dependent is rewritten to the terminal child and retains its other dependency")))))

(deftest configured-max-children-rejects-an-oversized-proposal
  (let [result (auto/validate-children (auto/config {:max-children 3})
                                       {"id" "p" "writes" ["src"] "test_command" "sh test/p.sh"}
                                       (chain-children 5))]
    (is (nil? (:children result)))
    (is (= ["proposal must contain 2..3 children"] (:errors result)))))
