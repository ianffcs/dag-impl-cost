(ns impl-dag.pass-controller-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.run-store :as store]
            [impl-dag.pass-controller :as controller]))

(deftest forward-requires-verifier-before-execution-or-durable-admission
  (doseq [verifier [nil false 42 "passed" :passed {} #{true} []]]
    (let [calls (atom 0)
          error (try
                  (controller/forward-pass [{"id" "a" "deps" []}]
                                           (fn [& _] (swap! calls inc) {"state" "done"})
                                           verifier)
                  nil
                  (catch Exception e e))]
      (is (instance? clojure.lang.ExceptionInfo error) (pr-str verifier))
      (is (zero? @calls) "invalid verifier must not start scheduled work"))
    (fx/with-temp-dir
      (fn [dir]
        (let [system (fx/make-system)
              run (store/run-store system dir)
              _ (store/update! system run #(assoc % "active_revision" "revision-1"))
              before (slurp (:manifest-path run))
              calls (atom 0)
              error (try
                      (controller/run-pass!
                       system run {:direction "forward" :nodes [{"id" "a" "deps" []}]
                                   :settings {"a" {"model" "test" "retries" 0}}
                                   :markdown {"forward" {"a" "# A"}}
                                   :execute-node (fn [& _] (swap! calls inc) {:state "done"})
                                   :verifier verifier})
                      nil
                      (catch Exception e e))
              after (store/load-manifest system run)]
          (is (instance? clojure.lang.ExceptionInfo error) (pr-str verifier))
          (is (zero? @calls))
          (is (empty? (get after "passes")))
          (is (empty? (get after "attempts")))
          (is (= before (slurp (:manifest-path run))) "precondition failure is byte-preserving"))))))

(deftest only-literal-unambiguous-success-verifies-forward-work
  (doseq [[verdict expected]
          [[nil false] [false false] [true false] [42 false] ["passed" false]
           [{} false] [{:passed nil} false] [{:passed false} false]
           [{"passed" false} false] [{:passed "true"} false]
           [{"passed" "false"} false] [{:passed 1} false] [{"passed" 0} false]
           [{:passed true "passed" false} false]
           [{:passed false "passed" true} false]
           [{:passed true "passed" nil} false]
           [{:passed "true" "passed" true} false]
           [{:passed true} true] [{"passed" true} true]
           [{:passed true "passed" true} true]]]
    (let [seen (atom [])
          result (controller/forward-pass
                  [{"id" "a" "deps" []}]
                  (fn [& _] (swap! seen conj :execute) {"state" "done"})
                  (fn [outcomes]
                    (swap! seen conj :verify)
                    (is (= #{"a"} (set (keys outcomes))))
                    verdict))]
      (is (= expected (get result "verified")) (pr-str verdict))
      (is (= [:execute :verify] @seen)))
    (fx/with-temp-dir
      (fn [dir]
        (let [system (fx/make-system)
              run (store/run-store system dir)
              _ (store/update! system run #(assoc % "active_revision" "revision-1"))
              seen (atom [])
              options {:direction "forward" :nodes [{"id" "a" "deps" []}]
                       :settings {"a" {"model" "test" "retries" 0}}
                       :markdown {"forward" {"a" "# A"}}
                       :execute-node (fn [& _] (swap! seen conj :execute) {:state "done"})
                       :verifier (fn [outcomes]
                                   (swap! seen conj :verify)
                                   (is (= "done" (get-in outcomes ["a" "state"])))
                                   verdict)}
              result (controller/run-pass! system run options)
              manifest (store/load-manifest system run)]
          (is (= expected (get result "verified")) (pr-str verdict))
          (is (= (if expected "done" "failed")
                 (get-in manifest ["passes" (get result "pass_id") "state"])))
          (is (= [:execute :verify] @seen))
          (is (= 1 (count (get manifest "attempts"))))
          (when expected
            (let [replay (controller/run-pass! system run options)]
              (is (true? (get replay "verified")))
              (is (= [:execute :verify :verify] @seen) "replay requires a fresh callback")
              (is (= (get result "pass_id") (get replay "pass_id")))
            (let [rejected (controller/run-pass!
                            system run (assoc options :verifier
                                              (fn [_] (swap! seen conj :reject) {:passed false})))]
              (is (false? (get rejected "verified")))
              (is (= [:execute :verify :verify :reject] @seen))
              (is (= "failed" (get-in (store/load-manifest system run)
                                       ["passes" (get result "pass_id") "state"])))))))))))

(deftest failed-work-is-not-verified-by-a-success-verdict
  (let [calls (atom 0)
        result (controller/forward-pass
                [{"id" "a" "deps" []} {"id" "b" "deps" ["a"]}]
                (fn [& _] {"state" "failed" "error" "expected test failure"})
                (fn [_] (swap! calls inc) {"passed" true}))]
    (is (= 1 @calls))
    (is (false? (get result "verified")))
    (is (= "blocked" (get-in result ["nodes" "b" "state"])))))

(deftest backward-without-product-verifier-is-only-diagnosis
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            run (store/run-store system dir)
            _ (store/update! system run #(assoc % "active_revision" "revision-1"))
            calls (atom 0)
            result (controller/run-pass!
                    system run {:direction "backward" :nodes [{"id" "a" "deps" []}]
                                :settings {"a" {"model" "test" "retries" 0}}
                                :markdown {"backward" {"a" "# Diagnose"}}
                                :evidence-by-node {"a" [{"id" "evidence"}]}
                                :diagnose-node (fn [& _] (swap! calls inc) {:state "done"})})]
        (is (= 1 @calls))
        (is (= "backward" (get result "direction")))
        (is (not (true? (get result "verified"))))
        (is (nil? (get result "verification")))))))

(deftest topological-orders-are-directional
  (let [nodes [{"id" "root" "deps" []}
               {"id" "middle" "deps" ["root"]}
               {"id" "leaf" "deps" ["middle"]}]]
    (is (= ["root" "middle" "leaf"] (controller/topological-order nodes)))
    (is (= ["leaf" "middle" "root"] (controller/backward-order nodes)))))

(deftest backward-records-missing-evidence-and-outcomes
  (let [nodes [{"id" "root" "deps" []} {"id" "leaf" "deps" ["root"]}]
        events (atom [])
        result (controller/backward-pass
                nodes {"leaf" [{"id" "ev-leaf" "producer" "leaf"}]}
                (fn [node evidence]
                  (swap! events conj [(get node "id") evidence])
                  {:state "done" :causes [(get node "id")]}))]
    (is (= ["leaf" "root"] (mapv first @events)))
    (is (= ["ev-leaf"] (mapv #(get % "id") (second (first @events)))))
    (is (= ["ev-leaf"] (mapv #(get % "id") (second (first @events)))))
    (is (= "done" (get-in result ["nodes" "root" "state"])))
    (is (= "done" (get-in result ["nodes" "leaf" "state"])))
    (is (= ["leaf"] (get-in result ["nodes" "leaf" "causes"])))) )

(deftest forward-pass-keeps-dependency-scheduler-and-verifies-independently
  (let [seen (atom [])
        verified (atom 0)
        result (controller/forward-pass
                [{"id" "a" "deps" []} {"id" "b" "deps" ["a"]}]
                (fn [node _]
                  (swap! seen conj (get node "id"))
                  {:state "done" :evidence [{"id" (get node "id")} ]})
                (fn [outcomes]
                  (swap! verified inc)
                  {:passed (= #{"a" "b"} (set (keys outcomes)))}))]
    (is (= ["a" "b"] @seen))
    (is (= 1 @verified))
    (is (true? (get result "verified")))))

(deftest distillation-is-limited-to-once-per-node-per-pass
  (let [calls (atom [])
        result (controller/with-distillation-cap
                {"node" {:attempts 2 :max_attempts 2 :distilled? false}}
                "node"
                (fn [] (swap! calls conj :distill) "new immutable markdown")
                (fn [_] nil)
                (fn [state markdown] (assoc state :markdown markdown)))]
    (is (= [:distill] @calls))
    (is (= "new immutable markdown" (:markdown result)))
    (is (thrown? clojure.lang.ExceptionInfo
                 (controller/with-distillation-cap
                  (assoc result :distilled? true) "node" (fn [] "again") (fn [_] nil) identity)))))
