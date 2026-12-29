(ns impl-dag.adaptive-schedule-test
  (:require [clojure.test :refer [are deftest is]]
            [impl-dag.adaptive-schedule :as schedule]))

(defn- ids [result]
  (mapv :id (:selected result)))

(deftest evidence-and-diversity-produce-deterministic-wave
  (let [candidates [{:id "a" :evidence-quality 3 :diversity-key :x :estimated-cost 1 :resources {}}
                    {:id "b" :evidence-quality 3 :diversity-key :y :estimated-cost 1 :resources {}}
                    {:id "c" :evidence-quality 5 :diversity-key :x :estimated-cost 1 :resources {}}]
        args {:slots 3 :diversity-history {:x 7 :y 2}}]
    (is (= ["c" "b" "a"] (ids (schedule/select-wave candidates args))))
    (is (= (schedule/select-wave candidates args) (schedule/select-wave candidates args)))))

(deftest finite-budget-reserves-whole-wave-and-rejects-unknown-cost
  (let [candidates [{:id "a" :evidence-quality 2 :estimated-cost 2 :resources {}}
                    {:id "b" :evidence-quality 1 :estimated-cost 2 :resources {}}
                    {:id "unknown" :evidence-quality 9 :resources {}}]
        result (schedule/select-wave candidates {:slots 3 :remaining-budget 3})]
    (is (= ["a"] (ids result)))
    (is (= 2 (:budget-reserved result)))))

(deftest resources-are-reserved-within-wave-and-conflicts-do-not-overcommit
  (let [candidates [{:id "writer-a" :evidence-quality 4 :estimated-cost 1 :resources {:disk 1}}
                    {:id "writer-b" :evidence-quality 3 :estimated-cost 1 :resources {:disk 1}}
                    {:id "cpu" :evidence-quality 2 :estimated-cost 1 :resources {:cpu 1}}]
        result (schedule/select-wave candidates
                                     {:slots 3 :resource-capacities {:disk 1 :cpu 1}})]
    (is (= ["writer-a" "cpu"] (ids result)))
    (is (= {:disk 1 :cpu 1} (:resource-reserved result)))))

(deftest existing-resource-use-is-respected
  (let [candidates [{:id "conflict" :evidence-quality 2 :estimated-cost 1 :resources {:file-x 1}}
                    {:id "safe" :evidence-quality 1 :estimated-cost 1 :resources {:file-y 1}}]
        result (schedule/select-wave candidates
                                     {:slots 2
                                      :resource-capacities {:file-x 1 :file-y 1}
                                      :resource-in-use {:file-x 1}})]
    (is (= ["safe"] (ids result)))))

(deftest missing-evidence-never-outranks-known-evidence
  (let [candidates [{:id "unknown" :estimated-cost 0 :resources {}}
                    {:id "known" :evidence-quality 0 :estimated-cost 10 :resources {}}]]
    (is (= ["known" "unknown"]
           (ids (schedule/select-wave candidates {:slots 2}))))))

(deftest every-ready-node-gets-a-verdict
  (let [candidates [{:id "a" :evidence-quality 2 :estimated-cost 1}
                    {:id "b" :evidence-quality 1 :estimated-cost 1}
                    {:id "c" :estimated-cost 99}]
        r (schedule/select-wave candidates {:slots 1 :remaining-budget 10})]
    (is (= {"a" :selected "b" :deferred "c" :never}
           (update-vals (:verdicts r) :verdict)))))

(deftest deferred-names-what-it-lost-to
  (let [wave (fn [extra opts]
               (schedule/select-wave [(merge {:id "a" :evidence-quality 2 :estimated-cost 1} extra)
                                      (merge {:id "b" :evidence-quality 1 :estimated-cost 1} extra)]
                                     opts))
        limits (fn [id extra opts] (get-in (wave extra opts) [:verdicts id :limits]))]
    (is (= [{:limit :slots :to ["a"]}]
           (limits "b" {} {:slots 1})))
    (is (= [{:limit :budget :to ["a"]}]
           (limits "b" {} {:slots 2 :remaining-budget 1})))
    (is (= [{:limit :resource :resource :lock :to ["a"]}]
           (limits "b" {:resources {:lock 1}} {:slots 2 :resource-capacities {:lock 1}})))
    (is (= [{:limit :write-scope :to ["a"]}]
           (limits "b" {:writes ["src/x"]} {:slots 2 :reserve-write-scopes? true})))
    (is (= [{:limit :resource :resource :lock :to []}]
           (limits "a" {:resources {:lock 1}}
                   {:slots 2 :resource-capacities {:lock 1} :resource-in-use {:lock 1}})))))

(deftest never-means-cannot-fit-alone
  (let [verdict (fn [candidate]
                  (get-in (schedule/select-wave
                            [(merge {:id "a" :estimated-cost 1} candidate)]
                            {:slots 1 :remaining-budget 3 :resource-capacities {:lock 1}})
                          [:verdicts "a"]))
        never (fn [& limits] {:verdict :never :limits (vec limits)})]
    (is (= (never {:limit :resource :resource :lock :needs 2 :capacity 1})
           (verdict {:resources {:lock 2}})))
    (is (= (never {:limit :resource :resource :gpu :needs 1 :capacity nil})
           (verdict {:resources {:gpu 1}})))
    (is (= (never {:limit :resource :needs [:lock]})
           (verdict {:resources [:lock]})))
    (is (= (never {:limit :budget :needs nil :left 3})
           (verdict {:estimated-cost nil})))
    (is (= (never {:limit :budget :needs 9 :left 3})
           (verdict {:estimated-cost 9})))))

(deftest describe-verdict-texts
  ;; Characterisation: written after `describe-verdict`.
  (are [text verdict limits] (= text (schedule/describe-verdict {:verdict verdict :limits limits}))
    "estimated cost is missing or invalid under a finite budget"
    :never [{:limit :budget :needs nil :left 3}]
    "resource :lock needs 1 but capacity is 0"
    :never [{:limit :resource :resource :lock :needs 1 :capacity 0}]
    "resource :lock has no declared capacity"
    :never [{:limit :resource :resource :lock :needs 1 :capacity nil}]
    "resource request is malformed"
    :never [{:limit :resource :needs [:lock]}]
    "slots lost to a, b; budget lost to a; resource :lock lost to b; write scope lost to a"
    :deferred [{:limit :slots :to ["a" "b"]}
               {:limit :budget :to ["a"]}
               {:limit :resource :resource :lock :to ["b"]}
               {:limit :write-scope :to ["a"]}]))

(deftest write-scope-reservations-cover-equal-and-ancestor-paths
  (let [candidates [{:id "equal-a" :estimated-cost 1 :writes ["src/x"]}
                    {:id "equal-b" :estimated-cost 1 :writes ["src/x"]}
                    {:id "nested" :estimated-cost 1 :writes ["src/x/child"]}
                    {:id "disjoint" :estimated-cost 1 :writes ["src/y"]}]]
    (is (= ["disjoint" "equal-a"]
           (ids (schedule/select-wave candidates
                                      {:slots 4 :remaining-budget 4
                                       :reserve-write-scopes? true}))))))
