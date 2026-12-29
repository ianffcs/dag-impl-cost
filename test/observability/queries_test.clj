(ns observability.queries-test
  "OBS-07: Unit tests for read-side queries via in-memory fakes and
  the canonical UserRunRepository adapter seam."
  (:require [clojure.test :refer [deftest is testing]]
            [malli.core :as m]
            [next.jdbc :as jdbc]
            [observability.fakes :as fakes]
            [observability.queries :as sut]
            [observability.schema :as schema]
            [observability.user-runs :as user-runs])
  (:import [java.time Instant]
           [java.util UUID]))

(def run-id-str "11111111-1111-1111-1111-111111111111")
(def run-id (UUID/fromString run-id-str))

(deftest numeric-keyset-order-and-deleted-cursors-match-jdbc-semantics
  (let [functions (:functions (fakes/fake-query-functions
                              {:attempts {"run" [{:id 10} {:id 2} {:id 9}]}
                               :node-rollups {"run" [{:node-id "a"} {:node-id "c"}]}}))
        attempts (:list-attempts functions)
        nodes (:list-node-rollups functions)]
    (is (= [2 9] (mapv :id (:items (attempts "run" 2 nil)))))
    (is (= "9" (:next-cursor (attempts "run" 2 nil))))
    (is (= [10] (mapv :id (:items (attempts "run" 2 "9")))))
    (is (= [9 10] (mapv :id (:items (attempts "run" 2 "8")))))
    (is (= ["c"] (mapv :node-id (:items (nodes "run" 2 "b")))))))

(deftest malformed-attempt-cursors-are-rejected-before-jdbc
  (let [effects (atom 0)]
    (with-redefs [jdbc/execute! (fn [& _] (swap! effects inc) [])]
      (doseq [cursor ["-1" "0" "+1" "" "not-a-number" "9223372036854775808" false]]
        (is (false? (:ok? (sut/jdbc-list-attempts nil "run" 2 cursor)))))
      (is (zero? @effects)))))

(defn- test-system
  "A system with fakes plus injected :query-functions and a fake
  user-run-repository sharing the same store — no Postgres needed."
  [store]
  (let [clock (fakes/fake-clock (Instant/parse "2026-11-12T12:00:00Z"))
        uuids (fakes/fake-uuids)
        repo (fakes/fake-repository store)
        qf (fakes/fake-query-functions store)]
    {:system {:clock (:clock clock)
              :uuids uuids
              :user-run-repository repo
              :query-functions (:functions qf)}
     :query-state (:state qf)
     :repo repo
     :clock clock
     :uuids uuids}))

(deftest get-user-run-found-and-not-found
  (let [run {:schema-version 1
             :run-id run-id
             :user-id "user-1"
             :request-id "req-1"
             :created-at (Instant/parse "2026-11-12T12:00:00Z")
             :status :created}
        ctx (test-system {:runs {run-id-str run}})]
    (testing "found run returns kebab-case domain map"
      (let [result (sut/get-user-run (:system ctx) run-id)]
        (is (:ok? result))
        (is (= run (:result result)))))
    (testing "not-found returns {:ok? true :result nil}"
      (let [result (sut/get-user-run (:system ctx) (UUID/randomUUID))]
        (is (:ok? result))
        (is (nil? (:result result)))))))

(deftest get-run-rollup-found-and-not-found
  (let [rollup {:run-id run-id-str
                :gross-spend-usd 1.5
                :accepted-spend-usd 1.0
                :estimated-spend-usd 2.0
                :actual-spend-usd 1.2
                :execution-seconds 3.0
                :wall-seconds 4.0}
        ctx (test-system {:run-rollups {run-id-str rollup}})]
    (testing "found rollup"
      (let [result (sut/get-run-rollup (:system ctx) run-id-str)]
        (is (:ok? result))
        (is (= rollup (:result result)))))
    (testing "not-found"
      (is (nil? (:result (sut/get-run-rollup (:system ctx) "nope")))))))

(deftest list-node-rollups-pagination
  (let [mk (fn [idx] {:run-id run-id-str :node-id (str "node-" (nth ["a" "b" "c" "d" "e"] idx))
                      :gross-spend-usd (double (inc idx))})
        rows (mapv mk (range 5))
        ctx (test-system {:node-rollups {run-id-str rows}})]
    (testing "default page returns items ordered by node-id"
      (let [r (sut/list-node-rollups (:system ctx) run-id-str 2 nil)]
        (is (:ok? r))
        (is (= 2 (count (:items r))))
        (is (= ["node-a" "node-b"] (mapv :node-id (:items r))))
        (is (= "node-b" (:next-cursor r)))))
    (testing "following cursor continues without duplicates"
      (let [r1 (sut/list-node-rollups (:system ctx) run-id-str 2 nil)
            r2 (sut/list-node-rollups (:system ctx) run-id-str 2 (:next-cursor r1))]
        (is (= ["node-c" "node-d"] (mapv :node-id (:items r2))))
        (is (= "node-d" (:next-cursor r2)))
        (let [r3 (sut/list-node-rollups (:system ctx) run-id-str 2 (:next-cursor r2))]
          (is (= ["node-e"] (mapv :node-id (:items r3))))
          ;; no next-cursor when no more rows
          (is (not (contains? r3 :next-cursor))))))
    (testing "empty list"
      (let [r (sut/list-node-rollups (:system ctx) "no-such-run" 10 nil)]
        (is (:ok? r))
        (is (= [] (:items r)))
        (is (not (contains? r :next-cursor)))))
    (testing "invalid limit rejected before IO"
      (let [r (sut/list-node-rollups (:system ctx) run-id-str -1 nil)]
        (is (not (:ok? r)))
        (is (= :invalid-limit (:code (:error r)))))
      (let [r (sut/list-node-rollups (:system ctx) run-id-str "many" nil)]
        (is (not (:ok? r)))
        (is (= :invalid-limit (:code (:error r))))))
    (testing "limit above max is bounded to 100 (no error)"
      (let [r (sut/list-node-rollups (:system ctx) run-id-str 1000 nil)]
        (is (:ok? r))
        (is (= 5 (count (:items r))))))
    (testing "non-string cursor rejected before IO"
      (let [r (sut/list-node-rollups (:system ctx) run-id-str 10 123)]
        (is (not (:ok? r)))
        (is (= :invalid-cursor (:code (:error r))))))))

(deftest get-user-rollup-by-period
  (let [ps (Instant/parse "2026-11-12T10:00:00Z")
        rollup {:user-id "user-1" :period-start ps
                :gross-spend-usd 2.5}
        ctx (test-system {:user-rollups {"user-1|2026-11-12T10:00:00Z" rollup}})]
    (testing "found by user-id and period-start"
      (let [r (sut/get-user-rollup (:system ctx) "user-1" ps)]
        (is (:ok? r))
        (is (= rollup (:result r)))))
    (testing "not-found for wrong period"
      (is (nil? (:result (sut/get-user-rollup (:system ctx) "user-1"
                                              (Instant/parse "2026-11-12T11:00:00Z"))))))))

(deftest list-attempts-pagination
  (let [mk (fn [n] {:id n :run-id run-id-str
                    :attempt-type "attempt/started" :status :started
                    :occurred-at (Instant/parse "2026-11-12T12:00:00Z")})
        rows (mapv mk [1 2 3 4 5])
        ctx (test-system {:attempts {run-id-str rows}})]
    (testing "ordered by numeric id with next-cursor"
      (let [r (sut/list-attempts (:system ctx) run-id-str 2 nil)]
        (is (:ok? r))
        (is (= [1 2] (mapv :id (:items r))))
        (is (= "2" (:next-cursor r)))))
    (testing "cursor resumes after numeric id"
      (let [r1 (sut/list-attempts (:system ctx) run-id-str 2 nil)
            r2 (sut/list-attempts (:system ctx) run-id-str 2 (:next-cursor r1))]
        (is (= [3 4] (mapv :id (:items r2))))
        (let [r3 (sut/list-attempts (:system ctx) run-id-str 2 (:next-cursor r2))]
          (is (= [5] (mapv :id (:items r3))))
          (is (not (contains? r3 :next-cursor))))))
    (testing "malformed cursor rejected before IO"
      (let [r (sut/list-attempts (:system ctx) run-id-str 2 "not-numeric")]
        (is (not (:ok? r)))
        (is (= :invalid-cursor (:code (:error r))))))))

(deftest missing-adapter-returns-structured-error
  (testing "system with neither query-functions nor datasource"
    (let [r (sut/get-user-run {} run-id)]
      (is (not (:ok? r)))
      (is (= :missing-adapter (:code (:error r)))))))

(deftest canonical-repository-race-returns-existing
  (testing "insert with duplicate request-id resolves to the existing run"
    ;; The fake repo returns :duplicate-request-id; the canonical contract
    ;; (jdbc adapter) resolves this to the existing record.  The fake
    ;; repository itself keeps the legacy contract — this test pins the
    ;; create-user-run! idempotency path that the registry handler uses.
    (let [ctx (test-system {})
          sys (:system ctx)
          r1 (user-runs/create-user-run! sys {:user-id "u" :request-id "r"})
          r2 (user-runs/create-user-run! sys {:user-id "u" :request-id "r"})]
      (is (:ok? r1))
      (is (:created? r1))
      (is (:ok? r2))
      (is (false? (:created? r2)))
      (is (= (:run-id (:run r1)) (:run-id (:run r2)))))))

(deftest canonical-run-validates-against-schema
  (testing "runs produced through the system satisfy schema/UserRun"
    (let [ctx (test-system {})
          r (user-runs/create-user-run! (:system ctx)
                                        {:user-id "u" :request-id "r"})]
      (is (m/validate schema/UserRun (:run r))))))
