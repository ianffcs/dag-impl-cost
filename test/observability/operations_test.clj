(ns observability.operations-test
  "OBS-07: Unit tests for the closed operation registry."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.data.json :as json]
            [malli.core :as m]
            [observability.fakes :as fakes]
            [observability.operations :as sut])
  (:import [java.time Instant]
           [java.util UUID]))

(def run-id-str "11111111-1111-1111-1111-111111111111")
(def run-id (UUID/fromString run-id-str))

(defn- test-system
  "System with fakes and injected query-functions sharing one store atom."
  [& [seed]]
  (let [store (atom (or seed {:runs {}}))
        clock (fakes/fake-clock (Instant/parse "2026-11-12T12:00:00Z"))
        uuids (fakes/fake-uuids)
        repo (fakes/fake-repository store)
        qf (fakes/fake-query-functions store)]
    {:clock (:clock clock)
     :uuids uuids
     :user-run-repository repo
     :query-functions (:functions qf)}))

;; ---------------------------------------------------------------------------
;; Registry shape
;; ---------------------------------------------------------------------------

(deftest registry-has-exactly-seven-operations
  (testing "registry contains exactly the seven FEATURE operations"
    (is (= ["create_user_run" "get_observability_health" "get_run_rollup"
            "get_user_rollup" "get_user_run" "list_attempts"
            "list_node_rollups"]
           (vec (sort (keys sut/registry)))))
    (is (= 7 (count sut/registry)))))

(deftest no-eval-operation-exists
  (testing "no eval or arbitrary code operation is registered"
    (is (not (contains? sut/registry "eval")))
    (is (not (contains? sut/registry "execute")))
    (doseq [k (keys sut/registry)]
      (is (not (re-find #"eval" k))))))

(deftest annotations-are-accurate
  (testing "read ops are read-only and idempotent; create is not read-only"
    (is (true? (:read-only? (get-in sut/registry ["get_user_run" :annotations]))))
    (is (true? (:idempotent? (get-in sut/registry ["get_user_run" :annotations]))))
    (is (false? (:read-only? (get-in sut/registry ["create_user_run" :annotations]))))
    (is (true? (:idempotent? (get-in sut/registry ["create_user_run" :annotations]))))
    (is (true? (:read-only? (get-in sut/registry ["get_observability_health" :annotations]))))
    (is (true? (:read-only? (get-in sut/registry ["list_attempts" :annotations]))))
    (is (true? (:read-only? (get-in sut/registry ["list_node_rollups" :annotations]))))
    (is (true? (:read-only? (get-in sut/registry ["get_run_rollup" :annotations]))))
    (is (true? (:read-only? (get-in sut/registry ["get_user_rollup" :annotations]))))))

;; ---------------------------------------------------------------------------
;; Dispatch behavior
;; ---------------------------------------------------------------------------

(deftest unknown-operation-returns-structured-error
  (let [r (sut/call (test-system {}) "no_such_op" {})]
    (is (not (:ok? r)))
    (is (= :unknown-operation (:code (:error r))))))

(deftest invalid-input-returns-structured-error-without-touching-adapters
  (let [sys (test-system {})]
    (testing "create_user_run with missing request-id"
      (let [r (sut/call sys "create_user_run" {:user-id "u"})]
        (is (not (:ok? r)))
        (is (= :validation (:code (:error r))))
        (is (some? (:details (:error r))))))
    (testing "get_user_run with a non-uuid run-id"
      (let [r (sut/call sys "get_user_run" {:run-id "not-a-uuid"})]
        (is (not (:ok? r)))
        (is (= :validation (:code (:error r))))))
    (testing "list_attempts with invalid limit"
      (let [r (sut/call sys "list_attempts" {:run-id run-id-str :limit -5})]
        (is (not (:ok? r)))
        (is (= :validation (:code (:error r))))))))

(deftest create-user-run-round-trip-through-registry
  (let [sys (test-system)
        r (sut/call sys "create_user_run" {:user-id "user-1" :request-id "req-1"})]
    (testing "create succeeds"
      (is (:ok? r))
      (is (:created? (:result r))))
    (testing "get_user_run finds the created run"
      (let [g (sut/call sys "get_user_run" {:run-id (:run-id (:run (:result r)))})]
        (is (:ok? g))
        (is (= "user-1" (:user-id (:result g))))))))

(deftest create-user-run-idempotency-through-registry
  (let [sys (test-system)]
    (sut/call sys "create_user_run" {:user-id "u" :request-id "r"})
    (let [r2 (sut/call sys "create_user_run" {:user-id "u" :request-id "r"})]
      (is (:ok? r2))
      (is (false? (:created? (:result r2)))))))

(deftest read-operations-against-fake-data
  (let [sys (test-system
             {:run-rollups {run-id-str {:run-id run-id-str :gross-spend-usd 3.0}}
              :node-rollups {run-id-str [{:run-id run-id-str :node-id "n1"}]}
              :user-rollups {"u1|2026-11-12T10:00:00Z"
                             {:user-id "u1"
                              :period-start (Instant/parse "2026-11-12T10:00:00Z")}}
              :attempts {run-id-str [{:id 1 :run-id run-id-str :status :started}]}})]
    (testing "get_run_rollup"
      (let [r (sut/call sys "get_run_rollup" {:run-id run-id-str})]
        (is (:ok? r))
        (is (= 3.0 (:gross-spend-usd (:result r))))))
    (testing "list_node_rollups"
      (let [r (sut/call sys "list_node_rollups" {:run-id run-id-str})]
        (is (:ok? r))
        (is (= ["n1"] (mapv :node-id (:items (:result r)))))))
    (testing "get_user_rollup"
      (let [r (sut/call sys "get_user_rollup"
                        {:user-id "u1"
                         :period-start (Instant/parse "2026-11-12T10:00:00Z")})]
        (is (:ok? r))
        (is (= "u1" (:user-id (:result r))))))
    (testing "list_attempts"
      (let [r (sut/call sys "list_attempts" {:run-id run-id-str})]
        (is (:ok? r))
        (is (= [1] (mapv :id (:items (:result r)))))))))

(deftest get-observability-health-result-conforms-to-schema
  (testing "the health handler result conforms to HealthResult, including enum state"
    ;; Regression: the live Streams state is a Java KafkaStreams$State enum but
    ;; HealthResult requires a keyword :state, and the consumer :status must be
    ;; one of :ok/:error/:disabled.  A non-conforming result made the MCP
    ;; handler return "handler returned invalid result".
    (let [sys {:config {}
               :datasource nil
               :offset-store nil
               :state (fn [] org.apache.kafka.streams.KafkaStreams$State/RUNNING)}
          r (sut/call sys "get_observability_health" {})]
      (is (:ok? r))
      (is (m/validate sut/HealthResult (:result r))
          (str "health result must conform: " (pr-str (m/explain sut/HealthResult (:result r)))))
      (is (= :running (get-in r [:result :streams :state]))
          "the Java RUNNING enum must be normalized to :running")
      (is (keyword? (get-in r [:result :streams :state]))))))

(deftest get-observability-health-result-conforms-when-rebalancing
  (testing "a REBALANCING Streams yields a conforming result with :error streams"
    (let [sys {:config {}
               :datasource nil
               :offset-store nil
               :state (fn [] org.apache.kafka.streams.KafkaStreams$State/REBALANCING)}
          r (sut/call sys "get_observability_health" {})]
      (is (:ok? r))
      (is (m/validate sut/HealthResult (:result r)))
      (is (= :error (get-in r [:result :streams :status])))
      (is (= :rebalancing (get-in r [:result :streams :state]))))))

(deftest json-schemas-are-valid-json-encodable
  (testing "generated JSON Schema maps are JSON-encodable for all seven ops"
    (let [schemas (sut/json-schemas)]
      (is (= 7 (count schemas)))
      (doseq [[name {:keys [input-schema output-schema]}] schemas]
        (is (map? input-schema) (str name " input-schema"))
        (is (map? output-schema) (str name " output-schema"))
        ;; must survive a JSON round-trip
        (is (map? (json/read-str (json/write-str input-schema)))
            (str name " input-schema json"))
        (is (map? (json/read-str (json/write-str output-schema)))
            (str name " output-schema json")))
      (testing "create_user_run inputSchema has required user_id and request_id"
        (let [is (:input-schema (get schemas "create_user_run"))]
          (is (contains? (set (:required is)) :user-id))
          (is (contains? (set (:required is)) :request-id)))))))
