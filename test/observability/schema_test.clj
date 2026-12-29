(ns observability.schema-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [malli.core :as m]
            [observability.boundary :as boundary]
            [observability.schema :as schema]))

;; ---------------------------------------------------------------------------
;; Config schema
;; ---------------------------------------------------------------------------

(deftest config-valid
  (testing "valid Config passes validation"
    (let [cfg {:kafka/bootstrap-servers "localhost:9092"
               :schema-registry/url "http://schema-registry:18081"
               :jdbc/url "jdbc:postgresql://localhost:5432/db"
               :topics {:user-events "user_events"
                        :audit-log "audit_log"}
               :outbox/path "/var/outbox"}]
      (is (m/validate schema/Config cfg))
      (is (= {:ok? true :value cfg}
             (boundary/validate schema/Config cfg))))))

(deftest config-invalid
  (testing "Config with blank bootstrap-servers is rejected"
    (let [cfg {:kafka/bootstrap-servers ""
               :schema-registry/url "http://registry:18081"
               :jdbc/url "jdbc:postgresql://localhost:5432/db"
               :topics {:user-events "user_events"}
               :outbox/path "/var/outbox"}]
      (is (not (m/validate schema/Config cfg)))
      (let [result (boundary/validate schema/Config cfg)]
        (is (false? (:ok? result)))
        (is (map? (:errors result))))))

  (testing "Config with non-http schema-registry URL is rejected"
    (let [cfg {:kafka/bootstrap-servers "localhost:9092"
               :schema-registry/url "ftp://registry:18081"
               :jdbc/url "jdbc:postgresql://localhost:5432/db"
               :topics {:user-events "user_events"}
               :outbox/path "/var/outbox"}]
      (is (not (m/validate schema/Config cfg)))))

  (testing "Config with non-jdbc URL is rejected"
    (let [cfg {:kafka/bootstrap-servers "localhost:9092"
               :schema-registry/url "http://registry:18081"
               :jdbc/url "postgresql://localhost:5432/db"
               :topics {:user-events "user_events"}
               :outbox/path "/var/outbox"}]
      (is (not (m/validate schema/Config cfg)))))

  (testing "Config with blank topic value is rejected"
    (let [cfg {:kafka/bootstrap-servers "localhost:9092"
               :schema-registry/url "http://registry:18081"
               :jdbc/url "jdbc:postgresql://localhost:5432/db"
               :topics {:user-events ""}
               :outbox/path "/var/outbox"}]
      (is (not (m/validate schema/Config cfg))))))

;; ---------------------------------------------------------------------------
;; UserRun schema
;; ---------------------------------------------------------------------------

(deftest user-run-valid
  (testing "valid UserRun passes validation"
    (let [run {:schema-version 1
               :run-id #uuid "550e8400-e29b-41d4-a716-446655440000"
               :user-id "user-abc"
               :request-id "req-123"
               :created-at (java.util.Date.)
               :status :created}]
      (is (m/validate schema/UserRun run))
      (is (= {:ok? true :value run}
             (boundary/validate schema/UserRun run))))))

(deftest user-run-invalid
  (testing "UserRun with wrong schema-version is rejected"
    (let [run {:schema-version 2
               :run-id #uuid "550e8400-e29b-41d4-a716-446655440000"
               :user-id "user-abc"
               :request-id "req-123"
               :created-at (java.util.Date.)
               :status :created}]
      (is (not (m/validate schema/UserRun run)))))

  (testing "UserRun with invalid status is rejected"
    (let [run {:schema-version 1
               :run-id #uuid "550e8400-e29b-41d4-a716-446655440000"
               :user-id "user-abc"
               :request-id "req-123"
               :created-at (java.util.Date.)
               :status :invalid}]
      (is (not (m/validate schema/UserRun run)))))

  (testing "UserRun with blank user-id is rejected"
    (let [run {:schema-version 1
               :run-id #uuid "550e8400-e29b-41d4-a716-446655440000"
               :user-id ""
               :request-id "req-123"
               :created-at (java.util.Date.)
               :status :created}]
      (is (not (m/validate schema/UserRun run)))))

  (testing "UserRun with non-uuid run-id is rejected"
    (let [run {:schema-version 1
               :run-id "not-a-uuid"
               :user-id "user-abc"
               :request-id "req-123"
               :created-at (java.util.Date.)
               :status :created}]
      (is (not (m/validate schema/UserRun run))))))

;; ---------------------------------------------------------------------------
;; CreateUserRunInput schema
;; ---------------------------------------------------------------------------

(deftest create-user-run-input-valid
  (testing "valid CreateUserRunInput passes validation"
    (let [input {:user-id "user-abc"
                 :request-id "req-123"}]
      (is (m/validate schema/CreateUserRunInput input)))))

(deftest create-user-run-input-invalid
  (testing "CreateUserRunInput with blank user-id is rejected"
    (is (not (m/validate schema/CreateUserRunInput
                         {:user-id "" :request-id "req-123"}))))

  (testing "CreateUserRunInput with missing request-id is rejected"
    (is (not (m/validate schema/CreateUserRunInput
                         {:user-id "user-abc"})))))

;; ---------------------------------------------------------------------------
;; Decode / coercion
;; ---------------------------------------------------------------------------

(deftest decode-coerces-string-to-uuid
  (testing "decode coerces string run-id to uuid"
    (let [input {:run-id "550e8400-e29b-41d4-a716-446655440000"
                 :user-id "user-abc"
                 :request-id "req-123"
                 :created-at "2026-11-10T12:00:00Z"
                 :status "created"
                 :schema-version 1}
          result (boundary/decode schema/UserRun input)]
      (is (:ok? result))
      (is (uuid? (get-in result [:value :run-id]))))))

(deftest decode-coerces-string-to-inst
  (testing "decode coerces ISO-8601 string to inst"
    (let [input {:run-id "550e8400-e29b-41d4-a716-446655440000"
                 :user-id "user-abc"
                 :request-id "req-123"
                 :created-at "2026-11-10T12:00:00Z"
                 :status "created"
                 :schema-version 1}
          result (boundary/decode schema/UserRun input)]
      (is (:ok? result))
      (is (instance? java.util.Date (get-in result [:value :created-at]))))))

(deftest decode-coerces-string-to-keyword
  (testing "decode coerces string status to keyword"
    (let [input {:run-id "550e8400-e29b-41d4-a716-446655440000"
                 :user-id "user-abc"
                 :request-id "req-123"
                 :created-at "2026-11-10T12:00:00Z"
                 :status "created"
                 :schema-version 1}
          result (boundary/decode schema/UserRun input)]
      (is (:ok? result))
      (is (= :created (get-in result [:value :status]))))))

(deftest decode-handles-snake-case-keys
  (testing "decode accepts snake_case keys (run_id)"
    (let [input {:run_id "550e8400-e29b-41d4-a716-446655440000"
                 :user_id "user-abc"
                 :request_id "req-123"
                 :created_at "2026-11-10T12:00:00Z"
                 :status "created"
                 :schema_version 1}
          result (boundary/decode schema/UserRun input)]
      (is (:ok? result))
      (is (uuid? (get-in result [:value :run-id]))))))

(deftest decode-handles-kebab-case-keys
  (testing "decode accepts kebab-case keys (run-id)"
    (let [input {:run-id "550e8400-e29b-41d4-a716-446655440000"
                 :user-id "user-abc"
                 :request-id "req-123"
                 :created-at "2026-11-10T12:00:00Z"
                 :status "created"
                 :schema-version 1}
          result (boundary/decode schema/UserRun input)]
      (is (:ok? result))
      (is (uuid? (get-in result [:value :run-id]))))))

(deftest decode-rejects-invalid-input
  (testing "decode returns errors for invalid input"
    (let [input {:run-id "not-a-uuid"
                 :user-id ""
                 :request-id "req-123"
                 :created-at "2026-11-10T12:00:00Z"
                 :status "created"
                 :schema-version 1}
          result (boundary/decode schema/UserRun input)]
      (is (false? (:ok? result)))
      (is (map? (:errors result))))))

;; ---------------------------------------------------------------------------
;; Error shape
;; ---------------------------------------------------------------------------

(deftest humanized-error-shape
  (testing "humanized error map has expected shape"
    (let [input {:user-id ""
                 :request-id "req-123"}
          result (boundary/validate schema/CreateUserRunInput input)]
      (is (false? (:ok? result)))
      (let [errors (:errors result)]
        (is (map? errors))
        ;; Should mention the invalid field
        (is (or (contains? errors :user-id)
                (some #(str/includes? (str %) "user-id") (keys errors))
                (some #(str/includes? (str %) "user-id") (vals errors))))))))
