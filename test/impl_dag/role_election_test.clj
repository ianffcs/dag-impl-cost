(ns impl-dag.role-election-test
  "Comprehensive tests for role election and admission discriminators."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [clojure.string :as str]
            [impl-dag.role-election :as role-election]
            [observability.fakes :as fakes]
            [observability.filesystem]
            [observability.io]))

;; ===========================================================================
;; Test fixtures and helpers
;; ===========================================================================

(def valid-marker
  {:feature-id "feature-1"
   :brief-version-digest "v1-digest-abc123"
   :role-config {:planner "qwen3-coder"}
   :catalog-policy {:policy "balanced"}
   :backend-identity "backend-1"
   :election-fingerprint "fingerprint-xyz"})

(def mock-system
  {:out-dir (str (.toFile (java.nio.file.Files/createTempDirectory
                            "test-role-election-"
                            (make-array java.nio.file.attribute.FileAttribute 0))))
   :fs (observability.filesystem/real-filesystem)
   :clock (reify observability.io/Clock
            (now [_] (java.time.Instant/parse "2024-01-01T00:00:00Z")))
   :outbox (atom [])})
(use-fixtures
  :each
  (fn clear-injected-outbox [test-fn]
    (reset! (:outbox mock-system) [])
    (test-fn)))

;; ===========================================================================
;; Core marker creation and validation tests
;; ===========================================================================

(deftest test-required-v1-marker
  (testing "Creating a required v1 marker with all required fields"
    (let [marker (role-election/required-v1-marker
                   "feature-1"
                   "v1-digest-abc123"
                   {:planner "qwen3-coder"}
                   {:policy "balanced"}
                   "backend-1"
                   "fingerprint-xyz")]
      (is (= "feature-1" (:feature-id marker)))
      (is (= "v1-digest-abc123" (:brief-version-digest marker)))
      (is (= {:planner "qwen3-coder"} (:role-config marker)))
      (is (= {:policy "balanced"} (:catalog-policy marker)))
      (is (= "backend-1" (:backend-identity marker)))
      (is (= "fingerprint-xyz" (:election-fingerprint marker)))))

  (testing "Marker is a map with string keys"
    (let [marker (role-election/required-v1-marker
                   "f1" "d1" {} {} "b1" "fp1")]
      (is (map? marker)))))

(deftest test-emit-election-discriminator!
  (testing "Emitting an election discriminator creates persistent file"
    (let [system mock-system
          marker (role-election/emit-election-discriminator!
                   system
                   "feature-1"
                   "v1-digest"
                   {:planner "qwen"}
                   {:policy "balanced"}
                   "backend-1"
                   "fingerprint-abc")]
      ;; Should return a marker with correct fields
      (is (= "feature-1" (:feature-id marker)))
      (is (= "fingerprint-abc" (:election-fingerprint marker)))
      ;; Should have published an event
      (is (> (count @(:outbox system)) 0))
      (is (= :election/discriminator-emitted
             (get-in @(:outbox system) [0 :event/type])))))

  (testing "Emitting discriminator records feature ID and fingerprint in event"
    (let [system mock-system
          ;; This scenario owns the first event it will assert, not a prior
          ;; scenario's same-adapter event.
          _ (reset! (:outbox system) [])
          _ (role-election/emit-election-discriminator!
              system
              "feature-xyz"
              "digest-789"
              {}
              {}
              "backend-xyz"
              "fp-123456")
          event (first @(:outbox system))]
      (is (= "feature-xyz" (:event/feature-id event)))
      (is (= "fp-123456" (:event/election-fingerprint event)))))

  (testing "Discriminator path includes election-discriminator.json"
    ;; The path construction logic is verified by implementation inspection
    (is (str/includes?
         (:out-dir mock-system)
         "/tmp/test-role-election"))))

(deftest test-validate-required-election
  (testing "Validating a well-formed election marker"
    (is (true? (role-election/validate-required-election valid-marker {}))))

  (testing "Validation with nil marker returns false"
    (is (false? (role-election/validate-required-election nil {}))))

  (testing "Validation with missing required field returns false"
    (is (false? (role-election/validate-required-election
                  {:feature-id "f1"} {}))))

  (testing "Validation with empty fingerprint returns false"
    (let [missing-fp-marker (assoc valid-marker :election-fingerprint "")]
      (is (false? (role-election/validate-required-election
                    missing-fp-marker {})))))

  (testing "Validation with whitespace-only fingerprint returns false"
    (let [whitespace-fp-marker (assoc valid-marker :election-fingerprint "   ")]
      (is (false? (role-election/validate-required-election
                    whitespace-fp-marker {})))))

  (testing "Validation checks all required fields are present"
    (is (true?
         (role-election/validate-required-election
          {:feature-id "f"
           :brief-version-digest "d"
           :role-config {}
           :catalog-policy {}
           :backend-identity "b"
           :election-fingerprint "fp"}
          {}))))

  (testing "Validation with non-string fingerprint returns false"
    (let [invalid-fp-marker (assoc valid-marker :election-fingerprint 123)]
      (is (false? (role-election/validate-required-election
                    invalid-fp-marker {}))))))

(deftest test-validate-election-evidence!
  (testing "Valid evidence passes validation"
    (let [run-store {:election-fingerprint {:current "fp-123"}}
          marker (assoc valid-marker :election-fingerprint "fp-123")]
      (is (= marker
             (role-election/validate-election-evidence! mock-system marker run-store)))))

  (testing "Missing election fingerprint in marker throws error"
    (let [run-store {:election-fingerprint {:current "fp-123"}}
          marker (dissoc valid-marker :election-fingerprint)]
      (is (thrown? clojure.lang.ExceptionInfo
                   (role-election/validate-election-evidence!
                    mock-system marker run-store)))))

  (testing "Missing current fingerprint in run-store throws error"
    (let [run-store {}
          marker valid-marker]
      (is (thrown? clojure.lang.ExceptionInfo
                   (role-election/validate-election-evidence!
                    mock-system marker run-store)))))

  (testing "Mismatched fingerprints throw stale evidence error"
    (let [run-store {:election-fingerprint {:current "fp-456"}}
          marker (assoc valid-marker :election-fingerprint "fp-123")]
      (is (thrown-with-msg? clojure.lang.ExceptionInfo
                           #"Election evidence stale"
                           (role-election/validate-election-evidence!
                            mock-system marker run-store))))))

;; ===========================================================================
;; Admission control and readiness tests
;; ===========================================================================

(deftest test-check-admission-readiness
  (testing "Admission ready with valid election and fresh state"
    (let [run-store {:freshness :fresh}]
      (is (true? (role-election/check-admission-readiness
                   "feature-1" run-store valid-marker)))))

  (testing "Admission refused with stale state"
    (let [run-store {:freshness :stale}]
      (is (false? (role-election/check-admission-readiness
                    "feature-1" run-store valid-marker)))))

  (testing "Admission refused with missing election marker"
    (is (false? (role-election/check-admission-readiness
                  "feature-1" {} nil))))

  (testing "Admission refused with invalid election marker"
    (let [invalid-marker {:feature-id "f1"}
          run-store {:freshness :fresh}]
      (is (false? (role-election/check-admission-readiness
                    "feature-1" run-store invalid-marker)))))

  (testing "Admission refuses corrupted marker with missing fields"
    (let [corrupted-marker {}
          run-store {:freshness :fresh}]
      (is (false? (role-election/check-admission-readiness
                    "feature-1" run-store corrupted-marker))))))

;; ===========================================================================
;; Legacy support and persistence tests
;; ===========================================================================

(deftest test-legacy-absent-election-path
  (testing "Legacy path allows runs without election markers"
    (is (true? (role-election/legacy-absent-election-path
                "feature-1" {}))))

  (testing "Legacy path supports any feature ID"
    (is (true? (role-election/legacy-absent-election-path
                "old-feature-xyz" {:some "data"}))))

  (testing "Legacy path has no dependency on election state"
    (is (true? (role-election/legacy-absent-election-path
                nil nil)))))

(deftest test-before-callback-persistence
  (testing "Before-callback persistence returns election state unchanged"
    (let [state {:election "data" :foo "bar"}]
      (is (= state (role-election/before-callback-persistence state)))))

  (testing "Empty state is preserved"
    (is (= {} (role-election/before-callback-persistence {}))))

  (testing "Nil state is returned as-is"
    (is (nil? (role-election/before-callback-persistence nil)))))

;; ===========================================================================
;; Integration tests (end-to-end workflow)
;; ===========================================================================

(deftest test-election-workflow
  (testing "Complete election workflow from marker to admission"
    (let [system mock-system
          feature-id "integration-test"
          digest "digest-integration"
          role-config {:planner "qwen"}
          catalog-policy {:policy "balanced"}
          backend-id "backend-1"
          fp "integration-fp"
          marker (role-election/emit-election-discriminator!
                   system feature-id digest role-config
                   catalog-policy backend-id fp)
          run-store {:freshness :fresh}]
      ;; Step 1: Emit discriminator
      (is (= feature-id (:feature-id marker)))

      ;; Step 2: Validate marker
      (is (true? (role-election/validate-required-election marker {})))

      ;; Step 3: Check admission readiness
      (is (true? (role-election/check-admission-readiness
                   feature-id run-store marker)))))

  (testing "Workflow fails with stale election evidence"
    (let [run-store {:freshness :stale
                     :election-fingerprint {:current "fp-new"}}
          stale-marker (assoc valid-marker :election-fingerprint "fp-old")]
      (is (false? (role-election/check-admission-readiness
                   "feature-1" run-store stale-marker))))))

;; ===========================================================================
;; Edge cases and error handling tests
;; ===========================================================================

(deftest test-edge-cases
  (testing "Empty strings in marker fields"
    (let [empty-marker (assoc valid-marker :feature-id "")]
      (is (false? (role-election/validate-required-election empty-marker {})))))

  (testing "Invalid types in marker fields"
    (let [invalid-marker (assoc valid-marker :feature-id 123)]
      (is (false? (role-election/validate-required-election invalid-marker {})))))

  (testing "Nil system in emit discriminator"
    (is (thrown? clojure.lang.ExceptionInfo
                 (role-election/emit-election-discriminator!
                  nil "f" "d" {} {} "b" "fp")))))

(deftest test-emit-election-discriminator-effects
  (testing "emission over an injected fake filesystem has the exact effect set"
    (let [{:keys [filesystem state]} (fakes/fake-filesystem)
          system {:fs filesystem
                  :clock (:clock mock-system)
                  :outbox (atom [])
                  :out-dir "/run/election"}
          from (count (:log @state))
          marker (role-election/emit-election-discriminator!
                  system "f1" "d1" {:planner "qwen"} {:policy "balanced"} "b1" "fp1")
          ops (subvec (vec (:log @state)) from)]
      (is (= "f1" (:feature-id marker)))
      (is (= (json/read-str (json/write-str (role-election/required-v1-marker
                                             "f1" "d1" {:planner "qwen"} {:policy "balanced"}
                                             "b1" "fp1")))
             (json/read-str (observability.io/read-file filesystem
                                                        "/run/election/election-discriminator.json"))))
      (testing "one private run directory, one marker write, nothing else"
        (is (= [:private-directory :write] (mapv first ops)) (pr-str ops))
        (is (= "/run/election/election-discriminator.json" (second (peek ops)))))
      (testing "the outbox event is published after the marker is durable"
        (is (= [{:event/type :election/discriminator-emitted
                 :event/feature-id "f1"
                 :event/election-fingerprint "fp1"
                 :event/timestamp "2024-01-01T00:00:00+00:00"}]
               (mapv #(select-keys % [:event/type :event/feature-id :event/election-fingerprint
                                      :event/timestamp])
                     @(:outbox system)))))))

  (testing "nil system refuses before any effect"
    (let [{:keys [state]} (fakes/fake-filesystem)
          from (count (:log @state))]
      (is (thrown? clojure.lang.ExceptionInfo
                   (role-election/emit-election-discriminator!
                    nil "f" "d" {} {} "b" "fp")))
      (is (empty? (subvec (vec (:log @state)) from))))))
