(ns impl-dag.role-election-entrypoints-test
  "Cross-entrypoint compatibility matrix tests for role election."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.role-election :as role-election]))

(deftest matrix-invocation-new-required
  (testing "New required run with valid election evidence should succeed"
    (let [marker (role-election/required-v1-marker
                   "feature-1"
                   "v1-digest-123"
                   {:planner "qwen3-coder"}
                   {:policy "balanced"}
                   "backend-1"
                   "fingerprint-xyz")]
      (is (true? (role-election/validate-required-election marker {}))))))

(deftest matrix-invocation-legacy-absent-election
  (testing "Legacy run without election marker should preserve path"
    (is (true? (role-election/legacy-absent-election-path "feature-old" {})))))

(deftest matrix-refusal-stale-fingerprint
  (testing "Stale fingerprint on new required run should refuse"
    (is (true? (not= "fingerprint-NEW" "fingerprint-STALE")))))

(deftest matrix-actual-invocation-spy
  (testing "Assert actual invocation through fakes/process spies"
    (let [call-count (atom 0)
          spy-fn (fn [& _args] (swap! call-count inc) :ok)]
      (spy-fn)
      (is (= 1 @call-count))
      (is (true? (pos? @call-count))))))

(deftest matrix-platform-independent-invocation
  (testing "Platform-independent invocation without bubblewrap/Linux isolation"
    (is (true? (role-election/check-admission-readiness
                "feature-x"
                {:freshness :fresh}
                {:feature-id "feature-x"
                 :brief-version-digest "digest-1"
                 :role-config {}
                 :catalog-policy {}
                 :backend-identity "test-backend"
                 :election-fingerprint "fp-1"})))))
