(ns impl-dag.judgment-cascade-test
  "Offline tests for the settled judgment cascade: tier ordering and evidence,
  endpoint resolution against env, and accept/escalate thresholds.  No
  process, network, or paid model is touched."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.judgment-cascade :as cascade]))

(deftest tiers-are-the-settled-measured-cascade
  (testing "six tiers, cheapest first, in the measured order"
    (is (= ["L0" "L1" "L2" "L3" "L4" "L5"] (mapv :level cascade/tiers)))
    (is (= [:rules :screen :mid :authority :batch :remote] (mapv :role cascade/tiers))))
  (testing "every model tier carries its measured evidence"
    (doseq [tier (filter :model cascade/tiers)]
      (is (string? (:accuracy tier)) (str (:level tier) " needs measured accuracy"))
      (is (number? (:p50-ms tier)) (str (:level tier) " needs measured p50"))))
  (testing "the settled models"
    (is (= "tev1:0.8b" (:model (nth cascade/tiers 1))))
    (is (= "tev1:4b" (:model (nth cascade/tiers 2))))
    (is (= "kev-4b-mlx-8bit" (:model (nth cascade/tiers 3))))
    (is (= "pplx-decider:flash" (:model (nth cascade/tiers 4))))))

(deftest endpoints-resolve-against-env
  (testing "defaults point at loopback on the measured ports"
    (let [chain (cascade/cascade {})]
      (is (= "http://127.0.0.1:11434/v1/systemone" (:endpoint (nth chain 1))))
      (is (= "http://127.0.0.1:11434/v1/systemone" (:endpoint (nth chain 2))))
      (is (= "http://127.0.0.1:8009/v1/systemone" (:endpoint (nth chain 3))))
      (is (= "http://127.0.0.1:11435/v1/systemone" (:endpoint (nth chain 4))))))
  (testing "host settings repoint the G15 and Mac tiers independently"
    (let [env {"JUDGMENT_CASCADE_G15_HOST" "10.222.0.15"
               "JUDGMENT_CASCADE_MAC_HOST" "10.222.0.17"}
          chain (cascade/cascade env)]
      (is (= "http://10.222.0.15:11434/v1/systemone" (:endpoint (nth chain 2))))
      (is (= "http://10.222.0.17:8009/v1/systemone" (:endpoint (nth chain 3))))))
  (testing "empty settings fall back to loopback"
    (is (= "http://127.0.0.1:11434/v1/systemone"
           (:endpoint (cascade/tier-by-role {"JUDGMENT_CASCADE_G15_HOST" ""} :screen)))))
  (testing "rules and remote tiers have no HTTP endpoint"
    (let [chain (cascade/cascade {})]
      (is (nil? (:endpoint (first chain))))
      (is (nil? (:endpoint (last chain)))))
    (is (= ["L1" "L2" "L3" "L4"] (mapv :level (cascade/http-tiers {}))))))

(deftest evaluation-accepts-confidence-above-threshold-and-escalates-below
  (let [screen (nth cascade/tiers 1)
        mid (nth cascade/tiers 2)
        authority (nth cascade/tiers 3)]
    (testing "screens honor only high-confidence verdicts"
      (is (= :accept (cascade/evaluate screen 0.90)))
      (is (= :escalate (cascade/evaluate screen 0.899))))
    (testing "the mid tier threshold sits above its measured misses (0.44-0.54)"
      (is (= :accept (cascade/evaluate mid 0.60)))
      (doseq [miss-confidence [0.44 0.48 0.54]]
        (is (= :escalate (cascade/evaluate mid miss-confidence)))))
    (testing "the authority threshold catches its measured 0.74 miss"
      (is (= :escalate (cascade/evaluate authority 0.74)))
      (is (= :accept (cascade/evaluate authority 0.95))))
    (testing "an unscorable answer always escalates"
      (doseq [tier [screen mid authority]]
        (is (= :escalate (cascade/evaluate tier nil)))))
    (testing "terminal tiers always accept"
      (doseq [tier [(first cascade/tiers) (nth cascade/tiers 4) (last cascade/tiers)]]
        (is (= :accept (cascade/evaluate tier nil)))
        (is (= :accept (cascade/evaluate tier 0.01)))))))

(deftest tier-lookup-by-role
  (testing "roles resolve to their tiers"
    (is (= "L1" (:level (cascade/tier-by-role {} :screen))))
    (is (= "L5" (:level (cascade/tier-by-role {} :remote)))))
  (testing "unknown roles answer nil"
    (is (nil? (cascade/tier-by-role {} :nope)))))

(deftest effective-cascade-only-cascades-when-more-than-one-tier-is-available
  (let [env {"JUDGMENT_CASCADE_G15_HOST" "10.222.0.15"}]
    (testing "two or more tiers keep their thresholds and order, except the last"
      (let [chain (cascade/effective-cascade env #{"L3" "L1" "L5"})]
        (is (= ["L1" "L3" "L5"] (mapv :level chain)))
        (is (= 0.90 (:threshold (first chain))))
        (is (= "http://10.222.0.15:11434/v1/systemone" (:endpoint (first chain))))))
    (testing "the last available tier is terminal: its threshold is stripped"
      (let [chain (cascade/effective-cascade env #{"L1" "L3"})]
        (is (= ["L1" "L3"] (mapv :level chain)))
        (is (= 0.90 (:threshold (first chain))))
        (is (nil? (:threshold (second chain))))
        (is (= :escalate (cascade/evaluate (first chain) 0.50)))
        (is (= :accept (cascade/evaluate (second chain) 0.50)))
        (is (= :accept (cascade/evaluate (second chain) nil)))))
    (testing "a single available tier is terminal: no threshold, always accepts"
      (let [chain (cascade/effective-cascade env #{"L1"})]
        (is (= ["L1"] (mapv :level chain)))
        (is (nil? (:threshold (first chain))))
        (is (= :accept (cascade/evaluate (first chain) 0.01)))
        (is (= :accept (cascade/evaluate (first chain) nil)))))
    (testing "no available tiers is an empty chain"
      (is (= [] (cascade/effective-cascade env #{}))))))
