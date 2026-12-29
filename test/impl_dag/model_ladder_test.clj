(ns impl-dag.model-ladder-test
  "Tests for the model ladder alone: prices, price bands, the seeded pick and
  the moves up.  No gate, no store; the router catalog is a fake."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.model-ladder :as ladder]))

(defn- ladder-of
  "Ladder of `priced` ([model usd] pairs, usd nil when unknown), all served,
  with \"verifier\" as the routing's independent verifier."
  [priced options]
  (ladder/build {:fetch (fn [] (mapv first priced)) :env {}}
                {"verification_model" "verifier"
                 "decisions" (into {} (map (fn [[model usd]]
                                             [(str "node-" model)
                                              {"exec_model" model "cost_estimate" {"usd" usd}}]))
                                   priced)}
                (merge {:price-band 0.10} options)))

(defn- tier-heads [l]
  (mapv #(ladder/tier-head l %) (range (ladder/tier-count l))))

;; ---------------------------------------------------------------------------
;; cheapest-rewriter-model

(deftest cheapest-rewriter-model-picks-lowest-usd-served-model
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}
                               "b" {"exec_model" "exec-1" "cost_estimate" {"usd" 0.05}}
                               "c" {"exec_model" "exec-2" "cost_estimate" {"usd" 0.2}}}}
        system {:fetch (fn [] ["exec-1" "exec-0" "exec-2"]) :env {}}
        result (ladder/cheapest-rewriter-model system routing nil)]
    (is (= "exec-1" result) "picks the cheapest served model (0.05 usd)")))

(deftest cheapest-rewriter-model-skips-unserved-ids
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}
                               "b" {"exec_model" "exec-1" "cost_estimate" {"usd" 0.05}}
                               "c" {"exec_model" "exec-2" "cost_estimate" {"usd" 0.2}}}}
        ;; only exec-0 and exec-2 are served
        system {:fetch (fn [] ["exec-0" "exec-2"]) :env {}}
        result (ladder/cheapest-rewriter-model system routing nil)]
    (is (= "exec-0" result) "skips unserved exec-1, picks exec-0 (0.1 usd)")))

(deftest cheapest-rewriter-model-explicit-wins
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}}}
        system {:fetch (fn [] ["exec-0"]) :env {}}
        result (ladder/cheapest-rewriter-model system routing "explicit-model")]
    (is (= "explicit-model" result) "explicit non-blank model is returned as-is")))

(deftest cheapest-rewriter-model-falls-back-to-default-when-nothing-served
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}}}
        system {:fetch (fn [] []) :env {}}
        result (ladder/cheapest-rewriter-model system routing nil)]
    (is (= ladder/default-split-model result) "falls back to default-split-model when selectable is empty")))

(deftest cheapest-rewriter-model-falls-back-when-no-fetch-or-env
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}}}
        system {}
        result (ladder/cheapest-rewriter-model system routing nil)]
    (is (= ladder/default-split-model result) "falls back to default-split-model when system has no :fetch or :env")))

(deftest cheapest-rewriter-model-empty-routing-falls-back-to-default
  (let [routing {"decisions" {}}
        system {:fetch (fn [] ["exec-0"]) :env {}}
        result (ladder/cheapest-rewriter-model system routing nil)]
    (is (= ladder/default-split-model result) "falls back to default-split-model when routing has no decisions")))

(deftest cheapest-rewriter-model-falls-back-when-catalog-unreadable
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}}}
        system {:fetch (fn [] (throw (ex-info "cannot read small-router catalog: HTTP 401" {}))) :env {}}]
    (is (= ladder/default-split-model (ladder/cheapest-rewriter-model system routing nil))
        "an unreadable catalog falls back instead of aborting the gate")))

(deftest cheapest-rewriter-model-does-not-fetch-without-candidates
  (let [fetched (atom 0)
        system {:fetch (fn [] (swap! fetched inc) ["exec-0"]) :env {}}]
    (is (= ladder/default-split-model (ladder/cheapest-rewriter-model system {"decisions" {}} nil)))
    (is (zero? @fetched) "no candidates means no catalog round-trip")))

;; ---------------------------------------------------------------------------
;; rewriter-ladder tests
;; ---------------------------------------------------------------------------

(deftest rewriter-ladder-returns-sorted-models
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}
                               "b" {"exec_model" "exec-1" "cost_estimate" {"usd" 0.05}}
                               "c" {"exec_model" "exec-2" "cost_estimate" {"usd" 0.2}}}}
        system {:fetch (fn [] ["exec-1" "exec-0" "exec-2"]) :env {}}
        ladder (ladder/rewriter-ladder system routing nil)]
    (is (= ["exec-1" "exec-0" "exec-2"] ladder) "models sorted by lowest cost")))

(deftest rewriter-ladder-explicit-goes-first
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}
                               "b" {"exec_model" "exec-1" "cost_estimate" {"usd" 0.05}}}}
        system {:fetch (fn [] ["exec-0" "exec-1"]) :env {}}
        ladder (ladder/rewriter-ladder system routing "explicit-model")]
    (is (= "explicit-model" (first ladder)) "explicit model comes first")
    (is (some #(= "exec-1" %) ladder) "routing models still present")
    (is (some #(= "exec-0" %) ladder) "routing models still present")))

(deftest rewriter-ladder-skips-unserved-models
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}
                               "b" {"exec_model" "exec-1" "cost_estimate" {"usd" 0.05}}
                               "c" {"exec_model" "exec-2" "cost_estimate" {"usd" 0.2}}}}
        system {:fetch (fn [] ["exec-0" "exec-2"]) :env {}}
        ladder (ladder/rewriter-ladder system routing nil)]
    (is (= ["exec-0" "exec-2"] ladder) "unserved exec-1 is excluded")))

(deftest rewriter-ladder-explicit-not-duplicated
  (let [routing {"decisions" {"a" {"exec_model" "explicit-model" "cost_estimate" {"usd" 0.1}}}}
        system {:fetch (fn [] ["explicit-model"]) :env {}}
        ladder (ladder/rewriter-ladder system routing "explicit-model")]
    (is (= ["explicit-model"] ladder) "explicit model appears only once, not duplicated")))

(deftest rewriter-ladder-empty-routing-returns-empty
  (let [routing {"decisions" {}}
        system {:fetch (fn [] ["exec-0"]) :env {}}
        ladder (ladder/rewriter-ladder system routing nil)]
    (is (empty? ladder) "no candidates means empty ladder")))

(deftest rewriter-ladder-no-fetch-is-empty
  (let [routing {"decisions" {"a" {"exec_model" "exec-0" "cost_estimate" {"usd" 0.1}}
                               "b" {"exec_model" "exec-1" "cost_estimate" {"usd" 0.05}}}}
        system {}
        ladder (ladder/rewriter-ladder system routing nil)]
    (is (= [] ladder) "without a readable catalog no candidate is known to be served")))

;; ---------------------------------------------------------------------------
;; price-bands / rewriter-bands tests
;; ---------------------------------------------------------------------------

(deftest price-bands-groups-within-band-pct
  (is (= [["a" "b"] ["c"] ["d"]]
         (ladder/price-bands [["c" 0.20] ["a" 0.100] ["b" 0.109] ["d" nil]] 0.10))
      "b is within 10% of a; c starts a new band; unknown price goes last")
  (is (= [["a"] ["b"]] (ladder/price-bands [["a" 0.100] ["b" 0.111]] 0.10))
      "11% above the band minimum starts a new band")
  (is (= [] (ladder/price-bands [] 0.10))))

(deftest price-bands-zero-band-is-one-model-per-tier
  (is (= [["a"] ["b"]] (ladder/price-bands [["a" 0.1] ["b" 0.1001]] 0.0))))

(deftest rewriter-bands-prefers-snapshot-pricing
  (let [routing {"decisions" {"a" {"exec_model" "m1" "cost_estimate" {"usd" 0.01}}
                               "b" {"exec_model" "m2" "cost_estimate" {"usd" 0.50}}
                               "c" {"exec_model" "m3" "cost_estimate" {"usd" 0.02}}}}
        snapshot-prices {"m1" {"input_per_million" 1.0 "output_per_million" 1.0}
                         "m2" {"input_per_million" 1.0 "output_per_million" 1.05}}
        system {:fetch (fn [] ["m1" "m2" "m3"]) :env {}
                :pricing-table (constantly snapshot-prices)}
        {:keys [bands sources]} (ladder/rewriter-bands system routing nil 0.10)]
    (is (= [["m1" "m2"] ["m3"]] bands)
        "snapshot-priced models band together and rank before the estimate-priced one")
    (is (= {"m1" "snapshot" "m2" "snapshot" "m3" "cost_estimate"} sources))))

(deftest rewriter-bands-explicit-pins-tier-zero
  (let [routing {"decisions" {"a" {"exec_model" "m1" "cost_estimate" {"usd" 0.1}}
                               "b" {"exec_model" "m2" "cost_estimate" {"usd" 0.105}}}}
        system {:fetch (fn [] ["m1" "m2"]) :env {}}
        {:keys [bands]} (ladder/rewriter-bands system routing "pinned" 0.10)]
    (is (= [["pinned"] ["m1" "m2"]] bands))))

(deftest rewriter-bands-include-cheap-execution-candidates
  (let [routing {"cheap_execution_candidates" ["m1" "m2" "m3" "m-unserved"]
                 "decisions" {"a" {"exec_model" "m1" "cost_estimate" {"usd" 0.01}}}}
        snapshot-prices {"m1" {"input_per_million" 1.0 "output_per_million" 1.0}
                         "m2" {"input_per_million" 1.0 "output_per_million" 1.05}
                         "m3" {"input_per_million" 2.0 "output_per_million" 2.0}}
        system {:fetch (fn [] ["m1" "m2" "m3"]) :env {}
                :pricing-table (constantly snapshot-prices)}]
    (is (= [["m1" "m2"] ["m3"]] (:bands (ladder/rewriter-bands system routing nil 0.10)))
        "candidates absent from every decision still form ladder bands; unserved ones never do")))

(deftest rewriter-bands-unserved-excluded
  (let [routing {"decisions" {"a" {"exec_model" "m1" "cost_estimate" {"usd" 0.1}}
                               "b" {"exec_model" "m2" "cost_estimate" {"usd" 0.1}}}}
        system {:fetch (fn [] ["m2"]) :env {}}]
    (is (= [["m2"]] (:bands (ladder/rewriter-bands system routing nil 0.10))))))

(deftest band-pick-varies-across-seed-keys
  (let [band ["m-a" "m-b" "m-c"]
        chosen (set (map #(:chosen (ladder/pick-from-band band ["feat" (str "node-" %) 0 0])) (range 30)))]
    (is (< 1 (count chosen)) "different nodes can land on different band members")
    (is (= (ladder/pick-from-band band ["feat" "n" 0 0]) (ladder/pick-from-band band ["feat" "n" 0 0])))))

;; ---------------------------------------------------------------------------
;; ladder operations
;; ---------------------------------------------------------------------------

(deftest escalation-model-never-returns-to-a-left-model
  (let [move (fn [left] (ladder/escalation-model (ladder-of [["a" 0.1] ["b" 0.2]] {}) 1 "a" left))]
    (is (= "b" (move #{})))
    (is (= "a" (move #{"b"})))))

(deftest next-above-moves-one-band-up
  (let [l (ladder-of [["a" 0.1] ["b" 0.105] ["c" 0.2]] {})]
    (is (= "c" (ladder/next-above l "b" #{})))
    (is (nil? (ladder/next-above l "c" #{})) "top band")
    (is (nil? (ladder/next-above l "unknown" #{})) "not on the ladder")))

(deftest unknown-prices-rank-on-the-last-tier
  (let [l (ladder-of [["unknown" nil] ["dear" 9.0] ["cheap" 0.1]] {})]
    (is (= ["cheap" "dear" "unknown"] (tier-heads l)))
    (is (= "cheap" (ladder/cheapest l)))
    (is (= "unknown" (ladder/next-above l "dear" #{})))
    (is (= "unknown" (get (ladder/pick l {:salt "s" :node-id "n" :tier 2 :retries 0})
                          "price_source")))))

(deftest verifier-and-revisor-are-never-on-the-ladder
  (let [priced [["a" 0.1] ["verifier" 0.2] ["revisor" 0.3] ["b" 0.4]]]
    (doseq [options [{:revisor "revisor"}
                     {:revisor "revisor" :pinned "pinned"}
                     {:revisor "revisor" :pinned "verifier"}]
            :let [l (ladder-of priced options)]]
      (is (= ["a" "b"] (vec (remove #{"pinned"} (tier-heads l)))) (pr-str options))
      (is (= "b" (ladder/next-above l "a" #{})) (pr-str options)))))

(deftest a-revisor-that-is-also-the-verifier-builds-a-ladder
  (let [l (ladder-of [["a" 0.1] ["verifier" 0.2] ["b" 0.4]] {:revisor "verifier"})]
    (is (= ["a" "b"] (tier-heads l)))))

(deftest a-pinned-rewriter-is-tier-zero-but-never-an-exec-model
  (let [l (ladder-of [["a" 0.1] ["b" 0.2]] {:pinned "pinned"})]
    (is (= ["pinned" "a" "b"] (tier-heads l)))
    (is (nil? (ladder/next-above l "pinned" #{})) "not on the exec ladder")
    (is (= "pinned" (ladder/escalation-model l 1 "pinned" #{})) "off the exec ladder: no move")
    (is (= "b" (ladder/escalation-model l 2 "a" #{})))))

(deftest escalation-model-never-lowers-the-node
  (let [l (ladder-of [["a" 0.1] ["b" 0.2] ["c" 0.3]] {})]
    (is (= "c" (ladder/escalation-model l 1 "c" #{})))
    (is (= "elsewhere" (ladder/escalation-model l 1 "elsewhere" #{}))))
  (testing "a dear model pinned at tier 0 keeps its real rank"
    (let [l (ladder-of [["a" 0.1] ["b" 0.2] ["c" 0.3]] {:pinned "c"})]
      (is (= ["c" "a" "b"] (tier-heads l)))
      (is (= "c" (ladder/escalation-model l 1 "c" #{}))))))

(deftest next-above-skips-left-models
  (let [l (ladder-of [["a" 0.1] ["b" 0.2] ["c" 0.3]] {})]
    (is (= "c" (ladder/next-above l "a" #{"b"})))
    (is (= "b" (ladder/next-above l "a" #{"a"})) "the current model still marks the rung")
    (is (nil? (ladder/next-above l "a" #{"b" "c"})))))

(deftest left-prices-keep-a-left-model-in-rank
  (let [priced [["a" 0.1] ["left" nil] ["b" 0.5]]]
    (is (= ["a" "b" "left"] (tier-heads (ladder-of priced {}))))
    (is (= ["a" "left" "b"] (tier-heads (ladder-of priced {:left-prices {"left" 0.3}}))))))

(deftest pick-records-the-seeded-choice
  (let [l (ladder-of [["a" 0.1] ["b" 0.105] ["c" 0.2]] {})
        at (fn [tier] (ladder/pick l {:salt "feat" :node-id "n" :tier tier :retries 0}))
        {:keys [seed chosen]} (ladder/pick-from-band ["a" "b"] ["feat" "n" 0 0])]
    (is (= {"tier" 0 "band" ["a" "b"] "band_pct" 0.10 "seed" seed "chosen" chosen
            "price_source" "cost_estimate"}
           (at 0)))
    (is (= "c" (get (at 1) "chosen")))
    (is (nil? (at 2)) "above the top tier")))
