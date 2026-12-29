(ns impl-dag.org-cost-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.org-cost :as org]))

(def R {:idea "i" :node "n" :models ["a" "b"] :runs 2 :attempts 3
        :input-tokens 10 :output-tokens 2 :elapsed-ms 1500 :output-tokens-per-second 1.3333333333333333
        :repricing {:status :partial :actual-usd 0.5 :premium-usd 3.0 :avoided-usd 2.5
                    :coverage {:priced 1 :total 2} :unpriced [{:id "x" :reason :no-rate}]}
        :matched nil})

(defn- occurrences [s sub] (count (re-seq (re-pattern (java.util.regex.Pattern/quote sub)) s)))

(deftest first-write
  (is (= (str "* Avoided cost\n** COST i/n\n#+BEGIN_COST\nmodels: a, b\nruns: 2\nattempts: 3\n"
              "input_tokens: 10\noutput_tokens: 2\nelapsed_ms: 1500\ntokens_per_second: 1.33\n"
              "spend_usd: 0.5000\npremium_usd: 3.0000\navoided_usd: +2.5000\ncoverage: 1/2 partial\n"
              "matched: none\n#+END_COST\n")
         (org/upsert-cost "" [R]))))

(deftest idempotent
  (doseq [t ["" "* Tasks\n- a\n"]]
    (let [once (org/upsert-cost t [R])]
      (is (= once (org/upsert-cost once [R])) (pr-str t)))))

(deftest notes-survive-a-changed-row
  (let [once (org/upsert-cost "" [R])
        noted (-> once
                  (str/replace "** COST i/n\n" "** COST i/n\npre note\n")
                  (str/replace "#+END_COST\n" "#+END_COST\nmy note\n"))
        out (org/upsert-cost noted [(assoc R :runs 5)])]
    (is (str/includes? out "runs: 5"))
    (is (not (str/includes? out "runs: 2")))
    (is (str/includes? out "** COST i/n\npre note\n#+BEGIN_COST"))
    (is (str/includes? out "#+END_COST\nmy note\n"))
    (is (= 1 (occurrences out "** COST i/n")))))

(deftest text-outside-the-section-is-untouched
  (let [with-done (str (org/upsert-cost "* Tasks\n- a\n" [R]) "* Done\n- old\n")
        out (org/upsert-cost with-done [R (assoc R :node "m")])]
    (is (str/starts-with? out "* Tasks\n- a\n* Avoided cost\n"))
    (is (str/ends-with? out "** COST i/m\n#+BEGIN_COST\nmodels: a, b\nruns: 2\nattempts: 3\ninput_tokens: 10\noutput_tokens: 2\nelapsed_ms: 1500\ntokens_per_second: 1.33\nspend_usd: 0.5000\npremium_usd: 3.0000\navoided_usd: +2.5000\ncoverage: 1/2 partial\nmatched: none\n#+END_COST\n* Done\n- old\n"))))

(deftest rows-in-order-and-unknowns
  (let [out (org/upsert-cost "" [R (assoc R :node "m" :runs nil :elapsed-ms nil
                                          :output-tokens-per-second nil
                                          :repricing (assoc (:repricing R) :avoided-usd -1))])]
    (testing "input order"
      (is (< (str/index-of out "** COST i/n") (str/index-of out "** COST i/m"))))
    (testing "nil renders as a dash; negative avoided keeps its sign"
      (is (str/includes? out "runs: —"))
      (is (str/includes? out "elapsed_ms: —"))
      (is (str/includes? out "tokens_per_second: —"))
      (is (str/includes? out "avoided_usd: -1.0000")))))

(deftest bounds-are-written-to-the-block
  (let [bounded (assoc-in R [:repricing :bounds] {:actual :upper :avoided :lower})
        once (org/upsert-cost (org/upsert-cost "" [R]) [bounded])]
    (is (str/includes? once (str "spend_usd: 0.5000\npremium_usd: 3.0000\navoided_usd: +2.5000\n"
                                 "coverage: 1/2 partial\n"
                                 "precision: spend upper_bound, avoided lower_bound\nmatched: none\n")))
    (is (= 1 (occurrences once "precision:")))
    (is (= once (org/upsert-cost once [bounded])))))
