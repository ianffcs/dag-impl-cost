(ns impl-dag.pass-worker-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.pass-worker :as pass-worker]))

(deftest distill-invokes-injected-worker-and-validates-markdown
  (let [received (atom nil)
        worker (fn [prompt model resume json-path log-path]
                 (reset! received [prompt model resume json-path log-path])
                 {:exit-code 0 :markdown "# Summary\n\nEvidence: build passed."})
        result (pass-worker/distill {:model "m"} worker
                                    {:evidence [{:id "build" :text "build passed"}]}
                                    "/attempt")]
    (is (= "m" (second @received)))
    (is (nil? (nth @received 2)))
    (is (= "/attempt/distillation.json" (nth @received 3)))
    (is (= "/attempt/distillation.log" (nth @received 4)))
    (is (= "# Summary\n\nEvidence: build passed." (:markdown result)))
    (is (= ["build"] (:evidence-ids result))))
  (testing "rejects empty, unbounded, and non-Markdown worker output"
    (doseq [output ["" (apply str (repeat (inc pass-worker/max-markdown-chars) "x"))
                    "```\nnot markdown" "# Summary\n\u0000bad"]]
      (is (thrown? clojure.lang.ExceptionInfo
                   (pass-worker/distill {} (fn [& _] {:exit-code 0 :markdown output})
                                        {:evidence []} "/attempt"))))))

(deftest diagnose-is-evidence-grounded-and-conservative
  (let [worker (fn [_ _ _ _ _]
                 {:exit-code 0
                  :markdown "# Diagnosis\n\nCause: producer-a\nEvidence: ev-1\nConfidence: medium"})
        request {:failure "acceptance failed"
                 :evidence [{:id "ev-1" :producer "producer-a" :text "output omitted"}
                           {:id "ev-2" :producer "producer-b" :text "unrelated"}]}
        result (pass-worker/diagnose {} worker request "/attempt")]
    (is (= ["producer-a"] (:causes result)))
    (is (= ["ev-1"] (:evidence-ids result)))
    (is (= :medium (:confidence result))))
  (testing "unsupported attribution remains unresolved"
    (let [result (pass-worker/diagnose {} (fn [& _]
                                           {:exit-code 0
                                            :markdown "# Diagnosis\n\nCause: other\nEvidence: missing\nConfidence: high"})
                                        {:failure "failed" :evidence []} "/attempt")]
      (is (= [] (:causes result)))
      (is (= :unattributed (:confidence result))))))
