(ns impl-dag.decision-contract-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [impl-dag.decision-backends :as backends]
            [impl-dag.decision-contract :as c]
            [impl-dag.kev :as kev]
            [impl-dag.questions :as q]))

(deftest corpus
  (let [{:strs [request results]} (json/read-str (slurp (io/resource "contracts/decision/fixtures.json")))]
    (is (= (set (keys c/reasons)) (set (map #(get % "status") results))))
    (doseq [answer results]
      (is (= answer (backends/decide {:decision-contracts {:judgment (c/fixture answer)}} request))))
    (doseq [bad [(assoc (first results) "request_id" "wrong")
                 (assoc (second results) "action" {"choice" "parallel"})
                 (dissoc (first results) "action")
                 (assoc (first results) "scores" {"score" 1})
                 (assoc (first results) "extra" true)]]
      (is (not (c/valid-result? request bad))))
    (is (thrown? clojure.lang.ExceptionInfo (c/validate! (assoc-in request ["context" "cap"] 9))))))

(deftest interchangeable
  (let [req (c/request "node_action" "r" 2000 {"questions" {"q" {"criteria" {"run" "ok"}}}})
        answer {"answers" {"q" "run"}}
        system {:decision-backends {:judgment (constantly answer)}}
        run #(get (q/decide % req) "action")]
    (is (= {"q" "run"} (run system)
           (run {:decision-contracts {:judgment (c/fixture (backends/decide system req))}})))
    (with-redefs [kev/invoke (fn [_ budget context]
                               (is (= 2000 budget)) (is (= (get req "context") context)) answer)]
      (is (= {"q" "run"} (run {:env {"IMPL_DAG_DECISION_BACKEND" "kev"}
                                :decision-contracts {:kev (kev/decision-adapter ["fixture"] "test")}}))))
    (is (= "invalid" (get (q/decide {:budget-recommender (constantly {"answers" {"q" "bogus"}})} req) "status")))
    (doseq [[status f] [["abstain" (constantly nil)] ["invalid" (constantly 1)]
                        ["unavailable" (fn [_] (throw (ex-info "private" {})))]
                        ["timeout" (fn [_] (throw (java.util.concurrent.TimeoutException.)))]]]
      (is (= status (get (c/adapt req "local" "fixture" f) "status"))))))
