(ns impl-dag.review-test
  (:require [charm.message :as msg]
            [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-cli :as cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.review :as review]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as scripted]))

(deftest printed-review-shows-secret-free-role-routes
  (let [dag (fx/dag-of (fx/node "compile" []))
        routing (fx/routing-for "compile")
        model (assoc (review/review-model dag routing "compile")
                     :role-routes {"planner" {"provider" "router" "model" "reasoner"}
                                   "independent-verifier" {"provider" "verify" "model" "audit-model"}})
        rendered (review/render-review model)]
    (is (re-find #"Agent planner: router/reasoner" rendered))
    (is (re-find #"Agent independent-verifier: verify/audit-model" rendered))
    (is (not (re-find #"credential|secret|token" rendered)))))

(deftest printed-review-is-read-only-and-yolo-is-explicit
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            dag (str dir "/dag.json")
            routing (str dir "/routing.json")
            out (str dir "/out")
            argv ["review" "--out-dir" out "--dag" dag "--routing" routing]]
        (spit dag (str (json/write-str (fx/dag-of (fx/node "compile" []))) "\n"))
        (spit routing (str (json/write-str (fx/routing-for "compile")) "\n"))
        (is (re-find #"compile"
                     (with-out-str
                       (is (zero? (cli/command system (conj argv "--print")))))))
        (is (not (.exists (io/file out))))
        (is (thrown? clojure.lang.ExceptionInfo
                     (cli/command system (conj argv "--print" "--yolo"))))
        (is (zero? (cli/command system (conj argv "--yolo"))))
        (let [manifest (store/load-manifest system (store/run-store system out))]
          (is (= "yolo" (get-in manifest ["revisions" 0 "authorization" "kind"])))
          (is (empty? (get manifest "attempts"))))))))


(deftest click-refreshes-node-and-planner
  (let [dag (fx/dag-of (fx/node "a" []) (fx/node "b" ["a"]))
        routing (assoc-in (fx/routing-for "a" "b")
                          ["decisions" "b" "plan_model"] "selected-model")
        state {:model (review/review-model dag routing "a") :status :review}
        [selected _] (review/update-review state (msg/mouse :press :left 1 3))]
    (is (= "b" (get-in selected [:model :selected])))
    (is (= "b" (get-in selected [:model :node "id"])))
    (is (= "selected-model" (get-in selected [:model :planner-model])))))


(deftest model-picker-edits-draft-and-requires-reevaluation
  (let [model (assoc (review/review-model (fx/dag-of (fx/node "a" [])) (fx/routing-for "a") "a")
                     :candidates ["exec-0" "exec-1"])
        [opened _] (review/update-review {:model model :status :review} (msg/key-press "M"))
        [moved _] (review/update-review opened (msg/key-press :down))
        [chosen command] (review/update-review moved (msg/key-press :enter))]
    (is (nil? command))
    (is (= :model-picker (:status chosen)))
    (is (= "exec-1" (get-in chosen [:model :routing "decisions" "a" "exec_model"])))
    (is (= #{"a"} (get-in chosen [:model :stale-nodes])))
    (let [[blocked command] (review/update-review (assoc chosen :status :review) (msg/key-press "a"))]
      (is (nil? command))
      (is (re-find #"Re-evaluation required" (:message blocked))))))

(deftest evaluation-model-can-be-selected-independently
  (let [model (assoc (review/review-model (fx/dag-of (fx/node "a" [])) (fx/routing-for "a") "a")
                     :candidates ["exec-0" "exec-1"])
        state {:model model :status :model-picker}
        [state _] (review/update-review state (msg/key-press :right))
        [state _] (review/update-review state (msg/key-press :right))
        [state _] (review/update-review state (msg/key-press :down))
        [chosen _] (review/update-review state (msg/key-press :enter))]
    (is (= "exec-1" (get-in chosen [:model :evaluation-models "a"])))
    (is (empty? (get-in chosen [:model :stale-nodes])))))

(deftest bifurcation-creates-nonexecuting-alternative
  (let [model (review/review-model (fx/dag-of (fx/node "a" [])) (fx/routing-for "a") "a")
        [next _] (review/update-review {:model model :status :review} (msg/key-press "B"))
        alternative (first (get-in next [:model :alternatives]))]
    (is (= "a-alt-1" (get alternative "id")))
    (is (= "draft" (get alternative "status")))
    (is (= 1 (count (get-in next [:model :dag "nodes"]))))))

(deftest forward-and-backward-require-confirmation
  (doseq [[key status confirmed] [["f" :confirm-forward :forward]
                                  ["b" :confirm-backward :backward]]]
    (let [model (review/review-model (fx/dag-of (fx/node "a" [])) (fx/routing-for "a") "a")
          [confirming _] (review/update-review {:model model :status :review} (msg/key-press key))
          [accepted command] (review/update-review confirming (msg/key-press "c"))]
      (is (= status (:status confirming)))
      (is (= confirmed (:status accepted)))
      (is (some? command)))))

(deftest reevaluation-uses-scripted-agent-and-validates-complete-routing
  (fx/with-temp-dir
    (fn [dir]
      (let [proposed {"needs_plan" false "exec_model" "exec-1"
                      "time_estimates" {"cost" 15 "fast" 5}
                      "cost_estimate" {"status" "estimated" "usd" 0.25 "basis" "test evaluation"}
                      "energy_estimate" {"status" "estimated" "kwh" 0.001 "basis" "test energy model"}
                      "assessment" {"probability_success" {"value" 0.8 "basis" "test heuristic"}}}
            script (fn [call]
                     (let [path (second (re-find #"Write valid JSON to this exact path:\n([^\n]+)" (:prompt call)))]
                       {:writes {path (json/write-str proposed)}}))
            fake (scripted/scripted-agent {"evaluation" script})
            system (assoc (fx/make-system) :agent (:agent fake)
                          :fetch (fn [] ["exec-0" "exec-1" "verifier"]))
            store (store/run-store system dir)
            dag (fx/dag-of (fx/node "a" []))
            source {:dag dag :routing (fx/routing-for "a")
                    :evaluation-models {"a" "exec-1"} :candidates ["exec-0" "exec-1"]}
            result (@#'review/run-reevaluation! system {} store source "a")]
        (is (= 1 (count @(:calls fake))))
        (is (= "exec-1" (get-in result [:routing "decisions" "a" "exec_model"])))
        (is (= 0.25 (get-in result [:evaluation-after "cost_estimate" "usd"])))
        (is (= 0.8 (get-in result [:routing "decisions" "a" "assessment" "probability_success" "value"])))))))


(deftest running-pass-polls-and-disables-edits
  (let [work (future (Thread/sleep 100) true)
        model (assoc (review/review-model (fx/dag-of (fx/node "a" [])) (fx/routing-for "a") "a")
                     :pass-future work :pass-id "p1"
                     :manifest {"passes" {"p1" {"state" "running"}}})
        state {:model model :status :pass-running}
        [polling command] (review/update-review state {:type :pass-poll})]
    (is (= :pass-running (:status polling)))
    (is (some? command))
    (let [[blocked _] (review/update-review state (msg/key-press "B"))]
      (is (= state blocked)))
    @work
    (let [done-state {:model (assoc model :manifest {"passes" {"p1" {"state" "done"}}})
                      :status :pass-running}
          [finished command] (review/update-review done-state {:type :pass-poll})]
      (is (= :review (:status finished)))
      (is (nil? command))
      (is (re-find #"done" (:message finished))))))


(deftest live-candidates-respect-configured-router-ids
  (let [system (assoc (fx/make-system)
                      :env {"IMPL_DAG_MODELS" "kimi-k3-deepinfra,kimi-k2-7-code"}
                      :fetch (fn [] ["deepseek-v4-pro-deepinfra" "kimi-k3-deepinfra"
                                     "kimi-k2-7-code" "kimi-k2-6"]))]
    (is (= ["kimi-k3-deepinfra" "kimi-k2-7-code"]
           (@#'review/live-candidates system {"profile" "cost"})))))
