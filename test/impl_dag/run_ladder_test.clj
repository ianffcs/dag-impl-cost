(ns impl-dag.run-ladder-test
  "Integration tests for the execution-time retry ladder integrated into
  `run-node` via a fake ScriptedAgent.  Tests that retries and escalation
  affect node outcome and status as specified."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.run :as run]
            [impl-dag.scripted-agent :as sa :refer [node scripted-agent temp-dir]]
            [impl-dag.system :as system]))

(defn- rj [path] (json/read-str (slurp path)))

(defn- sys-with [agent & {:as extra}]
  (merge (system/make-system {:env {} :fetch (fn [] sa/default-models)})
         (when agent {:agent agent})
         extra))

(defn- args [dir & more]
  (into ["--profile" "cost" "--out-dir" dir "--routing" "routing.json"] more))

(defn- invoke
  "Run `run` through the command; returns {:exit :out :err :error}."
  [system argv]
  (let [out (java.io.StringWriter.) err (java.io.StringWriter.)]
    (binding [*out* out *err* err]
      (try {:exit (run/command (sa/in-worktree system argv) argv) :out (str out) :err (str err)}
           (catch clojure.lang.ExceptionInfo e
             {:error (ex-message e) :ex e :out (str out) :err (str err)})))))

(def ^:private rejected
  "Expected error message when the DAG fails."
  "DAG did not complete with passing independent verification")

;; ------------------------------------------------------------ fixtures

(defn- ladder-routing
  "Build a routing document with cheap_execution_candidates for ladder testing.
  Uses a single node 'a' with exec_model 'em1'."
  [& {:keys [candidates verifier]
      :or {candidates ["em2" "em3"]
           verifier "vm"}}]
  {"dispatch_mode" "serial" "dispatch_decision" "test"
   "verification_model" verifier
   "cheap_execution_candidates" candidates
   "decisions" {"a" {"needs_plan" false "exec_model" "em1"
                      "time_estimates" {"cost" 5 "fast" 5}
                      "cost_estimate" {"status" "unavailable" "usd" nil "reason" "test"}}}})

(defn- ladder-dir
  "Build a test directory with a single-node DAG and a custom routing."
  [& {:keys [candidates verifier task]
      :or {candidates ["em2" "em3"] verifier "vm" task "T"}}]
  (let [dir (temp-dir)]
    (spit (str dir "/feature.json") (json/write-str {"id" "feat-20261211-ladder-abcd1234" "done_documentation" (str dir "/feat-20261211-ladder-abcd1234-done.md")}))
    (spit (str dir "/dag.json") (json/write-str {"task" task "nodes" [(node "a" :writes ["x"])]}))
    (spit (str dir "/routing.json") (json/write-str (ladder-routing :candidates candidates :verifier verifier)))
    (sa/approve! dir)))

(defn- exec-call-count
  "Count exec-stage calls from the scripted-agent calls atom."
  [calls]
  (count (filter #(= "exec" (:stage %)) @calls)))

(defn- exec-calls-by-model
  "Map of model -> count for exec-stage calls."
  [calls]
  (->> @calls
       (filter #(= "exec" (:stage %)))
       (map :model)
       (frequencies)))

;; ------------------------------------------------------------ tests

(deftest ladder-success-on-first-model-no-retry
  (testing "success on first attempt, no retries needed"
    (let [dir (ladder-dir)
          {:keys [agent]} (scripted-agent)
          r (invoke (sys-with agent) (args dir))
          st (rj (str dir "/status.json"))]
      (is (= 0 (:exit r)) (str r))
      (is (= "done" (get-in st ["nodes" "a" "state"])))
      (is (= "em1" (get-in st ["nodes" "a" "model"])))
      (is (nil? (get-in st ["nodes" "a" "escalated_from"])))
      (is (= 1 (get-in st ["nodes" "a" "attempts"] 1))))))

(deftest ladder-retries-on-failure-then-succeeds
  (testing "fail 2 times on model, succeed on 3rd attempt (same model)"
    (let [dir (ladder-dir)
          ;; fail exec calls 1 and 2, succeed on 3rd
          step-fn (fn [call]
                    (if (<= (:number call) 2)
                      {:exit-code 1}
                      {}))
          {:keys [agent calls]} (scripted-agent {"exec" step-fn})
          r (invoke (sys-with agent) (args dir "--retries-per-model" "5"))
          st (rj (str dir "/status.json"))]
      (is (= 0 (:exit r)) (str r))
      (is (= "done" (get-in st ["nodes" "a" "state"])))
      (is (= "em1" (get-in st ["nodes" "a" "model"])))
      (is (nil? (get-in st ["nodes" "a" "escalated_from"])))
      (is (= 3 (exec-call-count calls))
          "3 exec calls: 2 failures + 1 success"))))

(deftest ladder-escalates-after-retries-exhausted
  (testing "after 5 failures on first model, escalates to next and succeeds"
    (let [dir (ladder-dir)
          ;; fail first 5 exec calls (all on em1), succeed on 6th (em2)
          step-fn (fn [call]
                    (if (<= (:number call) 5)
                      {:exit-code 1}
                      {}))
          {:keys [agent calls]} (scripted-agent {"exec" step-fn})
          r (invoke (sys-with agent) (args dir "--retries-per-model" "5"))
          st (rj (str dir "/status.json"))]
      (is (= 0 (:exit r)) (str r))
      (is (= "done" (get-in st ["nodes" "a" "state"])))
      (is (= "em2" (get-in st ["nodes" "a" "model"])))
      (is (= "em1" (get-in st ["nodes" "a" "escalated_from"])))
      (is (= 6 (exec-call-count calls)) "6 exec calls: 5 on em1, 1 on em2")
      (is (= {"em1" 5 "em2" 1} (exec-calls-by-model calls))))))

(deftest ladder-exhausted-all-models-fails-node
  (testing "all ladder models exhausted -> node failed"
    (let [dir (ladder-dir :candidates ["em2"])  ; ladder: em1, em2 (2 models)
          ;; fail all exec calls
          {:keys [agent calls]} (scripted-agent {"exec" {:exit-code 1}})
          r (invoke (sys-with agent) (args dir "--retries-per-model" "2"))
          st (rj (str dir "/status.json"))]
      (is (= rejected (:error r)))
      (is (= "failed" (get-in st ["nodes" "a" "state"])))
      (is (= "stage" (get-in st ["nodes" "a" "failure_kind"])))
      ;; 4 exec calls: 2 on em1, 2 on em2
      (is (= 4 (exec-call-count calls)))
      (is (= {"em1" 2 "em2" 2} (exec-calls-by-model calls))))))

(deftest ladder-escalation-models-override
  (testing "--escalation-models overrides cheap_execution_candidates"
    (let [dir (ladder-dir :candidates ["em2" "em3"])
          ;; fail first 3 exec calls (em1), succeed on 4th (model-x from override)
          step-fn (fn [call]
                    (if (<= (:number call) 3)
                      {:exit-code 1}
                      {}))
          {:keys [agent calls]} (scripted-agent {"exec" step-fn})
          r (invoke (sys-with agent) (args dir "--retries-per-model" "3"
                                               "--escalation-models" "model-x,model-y"))
          st (rj (str dir "/status.json"))]
      (is (= 0 (:exit r)) (str r))
      (is (= "done" (get-in st ["nodes" "a" "state"])))
      (is (= "model-x" (get-in st ["nodes" "a" "model"])))
      (is (= "em1" (get-in st ["nodes" "a" "escalated_from"])))
      (is (= 4 (exec-call-count calls)))
      (is (= {"em1" 3 "model-x" 1} (exec-calls-by-model calls))))))

(deftest ladder-retries-per-model-flag
  (testing "--retries-per-model controls retry count per model"
    (let [dir (ladder-dir)
          ;; fail 2 times, succeed on 3rd (within limit of 3)
          step-fn (fn [call]
                    (if (<= (:number call) 2)
                      {:exit-code 1}
                      {}))
          {:keys [agent calls]} (scripted-agent {"exec" step-fn})
          r (invoke (sys-with agent) (args dir "--retries-per-model" "3"))
          st (rj (str dir "/status.json"))]
      (is (= 0 (:exit r)) (str r))
      (is (= "done" (get-in st ["nodes" "a" "state"])))
      (is (= 3 (exec-call-count calls))))))

(deftest ladder-retries-per-model-1-escalates-immediately
  (testing "--retries-per-model 1 escalates after single failure"
    (let [dir (ladder-dir)
          ;; fail first call, succeed on second
          step-fn (fn [call]
                    (if (= 1 (:number call))
                      {:exit-code 1}
                      {}))
          {:keys [agent calls]} (scripted-agent {"exec" step-fn})
          r (invoke (sys-with agent) (args dir "--retries-per-model" "1"))
          st (rj (str dir "/status.json"))]
      (is (= 0 (:exit r)) (str r))
      (is (= "done" (get-in st ["nodes" "a" "state"])))
      (is (= "em2" (get-in st ["nodes" "a" "model"])))
      (is (= "em1" (get-in st ["nodes" "a" "escalated_from"])))
      ;; 2 exec calls: 1 on em1 (fail), 1 on em2 (success)
      (is (= 2 (exec-call-count calls)))
      (is (= {"em1" 1 "em2" 1} (exec-calls-by-model calls))))))

(deftest ladder-no-cheap-candidates-in-routing
  (testing "when routing has no cheap_execution_candidates, ladder is just exec_model"
    (let [dir (ladder-dir :candidates [])
          {:keys [agent calls]} (scripted-agent {"exec" {:exit-code 1}})
          r (invoke (sys-with agent) (args dir "--retries-per-model" "2"))
          st (rj (str dir "/status.json"))]
      (is (= rejected (:error r)))
      (is (= "failed" (get-in st ["nodes" "a" "state"])))
      ;; 2 exec calls on em1, then exhausted
      (is (= 2 (exec-call-count calls)))
      (is (= {"em1" 2} (exec-calls-by-model calls))))))

(deftest ladder-verifier-excluded-from-ladder
  (testing "verification model is excluded from the ladder"
    (let [dir (ladder-dir :candidates ["vm" "em2"] :verifier "vm")
          ;; fail all, should use em1 -> em2 (vm excluded)
          {:keys [agent calls]} (scripted-agent {"exec" {:exit-code 1}})
          r (invoke (sys-with agent) (args dir "--retries-per-model" "2"))
          st (rj (str dir "/status.json"))]
      (is (= rejected (:error r)))
      (is (= "failed" (get-in st ["nodes" "a" "state"])))
      ;; 4 exec calls: 2 on em1, 2 on em2 (vm excluded)
      (is (= 4 (exec-call-count calls)))
      (is (= {"em1" 2 "em2" 2} (exec-calls-by-model calls))))))

(deftest ladder-default-retries-is-5
  (testing "default retries-per-model is 5 when flag is absent"
    (let [dir (ladder-dir)
          ;; fail 5 times, succeed on 6th (em2)
          step-fn (fn [call]
                    (if (<= (:number call) 5)
                      {:exit-code 1}
                      {}))
          {:keys [agent calls]} (scripted-agent {"exec" step-fn})
          r (invoke (sys-with agent) (args dir))
          st (rj (str dir "/status.json"))]
      (is (= 0 (:exit r)) (str r))
      (is (= "done" (get-in st ["nodes" "a" "state"])))
      (is (= "em2" (get-in st ["nodes" "a" "model"])))
      (is (= "em1" (get-in st ["nodes" "a" "escalated_from"])))
      ;; 6 exec calls: 5 on em1, 1 on em2
      (is (= 6 (exec-call-count calls)))
      (is (= {"em1" 5 "em2" 1} (exec-calls-by-model calls))))))

(deftest stops-before-escalation-on-cancellation-or-worker-setup-failure
  (doseq [[outcome reason] [[{:cancelled? true} "cancelled"]
                            [{:spawn-error "missing"} "missing-binary"]
                            [{:spawn-failed? true :spawn-error "denied"} "spawn-failed"]
                            [{:exit 137} "signal"]]]
    (let [dir (ladder-dir)
          calls (atom 0)
          agent (fn [& _] (swap! calls inc) outcome)
          result (invoke (sys-with agent) (args dir))
          node (get-in (rj (str dir "/status.json")) ["nodes" "a"])]
      (is (= rejected (:error result)))
      (is (= 1 @calls))
      (is (= reason (get node "failure_reason")))
      (is (= "stop" (get node "retry_strategy"))))))

(deftest retry-directs-worker-to-repair-missing-artifact
  (let [dir (ladder-dir)
        {:keys [agent calls]} (scripted-agent {"exec" #(if (= 1 (:number %)) {:done nil} {})})
        result (invoke (sys-with agent) (args dir))]
    (is (= 0 (:exit result)))
    (is (= 2 (exec-call-count calls)))
    (is (re-find #"Write the required done document" (:prompt (second @calls))))))
