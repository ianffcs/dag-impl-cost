(ns impl-dag.runner-test
  "OBS-15 adaptive runner behavior against a real temporary RunStore."
  (:refer-clojure :exclude [run!])
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-facts :as facts]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.feature :as feature]
            [impl-dag.observability :as obs]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.runner :as runner]
            [observability.events :as events]
            [observability.fakes :as fakes]))

(defn- run! [store executor verifier opts]
  (runner/run! (:system store) store (assoc opts :executor executor :verifier verifier)))

(defn- activate! [store dag routing]
  (let [bundle (fx/reviewed dag routing)]
    (revisions/activate! (:system store) store bundle nil)
    bundle))

(deftest adaptive-done-run-emits-run-completed-after-attempt-facts
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            _ (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            fs (:fs (:system s))
            outbox (str dir "/outbox")
            ;; the adaptive lane projects the feature before facts (P01
            ;; identity stamped by before-run); the runner owns the terminal
            ;; fact, so the feature record must be present.
            _ (feature/write-json (:system s) (feature/feature-path dir)
                                  {"id" "feat-p02-b1" "task" "terminal facts"
                                   "run_id" "11111111-2222-3333-4444-555555555555"
                                   "user_id" "user-p02" "outbox_dir" outbox
                                   "status" "running"})
            opts {:outbox-dir outbox
                  :identity {:run-id "11111111-2222-3333-4444-555555555555" :user-id "user-p02"}
                  :on-progress (fn [& _])}
            result (run! s
                         (fn [_ _ attempt-dir]
                           (fx/write-file! (str attempt-dir "/result.md") "result")
                           {"artifacts" {"result" "result.md"} "metrics" {}})
                         (fn [& _] {"implemented" true "evidence" "independent review" "issues" []})
                         opts)
            evs (events/read-events fs outbox)
            terminal-facts (filter #(= "run:feat-p02-b1:completed" (get % "event_type")) evs)
            last-seq (apply max (map #(get % "sequence_number") evs))]
        (is (= "done" (get result "status")) (pr-str result))
        (is (= 1 (count terminal-facts))
            "exactly one terminal lifecycle fact follows the attempt facts")
        (is (= last-seq (get (first terminal-facts) "sequence_number"))
            "the terminal fact is the last event in the outbox")
        (is (= "11111111-2222-3333-4444-555555555555" (get (first terminal-facts) "run_id"))
            "the terminal fact carries the P01 run identity")
        (is (= "user-p02" (get (first terminal-facts) "user_id")))
        (is (= "done" (get (feature/read-json (:system s) (feature/feature-path dir) true) "status"))
            "the feature transitioned to its terminal status")))))

(deftest adaptive-recovery-reconciles-interrupted-attempt
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            bundle (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            fs (:fs (:system s))
            outbox (str dir "/outbox")
            crashed (store/begin-attempt! (:system s) s "only" (get bundle "id") {"dependencies" {}} "exec-0"
                                          {:stage "exec"})
            _ (feature/write-json (:system s) (feature/feature-path dir)
                                  {"id" "feat-p02-b2" "task" "recovery"
                                   "run_id" "22222222-3333-4444-5555-666666666666"
                                   "user_id" "user-p02" "outbox_dir" outbox
                                   "status" "running"})
            calls (atom 0)
            result (run! s (fn [& _] (swap! calls inc) {"artifacts" {} "metrics" {}})
                              (fn [& _] (throw (ex-info "must not verify during recovery" {})))
                              {:outbox-dir outbox
                               :identity {:run-id "22222222-3333-4444-5555-666666666666" :user-id "user-p02"}
                               :on-progress (fn [& _])})
            manifest (get result "manifest")
            evs (events/read-events fs outbox)
            terminal (filter #(= "run:feat-p02-b2:interrupted" (get % "event_type")) evs)
            feature (feature/read-json (:system s) (feature/feature-path dir) true)]
        (is (= "interrupted" (get result "status")))
        (is (zero? @calls) "recovery never redispatches work")
        (is (= "interrupted" (get-in manifest ["attempts" (get crashed "id") "state"]))
            "the crashed attempt is settled interrupted")
        (is (= 1 (count terminal))
            "exactly one interrupted terminal fact is emitted")
        (is (= "22222222-3333-4444-5555-666666666666" (get (first terminal) "run_id"))
            "the terminal fact carries the P01 run identity")
        (is (= "interrupted" (get feature "status"))
            "no run remains falsely running")
        (is (some #(and (= (get crashed "id") (get-in % ["payload" "attempt_id"]))
                        (= "interrupted" (get-in % ["payload" "state"])))
                  evs)
            "the settled attempt's finished fact is published")))))

(deftest adaptive-terminal-fact-is-idempotent-across-replay
  (fx/with-temp-dir
    (fn [dir]
      (let [clock-map (fakes/fake-clock (java.time.Instant/parse "2026-11-20T00:00:00Z"))
            system (assoc (fx/make-system) :clock (:clock clock-map))
            s (store/run-store system dir)
            _ (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            fs (:fs (:system s))
            outbox (str dir "/outbox")
            _ (feature/write-json (:system s) (feature/feature-path dir)
                                  {"id" "feat-p02-b3" "task" "replay"
                                   "run_id" "33333333-4444-5555-6666-777777777777"
                                   "user_id" "user-p02" "outbox_dir" outbox
                                   "status" "running"})
            opts {:outbox-dir outbox
                  :identity {:run-id "33333333-4444-5555-6666-777777777777" :user-id "user-p02"}
                  :on-progress (fn [& _])}
            executor (fn [_ _ attempt-dir]
                       (fx/write-file! (str attempt-dir "/result.md") "result")
                       {"artifacts" {"result" "result.md"} "metrics" {}})
            verifier (fn [& _] {"implemented" true "evidence" "independent" "issues" []})
            first-result (run! s executor verifier opts)
            evs-after-first (events/read-events fs outbox)
            terminal-after-first (filter #(= "run:feat-p02-b3:completed" (get % "event_type"))
                                         evs-after-first)
            _ (is (= "done" (get first-result "status")))
            _ (is (= 1 (count terminal-after-first)))
            ;; crash and retry the terminal settlement after time passes
            _ (fakes/advance! clock-map (java.time.Duration/ofSeconds 42))
            replay (run! s (fn [& _] (throw (ex-info "must reuse accepted work" {})))
                              (fn [& _] (throw (ex-info "must reuse verification" {})))
                              opts)
            evs-after-replay (events/read-events fs outbox)
            terminal-after-replay (filter #(= "run:feat-p02-b3:completed" (get % "event_type"))
                                          evs-after-replay)]
        (is (= "done" (get replay "status")))
        (is (= (count evs-after-first) (count evs-after-replay))
            "replaying terminal settlement emits no duplicate facts")
        (is (= (select-keys (first terminal-after-first) ["event_id" "occurred_at" "payload"])
               (select-keys (first terminal-after-replay) ["event_id" "occurred_at" "payload"]))
            "fact-key dedupe preserves one event and the original run timing")))))

(deftest run-executes-dependencies-and-persists-verification
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            dag (fx/dag-of (fx/node "root" []) (fx/node "leaf" ["root"]))
            routing (fx/routing-for "root" "leaf")
            _ (activate! s dag routing)
            order (atom [])
            executor (fn [node _ attempt-dir]
                       (swap! order conj (get node "id"))
                       (fx/write-file! (str attempt-dir "/result.md") (get node "id"))
                       {"artifacts" {"result" "result.md"}
                        "metrics" {"input_tokens" 2 "output_tokens" 3}})
            completed-attempts (atom [])
            verifier (fn [_ accepted _]
                       (is (= #{"root" "leaf"} (set (keys accepted))))
                       {"implemented" true "evidence" "verified" "issues" []})
            result (run! s executor verifier {:on-progress (fn [& _] nil)
                                              :on-attempt-complete
                                              (fn [attempt manifest]
                                                (swap! completed-attempts conj
                                                       [(get attempt "state")
                                                        (contains? (get manifest "attempts")
                                                                   (get attempt "id"))]))})]
        (is (= ["root" "leaf"] @order))
        (is (= [["done" true] ["done" true]] @completed-attempts))
        (is (= "done" (get result "status")) (pr-str result))
        (is (= #{"root" "leaf"} (set (keys (get-in result ["manifest" "accepted"])))))
        (is (= "passed" (get-in result ["manifest" "verification" "state"])))))))

(deftest resume-keeps-valid-completed-node-without-redispatch
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            dag (fx/dag-of (fx/node "only" []))
            routing (fx/routing-for "only")
            bundle (activate! s dag routing)
            prior (fx/done-attempt! (:system s) s "only" (get bundle "id") {"dependencies" {}})
            _ (store/accept-attempt! (:system s) s (get prior "id") (get bundle "id") {"dependencies" {}})
            calls (atom 0)
            result (run! s
                                (fn [& _] (swap! calls inc) {"artifacts" {} "metrics" {}})
                                (fn [& _] {"implemented" true "evidence" "verified" "issues" []})
                                {:on-progress (fn [& _] nil)})]
        (is (= 0 @calls))
        (is (= "done" (get result "status")))
        (is (= 2 (count (get-in result ["manifest" "attempts"]))))))))

(deftest invalid-verdict-fails-verification-attempt
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            _ (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            executor (fn [_ _ _] {"artifacts" {} "metrics" {}})
            message (fx/thrown-message
                     #(run! s executor (fn [& _] {"implemented" true "evidence" ""})
                                   {:on-progress (fn [& _] nil)}))
            manifest (store/load-manifest (:system s) s)]
        (is (re-find #"verifier returned an invalid verdict" message))
        (is (some #(and (= "__verification__" (get % "node_id"))
                        (= "failed" (get % "state")))
                  (vals (get manifest "attempts"))))
        (is (not= "passed" (get-in manifest ["verification" "state"])))))))

(deftest journal-recovers-terminal-verification-fact-after-outbox-loss
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            _ (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            outbox (str dir "/outbox")
            opts {:outbox-dir outbox :identity {:run-id "run-1" :user-id "user-1"}
                  :on-progress (fn [& _] nil)}
            first-result (run! s
                                      (fn [_ _ attempt-dir]
                                        (fx/write-file! (str attempt-dir "/result.md") "result")
                                        {"artifacts" {"result" "result.md"} "metrics" {}})
                                      (fn [& _] {"implemented" true "evidence" "independent review" "issues" []}) opts)
            outbox-file (str outbox "/outbox.jsonl")
            initial-events (events/read-events (:fs (:system s)) outbox)
            exec-attempt (some (fn [[_ attempt]]
                                 (when (and (= "only" (get attempt "node_id"))
                                            (= "exec" (get attempt "stage"))) (get attempt "id")))
                               (get-in first-result ["manifest" "attempts"]))]
        (is (= "done" (get first-result "status")))
        (is (some #(and (str/starts-with? (get % "fact_key" "") "stage-metric:")
                        (str/includes? (get % "fact_key" "") (str ":" exec-attempt ":exec"))) initial-events)
            "stage metric fact key retains its producing attempt id")
        (is (.exists (java.io.File. (str outbox "/.observability/verification-facts")))
            "verification terminal journal is durable")
        (java.nio.file.Files/deleteIfExists (java.nio.file.Path/of outbox-file (make-array String 0)))
        (facts/reconcile! (:system s) opts (assoc (store/load-manifest (:system s) s) "verification" {}))
        (is (some #(str/ends-with? (get % "event_type" "") ":passed")
                  (events/read-events (:fs (:system s)) outbox))
            "journal recovers a terminal event even after the verification changes")
        (let [resume (run! s (fn [& _] (throw (ex-info "must reuse" {})))
                                  (fn [& _] (throw (ex-info "must reuse verification" {}))) opts)
              recovered (events/read-events (:fs (:system s)) outbox)]
          (is (= "done" (get resume "status")))
          (is (some #(str/ends-with? (get % "event_type" "") ":passed") recovered)
              "journal restores the missing terminal verification event")
          (is (some #(str/ends-with? (get % "event_type" "") ":finished") recovered)
              "manifest restores the missing attempt terminal event"))))))

(deftest legacy-stage-metric-prevents-fabricating-duplicate-usage-on-resume
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            _ (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            outbox (str dir "/outbox")
            fs (get-in s [:system :fs])
            opts {:on-progress (fn [& _])}
            result (run! s (fn [& _] {"artifacts" {} "metrics" {"input_tokens" 11}})
                         (fn [& _] {"implemented" true "evidence" "fresh"})
                         opts)
            id (get-in result ["manifest" "accepted" "only"])
            old-key (obs/stage-metric-fact-key "unknown" "only" "exec")
            no-dispatch (fn [& _] (throw (AssertionError. "must reuse completed revision")))]
        (store/update! (:system s) s #(update-in % ["attempts" id] dissoc "accepted_at"))
        (obs/emit-stage-metric-event
         fs outbox "unknown" "only" nil nil "exec"
         (merge (zipmap obs/stage-metric-fields (repeat nil))
                {"node_id" "only" "stage" "exec" "model" "exec-0"
                 "input_tokens" 11 "status" "success"}))
        (is (= "done" (get (run! s no-dispatch no-dispatch (assoc opts :outbox-dir outbox))
                           "status")))
        (let [events (events/read-events fs outbox)
              costs (filter #(= "only" (get-in % ["payload" "node_id"]))
                            (filter #(= :usage (events/classify-event-type (get % "event_type"))) events))]
          (is (= [old-key] (mapv #(get % "fact_key") costs)))
          (is (every? #(not= :unknown (events/classify-event-type (get % "event_type"))) events)))))))

(deftest unresolved-running-attempt-is-settled-as-interrupted-without-redispatch
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            bundle (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            pending (store/begin-attempt! (:system s) s "only" (get bundle "id") {"dependencies" {}} "exec-0")
            calls (atom 0)
            result (run! s (fn [& _] (swap! calls inc) {"artifacts" {} "metrics" {}})
                                (fn [& _] (throw (ex-info "must not verify" {})))
                                {:on-progress (fn [& _] nil)})]
        (is (= "interrupted" (get result "status")))
        (is (= [(get pending "id")] (get result "unresolved")))
        (is (zero? @calls))
        (is (= 1 (count (get-in result ["manifest" "attempts"]))))
        (is (= "interrupted" (get-in result ["manifest" "attempts" (get pending "id") "state"]))
            "the crashed attempt is settled interrupted, not left running")))))

(deftest same-revision-failed-attempt-seeds-failed-node-instead-of-redispatch
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            bundle (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            failed (store/begin-attempt! (:system s) s "only" (get bundle "id") {"dependencies" {}} "exec-0" {:stage "exec"})
            _ (store/finish-attempt! (:system s) s (get failed "id") "failed" {:error "previous failure"})
            calls (atom 0)
            result (run! s (fn [& _] (swap! calls inc) {"artifacts" {} "metrics" {}})
                                (fn [& _] (throw (ex-info "must not verify" {})))
                                {:on-progress (fn [& _] nil)})]
        (is (= "failed" (get result "status")))
        (is (some #(and (= "only" (get % "node_id"))
                        (= "previous failure" (get % "error")))
                  (get-in result ["manifest" "diagnoses"])))
        (is (zero? @calls))
        (is (= 1 (count (get-in result ["manifest" "attempts"]))))))))

(deftest verifier-binding-is-checked-atomically-before-publishing
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            _ (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            result (run! s
                                (fn [_ _ attempt-dir]
                                  (fx/write-file! (str attempt-dir "/result.md") "result")
                                  {"artifacts" {"result" "result.md"} "metrics" {}})
                                (fn [& _]
                                  (store/update! (:system s) s #(assoc % "accepted" {}))
                                  {"implemented" true "evidence" "stale" "issues" []})
                                {:on-progress (fn [& _] nil)})]
        (is (= "stale" (get result "status")))
        (is (= {} (get-in (store/load-manifest (:system s) s) ["verification"])))))))

(deftest retryable-executor-failure-retries-only-with-isolation-capability
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            _ (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            calls (atom 0)
            result (run! s
                                (fn [_ _ attempt-dir]
                                  (if (= 1 (swap! calls inc))
                                    (throw (runner/retryable-error "temporary" {"input_tokens" 3}))
                                    (do (fx/write-file! (str attempt-dir "/result.md") "result")
                                        {"artifacts" {"result" "result.md"} "metrics" {"output_tokens" 2}})))
                                (fn [& _] {"implemented" true "evidence" "verified" "issues" []})
                                {:isolated? true :max-attempts 2 :max-total-attempts 3
                                 :on-progress (fn [& _] nil)})
            metrics (store/metrics (:system s) s)]
        (is (= "done" (get result "status")))
        (is (= 2 @calls))
        (is (= ["failed" "done" "done"] (mapv #(get % "state") metrics)))
        (is (= 3 (get (first metrics) "input_tokens")))))))

(deftest manager-recommendation-is-contextual-bounded-and-cost-authorized
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            bundle (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
            calls (atom 0)
            manager-context (atom nil)
            result (run! s
                         (fn [_ _ attempt-dir]
                           (if (= 1 (swap! calls inc))
                             (throw (runner/retryable-error "temporary"))
                             (do (fx/write-file! (str attempt-dir "/result.md") "result")
                                 {"artifacts" {"result" "result.md"} "metrics" {}})))
                         (fn [& _] {"implemented" true "evidence" "verified" "issues" []})
                         {:isolated? true :max-attempts 2 :max-total-attempts 3
                          :manager-route {"provider" "manager-provider" "model" "manager-model"}
                          :manager-recommender
                          (fn [context]
                            (reset! manager-context context)
                            {:kind "retry" :revision-id (get-in context [:revision "id"])
                             :node-id "only"})
                          :action-policy {:minimum-success-probability 0.65 :prior-successes 3 :prior-failures 1
                                          :actions {:retry {:estimated-cost-usd 1.0}}}
                          :on-progress (fn [& _] nil)})
            entry (first (filter #(get % "manager_action")
                                 (get-in result ["manifest" "action_decisions"])))]
        (is (= "done" (get result "status")) (pr-str result))
        (is (= "manager" (:role @manager-context)))
        (is (= (get bundle "id") (get-in @manager-context [:revision "id"]))
            "manager sees active durable evidence")
        (is (= "retry" (get entry "manager_action")))
        (is (= "manager-provider" (get-in entry ["manager_route" "provider"])))
        (is (not (.contains (pr-str entry) "credential")))))))

(deftest reviewed-repair-dispatches-new-topology-and-retains-prior-cost
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            dag (fx/dag-of (fx/node "producer" []) (fx/node "consumer" ["producer"]))
            routing (fx/routing-for "producer" "consumer")
            initial (activate! s dag routing)
            next-dag (assoc-in dag ["nodes" 0 "brief"] "reviewed repaired producer")
            replacement (fx/reviewed next-dag routing (get initial "id"))
            dispatches (atom [])
            propose (fn [event _ _]
                      (is (= {"causes" ["producer"]
                              "affected" ["producer" "consumer"]
                              "edges" [["producer" "consumer"]]}
                             (get event "diagnosis")))
                      replacement)
            exec (fn [node inputs path]
                   (let [id (get node "id")]
                     (when (= ["producer"] (swap! dispatches conj id))
                       (throw (ex-info "bad producer output" {:metrics {"input_tokens" 7}})))
                     (when (= "consumer" id)
                       (is (string? (get-in inputs ["producer" "artifact_hashes" "result"]))))
                     (fx/write-file! (str path "/result") id)
                     {"artifacts" {"result" "result"}}))
            result (run! s exec
                         (fn [_ accepted _]
                           (is (= #{"producer" "consumer"} (set (keys accepted))))
                           {"implemented" true "evidence" "fresh revision"})
                         {:proposer propose :isolated? true :max-repairs 1
                          :max-total-attempts 4 :on-progress (fn [& _])})
            manifest (get result "manifest")]
        (is (= "done" (get result "status")))
        (is (= ["producer" "producer" "consumer"] @dispatches))
        (is (= 1 (get manifest "adaptive_repairs")))
        (is (= (get replacement "id") (get manifest "active_revision")))
        (is (= (get replacement "id") (get-in manifest ["verification" "revision_id"])))
        (is (= 4 (count (get manifest "attempts"))))
        (is (= 7 (some #(get-in % ["metrics" "input_tokens"])
                       (vals (get manifest "attempts")))))))))

(deftest concurrent-siblings-cannot-exceed-persistent-attempt-budget
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            ids (mapv #(str "node-" %) (range 8))
            dag (apply fx/dag-of (map #(fx/node % []) ids))
            _ (activate! s dag (apply fx/routing-for ids))
            work (atom 0)
            exec (fn [& _]
                   (swap! work inc)
                   {"artifacts" {}})
            verify (fn [& _] (throw (AssertionError. "must not verify incomplete DAG")))
            first-result (run! s exec verify {:workers 5 :max-total-attempts 3
                                             :on-progress (fn [& _])})
            second-result (run! s exec verify {:workers 5 :max-total-attempts 10
                                              :on-progress (fn [& _])})]
        (is (= "failed" (get first-result "status") (get second-result "status")))
        (is (= 3 @work (count (get-in second-result ["manifest" "attempts"]))))
        (is (= 3 (get-in second-result ["manifest" "adaptive_limits" "max_total_attempts"])))))))

(deftest fingerprint-drift-invalidates-consumers-and-old-verification
  (fx/with-temp-dir
    (fn [dir]
      (let [s (store/run-store (fx/make-system) dir)
            dag (fx/dag-of (fx/node "consumer" ["producer"]) (fx/node "producer" []))
            _ (activate! s dag (fx/routing-for "producer" "consumer"))
            dispatches (atom [])
            exe (fn [node _ path]
                  (let [id (get node "id")]
                    (swap! dispatches conj id)
                    (fx/write-file! (str path "/result") id)
                    {"artifacts" {"result" "result"}}))
            verifications (atom 0)
            verify (fn [& _]
                     (swap! verifications inc)
                     {"implemented" true "evidence" "fresh"})
            opts {:on-progress (fn [& _])}
            initial (run! s exe verify opts)
            producer (get-in initial ["manifest" "accepted" "producer"])]
        (is (= "done" (get initial "status")))
        (fx/write-file! (str (store/attempt-dir s producer) "/result") "tampered")
        (let [result (run! s exe verify opts)]
          (is (= "done" (get result "status")))
          (is (= ["producer" "consumer" "producer" "consumer"] @dispatches))
          (is (= 2 @verifications))
          (is (not= producer (get-in result ["manifest" "accepted" "producer"]))))))))

(deftest backward-review-and-yolo-preserve-independent-verification
  (doseq [cause [:worker :verifier]
          mode [:pending :yolo]]
    (fx/with-temp-dir
      (fn [dir]
        (let [s (store/run-store (fx/make-system) dir)
              dag (fx/dag-of (fx/node "only" []))
              routing (fx/routing-for "only")
              parent (get (activate! s dag routing) "id")
              repaired (assoc-in dag ["nodes" 0 "implementation_plan"] "Repair plan")
              calls (atom [])
              exec (fn [node _ _]
                     (swap! calls conj (get node "implementation_plan"))
                     (when (and (= cause :worker) (nil? (get node "implementation_plan")))
                       (throw (ex-info "worker failed" {})))
                     {"artifacts" {}})
              checks (atom 0)
              verify (fn [bundle _ _]
                       (swap! checks inc)
                       {"implemented" (or (= cause :worker) (not= parent (get bundle "id")))
                        "evidence" "independent evidence" "issues" []})
              opts {:isolated? true :max-repairs 1 :on-progress (fn [& _])
                    :proposer (fn [& _] {"dag" repaired "routing" routing})
                    :review-repairs? (= :pending mode) :yolo? (= :yolo mode)}
              first-result (run! s exec verify opts)]
          (when (= :pending mode)
            (let [pending (get first-result "pending_repair")]
              (is (= "awaiting_repair_review" (get first-result "status")))
              (is (= parent (get-in first-result ["manifest" "active_revision"])))
              (is (= "awaiting_repair_review"
                     (get (run! s exec verify (assoc opts :review-repairs? false :yolo? true))
                          "status")))
              (is (= [nil] @calls))
              (let [digest (revisions/digest repaired routing)]
                (revisions/activate! (:system s) s (revisions/build-bundle repaired routing
                                                                            {"digest" digest "decision" "accept"} parent)
                                     parent "backward" (get pending "reservation_id") nil
                                     {:resolve-pending-repair-id (get pending "id")}))
              (is (= [nil] @calls))))
          (let [result (if (= mode :pending)
                         (run! s exec verify (dissoc opts :proposer))
                         first-result)]
            (is (= "done" (get result "status")))
            (is (= [nil "Repair plan"] @calls))
            (is (= (if (= cause :worker) 1 2) @checks))
            (is (= 1 (get-in result ["manifest" "adaptive_repairs"])))
            (is (nil? (get-in result ["manifest" "pending_repair"])))))))))

(deftest verdict-issues-reject-and-remarks-are-kept
  (doseq [[issues state] [[["wrong total"] "rejected"] [[] "passed"]]]
    (fx/with-temp-dir
      (fn [dir]
        (let [s (store/run-store (fx/make-system) dir)
              _ (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
              verdict {"implemented" true "evidence" "reviewed" "issues" issues "remarks" ["known flake"]}
              result (run! s (fn [_ _ _] {"artifacts" {} "metrics" {}}) (fn [& _] verdict)
                           {:on-progress (fn [& _] nil) :max-repairs 0})
              verification (get-in result ["manifest" "verification"])]
          (is (= state (get verification "state")))
          (is (= (if (= state "passed") "done" "rejected") (get result "status")))
          (is (= [issues ["known flake"]] [(get verification "issues") (get verification "remarks")])))))))

(deftest failure-diagnosis-carries-the-recorded-kind
  (doseq [kind ["gate-failed" nil]]
    (fx/with-temp-dir
      (fn [dir]
        (let [s (store/run-store (fx/make-system) dir)
              _ (activate! s (fx/dag-of (fx/node "only" [])) (fx/routing-for "only"))
              error "SWE gate failed: 3 tests failed"
              result (run! s (fn [& _]
                               (throw (ex-info error (cond-> {:retryable false}
                                                       kind (assoc :error-kind (keyword kind))))))
                           (fn [& _] (throw (ex-info "must not verify" {})))
                           {:on-progress (fn [& _] nil)})
              diagnosis (first (get-in result ["manifest" "diagnoses"]))]
          (is (= "failed" (get result "status")))
          (is (= error (get diagnosis "error")))
          (is (= kind (get diagnosis "error_kind")))
          (is (= (some? kind) (contains? diagnosis "error_kind")))
          (is (= (revisions/sha256-hex (str "only" (char 0) error))
                 (get diagnosis "failure_key"))
              "the key stays node and error only"))))))
