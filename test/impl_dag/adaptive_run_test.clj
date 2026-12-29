(ns impl-dag.adaptive-run-test
  "Focused coverage for the extracted run-preparation module: standalone and
   model-assisted run contexts and the shared runner options.  The end-to-end
   behavior stays pinned by adaptive_cli_test and standalone_adaptive_test
   through the real CLI; these tests exercise the new module directly."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.adaptive-run :as adaptive-run]
            [impl-dag.revisions :as revisions]
            [impl-dag.role-election :as role-election]
            [impl-dag.run-store :as run-store]))

(defn- poisoned-system
  "System whose model-service ports record an invocation and throw if called."
  [calls]
  (let [poison (fn [label]
                 (fn [& _]
                   (swap! calls conj label)
                   (throw (ex-info (str "model service called: " (name label)) {}))))]
    (assoc (fx/make-system)
           :env {"PATH" "/usr/bin:/bin" "IMPL_DAG_DECISION_BACKEND" "judgment"}
           :fetch (poison :fetch)
           :fetch-facts (poison :fetch-facts)
           :fetch-pricing (poison :fetch-pricing)
           :http (poison :http)
           :manager-recommender (poison :manager-recommender)
           :decision-backends {"judgment" (poison :decision-judgment)
                               "laya" (poison :decision-laya)
                               "kev" (poison :decision-kev)})))

(defn- seed-active! [system dir dag routing]
  (revisions/activate! system (run-store/run-store system dir) (fx/reviewed dag routing) nil))

(def ^:private generic-args
  {"--out-dir" nil
   "--executor-argv" "[\"/usr/bin/true\"]"
   "--verifier-argv" "[\"/usr/bin/true\"]"})

(defn- standalone-context [system dir extra]
  (adaptive-run/standalone-run-context
   system (merge generic-args {"--out-dir" dir} extra)))

(defn- thrown-message [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-message e))))

(deftest standalone-run-context-stays-offline-and-label-only
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom [])
            election-calls (atom 0)
            system (poisoned-system calls)]
        (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (fx/routing-for "n1"))
        (with-redefs [role-election/start!
                      (fn [& _]
                        (swap! election-calls inc)
                        (throw (ex-info "role election ran" {})))]
          (let [context (standalone-context system dir {})]
            (is (nil? (:adaptive-run/election context)))
            (is (nil? (:adaptive-run/breaking-planning-model context)))
            (is (nil? (:adaptive-run/manager-route context)))
            (is (nil? (:adaptive-run/manager-recommender context)))
            (is (nil? (:adaptive-run/split-cfg context)))
            (is (some? (:adaptive-run/candidate-worker context)))
            (is (ifn? (:adaptive-run/verify-execute! context)))
            (is (nil? (:fetch (:adaptive-run/system context))))
            (is (nil? (:fetch-facts (:adaptive-run/system context))))
            (is (nil? (:fetch-pricing (:adaptive-run/system context))))
            (is (false? (:yolo? (:adaptive-run/request context))))))
        (is (zero? @election-calls) "standalone never runs role election")
        (is (empty? @calls) (str "zero model-service calls, got: " @calls))))))

(deftest standalone-run-context-refuses-model-service-flags-before-dispatch
  (doseq [[extra pattern]
          [[{"--yolo" true} #"argument --yolo \(yolo auto-approval\) is incompatible with --standalone"]
           [{"--verifier-router" true} #"argument --verifier-router"]
           [{"--swe-mode" "http"} #"argument --swe-mode \(SWE options\) is incompatible with --standalone"]
           [{"--ralph" true} #"argument --ralph"]]]
    (fx/with-temp-dir
      (fn [dir]
        (let [calls (atom [])
              system (poisoned-system calls)]
          (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (fx/routing-for "n1"))
          (is (re-find pattern (str (thrown-message #(standalone-context system dir extra))))
              (str "extra: " extra))
          (is (empty? @calls)))))))

(deftest standalone-run-context-requires-generic-workers
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom [])
            system (poisoned-system calls)]
        (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (fx/routing-for "n1"))
        (is (re-find #"generic executor worker"
                     (str (thrown-message
                           #(adaptive-run/standalone-run-context
                             system {"--out-dir" dir "--verifier-argv" "[\"/usr/bin/true\"]"})))))
        (is (re-find #"generic verifier worker"
                     (str (thrown-message
                           #(adaptive-run/standalone-run-context
                             system {"--out-dir" dir "--executor-argv" "[\"/usr/bin/true\"]"})))))
        (is (empty? @calls))))))

(deftest model-assisted-run-context-keeps-election-and-elected-model
  (fx/with-temp-dir
    (fn [dir]
      (let [election-calls (atom 0)
            system (fx/make-system)]
        (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (fx/routing-for "n1"))
        (with-redefs [role-election/start!
                      (fn [& _]
                        (swap! election-calls inc)
                        {:election {:breaking_planning {:model "elected-plan-model"}
                                    :revisor {:model "elected-revisor"}}})]
          (let [context (adaptive-run/model-assisted-run-context
                         system (merge generic-args {"--out-dir" dir}))]
            (is (= 1 @election-calls) "ordinary run performs role election")
            (is (= "elected-plan-model" (:adaptive-run/breaking-planning-model context)))
            (is (= "elected-revisor" (get-in (:adaptive-run/election context) [:revisor :model])))
            (is (ifn? (:adaptive-run/verify-execute! context)))
            (is (nil? (:adaptive-run/split-cfg context)) "no recovery config without --auto-split/--yolo")))))))

(deftest runner-run-options-defaults-and-cost-policy
  (fx/with-temp-dir
    (fn [dir]
      (let [calls (atom [])
            system (poisoned-system calls)]
        (seed-active! system dir (fx/dag-of (fx/node "n1" [])) (fx/routing-for "n1"))
        (let [context (standalone-context system dir {})
              options (adaptive-run/runner-run-options context {})]
          (is (= 2 (:max-attempts options)))
          (is (= 32 (:max-total-attempts options)))
          (is (nil? (:workers options)))
          (is (false? (:require-execution-receipt? options)))
          (is (false? (:yolo? options)))
          (is (nil? (:role-election options)))
          (is (ifn? (:verifier options)))
          (is (ifn? (:before-run options)))
          (is (ifn? (:after-run options)))
          (is (nil? (:action-scope options)) "no cost policy without --cost-policy"))
        (let [policy-path (str dir "/policy.json")]
          (fx/write-file! policy-path
                          (json/write-str {"scope" "node"
                                           "policy" {"actions" {"retry" {"max_attempts" 3}}}
                                           "evidence" [{"action" "retry"
                                                        "failure_type" "timeout"}]}))
          (let [context (standalone-context system dir {})
                options (adaptive-run/runner-run-options context {"--cost-policy" policy-path})]
            (is (= "node" (:action-scope options)))
            (is (= 3 (get-in options [:action-policy :actions :retry :max-attempts])))
            (is (= [{:action :retry :failure-type :timeout}] (:action-evidence options)))))
        (is (empty? @calls))))))

(deftest system-with-judgment-command-registers-under-configured-backend
  (let [system (adaptive-run/system-with-judgment-command {:env {}} {"--judgment-command" "/bin/true"})]
    (is (some? (get-in system [:decision-backends "judgment"]))))
  (let [system (adaptive-run/system-with-judgment-command
                {:env {"IMPL_DAG_DECISION_BACKEND" "kev"}} {"--judgment-command" "/bin/true"})]
    (is (some? (get-in system [:decision-backends "kev"])))
    (is (nil? (get-in system [:decision-backends "judgment"]))))
  (let [existing (fn [_] {"answers" {}})
        system (adaptive-run/system-with-judgment-command
                {:env {"IMPL_DAG_DECISION_BACKEND" "kev"}
                 :decision-backends {"kev" existing}}
                {"--judgment-command" "/bin/true"})]
    (is (identical? existing (get-in system [:decision-backends "kev"]))))
  (is (nil? (:decision-backends (adaptive-run/system-with-judgment-command {:env {}} {})))))

(deftest auto-split-config-distinguishes-default-from-hard-ceiling
  (let [requests (atom [])
        system (assoc (fx/make-system) :decision-backends
                      {"judgment" (fn [request]
                                    (swap! requests conj request)
                                    {"answers" {"child_count" {"choice" "stop" "confidence" 0.99}}})})
        args {"--auto-split" true "--review-repairs" true}
        implicit (adaptive-run/auto-split-config system args)
        explicit (adaptive-run/auto-split-config system (assoc args "--max-children" "3"))]
    (is (= 6 (:max-children implicit)))
    (is (false? (:max-children-explicit? implicit)))
    (is (fn? (:selector implicit)))
    (is (= 3 (:max-children explicit)))
    (is (true? (:max-children-explicit? explicit)))))


(deftest settle-actions-retain-worker-option-parsing
  (doseq [action ["promote" "reject"]]
    (let [parsed (@#'adaptive-cli/parse-command-args
                  action ["--out-dir" "/run" "--attempt" "attempt-id"
                          "--executor-script" "worker.py" "--timeout" "1"])]
      (is (= "worker.py" (get parsed "--executor-script")))
      (is (= "1" (get parsed "--timeout"))))))
