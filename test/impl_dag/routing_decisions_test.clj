(ns impl-dag.routing-decisions-test
  "Offline tests for wiring balanced routing and decision backends into real
  planning and re-evaluation: ranked candidates with factor breakdowns in
  planner and re-evaluation inputs, decision invocation through the injected
  adapter seams, durable planner/execution/dispatch/verifier decisions with
  confidence and evidence, freshness gates before validate/run, explicit
  unavailability for Kev/Jev/OpenJev without adapters, and standalone
  operation without OMH_HOME or Hermes.  Everything is in-memory or temp-dir;
  no network, process, or paid model is touched."
  (:require [charm.message :as msg]
            [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.judgment :as judgment]
            [observability.fakes :as fakes]
            [impl-dag.plan :as plan]
            [impl-dag.review :as review]
            [impl-dag.revisions :as revisions]
            [impl-dag.routing-decisions :as rd]
            [impl-dag.run :as run]
            [impl-dag.run-store :as run-store]
            [impl-dag.scripted-agent :as sa :refer [temp-dir]]
            [impl-dag.system :as system]
            [impl-dag.validate :as validate]))

;; ---------------------------------------------------------------------------
;; Pure payloads and decision documents
;; ---------------------------------------------------------------------------

(def ^:private pricing
  {"cheap" {"input_per_million" 0.1 "output_per_million" 0.1 "provider" "p1"}
   "pricey" {"input_per_million" 1.0 "output_per_million" 1.0 "provider" "p2"}})

(deftest ranked-payload-and-planner-ranking
  (let [fetch (fn [] ["cheap" "pricey"])
        {:keys [policy ranked payload]} (assoc (rd/planner-ranking fetch {} (:fs (system/make-system {})))
                                              :payload (rd/ranked-payload (:ranked (rd/planner-ranking fetch {} (:fs (system/make-system {}))))))]
    (is (= {:name "balanced"} policy))
    (is (= ["cheap" "pricey"] (mapv :model ranked)))
    (is (= "cheap" (get (first payload) "model")))
    (is (string? (get (first payload) "provider")))
    (is (map? (get (first payload) "factors")))
    (testing "ranking is best-effort: a dead fetch yields an empty ranking, not a failure"
      (let [dead (rd/planner-ranking (fn [] (throw (ex-info "offline" {}))) {} (:fs (system/make-system {})))]
        (is (= {:name "balanced"} (:policy dead)))
        (is (empty? (:ranked dead)))))
    (testing "an unknown provider policy still fails closed"
      (let [error (try (rd/planner-ranking fetch {"IMPL_DAG_PROVIDER_POLICY" "anyscale"}
                                            (:fs (system/make-system {})))
                       (catch clojure.lang.ExceptionInfo exc exc))]
        (is (some? error))))))

(deftest planner-decision-document-carries-confidence-evidence-and-freshness
  (let [stats {"cheap" {"bets" 6 "good_rate" 0.8333}}
        ranking (rd/planner-ranking (fn [] ["cheap" "pricey"]) {} (:fs (system/make-system {})))
        doc (rd/planner-decision-document
             {"profile" "cost" "model" "pm" "source" "judgment"}
             {:backend :judgment :policy (:policy ranking) :ranked (:ranked ranking)
              :model-stats stats :pricing pricing})]
    (is (= "high" (get doc "confidence")) "six verified bets is high confidence")
    (is (= 2 (count (get doc "ranked_candidates"))))
    (is (= "judgment" (get doc "decision_backend")))
    (is (= "balanced" (get doc "provider_policy")))
    (is (some #(= "catalog" (get % "kind")) (get doc "evidence")))
    (is (some #(= "history" (get % "kind")) (get doc "evidence"))
        "history evidence names the verified sample")
    (is (= (rd/freshness-block ["cheap" "pricey"] "judgment" "balanced")
           (get doc "freshness")))
    (testing "no history means low confidence with explicit evidence"
      (let [doc (rd/planner-decision-document
                 {"profile" "cost"}
                 {:backend :judgment :policy (:policy ranking) :ranked (:ranked ranking)
                  :model-stats {} :pricing pricing})]
        (is (= "low" (get doc "confidence")))
        (is (some #(str/includes? (get % "detail") "never free") (get doc "evidence")))))))

(deftest execution-dispatch-verifier-decision-documents
  (let [routing (judgment/routing {"dispatch_mode" "serial" "verification_model" "vm"
                               "decisions" {"a" {"needs_plan" true "plan_model" "pm" "exec_model" "em"}
                                            "b" {"needs_plan" false "exec_model" "em2"}}}
                              ["vm" "pm" "em" "em2"])
        stats {"em" {"bets" 4 "good_rate" 0.75}}
        exec (rd/execution-decision-document routing ["a" "b"] stats)]
    (is (= "vm" (get exec "verification_model")))
    (is (= "em" (get-in exec ["decisions" "a" "exec_model"])))
    (is (= "pm" (get-in exec ["decisions" "a" "plan_model"])))
    (is (= "medium" (get-in exec ["decisions" "a" "confidence"])) "4 bets is medium")
    (is (= "low" (get-in exec ["decisions" "b" "confidence"]))
        "an unrouted-in-history model is low confidence, never assumed")
    (is (some #(str/includes? (get % "detail") "no verified ledger history")
              (get-in exec ["decisions" "b" "evidence"]))))
  (let [dispatch (rd/dispatch-decision-document "serial" 1)]
    (is (= "serial" (get dispatch "dispatch_mode")))
    (is (= 1 (get dispatch "workers")))
    (is (seq (get dispatch "evidence"))))
  (let [routing (judgment/routing
                 {"dispatch_mode" "serial" "verification_model" "vm"
                  "decisions" {"a" {"needs_plan" false "exec_model" "em"
                                    "effort" "high" "temperature" 0.5
                                    "max_tokens" 4096 "timeout_seconds" 600}
                               "b" {"needs_plan" false "exec_model" "em2"}}}
                 ["vm" "em" "em2"])
        doc (rd/execution-decision-document routing ["a" "b"] {})]
    (testing "the durable execution decision retains the effective dispatch tunables"
      (is (= "high" (get-in doc ["decisions" "a" "effort"])))
      (is (= 0.5 (get-in doc ["decisions" "a" "temperature"])))
      (is (= 4096 (get-in doc ["decisions" "a" "max_tokens"])))
      (is (= 600 (get-in doc ["decisions" "a" "timeout_seconds"])))
      (is (not (some #(contains? (get-in doc ["decisions" "b"]) %) judgment/tunable-keys))
          "nodes without tunables stay free of them")))
  (let [passed (rd/verifier-decision-document "vm" "passed"
                                              {"implemented" true "evidence" "make test green"
                                               "checks" [{"kind" "positive"} {"kind" "negative"}]})
        failed (rd/verifier-decision-document "vm" "failed" {"error" "verdict unreadable"})]
    (is (= "passed" (get passed "result")))
    (is (some #(= "checks" (get % "kind")) (get passed "evidence")))
    (is (= "failed" (get failed "result")))
    (is (some #(str/includes? (get % "detail") "verdict unreadable") (get failed "evidence")))))

;; ---------------------------------------------------------------------------
;; Freshness
;; ---------------------------------------------------------------------------

(deftest freshness-blocks-and-stale-inputs
  (let [recorded (rd/freshness-block ["a" "b"] "judgment" "balanced")]
    (is (= recorded (rd/freshness-block ["b" "a"] "judgment" "balanced"))
        "fingerprints are order-insensitive")
    (is (not= recorded (rd/freshness-block ["a" "c"] "judgment" "balanced"))))
  (testing "stale-inputs names each changed input"
    (let [recorded (rd/freshness-block ["a"] "judgment" "balanced")
          current (rd/freshness-block ["a" "b"] "kev" "deepinfra")
          changes (rd/stale-inputs recorded current)]
      (is (= 3 (count changes)))
      (is (some #(str/includes? % "decision backend") changes))
      (is (some #(str/includes? % "provider policy") changes))
      (is (some #(str/includes? % "model inventory") changes)))
    (is (empty? (rd/stale-inputs (rd/freshness-block ["a"] "judgment" "balanced")
                                 (rd/freshness-block ["a"] "judgment" "balanced")))))
  (testing "inputs absent from the current block never compare stale (offline validation)"
    (is (empty? (rd/stale-inputs (rd/freshness-block ["a"] "judgment" "balanced")
                                 {"decision_backend" "judgment" "provider_policy" "balanced"}))))
  (testing "current-input-block skips an unreadable inventory but keeps env inputs"
    (let [current (rd/current-input-block (fn [] (throw (ex-info "offline" {}))) {})]
      (is (= "judgment" (get current "decision_backend")))
      (is (= "balanced" (get current "provider_policy")))
      (is (nil? (get current "model_fingerprint"))))
    (is (nil? (get (rd/current-input-block nil {}) "model_fingerprint"))))
  (testing "stale-input-problem composes the demand"
    (let [problem (rd/stale-input-problem (rd/freshness-block ["a"] "judgment" "balanced")
                                          (rd/freshness-block ["a" "b"] "kev" "balanced"))]
      (is (str/includes? problem "planning decisions are stale"))
      (is (str/includes? problem "re-run plan or record a fresh approval")))))

(deftest planner-and-validation-fingerprint-the-same-inventory
  (let [inventory ["eligible-deepinfra" "other-provider"]
        fetch-count (atom 0)
        fetch (fn [] (swap! fetch-count inc) inventory)
        env {"IMPL_DAG_PROVIDER_POLICY" "deepinfra"
             "IMPL_DAG_MODELS" "eligible-deepinfra"}
        ranking (rd/planner-ranking fetch env (:fs (system/make-system {})))
        doc (rd/planner-decision-document {"profile" "cost"}
                                          (assoc ranking :backend :judgment))
        recorded (get doc "freshness")]
    (is (= 1 @fetch-count) "ranking and freshness use one catalog observation")
    (is (= ["eligible-deepinfra"] (mapv :model (:ranked ranking)))
        "policy and configured shortlist still constrain ranking")
    (is (= (rd/model-fingerprint (:inventory ranking)) (get recorded "model_fingerprint"))
        "freshness binds the policy-eligible observed inventory, not the ranked subset")
    (is (nil? (rd/stale-input-problem recorded (rd/current-input-block (constantly inventory) env)))
        "a freshly planned restricted inventory validates unchanged")
    (is (nil? (rd/stale-input-problem recorded
                                     (rd/current-input-block
                                      (constantly ["other-provider" "eligible-deepinfra" "eligible-deepinfra"])
                                      env)))
        "ordering and duplicate IDs do not affect freshness")
    (is (str/includes? (or (rd/stale-input-problem
                            recorded
                            (rd/current-input-block
                             (constantly (conj inventory "new-deepinfra")) env)) "")
                       "model inventory")
        "real full-inventory changes still demand a fresh decision")))

(deftest empty-ranked-set-still-binds-an-observed-inventory
  (doseq [inventory [[] ["other-provider"]]]
    (let [env {"IMPL_DAG_PROVIDER_POLICY" "deepinfra"}
          ranking (rd/planner-ranking (constantly inventory) env (:fs (system/make-system {})))
          doc (json/read-str
               (json/write-str
                (rd/planner-decision-document {"profile" "cost"}
                                              (assoc ranking :backend :judgment))))]
      (is (empty? (:ranked ranking)))
      (is (= (rd/model-fingerprint (:inventory ranking)) (get-in doc ["freshness" "model_fingerprint"]))
          "observed inventory survives JSON even when no candidate is eligible")
      (is (nil? (rd/stale-input-problem (get doc "freshness")
                                       (rd/current-input-block (constantly inventory) env))))))
  (is (nil? (get (rd/planner-decision-document {} {:ranked []}) "freshness"))
      "an unobserved legacy inventory does not acquire a fabricated fingerprint"))

(deftest approval-freshness
  (let [digest (revisions/digest {"nodes" []} {})]
    (is (str/includes? (str (rd/approval-problem {"decision" "accept"} digest))
                       "does not name the digest it approves")
        "deliberate divergence: the Python oracle accepts an approval without a digest")
    (is (nil? (rd/approval-problem {"decision" "accept" "digest" digest} digest)))
    (let [problem (rd/approval-problem {"decision" "accept" "digest" "deadbeef"} digest)]
      (is (str/includes? problem "approval is stale"))
      (is (str/includes? problem "fresh approval after model, backend, or routing changes")))))

;; ---------------------------------------------------------------------------
;; Planning: decision backend invocation and unavailability
;; ---------------------------------------------------------------------------

(defn- plan-args [dir & more]
  (into ["--profile" "cost" "--model" "pm" "--strategy" "single-node" "--out-dir" dir] more))

(defn- invoke-plan [system argv]
  (try {:exit (plan/command system argv)}
       (catch clojure.lang.ExceptionInfo e {:error (ex-message e)})))

(defn- planning-system [env agent]
  (assoc (system/make-system {:env env :fetch (fn [] sa/default-models)}) :agent agent))

(def ^:private plan-dag {"task" "T" "nodes" [(sa/node "a")]})

(defn- planner-writer [dag-path]
  (fn [_] {:writes {dag-path (json/write-str plan-dag)}}))

(deftest plan-invokes-the-configured-decision-backend-through-the-seam
  (testing "an explicitly configured kev/jev/openjev backend without an adapter is unavailable"
    (doseq [backend ["kev" "jev" "openjev"]]
      (let [dir (str (temp-dir) "/out")
            sys (planning-system {"IMPL_DAG_DECISION_BACKEND" backend}
                                 (:agent (sa/scripted-agent)))
            r (invoke-plan sys (conj (plan-args dir) "--task" "x"))]
        (is (str/includes? (:error r) (str "decision backend '" backend "' is not available"))
            (str backend " must fail explicitly without an injected adapter")))))
  (testing "an injected adapter under :decision-backends receives the budget request"
    (let [dir (str (temp-dir) "/out")
          seen (atom nil)
          sys (assoc (planning-system {"IMPL_DAG_DECISION_BACKEND" "kev"}
                                      (:agent (sa/scripted-agent {"planner" (planner-writer (str dir "/dag.json"))})))
                     :decision-backends {"kev" (fn [request]
                                                 (reset! seen request)
                                                 {"forward_rounds" 1 "backward_rounds" 1 "forward_nodes" 8})})
          r (invoke-plan sys (conj (plan-args dir) "--task" "route me"))]
      (is (= 0 (:exit r)) (str r))
      (is (= "route me" (:brief @seen)) "the adapter saw the frozen brief")
      (is (= 64 (get-in @seen [:ceilings "forward_nodes"]))
          "the request carries the operator ceilings")
      (let [decision (json/read-str (slurp (str dir "/planner-decision.json")))
            feature (json/read-str (slurp (str dir "/feature.json")))]
        (is (= "kev" (get decision "decision_backend")))
        (is (= 8 (get-in feature ["adaptive_budget" "forward-node-cap"]))
            "the adapter's recommendation was applied under the ceilings"))))
  (testing "the default judgment backend without any recommender still plans standalone"
    (let [dir (str (temp-dir) "/out")
          sys (planning-system {} (:agent (sa/scripted-agent {"planner" (planner-writer (str dir "/dag.json"))})))
          r (invoke-plan sys (conj (plan-args dir) "--task" "standalone"))]
      (is (= 0 (:exit r)) (str r))
      (let [decision (json/read-str (slurp (str dir "/planner-decision.json")))
            feature (json/read-str (slurp (str dir "/feature.json")))]
        (is (= "judgment" (get decision "decision_backend")))
        (is (= "default" (get-in feature ["adaptive_budget" "source"]))
            "no recommender means deterministic defaults, no Judgment server required")))))

(deftest restricted-plan-validates-against-its-observed-inventory
  (let [dir (str (temp-dir) "/out")
        inventory ["planner-deepinfra" "other-provider"]
        env {"IMPL_DAG_PROVIDER_POLICY" "deepinfra"}
        sys (assoc (planning-system
                    env (:agent (sa/scripted-agent
                                 {"planner" (planner-writer (str dir "/dag.json"))})))
                   :fetch (constantly inventory))
        result (invoke-plan sys ["--profile" "cost" "--model" "planner-deepinfra"
                                 "--strategy" "single-node" "--out-dir" dir "--task" "restricted plan"])]
    (is (= 0 (:exit result)) (str result))
    (let [decision (json/read-str (slurp (str dir "/planner-decision.json")))]
      (is (= ["planner-deepinfra"] (mapv #(get % "model") (get decision "ranked_candidates"))))
      (is (= (rd/model-fingerprint ["planner-deepinfra"]) (get-in decision ["freshness" "model_fingerprint"]))))
    (is (= 0 (validate/run sys ["--out-dir" dir]))
        "the real plan and validation entry points agree")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"model inventory"
                         (validate/run (assoc sys :fetch (constantly ["other-provider"]))
                                       ["--out-dir" dir]))
        "removing the eligible model changes the policy-eligible observed inventory")))

;; ---------------------------------------------------------------------------
;; Re-evaluation inputs carry ranked candidates with factor breakdowns
;; ---------------------------------------------------------------------------

(deftest reevaluation-prompt-carries-ranked-factor-breakdowns
  (fx/with-temp-dir
    (fn [dir]
      (let [proposed {"needs_plan" false "exec_model" "exec-1"
                      "time_estimates" {"cost" 15 "fast" 5}
                      "cost_estimate" {"status" "unavailable" "usd" nil "reason" "test"}}
            script (fn [call]
                     (let [path (second (re-find #"Write valid JSON to this exact path:\n([^\n]+)" (:prompt call)))]
                       {:writes {path (json/write-str proposed)}}))
            fake (sa/scripted-agent {"evaluation" script})
            system (assoc (fx/make-system) :agent (:agent fake) :env {}
                          :fetch (fn [] ["exec-0" "exec-1" "verifier"]))
            store (run-store/run-store system dir)
            source {:dag (fx/dag-of (fx/node "a" []))
                    :routing (fx/routing-for "a")
                    :evaluation-models {"a" "exec-1"}
                    :candidates ["exec-0" "exec-1"]}
            result (@#'review/run-reevaluation! system {} store source "a")
            prompt (:prompt (first @(:calls fake)))]
        (is (= "exec-1" (get-in result [:routing "decisions" "a" "exec_model"])))
        (is (str/includes? prompt "Ranked candidates with factor breakdowns:"))
        (is (str/includes? prompt "\"factors\"") "factor breakdowns are delivered in the input")
        (is (str/includes? prompt "exec-1"))))))

(deftest model-picker-preserves-executor-verifier-independence
  (let [model (assoc (review/review-model (fx/dag-of (fx/node "a" [])) (fx/routing-for "a") "a")
                     :candidates ["exec-0" "verifier"])
        [opened _] (review/update-review {:model model :status :review} (msg/key-press "M"))
        [moved _] (review/update-review opened (msg/key-press :down))
        [blocked command] (review/update-review moved (msg/key-press :enter))]
    (is (nil? command))
    (is (str/includes? (:message blocked) "independent verification model")
        "the routing's verifier can never be picked as an execution model")
    (is (= "exec-0" (get-in blocked [:model :routing "decisions" "a" "exec_model"]))
        "the routing is unchanged")))

;; ---------------------------------------------------------------------------
;; Run: durable decisions and freshness gates
;; ---------------------------------------------------------------------------

(defn- run-args [dir]
  ["--profile" "cost" "--out-dir" dir "--routing" "routing.json"])

(defn- invoke-run [system argv]
  (let [out (java.io.StringWriter.) err (java.io.StringWriter.)]
    (binding [*out* out *err* err]
      (try {:exit (run/command (sa/in-worktree system argv) argv)}
           (catch clojure.lang.ExceptionInfo e {:error (ex-message e)})))))

(defn- run-system [agent env]
  (assoc (system/make-system {:env env :fetch (fn [] sa/default-models)}) :agent agent))

(deftest run-records-durable-decisions-with-confidence-and-evidence
  (let [dir (sa/build-out-dir! (temp-dir))
        {:keys [agent]} (sa/scripted-agent)
        r (invoke-run (run-system agent {}) (run-args dir))]
    (is (= 0 (:exit r)) (str r))
    (let [execution (json/read-str (slurp (io/file dir "execution-decision.json")))
          dispatch (json/read-str (slurp (io/file dir "dispatch-decision.json")))
          verifier (json/read-str (slurp (io/file dir "verifier-decision.json")))]
      (is (= "em1" (get-in execution ["decisions" "a" "exec_model"])))
      (is (= "pm" (get-in execution ["decisions" "a" "plan_model"])))
      (is (contains? (get-in execution ["decisions" "a"]) "confidence"))
      (is (seq (get-in execution ["decisions" "a" "evidence"])))
      (is (= "low" (get-in execution ["decisions" "a" "confidence"]))
          "no ledger history in tests means low confidence, never assumed")
      (is (= "vm" (get execution "verification_model")))
      (is (= "serial" (get dispatch "dispatch_mode")))
      (is (seq (get dispatch "evidence")))
      (is (= "passed" (get verifier "result")))
      (is (= "vm" (get verifier "verification_model")))
      (is (some #(= "checks" (get % "kind")) (get verifier "evidence"))))))

(deftest run-rejects-stale-approval-and-stale-planning-inputs
  (testing "an approval whose digest no longer matches the routing is stale"
    (let [dir (sa/build-out-dir! (temp-dir))
          _ (spit (io/file dir "dag-review.json")
                  (json/write-str {"decision" "accept" "digest" "deadbeef"}))
          {:keys [agent]} (sa/scripted-agent)
          r (invoke-run (run-system agent {}) (run-args dir))]
      (is (str/includes? (:error r) "approval is stale"))
      (is (str/includes? (:error r) "fresh approval"))))
  (testing "a matching recorded digest is accepted"
    (let [dir (sa/build-out-dir! (temp-dir))
          raw-dag (json/read-str (slurp (io/file dir "dag.json")))
          raw-routing (json/read-str (slurp (io/file dir "routing.json")))
          _ (spit (io/file dir "dag-review.json")
                  (json/write-str {"decision" "accept"
                                   "digest" (revisions/digest raw-dag raw-routing)}))
          {:keys [agent]} (sa/scripted-agent)
          r (invoke-run (run-system agent {}) (run-args dir))]
      (is (= 0 (:exit r)) (str r))))
  (testing "recorded planning inputs that changed block dispatch"
    (let [dir (sa/build-out-dir! (temp-dir))
          _ (spit (io/file dir "planner-decision.json")
                  (json/write-str {"freshness" (rd/freshness-block sa/default-models "kev" "balanced")}))
          {:keys [agent]} (sa/scripted-agent)
          r (invoke-run (run-system agent {}) (run-args dir))]
      (is (str/includes? (:error r) "planning decisions are stale"))
      (is (str/includes? (:error r) "re-run plan or record a fresh approval"))))
  (testing "matching recorded planning inputs pass the gate"
    (let [dir (sa/build-out-dir! (temp-dir))
          _ (spit (io/file dir "planner-decision.json")
                  (json/write-str {"freshness" (rd/freshness-block sa/default-models "judgment" "balanced")}))
          {:keys [agent]} (sa/scripted-agent)
          r (invoke-run (run-system agent {}) (run-args dir))]
      (is (= 0 (:exit r)) (str r)))))

;; ---------------------------------------------------------------------------
;; Validate: freshness gates before the command passes
;; ---------------------------------------------------------------------------

(defn- invoke-validate [system args]
  (try {:exit (validate/run system args)}
       (catch clojure.lang.ExceptionInfo e {:error (ex-message e)})))

(deftest validate-enforces-freshness-before-passing
  (fx/with-temp-dir
    (fn [dir]
      (let [dag (fx/dag-of (fx/node "a" []))
            routing (fx/routing-for "a")
            sys (system/make-system {:env {} :fetch (fn [] ["exec-0" "verifier"])})
            write! #(do (spit (io/file dir "dag.json") (json/write-str dag))
                        (spit (io/file dir "routing.json") (json/write-str routing)))]
        (testing "a stale recorded approval digest fails validation"
          (write!)
          (spit (io/file dir "dag-review.json")
                (json/write-str {"decision" "accept" "digest" "deadbeef"}))
          (let [r (invoke-validate sys ["--out-dir" dir "--routing" (str dir "/routing.json")])]
            (is (str/includes? (:error r) "approval is stale"))))
        (testing "a matching digest validates"
          (spit (io/file dir "dag-review.json")
                (json/write-str {"decision" "accept" "digest" (revisions/digest dag routing)}))
          (let [r (invoke-validate sys ["--out-dir" dir "--routing" (str dir "/routing.json")])]
            (is (= 0 (:exit r)) (str r))))
        (testing "stale recorded planning inputs fail validation even without routing"
          (spit (io/file dir "planner-decision.json")
                (json/write-str {"freshness" (rd/freshness-block ["someone-else"] "judgment" "balanced")}))
          (let [r (invoke-validate sys ["--out-dir" dir])]
            (is (str/includes? (:error r) "planning decisions are stale"))))
        (testing "matching recorded inputs validate"
          (spit (io/file dir "planner-decision.json")
                (json/write-str {"freshness" (rd/freshness-block ["exec-0" "verifier"] "judgment" "balanced")}))
          (is (= 0 (:exit (invoke-validate sys ["--out-dir" dir])))))
        (testing "legacy out-dirs without recorded inputs impose no freshness gate"
          (.delete (io/file dir "planner-decision.json"))
          (.delete (io/file dir "dag-review.json"))
          (is (= 0 (:exit (invoke-validate sys ["--out-dir" dir])))))))))

;; ---------------------------------------------------------------------------
;; Standalone operation: no OMH_HOME, no Hermes
;; ---------------------------------------------------------------------------

(deftest standalone-operation-needs-no-omh-home-or-hermes
  (fx/with-temp-dir
    (fn [dir]
      (let [out (str dir "/out")
            system (system/make-system {:env {} :fetch (fn [] ["exec-0" "verifier"])})]
        (spit (io/file dir "dag.json") (json/write-str (fx/dag-of (fx/node "a" []))))
        (spit (io/file dir "routing.json") (json/write-str (fx/routing-for "a")))
        (is (nil? (get (:env system) "OMH_HOME")))
        (testing "adaptive projection works with an empty environment"
          (is (= 0 (adaptive-cli/command system ["projection" "--out-dir" dir]))))
        (testing "adaptive review --print works with an empty environment"
          (is (= 0 (adaptive-cli/command system ["review" "--out-dir" out
                                                 "--dag" (str dir "/dag.json")
                                                 "--routing" (str dir "/routing.json")
                                                 "--print"]))))))))

;; ---------------------------------------------------------------------------
;; Provider-policy-eligible inventory freshness
;; ---------------------------------------------------------------------------

(deftest current-inventory-freshness-uses-the-planners-provider-policy
  (let [models ["local" "cheap-di" "verify-di"]
        prices {"cheap-di" {"provider" "deepinfra"} "verify-di" {"provider" "deepinfra"}}
        fs (:filesystem (fakes/fake-filesystem))
        _ (.write-atomic! fs "/tmp/pricing.json" (json/write-str prices))
        env {"IMPL_DAG_PROVIDER_POLICY" "deepinfra"
             "IMPL_DAG_PRICING" "/tmp/pricing.json"}
        system {:fs fs :env env}
        recorded (rd/freshness-block ["cheap-di" "verify-di"] "judgment" "deepinfra")]
    (is (= recorded (rd/current-input-block (constantly models) env system)))
    (is (seq (rd/stale-inputs recorded
                 (rd/current-input-block (constantly ["cheap-di"]) env system))))))
