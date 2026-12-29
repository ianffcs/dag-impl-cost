(ns impl-dag.model-facts-entrypoints-test
  "A8 offline coverage through the public model-facts entrypoints."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as jio]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.deepinfra-candidates :as deepinfra-candidates]
            [impl-dag.model-facts :as model-facts]
            [impl-dag.plan :as plan]
            [impl-dag.revisions :as revisions]
            [impl-dag.role-election :as role-election]
            [impl-dag.run :as run]
            [impl-dag.run-store :as run-store]
            [impl-dag.scripted-agent :as scripted-agent]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]))

(def ^:private roles
  ["breaking_planning" "manager" "merger" "revisor"])

(defn- response-for
  [selected fallbacks]
  {"answers"
   {"role_election"
    (into {}
          (map (fn [role]
                 [role {"model" (get selected role)
                        "fallback" (get fallbacks role [])}]))
          roles)}})

(defn- offline-election-system
  [entries adapter]
  {:env {}
   :fs (:filesystem (fakes/fake-filesystem))
   :fetch-facts (fn [] @entries)
   :decision-backends {"judgment" adapter}})

(defn- selected-all
  [model]
  (zipmap roles (repeat model)))

(defn- captured-run
  [system]
  (let [out (java.io.StringWriter.)]
    {:code (binding [*out* out]
             (deepinfra-candidates/run system []))
     :out (str out)}))

(defn- cli-system
  [entries selected]
  (let [entry-calls (atom 0)
        id-calls (atom 0)
        election-calls (atom 0)
        election-requests (atom [])
        {:keys [agent calls]} (scripted-agent/scripted-agent)
        system (assoc (fx/make-system)
                      :env {}
                      :fetch (fn []
                               (swap! id-calls inc)
                               (mapv #(get % "id") entries))
                      :fetch-facts (fn []
                                     (swap! entry-calls inc)
                                     entries)
                      :decision-backends
                      {"judgment" (fn [request]
                                (swap! election-calls inc)
                                (swap! election-requests conj request)
                                (response-for selected {}))}
                      :agent agent)]
    {:system system
     :entry-calls entry-calls
     :id-calls id-calls
     :election-calls election-calls
     :election-requests election-requests
     :agent-calls calls}))

(defn- route-with-plan
  [exec-model plan-model]
  (-> (fx/routing-for "n1")
      (assoc-in ["decisions" "n1" "exec_model"] exec-model)
      (assoc-in ["decisions" "n1" "needs_plan"] true)
      (assoc-in ["decisions" "n1" "plan_model"] plan-model)))

(defn- seed-adaptive-run!
  [system dir routing]
  (revisions/activate!
   system
   (run-store/run-store system dir)
   (fx/reviewed (fx/dag-of (fx/node "n1" [])) routing)
   nil))

(defn- invoke-adaptive
  [system dir]
  (try
    {:exit (adaptive-cli/command
            system ["run" "--out-dir" dir
                    "--executor-argv" "[\"/usr/bin/false\"]"
                    "--verifier-argv" "[\"/usr/bin/false\"]"])}
    (catch Exception e {:error (.getMessage e)})))

(defn- invoke-run
  [system dir]
  (try
    {:exit (run/command (assoc system :worktree dir) ["--profile" "cost" "--out-dir" dir
                                "--routing" "routing.json"])}
    (catch Exception e {:error (.getMessage e)})))

(deftest elect-entrypoint-keeps-exact-authorization-and-filters-fallbacks
  (testing "elect! sends only exact authorized ids and refuses an unauthorized model"
    (let [eligible ["alpha-model" "beta-model"]
          entries (atom [{"id" "alpha-model" "provider" "provider-a"}
                         {"id" "beta-model" "provider" "provider-b"}])
          requests (atom [])
          system (offline-election-system
                  entries
                  (fn [request]
                    (swap! requests conj request)
                    (response-for (selected-all "alpha-model")
                                  (zipmap roles (repeat ["beta-model" "not-authorized"])))))
          elected (role-election/elect! system eligible "offline-entrypoint" "judgment")
          question (get-in (first @requests) ["questions" "role_election"])]
      (is (= 1 (count @requests)))
      (is (= eligible (get (first @requests) "eligible")))
      (is (= "alpha-model" (get-in elected [:revisor :model])))
      (is (= ["beta-model"] (get-in elected [:revisor :fallback])))
      (is (str/includes? (get-in question ["criteria" "revisor"]) "alpha-model"))
      (is (str/includes? (get-in question ["criteria" "revisor"]) "beta-model"))
      (is (not (str/includes? (get-in question ["criteria" "revisor"]) "not-authorized"))))
    (let [eligible ["alpha-model" "beta-model"]
          entries (atom [{"id" "alpha-model" "provider" "provider-a"}
                         {"id" "beta-model" "provider" "provider-b"}])
          system (offline-election-system
                  entries
                  (fn [_]
                    (response-for (selected-all "not-authorized") {})))]
      (is (thrown? Exception
                   (role-election/elect! system eligible "offline-invalid" "judgment"))))))

(deftest elect-entrypoint-provider-independence-is-fail-closed
  (let [eligible ["exec-model" "review-model"]
        entries (atom [{"id" "exec-model" "provider" "shared-provider"}
                       {"id" "review-model" "provider" "shared-provider"}])
        system (offline-election-system
                entries
                (fn [_]
                  (response-for {"breaking_planning" "exec-model"
                                 "manager" "exec-model"
                                 "merger" "exec-model"
                                 "revisor" "review-model"} {})))
        elected (role-election/elect! system eligible "offline-independence" "judgment")
        facts (model-facts/facts @entries {})
        routing {"node-1" {"exec_model" "exec-model"}}]
    (testing "same known provider is rejected after a real elect! result"
      (is (thrown? Exception
                   (role-election/check-revisor-independent! elected routing facts))))
    (testing "different providers remain a positive independent control"
      (let [different [{"id" "exec-model" "provider" "provider-a"}
                       {"id" "review-model" "provider" "provider-b"}]]
        (is (nil? (role-election/check-revisor-independent!
                   elected routing (model-facts/facts different {}))))))
    (testing "unknown and conflicting provider evidence are not misclassified as same"
      (let [unknown [{"id" "exec-model"} {"id" "review-model"}]
            conflicting [{"id" "exec-model" "provider" "shared-provider"}
                         {"id" "review-model" "provider" "shared-provider"}]
            pinned {"review-model" {"provider" "other-provider"}}]
        (is (nil? (role-election/check-revisor-independent!
                   elected routing (model-facts/facts unknown {}))))
        (is (nil? (role-election/check-revisor-independent!
                   elected routing (model-facts/facts conflicting pinned))))))))

(deftest elect-entrypoint-cache-invalidates-when-sourced-facts-change
  (let [eligible ["alpha-model" "beta-model"]
        entries (atom [{"id" "alpha-model" "provider" "provider-a"}
                       {"id" "beta-model" "provider" "provider-b"}])
        calls (atom 0)
        system (offline-election-system
                entries
                (fn [_]
                  (swap! calls inc)
                  (response-for (selected-all "alpha-model") {})))
        out-dir "/offline-run"]
    (testing "unchanged facts reuse the persisted election"
      (let [first-election (role-election/elect! system eligible "cache-check" "judgment" out-dir)
            reused-election (role-election/elect! system eligible "cache-check" "judgment" out-dir)]
        (is (= first-election reused-election))
        (is (= 1 @calls))))
    (testing "provider fact changes invalidate the cached election"
      (swap! entries assoc 0 {"id" "alpha-model" "provider" "provider-c"})
      (let [refreshed (role-election/elect! system eligible "cache-check" "judgment" out-dir)]
        (is (= 2 @calls))
        (is (= "alpha-model" (get-in refreshed [:revisor :model])))))))

(deftest deepinfra-run-entrypoint-uses-only-authorized-facts
  (let [entries [{"id" "authorized-one" "provider" "deepinfra"}
                 {"id" "authorized-two" "provider" "deepinfra"}
                 {"id" "suffix-only-di"}
                 {"id" "name-deepinfra-but-other-provider" "provider" "openai"}
                 {"id" "unknown-provider"}]
        fs (:filesystem (fakes/fake-filesystem))
        fetch-calls (atom 0)
        system (system/make-system
                {:env {"IMPL_DAG_PRICING" "/offline/pricing.json"}
                 :fs fs
                 :fetch (fn [] (swap! fetch-calls inc) [])
                 :fetch-facts (fn [] entries)})
        {:keys [code out]} (captured-run system)
        candidates (get (json/read-str out) "candidates")]
    (is (= 0 code))
    (is (= ["authorized-one" "authorized-two"] candidates))
    (is (zero? @fetch-calls))))

(deftest adaptive-cli-checks-provider-independence-before-dispatch-and-cache-use
  (let [entries [{"id" "exec-model" "provider" "provider-a"}
                 {"id" "plan-model" "provider" "provider-b"}
                 {"id" "review-model" "provider" "provider-a"}]
        selected (assoc (selected-all "exec-model") "revisor" "review-model")]
    (fx/with-temp-dir
      (fn [dir]
        (let [{:keys [system entry-calls id-calls election-calls election-requests]}
              (cli-system entries selected)
              routing (route-with-plan "exec-model" "plan-model")]
          (seed-adaptive-run! system dir routing)
          (let [first-result (invoke-adaptive system dir)
                cached-result (invoke-adaptive system dir)]
            (is (str/includes? (:error first-result) "shares provider") (str first-result))
            (is (str/includes? (:error cached-result) "shares provider") (str cached-result))
            (is (= 1 @election-calls) "second attempt reuses cached election")
            (is (= ["exec-model" "plan-model" "review-model"]
                   (get (first @election-requests) "eligible")))
            (is (= 2 @entry-calls) "each attempt obtains one authorized snapshot")
            (is (zero? @id-calls) "identity is derived from the same fact snapshot")))))))

(deftest adaptive-cli-checks-needed-plan-model-and-rejects-unproven-provider
  (testing "a revisor sharing the needed plan model's provider is refused"
    (fx/with-temp-dir
      (fn [dir]
        (let [entries [{"id" "exec-model" "provider" "provider-a"}
                       {"id" "plan-model" "provider" "provider-b"}
                       {"id" "review-model" "provider" "provider-b"}]
              selected (assoc (selected-all "exec-model") "revisor" "review-model")
              {:keys [system]} (cli-system entries selected)]
          (seed-adaptive-run! system dir (route-with-plan "exec-model" "plan-model"))
          (is (str/includes? (:error (invoke-adaptive system dir)) "shares provider")))))
  (testing "unknown or conflicting evidence cannot establish independence"
    (doseq [review-entry [{"id" "review-model"}
                          {"id" "review-model" "provider" "provider-a"}]]
      (fx/with-temp-dir
        (fn [dir]
          (let [entries (conj [{"id" "exec-model" "provider" "provider-a"}
                               {"id" "plan-model" "provider" "provider-b"}]
                              review-entry)
                ;; The conflicting variant is produced by pinned evidence below.
                system0 (cli-system entries
                                    (assoc (selected-all "exec-model") "revisor" "review-model"))
                system (if (get review-entry "provider")
                         (let [pricing-path (str dir "/pricing.json")]
                           (fx/write-file! pricing-path
                                           (json/write-str {"review-model" {"provider" "provider-c"}}))
                           (update system0 :system assoc :env {"IMPL_DAG_PRICING" pricing-path}))
                         system0)]
            (seed-adaptive-run! (:system system) dir (route-with-plan "exec-model" "plan-model"))
            (is (str/includes? (:error (invoke-adaptive (:system system) dir))
                               "provider independence")))))))))

(deftest legacy-run-entrypoint-checks-elected-revisor-against-exec-and-plan
  (let [entries [{"id" "pm" "provider" "provider-shared"}
                 {"id" "em1" "provider" "provider-a"}
                 {"id" "em2" "provider" "provider-c"}
                 {"id" "vm" "provider" "provider-v"}
                 {"id" "review-model" "provider" "provider-shared"}]
        selected (assoc (selected-all "em1") "revisor" "review-model")]
    (fx/with-temp-dir
      (fn [dir]
        (let [{:keys [system entry-calls id-calls election-calls agent-calls election-requests]}
              (cli-system entries selected)]
          (scripted-agent/build-out-dir!
           dir :verifier "vm"
           :decisions scripted-agent/oracle-decisions)
          (let [result (invoke-run system dir)]
            (is (str/includes? (:error result) "shares provider") (str result))
            (is (empty? @agent-calls) "provider refusal occurs before stage dispatch")
            (is (= 1 @entry-calls))
            (is (= ["em1" "em2" "pm" "review-model" "vm"]
                   (get (first @election-requests) "eligible")))
            (is (zero? @id-calls) "run identity comes from the facts snapshot")
            (is (= 1 @election-calls))))))))

(deftest adaptive-cli-checks-elected-default-model-before-dispatch
  (let [entries [{"id" "default-model" "provider" "provider-shared"}
                 {"id" "review-model" "provider" "provider-shared"}]
        selected (assoc (selected-all "default-model") "revisor" "review-model")
        draft-routing {"dispatch_mode" "parallel"
                       "verification_model" "verify-model"
                       "decisions" {"n1" {"needs_plan" false}}}]
    (fx/with-temp-dir
      (fn [dir]
        (let [{:keys [system]} (cli-system entries selected)]
          (fx/write-file! (str dir "/routing.json") (json/write-str draft-routing))
          (is (str/includes? (:error (invoke-adaptive system dir)) "shares provider")))))))

(deftest run-entrypoint-allows-proven-different-provider-positive-control
  (let [entries [{"id" "pm" "provider" "provider-p"}
                 {"id" "em1" "provider" "provider-a"}
                 {"id" "em2" "provider" "provider-c"}
                 {"id" "vm" "provider" "provider-v"}
                 {"id" "review-model" "provider" "provider-r"}]
        selected (assoc (selected-all "em1") "revisor" "review-model")]
    (fx/with-temp-dir
      (fn [dir]
        (let [{:keys [system agent-calls]} (cli-system entries selected)]
          (scripted-agent/build-out-dir!
           dir :verifier "vm"
           :decisions scripted-agent/oracle-decisions)
          (let [result (invoke-run system dir)]
            (is (= 0 (:exit result)) (str result))
            (is (seq @agent-calls) "different known providers allow dispatch")))))))

(deftest run-entrypoint-preserves-ids-only-compatibility
  (let [entries [{"id" "pm" "provider" "provider-p"}
                 {"id" "em1" "provider" "provider-a"}
                 {"id" "em2" "provider" "provider-c"}
                 {"id" "vm" "provider" "provider-v"}
                 {"id" "review-model" "provider" "provider-r"}]
        selected (assoc (selected-all "em1") "revisor" "review-model")]
    (testing "a legacy ids-only inventory still permits distinct exact ids"
      (fx/with-temp-dir
        (fn [dir]
          (let [{:keys [system agent-calls]} (cli-system entries selected)
                system (dissoc system :fetch-facts)]
            (scripted-agent/build-out-dir!
             dir :verifier "vm"
             :decisions scripted-agent/oracle-decisions)
            (is (= 0 (:exit (invoke-run system dir))))
            (is (seq @agent-calls)))))
    (testing "the exact-id refusal remains active without provider facts"
      (fx/with-temp-dir
        (fn [dir]
          (let [{:keys [system agent-calls]} (cli-system entries
                                                         (assoc selected "revisor" "em1"))
                system (dissoc system :fetch-facts)]
            (scripted-agent/build-out-dir!
             dir :verifier "vm"
             :decisions scripted-agent/oracle-decisions)
            (let [result (invoke-run system dir)]
              (is (str/includes? (:error result) "must differ from every exec/plan model"))
              (is (empty? @agent-calls))))))))))

(deftest configured-facts-port-failure-stops-run-adaptive-and-plan-before-dispatch
  (let [secret "private-provider-backend-token"
        fetch-calls (atom 0)
        id-calls (atom 0)
        election-calls (atom 0)
        agent-calls (atom 0)
        failing-fetch (fn []
                        (swap! fetch-calls inc)
                        (throw (ex-info secret {:secret secret})))
        entries [{"id" "exec-model" "provider" "provider-a"}
                 {"id" "review-model" "provider" "provider-r"}]
        selected (assoc (selected-all "exec-model") "revisor" "review-model")
        {base :system} (cli-system entries selected)
        base (assoc base
                    :fetch (fn [] (swap! id-calls inc) ["exec-model" "review-model"])
                    :fetch-facts failing-fetch
                    :decision-backends {"judgment" (fn [_] (swap! election-calls inc)
                                                     (response-for selected {}))}
                    :agent (fn [_] (swap! agent-calls inc) {}))]
    (testing "legacy run fails closed without fallback or dispatch"
      (fx/with-temp-dir
        (fn [dir]
          (let [result (invoke-run base dir)]
            (is (:error result) (str result))
            (is (not (str/includes? (:error result) secret)) (str result))
            (is (= 1 @fetch-calls))
            (is (zero? @id-calls))
            (is (zero? @election-calls))
            (is (zero? @agent-calls))))))
    (testing "adaptive run fails closed without fallback or dispatch"
      (reset! fetch-calls 0)
      (reset! id-calls 0)
      (reset! election-calls 0)
      (reset! agent-calls 0)
      (fx/with-temp-dir
        (fn [dir]
          (seed-adaptive-run! base dir (route-with-plan "exec-model" "exec-model"))
          (let [result (invoke-adaptive base dir)]
            (is (:error result) (str result))
            (is (not (str/includes? (:error result) secret)) (str result))
            (is (= 1 @fetch-calls))
            (is (zero? @id-calls))
            (is (zero? @election-calls))
            (is (zero? @agent-calls))))))
    (testing "plan fails closed without fallback or dispatch"
      (reset! fetch-calls 0)
      (reset! id-calls 0)
      (reset! election-calls 0)
      (reset! agent-calls 0)
      (fx/with-temp-dir
        (fn [dir]
          (let [result (try
                         {:exit (plan/command base ["--profile" "cost" "--model" "exec-model"
                                                   "--strategy" "single-node" "--out-dir" dir
                                                   "--task" "offline plan"])}
                         (catch Exception e {:error (.getMessage e)}))]
            (is (:error result) (str result))
            (is (not (str/includes? (:error result) secret)) (str result))
            (is (= 1 @fetch-calls))
            (is (zero? @id-calls))
            (is (zero? @election-calls))
            (is (zero? @agent-calls))))))))

(deftest plan-entrypoint-uses-the-authorized-facts-snapshot-for-election-and-ranking
  (let [entries [{"id" "pm" "provider" "provider-p"}
                 {"id" "em1" "provider" "provider-a"}
                 {"id" "em2" "provider" "provider-c"}
                 {"id" "vm" "provider" "provider-v"}
                 {"id" "review-model" "provider" "provider-r"}]
        selected (assoc (selected-all "pm") "revisor" "review-model")
        entry-calls (atom 0)
        id-calls (atom 0)
        election-calls (atom 0)
        election-requests (atom [])
        dag {"task" "offline plan"
             "nodes" [{"id" "n1" "brief" "offline" "deps" [] "writes" ["n1"]}]}
        adapter (fn [request]
                  (swap! election-calls inc)
                  (swap! election-requests conj request)
                  (response-for selected {}))
        base (system/make-system
              {:env {}
               :fetch (fn [] (swap! id-calls inc) (mapv #(get % "id") entries))
               :fetch-facts (fn [] (swap! entry-calls inc) entries)})
        {:keys [agent]} (scripted-agent/scripted-agent
                         {"planner" (fn [call]
                                      {:writes {(str (.getParent (jio/file (:json-path call))) "/dag.json")
                                                (json/write-str dag)}})})
        system (assoc base :decision-backends {"judgment" adapter} :agent agent)]
    (fx/with-temp-dir
      (fn [dir]
        (let [result (try
                       {:exit (plan/command system ["--profile" "cost" "--model" "pm"
                                                   "--strategy" "single-node" "--out-dir" dir
                                                   "--task" "offline plan"])}
                       (catch Exception e {:error (.getMessage e)}))]
          (is (= 0 (:exit result)) (str result))
          (is (= 1 @entry-calls))
          (is (= ["em1" "em2" "pm" "review-model" "vm"]
                 (get (first @election-requests) "eligible")))
          (is (zero? @id-calls) "plan reuses snapshot ids for candidate ranking")
          (is (pos? @election-calls)))))))
