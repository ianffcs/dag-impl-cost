(ns impl-dag.retry-budget-gate-test
  "The breaking gate's :retry-budget-adapter seam, off and on.

  `golden` was captured from commit cf4dc76, before the option existed.  Every
  backend call is a fake."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.adaptive-run :as adaptive-run]
            [impl-dag.breaking-gate :as gate]
            [impl-dag.retry-budget-adapter :as adapter]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]))

(def ^:private dag
  {"format_version" 1 "dispatch_mode" "parallel" "goal_ref" nil
   "phase_dependency_reason" nil
   "nodes" [{"id" "parent" "deps" [] "writes" ["src"] "brief" "implement src"
             "test_command" "t-parent"}
            {"id" "after" "deps" ["parent"] "writes" ["docs"] "brief" "document it"
             "test_command" "t-doc"}]})

(def ^:private routing
  (-> (fx/routing-for "parent" "after")
      (assoc-in ["decisions" "parent" "cost_estimate" "usd"] 0.01)
      (assoc-in ["decisions" "after" "cost_estimate" "usd"] 0.05)))

(defn- answers [node-id budget-answer]
  (let [refine? (= "parent" node-id)]
    {"answers" (cond-> {"node_action" {"choice" (if refine? "refine-brief" "route-cheap")
                                       "confidence" 0.9 "rationale" "unclear"}
                        "brief_readiness" {"choice" (if refine? "refine" "ready")
                                           "confidence" 0.9}}
                 (some? budget-answer) (assoc "retry_budget" budget-answer))}))

(defn- run-gate
  "Gate `dag` where `parent` always asks for a rephrase.  `budget-answer` is the
  retry_budget answer, or a no-arg fn standing in for the whole call."
  [dir budget-answer options & {:keys [manifest]}]
  (let [asks (atom [])
        rephrased (atom 0)
        backend (fn [request]
                  (swap! asks conj request)
                  (if (fn? budget-answer)
                    (budget-answer)
                    (answers (get-in request ["node" "id"]) budget-answer)))
        system (assoc (fx/make-system)
                      :decision-backends {"judgment" backend}
                      :fetch (fn [] ["exec-0" "exec-1"]) :env {})
        s (store/run-store system dir)
        _ (when manifest (store/update! (:system s) s #(merge % manifest)))
        summary (gate/run-gate!
                 s system dag routing
                 (merge {:max-brief-revisions 20 :max-escalations 1
                         :assess-fn (fn [_ _ _] {"value" 0.9 "basis" "b" "model" "m"})
                         :rephrase-fn (fn [cfg _ _ _]
                                        {"brief" (str "Rephrased v" (swap! rephrased inc))
                                         "usage" {"input_tokens" 1 "output_tokens" 1}
                                         "model" (:rephrase-model cfg)})}
                        options))]
    {:asks @asks :summary summary :rephrased @rephrased
     :manifest-text (slurp (:manifest-path s))
     :ledger (store/brief-decisions (store/load-manifest (:system s) s))}))

(def ^:private scenarios
  {"valid" [{"choice" "4" "confidence" 0.9 "rationale" "roomy"} {}]
   "low-confidence" [{"choice" "5" "confidence" 0.4} {}]
   "missing" [nil {}]
   "fixed" [{"choice" "5" "confidence" 0.9} {:retries-per-tier 2}]
   "call-failed" [#(throw (ex-info "backend down" {})) {}]})

(defn- observed
  "SHA-256 of the requests in order, the manifest bytes and the summary."
  [scenario extra-options]
  (fx/with-temp-dir
    (fn [dir]
      (let [[answer options] (scenarios scenario)
            {:keys [asks summary manifest-text]}
            (run-gate dir answer (merge options extra-options))]
        {:requests (revisions/sha256-hex (pr-str (mapv json/write-str asks)))
         :manifest (revisions/sha256-hex manifest-text)
         :summary (revisions/sha256-hex (json/write-str summary))}))))

(def ^:private golden
  {"call-failed"
   {:requests "173e577d839641651f4b23ee4beba638b6f3255d23de00bee0066eb7ce442277"
    :manifest "9eaa92ab5f3df491340a6e2ff87343a016f3ff70b24265a3453b1be553241f9a"
    :summary "cb661906a0248f28f34361750bf94febd2e0b65e86d822e97a74c929a6779de7"}
   "fixed"
   {:requests "bfb5786b732a11cfee036b14c9b8bc8f6a3ad02fc4d220e3697eabcb2ffd1222"
    :manifest "1bcbe79c2c17947f0c10bc89b5215ce401794467fc34701b524fbd5150fb95ad"
    :summary "b39b463722395fbddceb04a7b6f8b71ea8ffa519af9769616456d9451472db8a"}
   "low-confidence"
   {:requests "d7c103fed576fa8ec8155baa4d4481b4513701870c2804c12cf7a9d18d539dca"
    :manifest "3d70c87c983e4d1d05512c446957db2fff2cc4fbb6d9208fb4416aff38d2629d"
    :summary "7c92932805df44b6bee697bfb9dcb35319f37b90ddf07beedbc19934609ffeef"}
   "missing"
   {:requests "d7c103fed576fa8ec8155baa4d4481b4513701870c2804c12cf7a9d18d539dca"
    :manifest "3d70c87c983e4d1d05512c446957db2fff2cc4fbb6d9208fb4416aff38d2629d"
    :summary "7c92932805df44b6bee697bfb9dcb35319f37b90ddf07beedbc19934609ffeef"}
   "valid"
   {:requests "5ea9d26cb7c49ec004f91c039eb07da3ff533d847499683ac43b37a4a0e55271"
    :manifest "9af7c1467ca9b3da243be4db686f08d595aeea317791390192d531b09414ac3c"
    :summary "72f0cfb6b71e6d59272d3f73c0408323f8625db09bfe9d1b618d6c52bc67195c"}})

(deftest off-is-byte-identical-to-the-gate-before-the-option
  (doseq [scenario (keys scenarios) options [{} {:retry-budget-adapter false}]]
    (testing (str scenario " " options)
      (is (= (golden scenario) (observed scenario options))))))

(defn- on [dir answer options & more]
  (apply run-gate dir answer (assoc options :retry-budget-adapter true) more))

(defn- records [ledger] (keep #(get % adapter/record-key) ledger))

(deftest on-asks-the-same-questions-and-only-adds-the-record
  (doseq [scenario (keys scenarios)
          :let [[answer options] (scenarios scenario)
                off (fx/with-temp-dir #(run-gate % answer options))
                on (fx/with-temp-dir #(on % answer options))]]
    (testing scenario
      (is (= (:asks off) (:asks on)) "same requests, same order, no extra call")
      (is (= (:summary off) (:summary on)))
      (is (= (:ledger off) (map #(dissoc % adapter/record-key) (:ledger on)))))))

(deftest on-records-each-budget-once-per-tier
  (fx/with-temp-dir
    (fn [dir]
      (let [{:keys [ledger rephrased]} (on dir {"choice" "4" "confidence" 0.9 "rationale" "roomy"} {})
            parent (filter #(= "parent" (get % "node")) ledger)]
        (is (= 8 rephrased) "four on each of the two tiers")
        (is (= [0 1] (keep #(when (contains? % adapter/record-key) (get % "tier")) parent)))
        (is (every? #(= {"version" "retry_budget/v1" "choice" 4 "reason_code" "moderately-complex"
                         "confidence" 0.9}
                        (get % "response"))
                    (records parent)))
        (is (= {:total 3 :fallbacks 0 :reasons {} :differing 0}
               (dissoc (adapter/replay ledger) :cases))
            "a stored ledger replays as it stands")))))

(deftest on-stops-at-the-attempts-the-node-has-left
  (fx/with-temp-dir
    (fn [dir]
      (let [{:keys [ledger rephrased]} (on dir {"choice" "5" "confidence" 0.9}
                                           {:max-brief-revisions 2 :max-split-revisions 0
                                            :max-escalations 0})
            record (first (records ledger))]
        (is (= [2 "model" 5] [(get record "choice") (get record "source")
                              (get-in record ["response" "choice"])]))
        (is (= 2 rephrased))))))

(deftest on-a-failed-call-still-stops-the-node
  (doseq [[throwable reason] [[(ex-info "token=sk-live-SECRET" {:gate-action "node_action"}) "call-failed"]
                              [(ex-info "late" {} (java.net.http.HttpTimeoutException. "late"))
                               "call-timed-out"]
                              [(java.util.concurrent.TimeoutException.) "call-timed-out"]]]
    (fx/with-temp-dir
      (fn [dir]
        (let [{:keys [ledger summary asks]} (on dir #(throw throwable) {})]
          (is (= ["parent" "after"] (map #(get % "node") (get summary "unresolved"))))
          (is (= 2 (count asks)) "one call per node, never repeated")
          (is (= [[3 reason] [3 reason]]
                 (map (juxt #(get % "choice") #(get % "fallback_reason")) (records ledger))))
          (is (= [(ex-message throwable)] (distinct (map #(get % "reason") ledger)))
              "the node's own reason is what it was before")
          (is (not (str/includes? (json/write-str (records ledger)) "SECRET"))))))))

(deftest on-the-request-carries-only-redacted-run-facts
  (fx/with-temp-dir
    (fn [dir]
      (let [attempt (fn [finished state kind]
                      {"node_id" "parent" "state" state "finished_at" finished
                       "error_kind" kind "error" "Bearer SECRET"})
            {:keys [ledger]}
            (on dir {"choice" "4" "confidence" 0.9 "rationale" "SECRET"} {:max-escalations 0}
                :manifest {"attempts" {"a" (attempt "2026-01-03" "failed" "SECRET-kind")
                                       "b" (attempt "2026-01-01" "interrupted" nil)
                                       "c" (attempt "2026-01-02" "failed" "gate-failed")
                                       "d" {"node_id" "after" "state" "done" "finished_at" "2026-01-04"}}
                           "action_decisions"
                           [{"node_id" "parent"
                             "quote" {"evidence_coverage"
                                      {"outcome_count" 4 "priced_count" 3 "failed_count" 2
                                       "failed_cost_coverage" 0.5 "note" "SECRET"}}}]})
            record (first (records ledger))]
        (is (= {"version" "retry_budget/v1" "revision" nil "failure_class" "unknown"
                "remaining_attempts" 22
                "outcomes" [{"status" "failed" "failure_class" "gate-failed"}
                            {"status" "failed" "failure_class" "unknown"}]
                "evidence_coverage" {"outcome_count" 4 "priced_count" 3 "failed_count" 2
                                     "failed_cost_coverage" 0.5}}
               (get record "request")))
        (is (not (str/includes? (json/write-str (records ledger)) "SECRET")))))))

(deftest cli-flag-is-off-unless-given
  (let [options (fn [& argv]
                  (#'adaptive-run/retry-ladder-options
                   (#'adaptive-cli/parse-command-args "gate" (into ["--out-dir" "x"] argv))))]
    (is (= {:retries-per-tier 5 :max-brief-revisions 5} (options)))
    (is (= {:retries-per-tier nil :max-brief-revisions 2 :retry-budget-adapter true}
           (options "--retries-per-tier" "laya" "--retry-budget-adapter")))))
