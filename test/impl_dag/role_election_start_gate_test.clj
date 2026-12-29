(ns impl-dag.role-election-start-gate-test
  "The Role election start gate, driven through the real plan, run and adaptive
  run commands with a fake judge."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cli :as cli]
            [impl-dag.role-election :as role-election]
            [impl-dag.scripted-agent :as sa]
            [impl-dag.system :as system]))

(def ^:private models ["pm" "em" "em1" "em2" "vm" "rev"])

(def ^:private independent
  {"breaking_planning" "pm" "manager" "em" "merger" "em" "revisor" "rev"})

(defn- judge
  "Fake judge electing `selected` (role -> model); counts its election asks
  and answers no other question."
  [asks selected]
  (fn [request]
    (when (contains? (get request "questions") "role_election")
      (swap! asks inc)
      {"answers" {"role_election" (update-vals selected (fn [m] {"model" m "fallback" []}))}})))

(defn- make-system [asks selected]
  (assoc (system/make-system {:env {} :fetch (fn [] models)})
         :decision-backends {"judgment" (judge asks selected)}
         :agent (:agent (sa/scripted-agent
                         {"planner" (fn [call]
                                      {:writes {(str (.getParent (java.io.File. ^String (:json-path call)))
                                                     "/dag.json")
                                                (json/write-str {"task" "T" "nodes" [(sa/node "a")]})}})}))))

(defn- enter
  "Enter one command through the CLI; returns [exit-code error-line]."
  [entry system dir]
  (let [err (java.io.StringWriter.)]
    (binding [*out* (java.io.StringWriter.) *err* err]
      (let [code (cli/main
                  (case entry
                    :plan ["plan" "--profile" "cost" "--model" "pm" "--strategy" "single-node"
                           "--out-dir" dir "--task" "T"]
                    :run ["run" "--profile" "cost" "--out-dir" dir "--routing" "routing.json"]
                    :adapt ["adaptive" "run" "--out-dir" dir
                            "--executor-argv" "[\"/usr/bin/false\"]"
                            "--verifier-argv" "[\"/usr/bin/false\"]"])
                  system)]
        [code (first (filter #(str/starts-with? % "ERROR: ") (str/split-lines (str err))))]))))

(defn- refused [message] [2 (str "ERROR: " message)])

(deftest each-entry-label-asks-once-on-one-out-dir
  (let [asks (atom 0)
        admitted (atom [])
        dir (sa/temp-dir)
        system (make-system asks independent)
        gate role-election/check-election-not-blank!]
    (with-redefs [role-election/check-election-not-blank!
                  (fn [election] (swap! admitted conj election) (gate election))]
      (is (= [0 nil] (enter :plan system dir)))
      (sa/build-out-dir! dir)
      (doseq [entry [:run :adapt :run]]
        (enter entry system dir)))
    (is (= 4 (count @admitted)) "every entry passes through the election gate")
    (is (= ["rev" "rev" "rev" "rev"] (mapv #(get-in % [:revisor :model]) @admitted)))
    (is (= 3 @asks) "plan, run and adapt ask once each; re-entering run reuses its own election")))

(deftest run-without-an-accepted-review-never-asks
  (doseq [review [nil {"decision" "revise"}]]
    (let [asks (atom 0)
          dir (sa/build-out-dir! (sa/temp-dir) :review? false)]
      (when review (spit (str dir "/dag-review.json") (json/write-str review)))
      (is (= (refused "DAG requires an accepted Judgment semantic review in dag-review.json")
             (enter :run (make-system asks independent) dir)))
      (is (zero? @asks) (str "review " (pr-str review))))))

(deftest refusals-keep-their-messages-at-every-entry
  (testing "a judge that leaves a role blank"
    (doseq [entry [:plan :run :adapt]]
      (is (= (refused "role election: revisor missing model")
             (enter entry (make-system (atom 0) (assoc independent "revisor" ""))
                    (sa/build-out-dir! (sa/temp-dir))))
          (str entry))))
  (testing "an election that reaches the gate with a blank role"
    (with-redefs [role-election/elect! (fn [& _] {:breaking_planning {:model "pm"} :manager {:model " "}})]
      (doseq [entry [:plan :run :adapt]]
        (is (= (refused "role election missing model for Manager")
               (enter entry (make-system (atom 0) independent) (sa/build-out-dir! (sa/temp-dir))))
            (str entry)))))
  (testing "a revisor that also executes or plans a node"
    (doseq [entry [:run :adapt]]
      (is (= (refused "revisor model em1 must differ from every exec/plan model")
             (enter entry (make-system (atom 0) (assoc independent "revisor" "em1"))
                    (sa/build-out-dir! (sa/temp-dir))))
          (str entry)))))

(deftest adaptive-run-checks-the-revisor-against-filled-blank-models
  (let [dir (sa/build-out-dir! (sa/temp-dir) :decisions {"a" {"needs_plan" false} "b" {"needs_plan" false}})]
    (is (= (refused "revisor model pm must differ from every exec/plan model")
           (enter :adapt (make-system (atom 0) (assoc independent "revisor" "pm")) dir)))))

(deftest changed-election-inputs-force-a-new-ask
  (let [entry (fn [id provider price]
                {"id" id "provider" provider
                 "pricing" {"input_per_million" price "output_per_million" price
                            "unit" "USD_PER_MILLION_TOKENS"}})
        base (mapv #(entry % (str "provider-" %) 1.0) models)]
    (doseq [[change entries env]
            [["model list" (conj base (entry "new" "provider-new" 1.0)) {}]
             ["price fact" (assoc base 0 (entry "pm" "provider-pm" 2.0)) {}]
             ["provider fact" (assoc base 0 (entry "pm" "provider-other" 1.0)) {}]
             ["backend" base {"IMPL_DAG_DECISION_BACKEND" "kev"}]]]
      (let [asks (atom 0)
            dir (sa/build-out-dir! (sa/temp-dir))
            system (fn [entries env]
                     (-> (make-system asks independent)
                         (assoc :fetch-facts (constantly entries))
                         (update :env merge env)
                         (assoc-in [:decision-backends "kev"] (judge asks independent))))]
        (enter :run (system base {}) dir)
        (enter :run (system base {}) dir)
        (is (= 1 @asks) (str change ": unchanged inputs reuse the election"))
        (enter :run (system entries env) dir)
        (is (= 2 @asks) (str change ": a change asks again"))))))
