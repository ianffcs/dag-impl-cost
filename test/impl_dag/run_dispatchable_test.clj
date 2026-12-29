(ns impl-dag.run-dispatchable-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.feature :as feature]
            [impl-dag.preflight :as preflight]
            [impl-dag.revisions :as revisions]
            [impl-dag.routing-decisions :as decisions]
            [impl-dag.run]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(def check! (resolve 'impl-dag.run/check-dispatchable!))
(def dag {"nodes" []})
(def routing {"decisions" {}})
(def current (revisions/digest dag routing))

(defn- outcome [digest stale done?]
  (let [fs (:filesystem (fakes/fake-filesystem))
        preflights (atom 0)
        put (fn [path value] (io/write-atomic! fs path (json/write-str value)))
        run {:out-dir "/run"
             :profile "cost"
             :routing-file "/run/routing.json"
             :routing {:raw routing}
             :nodes {"a" {}}
             :review {"decision" "accept" "digest" digest}}]
    (put (feature/dag-path "/run") dag)
    (put (feature/planner-decision-path "/run") {"freshness" {}})
    (when done?
      (put (feature/exec-result-path "/run" "a") "done"))
    (with-redefs [preflight/gate! (fn [& _] (swap! preflights inc))
                  decisions/current-input-block (fn [& _] {})
                  decisions/stale-input-problem (fn [& _] stale)]
      (let [message (try
                      (check! {:fs fs :env {}} run)
                      ""
                      (catch Exception e (ex-message e)))]
        {:preflights @preflights :message message}))))

(deftest current-approval-reaches-preflight
  (is (= {:preflights 1 :message ""} (outcome current nil false))))

(deftest resumed-run-skips-preflight
  (is (= {:preflights 0 :message ""} (outcome current nil true))))

(deftest stale-approval-stops-before-preflight
  (let [result (outcome "sha256:other" nil false)]
    (is (= 0 (:preflights result)))
    (is (not= "" (:message result)))))

(deftest stale-input-stops-before-preflight
  (let [result (outcome current "inputs changed" false)]
    (is (= 0 (:preflights result)))
    (is (str/includes? (:message result) "inputs changed"))))