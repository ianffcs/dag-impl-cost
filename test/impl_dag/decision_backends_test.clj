(ns impl-dag.decision-backends-test
  "Offline tests for the configurable decision-backend slice: backend naming
  and configuration, explicit unavailability errors, and adapter routing
  through the existing injected seams.  No process, network, or paid model is
  touched."
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.data.json :as json]
            [impl-dag.decision-backends :as backends]
            [impl-dag.decision-memory :as dm]
            [impl-dag.errors :as errors]
            [observability.fakes :as fakes]
            [observability.io :as obs-io])
  (:import [java.time Instant]))

(def ^:private request {:brief "ship a thing"
                        :brief-id "abc123"
                        :ceilings {"forward_rounds" 2 "backward_rounds" 2 "forward_nodes" 8}
                        :prompt "estimate scope"})

(deftest configured-backend-defaults-to-judgment-and-rejects-unknown-names
  (testing "unset env selects judgment"
    (is (= :judgment (backends/configured-backend {})))
    (is (= :judgment (backends/configured-backend {"IMPL_DAG_DECISION_BACKEND" ""}))))
  (testing "explicit selection"
    (is (= :kev (backends/configured-backend {"IMPL_DAG_DECISION_BACKEND" "kev"})))
    (is (= :jev (backends/configured-backend {"IMPL_DAG_DECISION_BACKEND" "jev"})))
    (is (= :openjev (backends/configured-backend {"IMPL_DAG_DECISION_BACKEND" "openjev"}))))
  (testing "unknown names fail closed with the setting name in the message"
    (let [error (try (backends/configured-backend {"IMPL_DAG_DECISION_BACKEND" "oracle"})
                     (catch clojure.lang.ExceptionInfo exc exc))]
      (is (errors/feature-run-error? error))
      (is (re-find #"IMPL_DAG_DECISION_BACKEND must be one of" (ex-message error))))))

(deftest unavailable-backends-raise-explicit-errors
  (testing "kev, jev, and openjev have no built-in adapter: unavailable"
    (doseq [backend [:kev :jev :openjev]]
      (let [error (try (backends/recommend {} backend request)
                       (catch clojure.lang.ExceptionInfo exc exc))]
        (is (backends/unavailable? error) (str backend " should be unavailable"))
        (is (= backend (:backend (ex-data error))))
        (is (re-find (re-pattern (name backend)) (ex-message error))))))
  (testing "judgment without a budget recommender is unavailable too"
    (let [error (try (backends/recommend {} :judgment request)
                     (catch clojure.lang.ExceptionInfo exc exc))]
      (is (backends/unavailable? error))
      (is (errors/feature-run-error? error))))
  (testing "unavailable errors name the backend and the fix"
    (let [message (ex-message (backends/unavailable-error :openjev))]
      (is (re-find #"decision backend 'openjev' is not available" message))
      (is (re-find #":decision-backends" message)))))

(deftest injected-adapters-make-backends-available
  (testing "a kev adapter registered under :decision-backends receives the request"
    (let [seen (atom nil)
          system {:decision-backends {"kev" (fn [req] (reset! seen req) {"decision" "kev-doc"})}}]
      (is (= {"decision" "kev-doc"} (backends/recommend system :kev request)))
      (is (= request @seen))))
  (testing "a jev adapter registered under the existing :adapters seam also resolves"
    (let [system {:adapters {:jev (fn [_] {"decision" "jev-doc"})}}]
      (is (= {"decision" "jev-doc"} (backends/recommend system :jev request)))))
  (testing "keyword and string backend names are equivalent"
    (let [system {:decision-backends {"openjev" (fn [_] {"decision" "openjev-doc"})}}]
      (is (= (backends/recommend system :openjev request)
             (backends/recommend system "openjev" request))))))

(deftest judgment-routes-through-the-existing-budget-recommender-seam
  (let [seen (atom nil)
        system {:budget-recommender (fn [req] (reset! seen req) {"forward_rounds" 1})}]
    (is (= {"forward_rounds" 1} (backends/recommend system :judgment request)))
    (is (= request @seen))
    (testing "the configured default uses the system's env"
      (is (= {"forward_rounds" 1}
             (backends/recommend (assoc system :env {}) request))))))

(deftest unknown-backend-name-is-rejected-even-with-an-adapter
  (let [error (try (backends/recommend {:decision-backends {"oracle" identity}} :oracle request)
                   (catch clojure.lang.ExceptionInfo exc exc))]
    (is (errors/feature-run-error? error))
    (is (not (backends/unavailable? error)))
    (is (re-find #"unknown decision backend" (ex-message error)))))

(deftest no-protocol-is-invented-for-jev-or-openjev
  (testing "resolving adapters never fabricates a kev/jev/openjev implementation"
    (is (nil? (backends/backend-adapter {} :kev)))
    (is (nil? (backends/backend-adapter {} :jev)))
    (is (nil? (backends/backend-adapter {} :openjev)))
    (is (nil? (backends/backend-adapter {:adapters {:qwen-cli (fn [_] nil)}} :jev)))))

(deftest provider-wraps-each-adapter-entry-once-and-preserves-caller-fields
  (let [retrievals (atom 0) captured (atom [])
        response {"answer" "unchanged"}
        adapter (fn [request] (swap! captured conj request) response)
        provider (fn [_] (swap! retrievals inc) {"status" "ok" "snippets" []})
        system {:decision-backends {"judgment" adapter} :project-rag-provider provider}
        request {"state" {"task" "original" "project_rag" "caller-owned"}
                 "questions" {"q" {"type" "choice" "criteria" {"yes" "yes"}}}}]
    (doseq [invoke [#(backends/recommend system :judgment %)
                    (backends/backend-adapter system :judgment)
                    (backends/require-backend system :judgment)]]
      (is (= response (invoke request))))
    (let [registered (assoc-in system [:decision-backends "judgment"]
                               (backends/backend-adapter system :judgment))]
      (is (= response (backends/recommend registered :judgment request))))
    (is (= 4 @retrievals))
    (is (= 4 (count @captured)))
    (doseq [actual @captured]
      (is (= (get request "questions") (get actual "questions")))
      (is (= "original" (get-in actual ["state" "task"])))
      (is (= "caller-owned" (get-in actual ["state" "project_rag"])))
      (is (= "ok" (get-in actual ["state" "project_rag_1" "status"]))))))

(deftest provider-failure-is-explicit-and-adapter-errors-still-propagate
  (let [captured (atom nil)
        system {:decision-backends {"judgment" (fn [request] (reset! captured request) :actual-response)}
                :project-rag-provider (fn [_] (throw (ex-info "sensitive-provider-detail" {})))}]
    (is (= :actual-response (backends/recommend system :judgment {"task" "keep caller"})))
    (is (= "unavailable" (get-in @captured ["project_rag" "status"])))
    (is (not (re-find #"sensitive-provider-detail" (pr-str @captured)))))
  (let [failure (ex-info "real adapter failure" {})
        system {:decision-backends {"judgment" (fn [_] (throw failure))}
                :project-rag-provider (fn [_] {"status" "no-match" "snippets" []})}]
    (is (identical? failure (try (backends/recommend system :judgment {})
                                (catch clojure.lang.ExceptionInfo e e))))))

;; ---------------------------------------------------------------------------
;; Decision-history injection through grounded-adapter
;; ---------------------------------------------------------------------------

(defn- make-fake-store
  "Create a minimal decision-memory store with one settled node_action case."
  [root]
  (let [clock-state (atom (Instant/parse "2026-12-11T10:00:00Z"))
        clock (reify obs-io/Clock (now [_] @clock-state))
        uuids (fakes/fake-uuids)
        fs-state (atom {:files {} :dirs #{} :locks #{} :appends #{} :mtimes {} :tick 0})
        fs (reify obs-io/FileSystem
             (mkdirs! [_ path]
               (swap! fs-state update :dirs conj path) path)
             (write-atomic! [_ path content]
               (swap! fs-state (fn [s]
                                 (let [tick (inc (:tick s))]
                                   (-> s (assoc :tick tick) (assoc-in [:files path] content)
                                       (update :writes conj path) (assoc-in [:mtimes path] tick)))))
               path)
             (read-file [_ path] (get-in @fs-state [:files path]))
             (exists? [_ path] (or (contains? (:files @fs-state) path)
                                   (contains? (:dirs @fs-state) path)))
             (delete! [_ path] (swap! fs-state update :files dissoc path) true)
             (last-modified [_ path] (get-in @fs-state [:mtimes path] 0))
             (append-line! [_ path line]
               (swap! fs-state (fn [s]
                                 (let [tick (inc (:tick s))]
                                   (-> s (assoc :tick tick)
                                       (update-in [:files path] (fnil str "") (str line "\n"))
                                       (update :appends conj path)
                                       (assoc-in [:mtimes path] tick)))))
               path)
             (acquire-lock! [_ path]
               (let [[old _] (swap-vals! fs-state (fn [s]
                                                     (if (contains? (:locks s) path) s
                                                       (update s :locks conj path))))]
                 (when-not (contains? (:locks old) path) {:path path})))
             (release-lock! [_ handle] (when handle (swap! fs-state update :locks disj (:path handle))) nil)
             (list-dir [_ path]
               (let [s @fs-state prefix (str path "/")]
                 (when (contains? (:dirs s) path)
                   (let [dirs (atom #{}) files (atom #{})]
                     (doseq [d (:dirs s)]
                       (when (.startsWith d prefix)
                         (let [rest (.substring d (count prefix)) slash (.indexOf rest "/")]
                           (if (neg? slash) (swap! dirs conj rest) (swap! dirs conj (.substring rest 0 slash))))))
                     (doseq [f (keys (:files s))]
                       (when (.startsWith f prefix)
                         (let [rest (.substring f (count prefix))]
                           (when-not (.contains rest "/") (swap! files conj rest)))))
                     {:dirs (vec (sort @dirs)) :files (vec (sort @files))})))))
        store (dm/open-store fs root)]
    ;; Record and settle a node_action case so retrieval has data
    (let [req {"brief" "Login feature"
               "questions" {"node_action" {"type" "choice"
                                            "criteria" {"route-cheap" "Route"
                                                         "refine-brief" "Refine"}}}}
          resp {"choice" "route-cheap" "confidence" 0.95}
          case-id (dm/record-decision! store req :judgment resp clock uuids)]
      (dm/settle-decision! store case-id "verified"
                           {"actual_outcome" "success"} clock {:gold-label "correct"}))
    {:store store :fs fs :clock clock :uuids uuids}))

(deftest decision-history-is-injected-alongside-project-rag
  (let [{:keys [store clock uuids]} (make-fake-store "/tmp/dh-backends-rag")
        seen (atom nil)
        adapter (fn [request] (reset! seen request) {"decision" "result"})
        system {:decision-backends {"judgment" adapter}
                :project-rag-provider (fn [_] {"status" "ok" "snippets" []})
                :decision-memory-store store
                :clock clock
                :uuids uuids
                :env {"IMPL_DAG_DECISION_HISTORY_MODE" "on"}}
        request {"state" {"task" "original"}
                 "questions" {"node_action" {"type" "choice"
                                              "criteria" {"route-cheap" "Route"
                                                           "refine-brief" "Refine"}}}
                 "brief" "Login feature"}]
    (is (= {"decision" "result"} (backends/recommend system :judgment request)))
    ;; Both project_rag and decision_history should be injected
    (is (some? (get-in @seen ["state" "project_rag"])))
    (is (some? (get-in @seen ["state" "decision_history"])))
    (is (= "ok" (get-in @seen ["state" "project_rag" "status"])))
    (is (= 1 (get-in @seen ["state" "decision_history" "count"])))
    (is (= "correct" (get-in @seen ["state" "decision_history" "cases" 0 "gold-label"])))
    (let [recorded (dm/get-case store (dm/derive-case-id request))]
      (is (= request (get recorded "request")))
      (is (= {"decision" "result"} (get recorded "prediction")))
      (is (nil? (get-in recorded ["request" "state" "decision_history"])))
      (is (nil? (get-in recorded ["request" "state" "project_rag"]))))
    (dm/close-store store)))

(deftest decision-history-with-nil-store-does-not-inject
  (let [seen (atom nil)
        adapter (fn [request] (reset! seen request) {"decision" "result"})
        system {:decision-backends {"judgment" adapter}
                :project-rag-provider (fn [_] {"status" "ok" "snippets" []})
                :env {"IMPL_DAG_DECISION_HISTORY_MODE" "on"}}
        request {"state" {"task" "original"}
                 "questions" {"node_action" {"type" "choice"
                                              "criteria" {"route-cheap" "Route"}}}
                 "brief" "test"}]
    (is (= {"decision" "result"} (backends/recommend system :judgment request)))
    ;; project_rag is injected but decision_history is absent
    (is (some? (get-in @seen ["state" "project_rag"])))
    (is (nil? (get-in @seen ["state" "decision_history"])))))

(deftest decision-history-shadow-mode-does-not-inject-but-preserves-project-rag
  (let [{:keys [store fs clock uuids]} (make-fake-store "/tmp/dh-backends-shadow")
        seen (atom nil)
        adapter (fn [request] (reset! seen request) {"decision" "result"})
        system {:decision-backends {"judgment" adapter}
                :project-rag-provider (fn [_] {"status" "ok" "snippets" []})
                :decision-memory-store store
                :clock clock
                :uuids uuids
                :env {"IMPL_DAG_DECISION_HISTORY_MODE" "shadow"}}
        request {"state" {"task" "original"}
                 "questions" {"node_action" {"type" "choice"
                                              "criteria" {"route-cheap" "Route"
                                                           "refine-brief" "Refine"}}}
                 "brief" "Login feature"}]
    (is (= {"decision" "result"} (backends/recommend system :judgment request)))
    ;; project_rag is injected but decision_history is absent (shadow mode)
    (is (some? (get-in @seen ["state" "project_rag"])))
    (is (nil? (get-in @seen ["state" "decision_history"])))
    (is (= (assoc-in request ["state" "project_rag"] {"status" "ok" "snippets" []}) @seen))
    (let [retrieval (json/read-str (obs-io/read-file fs (str (:root store) "/retrievals.jsonl")))]
      (is (= "shadow" (get retrieval "mode")))
      (is (= 1 (count (get retrieval "retrieved_case_ids")))))
    (dm/close-store store)))

(deftest decision-history-off-mode-does-not-inject
  (let [{:keys [store]} (make-fake-store "/tmp/dh-backends-off")
        seen (atom nil)
        adapter (fn [request] (reset! seen request) {"decision" "result"})
        system {:decision-backends {"judgment" adapter}
                :project-rag-provider (fn [_] {"status" "ok" "snippets" []})
                :decision-memory-store store
                :env {"IMPL_DAG_DECISION_HISTORY_MODE" "off"}}
        request {"state" {"task" "original"}
                 "questions" {"node_action" {"type" "choice"
                                              "criteria" {"route-cheap" "Route"}}}
                 "brief" "Login feature"}]
    (is (= {"decision" "result"} (backends/recommend system :judgment request)))
    ;; project_rag is injected but decision_history is absent
    (is (some? (get-in @seen ["state" "project_rag"])))
    (is (nil? (get-in @seen ["state" "decision_history"])))
    (dm/close-store store)))


(deftest decision-history-record-mode-captures-original-request-and-response
  (let [{:keys [store clock uuids]} (make-fake-store "/tmp/dh-backends-record")
        seen (atom nil)
        response {"choice" "refine-brief" "confidence" 0.7}
        system {:decision-backends {"judgment" (fn [request] (reset! seen request) response)}
                :project-rag-provider (fn [_] {"status" "ok" "snippets" []})
                :decision-memory-store store
                :clock clock
                :uuids uuids
                :env {"IMPL_DAG_DECISION_HISTORY_MODE" "record"}}
        request {"state" {"task" "original"}
                 "questions" {"node_action" {"type" "choice"
                                              "criteria" {"route-cheap" "Route"
                                                           "refine-brief" "Refine"}}}
                 "brief" "Record a new decision"}]
    (is (= response (backends/recommend system :judgment request)))
    (is (some? (get-in @seen ["state" "project_rag"])))
    (is (nil? (get-in @seen ["state" "decision_history"])))
    (let [recorded (dm/get-case store (dm/derive-case-id request))]
      (is (= "pending" (get recorded "status")))
      (is (= request (get recorded "request")))
      (is (= response (get recorded "prediction")))
      (is (nil? (get-in recorded ["request" "state" "project_rag"]))))
    (dm/close-store store)))
