(ns cross-repo.consume-receipt
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [impl-dag.action-decision :as action]
            [impl-dag.pass-controller :as pass]
            [impl-dag.probabilistic-cost :as cost]
            [impl-dag.process :as process]
            [impl-dag.swe :as swe]
            [impl-dag.verified-cost :as verified]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.runner :as runner]))

(defn- absolute [path]
  (str (.getAbsolutePath (io/file path))))

(defn- header-id [header-file]
  (let [value (str/trim (slurp header-file))]
    (when (str/blank? value)
      (throw (ex-info "response-id header fixture is blank" {:path header-file})))
    value))

(defn- check! [condition message data]
  (when-not condition (throw (ex-info message data))))

(defn- transport [live header events]
  (fn [{:keys [argv] :as request}]
    (if (= "git" (first argv))
      {:exit 1 :stdout "" :stderr "not a git worktree"}
      (let [_ (check! (= ["bb" "swe" "run"] (subvec argv 0 3)) "unexpected dispatch" {:argv argv})
            path (nth argv 3)
            spec (edn/read-string (slurp path))
            staged (io/file (:repo-dir spec) "probe.txt")
            producer (absolute "test-integration/cross_repo/produce_receipt.clj")
            _ (check! (not= (.getCanonicalFile live) (.getCanonicalFile staged)) "not isolated" {})
            result (process/run-process
                    (assoc request :argv ["bb" "-cp" "src" producer path header]
                           :env (select-keys (into {} (System/getenv)) ["PATH" "HOME" "TMPDIR" "LANG"]))) ]
        (check! (zero? (:exit result)) "producer failed" (select-keys result [:stderr :exit]))
        (check! (and (not (.exists live)) (= "verified\n" (slurp staged))) "premature promotion" {})
        (swap! events conj :staged)
        result))))

(defn- verify-live [node live expected events]
  (fn [_ accepted _]
    (let [report (pass/forward-pass
                  [node] (fn [_ _] (get accepted "probe"))
                  (fn [outcomes]
                    (check! (some? (get-in outcomes ["probe" "attempt_id"])) "missing accepted attempt" {})
                    (let [actual (slurp live)]
                      (swap! events conj :read-live)
                      {:passed (= expected actual)})))
          ok (get report "verified")]
      {"implemented" ok "evidence" "independent live probe.txt byte comparison"
       "issues" (if ok [] ["live bytes differ"])})))

(defn- run-case [ledger header-file dispatcher verifier-passes? mismatch-header?]
  (fx/with-temp-dir
    (fn [root]
      (let [state (store/run-store (fx/make-system) root)
            node (assoc (fx/node "probe" []) "writes" ["probe.txt"])
            bundle (fx/reviewed (fx/dag-of node)
                                (fx/routing-for "probe"))
            _ (revisions/activate! (:system state) state bundle nil)
            header (header-id header-file)
            sidecar (if mismatch-header?
                      (let [path (absolute (io/file root "different-header"))]
                        (spit path (str header "0")) path)
                      header-file)
            request-id (header-id sidecar)
            live (io/file root "worktree" "probe.txt")
            _ (io/make-parents live)
            events (atom [])
            reads (atom [])
            http (swe/make-executor {:mode :http :worktree-dir (.getParent live)
                                     :dispatcher-dir dispatcher :test-command "grep -qx verified probe.txt"
                                     :envelope "=== STATIC CONTEXT ===\nstatic\n=== DYNAMIC CONTEXT ===\ndynamic\n"
                                     :run-process (transport live sidecar events)})
            calls (atom 0)
            executor (fn [issued inputs attempt-dir]
                       (if (= 1 (swap! calls inc))
                         (throw (runner/retryable-error "exercise retry before eligible decision"))
                         (let [result (http issued inputs attempt-dir)]
                           (check! (= "verified\n" (slurp live)) "missing live promotion" {})
                           (swap! events conj :promoted)
                           result)))
            verifier (verify-live node live (if verifier-passes? "verified\n" "wrong\n") events)
            run-result (runner/run! (:system state) state
                                    {:executor executor
                                     :verifier verifier
                                     :isolated? true
                                     :max-attempts 2
                                     :max-total-attempts 3
                                     :manager-route {"provider" "manager-provider"
                                                     "model" "manager-model"}
                                     :manager-recommender
                                     (fn [context]
                                       {:kind "retry"
                                        :revision-id (get-in context [:revision "id"])
                                        :node-id "probe"})
                                     :action-policy {:minimum-success-probability 0.65
                                                     :prior-successes 3
                                                     :prior-failures 1
                                                     :actions {:retry {:estimated-cost-usd 1.0}}}
                                     :verified-cost-ledger-reader
                                     (fn [request-ids]
                                       (swap! reads conj (vec request-ids)) [ledger])
                                     :on-progress (fn [& _])})
            persisted (store/load-manifest (:system state) state)
            decisions (filterv #(get % "manager_action") (get persisted "action_decisions"))
            decision (first decisions)
            id (get decision "execution_id")
            attempt (get-in persisted ["attempts" id])
            identity {:attempt-id id :node-id "probe" :revision-id (get decision "executed_revision_id")}
            rows (action/evidence-rows decisions)
            candidate (select-keys (first rows) [:action :scope :failure-type])
            learned (cost/select-action rows [candidate] {:minimum-success-probability 0.1})
            measured? (and verifier-passes? (not mismatch-header?))]
        (check! (= [:staged :promoted :read-live] @events) "missing delivery or live verification"
                {:events @events :errors (mapv #(get % "error") (vals (get persisted "attempts")))})
        (check! (and (= 2 @calls) (= 1 (count decisions)) (= 1 (count rows))
                     (= "done" (get attempt "state")) (some? id) (= id (get attempt "id"))
                     (= id (get-in persisted ["accepted" "probe"]))
                     (= (:revision-id identity) (get attempt "revision_id"))
                     (= [request-id] (verified/receipt-request-ids (get attempt "execution_receipt") identity)))
                "missing persisted receipt binding" {:decision decision :attempt attempt})
        (check! (= (if verifier-passes? [[request-id]] []) @reads) "wrong ledger lookup" {:reads @reads})
        (check! (= (if verifier-passes? "passed" "failed") (get decision "verification")) "verification" decision)
        (check! (= (cond measured? "measured" mismatch-header? "mismatch" :else "unverified")
                   (get decision "verified_cost_status")) "settlement" decision)
        (if measured?
          (check! (and (= "done" (get run-result "status")) (= 1 (:sample-size learned))
                       (= :retry (:action learned)) (= [header] (get decision "verified_request_ids"))
                       (every? #(and (number? %) (< (abs (- % 0.000077)) 1e-12))
                               [(get decision "observed_cost_usd") (:expected-cost-usd learned)]))
                  "measured learning" {:learned learned :decision decision})
          (check! (and (nil? (get decision "observed_cost_usd")) (empty? (keep :cost-usd rows))
                       (= :stop (:action learned)) (nil? (:expected-cost-usd learned)))
                  "untrusted cost learned" {:learned learned :decision decision}))
        (println @events (get decision "verification") (get decision "verified_cost_status")
                 (:expected-cost-usd learned))))))

(defn -main [& args]
  (when-not (= 3 (count args))
    (throw (ex-info "expected ledger, response-id header, and dispatcher paths" {:args args})))
  (let [[ledger-path header-path dispatcher-path] (map absolute args)
        ledger (json/read-str (slurp ledger-path))
        header (header-id header-path)
        _ (when-not (= header (get ledger "request_id"))
            (throw (ex-info "response-id header does not match ledger request_id"
                            {:header header :ledger-request-id (get ledger "request_id")})))
        cases [[true false] [false false] [true true]]]
    (doseq [[passes? mismatch?] cases]
      (run-case ledger header-path dispatcher-path passes? mismatch?))
    (println "A10_RECEIPT_LEARNING_OK")))
