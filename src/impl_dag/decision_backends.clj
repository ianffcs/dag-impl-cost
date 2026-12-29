(ns impl-dag.decision-backends
  "Configurable decision backends for adaptive DAG decisions.

  A decision backend turns a decision request into an advisory decision
  document through an injected adapter.  Four backend names are recognised:
  `judgment`, `kev`, `jev`, and `openjev`.  The configured backend is read from
  `IMPL_DAG_DECISION_BACKEND` (default `judgment`).

  No protocol is invented here: a backend is *available* only when a real
  adapter was injected.  `judgment` resolves to the existing `:budget-recommender`
  seam (budget sizing and planning).  `kev`, `jev`, and `openjev` resolve only
  to an adapter the caller registered under that name in the system's
  `:decision-backends` map (or `:adapters` map).  Resolving or invoking a
  backend with no real adapter raises an explicit unavailable error naming
  the backend; nothing fabricates a Jev/OpenJev wire protocol.

  The request/response contract stays the adapter's own: this namespace only
  routes to an injected decision function, exactly like
  `impl-dag.coordination/recommend` routes to injected role callbacks.

  The grounded adapter also injects `decision_history` alongside `project_rag`
  through the same adapter-composition seam, when the system carries a
  `:decision-memory-store` key."
  (:require [clojure.string :as str]
            [clojure.data.json :as json]
            [impl-dag.decision-contract :as contract]
            [impl-dag.decision-history :as history]
            [impl-dag.decision-memory :as dm]
            [impl-dag.errors :as errors]
            [impl-dag.settings :as settings]))

;; ---------------------------------------------------------------------------
;; Backend names and configuration
;; ---------------------------------------------------------------------------

(def backend-names
  "The decision backends this flow knows how to name.  Availability is a
  separate question answered by `backend-adapter`."
  #{"judgment" "kev" "jev" "openjev"})

(def setting-name "IMPL_DAG_DECISION_BACKEND")

(defn configured-backend
  "The configured decision backend (keyword).  Defaults to `judgment`; rejects
  unknown names with the same error shape as other setting violations.

  Read via `settings/raw-setting` because the frozen oracle settings table
  (see `impl-dag.settings/settings`) is pinned at 40 rows and cannot grow."
  [env]
  (let [env (or env {})
        name (settings/raw-setting env setting-name "judgment")]
    (when-not (contains? backend-names name)
      (errors/throw-error
       (str setting-name " must be one of " (str/join ", " (sort backend-names))
            ", got " (settings/py-repr name))))
    (keyword name)))

;; ---------------------------------------------------------------------------
;; Unavailable errors
;; ---------------------------------------------------------------------------

(defn unavailable-error
  "An explicit unavailable error for `backend`: the backend was configured but
  no real adapter is injected."
  [backend]
  (errors/feature-run-error
   (str "decision backend '" (name backend) "' is not available: "
        "no adapter was injected (register one under [:decision-backends \""
        (name backend) "\"], or select another " setting-name ")")
   {:impl-dag.decision-backends/error ::unavailable
    :backend backend}))

(defn unavailable?
  "True when `x` is a decision-backend unavailable error."
  [x]
  (and (instance? clojure.lang.ExceptionInfo x)
       (= ::unavailable (:impl-dag.decision-backends/error (ex-data x)))))

;; ---------------------------------------------------------------------------
;; Adapter resolution
;; ---------------------------------------------------------------------------

(defn- project-evidence [provider request]
  (try
    (let [evidence (provider request)]
      (if (and (map? evidence) (<= (count (json/write-str evidence)) 8000))
        evidence
        {"status" "unavailable" "reason" "project provider returned invalid or oversized evidence" "snippets" []}))
    (catch Exception _
      {"status" "unavailable" "reason" "project retrieval provider failed" "snippets" []})))

(defn- add-project-evidence [target evidence]
  (let [existing (set (map #(if (keyword? %) (name %) (str %)) (keys target)))
        key (loop [n 0]
              (let [candidate (str "project_rag" (when (pos? n) (str "_" n)))]
                (if (contains? existing candidate) (recur (inc n)) candidate)))]
    (assoc target key evidence)))

(defn- ground-request [request evidence]
  (cond
    (map? (get request "state")) (update request "state" add-project-evidence evidence)
    (map? (:state request)) (update request :state add-project-evidence evidence)
    :else (add-project-evidence request evidence)))

(defn- grounded-adapter [system backend adapter]
  (let [provider (:project-rag-provider system)
        store (:decision-memory-store system)
        mode (history/configured-mode (:env system))
        history-config [backend store mode (when (history/retrieving? mode)
                                            (history/configured-top-k (:env system)))]
        history-active? (and store (history/retrieving? mode))]
    (if (or (and (nil? provider) (not history-active?))
            (and (or (nil? provider) (identical? provider (::project-provider (meta adapter))))
                 (= history-config (::history-config (meta adapter)))))
      adapter
      (with-meta
        (fn [request]
          (if (map? request)
            (let [history-result (history/prepare-request store (:env system) request)]
              (when (and store (history/retrieving? mode))
                (history/record-retrieval! store request backend mode history-result
                                           (:clock system) (:uuids system)))
              (adapter (if provider
                         (ground-request (:request history-result)
                                         (project-evidence provider request))
                         (:request history-result))))
            (adapter request)))
        (assoc (meta adapter)
               ::project-provider provider
               ::history-config history-config)))))

(defn backend-adapter
  "The injected adapter for `backend`, or nil when no real adapter exists.

  Resolution order: the system's `:decision-backends` map (string or keyword
  key), the system's `:adapters` map (keyword key, the existing injected
  adapter seam), and finally the `:budget-recommender` seam for `judgment`."
  [system backend]
  (let [system (or system {})
        name (name backend)
        dedicated (or (get-in system [:decision-backends name])
                      (get-in system [:decision-backends (keyword name)]))]
    (when-let [adapter (or dedicated (get (:adapters system) (keyword name))
                           (when (= "judgment" name) (:budget-recommender system)))]
      (grounded-adapter system backend adapter))))

(defn require-backend
  "The adapter for `backend`, throwing an explicit unavailable error when no
  real adapter is injected."
  [system backend]
  (if-let [adapter (backend-adapter system backend)]
    adapter
    (throw (unavailable-error backend))))

;; ---------------------------------------------------------------------------
;; Decision invocation
;; ---------------------------------------------------------------------------

(defn recommend
  "Invoke the decision backend's adapter with `request`; return its advisory
  decision document.

  Arities:
    [system request]        uses the configured backend (IMPL_DAG_DECISION_BACKEND)
    [system backend request] uses the named backend (keyword or string)

  Throws an explicit unavailable error when the backend has no real adapter;
  adapter exceptions propagate unchanged."
  ([system request]
   (recommend system (configured-backend (:env system)) request))
  ([system backend request]
   (let [backend (if (keyword? backend) backend (keyword (str backend)))]
     (when-not (contains? backend-names (name backend))
       (errors/throw-error
        (str "unknown decision backend " (settings/py-repr (name backend))
             "; expected one of " (str/join ", " (sort backend-names)))))
     (let [adapter (require-backend system backend)
           response (adapter request)
           mode (history/configured-mode (:env system))
           store (:decision-memory-store system)]
       (when (and store (history/enabled? mode))
         (dm/record-decision! store request backend response
                              (:clock system) (:uuids system)))
       response))))

(defn decide
  "Use the configured backend for v1. Legacy recommend keeps its exact wire."
  [system request]
  (let [backend (configured-backend (:env system))
        adapter (get-in system [:decision-contracts backend])
        model (get-in system [:decision-models backend] "unknown")]
    (contract/validate! request)
    (if adapter
      (let [answer (adapter request)]
        (if (contract/valid-result? request answer) answer
            (contract/result request (name backend) model "invalid" 0 nil)))
      (contract/adapt request (name backend) model #(recommend system backend %)))))
