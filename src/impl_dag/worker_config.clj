(ns impl-dag.worker-config
  "Worker configuration for the adaptive commands: script/argv parsing and
  validation, generic isolated executor/verifier construction, `json-worker`
  adaptation, reviewed tunable propagation, SWE option assembly and executor
  selection, and router-versus-generic verifier selection with verdict
  adaptation.  SWE and Small Router stay adapters behind this interface;
  standalone lanes select only generic isolated adapters."
  (:require [clojure.data.json :as json]
            [clojure.edn :as edn]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.router-client :as router]
            [impl-dag.executor :as executor]
            [impl-dag.judgment :as judgment]
            [impl-dag.role-election :as role-election]
            [impl-dag.stack-manifest :as stack-manifest]
            [observability.io :as io]))

(defn- fail [message]
  (throw (errors/feature-run-error message)))

(defn- read-json [system path]
  (let [content (io/read-file (:fs system) path)]
    (when (nil? content)
      (fail (str "cannot read JSON " path ": file does not exist")))
    (try
      (-> content
          str/trim
          (json/read-str :extra-data-fn json/on-extra-throw))
      (catch Exception exc
        (fail (str "cannot read JSON " path ": " (ex-message exc)))))))

(defn- read-script [system role path]
  (when path
    (or (io/read-file (:fs system) path)
        (fail (str "cannot read " role " script " path)))))

(defn- parse-positive-double [arg-map flag default]
  (if-let [raw (get arg-map flag)]
    (let [n (try (Double/parseDouble raw)
                 (catch NumberFormatException _ (fail (str "argument " flag " must be a number"))))]
      (when-not (and (pos? n) (Double/isFinite n) (< n (/ Long/MAX_VALUE 1000000000)))
        (fail (str "argument " flag " must be a finite positive timeout")))
      n)
    default))

(defn- parse-swe-timeout
  "SWE wall-time budget: an integral number of seconds >= 90.  Fractions and
  smaller budgets are refused here, before the executor or any subprocess
  exists (the subagent/gate split needs the minimum headroom)."
  [arg-map]
  (if-let [raw (get arg-map "--timeout")]
    (do (when-not (re-matches #"\d+" (str raw))
          (fail "argument --timeout must be an integer >= 90 seconds (fractional budgets are refused)"))
        (when (< (parse-long (str raw)) 90)
          (fail "argument --timeout must be an integer >= 90 seconds (smaller budgets are refused)"))
        (parse-long (str raw)))
    300))

(defn- parse-swe-effort [arg-map flag]
  (when-let [raw (get arg-map flag)]
    (when-not (contains? judgment/effort-levels raw)
      (fail (str "argument " flag " must be one of low, medium, high, xhigh, max, got: " (pr-str raw))))
    raw))

(defn parse-temperature [arg-map flag]
  (when-let [raw (get arg-map flag)]
    (let [n (or (parse-double (str raw)) ##NaN)]
      (when-not (<= 0 n 2)
        (fail (str "argument " flag " must be a finite number in [0, 2], got: " (pr-str raw))))
      n)))

(defn parse-max-tokens [arg-map flag]
  (when-let [raw (get arg-map flag)]
    (when-not (re-matches #"[1-9]\d*" (str raw))
      (fail (str "argument " flag " must be a positive integer, got: " (pr-str raw))))
    (parse-long (str raw))))

(defn- parse-swe-max-attempts [arg-map flag]
  (when-let [raw (get arg-map flag)]
    (let [n (when (re-matches #"[1-9]\d{0,2}" (str raw)) (parse-long (str raw)))]
      (when-not (and n (judgment/valid-max-attempts? n))
        (fail (str "argument " flag " must be an integer in [1, "
                   judgment/max-attempts-limit "], got: " (pr-str raw))))
      n)))

(defn- parse-model-aliases
  "Strict --swe-model-aliases parsing: exactly one EDN map with non-blank
  string keys (router ids) and values (CLI model ids).  Refused before any
  subprocess starts."
  [arg-map flag]
  (when-let [raw (get arg-map flag)]
    (let [reader (java.io.PushbackReader. (java.io.StringReader. (str raw)))
          value (try (edn/read {:default tagged-literal} reader)
                     (catch Exception exc
                       (fail (str "argument --swe-model-aliases must be EDN: " (ex-message exc)))))
          trailing (try (edn/read reader) (catch Exception _ ::eof))]
      (when-not (= ::eof trailing)
        (fail "argument --swe-model-aliases must be exactly one EDN map"))
      (when-not (and (map? value)
                     (every? (fn [[k v]]
                               (and (string? k) (not (str/blank? k))
                                    (string? v) (not (str/blank? v))))
                             value))
        (fail "argument --swe-model-aliases must be an EDN map of router id string to CLI model id string"))
      value)))

(defn reviewed-tunables
  "The reviewed dispatch tunables of `node-id`'s routing decision, as node
  fields (effort/temperature/max_tokens/timeout_seconds)."
  [routing node-id]
  (select-keys (get-in routing ["decisions" node-id]) judgment/tunable-keys))

(defn with-reviewed-tunables
  "Wrap `worker` so every dispatched node carries its reviewed routing
  tunables as node fields; the SWE executor merges them over its CLI
  defaults and validates the effective values before spawn.  When
  `default-model` is non-blank, routing decisions that lack an exec_model
  get the default (elected breaking_planning model from role election).
  Worker metadata is preserved."
  [worker routing & [default-model]]
  (if (and worker (map? routing))
    (let [filled (role-election/fill-blank-models routing default-model)]
      (with-meta
        (fn [node inputs attempt-dir]
          (worker (merge node (reviewed-tunables filled (get node "id"))) inputs attempt-dir))
        (meta worker)))
    worker))

(defn worker-executor
  "Build the generic isolated executor for `role` (\"executor\" or
  \"verifier\") from --<role>-script / --<role>-argv and the role timeout
  flag."
  [system arg-map role]
  (let [script-flag (str "--" role "-script")
        argv-flag (str "--" role "-argv")
        script (get arg-map script-flag)
        raw-argv (get arg-map argv-flag)
        _ (when (and script raw-argv)
            (fail (str role " accepts only one of " script-flag " or " argv-flag)))
        argv (cond
               script ["python3" "-c" (read-script system role script)]
               raw-argv (let [parsed (try (json/read-str raw-argv :extra-data-fn json/on-extra-throw)
                                          (catch Exception exc
                                            (fail (str argv-flag " is not valid JSON: " (ex-message exc)))))]
                          (when-not (and (sequential? parsed) (seq parsed)
                                         (every? #(and (string? %) (not (str/blank? %))) parsed))
                            (fail (str argv-flag " must be a non-empty JSON array of strings")))
                          (vec parsed))
               :else (fail (str role " requires " script-flag " or " argv-flag)))
        timeout (parse-positive-double arg-map (if (= role "verifier") "--verifier-timeout" "--timeout") 300)]
    (executor/make-executor argv :timeout-seconds timeout
                            :path (get (:env system) "PATH" ""))))

(defn json-worker
  "Adapt a generic isolated executor to the worker contract
  [node inputs attempt-dir] -> result, keeping the isolation metadata."
  [worker]
  (with-meta (fn [node inputs attempt-dir]
              (executor/execute worker node inputs attempt-dir))
    {:isolated (executor/isolated? worker)
     :isolated? (executor/isolated? worker)}))

(defn configured-worker?
  "True when `arg-map` configures the generic worker for `role` via
  --<role>-script or --<role>-argv."
  [arg-map role]
  (or (get arg-map (str "--" role "-script"))
      (get arg-map (str "--" role "-argv"))))

(def ^:private swe-tunable-parsers
  "Optional CLI flag -> SWE option key and parser.  The registry makes the
  accepted external options visible in one place and keeps normalization at
  the CLI boundary."
  [["--swe-model-aliases" :model-aliases parse-model-aliases]
   ["--swe-effort" :effort parse-swe-effort]
   ["--swe-temperature" :temperature parse-temperature]
   ["--swe-max-tokens" :max-tokens parse-max-tokens]
   ["--swe-max-attempts" :max-attempts parse-swe-max-attempts]])

(defn swe-executor-options
  "Build the options for `impl-dag.swe/make-executor` without loading SWE or
  starting a worker.  `default-dispatcher-dir` is the optional stack-manifest
  declaration, resolved by the caller so this builder performs no file I/O.
  Unqualified keys are the SWE library's external option contract."
  [system arg-map fallback default-dispatcher-dir]
  (reduce (fn [options [flag option-key parser]]
            (errors/assoc-some options option-key
                               (when (get arg-map flag)
                                 (parser arg-map flag))))
          {:worktree-dir (or (get arg-map "--swe-worktree")
                             (get arg-map "--swe-repo")
                             (System/getProperty "user.dir"))
           :repo-dir (get arg-map "--swe-repo")
           :dispatcher-dir (or (get arg-map "--swe-dispatcher")
                               (get (:env system) "SWE_DISPATCHER_DIR")
                               default-dispatcher-dir)
           :mode (get arg-map "--swe-mode" "subagent")
           :backend (get arg-map "--swe-backend")
           :test-command (get arg-map "--swe-test-command")
           :profile (get arg-map "--swe-profile")
           :artifacts-dir (get arg-map "--swe-artifacts-dir")
           :run-index (get arg-map "--swe-run-index")
           :routes (get arg-map "--swe-routes")
           :timeout-seconds (parse-swe-timeout arg-map)
           :fallback fallback
           :run-process (:process system)
           :env (:env system)}
          swe-tunable-parsers))

(defn selected-executor
  "The executor selection for this run: {:executor worker-fn :candidate-worker
  generic-executor-or-nil}.  --executor-swe selects the SWE adapter (non-isolated)
  with the generic executor, when configured, as its fallback; otherwise the
  generic isolated executor serves."
  [system arg-map]
  (let [swe? (boolean (get arg-map "--executor-swe"))
        fallback-worker (when (or (not swe?) (configured-worker? arg-map "executor"))
                          (worker-executor system arg-map "executor"))
        fallback (some-> fallback-worker json-worker)
        executor (if swe?
                   ((requiring-resolve 'impl-dag.swe/make-executor)
                    (swe-executor-options
                     system arg-map fallback
                     (when-not (or (get arg-map "--swe-dispatcher")
                                   (get (:env system) "SWE_DISPATCHER_DIR"))
                       (stack-manifest/swe-dispatcher-dir (:env system)))))
                   fallback)]
    {:executor executor :candidate-worker fallback-worker}))

(defn verifier-fn
  "Wrap a verifier EXECUTE! fn (isolated script worker or the host-side router
  adapter) into the runner/graph contract: [bundle accepted attempt-dir] ->
  verdict with metrics.  The execute! fn must write a JSON artifact named by
  the relative \"verdict\" in the attempt dir."
  [execute! system]
  (fn [bundle accepted attempt-dir]
    (let [result (execute! {"id" "__verification__" "kind" "verification" "bundle" bundle}
                           accepted attempt-dir)
          verdict-relative (get-in result ["artifacts" "verdict"])]
      (when-not verdict-relative
        (fail "verifier must produce JSON artifact 'verdict'"))
      (let [path (-> attempt-dir
                     str
                     (str/replace #"/+$" "")
                     (str "/" verdict-relative))
            verdict (read-json system path)]
        (assoc verdict "metrics" (get result "metrics" {}))))))

(defn selected-verify
  "The verifier selection for this run: {:execute! fn :worker map-or-nil}.

  --verifier-router selects the host-side Small Router adapter — deliberately
  outside the bwrap sandbox, which has no network (--unshare-net) — requesting
  the reviewed routing's verification_model; :worker is nil because router
  mode has no isolated worker (backward passes that execute nodes with the
  verifier worker fail clearly there).  Otherwise the isolated
  --verifier-script/--verifier-argv worker serves both.  The modes are
  mutually exclusive and refused here, before any dispatch.  Used by every
  adaptive verifier selection path (run and graph)."
  [system arg-map]
  (let [router? (boolean (get arg-map "--verifier-router"))]
    (when (and router? (configured-worker? arg-map "verifier"))
      (fail "--verifier-router cannot be combined with --verifier-script or --verifier-argv"))
    (if router?
      {:execute! ((requiring-resolve 'impl-dag.router-verifier/make-adapter)
                  {:url (router/base-url (:env system))
                   :api-key (router/token (:env system))
                   :timeout-seconds (parse-positive-double arg-map "--verifier-timeout" 300)
                   :temperature (parse-temperature arg-map "--verifier-temperature")
                   :max-tokens (parse-max-tokens arg-map "--verifier-max-tokens")
                   :http (:http system)})
       :worker nil}
      (let [worker (worker-executor system arg-map "verifier")]
        {:execute! (json-worker worker) :worker worker}))))
