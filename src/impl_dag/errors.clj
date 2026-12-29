(ns impl-dag.errors
  "OBS-12: the port's single error base type.

  Mirrors Python's `feature_run.FeatureRunError` (feature_run.py:18): every
  command-level failure derives from one base, so the CLI can catch it, print
  `ERROR: <message>` to stderr and return exit code 2 (architecture decision
  A3).  The Python error message text is carried verbatim as the ex-info
  message so parity holds byte-for-byte."
  (:require [clojure.string :as str]))

(defn feature-run-error
  "Build a FeatureRunError carrying `message` (a string) and optional data."
  ([message] (feature-run-error message nil))
  ([message data]
   (ex-info (str message) (assoc (or data {}) :impl-dag.error/type ::feature-run-error))))

(defn throw-error
  "Throw a FeatureRunError with `message` and optional data."
  ([message] (throw (feature-run-error message)))
  ([message data] (throw (feature-run-error message data))))

(defn fail-closed
  "Throw a non-retryable FeatureRunError: another attempt can never succeed."
  ([message] (fail-closed message nil))
  ([message data] (throw-error message (merge {:retryable false} data))))

(defn feature-run-error?
  "True when `x` is a FeatureRunError thrown by this module."
  [x]
  (and (instance? clojure.lang.ExceptionInfo x)
       (= ::feature-run-error (:impl-dag.error/type (ex-data x)))))

(defn format-error
  "Render `x` the way the CLI prints it: `ERROR: <message>`."
  [x]
  (str "ERROR: " (ex-message x)))

(defn error-kind-text
  "The string form of the error kind `k` for a manifest or JSON artifact,
  keeping its namespace (`:provider/billing` -> \"provider/billing\"); nil
  when `k` is nil."
  [k]
  (when (some? k)
    (if (keyword? k) (subs (str k) 1) (str k))))

(def ^:private kind-pattern #"[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)?")
(def ^:private code-pattern #"[A-Za-z0-9._:-]{1,128}")
(def ^:private max-kind-chars 128)

(defn failure-attribution
  "The machine-readable failure attribution found in the map `m` (an ex-data
  map or a parsed SWE result): `:error-kind` as a keyword, plus `:router-code`
  and `:request-id` as strings, each only when present and well formed.  The
  values come from a child process, so they are bounded here: the kind must
  match `[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)?` and be at most 128 chars (a string,
  after an EDN/JSON round trip, may carry one leading colon); the router code
  and request id must match `[A-Za-z0-9._:-]{1,128}`.  Anything else is
  dropped."
  [m]
  (let [kind (let [k (:error-kind m)
                   s (cond
                       (keyword? k) (error-kind-text k)
                       (string? k) (str/replace (str/trim k) #"^:" ""))]
               (when (and s (<= (count s) max-kind-chars) (re-matches kind-pattern s))
                 (keyword s)))
        text (fn [k] (let [v (get m k)]
                       (when (and (string? v) (re-matches code-pattern v)) v)))]
    (cond-> {}
      kind (assoc :error-kind kind)
      (text :router-code) (assoc :router-code (text :router-code))
      (text :request-id) (assoc :request-id (text :request-id)))))

(defn ensure-error
  "Wrap a non-FeatureRunError throwable as a FeatureRunError, preserving its
  message text, keeping the original as the cause, and carrying over its
  failure attribution (`failure-attribution`: :error-kind, :router-code,
  :request-id).  Returns the throwable unchanged when it already is one."
  [x]
  (if (feature-run-error? x)
    x
    (ex-info (or (ex-message x) (str x))
             (assoc (failure-attribution (ex-data x)) :impl-dag.error/type ::feature-run-error)
             x)))

(defn blank->nil
  "Python treats an empty-string setting as unset (`raw_setting`)."
  [s]
  (when-not (or (nil? s) (str/blank? s)) s))

(defn assoc-some
  "Like `assoc` but skips key/value pairs where the value is nil.
  Keeps false and empty collections.  Throws on odd number of arguments
  (missing a value for the last key).

  Usage: (assoc-some m :a 1 :b nil :c false) => {:a 1 :c false}"
  [m & kvs]
  (when (odd? (count kvs))
    (throw (ex-info (str "assoc-some requires an even number of key/value arguments, got " (count kvs))
                    {:given kvs})))
  (reduce (fn [acc [k v]] (if (some? v) (assoc acc k v) acc))
          m
          (partition 2 kvs)))
