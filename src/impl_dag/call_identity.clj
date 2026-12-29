(ns impl-dag.call-identity
  "Pure functions for analysing SWE dispatcher call records.
   No side effects, no IO, no dependencies beyond clojure.core.")

(defn- safe-get
  "Like get but returns nil for missing keys on a nil map."
  [m k]
  (when m (get m k)))

(defn- call->map
  "Convert a single call map into the JSON-ready representation with string keys."
  [{:keys [call-id attempt requested-model provider-model identity status usage elapsed-ms]}]
  (let [usage   (or usage {})
        in-tok  (safe-get usage :input_tokens)
        out-tok (safe-get usage :output_tokens)
        cache-t (safe-get usage :cached_tokens)]
    {"call_id"          call-id
     "attempt"          attempt
     "requested_model"  requested-model
     "provider_model"   provider-model
     "identity"         (some-> identity name)
     "status"           status
     "input_tokens"     in-tok
     "output_tokens"    out-tok
     "cached_tokens"    cache-t
     "elapsed_ms"       elapsed-ms}))

(defn identity-status
  "Missing evidence takes precedence over model drift. The HTTP lane permits an
  absent identity tag. A single-task call must also match the selected model."
  ([calls] (identity-status calls {:empty "none" :require-reported? true}))
  ([calls {:keys [empty selected-model require-reported?] :as options}]
   (cond
     (not (seq calls)) (or empty "unknown")
     (some #(or (nil? (:provider-model %)) (= :unknown (:identity %))
                (and require-reported? (not= :reported (:identity %)))) calls) "unknown"
     (some #(or (not= (:requested-model %) (:provider-model %))
                (and (contains? options :selected-model)
                     (not= selected-model (:requested-model %)))) calls) "drift"
     :else "matched")))

(defn- sum-200
  "Sum a token key from :usage for calls with :status 200.
   Returns nil if there are no 200 calls or any 200 call lacks that key."
  [calls key]
  (let [oks (filter #(= (:status %) 200) calls)]
    (when (seq oks)
      (let [vals (keep (fn [c] (get-in c [:usage key])) oks)]
        (when (= (count vals) (count oks))
          (reduce + 0 vals))))))

(defn call-metrics
  "Given a seq of call maps, return a JSON-ready map with string keys.
   See docstring for full specification."
  [calls]
  (let [calls-seq (or (seq calls) [])
        calls-vec (mapv call->map calls-seq)
        id-st     (identity-status calls-seq)
        in-sum    (sum-200 calls-seq :input_tokens)
        out-sum   (sum-200 calls-seq :output_tokens)]
    {"calls"              calls-vec
     "identity_status"    id-st
     "call_input_tokens"  in-sum
     "call_output_tokens" out-sum}))

(defn pinned-comparable?
  "Returns true iff the metrics map has identity_status = 'matched'."
  [metrics]
  (= (get metrics "identity_status") "matched"))