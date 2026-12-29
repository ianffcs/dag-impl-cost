(ns impl-dag.decision-contract
  "Advisory boundary. No authority or prompt text in result diagnostics."
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.walk :as walk])
  (:import [java.security MessageDigest]))

(def max-deadline-ms 86400000)

(def reasons {"ok" "selected" "abstain" "no_answer" "invalid" "invalid_answer"
              "timeout" "deadline" "unavailable" "backend_unavailable"})

(defn digest [context]
  (let [canon (walk/postwalk #(if (map? %) (into (sorted-map) %) %) context)
        text (json/write-str canon :escape-unicode false :escape-slash false :escape-js-separators false)
        sum (.digest (MessageDigest/getInstance "SHA-256") (.getBytes ^String text "UTF-8"))]
    (str "sha256:" (apply str (map #(format "%02x" (bit-and 255 %)) sum)))))

(defn- text? [s] (and (string? s) (not (str/blank? s))))

(defn load-registry [raw pin]
  (let [sha (.digest (MessageDigest/getInstance "SHA-256") (.getBytes ^String raw "UTF-8"))]
    (when-not (= pin (apply str (map #(format "%02x" (bit-and 255 %)) sha)))
      (throw (ex-info "Decision registry digest mismatch" {:kind :registry-digest})))
    (let [r (json/read-str raw)]
      (when-not (and (= "decision_registry/v1" (r "schema")) (map? (r "entries")))
        (throw (ex-info "Unknown decision registry" {:kind :registry-version})))
      (r "entries"))))

(def registry
  (delay
    (load-registry (slurp (io/resource "contracts/decision-registry.v1.json") :encoding "UTF-8")
                   (str/trim (slurp (io/resource "contracts/decision-registry.pin"))))))

(defn validate! [{:strs [schema decision_type request_id deadline_ms context context_digest] :as request}]
  (when-not (and (= 6 (count request)) (= schema "decision_request/v1")
                 (text? decision_type) (re-matches #"[a-z][a-z0-9_]*" decision_type)
                 (text? request_id) (integer? deadline_ms) (<= 1 deadline_ms max-deadline-ms)
                 (map? context) (seq context) (= context_digest (digest context)))
    (throw (ex-info "Invalid decision request" {:kind :invalid-decision-request})))
  (when-not (contains? @registry decision_type)
    (throw (ex-info "Unregistered decision type" {:kind :unregistered})))
  request)

(defn request [kind id budget context]
  (validate! {"schema" "decision_request/v1" "decision_type" kind "request_id" id
              "deadline_ms" budget "context" context "context_digest" (digest context)}))

(defn valid-result? [req {:strs [status reason_codes action scores latency_ms] :as result}]
  (let [required ["schema" "request_id" "context_digest" "status" "reason_codes"
                  "provider" "model_id" "adapter_version" "latency_ms"]]
    (and (contains? @registry (get req "decision_type"))
         (map? result) (= "decision_result/v1" (get result "schema"))
         (= (select-keys req ["request_id" "context_digest"])
            (select-keys result ["request_id" "context_digest"]))
         (contains? reasons status) (= [(reasons status)] reason_codes)
         (every? #(text? (get result %)) ["provider" "model_id" "adapter_version"])
         (integer? latency_ms) (<= 0 latency_ms)
         (= (set (keys result)) (cond-> (set required)
                                   (= "ok" status) (conj "action")
                                   (contains? result "scores") (conj "scores")))
         (or (not= "ok" status)
             (and (map? action) (seq action) (<= latency_ms (get req "deadline_ms"))))
         (or (not (contains? result "scores"))
             (and (map? scores) (= 2 (count scores)) (= "uncalibrated" (get scores "calibration"))
                  (map? (get scores "values")) (every? number? (vals (get scores "values"))))))))

(defn result [req provider model status latency action]
  (let [out (cond-> (merge (select-keys req ["request_id" "context_digest"])
                           {"schema" "decision_result/v1" "status" status "reason_codes" [(reasons status)]
                            "provider" provider "model_id" model "adapter_version" "1" "latency_ms" latency})
              (= status "ok") (assoc "action" action))]
    (when-not (valid-result? req out)
      (throw (ex-info "Invalid decision result" {:kind :invalid-decision-result})))
    out))

(defn fixture [answer]
  (fn [req]
    (validate! req)
    (if (valid-result? req answer) answer
        (result req "fixture" "unknown" "invalid" 0 nil))))

(defn adapt
  "Wrap one legacy call returning a map. Bound the wait, omit exception text."
  [req provider model call]
  (validate! req)
  (let [start (System/nanoTime)
        budget (get req "deadline_ms")
        task (future
               (try
                 (let [value (call (get req "context"))]
                   (cond (or (nil? value) (= {} value)) ["abstain"]
                         (map? value) ["ok" value]
                         :else ["invalid"]))
                 (catch java.util.concurrent.TimeoutException _ ["timeout"])
                 (catch Exception e [(or (:decision-status (ex-data e)) "unavailable")])))]
    (try
      (let [[status action] (deref task budget ["timeout"])
            ms (quot (- (System/nanoTime) start) 1000000)]
        (result req provider model (if (> ms budget) "timeout" status) ms action))
      (finally (future-cancel task)))))
