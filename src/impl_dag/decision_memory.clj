(ns impl-dag.decision-memory
  "Durable, bounded decision cases with append-only outcome settlement.

  The store is disabled unless a root is supplied. All effects use injected
  filesystem, clock, and UUID seams. The JSONL file retains pending and settled
  records; the case index points at the latest valid record for each case."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.errors :as errors]
            [impl-dag.hashing :refer [sha256-hex]]
            [impl-dag.redaction :as redaction]
            [observability.io :as obs-io])
  (:import [java.nio.charset StandardCharsets]))

(def ^:private max-record-bytes 51200)
(def ^:private max-evidence-chars 2000)
(def ^:private max-document-chars 10000)
(def ^:private lock-file-name "decision-memory.lock")
(def ^:private index-file-name "case-index.json")
(def ^:private data-file-name "cases.jsonl")

(def statuses #{"pending" "verified" "reviewed"})
(def settlement-outcomes #{"verified" "reviewed"})

(def ^:private credential-patterns
  [#"(?i)(api[_-]?key|secret|token|password|passwd|credential)[=:]\s*\S+"
   #"(?i)(bearer|basic)\s+[A-Za-z0-9+/=_-]{20,}"])

(def ^:private sensitive-key-pattern
  #"(?i)(api[_-]?key|secret|token|password|passwd|credential|authorization|private[_-]?key)")

(defn redact-credentials
  "Redact credential-shaped substrings without changing other values."
  [value]
  (if (string? value)
    (reduce (fn [text pattern] (str/replace text pattern "**REDACTED**"))
            (redaction/redact-shapes "**REDACTED**" value) credential-patterns)
    value))

(defn- sensitive-key? [key]
  (and (or (string? key) (keyword? key) (symbol? key))
       (re-find sensitive-key-pattern (name key))))

(defn- redact-value [value]
  (cond
    (map? value)
    (reduce-kv (fn [result key item]
                 (assoc result key (if (sensitive-key? key)
                                     "**REDACTED**"
                                     (redact-value item))))
               {} value)

    (vector? value) (mapv redact-value value)
    (sequential? value) (mapv redact-value value)
    (set? value) (into #{} (map redact-value value))
    :else (redact-credentials value)))

(defn- truncate-string [value maximum]
  (if (and (string? value) (> (count value) maximum))
    (str (subs value 0 maximum)
         "\n\n**TRUNCATED: original was " (count value)
         " characters, capped at " maximum "**")
    value))

(defn- canonical-value [value]
  (cond
    (map? value)
    (into (sorted-map-by (fn [left right]
                           (compare (pr-str left) (pr-str right))))
          (map (fn [[key item]] [key (canonical-value item)]) value))

    (vector? value) (mapv canonical-value value)
    (sequential? value) (mapv canonical-value value)
    (set? value) (vec (sort-by pr-str (map canonical-value value)))
    :else value))


(defn derive-case-id
  "Derive a deterministic content ID after redaction and removal of timestamps."
  [request]
  (let [deterministic (if (map? request)
                        (dissoc request "occurred_at" "timestamp" "correlation"
                                :occurred_at :timestamp :correlation)
                        request)]
    (sha256-hex (json/write-str (canonical-value (redact-value deterministic))))))

(defn- extract-question-ids [request]
  (if (map? request)
    (let [questions (or (get request "questions") (:questions request) {})]
      (vec (sort-by str (keys questions))))
    []))

(defn- extract-correlation [request]
  (if-not (map? request)
    {}
    (reduce (fn [result [source target]]
              (if-some [value (get request source)]
                (assoc result target value)
                result))
            {}
            [["run_id" "run-id"] ["revision_id" "revision-id"] ["node_id" "node-id"]
             ["run-id" "run-id"] ["revision-id" "revision-id"] ["node-id" "node-id"]
             [:run_id "run-id"] [:revision_id "revision-id"] [:node_id "node-id"]
             [:run-id "run-id"] [:revision-id "revision-id"] [:node-id "node-id"]])))

(defn- capped-document [value]
  (let [redacted (redact-value value)
        serialized (json/write-str redacted)]
    (if (> (count serialized) max-document-chars)
      [(truncate-string serialized max-document-chars) true]
      [redacted false])))

(defn- build-record [request backend response clock uuids]
  (let [[stored-request request-truncated?] (capped-document request)
        [stored-response response-truncated?] (capped-document response)
        correlation (extract-correlation request)]
    (errors/assoc-some
     {"case-id" (derive-case-id request)
      "event-id" (str (obs-io/next-uuid uuids))
      "request" stored-request
      "backend" (name backend)
      "question-ids" (extract-question-ids request)
      "prediction" stored-response
      "timestamp" (str (obs-io/now clock))
      "status" "pending"
      "settlement" nil}
     "correlation" (when (seq correlation) correlation)
     "request_truncated" (when request-truncated? true)
     "response_truncated" (when response-truncated? true))))

(defn- byte-count [value]
  (alength (.getBytes value StandardCharsets/UTF_8)))

(defn- bounded-record [record]
  (let [serialized (json/write-str record)]
    (if (<= (byte-count serialized) max-record-bytes)
      record
      {"case-id" (get record "case-id")
       "event-id" (get record "event-id")
       "request" {"status" "unavailable"
                  "reason" "decision case exceeded the 50 KiB storage bound"}
       "backend" (get record "backend")
       "question-ids" []
       "question_ids_status" "unavailable"
       "prediction" {"status" "unavailable"
                     "reason" "decision case exceeded the 50 KiB storage bound"}
       "timestamp" (get record "timestamp")
       "status" "pending"
       "settlement" nil
       "request_truncated" true
       "response_truncated" true
       "storage_truncated" true})))

(defn- index-path [root] (str root "/" index-file-name))
(defn- data-path [root] (str root "/" data-file-name))
(defn- lock-path [root] (str root "/" lock-file-name))

(defn- data-lines [fs root]
  (if-some [content (obs-io/read-file fs (data-path root))]
    (if (empty? content) [] (str/split-lines content))
    []))

(defn- parse-record [line line-number]
  (let [record (try
                 (json/read-str line)
                 (catch Exception exception
                   (throw (errors/feature-run-error
                           (str "Invalid decision-memory JSONL at line " line-number
                                ": " (ex-message exception))))))
        case-id (get record "case-id")
        status (get record "status")]
    (when-not (and (string? case-id) (not (str/blank? case-id))
                   (contains? statuses status))
      (throw (errors/feature-run-error
              (str "Invalid decision-memory case at line " line-number))))
    record))

(defn- stored-records [fs root]
  (keep (fn [[line-number line]]
          (when-not (str/blank? line)
            {:line line-number :record (parse-record line (inc line-number))}))
        (map-indexed vector (data-lines fs root))))

(defn- rebuild-index [fs root]
  (reduce (fn [index {:keys [line record]}]
            (assoc index (get record "case-id")
                   {"line" line "status" (get record "status")}))
          {} (stored-records fs root)))

(defn- write-index! [fs root index]
  (obs-io/write-atomic! fs (index-path root)
                        (json/write-str index {:escape-slash false})))

(defn memory-root
  "Return the explicit storage root, or nil when memory is disabled."
  [env]
  (let [directory (get (or env {}) "IMPL_DAG_DECISION_MEMORY_DIR")]
    (when (and (string? directory) (not (str/blank? directory)))
      directory)))

(defn enabled? [env]
  (some? (memory-root env)))

(defn open-store
  "Create/open a store and rebuild its latest-record index under an exclusive lock."
  [fs root]
  (obs-io/mkdirs! fs root)
  (if-some [lock (obs-io/acquire-lock! fs (lock-path root))]
    (try
      {:fs fs :root root :lock lock :index (atom (rebuild-index fs root))}
      (catch Exception exception
        (obs-io/release-lock! fs lock)
        (throw exception)))
    (throw (errors/feature-run-error
            (str "Cannot acquire decision-memory lock at " (lock-path root)
                 " — another process holds it")))))

(defn close-store [store]
  (when store
    (obs-io/release-lock! (:fs store) (:lock store))
    nil))

(defn- record-at [store case-id entry]
  (let [{:keys [fs root]} store
        line-number (get entry "line")
        line (get (data-lines fs root) line-number)]
    (when-not line
      (throw (errors/feature-run-error
              (str "Case " case-id " referenced in index but not found in data file"))))
    (let [record (parse-record line (inc line-number))]
      (when-not (= case-id (get record "case-id"))
        (throw (errors/feature-run-error
                (str "Case " case-id " index points at a different case"))))
      record)))

(defn get-case
  "Return the latest record for case-id, or nil when it is absent."
  [store case-id]
  (when store
    (when-some [entry (get @(:index store) case-id)]
      (record-at store case-id entry))))

(defn- append-record! [store record]
  (let [{:keys [fs root index]} store
        path (data-path root)
        content (obs-io/read-file fs path)
        line-number (count (data-lines fs root))]
    (when (and (seq content) (not (str/ends-with? content "\n")))
      (obs-io/append-line! fs path ""))
    (obs-io/append-line! fs path (json/write-str record))
    (swap! index assoc (get record "case-id")
           {"line" line-number "status" (get record "status")})
    (write-index! fs root @index)
    record))

(defn record-decision!
  "Append a pending case, or return an identical existing case's ID."
  [store request backend response clock uuids]
  (when store
    (locking store
      (let [record (bounded-record (build-record request backend response clock uuids))
            case-id (get record "case-id")]
        (if-some [existing (get-case store case-id)]
          (if (and (= (get existing "request") (get record "request"))
                   (= (get existing "backend") (get record "backend"))
                   (= (get existing "prediction") (get record "prediction")))
            case-id
            (throw (errors/feature-run-error
                    (str "Duplicate case ID " case-id " with conflicting content"))))
          (do (append-record! store record)
              case-id))))))

(defn- bound-text [value path truncated-fields]
  (cond
    (string? value)
    (if (> (count value) max-evidence-chars)
      (do (swap! truncated-fields conj (str/join "." path))
          (truncate-string value max-evidence-chars))
      value)

    (map? value)
    (reduce-kv (fn [result key item]
                 (assoc result key (bound-text item (conj path (name key)) truncated-fields)))
               {} value)

    (vector? value)
    (vec (map-indexed (fn [index item]
                        (bound-text item (conj path (str index)) truncated-fields)) value))

    (sequential? value)
    (vec (map-indexed (fn [index item]
                        (bound-text item (conj path (str index)) truncated-fields)) value))

    :else value))

(defn- prepare-settlement [outcome observed gold-label clock]
  (when-not (contains? settlement-outcomes outcome)
    (throw (errors/feature-run-error
            (str "Settlement outcome must be one of "
                 (str/join ", " (sort settlement-outcomes)) ", got " (pr-str outcome)))))
  (when-not (map? observed)
    (throw (errors/feature-run-error "Settlement observed outcome must be a map")))
  (when-not (or (nil? gold-label) (string? gold-label))
    (throw (errors/feature-run-error "Settlement gold label must be a string or nil")))
  (let [truncated-fields (atom #{})
        bounded-observed (bound-text (redact-value observed) ["observed"] truncated-fields)
        bounded-gold (when gold-label
                       (let [redacted (redact-credentials gold-label)]
                         (if (> (count redacted) max-evidence-chars)
                           (do (swap! truncated-fields conj "gold_label")
                               (truncate-string redacted max-evidence-chars))
                           redacted)))]
    [(errors/assoc-some
      {"outcome" outcome
       "observed" bounded-observed
       "settled_at" (str (obs-io/now clock))}
      "gold_label" bounded-gold)
     (vec (sort @truncated-fields))]))

(defn settle-decision!
  "Append a verified/reviewed projection without altering the original prediction."
  ([store case-id outcome observed clock]
   (settle-decision! store case-id outcome observed clock nil))
  ([store case-id outcome observed clock options]
   (when store
     (locking store
       (let [gold-label (:gold-label (or options {}))
             [settlement truncated-fields] (prepare-settlement outcome observed gold-label clock)]
         (if-some [record (get-case store case-id)]
           (let [existing-settlement (get record "settlement")
                 comparable (dissoc settlement "settled_at")]
             (if existing-settlement
               (if (= comparable (dissoc existing-settlement "settled_at"))
                 record
                 (throw (errors/feature-run-error
                         (str "Case " case-id " already settled with different evidence"))))
               (let [updated (errors/assoc-some
                              (assoc record
                                     "status" outcome
                                     "settlement" settlement)
                              "evidence_truncated" (when (seq truncated-fields) truncated-fields))
                     serialized (json/write-str updated)]
                 (when (> (byte-count serialized) max-record-bytes)
                   (throw (errors/feature-run-error
                           (str "Settled decision case " case-id " exceeds the 50 KiB storage bound"))))
                 (append-record! store updated))))
           (throw (errors/feature-run-error
                   (str "Case " case-id " not found in decision memory index")))))))))

(defn list-cases
  "List case IDs, optionally restricted to one status."
  ([store] (list-cases store nil))
  ([store status-filter]
   (when store
     (vec (sort (keep (fn [[case-id entry]]
                        (when (or (nil? status-filter)
                                  (= status-filter (get entry "status")))
                          case-id))
                      @(:index store)))))))

(defn verified-cases
  "Return only settled verified/reviewed cases."
  [store]
  (when store
    (vec (keep (fn [case-id]
                 (when (contains? settlement-outcomes
                                  (get-in @(:index store) [case-id "status"]))
                   (get-case store case-id)))
               (list-cases store)))))

(defn record-and-settle!
  [store request backend response clock uuids outcome observed & {:keys [gold-label]}]
  (when store
    (let [case-id (record-decision! store request backend response clock uuids)]
      (settle-decision! store case-id outcome observed clock
                        (when gold-label {:gold-label gold-label}))
      case-id)))

(defn wrap-recommend
  "Record adapter results when enabled while preserving the request/response contract."
  [recommend-fn store backend clock uuids]
  (fn [request]
    (let [response (recommend-fn request)]
      (when store
        (try
          (record-decision! store request backend response clock uuids)
          (catch Exception _
            (println "WARN: decision-memory recording failed; decision response unchanged"))))
      response)))
