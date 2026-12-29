(ns observability.wire
  "JSON-safe operation results shared by HTTP and the restricted nREPL."
  (:require [clojure.data.json :as json]
            [malli.core :as m]
            [observability.operations :as ops])
  (:import [java.time Instant]
           [java.time.temporal ChronoUnit]
           [java.util Date UUID]
           [org.postgresql.util PGobject]))

(defn- invalid-output []
  (throw (ex-info "unsupported operation result" {:type ::invalid-output})))

(defn value [x]
  (cond
    (or (nil? x) (string? x) (boolean? x)) x
    (keyword? x) (subs (str x) 1)
    (uuid? x) (str x)
    (instance? Instant x) (str (.truncatedTo ^Instant x ChronoUnit/MICROS))
    (instance? Date x) (value (.toInstant ^Date x))
    (instance? PGobject x)
    (if (#{"json" "jsonb"} (.getType ^PGobject x))
      (value (json/read-str (.getValue ^PGobject x)))
      (invalid-output))
    (number? x)
    (if (or (ratio? x)
            (and (or (instance? Double x) (instance? Float x))
                 (not (Double/isFinite (double x)))))
      (invalid-output)
      x)
    (map? x)
    (into {} (map (fn [[k v]]
                   [(cond (string? k) k
                          (keyword? k) (subs (str k) 1)
                          (integer? k) (str k)
                          :else (invalid-output))
                    (value v)])) x)
    (sequential? x) (mapv value x)
    :else (invalid-output)))

(defn encode [x] (json/write-str (value x)))
(defn decode [s] (json/read-str s))

(defn arguments
  "Decode only declared UUID/time fields. Numeric strings remain invalid."
  [operation input]
  (if-not (map? input)
    input
    (let [entries (m/children (:input-schema (get ops/registry operation)))
          by-name (into {} (map (fn [[k _ schema]] [(name k) [k schema]])) entries)]
      (reduce-kv
       (fn [out k v]
         (if-let [[key schema] (get by-name (if (keyword? k) (name k) k))]
           (assoc out key
                  (if (string? v)
                    (try
                      (cond
                        (= :uuid (m/type schema))
                        (let [id (UUID/fromString v)]
                          (if (= (.toLowerCase v java.util.Locale/ROOT) (str id)) id v))
                        (= key :period-start) (Instant/parse v)
                        :else v)
                      (catch Exception _ v))
                    v))
           (assoc out k v)))
       {} input))))

(defn call
  "Call an operation with wire arguments. `context` is the caller the transport
  authenticated, as in ops/call; it is never taken from `input`."
  ([system operation input]
   (call system operation input (ops/direct-context system)))
  ([system operation input context]
   (try
     (value (ops/call system operation (if (ops/known-operation? operation)
                                         (arguments operation input) input)
                      context))
     (catch Exception _
       {"ok?" false "error" {"code" "internal" "message" "internal error"}}))))

(defn tool-page [params]
  (let [cursor (:cursor params)
        size (get params :pageSize 50)
        names ops/operation-names
        index (when cursor (.indexOf ^java.util.List names cursor))]
    (when-not (and (integer? size) (pos? size)
                   (or (nil? cursor) (and (string? cursor) (not (neg? index)))))
      (throw (ex-info "invalid pagination" {:type ::invalid-params})))
    (let [start (if cursor (inc index) 0)
          size (min size 50)
          page (vec (take size (drop start names)))
          tools (mapv
                 (fn [operation]
                   (let [{:keys [input-schema result-schema annotations]}
                         (get ops/registry operation)]
                     {:name operation
                      :description (str "Observability operation: " operation)
                      :inputSchema (ops/json-schema input-schema)
                      :outputSchema
                      (assoc (ops/json-schema
                              [:or
                               [:map [:ok? [:= true]] [:result result-schema]]
                               [:map [:ok? [:= false]] [:error ops/OpError]]])
                             :type "object")
                      :annotations {:readOnlyHint (:read-only? annotations)
                                    :idempotentHint (:idempotent? annotations)
                                    :destructiveHint false
                                    :openWorldHint false}})) page)]
      (cond-> {:tools tools}
        (< (+ start (count page)) (count names))
        (assoc :nextCursor (last page))))))
