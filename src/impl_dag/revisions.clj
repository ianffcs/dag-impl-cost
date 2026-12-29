(ns impl-dag.revisions
  "Content-bound reviews, pure split proposals, and CAS revision activation."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [impl-dag.contract-versions :as versions]
            [impl-dag.document :as document]
            [impl-dag.errors :as errors]
            [impl-dag.execution-identity :as execution-identity]
            [impl-dag.hashing :as hashing]
            [impl-dag.judgment :as judgment]
            [impl-dag.redispatch-plan :as redispatch-plan]
            [impl-dag.run-store :as store])
  (:import [java.math BigDecimal MathContext RoundingMode]
           [java.nio CharBuffer]
           [java.nio.charset StandardCharsets]
           [java.security MessageDigest]
           [java.util Arrays HexFormat Locale]))

(defn- fail! [message]
  (errors/throw-error message {:revision/error true}))

(defn- codepoint-compare [^String a ^String b]
  (Arrays/compare (.toArray (.codePoints a)) (.toArray (.codePoints b))))

(defn- python-float [value]
  (let [n (double value)]
    (cond
      (Double/isNaN n) "NaN"
      (= n Double/POSITIVE_INFINITY) "Infinity"
      (= n Double/NEGATIVE_INFINITY) "-Infinity"
      (zero? n) (if (neg? (Double/doubleToRawLongBits n)) "-0.0" "0.0")
      :else
      ;; The shortest decimal that round-trips through binary64. Start with
      ;; the exact value because Double/toString and Python can choose
      ;; different representations of the same binary64 value.
      (let [magnitude (Math/abs n)
            exact (BigDecimal. magnitude)
            rounded (loop [digits 1]
                      (let [nearest (.round exact (MathContext. digits RoundingMode/HALF_EVEN))
                            step (.scaleByPowerOfTen BigDecimal/ONE
                                                    (- (.precision exact) (.scale exact) digits))
                            ;; At powers of two the round-trip interval is
                            ;; asymmetric. An adjacent decimal can be inside
                            ;; when the nearest decimal is just outside.
                            match (some (fn [^BigDecimal candidate]
                                          (when (= magnitude (.doubleValue candidate)) candidate))
                                        [nearest (.add nearest step) (.subtract nearest step)])]
                        (if match
                          (.stripTrailingZeros ^BigDecimal match)
                          (recur (inc digits)))))
            exponent (- (.precision rounded) (.scale rounded) 1)
            sign (if (neg? n) "-" "")]
        (str sign
             (if (<= -4 exponent 15)
               (let [plain (.toPlainString rounded)]
                 (if (str/includes? plain ".") plain (str plain ".0")))
               (str (.toPlainString (.movePointLeft rounded exponent))
                    "e" (if (neg? exponent) "-" "+")
                    (String/format Locale/ROOT "%02d" (object-array [(Math/abs (long exponent))])))))))))

(defn- canonical-json [value]
  (cond
    (map? value)
    (do
      (when-not (every? string? (keys value))
        (fail! "DAG and routing must be JSON content: object keys must be strings"))
      (str "{" (str/join "," (for [key (sort codepoint-compare (keys value))]
                                (str (canonical-json key) ":" (canonical-json (get value key))))) "}"))
    (sequential? value)
    (str "[" (str/join "," (map canonical-json value)) "]")

    (or (float? value) (decimal? value))
    (python-float value)

    (or (string? value) (integer? value) (boolean? value) (nil? value))
    (json/write-str value :escape-unicode false :escape-slash false :escape-js-separators false)

    :else
    (fail! "DAG and routing must be JSON content: invalid value")))

(defn- canonical-sha256-hex
  "SHA-256 hex of the canonical-JSON `payload`, rejecting content outside UTF-8."
  [payload]
  (try
    (let [hash (MessageDigest/getInstance "SHA-256")]
      (.update hash (.encode (.newEncoder StandardCharsets/UTF_8) (CharBuffer/wrap payload)))
      (.formatHex (HexFormat/of) (.digest hash)))
    (catch java.nio.charset.CharacterCodingException _
      (fail! "DAG and routing must be JSON content: invalid UTF-8"))))

(defn sha256-hex
  "Lowercase SHA-256 hex for the UTF-8 bytes of a text value."
  [text]
  (hashing/sha256-hex text))

(defn digest
  "SHA-256 over the same compact, sorted UTF-8 JSON bytes as dag_revisions.py."
  [dag routing]
  (canonical-sha256-hex (canonical-json {"dag" (versions/content :dag dag)
                                         "routing" (versions/content :routing routing)})))

(defn node-content-digest
  "The per-node approval digest: SHA-256 over the canonical JSON of the node's
  approval content, its document together with its route decision.
  Deliberately wider than the Node execution identity: a changed estimate
  needs re-approval.  Additive to `digest` — the whole-document algorithm and
  byte format are unchanged."
  [node decision]
  (canonical-sha256-hex (canonical-json (execution-identity/approval-content node decision))))

(defn node-content-digests
  "node-id -> `node-content-digest` for every node of `dag`, paired with the
  node's decision in the `routing` document."
  [dag routing]
  (into {}
        (map (fn [node]
               (let [id (get node "id")]
                 [id (node-content-digest node (get-in routing ["decisions" id]))])))
        (get dag "nodes")))

(defn- validate-content [dag routing]
  (try
    (let [[_ nodes] (document/validate-dag-document dag)]
      (judgment/parse-routing routing (keys nodes)))
    (catch Exception exc
      (when (= :unsupported-contract-version (:error-kind (ex-data exc))) (throw exc))
      (fail! (ex-message exc)))))

(defn build-bundle
  ([dag routing review] (build-bundle dag routing review nil))
  ([dag routing review parent]
   (versions/check! :review review)
   (validate-content dag routing)
   (let [id (digest dag routing)]
     (when-not (= "accept" (get review "decision"))
       (fail! "review decision must be accept"))
     (when-not (= id (get review "digest"))
       (fail! "review digest does not match DAG and routing content"))
     {"id" id "digest" id "dag" dag "routing" routing "review" review "parent" parent})))

(defn authorize-yolo
  "Build a digest-bound candidate requiring explicit YOLO activation.

  This records an authorization claim separately from semantic review. The
  claim alone is inert: activate! requires its caller to pass :yolo? true."
  [dag routing parent]
  (validate-content dag routing)
  (let [id (digest dag routing)]
    {"id" id "digest" id "dag" dag "routing" routing "review" nil
     "authorization" {"kind" "yolo" "digest" id} "parent" parent}))

(defn- verify-bundle [bundle yolo?]
  (let [dag (get bundle "dag")
        routing (get bundle "routing")
        review (get bundle "review")
        id (digest dag routing)
        authorization (get bundle "authorization")]
    (if yolo?
      (do
        (when-not (= {"kind" "yolo" "digest" id} authorization)
          (fail! "YOLO authorization does not match DAG and routing content"))
        (validate-content dag routing)
        {"id" id "digest" id "dag" dag "routing" routing "review" nil
         "authorization" authorization "parent" (get bundle "parent")})
      (do
        (when authorization
          (fail! "YOLO bundle requires explicit activation authorization"))
        (build-bundle dag routing review (get bundle "parent"))))))

(defn- same-repair-except-plan? [proposal candidate]
  (let [strip-plan (fn [dag]
                     (update dag "nodes"
                             #(mapv (fn [node] (dissoc node "implementation_plan")) %)))]
    (and (map? proposal)
         (= (strip-plan (get proposal "dag")) (strip-plan (get candidate "dag")))
         (= (get proposal "routing") (get candidate "routing")))))

(defn- dag-depth [nodes]
  (let [depths (atom {})]
    (letfn [(visit [id]
              (or (get @depths id)
                  (let [depth (inc (reduce max 0 (map visit (get-in nodes [id "deps"]))))]
                    (swap! depths assoc id depth)
                    depth)))]
      (reduce max 0 (map visit (keys nodes))))))

(defn split-dag
  "Replace a node with its children, retaining entry gates and all exit gates."
  ([dag node-id children] (split-dag dag node-id children {}))
  ([dag node-id children {:keys [max-nodes max-depth] :or {max-depth 8}}]
   (let [[original original-nodes] (document/validate-dag-document dag max-nodes)]
     (when-not (contains? original-nodes node-id)
       (fail! (str "unknown node to split: " node-id)))
     (when-not (and (sequential? children) (seq children))
       (fail! "split children must be a non-empty list"))
     (let [predecessors (get-in original-nodes [node-id "deps"])
           normalized (reduce
                       (fn [acc child]
                         (when-not (map? child)
                           (fail! "split children must be node objects"))
                         (let [id (get child "id")
                               deps (get child "deps" [])]
                           (when-not (and (string? id)
                                          (not (contains? original-nodes id))
                                          (not-any? #(= id (get % "id")) acc))
                             (fail! (str "split child id is invalid or already used: "
                                         (if (string? id) (str "'" id "'") (or id "None")))))
                           (when-not (sequential? deps)
                             (fail! (str "split child " id " deps must be a list")))
                           (conj acc (merge {"writes" []}
                                            child
                                            {"deps" (into [] (distinct) (concat predecessors deps))}))))
                       [] children)
           internal-predecessors (into #{} (mapcat #(get % "deps")) normalized)
           leaves (into [] (comp (map #(get % "id")) (remove internal-predecessors)) normalized)]
       (when-not (seq leaves)
         (fail! "split children must have at least one terminal replacement"))
       (let [rewritten (->> (get original "nodes")
                            (remove #(= node-id (get % "id")))
                            (mapv (fn [node]
                                    (update node "deps"
                                            #(into [] (comp (mapcat (fn [dep]
                                                                      (if (= node-id dep) leaves [dep])))
                                                            (distinct))
                                                   %)))))
             [validated nodes] (document/validate-dag-document
                                (assoc original "nodes" (into rewritten normalized))
                                max-nodes)]
         (when max-depth
           (let [depth (dag-depth nodes)]
             (when (> depth max-depth)
               (fail! (str "DAG depth " depth " exceeds maximum " max-depth)))))
         validated)))))

(defn activate!
  "Activate a reviewed bundle only when expected-parent remains the head.

  Effectful entry point: takes the injected `system` first and the RunStore
  second, matching `impl-dag.run-store`'s system-first API. The bundle
  verification and the manifest-level activation rules are pure over values;
  only the manifest publication goes through `run-store/with-transaction!`."
  ([system run-store bundle expected-parent]
   (activate! system run-store bundle expected-parent "forward" nil))
  ([system run-store bundle expected-parent direction]
   (activate! system run-store bundle expected-parent direction nil))
  ([system run-store bundle expected-parent direction reservation-id]
   (activate! system run-store bundle expected-parent direction reservation-id nil))
  ([system run-store bundle expected-parent direction reservation-id action-decision-id]
   (activate! system run-store bundle expected-parent direction reservation-id action-decision-id {}))
  ([system run-store bundle expected-parent direction reservation-id action-decision-id options]
  (when-not (map? bundle)
    (fail! "revision bundle must be an object"))
  (let [verified (verify-bundle bundle (true? (:yolo? options)))]
    (when-not (= (get bundle "id") (get bundle "digest") (get verified "id"))
      (fail! "revision bundle id or digest is invalid"))
    (when-not (= expected-parent (get verified "parent"))
      (fail! "revision bundle parent does not match expected parent"))
    (let [result
          (store/with-transaction!
           system
           run-store
           (fn [manifest commit!]
             (let [head (get manifest "active_revision")
                   id (get verified "id")
                   first-activation? (nil? head)
                   plan-reserved? (and first-activation?
                                       (some #(str/starts-with? (get % "id" "") "plan:")
                                             (get-in manifest ["directional_usage" "forward"] [])))
                   limits (get manifest "directional_limits" {})
                   max-nodes (get limits "max_nodes" 64)
                   max-depth (get limits "max_depth" 8)
                   [_ checked-nodes] (document/validate-dag-document (get verified "dag") max-nodes)
                   depth (dag-depth checked-nodes)]
               (when-not (= head expected-parent)
                 (fail! "active revision changed; parent compare-and-swap failed"))
               (when (> depth max-depth)
                 (fail! (str "DAG depth " depth " exceeds maximum " max-depth)))
               (when-not (contains? #{"forward" "backward"} direction)
                 (fail! "activation direction must be forward or backward"))
               (when (and (= direction "backward")
                          (not (some #(= reservation-id (get % "id"))
                                     (get-in manifest ["directional_usage" "backward"]))))
                 (fail! "backward activation requires its durable round reservation"))
               (when (seq (store/unresolved-attempts manifest))
                 (fail! "cannot activate while an attempt is unresolved"))
               (when (and (:resolve-pending-repair-id options)
                          (nil? (get manifest "pending_repair")))
                 (fail! "pending repair is no longer available"))
               (when-let [pending (get manifest "pending_repair")]
                 (when (or (not= "backward" direction)
                           (not= action-decision-id (get pending "action_decision_id"))
                           (not= (get pending "id") (:resolve-pending-repair-id options))
                           (not= expected-parent (get pending "expected_parent"))
                           (not= reservation-id (get pending "reservation_id"))
                           (not (same-repair-except-plan? (get pending "proposal") verified)))
                   (fail! "pending repair requires matching approved activation")))
               (when (some #(= id (get % "id")) (get manifest "revisions"))
                 (fail! "revision content is already present in history"))
               (let [manifest (if (and (= direction "forward") (not plan-reserved?))
                                (cond-> manifest
                                  (not (contains? limits "max_forward_rounds"))
                                  (assoc-in ["directional_limits" "max_forward_rounds"] 8))
                                manifest)
                     manifest (if (and (= direction "forward") (not plan-reserved?))
                                (store/reserve-directional-round-in-manifest
                                 run-store manifest "forward" (str "revision:" id))
                                manifest)
                     forward-reservation-id (str "revision:" id)
                     reserved? (or plan-reserved?
                                   (not= forward-reservation-id
                                         (get-in manifest ["directional_stop" "reservation_id"])))]
                 (if-not reserved?
                   (do (commit! manifest)
                       {:stop (get-in manifest ["directional_stop" "reason"]
                                      "forward_round_limit_reached")})
                   (let [next (-> manifest
                                  (cond-> (get manifest "pending_repair") (dissoc "pending_repair"))
                                  (update "revisions" (fnil conj []) (assoc verified "activated_parent" head
                                         "carried" (:carried (redispatch-plan/transition-plan manifest (some #(when (= head (get % "id")) %) (get manifest "revisions")) verified))))
                                  (assoc "active_revision" id))
                         next (store/bind-action-execution
                               run-store next action-decision-id
                               {"action" "repair" "revision_id" expected-parent
                                "failure_key" reservation-id}
                               id id)]
                     (commit! next)
                     {:active_revision id}))))))]
      (if-let [reason (:stop result)]
        (fail! reason)
        (:active_revision result))))
  ))

(defn checked-active
  "Return [bundle parsed-routing], checking the active entry's digest and review."
  [manifest]
  (when-let [id (get manifest "active_revision")]
    (let [matches (filter #(= id (get % "id")) (get manifest "revisions"))]
      (when-not (= 1 (count matches))
        (fail! "active revision is missing or duplicated in history"))
      (let [{:strs! [dag routing digest] :as entry} (first matches)
            verified (if (= {"kind" "yolo" "digest" id} (get entry "authorization"))
                       (verify-bundle entry true)
                       (build-bundle dag routing (get entry "review") (get entry "parent")))]
        (when-not (= id digest (get verified "id"))
          (fail! "active revision content failed integrity check"))
        [(cond-> verified
           (get entry "authorization") (assoc "authorization" (get entry "authorization")))
         (judgment/parse-routing routing (map #(get % "id") (get dag "nodes")))]))))

(defn active-bundle
  "The active revision's bundle (see `checked-active`), read under the
  manifest's publication lock through the injected system."
  [system run-store]
  (first (checked-active (store/load-manifest system run-store))))

(defn active
  "Return [bundle parsed-routing] for the active revision, or nil when no
  active revision exists or the manifest is absent/nil. Integrity failures
  still throw (as `checked-active` does)."
  [manifest]
  (when (map? manifest)
    (checked-active manifest)))

(defn require-active
  "Return [bundle parsed-routing] for the active revision, or throw an
  ex-info with a clear message when the manifest has no active revision."
  [manifest]
  (or (active manifest)
      (throw (ex-info "no active revision; the run must have an activated revision"
                      {:revision/error :missing-active
                       :manifest (select-keys manifest ["active_revision"])}))))

(defn active-id
  "Return the active revision id string from the manifest, or nil when no
  active revision exists."
  [manifest]
  (when (map? manifest)
    (get manifest "active_revision")))

(defn- resolve-active-entry
  "Return the raw revision map for the active revision id, or nil."
  [manifest]
  (when-let [active (active-id manifest)]
    (let [revisions (get manifest "revisions" [])
          matches (filterv #(= (get % "id") active) revisions)]
      (when (= 1 (count matches))
        (first matches)))))

(defn active-entry
  "Return the raw revision map for the active revision, or nil when no
  active revision exists or the manifest is absent/nil."
  [manifest]
  (when (map? manifest)
    (resolve-active-entry manifest)))
