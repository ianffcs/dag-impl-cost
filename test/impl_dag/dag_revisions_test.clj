(ns impl-dag.dag-revisions-test
  (:require [clojure.java.io :as jio]
            [clojure.test :refer [deftest is]]
            [impl-dag.judgment :as judgment]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]
            [impl-dag.scripted-agent :as test-fs]
            [impl-dag.system :as system]))

(def ^:private dag {"nodes" [{"id" "a" "brief" "🦫 / Café" "writes" ["src/a"]}]})

(def ^:private routing
  {"dispatch_mode" "parallel" "verification_model" "verifier"
   "decisions" {"a" {"needs_plan" false "exec_model" "exec"
                     "time_estimates" {"cost" 15 "fast" 5}
                     "cost_estimate" {"status" "estimated" "usd" 1e-7 "basis" "test"}}}})

;; Produced by dag_revisions.digest in the Python compatibility oracle.
(def ^:private legacy-id "a3263a57a351fe518a22465ea19f81400a033200c23f556d631da17a75c78f60")

(defn- review [document route]
  {"decision" "accept" "digest" (revisions/digest document route)})

(defn- bundle [document route parent]
  (revisions/build-bundle document route (review document route) parent))

(deftest canonical-bytes-match-the-oracle
  (is (= legacy-id (revisions/digest dag routing)))
  (is (= "3235e786716dbbaf25e2098dd343867a29fc600dc64dbcb10bc73581bcb63644"
         (revisions/digest {"\ue000" -0.0 "𐀀" 1.0e23 "url" "https://example.com/\u2028"
                            "float" 5e-324} {})))
  (is (= "b60f9bbfb531df6c2b9e3038a387b5aa6dfaae2c8ba8761b284b8c4701900c2c"
         (revisions/digest {"power-of-two" (Math/scalb 1.0 (int -1017))} {})))
  (let [review {"decision" "accept" "digest" legacy-id}]
    (is (= legacy-id (get (revisions/build-bundle dag routing review) "id")))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"review digest does not match"
                         (revisions/build-bundle dag (assoc routing "verification_model" "other") review)))))

(deftest existing-python-manifest-loads-and-checks
  (let [s (store/run-store (system/make-system) (test-fs/temp-dir))
        system (:system s)]
    ;; This snapshot has the old writer's raw topology, numeric format and
    ;; escape sequences. Validation must preserve the source bytes' digest.
    (spit (jio/file (:manifest-path s))
          (str "{\"schema_version\": 1, \"feature_id\": null, \"active_revision\":\"" legacy-id
               "\",\"accepted\":{},\"attempts\":{},\"verification\":{},\"revisions\":[{\"id\":\"" legacy-id
               "\",\"digest\":\"" legacy-id "\",\"parent\":null,\"activated_parent\":null,"
               "\"dag\":{\"nodes\":[{\"id\":\"a\",\"brief\":\"\\ud83e\\uddab / Caf\\u00e9\",\"writes\":[\"src/a\"]}]},"
               "\"routing\":{\"dispatch_mode\":\"parallel\",\"verification_model\":\"verifier\",\"decisions\":{\"a\":{"
               "\"needs_plan\":false,\"exec_model\":\"exec\",\"time_estimates\":{\"cost\":15,\"fast\":5},"
               "\"cost_estimate\":{\"status\":\"estimated\",\"usd\":1e-07,\"basis\":\"test\"}}}},"
               "\"review\":{\"decision\":\"accept\",\"digest\":\"" legacy-id "\"}}]}\n"))
    (let [manifest (store/load-manifest system s)
          [active parsed] (revisions/checked-active manifest)]
      (is (= legacy-id (get active "id")))
      (is (= dag (get active "dag")))
      (is (= "verifier" (judgment/verification-model parsed)))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"missing or duplicated"
                            (revisions/checked-active (update manifest "revisions" into (get manifest "revisions"))))))))

(deftest concurrent-activation-commits-one-valid-head
  (let [s (store/run-store (system/make-system) (test-fs/temp-dir))
        system (:system s)
        _ (revisions/activate! system s (bundle dag routing nil) nil)
        candidates (map #(bundle (assoc-in dag ["nodes" 0 "brief"] %) routing legacy-id)
                        ["replacement one" "replacement two"])
        start (promise)
        workers (mapv (fn [candidate]
                        (future
                          @start
                          (try
                            [:success (revisions/activate! system s candidate legacy-id)]
                            (catch clojure.lang.ExceptionInfo exc [:error (ex-message exc)]))))
                      candidates)]
    (deliver start true)
    (let [results (mapv #(deref % 3000 [:timeout]) workers)
          manifest (store/load-manifest system (store/run-store system (:out-dir s)))]
      (is (= #{:success :error} (set (map first results))))
      (is (= 2 (count (get manifest "revisions"))))
      (is (= (second (first (filter #(= :success (first %)) results)))
             (get (first (revisions/checked-active manifest)) "id"))))
    (let [head (get (store/load-manifest system s) "active_revision")]
      (store/begin-attempt! system s "a" head {} "exec")
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"attempt is unresolved"
                            (revisions/activate! system s (bundle dag routing head) head))))))

(deftest yolo-authorization-is-distinct-from-semantic-review
  (let [s (store/run-store (system/make-system) (test-fs/temp-dir))
        system (:system s)
        candidate (revisions/authorize-yolo dag routing nil)]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"explicit activation authorization"
                          (revisions/activate! system s candidate nil)))
    (let [id (revisions/activate! system s candidate nil "forward" nil nil {:yolo? true})
          [active _] (revisions/checked-active (store/load-manifest system s))]
      (is (= (get candidate "id") id))
      (is (nil? (get active "review")))
      (is (= {"kind" "yolo" "digest" id} (get active "authorization"))))))

(deftest refused-parent-cas-leaves-durable-state-unchanged-and-releases-lock
  (let [s (store/run-store (system/make-system) (test-fs/temp-dir))
        system (:system s)
        head (revisions/activate! system s (bundle dag routing nil) nil)
        before (store/load-manifest system s)
        stale (bundle (assoc-in dag ["nodes" 0 "brief"] "changed") routing nil)]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"parent compare-and-swap failed"
                          (revisions/activate! system s stale nil)))
    (is (= before (store/load-manifest system s))
        "a refused activation commits nothing")
    (is (= head (get (store/load-manifest system s) "active_revision")))
    ;; The publication lock was released: a fresh store opens the same
    ;; directory and an activation against the real head succeeds.
    (let [reopened (store/run-store system (:out-dir s))]
      (is (= (revisions/digest (assoc-in dag ["nodes" 0 "brief"] "changed") routing)
             (revisions/activate! system reopened
                                  (bundle (assoc-in dag ["nodes" 0 "brief"] "changed") routing head)
                                  head))))))

(deftest forward-round-stop-commits-the-stop-record-and-releases-lock
  (let [s (store/run-store (system/make-system) (test-fs/temp-dir))
        system (:system s)
        _ (store/update! system s #(assoc-in % ["directional_limits" "max_forward_rounds"] 0))
        before (store/load-manifest system s)]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"forward_round_limit_reached"
                          (revisions/activate! system s (bundle dag routing nil) nil)))
    (let [after (store/load-manifest system s)]
      (is (= {"direction" "forward"
              "reason" "forward_round_limit_reached"
              "reservation_id" (str "revision:" legacy-id)}
             (get after "directional_stop"))
          "the exhaustion stop is durable, exactly as reserved")
      (is (= (get before "active_revision") (get after "active_revision")))
      (is (empty? (get after "revisions")))
      (is (empty? (get after "attempts"))))
    ;; Raising the cap afterwards succeeds: the lock was not left held.
    (store/update! system s #(assoc-in % ["directional_limits" "max_forward_rounds"] 1))
    (is (= legacy-id (revisions/activate! system s (bundle dag routing nil) nil)))))

(deftest split-keeps-entry-gates-and-all-leaf-replacements
  (let [source {"nodes" [{"id" "input" "brief" "entry"}
                        {"id" "old" "brief" "replaced" "deps" ["input"]}
                        {"id" "next" "brief" "consumer" "deps" ["old"]}]}
        children [{"id" "partial" "brief" "intermediate"}
                  {"id" "result" "brief" "first exit" "deps" ["partial"]}
                  {"id" "secondary" "brief" "second exit"}]
        result (revisions/split-dag source "old" children)
        deps (into {} (map (juxt #(get % "id") #(get % "deps"))) (get result "nodes"))]
    (is (= {"input" [] "partial" ["input"] "result" ["input" "partial"]
            "secondary" ["input"] "next" ["result" "secondary"]}
           deps))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"depth 4 exceeds maximum 3"
                          (revisions/split-dag source "old" children {:max-depth 3})))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"DAG has 5 nodes"
                          (revisions/split-dag source "old" children {:max-nodes 4})))))

;; ---------------------------------------------------------------------------
;; active, require-active, active-id

(deftest active-returns-nil-without-manifest
  (is (nil? (revisions/active nil)))
  (is (nil? (revisions/active {})))
  (is (nil? (revisions/active {"active_revision" nil}))))

(deftest active-returns-bundle-when-present
  (let [s (store/run-store (system/make-system) (test-fs/temp-dir))
        system (:system s)
        _ (revisions/activate! system s (bundle dag routing nil) nil)
        manifest (store/load-manifest system s)
        result (revisions/active manifest)]
    (is (vector? result))
    (is (= 2 (count result)))
    (is (= legacy-id (get (first result) "id")))
    (is (map? (second result))))) ; parsed routing is a map

(deftest active-throws-for-corrupt-active
  (let [s (store/run-store (system/make-system) (test-fs/temp-dir))
        system (:system s)
        _ (revisions/activate! system s (bundle dag routing nil) nil)
        manifest (store/load-manifest system s)
        ;; Corrupt the active revision id to point at a non-existent entry
        corrupt (assoc manifest "active_revision" "nonexistent")]
    (is (thrown? Exception (revisions/active corrupt)))))

(deftest require-active-throws-without-active
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"no active revision"
                        (revisions/require-active nil)))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #"no active revision"
                        (revisions/require-active {}))))

(deftest require-active-returns-bundle-when-present
  (let [s (store/run-store (system/make-system) (test-fs/temp-dir))
        system (:system s)
        _ (revisions/activate! system s (bundle dag routing nil) nil)
        manifest (store/load-manifest system s)
        result (revisions/require-active manifest)]
    (is (vector? result))
    (is (= legacy-id (get (first result) "id")))))

(deftest active-id-returns-nil-without-manifest
  (is (nil? (revisions/active-id nil)))
  (is (nil? (revisions/active-id {}))))

(deftest active-id-returns-id-when-present
  (let [s (store/run-store (system/make-system) (test-fs/temp-dir))
        system (:system s)
        _ (revisions/activate! system s (bundle dag routing nil) nil)
        manifest (store/load-manifest system s)]
    (is (= legacy-id (revisions/active-id manifest)))))

;; ---------------------------------------------------------------------------
;; :strs! document-seam guards (Clojure 1.13)
;; ---------------------------------------------------------------------------

(deftest checked-active-rejects-entry-without-dag
  (is (thrown-with-msg? java.lang.IllegalArgumentException #"Missing required key"
                        (revisions/checked-active
                         {"active_revision" "x"
                          "revisions" [{"id" "x" "routing" {} "digest" "d"}]}))))

(deftest checked-active-rejects-entry-without-routing
  (is (thrown-with-msg? java.lang.IllegalArgumentException #"Missing required key"
                        (revisions/checked-active
                         {"active_revision" "x"
                          "revisions" [{"id" "x" "dag" {} "digest" "d"}]}))))

(deftest checked-active-rejects-entry-without-digest
  (is (thrown-with-msg? java.lang.IllegalArgumentException #"Missing required key"
                        (revisions/checked-active
                         {"active_revision" "x"
                          "revisions" [{"id" "x" "dag" {} "routing" {}}]}))))

;; ---------------------------------------------------------------------------
;; sha256-hex tests
;; ---------------------------------------------------------------------------

(deftest sha256-hex-uses-lowercase-utf8-content-identity
  (is (= "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
         (revisions/sha256-hex "abc")))
  (is (= "a36d0b22783c5fac3141df5bd7c0cd4c58abfaf8e2eff196ff3043226d66fbb1"
         (revisions/sha256-hex "αβγ"))))  ; Greek letters to test UTF-8 encoding
