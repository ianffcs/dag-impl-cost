(ns observability.outbox-publisher-test
  "OBS-08: Focused regressions for acknowledged-contiguous-prefix outbox
  delivery and append-only sidecar quarantine.

  These tests exercise the checkpoint semantics directly:
  - a failed line stops progression (no leapfrogging) and is retried
  - restart replay publishes nothing already acknowledged
  - incomplete trailing lines are neither published nor checkpointed
  - UTF-8 multibyte line offsets checkpoint exactly
  - quarantine appends a sidecar poison record and leaves the outbox bytes
    byte-for-byte unchanged
  - a failed quarantine append leaves the line unacknowledged
  - transient/schema errors neither quarantine nor advance the offset"
  (:require [clojure.test :refer [deftest is testing]]
            [clojure.data.json :as json]
            [clojure.string :as str]
            [observability.events :as events]
            [observability.fakes :as fakes]
            [observability.io :as io-protocol]
            [observability.outbox-publisher :as outbox-publisher]
            [observability.outbox-reader :as reader])
  (:import [java.io File]
           [java.util UUID]))

;; ---------------------------------------------------------------------------
;; Helpers
;; ---------------------------------------------------------------------------

(defn- temp-dir
  "Create a temporary directory and return its path."
  []
  (let [path (.getPath (File. (System/getProperty "java.io.tmpdir")
                         (str "dag-impl-cost-outbox-test-" (UUID/randomUUID))))]
    (.mkdirs (File. path))
    path))

(defn- delete-dir
  "Recursively delete a directory."
  [path]
  (let [f (File. path)]
    (when (.exists f)
      (doseq [child (.listFiles f)]
        (if (.isDirectory child)
          (delete-dir (.getAbsolutePath child))
          (.delete child)))
      (.delete f))))

(defn- outbox-path
  "Return the canonical outbox path under a temp root."
  [root]
  (let [obs-dir (str root "/.observability")]
    (.mkdirs (File. obs-dir))
    (str obs-dir "/outbox.jsonl")))

(defn- valid-line-json
  "A valid stage-metric outbox line as a JSON string (no trailing newline)."
  [seq-num]
  (json/write-str {:schema_version 1
                   :event_id (str (UUID/randomUUID))
                   :fact_key (str "stage-metric:feat:node:exec:" seq-num)
                   :event_type "stage-metric:feat:node:exec"
                   :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                   :user_id "test-user"
                   :occurred_at "2026-11-13T19:10:21Z"
                   :sequence_number seq-num
                   :payload {"node_id" (str "node-" seq-num)
                             "stage" "exec"}}))

(defn- invalid-line-json
  "A permanently malformed outbox line (missing :fact_key) as JSON."
  [seq-num]
  (json/write-str {:schema_version 1
                   :event_id (str (UUID/randomUUID))
                   :event_type "stage-metric:feat:node:exec"
                   :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                   :user_id "test-user"
                   :occurred_at "2026-11-13T19:10:21Z"
                   :sequence_number seq-num
                   :payload {}}))

(defn- read-bytes
  "Read all bytes of a file."
  [path]
  (java.nio.file.Files/readAllBytes (.toPath (File. path))))

;; ===========================================================================
;; (a) first succeeds, second fails, third must not leapfrog
;; ===========================================================================

(deftest failed-line-stops-progression-no-leapfrog
  (testing "a failed line stops progression; later lines are not published and are retried next call"
    (let [root (temp-dir)
          path (outbox-path root)
          fake-store (fakes/fake-offset-store)
          ;; Fail exactly the 2nd publish call (line 2), succeed otherwise.
          pub (reify io-protocol/EventPublisher
                (publish! [_ _topic event]
                  (when (= "node-2" (:node_id (:payload event)))
                    (throw (Exception. "Connection refused: Timeout")))
                  :ok))]
      (try
        (spit path (str (valid-line-json 1) "\n"
                        (valid-line-json 2) "\n"
                        (valid-line-json 3) "\n"))
        (let [stats (outbox-publisher/publish-outbox! [root] fake-store pub)]
          ;; Only line 1 acknowledged; line 2 failed; line 3 must NOT leapfrog.
          (is (= 1 (:published stats)) "only the first line publishes")
          (is (= 0 (:quarantined stats)))
          (is (= 1 (:errors stats)) "the failing line counts as one error")
          ;; Checkpoint must sit at the end of line 1, not past line 3.
          (let [line-1-end (count (.getBytes (str (valid-line-json 1) "\n") "UTF-8"))]
            (is (= line-1-end (io-protocol/read-offset fake-store path))
                "checkpoint is the acknowledged prefix boundary")))
        (finally
          (delete-dir root))))))

(deftest next-call-retries-only-unacknowledged-lines
  (testing "the next call retries the failed line and the lines after it"
    (let [root (temp-dir)
          path (outbox-path root)
          fake-store (fakes/fake-offset-store)
          attempts (atom [])
          ;; Fail line 2 for the whole first call, then allow it.
          fail-line-2 (atom true)
          pub (reify io-protocol/EventPublisher
                (publish! [_ _topic event]
                  (let [node (:node_id (:payload event))]
                    (swap! attempts conj node)
                    (when (and @fail-line-2 (= "node-2" node))
                      (throw (Exception. "Connection refused: Timeout")))
                    :ok)))]
      (try
        (spit path (str (valid-line-json 1) "\n"
                        (valid-line-json 2) "\n"
                        (valid-line-json 3) "\n"))
        (let [stats1 (outbox-publisher/publish-outbox! [root] fake-store pub)]
          (is (= 1 (:published stats1)))
          (is (= 1 (:errors stats1))))
        (reset! fail-line-2 false)
        (reset! attempts [])
        (let [stats2 (outbox-publisher/publish-outbox! [root] fake-store pub)]
          (is (= 2 (:published stats2)) "lines 2 and 3 publish on retry")
          (is (= 0 (:errors stats2)))
          (is (= ["node-2" "node-3"] @attempts)
              "only the unacknowledged lines are retried, in order"))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; (b) restart replay with a pre-advanced acknowledged prefix
;; ===========================================================================

(deftest restart-replay-publishes-nothing-acknowledged
  (testing "restart with a pre-advanced prefix publishes nothing already acknowledged"
    (let [root (temp-dir)
          path (outbox-path root)
          fake-store (fakes/fake-offset-store)
          fake-pub (fakes/fake-publisher)]
      (try
        (spit path (str (valid-line-json 1) "\n"
                        (valid-line-json 2) "\n"
                        (valid-line-json 3) "\n"))
        ;; Simulate a prior run that acknowledged only line 1.
        (let [line-1-end (count (.getBytes (str (valid-line-json 1) "\n") "UTF-8"))]
          (io-protocol/write-offset! fake-store path line-1-end))
        (let [stats (outbox-publisher/publish-outbox!
                     [root] fake-store (:publisher fake-pub))]
          (is (= 2 (:published stats)) "only lines 2 and 3 publish")
          (is (= 0 (:quarantined stats)))
          (let [published (fakes/published fake-pub)]
            (is (= 2 (count published)))
            (is (= #{"node-2" "node-3"}
                   (set (map #(:node_id (:payload (:event %))) published)))
                "acknowledged line 1 is not re-published")))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; (c) incomplete trailing line
;; ===========================================================================

(deftest incomplete-trailing-line-not-published-nor-checkpointed
  (testing "an incomplete trailing line is neither published nor checkpointed"
    (let [root (temp-dir)
          path (outbox-path root)
          fake-store (fakes/fake-offset-store)
          fake-pub (fakes/fake-publisher)]
      (try
        (spit path (str (valid-line-json 1) "\n" "{\"schema_version\":1,\"event_id\":\"2"))
        (let [stats (outbox-publisher/publish-outbox!
                     [root] fake-store (:publisher fake-pub))]
          (is (= 1 (:published stats)))
          (is (= 0 (:errors stats)))
          (is (= 0 (:quarantined stats)))
          (let [line-1-end (count (.getBytes (str (valid-line-json 1) "\n") "UTF-8"))]
            (is (= line-1-end (io-protocol/read-offset fake-store path))
                "checkpoint stops at the last complete line")))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; (d) UTF-8 multibyte offsets
;; ===========================================================================

(deftest utf8-multibyte-offsets-checkpoint-exactly
  (testing "multibyte UTF-8 content checkpoints by byte position, decoded correctly"
    (let [root (temp-dir)
          path (outbox-path root)
          fake-store (fakes/fake-offset-store)
          fake-pub (fakes/fake-publisher)
          ;; A valid line whose payload carries multibyte UTF-8 content.
          ;; Written as raw UTF-8 bytes (not JSON-escaped) so byte length
          ;; genuinely exceeds character count.
          line-1 (json/write-str {:schema_version 1
                                  :event_id (str (UUID/randomUUID))
                                  :fact_key "stage-metric:feat:node:exec:1"
                                  :event_type "stage-metric:feat:node:exec"
                                  :run_id "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
                                  :user_id "test-user"
                                  :occurred_at "2026-11-13T19:10:21Z"
                                  :sequence_number 1
                                  :payload {"node_id" "nó-1-日本語-é"}}
                                 :escape-unicode false)
          line-2 (valid-line-json 2)]
      (try
        (with-open [out (java.io.FileOutputStream. path)]
          (.write out (.getBytes (str line-1 "\n" line-2 "\n") "UTF-8")))
        (let [stats (outbox-publisher/publish-outbox!
                     [root] fake-store (:publisher fake-pub))]
          (is (= 2 (:published stats)))
          (is (= 0 (:errors stats)))
          ;; Byte length of line-1 + newline (NOT character count).
          (let [line-1-bytes (count (.getBytes (str line-1 "\n") "UTF-8"))
                line-2-bytes (count (.getBytes (str line-2 "\n") "UTF-8"))]
            (is (> line-1-bytes (count (str line-1 "\n")))
                "sanity: byte length exceeds character count for multibyte content")
            (is (= (+ line-1-bytes line-2-bytes)
                   (io-protocol/read-offset fake-store path))
                "final checkpoint equals total byte length"))
          ;; Decoded content is correct.
          (let [published (fakes/published fake-pub)
                first-event (:event (first published))]
            (is (= "nó-1-日本語-é" (:node_id (:payload first-event)))
                "multibyte payload decodes correctly")))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; (e) quarantine appends a sidecar record; outbox bytes unchanged
;; ===========================================================================

(deftest quarantine-appends-sidecar-and-leaves-outbox-unchanged
  (testing "quarantine appends a sidecar poison record, then checkpoints; outbox bytes unchanged"
    (let [root (temp-dir)
          path (outbox-path root)
          fake-store (fakes/fake-offset-store)
          fake-pub (fakes/fake-publisher)]
      (try
        (spit path (str (invalid-line-json 1) "\n" (valid-line-json 2) "\n"))
        (let [before (read-bytes path)
              stats (outbox-publisher/publish-outbox!
                     [root] fake-store (:publisher fake-pub))]
          (is (= 1 (:quarantined stats)))
          (is (= 1 (:published stats)) "the valid line after the quarantined one still publishes")
          (is (= 0 (:errors stats)))
          ;; Sidecar poison record exists with offset and reason.
          (let [qpath (events/quarantine-path path)
                qfile (File. qpath)]
            (is (.exists qfile) "quarantine sidecar file exists")
            (let [qline (json/read-str (first (str/split-lines (slurp qpath)))
                                       :key-fn keyword)]
              (is (= 0 (:offset qline)) "quarantine records the line's byte offset")
              (is (contains? qline :errors) "quarantine records the reason")
              (is (contains? qline :line))))
          ;; The original outbox file is byte-for-byte unchanged.
          (is (= (seq before) (seq (read-bytes path)))
              "original append-only outbox bytes are unchanged"))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; (f) failed quarantine append leaves the line unacknowledged
;; ===========================================================================

(deftest failed-quarantine-append-does-not-checkpoint
  (testing "when the quarantine append fails, the line is not checkpointed and is retried"
    (let [root (temp-dir)
          path (outbox-path root)
          fake-store (fakes/fake-offset-store)
          fake-pub (fakes/fake-publisher)]
      (try
        (spit path (str (invalid-line-json 1) "\n"))
        ;; Block the quarantine append by placing a directory at its path.
        (let [qpath (events/quarantine-path path)]
          (.mkdirs (File. qpath))
          (let [stats (outbox-publisher/publish-outbox!
                       [root] fake-store (:publisher fake-pub))]
            (is (= 0 (:quarantined stats)))
            (is (= 1 (:errors stats)))
            (is (nil? (io-protocol/read-offset fake-store path))
                "line stays unacknowledged when quarantine append fails"))
          ;; Remove the blocker: the line is retried and now quarantines.
          (.delete (File. qpath))
          (let [stats2 (outbox-publisher/publish-outbox!
                        [root] fake-store (:publisher fake-pub))]
            (is (= 1 (:quarantined stats2)) "line is retried and quarantined")
            (is (some? (io-protocol/read-offset fake-store path))
                "checkpoint advances once quarantine succeeds")))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; (g) transient/schema error does not quarantine and does not advance
;; ===========================================================================

(deftest transient-error-no-quarantine-no-advance
  (testing "a transient error neither quarantines nor advances past the failing line"
    (let [root (temp-dir)
          path (outbox-path root)
          fake-store (fakes/fake-offset-store)
          ;; Always fails with a transient error (retries exhaust).
          pub (reify io-protocol/EventPublisher
                (publish! [_ _topic _event]
                  (throw (Exception. "Connection refused: Timeout"))))]
      (try
        (spit path (str (valid-line-json 1) "\n" (valid-line-json 2) "\n"))
        (let [stats (outbox-publisher/publish-outbox! [root] fake-store pub)]
          (is (= 0 (:published stats)))
          (is (= 0 (:quarantined stats)) "transient errors are not quarantined")
          (is (= 1 (:errors stats)) "processing stops at the first failing line")
          (is (nil? (io-protocol/read-offset fake-store path))
              "offset does not advance on a transient failure")
          (is (not (.exists (File. (events/quarantine-path path))))
              "no quarantine sidecar is created for a transient error"))
        (finally
          (delete-dir root))))))

(deftest schema-error-no-quarantine-no-advance
  (testing "a schema rejection neither quarantines nor advances past the failing line"
    (let [root (temp-dir)
          path (outbox-path root)
          fake-store (fakes/fake-offset-store)
          pub (reify io-protocol/EventPublisher
                (publish! [_ _topic _event]
                  (throw (Exception. "Schema being registered is incompatible: 409"))))]
      (try
        (spit path (str (valid-line-json 1) "\n" (valid-line-json 2) "\n"))
        (let [stats (outbox-publisher/publish-outbox! [root] fake-store pub)]
          (is (= 0 (:published stats)))
          (is (= 0 (:quarantined stats)) "schema rejections are not quarantined")
          (is (= 1 (:errors stats)))
          (is (nil? (io-protocol/read-offset fake-store path))
              "offset does not advance on a schema rejection")
          (is (not (.exists (File. (events/quarantine-path path))))
              "no quarantine sidecar is created for a schema rejection"))
        (finally
          (delete-dir root))))))

;; ===========================================================================
;; reader offset contract (supports the publisher's per-line checkpointing)
;; ===========================================================================

(deftest read-complete-lines-with-offsets-reports-per-line-offsets
  (testing "each entry carries exact start/end byte offsets; partial trailing line excluded"
    (let [root (temp-dir)
          path (str root "/lines.jsonl")
          l1 "alpha\n"
          l2 "béta\n"] ;; multibyte: é is 2 bytes
      (try
        (spit path (str l1 l2 "partial"))
        (let [[entries next-offset] (reader/read-complete-lines-with-offsets path 0)
              l1-bytes (count (.getBytes l1 "UTF-8"))
              l2-bytes (count (.getBytes l2 "UTF-8"))]
          (is (= 2 (count entries)))
          (is (= {:line "alpha" :start 0 :end l1-bytes} (first entries)))
          (is (= {:line "béta" :start l1-bytes :end (+ l1-bytes l2-bytes)} (second entries)))
          (is (= (+ l1-bytes l2-bytes) next-offset)
              "next-offset stops before the partial trailing line"))
        (finally
          (delete-dir root))))))

(deftest read-complete-lines-with-offsets-empty-and-past-eof
  (testing "empty file and offset past EOF return no entries and echo the offset"
    (let [root (temp-dir)
          path (str root "/empty.jsonl")]
      (try
        (spit path "")
        (is (= [[] 0] (reader/read-complete-lines-with-offsets path 0)))
        (spit path "one\n")
        (is (= [[] 1000] (reader/read-complete-lines-with-offsets path 1000)))
        (finally
          (delete-dir root))))))
