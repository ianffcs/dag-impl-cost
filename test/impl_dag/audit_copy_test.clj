(ns impl-dag.audit-copy-test
  "TM-11: checkpoints of append-only files and the comparison that locates a
  later change."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.audit-copy :as audit-copy]
            [impl-dag.cli :as cli]
            [impl-dag.ledger :as ledger]
            [observability.fakes :as fakes]
            [observability.filesystem :as filesystem]
            [observability.io :as io])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:private original "one\ntwo\nthree\nfour\n")

(defn- compared [later]
  (audit-copy/compare-text (audit-copy/checkpoint-text original) later))

(deftest running-hash-matches-an-independent-calculation
  (testing "h(n) = SHA-256(h(n-1) as hex, then the line), h(0) = SHA-256 of nothing"
    (is (= {"lines" 0
            "hash" "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
            "line_hashes" []}
           (audit-copy/checkpoint-text "")))
    ;; printf '%s%s' e3b0...b855 one | sha256
    (is (= "9ec0e58124f67be3d12fa26ca86ccd68dd873f61209d368ec91b9aba34fcf112"
           (get (audit-copy/checkpoint-text "one\n") "hash")))))

(deftest unchanged-text-verifies
  (is (= {"status" "ok" "lines" 4 "new_lines" 0} (compared original))))

(deftest appended-lines-are-accepted
  (is (= {"status" "ok" "lines" 4 "new_lines" 2} (compared (str original "five\nsix\n")))))

(deftest changes-are-located
  (doseq [[change later line]
          [["edited" "one\nTWO\nthree\nfour\n" 2]
           ["removed" "one\nthree\nfour\n" 2]
           ["removed, with appended lines restoring the count" "one\nthree\nfour\nfive\n" 2]
           ["reordered" "one\ntwo\nfour\nthree\n" 3]
           ["inserted" "zero\none\ntwo\nthree\nfour\n" 1]
           ["last line edited" "one\ntwo\nthree\nfour!\n" 4]
           ["carriage return added" "one\ntwo\r\nthree\nfour\n" 2]]]
    (testing change
      (is (= {"status" "changed" "lines" 4 "line" line} (compared later))))))

(deftest truncation-is-located
  (is (= {"status" "truncated" "lines" 4 "line" 3} (compared "one\ntwo\n")))
  (is (= {"status" "truncated" "lines" 4 "line" 1} (compared "")))
  (testing "a last line that lost its newline is no longer a whole record"
    (is (= {"status" "truncated" "lines" 4 "line" 4} (compared "one\ntwo\nthree\nfour")))))

(deftest unfinished-last-line-is-not-part-of-a-checkpoint
  (is (= (audit-copy/checkpoint-text original)
         (audit-copy/checkpoint-text (str original "half a rec")))))

;; ---------------------------------------------------------------------------
;; Commands
;; ---------------------------------------------------------------------------

(def ^:private now (java.time.Instant/parse "2026-12-24T12:00:00Z"))

(defn- fake-system [files]
  (let [{:keys [filesystem state]} (fakes/fake-filesystem)]
    (swap! state update :files merge files)
    {:state state
     :system {:fs filesystem
              :clock (reify io/Clock (now [_] now))
              :env {"IMPL_DAG_LEDGER" "/data/bet-ledger.jsonl"}}}))

(defn- run-cli [system & args]
  (let [out (java.io.StringWriter.)
        err (java.io.StringWriter.)
        exit (binding [*out* out *err* err] (cli/main (vec args) system))]
    {:exit exit :out (str out) :err (str err)}))

(def ^:private record "{\"feature_id\":\"private-feature\"}\n")

(deftest checkpoint-command-prints-hashes-counts-and-paths-only
  (let [{:keys [system state]} (fake-system {"/data/bet-ledger.jsonl" record
                                             "/run/outbox.jsonl" original})
        {:keys [exit out]} (run-cli system "audit-checkpoint"
                                    "--ledger" "/data/bet-ledger.jsonl" "--outbox" "/run")
        document (json/read-str out)]
    (is (= 0 exit))
    (is (= {"schema_version" "impl_dag_audit_checkpoint/v1"
            "created_at" "2026-12-24T12:00:00Z"}
           (dissoc document "files")))
    (is (= [["ledger" "/data/bet-ledger.jsonl" 1] ["outbox" "/run/outbox.jsonl" 4]]
           (map (juxt #(get % "kind") #(get % "path") #(get % "lines")) (get document "files"))))
    (is (every? #(= #{"kind" "path" "lines" "hash" "line_hashes"} (set (keys %)))
                (get document "files")))
    (is (every? #(re-matches #"[0-9a-f]{64}" %)
                (mapcat #(cons (get % "hash") (get % "line_hashes")) (get document "files"))))
    (is (not (str/includes? out "private-feature")))
    (is (empty? (:writes @state)) "nothing is written to the account")))

(deftest checkpoint-command-defaults-to-the-configured-files
  (let [{:keys [system]} (fake-system {"/data/bet-ledger.jsonl" record
                                       "/env-outbox/outbox.jsonl" original})
        paths #(map (fn [f] (get f "path")) (get (json/read-str (:out %)) "files"))]
    (is (= ["/data/bet-ledger.jsonl"] (paths (run-cli system "audit-checkpoint"))))
    (is (= ["/data/bet-ledger.jsonl" "/env-outbox/outbox.jsonl"]
           (paths (run-cli (assoc-in system [:env "OBS_OUTBOX_DIR"] "/env-outbox")
                           "audit-checkpoint"))))))

(deftest checkpoint-command-warns-about-an-unfinished-last-line
  (let [{:keys [system]} (fake-system {"/data/bet-ledger.jsonl" (str record "half")})
        {:keys [exit err]} (run-cli system "audit-checkpoint")]
    (is (= 0 exit))
    (is (str/includes? err "/data/bet-ledger.jsonl"))
    (is (str/includes? err "not covered"))))

(deftest checkpoint-command-rejects-a-missing-file
  (let [{:keys [system]} (fake-system {})
        {:keys [exit out err]} (run-cli system "audit-checkpoint")]
    (is (= 2 exit))
    (is (= "" out))
    (is (str/includes? err "/data/bet-ledger.jsonl"))))

(deftest verify-command-reports-each-file
  (let [{:keys [system state]} (fake-system {"/data/bet-ledger.jsonl" record
                                             "/run/outbox.jsonl" original})
        checkpoint (:out (run-cli system "audit-checkpoint"
                                  "--ledger" "/data/bet-ledger.jsonl" "--outbox" "/run"))
        verify #(run-cli system "audit-verify" "--checkpoint" "/copy.json")
        results #(get (json/read-str (:out %)) "files")]
    (swap! state assoc-in [:files "/copy.json"] checkpoint)
    (testing "unchanged, then appended"
      (is (= 0 (:exit (verify))))
      (swap! state update-in [:files "/run/outbox.jsonl"] str "five\n")
      (is (= 0 (:exit (verify)))))
    (testing "a change in one file is reported beside the unchanged one"
      (swap! state assoc-in [:files "/run/outbox.jsonl"] "one\nTWO\nthree\nfour\n")
      (let [result (verify)]
        (is (= 1 (:exit result)))
        (is (= [{"path" "/data/bet-ledger.jsonl" "status" "ok" "lines" 1 "new_lines" 0}
                {"path" "/run/outbox.jsonl" "status" "changed" "lines" 4 "line" 2}]
               (results result)))))
    (testing "a deleted file"
      (swap! state update :files dissoc "/run/outbox.jsonl")
      (let [result (verify)]
        (is (= 1 (:exit result)))
        (is (= {"path" "/run/outbox.jsonl" "status" "missing" "lines" 4}
               (second (results result))))))))

(deftest verify-command-rejects-an-unusable-checkpoint
  (let [{:keys [system state]} (fake-system {"/data/bet-ledger.jsonl" (str record record)})
        valid (json/read-str (:out (run-cli system "audit-checkpoint")))]
    (doseq [[why content]
            [["missing" nil]
             ["not JSON" "{"]
             ["other schema" (json/write-str (assoc valid "schema_version" "other/v1"))]
             ["no files" (json/write-str (assoc valid "files" []))]
             ["shortened hash list" (json/write-str (update-in valid ["files" 0 "line_hashes"] pop))]
             ["different final hash" (json/write-str (assoc-in valid ["files" 0 "hash"]
                                                               (str/join (repeat 64 "0"))))]]]
      (testing why
        (swap! state assoc-in [:files "/copy.json"] content)
        (let [{:keys [exit out err]} (run-cli system "audit-verify" "--checkpoint" "/copy.json")]
          (is (= 2 exit))
          (is (= "" out))
          (is (str/includes? err "/copy.json")))))))

(deftest reads-wait-for-the-writers-lock
  (let [dir (str (Files/createTempDirectory "audit-copy" (make-array FileAttribute 0)))
        fs (filesystem/real-filesystem)
        system {:fs fs :clock (reify io/Clock (now [_] now)) :env {}}]
    (try
      (doseq [[flag target path lock]
              [["--ledger" (str dir "/l.jsonl") (str dir "/l.jsonl") (str dir "/l.jsonl.lock")]
               ["--outbox" dir (str dir "/outbox.jsonl") (str dir "/outbox.lock")]]]
        (testing flag
          (spit path "one\nhalf")
          (let [handle (io/acquire-lock! fs (io/canonical-path fs lock))
                checkpoint (future (run-cli system "audit-checkpoint" flag target))]
            (try
              (is (= ::waiting (deref checkpoint 200 ::waiting)))
              (spit path " a record\n" :append true)
              (finally (io/release-lock! fs handle)))
            (is (= 2 (get-in (json/read-str (:out (deref checkpoint 10000 {:out "{}"})))
                             ["files" 0 "lines"]))))))
      (finally
        (doseq [f (reverse (file-seq (java.io.File. dir)))] (.delete ^java.io.File f))))))

(deftest ledger-appends-keep-an-earlier-checkpoint-valid
  (let [{:keys [system state]} (fake-system {})
        fs (:fs system)
        path "/data/bet-ledger.jsonl"]
    (ledger/append-if-absent fs path {"schema_version" 1 "feature_id" "a"})
    (swap! state assoc-in [:files "/copy.json"] (:out (run-cli system "audit-checkpoint")))
    (ledger/append-if-absent fs path {"schema_version" 1 "feature_id" "b"})
    (let [{:keys [exit out]} (run-cli system "audit-verify" "--checkpoint" "/copy.json")]
      (is (= 0 exit))
      (is (= 1 (get-in (json/read-str out) ["files" 0 "new_lines"]))))))
