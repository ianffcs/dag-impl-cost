(ns observability.scenario-test
  "OBS-08: integration test for the reproducible live end-to-end scenario.

  This test does NOT re-implement the scenario.  The single scenario
  implementation is `scripts/obs08_scenario.clj` (`obs08-scenario`), which is
  also what `mise run integration` runs.  This test exercises that one
  interface by launching it as a subprocess and asserting it exits 0 (the
  scenario exits NONZERO on any failed acceptance check).

  Requires `mise run infra-up` (cp-kafka 7.9.0 at localhost:9094,
  cp-schema-registry 7.9.0 at http://localhost:18081,
  postgres 17 at localhost:15432).

  Run with: clojure -M:dev:integration -m cognitect.test-runner -d test-integration"
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [observability.db :as db])
  (:import [java.util UUID]
           [java.util.concurrent TimeUnit]
           [org.apache.kafka.clients.admin AdminClient AdminClientConfig]))

(def bootstrap-servers "localhost:9094")
(def jdbc-url
  (or (System/getenv "OBS_JDBC_URL")
      "jdbc:postgresql://localhost:15432/dag_impl_cost_obs"))
(def jdbc-user (or (System/getenv "OBS_JDBC_USER") "dag_impl_cost_obs"))
(def jdbc-password (or (System/getenv "OBS_JDBC_PASSWORD") "dag_impl_cost_obs_dev"))

(defn- infra-reachable!
  "Throw with a clear message when the local stack is not reachable."
  []
  (let [admin (AdminClient/create
               (doto (java.util.Properties.)
                 (.put AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG bootstrap-servers)))]
    (try
      (-> admin (.describeCluster) (.nodes) (.get 10 TimeUnit/SECONDS))
      (finally (.close admin))))
  (let [ds (db/make-pool jdbc-url jdbc-user jdbc-password)]
    (try
      (with-open [conn (.getConnection ds)]
        (when-not (.isValid conn 5)
          (throw (RuntimeException. "connection not valid"))))
      (finally (.close ^java.lang.AutoCloseable ds)))))

(defn- handoff-evidence
  "Read the scenario handoff at `path` and parse the fenced `clojure` EDN
  block into the measured evidence map.  Returns nil when the file is absent
  or the block cannot be parsed."
  [path]
  (let [f (io/file path)]
    (when (.exists f)
      (let [text (slurp f)
            block (second (re-find #"(?s)```clojure\s*\n(.*?)\n```" text))]
        (when block
          (try (edn/read-string block) (catch Exception _ nil)))))))

(defn- recovery-proven?
  "True only when the parsed handoff `evidence` proves the deterministic
  recovery: `:passed?` true, no failures, and the `:evidence :restart` map
  carries MEASURED `:projected-before-stop` 0 (the pending event was NOT
  projected before the restart, under the share lock) and
  `:projected-after-restart` 1 (projected exactly once after the restart).

  An old handoff with before=1, or one missing the after value, returns false."
  [evidence]
  (and (map? evidence)
       (true? (:passed? evidence))
       (= [] (:failures evidence))
       (let [restart (get-in evidence [:evidence :restart])]
         (and (map? restart)
              (= 0 (:projected-before-stop restart))
              (= 1 (:projected-after-restart restart))))))

(deftest old-handoff-without-deterministic-recovery-is-rejected
  (testing "the strengthened recovery check rejects a pre-barrier handoff"
    (let [old-handoff
          "# OBS-08 live scenario handoff\n\nGenerated: 2026-11-13T10:00:00Z\n\n"
          old-handoff (str old-handoff
                           "```clojure\n"
                           "{:out-dir \"/tmp/x\",\n"
                           " :run-id \"00000000-0000-0000-0000-000000000000\",\n"
                           " :failures [],\n"
                           " :passed? true,\n"
                           " :evidence {:restart {:projected-before-stop 1}}}\n"
                           "```\n")
          f (io/file (str (System/getProperty "java.io.tmpdir")
                          "/obs08-old-handoff-" (subs (str (UUID/randomUUID)) 0 8) ".md"))]
      (spit f old-handoff)
      (let [evidence (handoff-evidence (str f))]
        (is (some? evidence) "the old handoff EDN must still parse")
        (is (false? (recovery-proven? evidence))
            "before=1 / missing after must be rejected")))))

(deftest live-scenario-exits-zero
  (testing "the single scenario implementation passes every acceptance check"
    (infra-reachable!)
    (let [out-dir (str (System/getProperty "java.io.tmpdir")
                       "/obs08-scenario-it-" (subs (str (UUID/randomUUID)) 0 8))
          pb (ProcessBuilder. ["clojure" "-Sdeps"
                               "{:paths [\"src\" \"resources\" \"scripts\"]}"
                               "-M:dev" "-m" "obs08-scenario" out-dir])
          _ (.redirectErrorStream pb true)
          log-file (io/file (str out-dir ".log"))
          _ (.mkdirs (.getParentFile log-file))
          _ (.redirectOutput pb log-file)
          process (.start pb)
          finished? (.waitFor process 20 TimeUnit/MINUTES)]
      (is finished? "the scenario must finish within the bounded timeout")
      (when-not finished? (.destroyForcibly process))
      (let [output (slurp log-file)]
        (is (zero? (.exitValue process))
            (str "scenario exited nonzero; see " log-file "\n"
                 (subs output (max 0 (- (count output) 4000)))))
        (is (.exists (io/file (str out-dir "/handoff.md")))
            "the scenario must write its handoff document")
        ;; Parse the MEASURED handoff EDN and assert the deterministic
        ;; recovery proof: the pending event was NOT projected before the
        ;; restart (0, under the share lock) and WAS projected exactly once
        ;; after the restart (1).  An old handoff with before=1, or one
        ;; missing the after value, must fail here.
        (let [evidence (handoff-evidence (str out-dir "/handoff.md"))]
          (is (some? evidence) "the handoff must contain a parseable clojure EDN block")
          (let [restart (get-in evidence [:evidence :restart])]
            (is (true? (:passed? evidence))
                (str "handoff :passed? must be true; failures=" (pr-str (:failures evidence))))
            (is (= [] (:failures evidence))
                (str "handoff :failures must be empty; got " (pr-str (:failures evidence))))
            (is (some? restart) "handoff must carry the :evidence :restart map")
            (is (= 0 (:projected-before-stop restart))
                (str "pending projection before restart must be 0 (deterministic "
                     "share-lock barrier); got " (:projected-before-stop restart)))
            (is (= 1 (:projected-after-restart restart))
                (str "pending projection after restart must be 1 (projected "
                     "exactly once); got " (:projected-after-restart restart)))
            (is (recovery-proven? evidence)
                "the handoff must prove the deterministic recovery barrier")))))))
