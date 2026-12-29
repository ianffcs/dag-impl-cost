(ns impl-dag.installer-test
  "OBS-19: installer tests — dry-run nonmutation, apply/verify, backups,
  and parity with the scripts/install_skills.py dry-run golden fixture."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.installer :as installer]
            [observability.fakes :as fakes])
  (:import [java.nio.file Files Path Paths]))

(def ^:private checkout-root
  ;; Walk up from this test file to the directory holding deps.edn.
  (let [cwd (Paths/get (System/getProperty "user.dir") (make-array String 0))]
    (loop [dir cwd]
      (if (Files/isRegularFile (.resolve dir "deps.edn") (make-array java.nio.file.LinkOption 0))
        (str dir)
        (recur (.getParent dir))))))

(defn- temp-home []
  (let [dir (Files/createTempDirectory "installer-home" (make-array java.nio.file.attribute.FileAttribute 0))]
    (str dir)))

(defn- run-install [home & [mode]]
  (let [report (installer/install {:home home
                                   :source checkout-root
                                   :apply (= mode :apply)
                                   :verify (= mode :verify)})]
    (if (string? report)
      (json/read-str report)
      report)))

(defn- snapshot [home]
  (->> (tree-seq #(Files/isDirectory (Paths/get (str %) (make-array String 0)) (make-array java.nio.file.LinkOption 0))
                 #(.listFiles ^java.io.File %)
                 (.toFile ^Path (Paths/get home (make-array String 0))))
       (map #(.getPath ^java.io.File %))
       sort
       set))

(deftest dry-run-matches-python-oracle-fixture
  (let [home (temp-home)
        before (snapshot home)
        report (run-install home)
        statuses (sort (distinct (map #(get % "status") (get report "targets"))))]
    (testing "dry-run: mode/ok/statuses and zero writes"
      (is (= "dry-run" (get report "mode")))
      (is (true? (get report "ok")))
      (is (= ["would-link"] statuses))
      (is (= (snapshot home) before) "dry run must not write inside home"))
    (testing "canonical source, five clients and runtime link"
      (is (= 7 (count (get report "targets"))))
      (is (some #(str/ends-with? % ".hermes/skills/impl-dag-opt-cost")
                (map #(get % "target") (get report "targets"))))
      (is (some #(str/ends-with? % ".kimi-code/impl-dag")
                (map #(get % "target") (get report "targets")))))))

(deftest apply-creates-links-and-verify-passes
  (let [home (temp-home)
        _ (run-install home :apply)
        report (run-install home :verify)
        statuses (set (map #(get % "status") (get report "targets")))]
    (is (= "verify" (get report "mode")))
    (is (true? (get report "ok")))
    (is (= #{"verified"} statuses))))

(deftest apply-is-idempotent
  (let [home (temp-home)
        first-run (run-install home :apply)
        second-run (run-install home :apply)]
    (is (every? #(= "linked" (get % "status")) (get first-run "targets")))
    (is (every? #(= "already-linked" (get % "status")) (get second-run "targets")))))

(deftest apply-backs-up-existing-targets
  (let [home (temp-home)
        target (Paths/get home (make-array String 0))
        target (.resolve target ".kimi-code/impl-dag")
        _ (do (Files/createDirectories (.getParent target) (make-array java.nio.file.attribute.FileAttribute 0))
              (Files/writeString target "existing\n" (make-array java.nio.file.OpenOption 0)))
        report (run-install home :apply)
        row (first (filter #(str/ends-with? (get % "target") ".kimi-code/impl-dag")
                           (get report "targets")))
        backup (get row "backup")]
    (is (= "backed-up-and-linked" (get row "status")))
    (is (some? backup))
    (is (= "existing\n" (Files/readString (Paths/get backup (make-array String 0))))
        "existing target content preserved under the backup root")
    (is (Files/isSymbolicLink target))
    (is (str/starts-with? backup
                          (str home "/.local/state/impl-dag/skill-backups/")))))

(deftest verify-fails-on-missing-links
  (let [home (temp-home)
        report (run-install home :verify)]
    (is (false? (get report "ok")))
    (is (every? #(= "mismatch" (get % "status")) (get report "targets")))))

(deftest invalid-source-is-rejected
  (let [home (temp-home)
        source (Files/createTempDirectory "bad-source" (make-array java.nio.file.attribute.FileAttribute 0))]
    (is (thrown-with-msg? Exception #"source is missing"
                          (installer/install {:home home
                                              :source (str source)})))))

(deftest cli-command-dry-run-prints-json
  (let [home (temp-home)
        out (java.io.StringWriter.)
        exit (binding [*out* out]
               (installer/command nil ["--home" home "--source" checkout-root]))
        report (json/read-str (str out))]
    (is (= 0 exit))
    (is (= "dry-run" (get report "mode")))
    (is (true? (get report "ok")))))

;; ---- a local .env next to the skill is the configuration of its CLI

(defn- source-with-env
  "A minimal packaged skill whose .env holds `text` (none when nil)."
  [text]
  (let [dir (Files/createTempDirectory "installer-source" (make-array java.nio.file.attribute.FileAttribute 0))
        put! (fn [path content]
               (let [f (.toFile (.resolve dir ^String path))]
                 (.mkdirs (.getParentFile f))
                 (spit f content)))]
    (put! "SKILL.md" "---\nname: impl-dag-opt-cost\n---\n")
    (doseq [path ["WORKFLOW.md" "bin/impl-dag" "lib/impl-dag.jar" "pricing.json"]] (put! path ""))
    (when text (put! ".env" text))
    (str dir)))

(deftest a-configuration-the-cli-cannot-load-is-not-installed
  (doseq [[text problem] [["IMPL_DAG_DECISION_BACKEND=laya\n"
                           "IMPL_DAG_DECISION_BACKEND must be one of jev, judgment, kev, openjev, got 'laya'"]
                          ["IMPL_DAG_PROVIDER_POLICY=cheapest\n" "IMPL_DAG_PROVIDER_POLICY must be one of"]
                          ["IMPL_DAG_MAX_NODES=many\n" "IMPL_DAG_MAX_NODES"]
                          ["IMPL_DAG_AGENT_CONFIG=not-json\n" "IMPL_DAG_AGENT_CONFIG"]
                          ["no equals sign\n" ".env"]]
          mode [[] ["--apply"] ["--verify"]]]
    (testing (str text mode)
      (let [home (temp-home)
            before (snapshot home)
            source (source-with-env text)
            out (java.io.StringWriter.)
            exit (binding [*out* out]
                   (installer/command nil (into ["--home" home "--source" source] mode)))
            report (json/read-str (str out))]
        (is (= 1 exit))
        (is (false? (get report "ok")))
        (is (str/includes? (str (get report "error")) problem))
        (is (str/includes? (str (get report "error")) (str source "/.env")))
        (is (= before (snapshot home)) "nothing was linked")))))

(deftest a-loadable-or-absent-configuration-is-installed
  (doseq [text [nil "" "IMPL_DAG_DECISION_BACKEND=judgment\nIMPL_DAG_PROVIDER_POLICY=deepinfra\nMAX_WALL_TIME=30m\n"]]
    (is (true? (get (installer/install {:home (temp-home) :source (source-with-env text) :apply true}) "ok")))))

;; ---- the source `.env` is read through the injected filesystem seam

(defn- source-without-env
  "A minimal packaged skill with NO real .env file on disk."
  []
  (source-with-env nil))

(defn- fake-fs-with-env
  "An in-memory FileSystem fake seeded with `content` at <source>/.env.
  Returns {:fake .. :log .. :env-path ..}."
  [source content opts]
  (let [env-path (str source "/.env")
        fake (fakes/fake-filesystem opts)]
    (when content
      (.write-atomic! ^observability.io.FileSystem (:filesystem fake) env-path content))
    {:fake fake
     :log #(fakes/effect-log fake)
     :env-path env-path}))

(deftest install-reads-source-env-through-the-injected-filesystem
  (let [source (source-without-env)
        {:keys [fake log env-path]} (fake-fs-with-env source "MAX_WALL_TIME=30m\n" {})
        report (installer/install {:home (temp-home) :source source
                                   :fs (:filesystem fake)})]
    (is (true? (get report "ok")))
    (is (some #(= [:exists env-path] %) (log))
        "the seam answered existence for the source .env")
    (is (some #(= [:read env-path] %) (log))
        "the .env content came from the injected filesystem, not the disk")))

(deftest install-refuses-a-malformed-seam-env
  (let [source (source-without-env)
        {:keys [fake env-path]} (fake-fs-with-env source "no equals sign\n" {})
        out (java.io.StringWriter.)
        exit (binding [*out* out]
               (installer/command {:fs (:filesystem fake)}
                                  ["--home" (temp-home) "--source" source "--apply"]))]
    (is (= 1 exit))
    (is (false? (get (json/read-str (str out)) "ok")))
    (is (str/includes? (str (get (json/read-str (str out)) "error")) env-path))
    (is (str/includes? (str (get (json/read-str (str out)) "error")) "malformed line, expected KEY=VALUE"))))

(deftest install-surfaces-an-injected-read-failure
  (let [source (source-without-env)
        {:keys [fake env-path]} (fake-fs-with-env source "MAX_WALL_TIME=30m\n"
                                                  {:fail-reads #{(str source "/.env")}})
        out (java.io.StringWriter.)
        exit (binding [*out* out]
               (installer/command {:fs (:filesystem fake)}
                                  ["--home" (temp-home) "--source" source]))]
    (is (= 1 exit))
    (let [report (json/read-str (str out))]
      (is (false? (get report "ok")))
      (is (str/includes? (str (get report "error")) env-path))
      (is (str/includes? (str (get report "error")) "simulated read failure")))))

(deftest the-package-does-not-ship-a-local-env
  (let [copies (filter #(str/starts-with? (str/trim %) "cp ")
                       (str/split-lines (slurp (str checkout-root "/scripts/package-skill.sh"))))]
    (is (seq copies))
    (is (not-any? #(re-find #"\s\.env(\s|$)|\s\.(\s|$)|\*" %) copies))))
