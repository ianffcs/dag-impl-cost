(ns impl-dag.release-package-test
  "Hermetic tests for release packaging, verify-release guards, and mise/env
  release hygiene. Package archives are built from synthetic fixture checkouts
  so these tests never rebuild the uberjar or need external services."
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(def ^:private checkout-root
  (let [cwd (.toPath (io/file (System/getProperty "user.dir")))]
    (loop [dir cwd]
      (if (Files/isRegularFile (.resolve dir "deps.edn") (make-array java.nio.file.LinkOption 0))
        (str dir)
        (recur (.getParent dir))))))

(def ^:private made-dirs (atom []))

(defn- tmp-dir []
  (let [d (str (Files/createTempDirectory "releasepkg" (make-array FileAttribute 0)))]
    (swap! made-dirs conj d)
    d))

(defn- delete-tree! [path]
  (doseq [^java.io.File f (reverse (file-seq (io/file path)))]
    (.delete f)))

(use-fixtures :once
  (fn [f]
    (try
      (f)
      (finally
        (run! delete-tree! @made-dirs)
        (reset! made-dirs [])))))

(defn- write-file!
  ([path content] (write-file! path content false))
  ([path content executable?]
   (let [f (io/file path)]
     (.mkdirs (.getParentFile f))
     (spit f content)
     (when executable?
       (.setExecutable f true false))
     f)))

(defn- copy-real! [rel root]
  (let [src (io/file checkout-root rel)
        dst (io/file root rel)]
    (.mkdirs (.getParentFile dst))
    (io/copy src dst)
    (when (.canExecute src)
      (.setExecutable dst true false))
    dst))

(defn- run-sh
  ([dir & args]
   (apply shell/sh (concat ["sh"] (map str args) [:dir (str dir)]))))

(def ^:private public-docs
  ["worker-protocol.md" "omh.md" "architecture.md" "releasing.md"])

(defn- fake-checkout!
  "Create a synthetic checkout with all public release inputs and decoy
  local/private files that packaging must ignore."
  []
  (let [root (tmp-dir)]
    (doseq [rel ["scripts/package-skill.sh"
                 "scripts/native/capabilities.sh"
                 "scripts/native/impl-dag.capabilities"
                 "bin/impl-dag"
                 "scripts/install-skill.sh"]]
      (copy-real! rel root))
    (write-file! (io/file root "target/impl-dag.jar") "synthetic-jar")
    (doseq [f ["SKILL.md" "WORKFLOW.md" "pricing.json" "dag-template.html" ".env.example"
               "README.md" "LICENSE" "CONTRIBUTING.md" "SECURITY.md" "CHANGELOG.md"]]
      (write-file! (io/file root f) (str "fixture " f "\n")))
    (doseq [d public-docs]
      (write-file! (io/file root "docs" d) (str "public doc " d "\n")))
    (doseq [d ["judgment-kalman" "judgment-hmm" "judgment-particle-filter"
               "judgment-bayesian-changepoint"]]
      (write-file! (io/file root "subskills" d "SKILL.md") (str "subskill " d "\n")))
    (doseq [f ["dag.json" "routing.json" "dag-review.json" "README.md" "run.sh"]]
      (write-file! (io/file root "examples/standalone" f) (str "example " f "\n") (= f "run.sh")))
    (write-file! (io/file root "examples/standalone/workers/executor.py") "print('hi')\n")
    (write-file! (io/file root "examples/standalone/workers/__pycache__/executor.cpython-314.pyc") "bytecode")

    ;; Local/private decoys that must never enter the archive.
    (write-file! (io/file root ".env") "SMALL_ROUTER_URL=http://secret\n")
    (write-file! (io/file root ".env.local") "LOCAL=1\n")
    (write-file! (io/file root "OUT_DIR/run-1/status.json") "{}")
    (write-file! (io/file root "bet-ledger.jsonl") "{}\n")
    (write-file! (io/file root "bet-ledger.jsonl.lock") "")
    (write-file! (io/file root ".ai-factory/state.json") "{}")
    (write-file! (io/file root "docs/history/old.md") "internal history\n")
    (write-file! (io/file root "docs/plans/plan.md") "internal plan\n")
    (write-file! (io/file root "docs/architecture/0001-internal.md") "internal adr\n")
    root))

(defn- archive-members [archive]
  (let [{:keys [exit out err]} (shell/sh "tar" "-tzf" (str archive))]
    (is (zero? exit) (str "tar -tzf failed: " err))
    (set (str/split-lines (str/trim out)))))

(deftest package-script-cp-lines-are-safe
  (let [script (slurp (io/file checkout-root "scripts/package-skill.sh"))
        copies (filter #(str/starts-with? (str/trim %) "cp ") (str/split-lines script))]
    (is (seq copies))
    (is (not-any? #(re-find #"\s\.env(\s|$)|\s\.(\s|$)|\*" %) copies))))

(deftest portable-package-stages-public-assets-and-excludes-local-artifacts
  (let [root (fake-checkout!)
        {:keys [exit out err]} (run-sh root "scripts/package-skill.sh")
        archive (io/file root "target/impl-dag-opt-cost-portable.tar.gz")]
    (is (zero? exit) (str "package-skill failed: " err))
    (is (= (str archive) (last (str/split-lines (str/trim out))))
        "stdout contract: last line is the absolute archive path")
    (is (.isFile archive))
    (let [members (archive-members archive)
          prefix "impl-dag-opt-cost/"
          expected (map #(str prefix %) (concat
                                         ["README.md" "LICENSE" "CONTRIBUTING.md" "SECURITY.md" "CHANGELOG.md"
                                          "SKILL.md" "WORKFLOW.md" "pricing.json" "dag-template.html" ".env.example"
                                          "bin/impl-dag" "install.sh" "lib/impl-dag.jar"
                                          "lib/capabilities.sh" "lib/impl-dag.capabilities"
                                          "examples/standalone/dag.json" "examples/standalone/routing.json"
                                          "examples/standalone/run.sh" "examples/standalone/README.md"
                                          "examples/standalone/workers/executor.py"
                                          "subskills/judgment-kalman/SKILL.md"
                                          "subskills/judgment-hmm/SKILL.md"
                                          "subskills/judgment-particle-filter/SKILL.md"
                                          "subskills/judgment-bayesian-changepoint/SKILL.md"]
                                         (map #(str "docs/" %) public-docs)))]
      (doseq [entry expected]
        (is (contains? members entry) (str "missing archive member " entry)))
      (is (not-any? #(re-find #"(^|/)\.env$|OUT_DIR|bet-ledger|\.ai-factory|__pycache__|\.pyc$" %) members)
          "no local env, run output, ledger, or bytecode entries")
      (is (not-any? #(re-find #"docs/(history|plans|architecture)(/|$)" %) members)
          "internal doc directories stay out of the archive")
      (is (not (contains? members (str prefix "docs/observability.md")))))
    ;; Staging directories are cleaned up on exit.
    (is (empty? (filter #(and (.isDirectory ^java.io.File %)
                              (str/starts-with? (.getName ^java.io.File %) "skill-package."))
                        (file-seq (io/file root "target"))))
        "temporary skill-package staging directories removed")))

(deftest packaging-tolerates-concurrently-arriving-files
  (let [root (tmp-dir)]
    (doseq [rel ["scripts/package-skill.sh"
                 "scripts/native/capabilities.sh"
                 "scripts/native/impl-dag.capabilities"
                 "bin/impl-dag"
                 "scripts/install-skill.sh"]]
      (copy-real! rel root))
    (write-file! (io/file root "target/impl-dag.jar") "synthetic-jar")
    (doseq [f ["SKILL.md" "WORKFLOW.md" "pricing.json" "dag-template.html" ".env.example"]]
      (write-file! (io/file root f) f))

    ;; Phase 1: public docs and examples have not arrived yet.
    (let [{:keys [exit err]} (run-sh root "scripts/package-skill.sh")]
      (is (zero? exit) (str "partial-tree packaging failed: " err)))
    (let [members (archive-members (io/file root "target/impl-dag-opt-cost-portable.tar.gz"))]
      (is (contains? members "impl-dag-opt-cost/SKILL.md"))
      (is (not (contains? members "impl-dag-opt-cost/LICENSE"))))

    ;; Phase 2: late files arrive (including a new nested example helper) and a
    ;; repackage picks them up from a clean staging directory.
    (write-file! (io/file root "LICENSE") "MIT\n")
    (write-file! (io/file root "examples/standalone/subdir/late-worker.py") "# late\n")
    (write-file! (io/file root "docs/releasing.md") "# releasing\n")
    (let [{:keys [exit err]} (run-sh root "scripts/package-skill.sh")]
      (is (zero? exit) (str "repackage failed: " err)))
    (let [members (archive-members (io/file root "target/impl-dag-opt-cost-portable.tar.gz"))]
      (is (contains? members "impl-dag-opt-cost/LICENSE"))
      (is (contains? members "impl-dag-opt-cost/examples/standalone/subdir/late-worker.py"))
      (is (contains? members "impl-dag-opt-cost/docs/releasing.md")))))

(deftest verify-release-rejects-unsafe-or-incomplete-archives-before-smoke
  (let [root (fake-checkout!)
        script (io/file checkout-root "scripts/verify-release.sh")
        work (tmp-dir)
        {:keys [exit err]} (run-sh root "scripts/package-skill.sh")
        good (io/file root "target/impl-dag-opt-cost-portable.tar.gz")]
    (is (zero? exit) err)

    ;; Missing archive fails cleanly.
    (let [r (run-sh work script (str (io/file work "does-not-exist.tar.gz")))]
      (is (not (zero? (:exit r))))
      (is (str/includes? (:err r) "archive not found")))

    ;; Injecting .env or internal docs must fail hygiene checks.
    (doseq [[label rel-path content needle]
            [["local env" "impl-dag-opt-cost/.env" "X=1\n" "forbidden"]
             ["internal plan doc" "impl-dag-opt-cost/docs/plans/p.md" "x\n" "internal planning"]
             ["run output" "impl-dag-opt-cost/OUT_DIR/r.json" "{}\n" "forbidden"]]]
      (let [bad-dir (io/file work (str "bad-" (str/replace label #"\s" "-")))]
        (.mkdirs bad-dir)
        (let [{:keys [exit err]} (shell/sh "tar" "-xzf" (str good) "-C" (str bad-dir))]
          (is (zero? exit) err))
        (write-file! (io/file bad-dir rel-path) content)
        (let [tar-file (io/file work (str (str/replace label #"\s" "-") ".tar.gz"))]
          (shell/sh "tar" "--owner=0" "--group=0" "--numeric-owner" "-czf" (str tar-file) "-C" (str bad-dir) "impl-dag-opt-cost")
          (let [r (run-sh work script tar-file)]
            (is (not (zero? (:exit r))) label)
            (is (str/includes? (:err r) needle) (str label ": " (:err r)))))))

    ;; Removing a required public file (LICENSE) fails completeness check.
    (let [incomplete-dir (io/file work "incomplete")]
      (.mkdirs incomplete-dir)
      (let [{:keys [exit err]} (shell/sh "tar" "-xzf" (str good) "-C" (str incomplete-dir))]
        (is (zero? exit) err))
      (.delete (io/file incomplete-dir "impl-dag-opt-cost/LICENSE"))
      (let [tar-file (io/file work "incomplete.tar.gz")]
        (shell/sh "tar" "--owner=0" "--group=0" "--numeric-owner" "-czf" (str tar-file) "-C" (str incomplete-dir) "impl-dag-opt-cost")
        (let [r (run-sh work script tar-file)]
          (is (not (zero? (:exit r))))
          (is (str/includes? (:err r) "LICENSE")))))))

(deftest mise-tasks-and-env-and-gitignore-match-release-scope
  (let [mise (slurp (io/file checkout-root "mise.toml"))
        env-example (slurp (io/file checkout-root ".env.example"))
        env-obs (slurp (io/file checkout-root ".env.observability.example"))
        gitignore (slurp (io/file checkout-root ".gitignore"))]
    (testing "verify-release runs standalone checks, package, and smoke without observability"
      (is (str/includes? mise "[tasks.verify-release]"))
      (is (str/includes? mise "mise run test-standalone && mise run package-skill && sh scripts/verify-release.sh"))
      (let [task-block (second (re-find #"(?s)\[tasks\.verify-release\]\n(.*?)(?:\n\[|\z)" mise))]
        (is task-block)
        (is (not (re-find #"observability" (str/replace task-block #"(?m)^description = .*$" ""))))))

    (testing "existing cli/lint/build/native/observability tasks preserved"
      (doseq [task ["[tasks.test-cli]" "[tasks.lint]" "[tasks.build-jar]" "[tasks.package-skill]"
                    "[tasks.package-skill-native]" "[tasks.build-native]" "[tasks.test-observability]"
                    "[tasks.test-integration]" "[tasks.test-clojure]"]]
        (is (str/includes? mise task) task)))

    (testing "harness .env.example omits observability settings and points to separate file"
      (is (not (re-find #"(?m)^\s*#?\s*OBS_[A-Z_]+=" env-example)))
      (is (str/includes? env-example ".env.observability.example"))
      (is (str/includes? env-obs "OBS_BOOTSTRAP_SERVERS"))
      (is (str/includes? env-obs "OBS_JDBC_URL")))

    (testing "gitignore covers local run artifacts while keeping env examples trackable"
      (is (some #(contains? #{"/OUT_DIR/" "OUT_DIR/"} %) (str/split-lines gitignore)))
      (is (or (str/includes? gitignore "bet-ledger.jsonl.lock")
              (str/includes? gitignore "bet-ledger.jsonl*")))
      (is (str/includes? gitignore "!.env.example"))
      (is (str/includes? gitignore "!.env.observability.example")))))
