(ns impl-dag.config-test
  "Stage 1 of the configuration architecture: impl-dag.config owns config-file
  parsing (.env grammar with Python-parity errors, .properties via
  java.util.Properties) and system-first loading with shell-over-file
  precedence.  Pure parser tests here are filesystem-free; loader tests use
  the injected in-memory fake filesystem (no with-redefs, no ambient I/O)."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.config :as config]
            [impl-dag.errors :as errors]
            [observability.fakes :as fakes]))

;; ---------------------------------------------------------------------------
;; Pure .env parser — grammar and exact errors (filesystem-free).
;; ---------------------------------------------------------------------------

(deftest parse-env-grammar
  (let [text (str "\n# comment\nFOO=bar\nexport BAZ=qux\n"
                  "QUOTED=\"hello world\"\nSINGLE='a b'\n"
                  "TRAILING=value # comment\nHASH_IN=\"a # b\"\nEMPTY=\n")]
    (is (= {"FOO" "bar" "BAZ" "qux" "QUOTED" "hello world" "SINGLE" "a b"
            "TRAILING" "value" "HASH_IN" "a # b" "EMPTY" ""}
           (config/parse-env text "x.env"))))
  (testing "inline comments and tabs after export"
    (is (= {"A" "b" "C" "d"}
           (config/parse-env "export A=\"b\"  # note\nexport\tC='d'\n" "x.env")))))

(deftest parse-env-errors-are-python-parity
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"malformed line, expected KEY=VALUE \(f\.env:1\)"
                        (config/parse-env "not a line" "f.env")))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"malformed line, expected KEY=VALUE \(f\.env:2\)"
                        (config/parse-env "A=1\nB" "f.env")))
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"unterminated or trailing text after quote \(f\.env:1\)"
                        (config/parse-env "X='unterminated" "f.env")))
  (testing "the raised error is the port's FeatureRunError base type"
    (is (errors/feature-run-error?
         (try (config/parse-env "bad" "f.env")
              (catch clojure.lang.ExceptionInfo e e))))))

;; ---------------------------------------------------------------------------
;; Pure .properties parser — separators, escapes, Unicode (filesystem-free).
;; ---------------------------------------------------------------------------

(deftest parse-properties-separators
  (testing "=, :, and whitespace separators all work"
    (is (= {"a" "1" "b" "2" "c" "3"}
           (config/parse-properties "a=1\nb:2\nc 3\n" "x.properties"))))
  (testing "leading whitespace is skipped; trailing whitespace is kept"
    (is (= {"a" "b  "}
           (config/parse-properties "  a  =  b  \n" "x.properties"))))
  (testing "the first separator wins; later ones stay in the value"
    (is (= {"url" "http://example/x=y"}
           (config/parse-properties "url=http://example/x=y\n" "x.properties")))))

(deftest parse-properties-escapes
  (testing "standard escapes: \\t \\n \\\\ and escaped separators"
    (is (= {"tab" "a\tb" "nl" "a\nb" "bs" "a\\b" "eq" "a=b" "colon" "a:b"
            "sp" "a b"}
           (config/parse-properties "tab=a\\tb\nnl=a\\nb\nbs=a\\\\b\neq=a\\=b\ncolon=a\\:b\nsp=a\\ b\n"
                                    "x.properties"))))
  (testing "a trailing backslash continues the value on the next line"
    (is (= {"cont" "onetwo"}
           (config/parse-properties "cont=one\\\n  two\n" "x.properties")))))

(deftest parse-properties-unicode
  (testing "literal non-ASCII characters pass through"
    (is (= {"uni" "café"}
           (config/parse-properties "uni=café\n" "x.properties"))))
  (testing "\\uxxxx escapes decode to the same characters"
    (is (= {"uni" "café" "AA" "x"}
           (config/parse-properties "uni=caf\\u00e9\n\\u0041A=x\n" "x.properties")))))

(deftest parse-properties-comments-blanks-and-empty-values
  (is (= {"a" "1" "b" "2" "noval" ""}
         (config/parse-properties "# hash comment\n! bang comment\n\na=1\n\nb : 2\nnoval\n"
                                  "x.properties"))))

(deftest parse-properties-malformed-input
  (testing "a malformed \\uxxxx escape raises a FeatureRunError naming the label"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"malformed properties input \(bad\.properties: Malformed \\uxxxx encoding\.\)"
                          (config/parse-properties "bad=\\uZZZZ\n" "bad.properties"))))
  (testing "the raised error is the port's FeatureRunError base type"
    (is (errors/feature-run-error?
         (try (config/parse-properties "bad=\\u12\n" "bad.properties")
              (catch clojure.lang.ExceptionInfo e e))))))

;; ---------------------------------------------------------------------------
;; System-first load-config — selection, precedence, missing files, effects.
;; ---------------------------------------------------------------------------

(defn- fake-system
  "A system over the in-memory fake filesystem, seeded with
  {path content} writes.  Returns {:system .. :state .. :log-fn}."
  ([env writes] (fake-system env writes nil))
  ([env writes opts]
   (let [{:keys [filesystem state] :as fake} (fakes/fake-filesystem opts)]
     (doseq [[path content] writes]
       (.write-atomic! ^observability.io.FileSystem filesystem path content))
     {:system {:env env :fs filesystem}
      :state state
      :log-fn #(fakes/effect-log fake)})))

(deftest load-config-shell-over-file-precedence
  (let [{:keys [system]} (fake-system {"MAX_WALL_TIME" "30m" "IMPL_DAG_ENV_FILE" "/cfg/app.env"}
                                      {"/cfg/app.env" "MAX_WALL_TIME=5m\nIMPL_DAG_PRICING=/file/p.json\n"})
        loaded (config/load-config system)]
    (is (= "30m" (get (:env loaded) "MAX_WALL_TIME"))
        "shell env wins over the file (setdefault semantics)")
    (is (= "/file/p.json" (get (:env loaded) "IMPL_DAG_PRICING")))
    (is (= {"IMPL_DAG_PRICING" "/file/p.json"} (:from-file loaded))
        "from-file only carries values the file contributed")
    (is (= "/cfg/app.env" (:loaded-path loaded)))))

(deftest load-config-raw-string-values
  (let [{:keys [system]} (fake-system {} {"/cfg/app.env" "MAX_PARALLEL=6\nRATIO=0.50\n"})
        loaded (config/load-config system "/cfg/app.env")]
    (is (= {"MAX_PARALLEL" "6" "RATIO" "0.50"} (:from-file loaded)))
    (is (every? string? (vals (:from-file loaded))))))

(deftest load-config-missing-file-is-noop
  (let [fs (:filesystem (fakes/fake-filesystem))
        loaded (config/load-config {:env {"A" "1"} :fs fs} "/cfg/absent.env")]
    (is (= {"A" "1"} (:env loaded)))
    (is (= {} (:from-file loaded)))
    (is (nil? (:loaded-path loaded)))))

(deftest load-config-uses-exists-then-read
  (let [{:keys [system log-fn]}
        (fake-system {"IMPL_DAG_ENV_FILE" "/cfg/app.env"} {"/cfg/app.env" "A=1\n"})]
    (config/load-config system)
    (is (= [[:exists "/cfg/app.env"] [:read "/cfg/app.env"]]
           (filter (fn [[op _]] (contains? #{:exists :read} op)) (log-fn))))))

(deftest load-config-propagates-injected-read-failure
  (let [{:keys [system log-fn]}
        (fake-system {} {"/cfg/app.env" "A=1\n"} {:fail-reads #{"/cfg/app.env"}})]
    (is (thrown? clojure.lang.ExceptionInfo
                 (config/load-config system "/cfg/app.env"))
        "the injected read failure propagates unchanged")
    (is (= [[:exists "/cfg/app.env"] [:read "/cfg/app.env"]]
           (filter (fn [[op _]] (contains? #{:exists :read} op)) (log-fn)))
        "the failed read is still recorded in the effect log")))

;; -- format selection

(deftest load-config-selects-properties-by-suffix
  (let [{:keys [system]} (fake-system {} {"/cfg/app.properties" "a=1\nb: 2\n"})]
    (is (= {"a" "1" "b" "2"}
           (:from-file (config/load-config system "/cfg/app.properties"))))))

(deftest load-config-explicit-format-overrides-suffix
  (testing ":env on a .properties path keeps the .env quoting rules"
    (let [{:keys [system]} (fake-system {} {"/cfg/app.properties" "A=1 # note\nB='x'\n"})]
      (is (= {"A" "1" "B" "x"}
             (:from-file (config/load-config system "/cfg/app.properties" {:format :env})))))))
  (testing ":properties on a .env path keeps properties rules"
    (let [{:keys [system]} (fake-system {} {"/cfg/app.env" "a: 1\nb=2\n"})]
      (is (= {"a" "1" "b" "2"}
             (:from-file (config/load-config system "/cfg/app.env" {:format "properties"}))))))

(deftest load-config-unknown-format-fails
  (let [{:keys [system]} (fake-system {} {"/cfg/app.env" "A=1\n"})]
    (is (thrown-with-msg? clojure.lang.ExceptionInfo
                          #"unsupported config format: yaml \(expected env or properties for /cfg/app.env\)"
                          (config/load-config system "/cfg/app.env" {:format :yaml})))))

(deftest load-config-via-impl-dag-env-file-properties-suffix
  (testing "IMPL_DAG_ENV_FILE pointing at a .properties file loads it"
    (let [{:keys [system]} (fake-system {"IMPL_DAG_ENV_FILE" "/cfg/app.properties"}
                                        {"/cfg/app.properties" "jvm.opts=-Xmx1g\n"})]
      (is (= {"jvm.opts" "-Xmx1g"}
             (:from-file (config/load-config system)))))))

;; ---------------------------------------------------------------------------
;; The `config` command contract (unchanged CLI surface).
;; ---------------------------------------------------------------------------

(deftest config-command-json-and-text
  (let [{:keys [system]} (fake-system {"IMPL_DAG_ENV_FILE" "/cfg/app.env"}
                                      {"/cfg/app.env" "MAX_PARALLEL=6\n"})
        out (java.io.StringWriter.)
        exit (binding [*out* out] (config/run system ["--json"]))
        report (json/read-str (str out))]
    (is (= 0 exit))
    (is (= "/cfg/app.env" (get report "env_file")))
    (is (true? (get report "env_file_exists")))
    (is (= [5 15 30 60] (get (get report "fixed") "time_buckets")))
    (is (= 40 (count (get report "settings")))))
  (let [{:keys [system]} (fake-system {} {})
        out (java.io.StringWriter.)
        exit (binding [*out* out] (config/run system []))]
    (is (= 0 exit))
    (is (str/includes? (str out) "env file: "))
    (is (str/includes? (str out) "(missing)"))
    (is (str/includes? (str out) "fixed by the Judgment contract: TIME_BUCKETS=[5, 15, 30, 60]"))))

(deftest config-command-uses-preloaded-env-from-file
  (let [system {:env {"MAX_WALL_TIME" "30m"} :env-from-file {"MAX_WALL_TIME" "30m"} :fs (:filesystem (fakes/fake-filesystem))}
        out (java.io.StringWriter.)]
    (binding [*out* out] (config/run system ["--json"]))
    (let [rows (get (json/read-str (str out)) "settings")
          row (first (filter #(= "MAX_WALL_TIME" (get % "name")) rows))]
      (is (= "30m" (get row "value")))
      (is (= ".env" (get row "source"))))))

(deftest config-command-rejects-unknown-flag
  (is (thrown-with-msg? clojure.lang.ExceptionInfo
                        #"unrecognized arguments"
                        (config/command {:env {} :fs (:filesystem (fakes/fake-filesystem))}
                                        ["--bogus"]))))
