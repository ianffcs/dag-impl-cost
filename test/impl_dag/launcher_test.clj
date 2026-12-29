(ns impl-dag.launcher-test
  "Candidate 2 (graalvm-native-path r6-split): hermetic launcher-interface
  tests.  Drives the REAL bin/impl-dag — copied, never modified, into
  temporary checkout and packaged Skill-artifact roots — against fake
  java/native/clojure executables and a PATH-restricted environment.  No
  GraalVM, no external Java or Clojure process, no network, no credentials."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [impl-dag.process :as process])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]
           [java.security MessageDigest]))

;; ---- fixture roots: locate the real files, track temp dirs for cleanup

(def ^:private checkout-root
  ;; Walk up from this test file to the directory holding deps.edn.
  (let [cwd (java.nio.file.Paths/get (System/getProperty "user.dir") (make-array String 0))]
    (loop [dir cwd]
      (if (Files/isRegularFile (.resolve dir "deps.edn") (make-array java.nio.file.LinkOption 0))
        (str dir)
        (recur (.getParent dir))))))

(def ^:private real-launcher (io/file checkout-root "bin" "impl-dag"))
(def ^:private real-caps-module (io/file checkout-root "scripts" "native" "capabilities.sh"))
(def ^:private real-contract (io/file checkout-root "scripts" "native" "impl-dag.capabilities"))

(def ^:private made-dirs (atom []))

(defn- tmp-dir []
  (let [d (str (Files/createTempDirectory "impllaunch" (make-array FileAttribute 0)))]
    (swap! made-dirs conj d)
    d))

(defn- delete-tree! [path]
  (doseq [^java.io.File f (reverse (file-seq (io/file path)))]
    (.delete f)))

(use-fixtures :once
  (fn [t] (try (t) (finally (run! delete-tree! @made-dirs) (reset! made-dirs [])))))

;; ---- small helpers

(defn- sha256-hex [^java.io.File f]
  (let [md (MessageDigest/getInstance "SHA-256")
        buf (byte-array 8192)]
    (with-open [in (io/input-stream f)]
      (loop []
        (let [n (.read in buf)]
          (when (pos? n)
            (.update md buf 0 n)
            (recur)))))
    (str/join (map #(format "%02x" (Byte/toUnsignedInt %)) (.digest md)))))

(defn- copy! [^java.io.File src ^java.io.File dst]
  (.mkdirs (io/file (.getParent dst)))
  (with-open [in (io/input-stream src) out (io/output-stream dst)]
    (io/copy in out))
  dst)

(defn- write-shim!
  "Write an executable POSIX sh script at path (parent dirs created)."
  ^java.io.File [path body]
  (.mkdirs (io/file (.getParent (io/file path))))
  (spit path (str "#!/bin/sh\n" body "\n"))
  (.setExecutable (io/file path) true)
  (io/file path))

(defn- shq [s]
  (str "'" (str/replace s "'" "'\"'\"'") "'"))

(defn- find-tool [name]
  (or (some (fn [dir]
              (let [f (io/file dir name)]
                (when (.isFile f) (.getAbsolutePath f))))
            ["/usr/bin" "/bin" "/usr/local/bin" "/sbin" "/usr/sbin"])
      (throw (ex-info (str "launcher-test fixture requires host tool not found: " name) {}))))

(defn- link-tools! ^java.io.File [dir tools]
  (.mkdirs (io/file dir))
  (doseq [t tools]
    (Files/createSymbolicLink (.toPath (io/file dir t))
                              (.toPath (io/file (find-tool t)))
                              (make-array FileAttribute 0)))
  (io/file dir))

(defn- slurp-or-empty [path]
  (let [f (io/file path)]
    (if (.exists f) (slurp f) "")))

;; ---- fixture construction

(def ^:private core-tools ["uname" "awk" "cat" "dirname"])

(defn- write-identity!
  [^java.io.File path {:keys [platform jar binary contract]}]
  (spit path
        (str "artifact\timpl-dag-opt-cost\n"
             "platform\t" platform "\n"
             (when jar (str "jar-sha256\t" jar "\n"))
             (when binary (str "binary-sha256\t" binary "\n"))
             (when contract (str "contract-sha256\t" contract "\n")))))

(defn- make-fixture!
  "Build a temporary root replicating `layout` (:checkout or :packaged):
  the real launcher, capability module, and contract are copied in; the
  JAR, native binary, identity, platform marker, and shims are fakes with
  a fully valid identity unless a test mutates them."
  [layout]
  (let [root (tmp-dir)
        packaged? (= layout :packaged)
        launcher (copy! real-launcher (io/file root "bin" "impl-dag"))
        _ (.setExecutable launcher true)
        contract (copy! real-contract (io/file root (if packaged?
                                                      "lib/impl-dag.capabilities"
                                                      "scripts/native/impl-dag.capabilities")))
        module (copy! real-caps-module (io/file root (if packaged?
                                                       "lib/capabilities.sh"
                                                       "scripts/native/capabilities.sh")))
        corebin (link-tools! (io/file root "toolbin" "core") (conj core-tools "sha256sum"))
        corebin-nohash (link-tools! (io/file root "toolbin" "core-nohash") core-tools)
        platform (-> (process/run-process {:argv ["/bin/sh" (str launcher) "--launcher-platform"]
                                           :env {"PATH" (str corebin)}
                                           :cwd root
                                           :timeout-ms 20000})
                     :stdout str/trim)
        jar (do (.mkdirs (io/file root (if packaged? "lib" "target")))
                (doto (io/file root (if packaged? "lib/impl-dag.jar" "target/impl-dag.jar"))
                  (spit "fake jar bytes for launcher tests\n")))
        native (write-shim! (io/file root (if packaged?
                                            (str "lib/native/" platform "/impl-dag")
                                            "target/impl-dag"))
                            "printf 'native:%s\\n' \"$*\" >> MARKER")
        identity (io/file root (if packaged?
                                 (str "lib/native/" platform "/impl-dag.identity")
                                 "target/impl-dag.identity"))
        platform-file (when-not packaged?
                        (doto (io/file root "target/impl-dag.platform") (spit (str platform "\n"))))
        _ (when-not packaged? (spit (io/file root "deps.edn") "{:paths [\"src\"]}\n"))
        markers (into {} (map (fn [k]
                                (let [m (io/file root "markers" (name k))]
                                  (.mkdirs (io/file (.getParent m)))
                                  (spit m "")
                                  [k (str m)]))
                              [:java :native :clojure]))
        ;; rewrite the native shim now that the marker path is known
        _ (write-shim! native (str "printf 'native:%s\\n' \"$*\" >> " (shq (:native markers))))
        _ (write-identity! identity {:platform platform
                                     :jar (sha256-hex jar)
                                     :binary (sha256-hex native)
                                     :contract (sha256-hex contract)})
        fake-bin (io/file root "fake-bin")
        _ (write-shim! (io/file fake-bin "java")
                       (str "printf 'java:%s\\n' \"$*\" >> " (shq (:java markers))))
        _ (write-shim! (io/file fake-bin "clojure")
                       (str "printf 'clojure:%s\\n' \"$*\" >> " (shq (:clojure markers))))]
    {:root root
     :layout layout
     :launcher (str launcher)
     :platform platform
     :jar (str jar)
     :native (str native)
     :native-file native
     :identity (str identity)
     :contract (str contract)
     :caps-module (str module)
     :platform-file (some-> platform-file str)
     :markers markers
     :path (str fake-bin ":" corebin)
     :path-no-hash (str fake-bin ":" corebin-nohash)
     :path-no-java (str corebin)}))

(defn- run-launcher
  "Run the fixture launcher with a fully controlled environment.
  `:mode` sets IMPL_DAG_LAUNCHER (absent when nil = launcher default),
  `:env` selects the PATH variant (:with-hash default, :no-hash, :no-java),
  `:cwd` defaults to the fixture root."
  [fix args & {:keys [mode env cwd jdk-root] :or {env :with-hash}}]
  (let [path (case env
               :with-hash (:path fix)
               :no-hash (:path-no-hash fix)
               :no-java (:path-no-java fix))
        e (cond-> {"PATH" path
                   "IMPL_DAG_FREEBSD_JDK_ROOT" (or jdk-root (str (:root fix) "/no-jdk"))}
            mode (assoc "IMPL_DAG_LAUNCHER" mode))]
    (process/run-process {:argv (into ["/bin/sh" (:launcher fix)] args)
                          :env e
                          :cwd (or cwd (:root fix))
                          :timeout-ms 20000})))

(defn- marker [fix k]
  (slurp-or-empty (get-in fix [:markers k])))

;; ---- project REPL

(deftest only-state-tracking-in-auto-mode-asks-the-project-repl
  (let [fix (make-fixture! :checkout)
        socket (io/file (:root fix) "state/dag-impl-cost/nrepl.sock")
        asked (io/file (:root fix) "asked")
        client (io/file (:root fix) "scripts/repl_eval.clj")
        launch (fn [mode & args]
                 (spit asked "")
                 (spit (get-in fix [:markers :java]) "")
                 (process/run-process {:argv (into ["/bin/sh" (:launcher fix)] args)
                                       :env (cond-> {"PATH" (:path fix) "XDG_STATE_HOME" (str (:root fix) "/state")}
                                              mode (assoc "IMPL_DAG_LAUNCHER" mode))
                                       :cwd (:root fix)
                                       :timeout-ms 20000})
                 [(slurp asked) (str/starts-with? (marker fix :java) "java:")])]
    (.mkdirs (.getParentFile socket))
    (with-open [server (java.nio.channels.ServerSocketChannel/open java.net.StandardProtocolFamily/UNIX)]
      (.bind server (java.net.UnixDomainSocketAddress/of (str socket)))
      (testing "no babashka"
        (spit client "")
        (is (= ["" true] (launch nil "state-tracking"))))
      (write-shim! (io/file (:root fix) "fake-bin/bb") (str "printf '%s\\n' \"$2\" >> " (shq (str asked))))
      (is (= ["--usable\n--state-tracking\n" false] (launch nil "state-tracking" "hmm")))
      (testing "other commands and explicit artifacts"
        (is (= ["" true] (launch nil "ledger")))
        (is (= ["" true] (launch "jar" "state-tracking"))))
      (testing "babashka does not work, or the REPL is not usable"
        (write-shim! (io/file (:root fix) "fake-bin/bb") (str "echo broken >&2; echo no >> " (shq (str asked)) "; exit 1"))
        (is (= ["no\n" true] (launch nil "state-tracking"))))
      (testing "an installed package has no client"
        (.delete client)
        (is (= ["" true] (launch nil "state-tracking")))))))

;; ---- auto mode

(deftest auto-selects-native-for-traced-command-with-valid-identity
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix ["config"])]
    (is (= 0 (:exit r)))
    (is (= "" (:stdout r)))
    (is (= "" (:stderr r)))
    (is (= "native:config\n" (marker fix :native)))
    (is (= "" (marker fix :java)))))

(deftest auto-falls-back-to-jar-when-recorded-jar-hash-is-stale
  (let [fix (make-fixture! :checkout)
        _ (spit (:identity fix)
                (str "artifact\timpl-dag-opt-cost\n"
                     "platform\t" (:platform fix) "\n"
                     "jar-sha256\t" (sha256-hex (doto (io/file (:root fix) "tampered.jar")
                                                   (spit "tampered\n"))) "\n"
                     "binary-sha256\t" (sha256-hex (io/file (:native fix))) "\n"
                     "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
        r (run-launcher fix ["config"])]
    (is (= 0 (:exit r)))
    (is (= "" (:stdout r)))
    (is (= (str "impl-dag: native artifact not selected: "
                "JAR hash does not match recorded jar-sha256 (stale JAR); "
                "falling back to the JAR.\n")
           (:stderr r)))
    (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
           (marker fix :java)))
    (is (= "" (marker fix :native)))))

(deftest auto-falls-back-to-jar-when-recorded-binary-hash-is-stale
  (let [fix (make-fixture! :checkout)
        _ (spit (:identity fix)
                (str "artifact\timpl-dag-opt-cost\n"
                     "platform\t" (:platform fix) "\n"
                     "jar-sha256\t" (sha256-hex (io/file (:jar fix))) "\n"
                     "binary-sha256\t" (sha256-hex (doto (io/file (:root fix) "tampered-bin")
                                                      (spit "tampered\n"))) "\n"
                     "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
        r (run-launcher fix ["config"])]
    (is (= 0 (:exit r)))
    (is (= (str "impl-dag: native artifact not selected: "
                "native binary hash does not match recorded binary-sha256; "
                "falling back to the JAR.\n")
           (:stderr r)))
    (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
           (marker fix :java)))
    (is (= "" (marker fix :native)))))

(deftest auto-falls-back-to-jar-when-native-binary-missing-or-not-executable
  (testing "binary missing entirely: silent fallback"
    (let [fix (make-fixture! :checkout)
          _ (.delete (io/file (:native fix)))
          r (run-launcher fix ["config"])]
      (is (= 0 (:exit r)))
      (is (= "" (:stderr r)))
      (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
             (marker fix :java)))
      (is (= "" (marker fix :native)))))
  (testing "binary present but not executable: silent fallback"
    (let [fix (make-fixture! :checkout)
          _ (.setExecutable (io/file (:native fix)) false)
          r (run-launcher fix ["config"])]
      (is (= 0 (:exit r)))
      (is (= "" (:stderr r)))
      (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
             (marker fix :java)))
      (is (= "" (marker fix :native))))))

(deftest auto-fails-closed-to-jar-when-no-hash-tool-on-path
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix ["config"] :env :no-hash)]
    (is (= 0 (:exit r)))
    (is (= "impl-dag: cannot verify native artifact identity: no sha256sum or shasum on PATH; failing closed to the JAR.\n"
           (:stderr r)))
    (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
           (marker fix :java)))
    (is (= "" (marker fix :native)))))

(deftest auto-falls-back-when-recorded-jar-hash-is-missing-or-malformed
  (testing "identity does not record jar-sha256"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\timpl-dag-opt-cost\n"
                       "platform\t" (:platform fix) "\n"
                       "binary-sha256\t" (sha256-hex (io/file (:native fix))) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix ["config"])]
      (is (= 0 (:exit r)))
      (is (= (str "impl-dag: native artifact not selected: "
                  "identity does not record jar-sha256; JAR freshness is unverifiable; "
                  "falling back to the JAR.\n")
             (:stderr r)))
      (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
             (marker fix :java)))))
  (testing "recorded jar-sha256 is malformed (63 hex chars)"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\timpl-dag-opt-cost\n"
                       "platform\t" (:platform fix) "\n"
                       "jar-sha256\t" (str/join (repeat 63 "a")) "\n"
                       "binary-sha256\t" (sha256-hex (io/file (:native fix))) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix ["config"])]
      (is (= 0 (:exit r)))
      (is (= (str "impl-dag: native artifact not selected: "
                  "recorded jar-sha256 is malformed (want 64 hexadecimal characters); "
                  "falling back to the JAR.\n")
             (:stderr r)))
      (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
             (marker fix :java))))))

(deftest auto-falls-back-when-contract-hash-mismatches-or-identity-is-missing
  (testing "contract changed after identity was recorded"
    (let [fix (make-fixture! :checkout)
          _ (spit (:contract fix) "# drifted contract\n" :append true)
          r (run-launcher fix ["config"])]
      (is (= 0 (:exit r)))
      (is (= (str "impl-dag: native artifact not selected: "
                  "capabilities contract hash mismatch; falling back to the JAR.\n")
             (:stderr r)))
      (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
             (marker fix :java)))))
  (testing "identity file absent"
    (let [fix (make-fixture! :checkout)
          _ (.delete (io/file (:identity fix)))
          r (run-launcher fix ["config"])]
      (is (= 0 (:exit r)))
      (is (= (str "impl-dag: native artifact not selected: "
                  "identity file " (:identity fix) " is missing; "
                  "falling back to the JAR.\n")
             (:stderr r)))
      (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
             (marker fix :java))))))

(deftest auto-falls-back-silently-for-untraced-command
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix ["catalog"])]
    (is (= 0 (:exit r)))
    (is (= "" (:stderr r)) "untraced commands fall back without a diagnostic")
    (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " catalog\n")
           (marker fix :java)))
    (is (= "" (marker fix :native)))))

(deftest auto-mode-missing-jar-exits-1-with-build-hint
  ;; regression: auto mode must not fall through into the source-launch tail
  ;; when the JAR is absent, even though deps.edn exists and cwd is the root
  (testing "untraced command: single build-hint line, no source dispatch"
    (let [fix (make-fixture! :checkout)
          _ (.delete (io/file (:jar fix)))
          r (run-launcher fix ["catalog"] :cwd (:root fix))]
      (is (= 1 (:exit r)))
      (is (= "" (:stdout r)))
      (is (= (str "Missing " (:jar fix) ". Build it with mise run build-jar.\n") (:stderr r)))
      (is (= "" (marker fix :java)))
      (is (= "" (marker fix :native)))
      (is (= "" (marker fix :clojure)))))
  (testing "traced command: identity diagnostic then build hint, no source dispatch"
    (let [fix (make-fixture! :checkout)
          _ (.delete (io/file (:jar fix)))
          r (run-launcher fix ["config"] :cwd (:root fix))]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: native artifact not selected: JAR " (:jar fix)
                  " is missing; identity is unverifiable; falling back to the JAR.\n"
                  "Missing " (:jar fix) ". Build it with mise run build-jar.\n")
             (:stderr r)))
      (is (= "" (marker fix :java)))
      (is (= "" (marker fix :native)))
      (is (= "" (marker fix :clojure))))))

(deftest auto-disables-native-when-checkout-platform-file-mismatches
  (let [fix (make-fixture! :checkout)
        _ (spit (:platform-file fix) "zos-s390x\n")
        r (run-launcher fix ["config"])]
    (is (= 0 (:exit r)))
    (is (= "" (:stderr r)))
    (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
           (marker fix :java)))
    (is (= "" (marker fix :native)))))

;; ---- jar mode

(deftest jar-mode-always-uses-jar-even-when-native-is-valid
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix ["config"] :mode "jar")]
    (is (= 0 (:exit r)))
    (is (= "" (:stderr r)))
    (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
           (marker fix :java)))
    (is (= "" (marker fix :native)))))

(deftest jar-mode-reports-missing-jar-with-build-hint
  (let [fix (make-fixture! :checkout)
        _ (.delete (io/file (:jar fix)))
        r (run-launcher fix ["config"] :mode "jar")]
    (is (= 1 (:exit r)))
    (is (= (str "Missing " (:jar fix) ". Build it with mise run build-jar.\n") (:stderr r)))
    (is (= "" (marker fix :java)))
    (is (= "" (marker fix :native)))))

(deftest jar-mode-reports-missing-java
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix ["config"] :mode "jar" :env :no-java)]
    (is (= 1 (:exit r)))
    (is (= "Java 22 or newer is required. Put java on PATH or set JAVA_HOME.\n" (:stderr r)))
    (is (= "" (marker fix :java)))))

(deftest jar-mode-uses-freebsd-openjdk-fallback
  (let [fix (make-fixture! :checkout)
        jdk-root (str (:root fix) "/jdk-root")
        java-marker (str (:root fix) "/freebsd-java.marker")
        _ (write-shim! (io/file jdk-root "openjdk25" "bin" "java")
                       (str "printf 'java:%s\\n' \"$*\" >> " (shq java-marker)))
        r (run-launcher fix ["config"] :mode "jar" :env :no-java :jdk-root jdk-root)]
    (if (= "FreeBSD" (System/getProperty "os.name"))
      (do (is (= 0 (:exit r)))
          (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
                 (slurp-or-empty java-marker))))
      (do (is (= 1 (:exit r)))
          (is (= "" (slurp-or-empty java-marker)))))))

;; ---- native mode

(def ^:private review-args
  ["adaptive" "review" "--print" "--out-dir" "/tmp/launch-test-out"
   "--dag" "review-dag.json" "--routing" "review-routing.json"])

(deftest native-mode-launches-adaptive-review-print-through-trace-record
  ;; no launcher special case: eligibility comes solely from the depth-2
  ;; `adaptive|review|...` trace record in the real contract
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix review-args :mode "native")]
    (is (= 0 (:exit r)))
    (is (= "" (:stdout r)))
    (is (= "" (:stderr r)))
    (is (= (str "native:" (str/join " " review-args) "\n") (marker fix :native)))
    (is (= "" (marker fix :java)))))

(deftest native-mode-refuses-untraced-command
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix ["catalog"] :mode "native")]
    (is (= 1 (:exit r)))
    (is (= (str "impl-dag: 'catalog' has no demonstrated native coverage "
                "(no matching trace record); refusing native launch.\n")
           (:stderr r)))
    (is (= "" (marker fix :native)))
    (is (= "" (marker fix :java)))))

(deftest native-mode-reports-stale-binary-and-stale-jar-distinctly
  (testing "stale binary hash"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\timpl-dag-opt-cost\n"
                       "platform\t" (:platform fix) "\n"
                       "jar-sha256\t" (sha256-hex (io/file (:jar fix))) "\n"
                       "binary-sha256\t" (sha256-hex (doto (io/file (:root fix) "tampered-bin")
                                                        (spit "tampered\n"))) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix review-args :mode "native")]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: native artifact identity mismatch: "
                  "native binary hash does not match recorded binary-sha256.\n")
             (:stderr r)))
      (is (= "" (marker fix :native)))))
  (testing "stale jar hash"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\timpl-dag-opt-cost\n"
                       "platform\t" (:platform fix) "\n"
                       "jar-sha256\t" (sha256-hex (doto (io/file (:root fix) "tampered.jar")
                                                      (spit "tampered\n"))) "\n"
                       "binary-sha256\t" (sha256-hex (io/file (:native fix))) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix review-args :mode "native")]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: native artifact identity mismatch: "
                  "JAR hash does not match recorded jar-sha256 (stale JAR).\n")
             (:stderr r)))
      (is (= "" (marker fix :native))))))

(deftest native-mode-fails-closed-when-no-hash-tool
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix review-args :mode "native" :env :no-hash)]
    (is (= 1 (:exit r)))
    (is (= "impl-dag: cannot verify native artifact identity: no sha256sum or shasum on PATH.\n"
           (:stderr r)))
    (is (= "" (marker fix :native)))))

(deftest native-mode-refuses-missing-binary
  (let [fix (make-fixture! :checkout)
        _ (.delete (io/file (:native fix)))
        r (run-launcher fix ["config"] :mode "native")]
    (is (= 1 (:exit r)))
    (is (= (str "No native executable is installed for " (:platform fix) ".\n") (:stderr r)))))

(deftest native-mode-reports-missing-or-malformed-recorded-hash
  (testing "identity does not record jar-sha256"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\timpl-dag-opt-cost\n"
                       "platform\t" (:platform fix) "\n"
                       "binary-sha256\t" (sha256-hex (io/file (:native fix))) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix review-args :mode "native")]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: native artifact identity mismatch: "
                  "identity does not record jar-sha256; JAR freshness is unverifiable.\n")
             (:stderr r)))))
  (testing "recorded binary-sha256 is malformed (non-hex)"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\timpl-dag-opt-cost\n"
                       "platform\t" (:platform fix) "\n"
                       "jar-sha256\t" (sha256-hex (io/file (:jar fix))) "\n"
                       "binary-sha256\t" (str/join (repeat 64 "z")) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix review-args :mode "native")]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: native artifact identity mismatch: "
                  "recorded binary-sha256 is malformed (want 64 hexadecimal characters).\n")
             (:stderr r))))))

(deftest identity-with-wrong-artifact-name-is-rejected
  (testing "native mode: exit 1 naming the artifact mismatch"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\tnot-impl-dag-opt-cost\n"
                       "platform\t" (:platform fix) "\n"
                       "jar-sha256\t" (sha256-hex (io/file (:jar fix))) "\n"
                       "binary-sha256\t" (sha256-hex (io/file (:native fix))) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix ["config"] :mode "native")]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: native artifact identity mismatch: "
                  "artifact name is not-impl-dag-opt-cost, expected impl-dag-opt-cost.\n")
             (:stderr r)))
      (is (= "" (marker fix :native)))))
  (testing "auto mode: falls back to the JAR naming the artifact mismatch"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\tnot-impl-dag-opt-cost\n"
                       "platform\t" (:platform fix) "\n"
                       "jar-sha256\t" (sha256-hex (io/file (:jar fix))) "\n"
                       "binary-sha256\t" (sha256-hex (io/file (:native fix))) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix ["config"])]
      (is (= 0 (:exit r)))
      (is (= (str "impl-dag: native artifact not selected: "
                  "artifact name is not-impl-dag-opt-cost, expected impl-dag-opt-cost; "
                  "falling back to the JAR.\n")
             (:stderr r)))
      (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
             (marker fix :java)))
      (is (= "" (marker fix :native))))))

(deftest platform-not-recorded-in-identity-is-rejected
  (testing "native mode: exit 1 naming the unrecorded platform"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\timpl-dag-opt-cost\n"
                       "platform\tzos-s390x\n"
                       "jar-sha256\t" (sha256-hex (io/file (:jar fix))) "\n"
                       "binary-sha256\t" (sha256-hex (io/file (:native fix))) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix ["config"] :mode "native")]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: native artifact identity mismatch: platform "
                  (:platform fix) " is not recorded in the identity.\n")
             (:stderr r)))
      (is (= "" (marker fix :native)))))
  (testing "auto mode: falls back to the JAR naming the unrecorded platform"
    (let [fix (make-fixture! :checkout)
          _ (spit (:identity fix)
                  (str "artifact\timpl-dag-opt-cost\n"
                       "platform\tzos-s390x\n"
                       "jar-sha256\t" (sha256-hex (io/file (:jar fix))) "\n"
                       "binary-sha256\t" (sha256-hex (io/file (:native fix))) "\n"
                       "contract-sha256\t" (sha256-hex (io/file (:contract fix))) "\n"))
          r (run-launcher fix ["config"])]
      (is (= 0 (:exit r)))
      (is (= (str "impl-dag: native artifact not selected: platform "
                  (:platform fix) " is not recorded in the identity; "
                  "falling back to the JAR.\n")
             (:stderr r)))
      (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
             (marker fix :java)))
      (is (= "" (marker fix :native))))))

(deftest native-mode-missing-identity-file-is-refused
  (let [fix (make-fixture! :checkout)
        _ (.delete (io/file (:identity fix)))
        r (run-launcher fix ["config"] :mode "native")]
    (is (= 1 (:exit r)))
    (is (= (str "impl-dag: native artifact identity mismatch: identity file "
                (:identity fix) " is missing.\n")
           (:stderr r)))
    (is (= "" (marker fix :native)))
    (is (= "" (marker fix :java)))))

(deftest prefix-depth-one-and-two-drive-eligibility
  (testing "depth 1: `config` alone is eligible"
    (let [fix (make-fixture! :checkout)
          r (run-launcher fix ["config"] :mode "native")]
      (is (= 0 (:exit r)))
      (is (= "native:config\n" (marker fix :native)))))
  (testing "depth 2: `config --json` matches its own trace record"
    (let [fix (make-fixture! :checkout)
          r (run-launcher fix ["config" "--json"] :mode "native")]
      (is (= 0 (:exit r)))
      (is (= "native:config --json\n" (marker fix :native)))))
  (testing "depth 2 mismatch: `adaptive wrongsub` is refused"
    (let [fix (make-fixture! :checkout)
          r (run-launcher fix ["adaptive" "wrongsub"] :mode "native")]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: 'adaptive wrongsub' has no demonstrated native coverage "
                  "(no matching trace record); refusing native launch.\n")
             (:stderr r)))))
  (testing "untraced first word: `catalog` is refused"
    (let [fix (make-fixture! :checkout)
          r (run-launcher fix ["catalog"] :mode "native")]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: 'catalog' has no demonstrated native coverage "
                  "(no matching trace record); refusing native launch.\n")
             (:stderr r))))))

;; ---- source mode and invalid mode

(deftest source-mode-requires-checkout-as-working-directory
  (testing "wrong working directory"
    (let [fix (make-fixture! :checkout)
          elsewhere (str (:root fix) "/elsewhere")
          _ (.mkdirs (io/file elsewhere))
          r (run-launcher fix ["config"] :mode "source" :cwd elsewhere)]
      (is (= 1 (:exit r)))
      (is (= "Source launching requires the checkout as the working directory.\n" (:stderr r)))
      (is (= "" (marker fix :clojure)))))
  (testing "checkout root without deps.edn"
    (let [fix (make-fixture! :checkout)
          _ (.delete (io/file (:root fix) "deps.edn"))
          r (run-launcher fix ["config"] :mode "source")]
      (is (= 1 (:exit r)))
      (is (= "Source launching requires the checkout as the working directory.\n" (:stderr r)))
      (is (= "" (marker fix :clojure))))))

(deftest source-mode-dispatches-to-clojure-from-checkout-root
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix ["config"] :mode "source")]
    (is (= 0 (:exit r)))
    (is (= "" (:stderr r)))
    (is (= "clojure:-M -m impl-dag.cli config\n" (marker fix :clojure)))
    (is (= "" (marker fix :java)) "source mode never touches the JAR")
    (is (= "" (marker fix :native)))))

(deftest invalid-launcher-mode-prints-usage-and-exits-2
  (let [fix (make-fixture! :checkout)
        r (run-launcher fix ["config"] :mode "bogus")]
    (is (= 2 (:exit r)))
    (is (= "IMPL_DAG_LAUNCHER must be auto, native, jar, or source.\n" (:stderr r)))
    (is (= "" (marker fix :native)))
    (is (= "" (marker fix :java)))))

;; ---- packaged Skill artifact layout

(deftest packaged-layout-resolves-lib-paths
  (let [fix (make-fixture! :packaged)
        r (run-launcher fix ["config"])]
    (is (= 0 (:exit r)))
    (is (= "" (:stderr r)))
    (is (= "native:config\n" (marker fix :native)))
    (is (= "" (marker fix :java)))))

(deftest packaged-layout-falls-back-to-jar-when-capabilities-module-missing
  (testing "auto mode warns once and falls back to the JAR"
    (let [fix (make-fixture! :packaged)
          _ (.delete (io/file (:caps-module fix)))
          r (run-launcher fix ["config"])]
      (is (= 0 (:exit r)))
      (is (= (str "impl-dag: Native launch capability module missing at " (:caps-module fix)
                  "; native launch disabled.\n")
             (:stderr r)))
      (is (= (str "java:--enable-native-access=ALL-UNNAMED -jar " (:jar fix) " config\n")
             (marker fix :java)))
      (is (= "" (marker fix :native)))))
  (testing "native mode refuses without the module"
    (let [fix (make-fixture! :packaged)
          _ (.delete (io/file (:caps-module fix)))
          r (run-launcher fix ["config"] :mode "native")]
      (is (= 1 (:exit r)))
      (is (= (str "impl-dag: Native launch capability module missing at " (:caps-module fix)
                  "; native launch disabled.\n"
                  "impl-dag: Native launch capability module is missing; cannot launch native.\n")
             (:stderr r))))))
