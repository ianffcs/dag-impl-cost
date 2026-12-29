(ns observability.core-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [observability.core :as sut]
            [observability.system-builder :as builder])
  (:import [java.nio.file Files LinkOption]
           [java.nio.file.attribute FileAttribute PosixFilePermissions]))

(deftest version-is-string
  (testing "observability.core/version is a non-empty string"
    (is (string? sut/version))
    (is (pos? (count sut/version)))))

(deftest greeting-returns-string
  (testing "greeting returns a string containing the given name"
    (is (str/includes? (sut/greeting "world") "world"))
    (is (str/includes? (sut/greeting "OBS-01") "OBS-01"))))

(def ^:private path-keys [:outbox/path :user-run/root :streams/state-dir])

(defn- with-temp-home
  "Call `f` with an absent state home and a temp directory standing in for java.io.tmpdir."
  [f]
  (let [dir (Files/createTempDirectory "core-test" (make-array FileAttribute 0))
        tmp (doto (str dir "/tmp") (-> java.io.File. .mkdirs))
        original (System/getProperty "java.io.tmpdir")]
    (try
      (System/setProperty "java.io.tmpdir" tmp)
      (f (str dir "/state") tmp)
      (finally
        (System/setProperty "java.io.tmpdir" original)
        (doseq [file (reverse (file-seq (.toFile dir)))]
          (Files/deleteIfExists (.toPath ^java.io.File file)))))))

(defn- start
  "Start with a stubbed builder; return the config it received and stderr."
  [config]
  (let [built (atom nil)
        err (java.io.StringWriter.)]
    (with-redefs [builder/build-obs-system (fn [c] (reset! built c))]
      (binding [*err* err] (sut/start-application config)))
    {:built @built :err (str err)}))

(defn- exists? [path]
  (.exists (java.io.File. ^String path)))

(deftest default-paths-are-private-and-reading-them-creates-nothing
  (with-temp-home
    (fn [state _]
      (let [config (sut/config-from-env {"XDG_STATE_HOME" state})
            root (str state "/dag-impl-cost-obs")]
        (is (= [(str root "/outbox") (str root "/runs") (str root "/streams")]
               (map config path-keys)))
        (is (= (:streams/state-dir config) (get-in config [:streams :state-dir])))
        (is (not (exists? state)))
        (is (= {:built config :err ""} (start config)))
        (is (= "rwx------"
               (PosixFilePermissions/toString
                (Files/getPosixFilePermissions (.toPath (java.io.File. root))
                                               (make-array LinkOption 0)))))))))

(deftest no-default-path-is-under-the-temp-directory
  (with-temp-home
    (fn [_ tmp]
      (doseq [path (map (sut/config-from-env {}) path-keys)]
        (is (not (str/starts-with? path tmp)))))))

(deftest an-unsafe-default-root-stops-the-start
  (with-temp-home
    (fn [state _]
      (let [root (java.io.File. (str state "/dag-impl-cost-obs"))]
        (.mkdirs root)
        (Files/setPosixFilePermissions (.toPath root) (PosixFilePermissions/fromString "rwxrwxrwx"))
        (with-redefs [builder/build-obs-system (fn [_] (is false "must not build"))]
          (is (thrown-with-msg? clojure.lang.ExceptionInfo #"open to other accounts"
                                (sut/start-application
                                 (sut/config-from-env {"XDG_STATE_HOME" state})))))))))

(deftest explicit-paths-are-used-as-given
  (with-temp-home
    (fn [state tmp]
      (.mkdirs (java.io.File. (str tmp "/obs-08-outbox")))
      (let [environment {"XDG_STATE_HOME" state
                         "OBS_OUTBOX_ROOT" (str tmp "/obs-08-outbox")
                         "OBS_USER_RUN_ROOT" (str tmp "/r")
                         "OBS_STREAMS_STATE_DIR" (str tmp "/s")}
            paths [(str tmp "/obs-08-outbox") (str tmp "/r") (str tmp "/s")]
            config (sut/config-from-env environment)]
        (testing "from the environment"
          (is (= paths (map config path-keys)))
          (is (= "" (:err (start config)))))
        (testing "from a caller that replaces every default"
          (is (= "" (:err (start (merge (sut/config-from-env {"XDG_STATE_HOME" state})
                                        (zipmap path-keys paths)))))))
        (is (not (exists? state)))
        (testing "one remaining default still needs the private root"
          (start (sut/config-from-env (dissoc environment "OBS_USER_RUN_ROOT")))
          (is (exists? (str state "/dag-impl-cost-obs"))))))))

(deftest an-old-default-directory-is-named-and-left-alone
  (with-temp-home
    (fn [state tmp]
      (let [old (str tmp "/obs-08-runs")]
        (.mkdirs (java.io.File. old))
        (let [{:keys [err]} (start (sut/config-from-env {"XDG_STATE_HOME" state}))]
          (is (= 1 (count (str/split-lines err))))
          (is (str/includes? err old))
          (is (str/includes? err "OBS_USER_RUN_ROOT")))
        (is (exists? old))))))
