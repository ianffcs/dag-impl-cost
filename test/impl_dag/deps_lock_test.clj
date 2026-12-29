(ns impl-dag.deps-lock-test
  "TM-09: the dependency lock names every jar that differs from it."
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing use-fixtures]])
  (:import [java.nio.file Files]
           [java.nio.file.attribute FileAttribute]))

(load-file "scripts/deps_lock.clj")

(def ^:private resolved-jars (resolve 'scripts.deps-lock/resolved-jars))
(def ^:private lock-text (resolve 'scripts.deps-lock/lock-text))
(def ^:private differences (resolve 'scripts.deps-lock/differences))
(def ^:private check! (resolve 'scripts.deps-lock/check!))
(def ^:private alias-sets (resolve 'scripts.deps-lock/alias-sets))

(def ^:private ^:dynamic *dir* nil)

(use-fixtures :each
  (fn [run]
    (let [dir (.toFile (Files/createTempDirectory "deps-lock" (make-array FileAttribute 0)))]
      (try
        (binding [*dir* dir] (run))
        (finally (doseq [f (reverse (file-seq dir))] (.delete ^java.io.File f)))))))

(defn- jar! [name content]
  (let [file (io/file *dir* name)]
    (spit file content)
    (str file)))

(defn- basis [& libs]
  {:libs (into {} (for [[lib version path] libs]
                    [lib {:mvn/version version :deps/manifest :mvn :paths [path]}]))})

(defn- tree []
  [(basis ['org.a/a "1.0" (jar! "a.jar" "aaa")]
          ['org.b/b "2.0" (jar! "b.jar" "bbb")])])

(defn- locked [bases]
  (edn/read-string (lock-text (resolved-jars bases))))

(deftest matching-checksums-pass
  (let [bases (tree)]
    (is (= '{[org.a/a "1.0"] "9834876dcfb05cb167a5c24953eba58c4ac89b1adf57f28f2f9d09af107ee8f0"
             [org.b/b "2.0"] "3e744b9dc39389baf0c5a0660589b8402f3dbb49b89b3e75f2c9355852a3c677"}
           (locked bases)))
    (is (empty? (differences (locked bases) (resolved-jars bases))))))

(deftest each-difference-names-its-artifact
  (let [bases (tree)
        lock (locked bases)]
    (testing "changed file"
      (jar! "b.jar" "tampered")
      (let [[message :as found] (differences lock (resolved-jars bases))]
        (is (= 1 (count found)))
        (is (str/includes? message "changed: org.b/b 2.0")))
      (jar! "b.jar" "bbb"))
    (testing "jar without a lock entry"
      (is (= ["not in lock: org.b/b 2.0"]
             (differences (dissoc lock '[org.b/b "2.0"]) (resolved-jars bases)))))
    (testing "extra jar"
      (is (= ["not in lock: org.c/c 3.0"]
             (differences lock (resolved-jars
                                (conj bases (basis ['org.c/c "3.0" (jar! "c.jar" "ccc")])))))))
    (testing "lock entry that is no longer resolved"
      (is (= ["not resolved: org.z/z 9.0"]
             (differences (assoc lock '[org.z/z "9.0"] "00") (resolved-jars bases)))))))

(deftest lock-text-is-sorted-and-independent-of-resolution-order
  (let [[base] (tree)
        other (basis ['org.a/a "1.1" (jar! "a11.jar" "a11")])
        text (lock-text (resolved-jars [base other]))]
    (is (= text (lock-text (resolved-jars [other base base]))))
    (is (= '[[org.a/a "1.0"] [org.a/a "1.1"] [org.b/b "2.0"]]
           (map edn/read-string (re-seq #"\[[^\]]+\]" text))
           (sort-by str (keys (edn/read-string text)))))
    (is (not (str/includes? text (str *dir*))) "no local paths")))

(deftest git-and-local-dependencies-are-not-jars
  (is (empty? (resolved-jars [{:libs {'io.github.x/y {:git/sha "abc" :deps/manifest :deps
                                                     :paths ["/somewhere/src"]}}}]))))

(deftest check-stops-and-names-the-artifact
  (let [bases (tree)
        lock (io/file *dir* "deps-lock.edn")]
    (spit lock (lock-text (resolved-jars bases)))
    (is (nil? (check! lock bases)))
    (spit lock (str/replace (slurp lock) "3e744b9d" "00000000"))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"changed: org\.b/b 2\.0" (check! lock bases)))
    (io/delete-file lock)
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"deps-lock.edn" (check! lock bases)))))

(deftest build-targets-check-the-lock-before-anything-else
  (let [forms (with-open [r (java.io.PushbackReader. (io/reader "build.clj"))]
                (binding [*read-eval* false]
                  (doall (take-while some? (repeatedly #(read {:eof nil} r))))))
        targets (filter #(= 'defn (first %)) forms)]
    (is (= '#{uber observability} (set (map second targets))))
    (doseq [[_ target _ first-form] targets]
      (is (= '(deps-lock/check!) first-form) (str target)))))

(deftest committed-lock-matches-the-jars-of-this-test-run
  (let [lock (edn/read-string (slurp "deps-lock.edn"))
        running (resolved-jars [(edn/read-string {:default tagged-literal}
                                                 (slurp (System/getProperty "clojure.basis")))])
        shared (select-keys running (keys lock))]
    (is (seq shared))
    (is (= (select-keys lock (keys shared)) shared))))

(deftest every-build-and-test-alias-set-is-locked
  (is (= #{[] [:build] [:observability] [:observability :build] [:dev]
           [:dev :observability] [:dev :observability :observability-test]
           [:dev :observability :integration] [:lint]}
         (set @alias-sets))))

(deftest images-are-pinned-by-digest-beside-their-tag
  (let [images (map second (re-seq #"(?m)^\s+image:\s*(\S+)" (slurp "compose.yaml")))]
    (is (= 3 (count images)))
    (doseq [image images]
      (is (re-matches #"[a-z0-9./-]+:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}" image)))))
