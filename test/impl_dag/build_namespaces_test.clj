(ns impl-dag.build-namespaces-test
  "The packaged skill runs an AOT uberjar with no .clj sources.  A namespace that
  is reached only through `requiring-resolve` is never compiled unless build.clj
  names it, and then fails at run time (installed `--auto-split` threw
  FileNotFoundException for impl_dag/auto_split__init.class, 2026-11-27)."
  (:require [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cli :as cli]))

(defn- src-files []
  (->> (file-seq (io/file "src"))
       (filter #(str/ends-with? (.getName ^java.io.File %) ".clj"))))

(defn- ns-form [f]
  (with-open [r (java.io.PushbackReader. (io/reader f))]
    (binding [*read-eval* false]
      (let [form (read {:eof nil :read-cond :allow} r)]
        (when (and (seq? form) (= 'ns (first form))) form)))))

(defn- static-requires [form]
  (set (for [clause (drop 2 form)
             :when (and (seq? clause) (= :require (first clause)))
             spec (rest clause)]
         (if (sequential? spec) (first spec) spec))))

(defn- dynamic-namespaces []
  (set (for [f (src-files)
             [_ ns] (re-seq #"requiring-resolve\s+'([a-zA-Z0-9.\-]+)/" (slurp f))]
         (symbol ns))))

(deftest every-requiring-resolve-only-namespace-is-aot-compiled
  (let [requires (into {} (keep (fn [f] (when-let [form (ns-form f)]
                                          [(second form) (static-requires form)])))
                       (src-files))
        build (slurp "build.clj")
        ;; Optional sources can be absent from the CLI checkout. Count only
        ;; explicitly compiled service entry points from the second target.
        service (second (str/split build #"\(defn observability " 2))
        optional (map (comp symbol second) (re-seq #"'(observability\.[\w.-]+)" (or service "")))
        roots (into (set (filter #(str/includes? build (str "'" %)) (concat (keys requires) optional)))
                    (map (comp symbol namespace))
                    (vals cli/commands))
        ;; what AOT really compiles: the roots plus everything they statically require
        compiled (loop [seen roots todo (vec roots)]
                   (if-let [ns (peek todo)]
                     (let [new (remove seen (get requires ns))]
                       (recur (into seen new) (into (pop todo) new)))
                     seen))
        missing (sort (remove compiled (dynamic-namespaces)))]
    (testing "given namespaces loaded only via requiring-resolve, then build.clj AOT-compiles each"
      (is (seq (dynamic-namespaces)) "the scan finds requiring-resolve call sites")
      (is (empty? missing) (str "add to :ns-compile in build.clj: " (str/join " " missing))))))
