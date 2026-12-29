(ns scripts.deps-lock
  "SHA-256 lock of the Maven jars that build and test resolve.

  clojure -M:build -m scripts.deps-lock write   # after a dependency change
  clojure -M:build -m scripts.deps-lock check"
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]
            [clojure.string :as str])
  (:import [java.nio.file Files]
           [java.security MessageDigest]
           [java.util HexFormat]))

(def ^:private lock-file "deps-lock.edn")

(def alias-sets
  "Alias combinations used by build.clj and the build and test tasks in mise.toml."
  [[]
   [:build]
   [:observability]
   [:observability :build]
   [:dev]
   [:dev :observability]
   [:dev :observability :observability-test]
   [:dev :observability :integration]
   [:lint]])

(defn- sha256 [path]
  (.formatHex (HexFormat/of)
              (.digest (MessageDigest/getInstance "SHA-256")
                       (Files/readAllBytes (.toPath (io/file path))))))

(defn resolved-jars
  "Map of [lib version] to SHA-256 for every Maven jar in `bases`."
  [bases]
  (let [paths (into {} (for [{:keys [libs]} bases
                             [lib {:mvn/keys [version] :keys [paths]}] libs
                             :when version
                             path paths]
                         [[lib version] path]))]
    (update-vals paths sha256)))

(defn lock-text [jars]
  (str "{"
       (str/join "\n " (for [[coordinate hash] (sort-by (comp str key) jars)]
                         (str (pr-str coordinate) " " (pr-str hash))))
       "}\n"))

(defn differences
  "One line for each artifact that differs between `lock` and `jars`."
  [lock jars]
  (for [[lib version :as coordinate] (sort-by str (set (concat (keys lock) (keys jars))))
        :let [expected (get lock coordinate)
              actual (get jars coordinate)
              artifact (str lib " " version)]
        :when (not= expected actual)]
    (cond
      (nil? expected) (str "not in lock: " artifact)
      (nil? actual) (str "not resolved: " artifact)
      :else (str "changed: " artifact " (lock " expected ", file " actual ")"))))

(defn- resolve-bases []
  (let [create-basis (requiring-resolve 'clojure.tools.build.api/create-basis)]
    (mapv #(create-basis {:project "deps.edn" :aliases %}) alias-sets)))

(defn check!
  "Throw, naming each artifact, when the resolved jars differ from the lock."
  ([] (check! lock-file (resolve-bases)))
  ([file bases]
   (when-not (.exists (io/file file))
     (throw (ex-info (str "dependency lock not found: " file) {})))
   (when-let [found (seq (differences (edn/read-string (slurp file)) (resolved-jars bases)))]
     (throw (ex-info (str "dependencies differ from " file ":\n" (str/join "\n" found))
                     {:differences (vec found)})))))

(defn -main [& [command]]
  (case command
    "write" (spit lock-file (lock-text (resolved-jars (resolve-bases))))
    "check" (try
              (check!)
              (catch clojure.lang.ExceptionInfo e
                (binding [*out* *err*] (println (ex-message e)))
                (System/exit 1)))
    (do (binding [*out* *err*] (println "usage: scripts.deps-lock write|check"))
        (System/exit 2))))
