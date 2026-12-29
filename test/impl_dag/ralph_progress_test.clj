(ns impl-dag.ralph-progress-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.ralph :as ralph]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(def path "/run/ralph/prd.json")
(def corrupt "{\"userStories\": [{\"id\": \"a\", \"passes\": true")
(def fresh {"userStories" [{"id" "a" "passes" false}]})

(deftest corrupt-progress-is-refused-and-kept
  (let [fs (:filesystem (fakes/fake-filesystem))]
    (ralph/prepare! {:fs fs} "/run" fresh)
    (io/write-atomic! fs path corrupt)
    (is (thrown-with-msg? Exception #"/run/ralph/prd\.json" (ralph/prepare! {:fs fs} "/run" fresh)))
    (is (= corrupt (io/read-file fs path)))))

(deftest blank-progress-starts-fresh
  (let [fs (:filesystem (fakes/fake-filesystem))]
    (ralph/prepare! {:fs fs} "/run" fresh)
    (io/write-atomic! fs path " \n")
    (is (= fresh (:prd-doc (ralph/prepare! {:fs fs} "/run" fresh))))))

(deftest corrupt-progress-in-the-loop-is-recorded
  (let [fs (:filesystem (fakes/fake-filesystem))
        system {:fs fs :env {}
                :process (fn [_] (io/write-atomic! fs path corrupt) {:exit 0})}
        prepared (ralph/prepare! system "/run" fresh)]
    (ralph/run-loop! system prepared {:models ["m"] :max-iterations 1})
    (let [entry (json/read-str (first (str/split-lines (io/read-file fs "/run/ralph/iterations.jsonl"))))]
      (is (string? (get entry "prd_error")))
      (is (= 0 (get entry "passing_after"))))))