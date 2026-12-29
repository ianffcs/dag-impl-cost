(ns impl-dag.stack-manifest-test
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.test :refer [deftest is]]
            [impl-dag.stack-manifest :as stack-manifest]))

(deftest swe-dispatcher-dir-comes-from-the-manifest-when-there-is-one
  (let [home (io/file (System/getProperty "java.io.tmpdir") (str "stack-" (random-uuid)))
        file (io/file home ".config/rhizome/stack.json")
        env {"HOME" (.getPath home)}]
    (is (nil? (stack-manifest/swe-dispatcher-dir env)))
    (is (nil? (stack-manifest/swe-dispatcher-dir {})))
    (io/make-parents file)
    (spit file (json/write-str {"checkouts" {"swe" {"dir" "~/swe"}}}))
    (is (= (str (.getPath home) "/swe") (stack-manifest/swe-dispatcher-dir env)))
    (is (nil? (stack-manifest/swe-dispatcher-dir
               (assoc env "RHIZOME_STACK_MANIFEST" "/nonexistent.json"))))))
