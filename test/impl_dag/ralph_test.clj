(ns impl-dag.ralph-test
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.ralph :as ralph]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(def dag
  {"nodes" [{"id" "b" "brief" "Build B" "deps" ["a"] "test_command" "bb test"}
            {"id" "a" "brief" "Build A" "acceptance" ["A works"]}
            {"id" "c" "brief" "Build C" "deps" ["b"]}]})

(deftest prd-orders-stories-by-dependency-and-marks-accepted-nodes
  (let [doc (ralph/prd {:project "p" :branch "ralph/x"} dag #{"a"})
        stories (get doc "userStories")]
    (is (= ["a" "b" "c"] (mapv #(get % "id") stories)))
    (is (= [1 2 3] (mapv #(get % "priority") stories)))
    (is (= [true false false] (mapv #(get % "passes") stories)))
    (is (= "ralph/x" (get doc "branchName")))
    (is (some #(str/includes? % "bb test") (get-in stories [1 "acceptanceCriteria"])))
    (is (= "A works" (first (get-in stories [0 "acceptanceCriteria"]))))
    (is (= ["a"] (get-in stories [1 "dependsOn"])))))

(deftest merge-progress-keeps-earlier-passes
  (let [fresh (ralph/prd {} dag #{})
        prior (assoc-in fresh ["userStories" 1 "passes"] true)]
    (is (= [false true false]
           (mapv #(get % "passes") (get (ralph/merge-progress fresh prior) "userStories"))))))

(deftest ladder-step-retries-each-model-then-escalates-then-exhausts
  (let [walk (fn [n] (take n (iterate #(dissoc (ralph/ladder-step % false 5 2) :escalated?)
                                      {:model-index 0 :tries 0})))
        states (vec (walk 11))]
    (is (= [0 0 0 0 0 1 1 1 1 1] (mapv :model-index (subvec states 0 10))))
    (is (:exhausted? (states 10))))
  (testing "progress resets the try count on the current model"
    (is (= {:model-index 1 :tries 0} (ralph/ladder-step {:model-index 1 :tries 4} true 5 3)))))

(defn- fake-system
  "A system whose agent process flips the next failing story to passing on
  the models in `capable`, and does nothing on any other model."
  [fs capable calls]
  {:fs fs
   :env {"PATH" "/bin"}
   :process (fn [{:keys [argv stdout-path] :as req}]
              (let [model (last argv)
                    prd-path (str/replace stdout-path #"/logs/.*" "/prd.json")
                    doc (json/read-str (io/read-file fs prd-path))
                    idx (first (keep-indexed (fn [i s] (when-not (get s "passes") i))
                                             (get doc "userStories")))
                    doc (if (and idx (contains? capable model))
                          (assoc-in doc ["userStories" idx "passes"] true)
                          doc)]
                (swap! calls conj (assoc req :model model))
                (io/write-atomic! fs prd-path (json/write-str doc))
                (io/write-atomic! fs stdout-path
                                  (if (every? #(get % "passes") (get doc "userStories"))
                                    ralph/complete-signal "working"))
                {:exit 0}))})

(defn- run [capable opts]
  (let [fs (:filesystem (fakes/fake-filesystem))
        calls (atom [])
        system (fake-system fs capable calls)
        prepared (ralph/prepare! system "/run" (ralph/prd {} dag #{"a"}))
        result (ralph/run-loop! system prepared
                                (merge {:models ["cheap" "mid" "pricey"]
                                        :agent-argv ["agent" "--model" "{model}"]}
                                       opts))
        lines (str/split-lines (io/read-file fs "/run/ralph/iterations.jsonl"))]
    {:result result :calls @calls :fs fs
     :log (mapv json/read-str lines)}))

(deftest cheapest-capable-model-completes-the-prd
  (let [{:keys [result calls]} (run #{"cheap"} {})]
    (is (= "complete" (get result "status")))
    (is (= 2 (get result "iterations")) "one iteration per remaining story")
    (is (= ["cheap" "cheap"] (mapv :model calls)))
    (is (= "/run/ralph/prompt.md" (:stdin-path (first calls))))))

(deftest stuck-model-gets-five-tries-then-the-loop-escalates
  (let [{:keys [result calls log]} (run #{"mid"} {})]
    (is (= "complete" (get result "status")))
    (is (= (concat (repeat 5 "cheap") ["mid" "mid"]) (mapv :model calls)))
    (is (= "mid" (get (nth log 4) "escalated_to")))))

(deftest exhausted-ladder-stops-without-completion
  (let [{:keys [result calls]} (run #{} {:retries-per-model 2})]
    (is (= "exhausted" (get result "status")))
    (is (= 6 (count calls)) "2 tries on each of 3 models")
    (is (= 1 (get result "passing")))))

(deftest max-iterations-caps-the-loop
  (let [{:keys [result calls]} (run #{} {:max-iterations 3})]
    (is (= "max_iterations" (get result "status")))
    (is (= 3 (count calls)))))

(deftest unverified-complete-claim-does-not-stop-the-loop
  (let [fs (:filesystem (fakes/fake-filesystem))
        calls (atom 0)
        system {:fs fs :env {}
                :process (fn [{:keys [stdout-path]}]
                           (swap! calls inc)
                           (io/write-atomic! fs stdout-path ralph/complete-signal)
                           {:exit 0})}
        prepared (ralph/prepare! system "/run" (ralph/prd {} dag #{}))
        result (ralph/run-loop! system prepared {:models ["m"] :retries-per-model 2})
        log (mapv json/read-str (str/split-lines (io/read-file fs "/run/ralph/iterations.jsonl")))]
    (is (= "exhausted" (get result "status")))
    (is (= 2 @calls))
    (is (every? #(true? (get % "claim_unverified")) log))))

(deftest empty-model-ladder-is-rejected
  (let [fs (:filesystem (fakes/fake-filesystem))
        system {:fs fs :env {} :process (fn [_] {:exit 0})}
        prepared (ralph/prepare! system "/run" (ralph/prd {} dag #{}))]
    (is (thrown? Exception (ralph/run-loop! system prepared {:models []})))))
