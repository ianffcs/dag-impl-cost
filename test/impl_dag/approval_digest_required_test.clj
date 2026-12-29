(ns impl-dag.approval-digest-required-test
  "TM-03: an approval opens dispatch only when it names the digest of the DAG
  and routing it approves."
  (:refer-clojure :exclude [run!])
  (:require [clojure.data.json :as json]
            [clojure.java.io :as io]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.cli :as cli]
            [impl-dag.revisions :as revisions]
            [impl-dag.role-election :as role-election]
            [impl-dag.scripted-agent :as sa]
            [impl-dag.system :as system]))

(def ^:private digest-command "impl-dag adaptive digest")

(defn- enter
  "One command through the CLI; returns {:exit :out :err}."
  [system & argv]
  (let [out (java.io.StringWriter.) err (java.io.StringWriter.)]
    (binding [*out* out *err* err]
      {:exit (cli/main (vec argv) (sa/in-worktree system argv)) :out (str out) :err (str err)})))

(defn- system-with [agent]
  (assoc (system/make-system {:env {} :fetch (fn [] sa/default-models)}) :agent agent))

(defn- validate! [system dir]
  (enter system "validate" "--profile" "cost" "--out-dir" dir "--routing" (str dir "/routing.json")))

(defn- run! [system dir]
  (enter system "run" "--profile" "cost" "--out-dir" dir "--routing" (str dir "/routing.json")))

(defn- read-doc [dir file] (json/read-str (slurp (io/file dir file))))

(defn- write-doc! [dir file value] (spit (io/file dir file) (json/write-str value)))

(defn- node-approvals [dir]
  (update-vals (revisions/node-content-digests (read-doc dir "dag.json") (read-doc dir "routing.json"))
               (fn [digest] {"digest" digest "decision" "accept"})))

(deftest an-approval-without-a-digest-never-dispatches
  (doseq [[label binding] {"no digest" {}
                           "null digest" {"digest" nil}
                           "blank digest" {"digest" " "}
                           "non-string digest" {"digest" 7}
                           "per-node approvals only" :nodes
                           "per-node approvals and a blank digest" :nodes-and-blank}]
    (testing label
      (let [dir (sa/build-out-dir! (sa/temp-dir))
            {:keys [agent calls]} (sa/scripted-agent)
            system (system-with agent)]
        (write-doc! dir "dag-review.json"
                    (merge {"decision" "accept" "confidence" "high" "rationale" "ok"}
                           (case binding
                             :nodes {"node_approvals" (node-approvals dir)}
                             :nodes-and-blank {"digest" "" "node_approvals" (node-approvals dir)}
                             binding)))
        (doseq [[command r] {"validate" (validate! system dir) "run" (run! system dir)}]
          (is (= 2 (:exit r)) (str command " " r))
          (is (str/includes? (:err r) "does not name the digest it approves") command)
          (is (str/includes? (:err r) digest-command) command))
        (is (empty? @calls) "no agent was started")
        (is (not (.exists (io/file dir "execution-decision.json"))))
        (is (not= (revisions/digest (read-doc dir "dag.json") (read-doc dir "routing.json"))
                  (get (read-doc dir "dag-review.json") "digest"))
            "neither command stamps the missing digest")))))

(deftest an-unbound-approval-is-refused-before-any-election-ask
  (let [dir (sa/build-out-dir! (sa/temp-dir))
        asks (atom 0)
        {:keys [agent]} (sa/scripted-agent)]
    (write-doc! dir "dag-review.json" {"decision" "accept"})
    (with-redefs [role-election/elect! (fn [& _] (swap! asks inc) {})]
      (is (= 2 (:exit (run! (system-with agent) dir)))))
    (is (zero? @asks))))

(deftest the-documented-manual-flow-binds-and-dispatches
  (let [dir (sa/build-out-dir! (sa/temp-dir) :review? false)
        {:keys [agent calls]} (sa/scripted-agent)
        system (system-with agent)
        _ (write-doc! dir "dag-review.json" {"decision" "accept" "confidence" "high" "rationale" "ok"})
        printed (enter system "adaptive" "digest"
                       "--dag" (str dir "/dag.json") "--routing" (str dir "/routing.json"))
        shown (enter system "adaptive" "review" "--print" "--out-dir" dir
                     "--dag" (str dir "/dag.json") "--routing" (str dir "/routing.json"))]
    (is (= 0 (:exit printed)) (str printed))
    (is (= 0 (:exit shown)) (str shown))
    (write-doc! dir "dag-review.json"
                (assoc (read-doc dir "dag-review.json")
                       "digest" (get (json/read-str (:out printed)) "digest")))
    (is (= 0 (:exit (validate! system dir))))
    (is (= 0 (:exit (run! system dir))))
    (is (seq @calls))))

(deftest a-stale-approval-is-refused
  (let [dir (sa/build-out-dir! (sa/temp-dir))
        {:keys [agent calls]} (sa/scripted-agent)
        system (system-with agent)]
    (write-doc! dir "dag.json" (assoc-in (read-doc dir "dag.json") ["nodes" 0 "brief"] "another brief"))
    (doseq [r [(validate! system dir) (run! system dir)]]
      (is (= 2 (:exit r)))
      (is (str/includes? (:err r) "approval is stale")))
    (is (empty? @calls))))

(deftest per-node-approvals-still-carry-unchanged-nodes
  (let [dir (sa/build-out-dir! (sa/temp-dir))
        {:keys [agent]} (sa/scripted-agent)
        system (system-with agent)
        before (read-doc dir "dag-review.json")]
    (write-doc! dir "dag.json" (assoc-in (read-doc dir "dag.json") ["nodes" 1 "brief"] "brief b, refined"))
    (write-doc! dir "dag-review.json" (assoc before "node_approvals" (node-approvals dir)))
    (is (= 0 (:exit (validate! system dir))))
    (is (= 0 (:exit (run! system dir))))))

(deftest adaptive-activation-refuses-an-unbound-approval
  (let [dir (sa/build-out-dir! (sa/temp-dir))
        out-dir (str dir "/adaptive")]
    (write-doc! dir "dag-review.json" {"decision" "accept"})
    (let [r (enter (system-with nil) "adaptive" "activate" "--out-dir" out-dir
                   "--dag" (str dir "/dag.json") "--routing" (str dir "/routing.json")
                   "--review" (str dir "/dag-review.json"))]
      (is (= 2 (:exit r)))
      (is (str/includes? (:err r) "review digest does not match")))))
