(ns impl-dag.run-gates-test
  "Wiring of preflight and node audit into the `run` path."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.document :as document]
            [impl-dag.node-audit :as node-audit]
            [impl-dag.run :as run]
            [impl-dag.scripted-agent :as sa :refer [build-out-dir! node scripted-agent temp-dir]]
            [impl-dag.system :as system]))

(defn- rj [path] (json/read-str (slurp path)))

(defn- sys-with [agent]
  (assoc (system/make-system {:env {} :fetch (fn [] sa/default-models)}) :agent agent))

(defn- invoke [system dir]
  (let [out (java.io.StringWriter.) err (java.io.StringWriter.)]
    (binding [*out* out *err* err]
      (try {:exit (run/command (assoc system :worktree dir) ["--profile" "cost" "--out-dir" dir "--routing" "routing.json"])}
           (catch clojure.lang.ExceptionInfo e {:error (ex-message e)})))))

(deftest preflight-passes-and-is-recorded
  (let [dir (build-out-dir! (temp-dir))
        {:keys [agent]} (scripted-agent)
        r (invoke (sys-with agent) dir)]
    (is (= 0 (:exit r)) (str r))
    (is (= "passed" (get (rj (str dir "/preflight-result.json")) "status")))
    (is (= "passed" (get (rj (str dir "/write-scope-result.json")) "status")))
    (is (= "passed" (get (rj (str dir "/verdict-gate-result.json")) "status")))))

(deftest preflight-failure-aborts-before-any-stage
  (let [dir (build-out-dir! (temp-dir))
        _ (spit (str dir "/feature.json")
                (json/write-str {"id" "bad-id" "done_documentation" (str dir "/x.md")}))
        {:keys [agent calls]} (scripted-agent)
        r (invoke (sys-with agent) dir)]
    (is (str/includes? (str (:error r)) "must match feat-YYYYMMDD-slug-hexpid") (str r))
    (is (empty? @calls) "no stage ran")
    (let [res (rj (str dir "/preflight-result.json"))]
      (is (= "failed" (get res "status")))
      (is (str/includes? (get res "error") "feat-YYYYMMDD")))))

(deftest node-missing-declared-write-fails-run
  (let [dir (build-out-dir! (temp-dir) :nodes [(node "a" :writes ["x"])]
                            :decisions {"a" (#'sa/decision)})
        {:keys [agent]} (scripted-agent {} {:node-contract false})
        r (invoke (sys-with agent) dir)
        st (rj (str dir "/status.json"))]
    (is (some? (:error r)))
    (is (= "failed" (get-in st ["nodes" "a" "state"])))
    (is (str/includes? (str (get-in st ["nodes" "a" "error"])) "declared write 'x'"))
    (let [res (rj (str dir "/write-scope-result.json"))]
      (is (= "failed" (get res "status")))
      (is (= ["a"] (get res "nodes")))
      (is (= ["x"] (get res "paths")))
      (is (str/includes? (get res "error") "declared write 'x'")))))

(deftest node-missing-verdict-fails-run
  (let [dir (build-out-dir! (temp-dir) :nodes [(node "a" :writes [])]
                            :decisions {"a" (#'sa/decision)})
        {:keys [agent]} (scripted-agent {} {:node-contract false})
        r (invoke (sys-with agent) dir)
        st (rj (str dir "/status.json"))]
    (is (some? (:error r)))
    (is (= "failed" (get-in st ["nodes" "a" "state"])))
    (is (str/includes? (str (get-in st ["nodes" "a" "error"])) "no structured verdict"))
    (let [res (rj (str dir "/verdict-gate-result.json"))]
      (is (= "failed" (get res "status")))
      (is (= ["a"] (get res "nodes")))
      (is (str/includes? (get res "error") "no structured verdict")))))

(deftest verdict-failure-still-records-passed-write-scope
  (let [dir (build-out-dir! (temp-dir) :nodes [(node "a" :writes [])]
                            :decisions {"a" (#'sa/decision)})
        {:keys [agent]} (scripted-agent {} {:node-contract false})
        r (invoke (sys-with agent) dir)]
    (is (some? (:error r)))
    (is (= "failed" (get (rj (str dir "/verdict-gate-result.json")) "status")))
    (is (= "passed" (get (rj (str dir "/write-scope-result.json")) "status"))
        "the write-scope audit ran and passed before the verdict check failed")))

(deftest preflight-failure-leaves-write-scope-result-absent
  (let [dir (build-out-dir! (temp-dir))
        _ (spit (str dir "/feature.json")
                (json/write-str {"id" "bad-id" "done_documentation" (str dir "/x.md")}))
        {:keys [agent]} (scripted-agent)]
    (invoke (sys-with agent) dir)
    (is (not (.exists (java.io.File. (str dir "/write-scope-result.json")))))))

(deftest wave-write-scope-failure-is-recorded-with-both-nodes
  ;; `run` rejects unrelated overlapping writes during DAG validation, before
  ;; dispatch, so the wave audit's failure is injected to prove the recording.
  (let [dir (build-out-dir! (temp-dir) :mode "parallel"
                            :nodes [(node "a" :writes ["x"]) (node "b" :writes ["y"])])
        {:keys [agent]} (scripted-agent)
        r (with-redefs [node-audit/audit-wave-write-scopes
                        (fn [& _]
                          (throw (document/dag-error
                                  "ambiguous write-scope violation in parallel wave: a/b overlap on x/y; cannot attribute to a single node")))]
            (invoke (sys-with agent) dir))
        res (rj (str dir "/write-scope-result.json"))]
    (is (some? (:error r)) (str r))
    (is (= "failed" (get res "status")))
    (is (= ["a" "b"] (get res "nodes")))
    (is (str/includes? (get res "error") "parallel wave"))))

(deftest node-verdict-without-positive-check-fails-run
  (let [dir (build-out-dir! (temp-dir) :nodes [(node "a" :writes [])]
                            :decisions {"a" (#'sa/decision)})
        {:keys [agent]} (scripted-agent
                         {} {:node-contract false})
        agent* (fn [prompt model resume jp lp]
                 (let [r (agent prompt model resume jp lp)
                       v (second (re-find #"(?m)^(?:.*)Write JSON to this exact path:\n(.+)$" prompt))]
                   (when (and v (not (str/includes? prompt "Independently verify")))
                     (spit v (json/write-str {"checks" [{"what" "w" "passed" false}]
                                              "changed_files" [] "remaining_issues" []})))
                   r))
        r (invoke (sys-with agent*) dir)
        st (rj (str dir "/status.json"))]
    (is (some? (:error r)))
    (is (str/includes? (str (get-in st ["nodes" "a" "error"])) "no positive acceptance evidence"))
    (let [res (rj (str dir "/verdict-gate-result.json"))]
      (is (= "failed" (get res "status")))
      (is (= ["a"] (get res "nodes")))
      (is (str/includes? (get res "error") "no positive acceptance evidence")))))
