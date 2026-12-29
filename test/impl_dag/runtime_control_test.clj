(ns impl-dag.runtime-control-test
  (:require [clojure.java.io :as jio]
            [clojure.test :refer [deftest is]]
            [impl-dag.run-store :as run-store]
            [impl-dag.runtime-control :as control]
            [impl-dag.scripted-agent :as test-fs]
            [impl-dag.system :as system]))

(deftest pause-does-not-acquire-owner
  (let [sys (system/make-system)
        out-dir (test-fs/temp-dir)
        store (run-store/run-store sys out-dir)]
    (run-store/update! sys store #(assoc % "feature_id" "run-1" "active_revision" "rev-A"))
    (run-store/with-owner sys store
      (fn []
        (let [response (control/command! sys out-dir
                                         {"run_id" "run-1"
                                          "revision_id" "rev-A"
                                          "command_id" "cmd-1"
                                          "expected_control_version" 0
                                          "action" "pause"})]
          (is (= "paused" (get response "requested_state")))
          (is (= 1 (get response "control_version")))
          (is (= "paused" (get-in (run-store/load-manifest sys store)
                                  ["runtime_control" "requested_state"])))
          (is (empty? (get (run-store/load-manifest sys store) "attempts"))))))))

(deftest idempotent-and-stale-commands
  (let [sys (system/make-system)
        out-dir (test-fs/temp-dir)
        store (run-store/run-store sys out-dir)
        request {"run_id" "run-1" "revision_id" "rev-A" "command_id" "cmd-1"
                 "expected_control_version" 0 "action" "pause"}]
    (run-store/update! sys store #(assoc % "feature_id" "run-1" "active_revision" "rev-A"))
    (let [first (control/command! sys out-dir request)
          repeated (control/command! sys out-dir request)]
      (is (= first repeated))
      (is (= 1 (get-in (run-store/load-manifest sys store) ["runtime_control" "control_version"]))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"stale"
                          (control/command! sys out-dir
                                            (assoc request "command_id" "cmd-2"))))
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"reused"
                          (control/command! sys out-dir (assoc request "action" "resume"))))
    (is (= "paused" (get-in (run-store/load-manifest sys store)
                             ["runtime_control" "requested_state"])))
    (is (= 1 (get-in (run-store/load-manifest sys store) ["runtime_control" "control_version"])))))

(deftest control-never-initializes-or-rebinds
  (let [sys (system/make-system)
        out-dir (test-fs/temp-dir)
        request {"run_id" "run-1" "revision_id" "rev-A" "command_id" "cmd-1"
                 "expected_control_version" 0 "action" "pause"}]
    (is (thrown? clojure.lang.ExceptionInfo (control/command! sys out-dir request)))
    (is (not (.exists (jio/file out-dir ".adaptive"))))
    (let [store (run-store/run-store sys out-dir)]
      (run-store/update! sys store #(assoc % "feature_id" "run-1" "active_revision" "rev-B"))
      (is (thrown-with-msg? clojure.lang.ExceptionInfo #"does not match"
                            (control/command! sys out-dir request)))
      (is (nil? (get-in (run-store/load-manifest sys store) ["runtime_control" "control_version"])))
      (is (empty? (get (run-store/load-manifest sys store) "attempts"))))))

(defn- acquires-within-ms?
  "True when thunk acquires the run's owner lock without blocking past timeout."
  [sys store thunk ms]
  (not= :timed-out (deref (future (run-store/with-owner sys store thunk)) ms :timed-out)))

(deftest command-releases-the-manifest-lock-on-success-and-on-rejection
  (let [sys (system/make-system)
        out-dir (test-fs/temp-dir)
        store (run-store/run-store sys out-dir)
        request {"run_id" "run-1" "revision_id" "rev-A" "command_id" "cmd-1"
                 "expected_control_version" 0 "action" "pause"}]
    (run-store/update! sys store #(assoc % "feature_id" "run-1" "active_revision" "rev-A"))
    (control/command! sys out-dir request)
    (is (acquires-within-ms? sys store (constantly :released) 2000)
        "a committed pause releases the manifest lock")
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"stale"
                          (control/command! sys out-dir (assoc request "command_id" "cmd-2"))))
    (is (acquires-within-ms? sys store (constantly :released) 2000)
        "a rejected command also releases the manifest lock")
    (is (= 1 (get-in (run-store/load-manifest sys store) ["runtime_control" "control_version"])))
    (is (empty? (get (run-store/load-manifest sys store) "attempts"))
        "control commands never admit attempts")))
