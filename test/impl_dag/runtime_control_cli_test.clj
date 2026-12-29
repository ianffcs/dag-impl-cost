(ns impl-dag.runtime-control-cli-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [impl-dag.adaptive-cli :as adaptive-cli]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.run-store :as run-store]
            [observability.io :as io]))

(deftest control-command-is-json-only
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            store (run-store/run-store system dir)
            request-path (str dir "/control-request.json")
            request {"run_id" "run-cli" "revision_id" "rev-A" "command_id" "cmd-cli"
                     "expected_control_version" 0 "action" "pause"}]
        (run-store/update! system store #(assoc % "feature_id" "run-cli" "active_revision" "rev-A"))
        (io/write-atomic! (:fs system) request-path (json/write-str request))
        (let [output (with-out-str
                       (is (= 0 (adaptive-cli/command system
                                                      ["control" "--out-dir" dir
                                                       "--request" request-path]))))]
          (is (= {"requested_state" "paused" "observed_state" "running"
                  "control_version" 1 "acknowledged_version" 0}
                 (json/read-str output)))
          (is (= 1 (get-in (run-store/load-manifest system store)
                           ["runtime_control" "control_version"]))))))))

(deftest invalid-command-is-nonmutating
  (fx/with-temp-dir
    (fn [dir]
      (let [system (fx/make-system)
            store (run-store/run-store system dir)
            request-path (str dir "/control-request.json")
            request {"run_id" "run-cli" "revision_id" "rev-A" "command_id" "cmd-cli"
                     "expected_control_version" 0 "action" "pause"}]
        (run-store/update! system store #(assoc % "feature_id" "run-cli" "active_revision" "rev-A"))
        (let [before (slurp (:manifest-path store))]
          (doseq [invalid [(assoc request "action" "launch")
                           (assoc request "revision_id" "stale-revision")]]
            (io/write-atomic! (:fs system) request-path (json/write-str invalid))
            (is (thrown? clojure.lang.ExceptionInfo
                         (adaptive-cli/command system ["control" "--out-dir" dir
                                                       "--request" request-path])))
            (is (= before (slurp (:manifest-path store)))))
          (io/write-atomic! (:fs system) request-path "{")
          (is (thrown? clojure.lang.ExceptionInfo
                       (adaptive-cli/command system ["control" "--out-dir" dir
                                                     "--request" request-path])))
          (is (= before (slurp (:manifest-path store)))))))))
