(ns impl-dag.fixtures.failure-injection.manifest-test
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.failure-injection-test :as fault]
            [impl-dag.run-store :as store]
            [impl-dag.system :as system]
            [observability.filesystem :as fs]))

(defn- begin [sys s]
  (store/begin-attempt! sys s "node-1" nil {} "model-a"))

(deftest interrupted-manifest-replacement
  (fault/with-run
    (fn [dir]
      (let [sys (system/make-system)
            s (store/run-store sys (str dir))
            attempt (begin sys s)
            ran (atom 0)
            crash! (fn [tmp target]
                     (is (= "manifest.json" (str (.getFileName target))))
                     (is (re-find #"\"done\"" (slurp (str tmp))))
                     (throw (Error. "lost power before rename")))]
        ;; Stop after writing temporary bytes, before the atomic replacement.
        (is (thrown-with-msg? Error #"lost power"
                              (with-redefs-fn {#'fs/preserve-permissions! crash!}
                                #(store/execute-attempt!
                                  sys s attempt (fn [_] (swap! ran inc) {})
                                  {:settle (fn [_ _] {})}))))
        (dotimes [_ 2]
          (let [reopened (store/open-existing sys (str dir))]
            (is (= [attempt] (store/recover! sys reopened)))
            (is (thrown-with-msg? clojure.lang.ExceptionInfo #"unresolved running attempt"
                                  (begin sys reopened)))
            (is (empty? (get (store/load-manifest sys reopened) "accepted")))))
        (is (= 1 @ran))))))

(deftest ambiguous-and-failed-processes-survive-reopening
  (doseq [[injection kind] [[:ambiguous "uncertain-completion"]
                            [:timeout "dispatcher-timeout"] [:stale-index "envelope-failed"]
                            [:malformed nil] [:router-offline "router-unavailable"]]]
    (testing (name injection)
      (fault/with-run
        (fn [dir]
          (let [sys (system/make-system)
                s (store/run-store sys (str dir))
                attempt (begin sys s)
                id (get attempt "id")
                calls (atom [])
                execute (fault/worker dir calls injection)]
            (is (thrown? clojure.lang.ExceptionInfo
                         (store/execute-attempt!
                          sys s attempt #(execute (fault/node id) {} %)
                          {:settle (fn [_ _] {})})))
            (let [reopened (store/open-existing sys (str dir))
                  manifest (store/load-manifest sys reopened)
                  record (get-in manifest ["attempts" id])]
              (is (= "failed" (get record "state")))
              (is (seq (get record "error")))
              (when kind (is (= kind (get record "error_kind"))))
              (is (empty? (get manifest "accepted")))
              (is (empty? (store/recover! sys reopened)))
              (is (= [id] (keys (get manifest "attempts"))))
              (is (= (if (= injection :stale-index) 0 1)
                     (count (filter #{"subagent" "run"} @calls))))
              (is (= "baseline" (slurp (io/file dir "repo/file.txt")))))))))))
