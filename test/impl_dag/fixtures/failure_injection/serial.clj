;; Run the process cases in a single, isolated Babashka sandbox.
;; Babashka cannot reflect FileLock.release. Every case owns a unique
;; temporary directory. The JVM tests retain the full cross-process lock.
(require '[clojure.test :as t]
         '[impl-dag.failure-injection-test]
         '[impl-dag.swe-dispatch :as dispatch])

(let [monitor (Object.)
      serialized (fn [_ _ _ f] (locking monitor (f)))]
  (with-redefs-fn {#'dispatch/with-worktree-lock serialized}
    (fn []
      (let [{:keys [fail error test]} (t/run-tests 'impl-dag.failure-injection-test)]
        (assert (pos? test))
        (assert (zero? (+ fail error)))))))
