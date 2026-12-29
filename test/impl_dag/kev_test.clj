(ns impl-dag.kev-test
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.kev :as kev]
            [impl-dag.process :as process])
  (:import [java.lang ProcessHandle]))

(def ^:private lingering-server
  "Answers, but neither it nor its child ends by itself."
  "import sys,json,subprocess,os,time
child=subprocess.Popen(['sleep','60'])
for line in sys.stdin:
 r=json.loads(line)
 if r['method']=='initialize':
  print(json.dumps({'id':r['id'],'result':{}}),flush=True)
 elif r['method']=='tools/call':
  open(sys.argv[1],'w').write('%d %d'%(os.getpid(),child.pid))
  doc={'answers':{'q':{'choice':'yes'}}}
  print(json.dumps({'id':r['id'],'result':{'content':[{'type':'text','text':json.dumps(doc)}]}}),flush=True)
  time.sleep(60)")

(defn- alive? [pid]
  (.isPresent (.filter (ProcessHandle/of pid)
                       (reify java.util.function.Predicate (test [_ h] (.isAlive ^ProcessHandle h))))))

(defn- gone? [pid]
  (loop [n 100]
    (cond (not (alive? pid)) true
          (zero? n) false
          :else (do (Thread/sleep 20) (recur (dec n))))))

(defn- invoke-with
  "Invoke the server while `listing` (a fn of the call number and the real
  listing) stands in for the process table."
  [listing]
  (let [pids (java.io.File/createTempFile "kev" ".pids")
        real @#'process/tree-descendants
        calls (atom 0)]
    (try
      (with-redefs [process/tree-descendants (fn [h] (listing (swap! calls inc) #(real h)))]
        (let [answer (try (kev/invoke ["python3" "-u" "-c" lingering-server (str pids)] 20000
                                      {"state" {} "questions" {"q" {"type" "choice"}}})
                          (catch Exception e e))
              [server child] (map parse-long (str/split (slurp pids) #" "))]
          {:answer answer :calls @calls :server-gone? (gone? server)
           :child-gone? (gone? child) :child child}))
      (finally (.delete pids)))))

(defn- no-table [] (throw (RuntimeException. "Cannot allocate memory")))

(deftest a-failed-process-listing-does-not-replace-the-answer
  (testing "a later read still finds the children"
    (let [r (invoke-with (fn [n real] (if (= 1 n) (no-table) (real))))]
      (is (= {"answers" {"q" {"choice" "yes"}}} (:answer r)))
      (is (< 1 (:calls r)))
      (is (:server-gone? r))
      (is (:child-gone? r))))
  (testing "no read ever works"
    (let [r (invoke-with (fn [_ _] (no-table)))]
      (is (= {"answers" {"q" {"choice" "yes"}}} (:answer r)))
      (is (< 1 (:calls r)))
      (is (:server-gone? r))
      (.ifPresent (ProcessHandle/of (:child r))
                  (reify java.util.function.Consumer (accept [_ h] (.destroyForcibly ^ProcessHandle h)))))))

(deftest another-error-is-thrown-after-the-server-is-destroyed
  (let [r (invoke-with (fn [_ _] (throw (UnsupportedOperationException. "no process API"))))]
    (is (instance? UnsupportedOperationException (:answer r)))
    (is (:server-gone? r))
    (.ifPresent (ProcessHandle/of (:child r))
                (reify java.util.function.Consumer (accept [_ h] (.destroyForcibly ^ProcessHandle h))))))
