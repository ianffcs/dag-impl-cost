(ns impl-dag.audit-pull-test
  "Exercise scripts/audit-pull.sh with a stub ssh that runs its command here."
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as shell]
            [clojure.string :as str]
            [clojure.test :refer [deftest is]]
            [impl-dag.scripted-agent :as test-fs]))

(defn- fixture []
  (let [dir (test-fs/temp-dir)
        stub (io/file dir "bin/ssh")]
    (.mkdirs (io/file dir "bin"))
    (.mkdirs (io/file dir "store"))
    (spit stub "#!/bin/sh\n[ -z \"${SSH_DOWN:-}\" ] || exit 255\nfor last; do :; done\nexec sh -c \"$last\"\n")
    (.setExecutable stub true)
    (spit (io/file dir "store/sources") (str "# comment\nledger " dir "/ledger.jsonl -p 1 user@host\n"))
    {:dir dir :ledger (io/file dir "ledger.jsonl") :copy (io/file dir "store/ledger.copy")
     :log (io/file dir "store/ledger.log")}))

(defn- pull! [{:keys [dir]} & {:as env}]
  (shell/sh "sh" "scripts/audit-pull.sh" (str dir "/store")
            :env (merge {"PATH" (str dir "/bin:/usr/bin:/bin")} env)))

(deftest growth-is-accepted-and-copied
  (let [{:keys [ledger copy log] :as f} (fixture)]
    (spit ledger "a\nb\n")
    (is (zero? (:exit (pull! f))))
    (spit ledger "c\n" :append true)
    (is (zero? (:exit (pull! f))))
    (is (= "a\nb\nc\n" (slurp copy)))
    (is (= 2 (count (re-seq #" ok " (slurp log)))))))

(deftest rewritten-or-shortened-history-is-reported-until-resolved
  (doseq [tampered ["a\nX\nc\n" "a\n" ""]]
    (let [{:keys [ledger copy log] :as f} (fixture)]
      (spit ledger "a\nb\n")
      (pull! f)
      (spit ledger tampered)
      (dotimes [_ 2]
        (let [{:keys [exit err]} (pull! f)]
          (is (= 1 exit) (pr-str tampered))
          (is (str/includes? err "changed"))))
      (is (= "a\nb\n" (slurp copy)))
      (is (str/includes? (slurp log) "CHANGED")))))

(deftest missing-and-unreachable-differ
  (let [{:keys [ledger copy log] :as f} (fixture)]
    (spit ledger "a\n")
    (pull! f)
    (is (= 3 (:exit (pull! f "SSH_DOWN" "1"))))
    (io/delete-file ledger)
    (is (= 1 (:exit (pull! f))))
    (is (= "a\n" (slurp copy)))
    (is (= ["ok" "unreachable" "MISSING"] (map #(second (str/split % #" ")) (str/split-lines (slurp log)))))))
