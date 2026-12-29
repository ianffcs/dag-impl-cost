(ns impl-dag.accepted-results-test
  "Readers that use an accepted result refuse a stale or corrupt attempt."
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.adaptive-fixtures :as fx]
            [impl-dag.graph :as graph]
            [impl-dag.redispatch-plan :as redispatch-plan]
            [impl-dag.revisions :as revisions]
            [impl-dag.run-store :as store]))

(defn- with-accepted-a
  "Call f with a graph app, its revision id and the accepted attempt id of a."
  [f]
  (fx/with-temp-dir
   (fn [dir]
     (let [system (fx/make-system)
           s (store/run-store system dir)
           bundle (fx/reviewed (fx/dag-of (fx/node "a" []) (fx/node "b" []))
                               (fx/routing-for "a" "b"))
           revision (revisions/activate! system s bundle nil)
           id (get (fx/done-attempt! system s "a" revision {}) "id")]
       (store/accept-attempt! system s id revision {})
       (f {:system system :store s :out-dir dir} revision id)))))

(defn- corrupt-attempt! [{:keys [store]} id field value]
  (store/update! (:system store) store #(assoc-in % ["attempts" id field] value)))

(def ^:private stale-fields
  {"node_id" "b" "state" "failed" "revision_id" "older-revision"})

(defn- backward-evidence
  "Evidence that a backward pass hands to diagnosis for node a."
  [{:keys [system] :as app} revision]
  (let [seen (atom {})
        settings (into {} (for [id ["a" "b"]]
                            [id {"backward" {"model" nil "retries" 0}}]))
        {:keys [record future]} (graph/launch-pass!
                          app {"direction" "backward" "revision_id" revision "settings" settings}
                          {:system system
                           :executor (fn [node evidence & _]
                                       (swap! seen assoc (get node "id") evidence)
                                       {:state "done" :markdown "# done"})
                           :distill (fn [_ _ markdown] {:markdown markdown})})]
    (is (not= :timeout (deref future 10000 :timeout)))
    (is (= (if (contains? @seen "a") "done" "missing_evidence")
           (get-in (store/load-manifest (:system app) (:store app))
                   ["passes" (get record "id") "nodes" "a" "state"]))
        "the pass records whether node a had evidence")
    (get @seen "a")))

(deftest diagnosis-evidence-uses-only-checked-accepted-results
  (testing "a valid accepted result is evidence"
    (with-accepted-a
      (fn [app revision id]
        (is (= [id] (map #(get % "id") (backward-evidence app revision)))))))
  (doseq [[field value] stale-fields]
    (testing (str "stale " field)
      (with-accepted-a
        (fn [app revision id]
          (corrupt-attempt! app id field value)
          (is (empty? (backward-evidence app revision)))))))
  (testing "changed artifact"
    (with-accepted-a
      (fn [{:keys [store] :as app} revision id]
        (fx/write-file! (str (store/attempt-dir store id) "/result.md") "changed")
        (is (empty? (backward-evidence app revision)))))))

(deftest graph-node-refuses-an-accepted-attempt-that-does-not-match
  (with-accepted-a
    (fn [app _ id]
      (is (= id (get-in (graph/node app "a") ["attempt" "id"])))
      (is (nil? (get (graph/node app "b") "attempt")))))
  (doseq [[field value] stale-fields]
    (testing (str "stale " field)
      (with-accepted-a
        (fn [app _ id]
          (corrupt-attempt! app id field value)
          (is (= "accepted attempt does not match the revision"
                 (fx/thrown-message #(graph/node app "a"))))))))
  (testing "missing attempt"
    (with-accepted-a
      (fn [{:keys [store] :as app} _ id]
        (store/update! (:system store) store #(update % "attempts" dissoc id))
        (is (= "accepted attempt does not match the revision"
               (fx/thrown-message #(graph/node app "a")))))))
  (testing "changed artifact keeps its own message"
    (with-accepted-a
      (fn [{:keys [store] :as app} _ id]
        (fx/write-file! (str (store/attempt-dir store id) "/result.md") "changed")
        (is (= "artifact fingerprint mismatch"
               (fx/thrown-message #(graph/node app "a"))))))))

(deftest transition-does-not-carry-an-attempt-from-outside-the-parent-revision
  (let [parent {"id" "r2" "dag" (fx/dag-of (fx/node "a" [])) "routing" (fx/routing-for "a")}
        child (assoc parent "id" "r3")
        manifest {"active_revision" "r2"
                  "revisions" [{"id" "r1"} parent]
                  "accepted" {"a" "a1"}
                  "attempts" {"a1" {"id" "a1" "node_id" "a" "state" "done" "revision_id" "r1"
                                    "inputs" {"dependencies" {}}}}}
        plan #(select-keys (redispatch-plan/transition-plan % parent child) [:carried :redispatched])]
    (testing "an attempt from an older revision that the parent did not carry"
      (is (= {:carried {} :redispatched {"a" :not-accepted}} (plan manifest))))
    (testing "an attempt that the parent carried"
      (is (= {:carried {"a" "a1"} :redispatched {}}
             (plan (assoc-in manifest ["revisions" 1 "carried"] {"a" "a1"})))))
    (testing "an attempt that ran in the parent"
      (is (= {:carried {"a" "a1"} :redispatched {}}
             (plan (assoc-in manifest ["attempts" "a1" "revision_id"] "r2")))))))
