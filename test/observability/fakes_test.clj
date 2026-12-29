(ns observability.fakes-test
  (:require [clojure.test :refer [deftest is testing]]
            [observability.io :as io]
            [observability.fakes :as fakes])
  (:import [java.time Instant Duration]))

;; ---------------------------------------------------------------------------
;; Clock
;; ---------------------------------------------------------------------------

(deftest fake-clock-returns-given-instant
  (testing "fake-clock returns the instant it was created with"
    (let [now (Instant/now)
          fc (fakes/fake-clock now)]
      (is (= now (io/now (:clock fc)))))))

(deftest fake-clock-advance
  (testing "advance! moves the clock forward"
    (let [start (Instant/parse "2026-01-01T00:00:00Z")
          fc (fakes/fake-clock start)]
      (fakes/advance! fc (Duration/ofMinutes 5))
      (is (= (Instant/parse "2026-01-01T00:05:00Z")
             (io/now (:clock fc)))))))

(deftest fake-clock-set-instant
  (testing "set-instant! changes the clock to a specific instant"
    (let [start (Instant/parse "2026-01-01T00:00:00Z")
          later (Instant/parse "2026-06-15T12:30:00Z")
          fc (fakes/fake-clock start)]
      (fakes/set-instant! fc later)
      (is (= later (io/now (:clock fc)))))))

(deftest fake-clock-independent-instances
  (testing "two fake-clock instances do not share state"
    (let [fc1 (fakes/fake-clock (Instant/parse "2026-01-01T00:00:00Z"))
          fc2 (fakes/fake-clock (Instant/parse "2026-12-31T23:59:59Z"))]
      (fakes/advance! fc1 (Duration/ofHours 1))
      (is (= (Instant/parse "2026-01-01T01:00:00Z") (io/now (:clock fc1))))
      (is (= (Instant/parse "2026-12-31T23:59:59Z") (io/now (:clock fc2)))))))

;; ---------------------------------------------------------------------------
;; UuidGenerator
;; ---------------------------------------------------------------------------

(deftest fake-uuids-produces-sequential-uuids
  (testing "fake-uuids produces sequential deterministic UUIDs"
    (let [gen (fakes/fake-uuids)]
      (is (= (java.util.UUID/fromString "00000000-0000-0000-0000-000000000001")
             (io/next-uuid gen)))
      (is (= (java.util.UUID/fromString "00000000-0000-0000-0000-000000000002")
             (io/next-uuid gen)))
      (is (= (java.util.UUID/fromString "00000000-0000-0000-0000-000000000003")
             (io/next-uuid gen))))))

(deftest fake-uuids-independent-instances
  (testing "two fake-uuids instances have independent counters"
    (let [gen1 (fakes/fake-uuids)
          gen2 (fakes/fake-uuids)]
      (is (= (java.util.UUID/fromString "00000000-0000-0000-0000-000000000001")
             (io/next-uuid gen1)))
      (is (= (java.util.UUID/fromString "00000000-0000-0000-0000-000000000001")
             (io/next-uuid gen2))))))

;; ---------------------------------------------------------------------------
;; UserRunRepository
;; ---------------------------------------------------------------------------

(def sample-run
  {:schema-version 1
   :run-id (java.util.UUID/fromString "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
   :user-id "user-abc"
   :request-id "req-123"
   :created-at (java.util.Date.)
   :status :created})

(deftest fake-repository-insert-and-find
  (testing "insert-run! returns {:ok? true :run run} and find-run retrieves it"
    (let [repo (fakes/fake-repository)
          result (io/insert-run! repo sample-run)]
      (is (:ok? result))
      (is (= sample-run (:run result)))
      (is (= sample-run (io/find-run repo (:run-id sample-run)))))))

(deftest fake-repository-find-by-request-id
  (testing "find-run-by-request-id retrieves the run"
    (let [repo (fakes/fake-repository)]
      (io/insert-run! repo sample-run)
      (is (= sample-run (io/find-run-by-request-id repo "req-123"))))))

(deftest fake-repository-duplicate-request-id
  (testing "insert-run! with duplicate request-id returns error"
    (let [repo (fakes/fake-repository)
          run2 (assoc sample-run
                      :run-id (java.util.UUID/randomUUID)
                      :request-id "req-123")]
      (io/insert-run! repo sample-run)
      (is (= {:ok? false :error :duplicate-request-id}
             (io/insert-run! repo run2))))))

(deftest fake-repository-find-nonexistent
  (testing "find-run and find-run-by-request-id return nil for missing runs"
    (let [repo (fakes/fake-repository)]
      (is (nil? (io/find-run repo (java.util.UUID/randomUUID))))
      (is (nil? (io/find-run-by-request-id repo "nonexistent"))))))

(deftest fake-repository-independent-instances
  (testing "two fake-repository instances do not share state"
    (let [repo1 (fakes/fake-repository)
          repo2 (fakes/fake-repository)]
      (io/insert-run! repo1 sample-run)
      (is (some? (io/find-run repo1 (:run-id sample-run))))
      (is (nil? (io/find-run repo2 (:run-id sample-run)))))))

;; ---------------------------------------------------------------------------
;; OutboxOffsetStore
;; ---------------------------------------------------------------------------

(deftest fake-offset-store-read-write
  (testing "write-offset! then read-offset returns the same offset"
    (let [store (fakes/fake-offset-store)]
      (io/write-offset! store :source-a 42)
      (is (= 42 (io/read-offset store :source-a))))))

(deftest fake-offset-store-read-unwritten
  (testing "read-offset returns nil for unwritten source"
    (let [store (fakes/fake-offset-store)]
      (is (nil? (io/read-offset store :unknown))))))

(deftest fake-offset-store-overwrite
  (testing "write-offset! overwrites previous offset"
    (let [store (fakes/fake-offset-store)]
      (io/write-offset! store :source-a 10)
      (io/write-offset! store :source-a 20)
      (is (= 20 (io/read-offset store :source-a))))))

(deftest fake-offset-store-multiple-sources
  (testing "multiple sources have independent offsets"
    (let [store (fakes/fake-offset-store)]
      (io/write-offset! store :source-a 1)
      (io/write-offset! store :source-b 2)
      (is (= 1 (io/read-offset store :source-a)))
      (is (= 2 (io/read-offset store :source-b))))))

(deftest fake-offset-store-independent-instances
  (testing "two fake-offset-store instances do not share state"
    (let [s1 (fakes/fake-offset-store)
          s2 (fakes/fake-offset-store)]
      (io/write-offset! s1 :source 42)
      (is (nil? (io/read-offset s2 :source))))))

;; ---------------------------------------------------------------------------
;; EventPublisher
;; ---------------------------------------------------------------------------

(deftest fake-publisher-records-events
  (testing "publish! records the event and topic"
    (let [pub (fakes/fake-publisher)]
      (io/publish! (:publisher pub) :topic-a {:key "val1"})
      (is (= [{:topic :topic-a :event {:key "val1"}}]
             (fakes/published pub))))))

(deftest fake-publisher-multiple-events
  (testing "multiple publish! calls append in order"
    (let [pub (fakes/fake-publisher)]
      (io/publish! (:publisher pub) :topic-a {:id 1})
      (io/publish! (:publisher pub) :topic-b {:id 2})
      (is (= [{:topic :topic-a :event {:id 1}}
              {:topic :topic-b :event {:id 2}}]
             (fakes/published pub))))))

(deftest fake-publisher-empty-initial
  (testing "published returns empty vector before any publish"
    (let [pub (fakes/fake-publisher)]
      (is (= [] (fakes/published pub))))))

(deftest fake-publisher-independent-instances
  (testing "two fake-publisher instances do not share state"
    (let [pub1 (fakes/fake-publisher)
          pub2 (fakes/fake-publisher)]
      (io/publish! (:publisher pub1) :topic-a {:id 1})
      (is (= 1 (count (fakes/published pub1))))
      (is (= 0 (count (fakes/published pub2)))))))

;; ---------------------------------------------------------------------------
;; SchemaRegistry
;; ---------------------------------------------------------------------------

(deftest fake-schema-registry-register-and-fetch
  (testing "register-schema! returns an id and fetch-schema retrieves the schema"
    (let [reg (fakes/fake-schema-registry)]
      (is (= 1 (io/register-schema! reg :subject-a {:type :record :name "A"})))
      (is (= {:type :record :name "A"} (io/fetch-schema reg :subject-a))))))

(deftest fake-schema-registry-incrementing-ids
  (testing "register-schema! returns incrementing integer ids"
    (let [reg (fakes/fake-schema-registry)]
      (is (= 1 (io/register-schema! reg :subj-a {:a 1})))
      (is (= 2 (io/register-schema! reg :subj-b {:b 2})))
      (is (= 3 (io/register-schema! reg :subj-c {:c 3}))))))

(deftest fake-schema-registry-fetch-nonexistent
  (testing "fetch-schema returns nil for unknown subject"
    (let [reg (fakes/fake-schema-registry)]
      (is (nil? (io/fetch-schema reg :unknown-subject))))))

(deftest fake-schema-registry-independent-instances
  (testing "two fake-schema-registry instances do not share state"
    (let [reg1 (fakes/fake-schema-registry)
          reg2 (fakes/fake-schema-registry)]
      (io/register-schema! reg1 :subject {:a 1})
      (is (some? (io/fetch-schema reg1 :subject)))
      (is (nil? (io/fetch-schema reg2 :subject))))))

;; ---------------------------------------------------------------------------
;; FileSystem lock mutual exclusion under contention
;; ---------------------------------------------------------------------------

(deftest fake-filesystem-lock-excludes-concurrent-acquirers
  (testing "contended acquire-lock! hands out exactly one handle even when swap! retries"
    (dotimes [_ 200]
      (let [fs (:filesystem (fakes/fake-filesystem))
            start (java.util.concurrent.CountDownLatch. 1)
            handles (atom [])
            threads (mapv (fn [_]
                            (doto (Thread. (fn []
                                             (.await start)
                                             (when-let [h (io/acquire-lock! fs "/root/.locks/req-1")]
                                               (swap! handles conj h))))
                              (.start)))
                          (range 8))]
        (.countDown start)
        (doseq [^Thread t threads] (.join t))
        (is (= 1 (count @handles)))))))

;; ---------------------------------------------------------------------------
;; FileSystem deletion and modification-time facts (C06/P04)
;; ---------------------------------------------------------------------------

(deftest fake-filesystem-delete-and-last-modified
  (testing "writes stamp increasing mtimes; delete! removes content and mtime"
    (let [{:keys [filesystem]} (fakes/fake-filesystem)]
      (is (= 0 (io/last-modified filesystem "/r/a.md"))
          "paths never written read as 0, like java.io.File.lastModified")
      (io/write-atomic! filesystem "/r/a.md" "one")
      (io/write-atomic! filesystem "/r/b.md" "two")
      (let [ta (io/last-modified filesystem "/r/a.md")
            tb (io/last-modified filesystem "/r/b.md")]
        (is (pos? ta))
        (is (< ta tb) "later writes carry a strictly greater mtime"))
      (is (true? (io/delete! filesystem "/r/a.md")))
      (is (false? (io/delete! filesystem "/r/a.md")) "second delete finds nothing")
      (is (false? (io/delete! filesystem "/r/missing.md")))
      (is (nil? (io/read-file filesystem "/r/a.md")))
      (is (= 0 (io/last-modified filesystem "/r/a.md"))))))

(deftest fake-filesystem-explicit-mtimes-are-controllable
  (testing "tests control mtimes through the state atom for freshness scenarios"
    (let [{:keys [filesystem state]} (fakes/fake-filesystem)]
      (io/write-atomic! filesystem "/r/dag.json" "{}")
      (io/write-atomic! filesystem "/r/n/done.md" "done")
      (swap! state assoc-in [:mtimes "/r/dag.json"] 5000)
      (swap! state assoc-in [:mtimes "/r/n/done.md"] 6000)
      (is (= 5000 (io/last-modified filesystem "/r/dag.json")))
      (is (= 6000 (io/last-modified filesystem "/r/n/done.md"))))))

;; ---------------------------------------------------------------------------
;; C02/P08: RollupStore and ConsumerOffsetStore fakes
;; ---------------------------------------------------------------------------

(deftest fake-rollup-store-records-every-projection-once
  (testing "every protocol method records its natural-key projection"
    (let [{:keys [rollup-store state]} (fakes/fake-rollup-store)
          metrics {:gross-spend-usd 1.0 :accepted-spend-usd 0.5}]
      (io/upsert-node-rollup! rollup-store "run-1" "node-1" metrics)
      (io/upsert-run-rollup! rollup-store "run-1" metrics)
      (io/upsert-user-rollup! rollup-store "user-1" "2025-01-15T10:00:00Z"
                              "2025-01-15T11:00:00Z" metrics)
      (is (= metrics (get-in @state [:node-rollups "run-1" "node-1"])))
      (is (= metrics (get-in @state [:run-rollups "run-1"])))
      (is (= {:period-end "2025-01-15T11:00:00Z" :metrics metrics}
             (get-in @state [:user-rollups ["user-1" "2025-01-15T10:00:00Z"]])))
      (is (= [[:node "run-1" "node-1" metrics]
              [:run "run-1" metrics]
              [:user "user-1" "2025-01-15T10:00:00Z" "2025-01-15T11:00:00Z" metrics]]
             (:calls @state))))))

(deftest fake-rollup-store-replaces-natural-keys-and-fail-on
  (testing "re-upserting a natural key replaces, and :fail-on aborts"
    (let [{:keys [rollup-store state]} (fakes/fake-rollup-store)]
      (io/upsert-run-rollup! rollup-store "run-1" {:gross-spend-usd 1.0})
      (io/upsert-run-rollup! rollup-store "run-1" {:gross-spend-usd 2.0})
      (is (= {:gross-spend-usd 2.0} (get-in @state [:run-rollups "run-1"])))
      (is (= 2 (count (:calls @state)))))
    (let [{:keys [rollup-store]} (fakes/fake-rollup-store {:fail-on #{:node}})]
      (is (thrown? clojure.lang.ExceptionInfo
                   (io/upsert-node-rollup! rollup-store "r" "n" {:gross-spend-usd 1.0}))))))

(deftest fake-consumer-offset-store-reads-and-writes
  (testing "offsets round-trip per (topic, partition, group-id) and :fail-on aborts"
    (let [{:keys [offset-store state]} (fakes/fake-consumer-offset-store)]
      (is (nil? (io/read-consumer-offset offset-store "t" 0 "g")))
      (io/write-consumer-offset! offset-store "t" 0 "g" 42)
      (io/write-consumer-offset! offset-store "t" 0 "g" 43)
      (is (= 43 (io/read-consumer-offset offset-store "t" 0 "g")))
      (is (= {["t" 0 "g"] 43} (:offsets @state)))
      (is (= [[:write "t" 0 "g" 42] [:write "t" 0 "g" 43]] (:calls @state))))
    (let [{:keys [offset-store]} (fakes/fake-consumer-offset-store {:fail-on #{:write}})]
      (is (thrown? clojure.lang.ExceptionInfo
                   (io/write-consumer-offset! offset-store "t" 0 "g" 1))))))

;; ---------------------------------------------------------------------------
;; C02/P09: EventStore fake
;; ---------------------------------------------------------------------------

(deftest fake-event-store-dedupes-by-event-id
  (testing "insert-event! stores once per event_id; find-event-by-id reads back; :fail-on aborts"
    (let [{:keys [event-store state]} (fakes/fake-event-store)
          event {:event_id "evt-1" :event_type "usage" :run_id "r"}]
      (is (= event (io/insert-event! event-store event)))
      (is (nil? (io/insert-event! event-store event)) "replay dedupes to nil")
      (is (= event (io/find-event-by-id event-store "evt-1")))
      (is (nil? (io/find-event-by-id event-store "missing")))
      (is (= 2 (count (:calls @state))))
      (is (= {"evt-1" event} (:events @state))))
    (let [{:keys [event-store]} (fakes/fake-event-store {:fail-on #{:insert}})]
      (is (thrown? clojure.lang.ExceptionInfo
                   (io/insert-event! event-store {:event_id "x"}))))))

;; ---------------------------------------------------------------------------
;; Ordered effect log and failure injection (architecture refactor contract)
;; ---------------------------------------------------------------------------

(deftest fake-filesystem-effect-log-records-call-order
  (testing "every protocol call is appended to the ordered log, attempts included"
    (let [{:keys [filesystem state]} (fakes/fake-filesystem {:fail-reads #{"bad"}})]
      (io/mkdirs! filesystem "/r")
      (io/write-atomic! filesystem "/r/a.md" "one")
      (io/append-line! filesystem "/r/log" "line")
      (io/exists? filesystem "/r/a.md")
      (io/read-file filesystem "/r/a.md")
      (is (thrown? clojure.lang.ExceptionInfo (io/read-file filesystem "bad"))
          "injected read failure raises, but the attempt is still logged")
      (io/last-modified filesystem "/r/a.md")
      (io/delete! filesystem "/r/a.md")
      (let [handle (io/acquire-lock! filesystem "/r/lock")]
        (io/release-lock! filesystem handle))
      (let [held (io/acquire-lock! filesystem "/r/held")]
        (is (some? held))
        (is (nil? (io/acquire-lock! filesystem "/r/held")) "contended acquire returns nil"))
      (io/list-dir filesystem "/r")
      (is (= [[:mkdirs "/r"]
              [:write "/r/a.md"]
              [:append "/r/log"]
              [:exists "/r/a.md"]
              [:read "/r/a.md"]
              [:read "bad"]
              [:last-modified "/r/a.md"]
              [:delete "/r/a.md"]
              [:acquire "/r/lock"]
              [:release "/r/lock"]
              [:acquire "/r/held"]
              [:acquire "/r/held"]
              [:list-dir "/r"]]
             (fakes/effect-log {:state state}))))))

(deftest fake-filesystem-failure-injection-contract
  (testing "writes, reads, lock acquisition, and release inject with original shapes"
    (testing ":fail-writes throws before any content lands, attempt logged"
      (let [{:keys [filesystem state]} (fakes/fake-filesystem {:fail-writes #{"x"}})]
        (is (thrown? clojure.lang.ExceptionInfo (io/write-atomic! filesystem "x" "c")))
        (is (nil? (io/read-file filesystem "x")) "no partial content")
        (is (= [[:write "x"] [:read "x"]] (fakes/effect-log {:state state})))))
    (testing ":fail-locks raises and leaves no lock held"
      (let [{:keys [filesystem state]} (fakes/fake-filesystem {:fail-locks #{"l"}})]
        (is (thrown? clojure.lang.ExceptionInfo (io/acquire-lock! filesystem "l")))
        (is (= #{} (:locks @state)) "a failed acquisition must not hold the lock")
        (is (some? (io/acquire-lock! filesystem "other"))
            "an unrelated path is still acquirable")))
    (testing ":fail-releases raises and keeps the lock held"
      (let [{:keys [filesystem state]} (fakes/fake-filesystem {:fail-releases #{"l"}})
            handle (io/acquire-lock! filesystem "l")]
        (is (thrown? clojure.lang.ExceptionInfo (io/release-lock! filesystem handle)))
        (is (= #{"l"} (:locks @state)))
        (is (nil? (io/acquire-lock! filesystem "l")) "still held after failed release")
        (is (= [[:acquire "l"] [:release "l"] [:acquire "l"]]
               (fakes/effect-log {:state state})))))
    (testing "release of a nil handle is a no-op and logs nothing"
      (let [{:keys [filesystem state]} (fakes/fake-filesystem)]
        (is (nil? (io/release-lock! filesystem nil)))
        (is (= [] (fakes/effect-log {:state state})))))))

(deftest fake-closeable-logs-closes-and-injects-failures
  (testing "close attempts are logged in order; :fail-on :close throws after logging"
    (let [{:keys [closeable state]} (fakes/fake-closeable)]
      (.close ^java.lang.AutoCloseable closeable)
      (.close ^java.lang.AutoCloseable closeable)
      (is (= [:close :close] (:calls @state)))
      (is (true? (:closed? @state))))
    (let [{:keys [closeable state]} (fakes/fake-closeable {:fail-on #{:close}})]
      (is (thrown? clojure.lang.ExceptionInfo (.close ^java.lang.AutoCloseable closeable)))
      (is (= [:close] (:calls @state)) "the attempt is still observable")
      (is (false? (:closed? @state)) "a failed close released nothing"))))
