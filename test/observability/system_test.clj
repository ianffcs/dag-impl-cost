(ns observability.system-test
  (:require [clojure.test :refer [deftest is testing]]
            [observability.system :as sut])
  (:import [java.io Closeable]
           [java.util.concurrent CountDownLatch TimeUnit]))

;; ---------------------------------------------------------------------------
;; Closeable map
;; ---------------------------------------------------------------------------

(deftest closeable-map-get
  (testing "closeable-map supports ILookup/get"
    (let [cm (sut/closeable-map {:a 1 :b 2} (fn []))]
      (is (= 1 (get cm :a)))
      (is (= 2 (get cm :b)))
      (is (nil? (get cm :c))))))

(deftest closeable-map-valAt
  (testing "closeable-map supports valAt with default"
    (let [cm (sut/closeable-map {:a 1} (fn []))]
      (is (= 1 (:a cm)))
      (is (= :default (:c cm :default))))))

(deftest closeable-map-close-runs-once
  (testing "close runs close-fn at most once"
    (let [call-count (atom 0)
          cm (sut/closeable-map {} (fn [] (swap! call-count inc)))]
      (.close ^Closeable cm)
      (.close ^Closeable cm)
      (.close ^Closeable cm)
      (is (= 1 @call-count)))))

(deftest closeable-map-assoc-returns-new
  (testing "assoc returns a new closeable-map sharing the same guard"
    (let [call-count (atom 0)
          cm1 (sut/closeable-map {:a 1} (fn [] (swap! call-count inc)))
          cm2 (assoc cm1 :b 2)]
      (is (= {:a 1 :b 2} (into {} cm2)))
      ;; Close the new one; the original should also be guarded
      (.close ^Closeable cm2)
      (.close ^Closeable cm1)
      (is (= 1 @call-count)))))

(deftest closeable-map-dissoc-returns-new
  (testing "dissoc returns a new closeable-map sharing the same guard"
    (let [call-count (atom 0)
          cm1 (sut/closeable-map {:a 1 :b 2} (fn [] (swap! call-count inc)))
          cm2 (dissoc cm1 :a)]
      (is (= {:b 2} (into {} cm2)))
      (.close ^Closeable cm2)
      (.close ^Closeable cm1)
      (is (= 1 @call-count)))))

;; ---------------------------------------------------------------------------
;; System builder — close order
;; ---------------------------------------------------------------------------

(deftest system-close-reverse-order
  (testing "close order is reverse of construction"
    (let [order (atom [])
          sys (sut/start-system
               [[:a (fn [_] (reify Closeable (close [_] (swap! order conj :a))))]
                [:b (fn [_] (reify Closeable (close [_] (swap! order conj :b))))]
                [:c (fn [_] (reify Closeable (close [_] (swap! order conj :c))))]])]
      (.close ^Closeable sys)
      (is (= [:c :b :a] @order)))))

(deftest system-double-close-runs-once
  (testing "double close runs close-fn at most once (via closeable-map guard)"
    (let [call-count (atom 0)
          sys (sut/start-system
               [[:a (fn [_] (reify Closeable (close [_] (swap! call-count inc))))]])]
      (.close ^Closeable sys)
      (.close ^Closeable sys)
      (is (= 1 @call-count)))))

;; ---------------------------------------------------------------------------
;; System builder — rollback
;; ---------------------------------------------------------------------------

(deftest system-rollback-closes-earlier-components
  (testing "constructor failure closes earlier components in reverse order"
    (let [close-order (atom [])]
      (try
        (sut/start-system
         [[:a (fn [_] (reify Closeable (close [_] (swap! close-order conj :a))))]
          [:b (fn [_] (reify Closeable (close [_] (swap! close-order conj :b))))]
          [:c (fn [_] (throw (RuntimeException. "ctor failed")))]])
        (is false "should have thrown")
        (catch Exception e
          ;; Components :a and :b should be closed in reverse order
          (is (= [:b :a] @close-order))
          (is (= :start-failed (-> e ex-data :type)))
          (is (= :c (-> e ex-data :key))))))))

(deftest system-rollback-rethrows-original
  (testing "rollback rethrows original exception wrapped"
    (let [original-msg "ctor boom"]
      (try
        (sut/start-system
         [[:a (fn [_] (reify Closeable (close [_] (fn []))))]
          [:b (fn [_] (throw (RuntimeException. original-msg)))]])
        (is false "should have thrown")
        (catch Exception e
          (is (= :start-failed (-> e ex-data :type)))
          (is (= :b (-> e ex-data :key)))
          (is (instance? RuntimeException (.getCause e)))
          (is (= original-msg (.getMessage (.getCause e)))))))))

;; ---------------------------------------------------------------------------
;; System builder — aggregated close failure
;; ---------------------------------------------------------------------------

(deftest system-close-aggregates-failures
  (testing "close failure contains every failing key"
    (let [sys (sut/start-system
               [[:a (fn [_] (reify Closeable (close [_] (throw (RuntimeException. "a fail")))))]
                [:b (fn [_] (reify Closeable (close [_] (throw (RuntimeException. "b fail")))))]
                [:c (fn [_] (reify Closeable (close [_] (fn []))))]])]
      (try
        (.close ^Closeable sys)
        (is false "should have thrown")
        (catch Exception e
          (is (= :close-failed (-> e ex-data :type)))
          (let [failures (-> e ex-data :failures)]
            (is (= 2 (count failures)))
            (is (some #(= :a (:key %)) failures))
            (is (some #(= :b (:key %)) failures))))))))

;; ---------------------------------------------------------------------------
;; System builder — with-open
;; ---------------------------------------------------------------------------

(deftest system-with-open
  (testing "system works with with-open"
    (let [closed (atom [])
          result (atom nil)]
      (with-open [sys (sut/start-system
                       [[:a (fn [_] (reify Closeable (close [_] (swap! closed conj :a))))]
                        [:b (fn [_] (reify Closeable (close [_] (swap! closed conj :b))))]])]
        (reset! result (get sys :a)))
      (is (some? @result))
      (is (= [:b :a] @closed)))))

;; ---------------------------------------------------------------------------
;; Shutdown hook
;; ---------------------------------------------------------------------------

(deftest shutdown-hook-deregister
  (testing "deregister fn removes the hook"
    (let [called (atom false)
          sys (sut/closeable-map {} (fn [] (reset! called true)))
          deregister (sut/register-shutdown-hook! sys)]
      ;; Deregister, then the hook should NOT run on JVM exit
      (deregister)
      ;; We can't easily test that the hook doesn't run without exiting JVM,
      ;; but we can verify deregister returns without throwing
      (is (false? @called)))))

(deftest shutdown-hook-deregister-idempotent
  (testing "deregister is idempotent (second call may throw IllegalStateException)"
    (let [sys (sut/closeable-map {} (fn []))
          deregister (sut/register-shutdown-hook! sys)]
      (deregister)
      ;; Second deregister should not throw (catches IllegalStateException)
      (deregister)
      (is true "second deregister did not throw"))))

;; ---------------------------------------------------------------------------
;; Async worker
;; ---------------------------------------------------------------------------

(deftest async-worker-stops-on-close
  (testing "async worker thread is not alive after close"
    (let [step-latch (CountDownLatch. 1)
          worker (sut/async-worker
                  {:step-fn (fn []
                              (.countDown step-latch)
                              (Thread/sleep 10000))
                   :join-timeout-ms 5000})]
      ;; Wait for the worker to start its first step
      (.await step-latch 2 TimeUnit/SECONDS)
      (is (sut/worker-alive? worker))
      (.close ^java.lang.AutoCloseable (:closeable worker))
      (is (not (sut/worker-alive? worker))))))

(deftest async-worker-timeout
  (testing "non-interruptible worker reports ::worker-stop-timeout"
    (let [started (CountDownLatch. 1)
          release (CountDownLatch. 1)
          worker (sut/async-worker
                  {:step-fn (fn []
                              (.countDown started)
                              (try
                                (.await release)
                                (catch InterruptedException _
                                  ;; Refuse the close request until the test observes the timeout.
                                  (.await release))
                                (finally (.interrupt (Thread/currentThread)))))
                   :join-timeout-ms 100})]
      (is (.await started 5 TimeUnit/SECONDS))
      (try
        (.close ^java.lang.AutoCloseable (:closeable worker))
        (is false "should have thrown")
        (catch Exception e
          (is (= :worker-stop-timeout (-> e ex-data :type))))
        (finally
          (.countDown release)
          (.join ^Thread (:thread worker) 5000)))
      (is (not (sut/worker-alive? worker))))))
