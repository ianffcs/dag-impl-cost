(ns observability.transport-security-test
  (:require [clojure.test :refer [deftest is testing]]
            [observability.transport-security :as sut])
  (:import [java.net InetAddress]))

(deftest concurrent-calls-cannot-exceed-the-window
  (let [limit! (sut/rate-limiter {:clock-ms-fn (constantly 0)}
                                {:rate-limit {:max-requests 7 :window-ms 1000}})
        results (doall (repeatedly 40 #(future (limit! :client))))]
    (is (= 7 (count (filter :allowed? (map deref results)))))))

(deftest client-tracking-is-bounded-without-evicting-active-quotas
  (let [now (atom 0)
        limit! (sut/rate-limiter {:clock-ms-fn #(deref now)}
                                {:rate-limit {:max-requests 2 :window-ms 1000 :max-clients 2}})]
    (is (:allowed? (limit! :a)))
    (is (:allowed? (limit! :b)))
    (is (false? (:allowed? (limit! :c))))
    (is (:allowed? (limit! :a)))
    (is (false? (:allowed? (limit! :a))))
    (reset! now 1000)
    (is (:allowed? (limit! :c)))))

(deftest actual-bind-address-is-validated-not-its-name
  (let [system {:resolve-address (fn [_] (InetAddress/getByName "192.0.2.1"))}]
    (is (thrown? IllegalArgumentException (sut/bind-address system {:host "localhost"})))
    (is (= "192.0.2.1" (.getHostAddress (sut/bind-address system
                                             {:host "localhost" :auth/token "test-credential"}))))))

(deftest invalid-limits-and-credentials-fail-closed
  (doseq [limits [{:max-requests 0} {:window-ms -1} {:max-clients 0} {:max-requests "1"}]]
    (is (thrown? IllegalArgumentException (sut/rate-limiter {} {:rate-limit limits}))))
  (is (true? (sut/authorized? "test-credential" "test-credential")))
  (is (not (sut/authorized? "test-credential" "wrong")))
  (is (not (sut/authorized? "test-credential" nil))))

(deftest token-maps-are-validated
  (let [tokens {"a-credential" "alice" "b-credential" "bob"}]
    (is (= tokens (sut/auth-tokens {} {:auth/tokens tokens})))
    (is (= tokens (sut/auth-tokens {:config {:auth/tokens tokens}} {})))
    (is (nil? (sut/auth-tokens {} {})))
    (doseq [invalid [nil {} [] {"" "alice"} {"a b" "alice"} {1 "alice"} {"a" nil} {"a" ""}
                     {"a" " "} {"a" "unknown"} {"a" " Unknown "} {"a" 1}]]
      (is (thrown? IllegalArgumentException (sut/auth-tokens {} {:auth/tokens invalid}))
          (pr-str invalid)))
    (doseq [[system config] [[{} {:auth/token "c"}] [{:config {:auth/token "c"}} {}]]]
      (is (thrown? IllegalArgumentException
                   (sut/auth-tokens system (assoc config :auth/tokens tokens)))))
    (is (= "0.0.0.0" (.getHostAddress (sut/bind-address {} {:host "0.0.0.0" :auth/tokens tokens}))))))

(deftest a-top-level-token-is-enforced
  (let [system {:config {:auth/token "test-credential"}}
        authenticate (sut/authenticator system {})]
    (is (every? nil? (map authenticate [nil "" "test-credentia"])))
    (is (= {:single-user? true} (authenticate "test-credential")))
    (is (= "0.0.0.0" (.getHostAddress (sut/bind-address system {:host "0.0.0.0"})))))
  (testing "a transport's own token wins"
    (let [authenticate (sut/authenticator {:config {:auth/token "outer"}} {:auth/token "inner"})]
      (is (nil? (authenticate "outer")))
      (is (= {:single-user? true} (authenticate "inner"))))))

(deftest a-credential-becomes-the-callers-context
  (let [authenticate (sut/authenticator {} {:auth/tokens {"a-credential" "alice" "b-credential" "bob"}})]
    (is (= {:user-id "alice"} (authenticate "a-credential")))
    (is (= {:user-id "bob"} (authenticate "b-credential")))
    (is (every? nil? (map authenticate [nil "" "alice" "a-credentia"]))))
  (is (= {:single-user? true} ((sut/authenticator {} {}) nil)))
  (let [authenticate (sut/authenticator {} {:auth/token "test-credential"})]
    (is (= {:single-user? true} (authenticate "test-credential")))
    (is (nil? (authenticate "wrong")))))
