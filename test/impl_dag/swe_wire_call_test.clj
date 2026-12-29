(ns impl-dag.swe-wire-call-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.swe-dispatch :as dispatch]))

(deftest wire-call-keeps-router-request-id
  (is (= "req-1" (get (#'dispatch/wire-call {:router-request-id "req-1"}) "router_request_id"))))

(deftest wire-call-keeps-nil
  (let [wire (#'dispatch/wire-call {:router-request-id nil})]
    (is (contains? wire "router_request_id"))
    (is (nil? (get wire "router_request_id")))))

(deftest wire-call-ignores-error-body-request-id
  (is (nil? (get (#'dispatch/wire-call {:request-id "x"}) "router_request_id"))))
