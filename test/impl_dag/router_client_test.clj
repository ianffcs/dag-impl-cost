(ns impl-dag.router-client-test
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.router-client :as router]))

(deftest shared-endpoint-and-auth
  (let [env {"SMALL_ROUTER_URL" "https://fixture/prefix///"
             "SMALL_ROUTER_API_KEY" "fixture"}]
    (is (= "https://fixture/prefix" (router/base-url env)))
    (is (= "https://fixture/prefix/v1/chat/completions"
           (router/chat-url (router/base-url env))))
    (is (= "http://127.0.0.1:8081/v1/chat/completions" (router/chat-url nil)))
    (is (= {"Authorization" "Bearer fixture"} (router/headers (router/token env))))
    (doseq [key [nil "" "  "]] (is (= {} (router/headers key))))))
