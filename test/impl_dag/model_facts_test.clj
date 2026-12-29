(ns impl-dag.model-facts-test
  "A8: deterministic model facts.  Isolated offline fixtures only: pure maps
  plus an in-process loopback HTTP server; no live router, no credential."
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is testing]]
            [impl-dag.model-facts :as mf]
            [impl-dag.system :as system])
  (:import (com.sun.net.httpserver HttpHandler HttpServer)
           (java.net InetAddress InetSocketAddress)
           (java.time Instant)))

(def now (Instant/parse "2026-12-13T12:00:00Z"))

(def pinned
  {"deepseek-v4-1-flash" {"input_per_million" 0.14 "output_per_million" 0.42
                          "provider" "deepinfra"}
   "glm-5-3-flash" {"input_per_million" 0.075 "output_per_million" 0.25
                    "provider" "deepinfra" "as_of" "2026-12-01T00:00:00Z"
                    "aliases" ["glm-5.3-flash-di"]}
   "old-model" {"input_per_million" 1.0 "output_per_million" 2.0
                "as_of" "2026-01-01T00:00:00Z"}
   "dup-a" {"input_per_million" 1.0 "output_per_million" 1.0 "aliases" ["shared-di"]}
   "dup-b" {"input_per_million" 2.0 "output_per_million" 2.0 "aliases" ["shared-di"]}
   "bad-rate" {"input_per_million" "0.1" "output_per_million" 0.2}})

(defn- fact-of [entry & [p opts]]
  (mf/fact entry (or p pinned) (merge {:now now} opts)))

;; ---------------------------------------------------------------------------
;; entries
;; ---------------------------------------------------------------------------

(deftest entries-sorted-unique-non-blank
  (is (= ["a-di" "m-di" "z-di"]
         (mapv #(get % "id")
               (mf/entries [{"id" "z-di"} {"id" "a-di"} {"id" ""} {"id" nil}
                            {"id" "m-di"} {"id" "a-di"} "junk" {"x" 1}]))))
  (is (= [] (mf/entries nil)))
  (is (= [] (mf/entries {"not" "a list"}))))

(deftest entries-conflicting-duplicates-collapse-to-bare-id
  (is (= [{"id" "x-di"}]
         (mf/entries [{"id" "x-di" "provider" "a"} {"id" "x-di" "provider" "b"}]))
      "conflicting evidence is dropped, not merged")
  (is (= [{"id" "x-di" "provider" "a"}]
         (mf/entries [{"id" "x-di" "provider" "a"} {"id" "x-di" "provider" "a"}]))))

;; ---------------------------------------------------------------------------
;; price precedence and unknown semantics
;; ---------------------------------------------------------------------------

(deftest producer-declared-price-wins-over-pinned
  (let [f (fact-of {"id" "deepseek-v4-1-flash"
                    "pricing" {"input_per_million" 0.01 "output_per_million" 0.02
                               "unit" "USD_PER_MILLION_TOKENS"}})]
    (is (= {:input_per_million 0.01 :output_per_million 0.02 :basis :producer-declared}
           (:price f)))
    (is (= :declared (:price-status f)))))

(deftest pinned-exact-id-price
  (let [f (fact-of {"id" "deepseek-v4-1-flash"})]
    (is (= :pinned-exact (get-in f [:price :basis])))
    (is (= 0.14 (get-in f [:price :input_per_million])))
    (is (= :pinned-unknown-age (:price-status f)) "no as_of => age unknown, not fresh")
    (is (= "deepinfra" (:provider f)))
    (is (= :pinned (:provider-source f)))))

(deftest no-blind-suffix-or-dotted-aliasing
  (testing "the -di wire id is exact identity; it is not normalised to a pinned key"
    (let [f (fact-of {"id" "deepseek-v4.1-flash-di"})]
      (is (nil? (:price f)))
      (is (= :unknown (:price-status f)))
      (is (nil? (:provider f)))
      (is (nil? (mf/blended-rate f)))))
  (testing "-deepinfra / case variants do not match either"
    (is (nil? (:price (fact-of {"id" "deepseek-v4-1-flash-deepinfra"}))))
    (is (nil? (:price (fact-of {"id" "DEEPSEEK-V4-1-FLASH"}))))))

(deftest explicit-alias-matches-only-the-exact-listed-id
  (let [f (fact-of {"id" "glm-5.3-flash-di"})]
    (is (= :pinned-alias (get-in f [:price :basis])))
    (is (= "glm-5-3-flash" (get-in f [:price :alias_of])))
    (is (= :pinned-fresh (:price-status f)))
    (is (= "deepinfra" (:provider f))))
  (is (nil? (:price (fact-of {"id" "glm-5.3-flash-di2"}))))
  (is (nil? (:price (fact-of {"id" "GLM-5.3-FLASH-DI"})))))

(deftest ambiguous-alias-is-unknown
  (let [f (fact-of {"id" "shared-di"})]
    (is (nil? (:price f)))
    (is (= :unknown (:price-status f)))))

(deftest stale-pinned-price-is-flagged
  (let [f (fact-of {"id" "old-model"})]
    (is (= :pinned-stale (:price-status f)))
    (is (some? (:price f)) "stale price is retained but never presented as current"))
  (testing "without a clock a known as_of cannot be judged"
    (is (= :pinned-unknown-age
           (:price-status (mf/fact {"id" "old-model"} pinned {}))))))

(deftest invalid-rates-or-units-are-unknown-never-zero
  (doseq [bad [{"input_per_million" 0.1 "output_per_million" 0.2 "unit" "EUR_PER_MILLION"}
               {"input_per_million" 0.1 "output_per_million" 0.2}
               {"input_per_million" 0.1 "unit" "USD_PER_MILLION_TOKENS"}
               {"input_per_million" -1 "output_per_million" 0.2 "unit" "USD_PER_MILLION_TOKENS"}
               {"input_per_million" true "output_per_million" 0.2 "unit" "USD_PER_MILLION_TOKENS"}
               {"input_per_million" "0.1" "output_per_million" 0.2 "unit" "USD_PER_MILLION_TOKENS"}]]
    (let [f (fact-of {"id" "x-di" "pricing" bad} {})]
      (is (nil? (:price f)) (pr-str bad))
      (is (= :unknown (:price-status f)))))
  (testing "pinned entry with a non-numeric rate is unknown"
    (is (nil? (:price (fact-of {"id" "bad-rate"}))))))

(deftest declared-zero-is-preserved-only-when-declared
  (let [f (fact-of {"id" "free-di" "pricing" {"input_per_million" 0 "output_per_million" 0
                                              "unit" "USD_PER_MILLION_TOKENS"}} {})]
    (is (= 0.0 (mf/blended-rate f)))
    (is (= :declared (:price-status f))))
  (is (nil? (mf/blended-rate (fact-of {"id" "nope-di"} {})))))

;; ---------------------------------------------------------------------------
;; provider evidence augments, never replaces
;; ---------------------------------------------------------------------------

(deftest provider-conflict-yields-unknown-provider
  (let [f (fact-of {"id" "deepseek-v4-1-flash" "provider" "other"})]
    (is (nil? (:provider f)))
    (is (true? (:provider-conflict f)))))

(deftest provider-evidence-is-conservative
  (let [fm (mf/facts (mf/entries [{"id" "a-di" "provider" "deepinfra"}
                                  {"id" "b-di" "provider" "deepinfra"}
                                  {"id" "c-di" "provider" "anthropic"}
                                  {"id" "d-di"}])
                     {} {:now now})]
    (is (= :same (mf/provider-evidence fm "a-di" "b-di")))
    (is (= :proven-different (mf/provider-evidence fm "a-di" "c-di")))
    (is (= :unproven (mf/provider-evidence fm "a-di" "d-di")) "unknown provider")
    (is (= :unproven (mf/provider-evidence fm "a-di" "not-listed")) "unknown id")
    (is (= :unproven (mf/provider-evidence {} "a-di" "b-di")))))

;; ---------------------------------------------------------------------------
;; facts never invent ids; only authorized ids
;; ---------------------------------------------------------------------------

(deftest facts-cover-only-authorized-entries
  (let [fm (mf/facts (mf/entries [{"id" "glm-5.3-flash-di"}]) pinned {:now now})]
    (is (= ["glm-5.3-flash-di"] (vec (keys fm))))))

(deftest capabilities-and-context-need-valid-values
  (is (= ["chat" "coding"] (:capabilities (fact-of {"id" "x" "capabilities" ["chat" "coding"]}))))
  (is (nil? (:capabilities (fact-of {"id" "x" "capabilities" []}))))
  (is (nil? (:capabilities (fact-of {"id" "x" "capabilities" ["chat" 3]}))))
  (is (= 4096 (:context (fact-of {"id" "x" "context" 4096}))))
  (is (nil? (:context (fact-of {"id" "x" "context" 0}))))
  (is (nil? (:context (fact-of {"id" "x" "context" "big"})))))

(deftest summarize-keeps-unknown-null
  (let [s (mf/summarize (fact-of {"id" "nothing-di"}))]
    (is (nil? (get s "price")))
    (is (nil? (get s "provider")))
    (is (= "unknown" (get s "price_status")))))

;; ---------------------------------------------------------------------------
;; router-fetch-facts over an isolated loopback fixture
;; ---------------------------------------------------------------------------

(defn- with-fixture [body f]
  (let [^HttpServer server (HttpServer/create (InetSocketAddress. (InetAddress/getLoopbackAddress) 0) 0)]
    (.createContext server "/v1/models"
                    (reify HttpHandler
                      (handle [_ ex]
                        (let [bytes (.getBytes ^String body "UTF-8")]
                          (.sendResponseHeaders ex 200 (count bytes))
                          (with-open [os (.getResponseBody ex)] (.write os bytes))))))
    (.start server)
    (try (f (str "http://127.0.0.1:" (.getPort ^InetSocketAddress (.getAddress server))))
         (finally (.stop server 0)))))

(deftest router-fetch-facts-returns-sorted-raw-entries
  (with-fixture
    (json/write-str {"object" "list"
                     "data" [{"id" "z-di" "provider" "deepinfra"
                              "pricing" {"input_per_million" 1 "output_per_million" 2
                                         "unit" "USD_PER_MILLION_TOKENS"}}
                             {"id" "a-di"} {"id" ""}]})
    (fn [base]
      (let [got ((system/router-fetch-facts {"SMALL_ROUTER_URL" base}))]
        (is (= ["a-di" "z-di"] (mapv #(get % "id") got)))
        (is (= "deepinfra" (get (second got) "provider")))))))

(deftest router-fetch-facts-old-producer-ids-only
  (with-fixture (json/write-str {"data" [{"id" "b"} {"id" "a"}]})
    (fn [base]
      (let [fm (mf/facts ((system/router-fetch-facts {"SMALL_ROUTER_URL" base})) {} {:now now})]
        (is (= ["a" "b"] (vec (keys fm))))
        (is (every? #(and (nil? (:price %)) (nil? (:provider %))) (vals fm)))))))

(deftest router-fetch-facts-http-error-throws-without-credential-leak
  (let [^HttpServer server (HttpServer/create (InetSocketAddress. (InetAddress/getLoopbackAddress) 0) 0)]
    (.createContext server "/v1/models"
                    (reify HttpHandler
                      (handle [_ ex] (.sendResponseHeaders ex 401 -1) (.close ex))))
    (.start server)
    (try
      (let [env {"SMALL_ROUTER_URL" (str "http://127.0.0.1:" (.getPort ^InetSocketAddress (.getAddress server)))
                 "SMALL_ROUTER_API_KEY" "fixture-token-not-real"}
            e (try ((system/router-fetch-facts env)) nil (catch Exception ex ex))]
        (is (some? e))
        (is (re-find #"HTTP 401" (ex-message e)))
        (is (not (re-find #"fixture-token-not-real" (ex-message e)))))
      (finally (.stop server 0)))))
