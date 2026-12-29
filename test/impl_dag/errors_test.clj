(ns impl-dag.errors-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.errors :as errors]))

(deftest assoc-some-skips-nil-values
  (is (= {:a 1 :c 3}
         (errors/assoc-some {} :a 1 :b nil :c 3))))

(deftest assoc-some-keeps-false
  (is (= {:flag false}
         (errors/assoc-some {} :flag false))))

(deftest assoc-some-keeps-empty-collections
  (is (= {:items [] :map {}}
         (errors/assoc-some {} :items [] :map {}))))

(deftest assoc-some-throws-on-odd-args
  (is (thrown? clojure.lang.ExceptionInfo
               (errors/assoc-some {} :a 1 :b))))

(deftest assoc-some-empty-args
  (is (= {} (errors/assoc-some {}))))

(deftest assoc-some-multiple-pairs
  (is (= {:a 1 :b 2 :c 3}
         (errors/assoc-some {} :a 1 :b 2 :c 3))))

(deftest assoc-some-all-nil
  (is (= {} (errors/assoc-some {} :a nil :b nil))))

(deftest assoc-some-mixed-nil-and-valid
  (is (= {:x 10 :z 30}
         (errors/assoc-some {} :x 10 :y nil :z 30))))

(deftest ensure-error-keeps-kind-attribution-and-cause
  (let [cause (ex-info "boom" {:error-kind :provider-billing :router-code "billing"
                               :request-id "req-1" :secret :dropped})
        wrapped (errors/ensure-error cause)]
    (is (errors/feature-run-error? wrapped))
    (is (= "boom" (ex-message wrapped)))
    (is (identical? cause (ex-cause wrapped)))
    (is (= :provider-billing (:error-kind (ex-data wrapped))))
    (is (= "billing" (:router-code (ex-data wrapped))))
    (is (= "req-1" (:request-id (ex-data wrapped))))
    (is (not (contains? (ex-data wrapped) :secret)))))

(deftest ensure-error-plain-exception-without-ex-data
  (let [cause (Exception. "plain")
        wrapped (errors/ensure-error cause)]
    (is (errors/feature-run-error? wrapped))
    (is (= "plain" (ex-message wrapped)))
    (is (identical? cause (ex-cause wrapped)))
    (is (= {:impl-dag.error/type :impl-dag.errors/feature-run-error} (ex-data wrapped)))))

(deftest ensure-error-returns-feature-run-error-unchanged
  (let [e (errors/feature-run-error "x" {:error-kind :a})]
    (is (identical? e (errors/ensure-error e)))))

(deftest failure-attribution-normalizes-open-set-kinds
  (is (= {:error-kind :provider-something-new}
         (errors/failure-attribution {:error-kind :provider-something-new})))
  (is (= {:error-kind :provider-billing}
         (errors/failure-attribution {:error-kind "provider-billing"})))
  (is (= {:error-kind :provider-billing}
         (errors/failure-attribution {:error-kind ":provider-billing"}))
      "a printed keyword must not gain a second colon")
  (is (= {:error-kind :provider-billing :router-code "billing" :request-id "r"}
         (errors/failure-attribution {:error-kind :provider-billing :router-code "billing"
                                      :request-id "r" :other 1})))
  (is (= {} (errors/failure-attribution {:error-kind nil :router-code "" :request-id nil})))
  (is (= {} (errors/failure-attribution nil))))

(deftest failure-attribution-bounds-child-supplied-values
  (testing "router-code and request-id keep only [A-Za-z0-9._:-]{1,128}"
    (is (= {:router-code "a.b_c:d-E9" :request-id (apply str (repeat 128 "a"))}
           (errors/failure-attribution {:router-code "a.b_c:d-E9"
                                        :request-id (apply str (repeat 128 "a"))})))
    (doseq [bad ["has space" "line\nbreak" "sk-abc/def" "tab\t" "\"q\"" (apply str (repeat 129 "a"))]]
      (is (= {} (errors/failure-attribution {:router-code bad :request-id bad}))
          (str "dropped: " (pr-str bad)))))
  (testing "kind keeps [A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)? of at most 128 chars"
    (is (= {:error-kind :provider/billing} (errors/failure-attribution {:error-kind "provider/billing"})))
    (is (= {:error-kind :provider/billing} (errors/failure-attribution {:error-kind :provider/billing})))
    (is (= {:error-kind :a.b_c-1} (errors/failure-attribution {:error-kind ":a.b_c-1"})))
    (doseq [bad ["has space" "a/b/c" "x\ny" "tok=secret" "" (apply str (repeat 129 "a"))
                 (keyword "has space")]]
      (is (= {} (errors/failure-attribution {:error-kind bad})) (str "dropped: " (pr-str bad))))
    (is (= {:error-kind (keyword (apply str (repeat 128 "a")))}
           (errors/failure-attribution {:error-kind (apply str (repeat 128 "a"))})))))

(deftest error-kind-text-keeps-namespace
  (is (= "provider/billing" (errors/error-kind-text :provider/billing)))
  (is (= "provider-billing" (errors/error-kind-text :provider-billing)))
  (is (nil? (errors/error-kind-text nil))))