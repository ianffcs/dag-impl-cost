(ns impl-dag.catalog-contract-test
  (:require [clojure.data.json :as json]
            [clojure.test :refer [deftest is]]
            [impl-dag.model-facts :as facts]))

(defn- fixture [name]
  (json/read-str (slurp (str "test/impl_dag/fixtures/model_catalog/" name ".json"))))

(deftest discovery-does-not-authenticate-readiness
  (let [payload (fixture "catalog")
        claimed (fixture "unexpected-ready")
        project #(facts/facts (facts/entries (get % "data")) {})]
    (doseq [name ["catalog" "filtered" "empty"]]
      (is (nil? (facts/catalog-warning (fixture name)))))
    (is (= :unexpected-readiness (facts/catalog-warning claimed)))
    (is (= (project payload) (project claimed)))
    (is (= ["editor"] (keys (project (fixture "filtered")))))
    (is (= {} (project (fixture "empty"))))
    (is (= :unknown (get-in (project payload) ["unknown" :price-status])))
    (is (= :declared (get-in (project payload) ["local" :price-status])))
    (is (= :invalid-list (facts/catalog-warning (dissoc payload "data"))))
    (is (= :invalid-model (facts/catalog-warning (assoc-in payload ["data" 0 "id"] 42))))
    (is (= :invalid-model (facts/catalog-warning
                           (assoc-in payload ["data" 0 "pricing" "unit"] "mystery"))))
    (is (= :unordered-or-duplicate (facts/catalog-warning (update payload "data" reverse))))))
