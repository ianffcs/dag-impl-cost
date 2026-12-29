(ns impl-dag.roles-test
  (:require [clojure.test :refer [deftest is testing]]
            [impl-dag.roles :as roles]))

(defn- error-data [f]
  (try (f) nil (catch clojure.lang.ExceptionInfo e (ex-data e))))

(deftest default-role-configuration
  (is (= #{:planner :manager :worker :analyst :independent-verifier :reporter}
         (set (keys (:roles roles/default-config)))))
  (is (= roles/default-config (roles/validate-config roles/default-config)))
  (is (= "qwen-cli" (get-in roles/default-config [:roles :planner :provider])))
  (is (contains? (get-in roles/default-config [:roles :worker :tools]) :tool/isolated-exec)))

(deftest independent-verifier-must-have-a-distinct-route
  (let [planner-model (get-in roles/default-config [:roles :planner :model])
        config (assoc-in roles/default-config [:roles :independent-verifier :model] planner-model)]
    (is (= ::roles/configuration-error
           (:type (error-data #(roles/validate-config config)))))))

(deftest route-resolution-uses-injected-fakes-and-hides-credentials
  (let [secret "fake-secret-never-log"
        seen (atom nil)
        provider {:adapter :fake :models #{"model-a"}
                  :capabilities #{:agent/infer :agent/plan}
                  :credential-ref "env:FAKE_TOKEN"}
        config {:providers {"fake-provider" provider}
                :roles {:planner {:provider "fake-provider" :model "model-a"
                                  :capabilities #{:agent/plan} :tools #{}}}}
        resolved (roles/resolve-role
                  {:credential (fn [ref] (is (= "env:FAKE_TOKEN" ref)) secret)
                   :adapters {:fake (fn [request] (reset! seen request) {:exit 0})}}
                  config :planner)]
    (is (= {:role :planner :provider "fake-provider" :adapter :fake
            :model "model-a" :tools []}
           (:route resolved)))
    (is (= {:exit 0} ((:invoke resolved) {:prompt "hello"})))
    (is (= secret (:credential @seen)))
    (is (= "model-a" (:model @seen)))
    (is (not (.contains (pr-str (:route resolved)) secret)))))

(deftest credential-reference-is-resolved-at-call-time-only
  (let [calls (atom 0)
        config {:providers {"p" {:adapter :fake :models #{"m"}
                                 :capabilities #{:agent/infer :agent/analyze}
                                 :credential-ref "vault:analysis"}}
                :roles {:analyst {:provider "p" :model "m" :capabilities #{:agent/analyze} :tools #{}}}}
        resolved (roles/resolve-role {:credential (fn [_] (swap! calls inc) "credential")
                                      :adapters {:fake (fn [_] :ok)}} config :analyst)]
    (is (zero? @calls))
    (is (= :ok ((:invoke resolved) {})))
    (is (= 1 @calls))))

(deftest rejects-unknown-provider-model-capability-and-tool
  (testing "model route must be registered"
    (let [config {:providers {"p" {:adapter :fake :models #{"m"} :capabilities #{:agent/infer}}}
                  :roles {:planner {:provider "p" :model "not-registered" :capabilities #{:agent/plan} :tools #{}}}}]
      (is (= ::roles/configuration-error (:type (error-data #(roles/validate-config config)))))))
  (testing "capability mismatch rejected"
    (let [config {:providers {"p" {:adapter :fake :models #{"m"} :capabilities #{:agent/infer}}}
                  :roles {:planner {:provider "p" :model "m" :capabilities #{} :tools #{}}}}]
      (is (= ::roles/configuration-error (:type (error-data #(roles/validate-config config)))))))
  (testing "ungranted tool rejected"
    (let [config roles/default-config]
      (is (= ::roles/configuration-error
             (:type (error-data #(roles/resolve-tool {:tools {:tool/isolated-exec identity}}
                                                       config :planner :tool/isolated-exec))))))))

(deftest tool-adapter-is-injected-and-gated
  (let [f (fn [request] {:accepted request})
        resolved (roles/resolve-tool {:tools {:tool/isolated-exec f}}
                                     roles/default-config :worker :tool/isolated-exec)]
    (is (= :worker (:role resolved)))
    (is (= {:accepted {:command "true" :role :worker :model "code"
                       :route {:role :worker :provider "qwen-cli" :adapter :qwen-cli
                               :model "code" :tools [:tool/isolated-exec]}}}
           ((:invoke resolved) {:command "true"}))))
  (is (= ::roles/configuration-error
         (:type (error-data #(roles/resolve-tool {:tools {:tool/isolated-exec identity}}
                                                   roles/default-config :planner :tool/isolated-exec))))))

(deftest coordination-names-and-route-documents-have-one-owner
  (is (= :analyst (roles/coordination-role "analysis")))
  (is (= :reporter (roles/coordination-role "report")))
  (is (= :independent-verifier (roles/coordination-role "verifier")))
  (is (= {"role" "planner" "provider" "p" "adapter" "fake"
          "model" "m" "tools" []}
         (roles/route-summary-document :planner
                                       {:provider "p" :model "m" :tools #{}}
                                       {:adapter :fake :credential-ref "vault:secret"}))))

(deftest env-config-is-data-only-and-rejects-secret-values
  (let [json (str "{\"providers\":{\"alt\":{\"adapter\":\"fake\",\"models\":[\"m\"],"
                  "\"capabilities\":[\"agent/infer\",\"agent/analyze\"]}},"
                  "\"roles\":{\"analyst\":{\"provider\":\"alt\",\"model\":\"m\","
                  "\"capabilities\":[\"agent/analyze\"]}}}")
        config (roles/config-from-env {"IMPL_DAG_AGENT_CONFIG" json})]
    (is (= :fake (get-in config [:providers "alt" :adapter])))
    (is (= #{:agent/analyze} (get-in config [:roles :analyst :capabilities])))
    (is (= "qwen-cli" (get-in config [:roles :planner :provider]))))
  (is (= ::roles/configuration-error
         (:type (error-data #(roles/config-from-env
                              {"IMPL_DAG_AGENT_CONFIG"
                               "{\"providers\":{\"p\":{\"adapter\":\"fake\",\"models\":[\"m\"],\"capabilities\":[\"agent/infer\"],\"token\":\"secret-value\"}}}"}))))))


(deftest test-role-capabilities-from-config
  (testing "Default config has all required capabilities"
    (let [config roles/default-config]
      (is (contains? (get-in config [:roles :planner :capabilities]) :agent/plan))
      (is (contains? (get-in config [:roles :manager :capabilities]) :agent/coordinate))
      (is (contains? (get-in config [:roles :worker :capabilities]) :agent/implement))
      (is (contains? (get-in config [:roles :analyst :capabilities]) :agent/analyze))
      (is (contains? (get-in config [:roles :independent-verifier :capabilities]) :agent/verify))
      (is (contains? (get-in config [:roles :reporter :capabilities]) :agent/report)))))

(deftest test-route-summary-structure
  (testing "Route summary contains expected fields"
    (let [binding {:provider "test-provider" :model "test-model" :tools #{:tool/isolated-exec}}
          provider {:adapter :qwen-cli :models #{"model"}}
          summary (roles/route-summary :planner binding provider)]
      (is (= :planner (:role summary)))
      (is (= "test-provider" (:provider summary)))
      (is (= :qwen-cli (:adapter summary)))
      (is (= "test-model" (:model summary)))
      (is (vector? (:tools summary))))))

(deftest test-role-route-distributions
  (testing "All six roles have distinct routes in default config"
    (let [defaults roles/default-config
          routes (map (fn [[role binding]]
                       [role (:provider binding) (:model binding)])
                     (:roles defaults))]
      (is (= 6 (count routes)))
      (is (= 6 (count (distinct routes))))))

  (testing "Worker gets isolated-exec tool by default"
    (let [defaults roles/default-config
          worker-tools (get-in defaults [:roles :worker :tools])]
      (is (contains? worker-tools :tool/isolated-exec))))

  (testing "Independent-verifier has checking capability"
    (let [defaults roles/default-config
          verifier-capabilities (get-in defaults [:roles :independent-verifier :capabilities])]
      (is (contains? verifier-capabilities :agent/verify)))))
