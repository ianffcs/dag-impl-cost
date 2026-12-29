(ns impl-dag.kev-wiring-test
  (:require [clojure.test :refer [deftest is]]
            [clojure.data.json :as json]
            [impl-dag.system :as system]
            [impl-dag.decision-backends :as backends]))

(def fake-server
  "import sys,json
for line in sys.stdin:
 r=json.loads(line)
 if r['method']=='initialize':
  print(json.dumps({'id':r['id'],'result':{}}),flush=True)
 elif r['method']=='tools/call':
  a=r['params']['arguments']
  assert r['params']['name']=='laya_predict'
  assert a['state']=={'task':'test'}
  assert 'q' in a['questions']
  doc={'answers':{'q':{'choice':'yes','confidence':0.81,'probabilities':{'yes':0.9,'no':0.1}}}}
  print(json.dumps({'id':r['id'],'result':{'content':[{'type':'text','text':json.dumps(doc)}]}}),flush=True)")

(deftest explicit-backends-survive-system-construction
  (let [adapter (constantly {"answers" {}})
        sys (system/make-system {:decision-backends {"kev" adapter}})]
    (is (identical? adapter (backends/backend-adapter sys :kev)))))

(deftest configured-kev-is-injected-and-speaks-the-real-mcp-contract
  (let [sys (system/make-system
             {:env {"IMPL_DAG_DECISION_BACKEND" "kev"
                    "IMPL_DAG_KEV_MCP_ARGV" (json/write-str ["python3" "-u" "-c" fake-server])}})]
    (is (some? (backends/backend-adapter sys :kev)))
    (when (backends/backend-adapter sys :kev)
      (is (= {"choice" "yes" "confidence" 0.81 "probabilities" {"yes" 0.9 "no" 0.1}}
             (get-in (backends/recommend sys {"state" {"task" "test"}
                                             "questions" {"q" {"type" "choice"}}})
                     ["answers" "q"]))))))

(deftest explicit-adapter-wins-over-production-configuration
  (let [adapter identity
        sys (system/make-system {:env {"IMPL_DAG_KEV_MCP_ARGV" "invalid"}
                                 :adapters {:kev adapter}})]
    (is (identical? adapter (backends/backend-adapter sys :kev)))))

(deftest unconfigured-service-remains-unavailable
  (is (nil? (backends/backend-adapter (system/make-system {}) :kev))))
