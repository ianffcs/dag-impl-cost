(ns observability.operation-ownership-test
  "TM-10: every operation, over MCP and nREPL, acts only for the token's user."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [observability.core :as core]
            [observability.fakes :as fakes]
            [observability.io :as io]
            [observability.nrepl-ops :as nrepl-ops]
            [observability.operations :as ops]
            [observability.system-builder :as builder]
            [observability.transport-test-support :as support]
            [observability.wire :as wire])
  (:import [java.time Instant]
           [java.util UUID]))

(def ^:private tokens {"alice-credential" "alice" "bob-credential" "bob"})
(def ^:private alice "alice-credential")
(def ^:private bob "bob-credential")
(def ^:private hour "2026-11-12T10:00:00Z")

(def ^:private run-ids
  (zipmap [:alice :bob :null :blank :unknown :no-row :missing]
          (map #(str (UUID. 0 %)) (range 1 8))))

(def ^:private owners {:alice "alice" :bob "bob" :null nil :blank "" :unknown "unknown"})

(defn- seed []
  (let [stored (vals (dissoc run-ids :missing))]
    {:runs (into {} (for [[k owner] owners :let [id (run-ids k)]]
                      [id {:schema-version 1 :run-id (UUID/fromString id) :user-id owner
                           :request-id (str "seed-" (name k)) :status :created
                           :created-at (Instant/parse hour)}]))
     :run-rollups (into {} (map (fn [id] [id {:run-id id :gross-spend-usd 3.0}])) stored)
     :node-rollups (into {} (map (fn [id] [id [{:run-id id :node-id "n1"} {:run-id id :node-id "n2"}]])) stored)
     :attempts (into {} (map (fn [id] [id [{:id 1 :run-id id :status :started}]])) stored)
     :user-rollups (into {} (for [user ["alice" "bob" "unknown"]]
                              [(str user "|" hour) {:user-id user :period-start (Instant/parse hour)
                                                    :gross-spend-usd 5.0}]))}))

(defn- system []
  (assoc (support/system (seed)) :config {:auth/tokens tokens}))

(defn- with-transports
  "Call `f` with a transport name and (fn [token operation arguments]) for each transport."
  ([system f] (with-transports system {} f))
  ([system config f]
   (support/with-http system config
     (fn [{:keys [port]}]
       (f :mcp (fn [token operation arguments]
                 (get-in (support/request port "POST" (support/call-tool operation arguments)
                                          (when token {"Authorization" (str "Bearer " token)}))
                         [:body "result" "structuredContent"])))))
   (let [server (nrepl-ops/start-nrepl-server system config)]
     (try
       (f :nrepl (fn [token operation arguments]
                   (support/nrepl-call (:port server)
                                       {:op "observability/op-call" :name operation
                                        :auth-token token :user-id "bob"
                                        :arguments (json/write-str arguments)})))
       (finally (nrepl-ops/stop-nrepl-server server))))))

(def ^:private run-operations
  {"get_user_run" nil "get_run_rollup" nil
   "list_node_rollups" {"items" []} "list_attempts" {"items" []}})

(deftest run-reads-are-limited-to-the-callers-runs
  (with-transports (system)
    (fn [transport call]
      (doseq [[operation not-found] run-operations]
        (testing (str transport " " operation)
          (let [own (call alice operation {:run-id (:alice run-ids)})]
            (is (true? (get own "ok?")))
            (is (not= not-found (get own "result")))
            (is (str/includes? (pr-str own) (:alice run-ids))))
          (doseq [k [:bob :null :blank :unknown :no-row :missing]]
            (is (= {"ok?" true "result" not-found} (call alice operation {:run-id (k run-ids)}))
                (name k))))))))

(deftest list-errors-do-not-tell-a-foreign-run-from-a-missing-one
  (with-transports (system)
    (fn [_ call]
      (doseq [arguments [{:cursor "9999999999999999999"} {:limit 1} {:limit 0}]
              k [:bob :unknown :no-row]]
        (is (= (call alice "list_attempts" (assoc arguments :run-id (:missing run-ids)))
               (call alice "list_attempts" (assoc arguments :run-id (k run-ids))))))
      (is (= {"ok?" true "result" {"items" []}}
             (call alice "list_attempts" {:run-id "unknown"}))))))

(deftest user-rollups-are-limited-to-the-caller
  (with-transports (system)
    (fn [_ call]
      (is (= "alice" (get-in (call alice "get_user_rollup" {:user-id "alice" :period-start hour})
                             ["result" "user-id"])))
      (doseq [user ["bob" "unknown" "nobody"]]
        (is (= {"ok?" true "result" nil}
               (call alice "get_user_rollup" {:user-id user :period-start hour})))))))

(deftest runs-are-created-only-for-the-caller
  (with-transports (system)
    (fn [transport call]
      (let [refused (call alice "create_user_run" {:user-id "bob" :request-id (str transport)
                                                   :identity "bob" :auth-token bob})
            own (call alice "create_user_run" {:user-id "alice" :request-id (str transport)})]
        (is (= "forbidden" (get-in refused ["error" "code"])))
        (is (= refused (call alice "create_user_run" {:user-id "nobody" :request-id "other"})))
        (is (true? (get-in own ["result" "created?"])))
        (is (= "alice" (get-in own ["result" "run" "user-id"])))
        (is (true? (get-in (call bob "create_user_run" {:user-id "bob" :request-id (str transport)})
                           ["result" "created?"]))
            "the refused call stored nothing for bob")))))

(deftest request-ids-belong-to-their-user
  (with-transports (system)
    (fn [transport call]
      (let [request-id (str "shared:" transport)
            create (fn [token user]
                     (get (call token "create_user_run" {:user-id user :request-id request-id}) "result"))
            first-alice (create alice "alice")
            first-bob (create bob "bob")]
        (is (true? (get first-alice "created?")))
        (is (true? (get first-bob "created?")))
        (is (not= (get-in first-alice ["run" "run-id"]) (get-in first-bob ["run" "run-id"])))
        (doseq [[token user created] [[alice "alice" first-alice] [bob "bob" first-bob]]
                :let [run (get created "run")]]
          (is (= (assoc created "created?" false) (create token user)))
          (is (= request-id (get run "request-id")))
          (is (= run (get (call token "get_user_run" {:run-id (get run "run-id")}) "result"))))))))

(deftest a-request-stored-before-the-token-map-is-found-only-by-its-user
  (let [system (system)
        create (fn [user context]
                 (ops/call system "create_user_run" {:user-id user :request-id "old"} context))
        old (create "alice" {:single-user? true})
        again (create "alice" {:user-id "alice"})
        other (create "bob" {:user-id "bob"})]
    (is (= (assoc-in old [:result :created?] false) again))
    (is (true? (get-in other [:result :created?])))
    (is (= "old" (get-in other [:result :run :request-id])))
    (is (not (str/includes? (pr-str other) "alice")))))

(deftest a-token-user-request-outranks-a-later-unscoped-one
  (let [system (system)
        create #(ops/call system "create_user_run" {:user-id "alice" :request-id "r"} {:user-id "alice"})
        created (create)]
    (io/settle-run-event! (:user-run-repository system)
                          {:request-id "r" :run-id (UUID. 9 9) :user-id "alice" :status "created"
                           :event-id (UUID. 9 9) :occurred-at (Instant/parse hour)})
    (is (= (get-in created [:result :run]) (get-in (create) [:result :run])))))

(deftest file-only-requests-follow-the-same-rules
  (let [system (-> (system) (dissoc :user-run-repository)
                   (assoc :filesystem (:filesystem (fakes/fake-filesystem)) :user-run-root "/runs"))
        create (fn [user context]
                 (:result (ops/call system "create_user_run" {:user-id user :request-id "r"} context)))
        old (create "alice" {:single-user? true})]
    (is (true? (:created? old)))
    (let [again (create "alice" {:user-id "alice"})]
      (is (false? (:created? again)))
      (is (= (:out-dir old) (:out-dir again)))
      (is (= (dissoc (:run old) :created-at) (dissoc (:run again) :created-at))))
    (is (true? (:created? (create "bob" {:user-id "bob"}))))
    (is (false? (:created? (create "bob" {:user-id "bob"}))))))

(deftest creation-failures-carry-no-details
  (let [failing (reify io/UserRunRepository
                  (find-run [_ _] nil)
                  (find-run-by-request-id [_ _] nil)
                  (settle-run-event! [_ _] nil)
                  (insert-run! [_ run]
                    {:ok? true :created? false :run (assoc run :user-id "bob")}))
        system (assoc (system) :user-run-repository failing)]
    (is (= {:ok? false :error {:code :internal :message "internal error"
                               :details {:operation "create_user_run"}}}
           (ops/call system "create_user_run" {:user-id "alice" :request-id "r"} {:user-id "alice"})))))

(deftest health-shows-token-users-no-messages
  (let [store (reify io/OutboxOffsetStore
                (read-offset [_ _] nil)
                (write-offset! [_ _ _] nil))
        system (assoc (system) :offset-store store
                      :state (fn [] (throw (ex-info "/runs/bob-run/outbox.jsonl" {}))))]
    (with-transports system
      (fn [_ call]
        (let [health (call alice "get_observability_health" {})]
          (is (true? (get health "ok?")))
          (is (= "error" (get-in health ["result" "streams" "status"])))
          (is (not (re-find #"bob|credential|message" (pr-str health)))))))
    (is (= "/runs/bob-run/outbox.jsonl"
           (get-in (ops/call system "get_observability_health" {} {:single-user? true})
                   [:result :streams :message])))))

(deftest callers-without-an-identity-are-refused
  (let [system (system)
        inputs {"create_user_run" {:user-id "alice" :request-id "r"}
                "get_user_rollup" {:user-id "alice" :period-start (Instant/parse hour)}
                "get_user_run" {:run-id (UUID/fromString (:alice run-ids))}
                "get_observability_health" {}}]
    (doseq [operation ops/operation-names
            :let [input (get inputs operation {:run-id (:alice run-ids)})]]
      (is (= :unauthorized (get-in (ops/call system operation input) [:error :code])) operation)
      (doseq [context [nil {} {:user-id nil} {:user-id ""} {:user-id "unknown"}]]
        (is (= :unauthorized (get-in (ops/call system operation input context) [:error :code]))))
      (is (= "unauthorized" (get-in (wire/call system operation (wire/value input)) ["error" "code"]))))
    (with-transports system
      (fn [transport call]
        (doseq [token [nil "wrong" "alice"]]
          (is (= (when (= :nrepl transport)
                   {"ok?" false "error" {"code" "unauthorized" "message" "authentication required"}})
                 (call token "get_user_run" {:run-id (:alice run-ids)}))))))))

(deftest a-transport-can-carry-the-token-map
  (with-transports (dissoc (system) :config) {:auth/tokens tokens}
    (fn [_ call]
      (is (= "alice" (get-in (call alice "get_user_run" {:run-id (:alice run-ids)}) ["result" "user-id"])))
      (is (nil? (get-in (call bob "get_user_run" {:run-id (:alice run-ids)}) ["result"]))))))

(deftest quotas-are-separate-per-user
  (with-transports (system) {:rate-limit {:max-requests 1 :window-ms 1000}}
    (fn [_ call]
      (let [own #(get (call %1 "get_user_run" {:run-id (%2 run-ids)}) "ok?")]
        (is (true? (own alice :alice)))
        (is (not (own alice :alice)))
        (is (true? (own bob :bob)))))))

(deftest single-user-mode-still-sees-ownerless-data
  (doseq [[config token] [[{} nil] [{:auth/token "test-credential"} "test-credential"]]]
    (with-transports (dissoc (system) :config) config
      (fn [_ call]
        (is (= "unknown" (get-in (call token "get_user_run" {:run-id (:unknown run-ids)}) ["result" "user-id"])))
        (doseq [k [:bob :null :blank :unknown :no-row]]
          (is (= 3.0 (get-in (call token "get_run_rollup" {:run-id (k run-ids)}) ["result" "gross-spend-usd"])))
          (is (= 1 (count (get-in (call token "list_attempts" {:run-id (k run-ids)}) ["result" "items"])))))
        (is (some? (get (call token "get_user_rollup" {:user-id "unknown" :period-start hour}) "result")))))))

(deftest the-environment-token-map-is-validated-at-start
  (let [start (fn [environment]
                (with-redefs [builder/build-obs-system identity]
                  (core/start-application
                   (core/config-from-env (merge {"OBS_OUTBOX_ROOT" "/unused/o" "OBS_USER_RUN_ROOT" "/unused/r"
                                                 "OBS_STREAMS_STATE_DIR" "/unused/s"} environment)))))]
    (is (= tokens (:auth/tokens (start {"OBS_AUTH_TOKENS" (json/write-str (vec tokens))}))))
    (is (not (contains? (start {}) :auth/tokens)))
    (doseq [pairs ["" " " "{" "{\"secret-a\":\"alice\"}" "[]" "[[\"secret-a\"]]" "[\"secret-a\"]" "null"
                   "[[\"secret-a\",\"alice\"]] secret-b"
                   "[[\"secret-a\",\"alice\"],[\"secret-a\",\"bob\"]]"
                   "[[\"secret-a\",\"unknown\"]]" "[[\"secret-a\",\" \"]]" "[[\"secret a\",\"alice\"]]"]
            :let [error (is (thrown? IllegalArgumentException (start {"OBS_AUTH_TOKENS" pairs})) pairs)]]
      (is (nil? (ex-cause error)))
      (is (not (str/includes? (str (ex-message error)) "secret"))))
    (is (= "one-token" (:auth/token (start {"OBS_AUTH_TOKEN" "one-token"}))))
    (doseq [token ["" " " "two words"]]
      (is (thrown? IllegalArgumentException (start {"OBS_AUTH_TOKEN" token})) (pr-str token)))
    (is (thrown? IllegalArgumentException
                 (start {"OBS_AUTH_TOKENS" "[[\"secret-a\",\"alice\"]]" "OBS_AUTH_TOKEN" "secret-b"})))))
