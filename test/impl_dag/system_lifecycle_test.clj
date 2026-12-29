(ns impl-dag.system-lifecycle-test
  "Closeable-system lifecycle tests for `impl-dag.system/config->system` and
  `impl-dag.cli/main`: close-once, constructor rollback, release of the
  internally owned decision-memory lock, and non-closure of caller-owned
  resources.  Every test injects fakes (observability.fakes) and asserts on
  the ordered effect log — no with-redefs."
  (:require [clojure.test :refer [deftest is]]
            [impl-dag.cli :as cli]
            [impl-dag.decision-memory :as decision-memory]
            [impl-dag.errors :as errors]
            [impl-dag.system :as system]
            [observability.fakes :as fakes]
            [observability.io :as io]))

(defn- memory-env
  "Env that enables the decision-memory store at /mem."
  []
  {"IMPL_DAG_DECISION_HISTORY_MODE" "record"
   "IMPL_DAG_DECISION_MEMORY_DIR" "/mem"})

(defn- lock-path [root] (str root "/decision-memory.lock"))

(defn- releases
  "The ordered [:release path] entries of a fake filesystem's effect log."
  [fake]
  (filterv #(= :release (first %)) (fakes/effect-log fake)))

;; ---------------------------------------------------------------------------
;; Close-once and internally owned lock release
;; ---------------------------------------------------------------------------

(deftest with-open-closes-internally-owned-store-exactly-once
  (let [fake (fakes/fake-filesystem)
        fs (:filesystem fake)
        sys (system/config->system {:env (memory-env) :fs fs})]
    (is (some? (:decision-memory-store sys)))
    (is (= 1 (count (filter #(= :acquire (first %)) (fakes/effect-log fake))))
        "the store lock is acquired once during construction")
    (with-open [s sys]
      (is (some? (:decision-memory-store s))
          "the store is available while the system is open"))
    (is (= [[:release (lock-path "/mem")]] (releases fake))
        "with-open released the internally owned lock")
    (is (empty? (:locks @(:state fake))))
    (.close sys)
    (is (= [[:release (lock-path "/mem")]] (releases fake))
        "a second close is a no-op (close-once)")))

;; ---------------------------------------------------------------------------
;; Caller-owned resources are never closed by the system
;; ---------------------------------------------------------------------------

(deftest injected-decision-memory-store-stays-caller-owned
  (let [fake (fakes/fake-filesystem)
        fs (:filesystem fake)
        store (decision-memory/open-store fs "/caller-mem")
        sys (system/config->system {:env (memory-env)
                                    :fs fs
                                    :decision-memory-store store})]
    (is (identical? store (:decision-memory-store sys)))
    (with-open [s sys]
      (is (identical? store (:decision-memory-store s))))
    (is (= [] (releases fake))
        "closing the system never releases the caller-owned store lock")
    (is (contains? (:locks @(:state fake)) (lock-path "/caller-mem")))
    (is (nil? (decision-memory/close-store store))
        "the caller can still close it itself afterwards")
    (is (= [[:release (lock-path "/caller-mem")]] (releases fake)))))

(deftest injected-auto-closeables-are-never-closed
  (let [closes (atom 0)
        closeable (reify java.io.Closeable
                    (close [_] (swap! closes inc)))
        fake (fakes/fake-filesystem)
        sys (system/config->system {:env {}
                                    :fs (:filesystem fake)
                                    :decision-memory-store closeable
                                    :adapters {:caller-owned closeable}})]
    (with-open [s sys]
      (is (identical? closeable (:decision-memory-store s)))
      (is (identical? closeable (get-in s [:adapters :caller-owned]))))
    (is (= 0 @closes)
        "AutoCloseability alone never transfers ownership to the system")))

;; ---------------------------------------------------------------------------
;; Constructor rollback
;; ---------------------------------------------------------------------------

(deftest constructor-failure-rolls-back-internally-owned-store
  (let [fake (fakes/fake-filesystem)
        fs (:filesystem fake)
        env (assoc (memory-env) "IMPL_DAG_KEV_MCP_ARGV" "not-json")
        exc (try (system/config->system {:env env :fs fs})
                 nil
                 (catch clojure.lang.ExceptionInfo e e))]
    (is (some? exc))
    (is (errors/feature-run-error? exc))
    (is (.contains (ex-message exc)
                   "IMPL_DAG_KEV_MCP_ARGV must be a JSON argv vector"))
    (is (= [[:release (lock-path "/mem")]] (releases fake))
        "the constructor released the internal lock before propagating")
    (is (empty? (:locks @(:state fake))))))

(deftest constructor-failure-before-store-creation-leaves-no-lock
  (let [fake (fakes/fake-filesystem)
        fs (:filesystem fake)
        env (assoc (memory-env) "IMPL_DAG_DECISION_HISTORY_MODE" "bogus")
        exc (try (system/config->system {:env env :fs fs})
                 nil
                 (catch clojure.lang.ExceptionInfo e e))]
    (is (some? exc))
    (is (.contains (ex-message exc) "IMPL_DAG_DECISION_HISTORY_MODE"))
    (is (= [] (releases fake))
        "no store was created, so there is nothing to roll back")))

;; ---------------------------------------------------------------------------
;; make-system compatibility delegate
;; ---------------------------------------------------------------------------

(deftest make-system-delegates-and-loads-config-before-adapters
  (let [fake (fakes/fake-filesystem)
        fs (:filesystem fake)]
    (io/write-atomic! fs "/client.env"
                      (str "IMPL_DAG_DECISION_HISTORY_MODE=record\n"
                           "IMPL_DAG_DECISION_MEMORY_DIR=/from-file\n"))
    (let [sys (system/make-system {:env {"IMPL_DAG_ENV_FILE" "/client.env"
                                         "IMPL_DAG_DECISION_MEMORY_DIR" "/shell-wins"}
                                   :fs fs
                                   :load-env? true})]
      (is (= "record" (get-in sys [:env "IMPL_DAG_DECISION_HISTORY_MODE"])))
      (is (= "/shell-wins" (get-in sys [:env "IMPL_DAG_DECISION_MEMORY_DIR"]))
          "shell env still wins over the file")
      (is (= {"IMPL_DAG_DECISION_HISTORY_MODE" "record"}
             (:env-from-file sys)))
      (is (some? (:decision-memory-store sys)))
      (.close sys)
      (is (= [[:release (lock-path "/shell-wins")]] (releases fake))))))

;; ---------------------------------------------------------------------------
;; CLI close behavior
;; ---------------------------------------------------------------------------

(deftest cli-main-never-closes-a-supplied-system
  (let [fake (fakes/fake-filesystem)
        fs (:filesystem fake)
        sys (system/config->system {:env (memory-env) :fs fs})
        out (java.io.StringWriter.)
        code (binding [*out* out] (cli/main ["config"] sys))]
    (is (= 0 code))
    (is (.contains (str out) "env file:"))
    (is (= [] (releases fake))
        "main leaves the caller-owned system open")
    (is (contains? (:locks @(:state fake)) (lock-path "/mem")))
    (.close sys)
    (is (= [[:release (lock-path "/mem")]] (releases fake)))))
