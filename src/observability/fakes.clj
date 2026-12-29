(ns observability.fakes
  "OBS-02/OBS-07: Deterministic fakes for the observability IO protocols.

  Every fake holds its own state in a local atom (not global).
  Two independent instances never share state."
  (:require [clojure.string :as str]
            [observability.io :as io])
  (:import [java.time Instant Duration]
           [java.util UUID]))

;; ---------------------------------------------------------------------------
;; Clock
;; ---------------------------------------------------------------------------

(defn fake-clock
  "Create a fake Clock that always returns `instant` (an Instant).

  Returns a map {:clock <Clock reify> :state <atom>}.  Use
  (advance! clock-map duration) and (set-instant! clock-map instant)
  to mutate the returned time."
  [^Instant instant]
  (let [state (atom instant)]
    {:clock (reify io/Clock
              (now [_] @state))
     :state state}))

(defn advance!
  "Advance `clock` by `duration` (a java.time.Duration)."
  [{:keys [state]} ^Duration duration]
  (swap! state #(.plus % duration))
  nil)

(defn set-instant!
  "Set `clock` to a specific `instant` (a java.time.Instant)."
  [{:keys [state]} ^Instant instant]
  (reset! state instant)
  nil)

;; ---------------------------------------------------------------------------
;; UuidGenerator
;; ---------------------------------------------------------------------------

(defn fake-uuids
  "Create a fake UuidGenerator producing deterministic sequential UUIDs.

  The first call returns 00000000-0000-0000-0000-000000000001,
  the second 00000000-0000-0000-0000-000000000002, and so on."
  []
  (let [counter (atom 0)]
    (reify
      io/UuidGenerator
      (next-uuid [_]
        (let [n (swap! counter inc)]
          (UUID/fromString (format "00000000-0000-0000-0000-%012d" n)))))))

;; ---------------------------------------------------------------------------
;; UserRunRepository
;; ---------------------------------------------------------------------------

(defn fake-repository
  "Create a fake UserRunRepository backed by an in-memory atom map.

  insert-run! returns {:ok? true :run run} on success, or
  {:ok? false :error :duplicate-request-id} when the request-id already exists
  (the legacy contract; create-user-run! resolves duplicates via
  find-run-by-request-id, matching the canonical JDBC adapter).
  find-run and find-run-by-request-id return nil when not found.
  settle-run-event! implements the projection settlement contract documented
  on io/UserRunRepository: :created / :updated / :ignored / :rejected, each
  returning the settled run; run/user identity is never overwritten.

  An optional `store` — either an atom (shared with fake-query-functions)
  or a plain map seed (a fresh atom is created; the created atom is not
  returned, so pass an atom when sharing is needed)."
  ([]
   (fake-repository (atom {:runs {}})))
  ([store]
   (let [store (if (instance? clojure.lang.Atom store)
                 store
                 (atom store))
         state (atom {:by-id {} :by-request-id {} :projection {}})]
     (reify
       io/UserRunRepository
       (insert-run! [_ run]
         (let [request-id (:request-id run)]
           (if (get-in @state [:by-request-id request-id])
             {:ok? false :error :duplicate-request-id}
             (let [run-id (:run-id run)]
               (swap! state update :by-id assoc run-id run)
               (swap! state update :by-request-id assoc request-id run-id)
               (swap! store update :runs assoc (str run-id) run)
               {:ok? true :run run}))))
       (find-run [_ run-id]
         (get-in @state [:by-id run-id]))
       (find-run-by-request-id [_ request-id]
         (let [run-id (get-in @state [:by-request-id request-id])]
           (when run-id
             (get-in @state [:by-id run-id]))))
       (settle-run-event! [_ event]
         (let [request-id (:request-id event)
               run-id (if (instance? java.util.UUID (:run-id event))
                        (:run-id event)
                        (java.util.UUID/fromString (str (:run-id event))))
               user-id (:user-id event)
               status (keyword (name (:status event)))
               event-id (str (:event-id event))
               occurred-at (:occurred-at event)
               existing-id (get-in @state [:by-request-id request-id])
               existing (when existing-id (get-in @state [:by-id existing-id]))]
           (cond
             (nil? existing)
             (let [run {:schema-version 1
                        :run-id run-id
                        :user-id user-id
                        :request-id request-id
                        :created-at occurred-at
                        :status status}]
               (swap! state (fn [s]
                              (-> s
                                  (assoc-in [:by-id run-id] run)
                                  (assoc-in [:by-request-id request-id] run-id)
                                  (assoc-in [:projection request-id]
                                            {:occurred-at occurred-at :event-id event-id}))))
               (swap! store update :runs assoc (str run-id) run)
               {:status :created :run run})

             (or (not= (:run-id existing) run-id)
                 (not= (:user-id existing) user-id))
             {:status :rejected :run existing}

             (not (.isBefore ^java.time.Instant occurred-at
                             (or (get-in @state [:projection request-id :occurred-at])
                                 (:created-at existing))))
             (let [updated (assoc existing :status status)]
               (swap! state (fn [s]
                              (-> s
                                  (assoc-in [:by-id run-id] updated)
                                  (assoc-in [:projection request-id]
                                            {:occurred-at occurred-at :event-id event-id}))))
               (swap! store update :runs assoc (str run-id) updated)
               {:status :updated :run updated})

             :else
             {:status :ignored :run existing})))))))

;; ---------------------------------------------------------------------------
;; OutboxOffsetStore
;; ---------------------------------------------------------------------------

(defn fake-offset-store
  "Create a fake OutboxOffsetStore backed by an in-memory atom map.
  read-offset returns nil when no offset has been written for a source."
  []
  (let [state (atom {})]
    (reify
      io/OutboxOffsetStore
      (read-offset [_ source]
        (get @state source))
      (write-offset! [_ source offset]
        (swap! state assoc source offset)
        nil))))

;; ---------------------------------------------------------------------------
;; EventPublisher
;; ---------------------------------------------------------------------------

(defn fake-publisher
  "Create a fake EventPublisher that records published events.

  Returns a map {:publisher <EventPublisher reify> :state <atom>}.
  Use (published fake-publisher) to retrieve the vector of
  {:topic <topic> :event <event>} maps that have been published."
  []
  (let [state (atom [])]
    {:publisher (reify io/EventPublisher
                  (publish! [_ topic event]
                    (swap! state conj {:topic topic :event event})
                    nil))
     :state state}))

(defn published
  "Return the vector of {:topic topic :event event} maps published so far."
  [{:keys [state]}]
  @state)

;; ---------------------------------------------------------------------------
;; SchemaRegistry
;; ---------------------------------------------------------------------------

(defn fake-schema-registry
  "Create a fake SchemaRegistry that returns incrementing integer ids.

  register-schema! returns the next integer (1, 2, 3, ...) for each call.
  fetch-schema returns the last-registered schema for a subject, or nil."
  []
  (let [counter (atom 0)
        schemas (atom {})]
    (reify
      io/SchemaRegistry
      (register-schema! [_ subject schema]
        (let [id (swap! counter inc)]
          (swap! schemas assoc subject {:id id :schema schema})
          id))
      (fetch-schema [_ subject]
        (get-in @schemas [subject :schema])))))

;; ---------------------------------------------------------------------------
;; OBS-08: In-memory FileSystem fake
;; ---------------------------------------------------------------------------

(defn effect-log
  "Return the ordered vector of effect entries recorded by a fake that keeps
  a :log in its state atom (currently fake-filesystem).  Each entry is a
  vector [op path] — or [op path extra..] where noted — in call order:
    [:mkdirs path] [:write path] [:read path] [:exists path] [:delete path]
    [:last-modified path] [:append path] [:acquire path boolean?]
    [:release path] [:list-dir path] [:private-directory path]
    [:owned-directory path] [:owned-directory? path] [:artifact-fingerprint root]
    [:list-owned-payloads root] [:delete-owned-payloads! root]

  Failed calls are logged before the failure is raised, so tests can assert
  both the attempted effect and the injected error."
  [{:keys [state]}]
  (:log @state))

(defn fake-filesystem
  "Create a deterministic in-memory FileSystem fake.

  Returns a map {:filesystem <FileSystem reify> :state <atom>} where the
  state atom holds {:files {path content-string} :dirs #{path}
  :locks #{path} :writes #{path} :appends #{path} :mtimes {path tick}
  :tick n :log [[op path] ...]}.

  Locks are a simple in-process set: acquire-lock! returns a handle only
  when the path is not already locked, so concurrent-create tests exercise
  the same mutual-exclusion contract as the real adapter.

  Writes stamp a monotonically increasing logical mtime (like the real
  filesystem updating lastModified); tests set :mtimes entries explicitly
  via the state atom for controlled freshness scenarios. last-modified
  returns 0 for paths never written, mirroring java.io.File.lastModified.

  Every protocol call is appended to the ordered :log in the state atom in
  call order (see observability.fakes/effect-log); failed calls are logged
  before they throw.

  Options (each a set of paths unless noted):
    :fail-writes   — write-atomic! throws, to test honest-error and
                     retry-convergence behavior.
    :fail-reads    — read-file throws, to test the injected-read error
                     contract of read paths.
    :fail-locks    — acquire-lock! throws, to test lock-cleanup-on-error.
    :fail-releases — release-lock! throws, to test cleanup ordering when
                     release itself fails."
  ([] (fake-filesystem {}))
  ([{:keys [fail-writes fail-reads fail-locks fail-releases]}]
   (let [state (atom {:files {} :dirs #{} :locks #{} :writes #{} :appends #{}
                      :mtimes {} :tick 0 :log []})]
     {:state state
      :filesystem
      (reify io/FileSystem
        (mkdirs! [_ path]
          (swap! state (fn [s]
                         (-> s
                             (update :log conj [:mkdirs path])
                             (update :dirs conj path))))
          path)

        (write-atomic! [_ path content]
          (swap! state update :log conj [:write path])
          (when (contains? (set fail-writes) path)
            (throw (ex-info "simulated write failure" {:path path})))
          (swap! state (fn [s]
                         (let [tick (inc (:tick s))]
                           (-> s
                               (assoc :tick tick)
                               (assoc-in [:files path] content)
                               (update :writes conj path)
                               (assoc-in [:mtimes path] tick)))))
          path)

        (read-file [_ path]
          (swap! state update :log conj [:read path])
          (when (contains? (set fail-reads) path)
            (throw (ex-info "simulated read failure" {:path path})))
          (get-in @state [:files path]))

        (exists? [_ path]
          (swap! state update :log conj [:exists path])
          (let [s @state]
            (or (contains? (:files s) path)
                (contains? (:dirs s) path))))

        (delete! [_ path]
          (swap! state update :log conj [:delete path])
          (let [existed (contains? (:files @state) path)]
            (swap! state (fn [s]
                           (-> s
                               (update :files dissoc path)
                               (update :mtimes dissoc path))))
            existed))

        (last-modified [_ path]
          (swap! state update :log conj [:last-modified path])
          (get-in @state [:mtimes path] 0))

        (append-line! [_ path line]
          (swap! state update :log conj [:append path])
          (swap! state (fn [s]
                         (let [tick (inc (:tick s))]
                           (-> s
                               (assoc :tick tick)
                               (update-in [:files path] (fnil str "") (str line "\n"))
                               (update :appends conj path)
                               (assoc-in [:mtimes path] tick)))))
          path)

        (acquire-lock! [_ path]
          (swap! state update :log conj [:acquire path])
          (when (contains? (set fail-locks) path)
            (throw (ex-info "simulated lock acquisition failure" {:path path})))
          ;; Decide from the committed old/new values, never from a side
          ;; effect inside the swap fn: swap! may retry that fn, and a flag set
          ;; by a discarded attempt would hand out a second handle.
          (let [[old _] (swap-vals! state (fn [s]
                                            (if (contains? (:locks s) path)
                                              s
                                              (update s :locks conj path))))]
            (when-not (contains? (:locks old) path) {:path path})))

        (release-lock! [_ handle]
          (when handle
            (swap! state update :log conj [:release (:path handle)])
            (when (contains? (set fail-releases) (:path handle))
              (throw (ex-info "simulated lock release failure"
                              {:path (:path handle)})))
            (swap! state update :locks disj (:path handle)))
          nil)

        (list-dir [_ path]
          (swap! state update :log conj [:list-dir path])
          (let [s @state
                prefix (str path "/")]
            (when (contains? (:dirs s) path)
              (let [dirs (atom #{})
                    files (atom #{})]
                (doseq [d (:dirs s)]
                  (when (.startsWith d prefix)
                    (let [rest (.substring d (count prefix))
                          slash (.indexOf rest "/")]
                      (if (neg? slash)
                        (swap! dirs conj rest)
                        (swap! dirs conj (.substring rest 0 slash))))))
                (doseq [f (keys (:files s))]
                  (when (.startsWith f prefix)
                    (let [rest (.substring f (count prefix))]
                      (when-not (.contains rest "/")
                        (swap! files conj rest)))))
                {:dirs (vec (sort @dirs))
                 :files (vec (sort @files))}))))

        io/AdaptiveFileSystem
        (canonical-path [_ path] (str path))
        (private-directory! [_ path]
          (swap! state update :log conj [:private-directory path])
          (swap! state
                 (fn [s]
                   (when (contains? (:files s) path)
                     (throw (java.nio.file.FileAlreadyExistsException. path)))
                   (update s :dirs conj path)))
          true)
        (owned-directory! [_ parent name exclusive?]
          (let [path (str parent "/" name)]
            (swap! state update :log conj [:owned-directory path])
            (swap! state
                   (fn [s]
                     (when (or (contains? (:files s) path)
                               (and exclusive? (contains? (:dirs s) path)))
                       (throw (java.nio.file.FileAlreadyExistsException. path)))
                     (update s :dirs conj path)))
            path))
        (owned-directory? [_ path]
          (swap! state update :log conj [:owned-directory? path])
          (contains? (:dirs @state) path))
        (read-owned-file [this path]
          (io/read-file this path))
        (write-synced! [this path content]
          (io/write-atomic! this path content))
        (artifact-fingerprint [_ root relative hash?]
          (swap! state update :log conj [:artifact-fingerprint root])
          (let [path (str root "/" relative)
                content (get-in @state [:files path])]
            (when-not content
              (throw (java.nio.file.NoSuchFileException. path)))
            (when hash?
              (let [digest (java.security.MessageDigest/getInstance "SHA-256")]
                (.formatHex (java.util.HexFormat/of)
                            (.digest digest (.getBytes ^String content java.nio.charset.StandardCharsets/UTF_8)))))))
        (list-owned-payloads [_ root]
          (swap! state update :log conj [:list-owned-payloads root])
          (let [prefix (str root "/")
                paths (for [path (keys (:files @state))
                            :when (.startsWith ^String path prefix)]
                        (subs path (count prefix)))]
            (->> paths sort vec)))
        (delete-owned-payloads! [_ root relative-paths]
          (swap! state update :log conj [:delete-owned-payloads! root])
          (let [relative-paths (vec (distinct relative-paths))
                _ (doseq [relative relative-paths]
                    (when (or (not (string? relative)) (empty? relative)
                              (.startsWith ^String relative "/")
                              (some #{"" "." ".."} (str/split relative #"/" -1)))
                      (throw (java.io.IOException. (str "invalid owned relative path: " relative)))))
                paths (mapv #(str root "/" %) relative-paths)]
            (doseq [path paths]
              (when-not (contains? (:files @state) path)
                (throw (java.nio.file.NoSuchFileException. path))))
            (swap! state update :files #(apply dissoc % paths))
            paths)))})))

;; ---------------------------------------------------------------------------
;; OBS-07: In-memory read-query fakes
;; ---------------------------------------------------------------------------

(defn fake-query-functions
  "Create an in-memory query-functions map implementing the same
  signatures as the low-level JDBC read functions in observability.queries,
  backed by an in-memory atom store.

  `store` — a map (or atom of a map) with keys:
    :runs         {run-id-string <canonical kebab-case run map>}
    :run-rollups  {run-id-string <kebab-case rollup map>}
    :node-rollups {run-id-string [<kebab-case rollup map> ...]}
    :user-rollups {\"<user-id>|<period-start-iso>\" <kebab-case rollup map>}
    :attempts     {run-id-string [<kebab-case attempt map> ...]}

  Returns {:functions <query-functions map> :state <atom>}.

  Pagination semantics match the JDBC layer: default limit 50, max 100,
  keyset cursor (node_id string / numeric attempt id string), next-cursor
  present only when more rows exist."
  [store]
  (let [state (if (instance? clojure.lang.Atom store) store (atom store))]
    (letfn [(bounded [limit]
              (cond
                (nil? limit) 50
                (not (integer? limit)) ::invalid
                (pos? limit) (min limit 100)
                :else ::invalid))
            (page [items limit cursor key-fn]
              (let [sorted (sort-by key-fn items)
                    after (if (some? cursor)
                            (filter #(pos? (compare (key-fn %) cursor)) sorted)
                            sorted)
                    more (> (count after) limit)]
                (merge {:items (vec (take limit after))}
                       (when more
                         {:next-cursor (str (key-fn (nth after (dec limit))))}))))]
      {:functions
       {:get-user-run
        (fn [run-id]
          (or (get (:runs @state) (str run-id))
              ;; Fall back to runs created through the fake repository so
              ;; create-then-get round trips work in focused tests.
              (when (instance? java.util.UUID run-id)
                (some (fn [[_ run]]
                        (when (= run-id (:run-id run)) run))
                      (seq (:runs @state))))))
        :get-run-rollup
        (fn [run-id]
          (get (:run-rollups @state) (str run-id)))
        :list-node-rollups
        (fn [run-id limit cursor]
          (let [l (bounded limit)]
            (cond
              (= ::invalid l)
              {:ok? false :error {:code :invalid-limit
                                  :message "limit must be a positive integer"
                                  :details {:limit limit}}}
              (and (some? cursor) (or (not (string? cursor)) (empty? cursor)))
              {:ok? false :error {:code :invalid-cursor
                                  :message "cursor must be a string"
                                  :details {:cursor cursor}}}
              :else
              (merge {:ok? true}
                     (page (get (:node-rollups @state) (str run-id) [])
                           l cursor :node-id)))))
        :get-user-rollup
        (fn [user-id period-start]
          (get (:user-rollups @state) (str user-id "|" period-start)))
        :list-attempts
        (fn [run-id limit cursor]
          (let [l (bounded limit)
                id (when (some? cursor)
                     (try
                       (if (and (string? cursor) (re-matches #"[1-9][0-9]*" cursor))
                         (Long/parseLong cursor) ::invalid)
                       (catch NumberFormatException _ ::invalid)))]
            (cond
              (= ::invalid l)
              {:ok? false :error {:code :invalid-limit
                                  :message "limit must be a positive integer"
                                  :details {:limit limit}}}
              (= ::invalid id)
              {:ok? false :error {:code :invalid-cursor
                                  :message "cursor must be a numeric attempt id"
                                  :details {:cursor cursor}}}
              :else
              (merge {:ok? true}
                     (page (get (:attempts @state) (str run-id) [])
                           l id :id)))))}
       :state state})))

;; ---------------------------------------------------------------------------
;; C02/P08: in-memory RollupStore and ConsumerOffsetStore fakes
;; ---------------------------------------------------------------------------

(defn fake-rollup-store
  "Exhaustive in-memory RollupStore fake implementing every protocol method.

  Returns {:rollup-store <RollupStore reify> :state atom} where state holds:
    :node-rollups {run-id {node-id metrics-map}}
    :run-rollups  {run-id metrics-map}
    :user-rollups {[user-id period-start] {:period-end string :metrics map}}
    :calls        vector of [:node run-id node-id metrics] |
                   [:run run-id metrics] |
                   [:user user-id period-start period-end metrics]

  Re-upserting a natural key REPLACES the prior entry, mirroring the JDBC
  adapter's INSERT ON CONFLICT DO UPDATE.

  Options:
    :fail-on — a set of #{:node :run :user} for which the upsert throws, to
               test batch-failure behavior through the seam."
  ([] (fake-rollup-store {}))
  ([{:keys [fail-on]}]
   (let [state (atom {:node-rollups {} :run-rollups {} :user-rollups {} :calls []})]
     {:state state
      :rollup-store
      (reify io/RollupStore
        (upsert-node-rollup! [_ run-id node-id metrics]
          (when (contains? fail-on :node)
            (throw (ex-info "simulated node rollup failure" {:kind :node})))
          (swap! state (fn [s]
                         (-> s
                             (assoc-in [:node-rollups run-id node-id] metrics)
                             (update :calls conj [:node run-id node-id metrics]))))
          nil)
        (upsert-run-rollup! [_ run-id metrics]
          (when (contains? fail-on :run)
            (throw (ex-info "simulated run rollup failure" {:kind :run})))
          (swap! state (fn [s]
                         (-> s
                             (assoc-in [:run-rollups run-id] metrics)
                             (update :calls conj [:run run-id metrics]))))
          nil)
        (upsert-user-rollup! [_ user-id period-start period-end metrics]
          (when (contains? fail-on :user)
            (throw (ex-info "simulated user rollup failure" {:kind :user})))
          (swap! state (fn [s]
                         (-> s
                             (assoc-in [:user-rollups [user-id period-start]]
                                       {:period-end period-end :metrics metrics})
                             (update :calls conj [:user user-id period-start period-end metrics]))))
          nil))})))

(defn fake-consumer-offset-store
  "Exhaustive in-memory ConsumerOffsetStore fake implementing every protocol
  method.

  Returns {:offset-store <ConsumerOffsetStore reify> :state atom} where state
  holds:
    :offsets {[topic partition group-id] offset}
    :calls   vector of [:write topic partition group-id offset]

  Options:
    :fail-on — a set of #{:write :read} for which the operation throws."
  ([] (fake-consumer-offset-store {}))
  ([{:keys [fail-on]}]
   (let [state (atom {:offsets {} :calls []})]
     {:state state
      :offset-store
      (reify io/ConsumerOffsetStore
        (read-consumer-offset [_ topic partition group-id]
          (when (contains? fail-on :read)
            (throw (ex-info "simulated offset read failure" {:kind :read})))
          (get-in @state [:offsets [topic partition group-id]]))
        (write-consumer-offset! [_ topic partition group-id offset]
          (when (contains? fail-on :write)
            (throw (ex-info "simulated offset write failure" {:kind :write})))
          (swap! state (fn [s]
                         (-> s
                             (assoc-in [:offsets [topic partition group-id]] offset)
                             (update :calls conj [:write topic partition group-id offset]))))
          nil))})))

(defn fake-event-store
  "Exhaustive in-memory EventStore fake implementing every protocol method.

  Returns {:event-store <EventStore reify> :state atom} where state holds:
    :events {event-id event-map}
    :calls  vector of events passed to insert-event!

  insert-event! stores by :event_id and returns the stored event, or nil when
  the event_id already exists — mirroring the JDBC adapter's ON CONFLICT
  (event_id) DO NOTHING.

  Options:
    :fail-on — a set of #{:insert :find} for which the operation throws."
  ([] (fake-event-store {}))
  ([{:keys [fail-on]}]
   (let [state (atom {:events {} :calls []})]
     {:state state
      :event-store
      (reify io/EventStore
        (insert-event! [_ event]
          (when (contains? fail-on :insert)
            (throw (ex-info "simulated event insert failure" {:kind :insert})))
          (swap! state update :calls conj event)
          (let [id (:event_id event)]
            (if (contains? (:events @state) id)
              nil
              (do (swap! state assoc-in [:events id] event)
                  event))))
        (find-event-by-id [_ event-id]
          (when (contains? fail-on :find)
            (throw (ex-info "simulated event find failure" {:kind :find})))
          (get (:events @state) event-id)))})))

;; ---------------------------------------------------------------------------
;; Closeable with ordered call log and failure injection
;; ---------------------------------------------------------------------------

(defn fake-closeable
  "Create a fake java.lang.AutoCloseable with an ordered call log and
  optional failure injection.

  Returns {:closeable <AutoCloseable> :state atom} where state holds
    :closed? — true once a close has completed without throwing
    :calls    — vector with one :close entry per close attempt, in order

  Options:
    :fail-on — a set of #{:close} for which close throws after logging the
               attempt, to test cleanup paths that must survive a failing
               close.  A failed close leaves :closed? false, mirroring a
               resource that was never actually released."
  ([] (fake-closeable {}))
  ([{:keys [fail-on]}]
   (let [state (atom {:closed? false :calls []})]
     {:state state
      :closeable (reify java.lang.AutoCloseable
                   (close [_]
                     (swap! state update :calls conj :close)
                     (when (contains? fail-on :close)
                       (throw (ex-info "simulated close failure" {:kind :close})))
                     (swap! state assoc :closed? true)
                     nil))})))
