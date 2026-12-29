(ns observability.consumer-offset-store
  "OBS-06: next.jdbc implementation of ConsumerOffsetStore protocol.

  Provides jdbc-consumer-offset-store backed by a javax.sql.DataSource."
  (:require [next.jdbc :as jdbc]
            [next.jdbc.result-set :as rs]
            [observability.io :as io]))

(defn jdbc-consumer-offset-store
  "Create a ConsumerOffsetStore backed by a next.jdbc DataSource.

  read-consumer-offset SELECTs the max kafka_offset for the given
  (topic, partition, group-id).  Returns nil when no offset has been
  committed.

  write-consumer-offset! UPSERTs the offset for (topic, partition,
  group-id).  Returns nil."
  [datasource]
  (reify
    io/ConsumerOffsetStore
    (read-consumer-offset [_ topic partition group-id]
      (let [result (jdbc/execute-one! datasource
                     ["SELECT kafka_offset FROM consumer_offsets
                       WHERE kafka_topic = ? AND kafka_partition = ? AND group_id = ?"
                      topic partition group-id]
                     {:builder-fn rs/as-unqualified-lower-maps})]
        (:kafka_offset result)))
    (write-consumer-offset! [_ topic partition group-id offset]
      (jdbc/execute! datasource
        ["INSERT INTO consumer_offsets
          (kafka_topic, kafka_partition, group_id, kafka_offset)
          VALUES (?, ?, ?, ?)
          ON CONFLICT (kafka_topic, kafka_partition, group_id)
          DO UPDATE SET kafka_offset = EXCLUDED.kafka_offset,
                        updated_at = NOW()"
         topic partition group-id offset]
        {:return-keys? false})
      nil)))
