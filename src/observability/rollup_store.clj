(ns observability.rollup-store
  "OBS-06: next.jdbc implementation of the RollupStore protocol.

  Provides jdbc-rollup-store backed by a javax.sql.DataSource with
  INSERT ON CONFLICT DO UPDATE for node_rollups, run_rollups, and
  user_rollups tables."
  (:require [next.jdbc :as jdbc]
            [observability.io :as io]))

(defn jdbc-rollup-store
  "Create a RollupStore backed by a next.jdbc DataSource.

  All three upsert methods use INSERT ON CONFLICT DO UPDATE with
  natural-key semantics.  updated_at is always set to NOW()."
  [datasource]
  (reify
    io/RollupStore
    (upsert-node-rollup! [_ run-id node-id metrics]
      (jdbc/execute! datasource
        ["INSERT INTO node_rollups
          (run_id, node_id, gross_spend_usd, accepted_spend_usd,
           estimated_spend_usd, actual_spend_usd,
           execution_seconds, wall_seconds, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, NOW())
          ON CONFLICT (run_id, node_id) DO UPDATE SET
            gross_spend_usd = EXCLUDED.gross_spend_usd,
            accepted_spend_usd = EXCLUDED.accepted_spend_usd,
            estimated_spend_usd = EXCLUDED.estimated_spend_usd,
            actual_spend_usd = EXCLUDED.actual_spend_usd,
            execution_seconds = EXCLUDED.execution_seconds,
            wall_seconds = EXCLUDED.wall_seconds,
            updated_at = NOW()"
         run-id node-id
         (:gross-spend-usd metrics 0.0)
         (:accepted-spend-usd metrics 0.0)
         (:estimated-spend-usd metrics 0.0)
         (:actual-spend-usd metrics 0.0)
         (:execution-seconds metrics 0.0)
         (:wall-seconds metrics 0.0)]
        {:return-keys? false})
      nil)

    (upsert-run-rollup! [_ run-id metrics]
      (jdbc/execute! datasource
        ["INSERT INTO run_rollups
          (run_id, gross_spend_usd, accepted_spend_usd,
           estimated_spend_usd, actual_spend_usd,
           execution_seconds, wall_seconds, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, NOW())
          ON CONFLICT (run_id) DO UPDATE SET
            gross_spend_usd = EXCLUDED.gross_spend_usd,
            accepted_spend_usd = EXCLUDED.accepted_spend_usd,
            estimated_spend_usd = EXCLUDED.estimated_spend_usd,
            actual_spend_usd = EXCLUDED.actual_spend_usd,
            execution_seconds = EXCLUDED.execution_seconds,
            wall_seconds = EXCLUDED.wall_seconds,
            updated_at = NOW()"
         run-id
         (:gross-spend-usd metrics 0.0)
         (:accepted-spend-usd metrics 0.0)
         (:estimated-spend-usd metrics 0.0)
         (:actual-spend-usd metrics 0.0)
         (:execution-seconds metrics 0.0)
         (:wall-seconds metrics 0.0)]
        {:return-keys? false})
      nil)

    (upsert-user-rollup! [_ user-id period-start period-end metrics]
      (jdbc/execute! datasource
        ["INSERT INTO user_rollups
          (user_id, period_start, period_end,
           gross_spend_usd, accepted_spend_usd,
           estimated_spend_usd, actual_spend_usd,
           execution_seconds, wall_seconds, updated_at)
          VALUES (?, ?::timestamptz, ?::timestamptz,
                  ?, ?, ?, ?, ?, ?, NOW())
          ON CONFLICT (user_id, period_start) DO UPDATE SET
            period_end = EXCLUDED.period_end,
            gross_spend_usd = EXCLUDED.gross_spend_usd,
            accepted_spend_usd = EXCLUDED.accepted_spend_usd,
            estimated_spend_usd = EXCLUDED.estimated_spend_usd,
            actual_spend_usd = EXCLUDED.actual_spend_usd,
            execution_seconds = EXCLUDED.execution_seconds,
            wall_seconds = EXCLUDED.wall_seconds,
            updated_at = NOW()"
         user-id period-start period-end
         (:gross-spend-usd metrics 0.0)
         (:accepted-spend-usd metrics 0.0)
         (:estimated-spend-usd metrics 0.0)
         (:actual-spend-usd metrics 0.0)
         (:execution-seconds metrics 0.0)
         (:wall-seconds metrics 0.0)]
        {:return-keys? false})
      nil)))
