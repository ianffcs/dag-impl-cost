CREATE TABLE IF NOT EXISTS node_rollups (
    run_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    gross_spend_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    accepted_spend_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    estimated_spend_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    actual_spend_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    execution_seconds DOUBLE PRECISION NOT NULL DEFAULT 0,
    wall_seconds DOUBLE PRECISION NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, node_id)
);
