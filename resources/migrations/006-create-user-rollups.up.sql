CREATE TABLE IF NOT EXISTS user_rollups (
    user_id TEXT NOT NULL,
    period_start TIMESTAMPTZ NOT NULL,
    period_end TIMESTAMPTZ NOT NULL,
    gross_spend_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    accepted_spend_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    estimated_spend_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    actual_spend_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    execution_seconds DOUBLE PRECISION NOT NULL DEFAULT 0,
    wall_seconds DOUBLE PRECISION NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, period_start)
);
