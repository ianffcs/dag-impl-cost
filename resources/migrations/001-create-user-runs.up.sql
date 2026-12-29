CREATE TABLE IF NOT EXISTS user_runs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID NOT NULL,
    run_id TEXT UNIQUE NOT NULL,
    user_id TEXT,
    request_id TEXT UNIQUE NOT NULL,
    status TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    schema_version INT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_user_runs_run_id ON user_runs (run_id);
CREATE INDEX idx_user_runs_request_id ON user_runs (request_id);
