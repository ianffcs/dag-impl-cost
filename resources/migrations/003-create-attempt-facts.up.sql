CREATE TABLE IF NOT EXISTS attempt_facts (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID UNIQUE NOT NULL REFERENCES observability_events(event_id),
    run_id TEXT NOT NULL,
    attempt_type TEXT NOT NULL,
    revision TEXT,
    node_id TEXT,
    status TEXT NOT NULL,
    attributes JSONB,
    occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_attempt_facts_run_id_node_id ON attempt_facts (run_id, node_id);
CREATE INDEX idx_attempt_facts_event_id ON attempt_facts (event_id);
