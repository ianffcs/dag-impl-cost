CREATE TABLE IF NOT EXISTS observability_events (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID UNIQUE NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    fact_key TEXT NOT NULL,
    event_type TEXT NOT NULL,
    run_id TEXT,
    user_id TEXT,
    occurred_at TIMESTAMPTZ NOT NULL,
    payload JSONB,
    sequence_number BIGINT NOT NULL,
    schema_version INT NOT NULL,
    consumed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX idx_obs_events_topic_partition_offset
    ON observability_events (kafka_topic, kafka_partition, kafka_offset);
CREATE INDEX idx_obs_events_run_id ON observability_events (run_id);
CREATE INDEX idx_obs_events_event_id ON observability_events (event_id);
