CREATE TABLE IF NOT EXISTS consumer_offsets (
    kafka_topic TEXT NOT NULL,
    kafka_partition INT NOT NULL,
    group_id TEXT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (kafka_topic, kafka_partition, group_id)
);
