CREATE TABLE IF NOT EXISTS nifi_raw_event (
    kafka_topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    kafka_timestamp TIMESTAMPTZ,
    kafka_key BYTEA,
    payload BYTEA,
    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
);

-- Mark each Kafka message when all of its lines have reached their destination.
ALTER TABLE nifi_raw_event ADD COLUMN IF NOT EXISTS normalized_at TIMESTAMPTZ;

ALTER TABLE processed_event
    ADD COLUMN IF NOT EXISTS record_index INTEGER,
    ADD COLUMN IF NOT EXISTS event_end_time TIMESTAMP;

ALTER TABLE failed_event
    ADD COLUMN IF NOT EXISTS kafka_topic TEXT,
    ADD COLUMN IF NOT EXISTS kafka_partition INTEGER,
    ADD COLUMN IF NOT EXISTS kafka_offset BIGINT,
    ADD COLUMN IF NOT EXISTS record_index INTEGER;

-- NiFi sends a duration in whole hours. The original los_time column is a timestamp.
ALTER TABLE admission ADD COLUMN IF NOT EXISTS los_hours BIGINT;

