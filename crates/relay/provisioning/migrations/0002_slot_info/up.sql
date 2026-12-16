-- One row per slot: the progress that started it on this relay, from its
-- leader when the leader is a connector here, else from the first connector.
-- start_at is by that connector's clock, received_at by the relay's.
CREATE TABLE IF NOT EXISTS slot_info
(
    start_at DateTime64(9, 'UTC'),
    received_at DateTime64(9, 'UTC'),
    instance_id LowCardinality(String),
    slot UInt64,
    connector_identity LowCardinality(String),
    leader Bool,
    slot_expected_duration_ms UInt32
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(received_at)
ORDER BY (instance_id, slot);
