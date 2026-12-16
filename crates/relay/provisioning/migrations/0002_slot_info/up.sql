-- One row per connector per slot, from the connector's progress as sent to
-- builders. start_at is by the connector's clock, received_at by the relay's.
-- state: 0 inactive, 1 warmup, 2 sequencing, 3 cooldown.
CREATE TABLE IF NOT EXISTS slot_info
(
    start_at DateTime64(9, 'UTC'),
    received_at DateTime64(9, 'UTC'),
    instance_id LowCardinality(String),
    connector_identity LowCardinality(String),
    slot UInt64,
    state UInt8,
    slot_duration_ms Nullable(UInt32),
    slot_expected_duration_ms UInt32
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(received_at)
ORDER BY (connector_identity, slot);
