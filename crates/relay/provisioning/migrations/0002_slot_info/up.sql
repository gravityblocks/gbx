-- One row per slot the relay's slot view moved to, in slot order. start_at is
-- the relay's estimate of when the slot started, by its own clock. gbx: the
-- slot's leader has a connector active on this relay. slot_duration_ms: the
-- start_at of the next slot the view moved to minus this one's, so the last
-- slot before the relay stops has no row.
CREATE TABLE IF NOT EXISTS slot_info
(
    start_at DateTime64(9, 'UTC'),
    received_at DateTime64(9, 'UTC'),
    instance_id LowCardinality(String),
    slot UInt64,
    leader LowCardinality(String),
    gbx Bool,
    slot_duration_ms UInt32
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(received_at)
ORDER BY (instance_id, slot);
