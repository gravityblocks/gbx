-- Slots as this relay saw them. Each slot the relay moved to has a row from
-- the connector whose progress moved it there: the slot's leader when the
-- leader is a connector here, else the first connector to report the slot.
-- A leader's first report of each slot it leads always has a row, with
-- leader = true, even when the relay had already moved past that slot.
-- start_at is by the reporting connector's clock, received_at by the relay's.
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
