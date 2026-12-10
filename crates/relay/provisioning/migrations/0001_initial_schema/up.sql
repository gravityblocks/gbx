CREATE TABLE IF NOT EXISTS health_info
(
    inserted_at DateTime64(9, 'UTC'),
    instance_id LowCardinality(String),
    started_at DateTime64(9, 'UTC'),
    version LowCardinality(String),
    commit LowCardinality(String),
    branch LowCardinality(String),
    built_at LowCardinality(String),
    config_json String DEFAULT '{}'
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(inserted_at)
ORDER BY (instance_id, inserted_at);

CREATE TABLE IF NOT EXISTS mini_block_events_v2
(
    timestamp DateTime64(9, 'UTC'),
    instance_id LowCardinality(String),
    connector_identity LowCardinality(String) DEFAULT '',
    slot UInt64 DEFAULT 0,
    index_in_slot UInt32 DEFAULT 0,
    event LowCardinality(String),
    builder_id LowCardinality(String) DEFAULT '',
    mini_block_uuid Nullable(UUID),
    protocol_fees UInt64 DEFAULT 0,
    jito_tips UInt64 DEFAULT 0,
    builder_payment UInt64 DEFAULT 0,
    execution_cost Nullable(UInt64),
    cost_budget UInt64 DEFAULT 0,
    deadline DateTime64(9, 'UTC') DEFAULT toDateTime64(0, 9, 'UTC'),
    order_count UInt32 DEFAULT 0,
    skipped_rounds UInt32 DEFAULT 0,
    is_last Bool DEFAULT false,
    reason LowCardinality(String) DEFAULT '',
    market_tick_signature Nullable(FixedString(64)),
    market_tick_timestamp_ns Int64 DEFAULT 0,
    market_tick_uuid Nullable(UUID) DEFAULT NULL,
    linked_to Nullable(UUID) DEFAULT NULL
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (instance_id, ifNull(mini_block_uuid, toUUID('00000000-0000-0000-0000-000000000000')), timestamp);

-- Signature sorts before mini_block_uuid so a transaction's copies across a
-- slot's offers sit together and compress.
CREATE TABLE IF NOT EXISTS mini_block_transactions_v2
(
    ingested_at DateTime64(9, 'UTC') CODEC(ZSTD(1)),
    instance_id LowCardinality(String),
    connector_identity LowCardinality(String),
    builder_id LowCardinality(String),
    slot UInt64,
    index_in_slot UInt32,
    order_index UInt32 CODEC(ZSTD(1)),
    mini_block_uuid UUID CODEC(ZSTD(1)),
    order_type LowCardinality(String),
    bundle_id Nullable(String),
    bundle_tx_index Nullable(UInt8),
    signature FixedString(64) CODEC(ZSTD(3))
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMMDD(ingested_at)
ORDER BY (connector_identity, slot, signature, mini_block_uuid, index_in_slot, order_index)
TTL ingested_at + INTERVAL 14 DAY DELETE
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS connector_handshakes
(
    timestamp DateTime64(9, 'UTC'),
    instance_id LowCardinality(String),
    connector_identity LowCardinality(String),
    conn_version LowCardinality(String),
    num_threads UInt8,
    filter_ofac Bool,
    blacklisted_accounts UInt32,
    jito_tip_weight_bps UInt16
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(timestamp)
ORDER BY (connector_identity, timestamp);

CREATE TABLE IF NOT EXISTS connector_ingested_orders
(
    relay_sent_at DateTime64(9, 'UTC'),
    conn_received_at DateTime64(9, 'UTC'),
    conn_sent_at DateTime64(9, 'UTC'),
    src_addr Nullable(IPv6),
    instance_id LowCardinality(String),
    connector_identity LowCardinality(String),
    source_uri LowCardinality(String),
    order_type LowCardinality(String),
    bundle_id Nullable(String),
    bundle_tx_index Nullable(UInt8),
    signature FixedString(64)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(relay_sent_at)
ORDER BY (signature, relay_sent_at)
TTL relay_sent_at + INTERVAL 14 DAY DELETE;

CREATE TABLE IF NOT EXISTS connector_execution_results
(
    relay_received_at DateTime64(9, 'UTC'),
    conn_graph_received_at DateTime64(9, 'UTC'),
    conn_forwarded_at DateTime64(9, 'UTC'),
    conn_result_received_at DateTime64(9, 'UTC'),
    instance_id LowCardinality(String),
    connector_identity LowCardinality(String),
    slot UInt64,
    mini_block_uuid UUID,
    worker UInt8,
    order_type LowCardinality(String),
    bundle_id Nullable(String),
    bundle_tx_index Nullable(UInt8),
    signature Nullable(FixedString(64)),
    execution_slot UInt64,
    cost_units UInt64,
    not_included_reason LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(relay_received_at)
ORDER BY (connector_identity, slot, mini_block_uuid, relay_received_at)
TTL relay_received_at + INTERVAL 90 DAY DELETE;

CREATE TABLE IF NOT EXISTS connector_stats
(
    received_at DateTime64(9, 'UTC'),
    instance_id LowCardinality(String),
    connector_identity LowCardinality(String),
    stat LowCardinality(String),
    value UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(received_at)
ORDER BY (connector_identity, stat, received_at)
TTL received_at + INTERVAL 90 DAY DELETE;

CREATE TABLE IF NOT EXISTS block_engine_response_errors
(
    timestamp DateTime64(9, 'UTC'),
    instance_id LowCardinality(String),
    grpc_method LowCardinality(String),
    grpc_code UInt8,
    detail String,
    peer_ip IPv6
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (instance_id, timestamp, grpc_method, grpc_code)
TTL toDateTime(timestamp) + INTERVAL 7 DAY
SETTINGS ttl_only_drop_parts = 1;

-- denied_identities: connector identities whose order flow the searcher's
-- block engine streams leave out.
CREATE TABLE IF NOT EXISTS registered_searchers
(
    pubkey FixedString(32),
    name String DEFAULT '',
    registered_at DateTime64(3, 'UTC') DEFAULT now64(3),
    is_active Bool DEFAULT true,
    mempool_enabled Bool DEFAULT false,
    denied_identities Array(FixedString(32)) DEFAULT []
)
ENGINE = ReplacingMergeTree(registered_at)
ORDER BY pubkey;

CREATE VIEW IF NOT EXISTS registered_searchers_view AS
SELECT
    base58Encode(pubkey) AS pubkey,
    name,
    registered_at,
    is_active,
    mempool_enabled,
    arrayMap(c -> base58Encode(c), denied_identities) AS denied_identities
FROM registered_searchers FINAL;
