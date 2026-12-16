use std::net::Ipv6Addr;

use clickhouse::Row;
use flux::timing::Nanos;
use flux_clickhouse::{BufferedTable, ClickHouse};
use flux_network::Network;
use gbx_types::{
    BundleId, ExecutionResult, LeaderState, MiniBlockUuid,
    ffi_safety::FfiOption,
    wire::{BatchOrders, NodeOrderRef},
};
use rustc_hash::FxHashMap;
use solana_address::Address;
use tracing::error;

use crate::{
    config::ClickhouseConfig,
    metrics::CLICKHOUSE_PENDING_ROWS,
    order_store::OrderReader,
    telemetry::{
        BlockEngineErrorTelemetry, ConnectorHandshakeTelemetry, ConnectorStatTelemetry,
        ExecutionResultTelemetry, MarketTickTelemetry, MiniBlockOrderTelemetry, MiniBlockTelemetry,
        RoundTelemetry, SlotInfoTelemetry, StreamedTxTelemetry, stored_signature,
    },
};

const BLOCK_ENGINE_RESPONSE_ERRORS_TABLE: &str = "block_engine_response_errors";
const CONNECTOR_HANDSHAKES_TABLE: &str = "connector_handshakes";
const CONNECTOR_STATS_TABLE: &str = "connector_stats";
const EXECUTION_RESULTS_TABLE: &str = "connector_execution_results";
const HEALTH_INFO_TABLE: &str = "health_info";
const MINI_BLOCK_EVENTS_TABLE: &str = "mini_block_events_v2";
const SLOT_INFO_TABLE: &str = "slot_info";
const STREAMED_TXS_TABLE: &str = "connector_ingested_orders";
const TRANSACTIONS_TABLE: &str = "mini_block_transactions_v2";
pub(super) const HEALTH_INFO_INTERVAL: Nanos = Nanos::from_secs(2);

fn buffered_table<T: Row + serde::Serialize>(table_name: &str) -> BufferedTable<T> {
    BufferedTable::new(format!(
        "INSERT INTO {table_name} (`{}`) VALUES",
        T::COLUMN_NAMES.join("`, `")
    ))
}

flux_clickhouse::buffered_batch! {
    struct ClickhouseBatch {
        block_engine_errors: BlockEngineErrorRow,
        connector_handshakes: ConnectorHandshakeRow,
        connector_stats: ConnectorStatRow,
        execution_results: ExecutionResultRow,
        health_info: HealthInfoRow,
        mini_block_events: MiniBlockEventRow,
        slot_info: SlotInfoRow,
        streamed_txs: StreamedTxRow,
        transactions: TransactionRow,
    }
}

impl ClickhouseBatch {
    fn new() -> Self {
        Self {
            block_engine_errors: buffered_table(BLOCK_ENGINE_RESPONSE_ERRORS_TABLE),
            connector_handshakes: buffered_table(CONNECTOR_HANDSHAKES_TABLE),
            connector_stats: buffered_table(CONNECTOR_STATS_TABLE),
            execution_results: buffered_table(EXECUTION_RESULTS_TABLE),
            health_info: buffered_table(HEALTH_INFO_TABLE),
            mini_block_events: buffered_table(MINI_BLOCK_EVENTS_TABLE),
            slot_info: buffered_table(SLOT_INFO_TABLE),
            streamed_txs: buffered_table(STREAMED_TXS_TABLE),
            transactions: buffered_table(TRANSACTIONS_TABLE),
        }
    }
}

pub(super) struct ClickhouseData {
    instance_id: String,
    orders: OrderReader,
    order_bytes: Vec<u8>,
    pending: ClickhouseBatch,
    connector_slots: FxHashMap<Address, ConnectorSlot>,
    ch_client: ClickHouse,
    ch_network: Network,
}

/// A connector's leader state, and its current slot's row, written once the
/// next slot dates its end.
#[derive(Default)]
struct ConnectorSlot {
    leader_state: LeaderState,
    current: Option<SlotInfoRow>,
}

impl ClickhouseData {
    pub(super) fn new(
        instance_id: String,
        ch_config: &ClickhouseConfig,
        orders: OrderReader,
    ) -> Self {
        let mut ch_url = reqwest::Url::parse(&ch_config.url).expect("invalid clickhouse URL");
        assert!(
            ch_url.scheme() == "http",
            "clickhouse native transport requires an unencrypted endpoint"
        );
        ch_url.set_port(Some(ch_config.native_port)).expect("clickhouse URL has no host");
        let addr = ch_url
            .socket_addrs(|| None)
            .expect("failed to resolve clickhouse host")
            .into_iter()
            .next()
            .expect("clickhouse host has no address");
        let mut ch_client = ClickHouse::new(addr, ch_config.connections)
            .with_credentials(&ch_config.user, ch_config.password.as_deref().unwrap_or_default())
            .with_database(&ch_config.database)
            .with_compression()
            .with_request_timeout(std::time::Duration::from_secs(90));
        for (name, value) in ch_url.query_pairs() {
            ch_client = ch_client.with_setting(&name, &value);
        }
        let mut ch_network = Network::default();
        ch_client.connect(&mut ch_network);
        Self {
            instance_id,
            orders,
            order_bytes: Vec::new(),
            pending: ClickhouseBatch::new(),
            connector_slots: FxHashMap::default(),
            ch_client,
            ch_network,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub(super) fn tick(&mut self) {
        self.pending.flush(&mut self.ch_client, |table, err| {
            error!(?err, table, "failed to encode clickhouse row; dropping row");
        });
        self.ch_network.poll_with(|event| {
            self.ch_client.on_event(&event);
        });
        self.ch_client.drive(&mut self.ch_network, |id, result| {
            if let Some(table) = self.pending.on_result(id, &result) &&
                let Err(err) = result
            {
                error!(?err, table, "failed to insert clickhouse rows; retaining for retry");
            }
        });
    }

    pub(super) fn new_block_engine_error(&mut self, event: &BlockEngineErrorTelemetry) {
        self.pending.block_engine_errors.push(BlockEngineErrorRow {
            timestamp: event.timestamp.0 as i64,
            instance_id: self.instance_id.clone(),
            grpc_method: event.method.as_str().to_owned(),
            grpc_code: event.grpc_code,
            detail: event.detail.as_str().to_owned(),
            peer_ip: Ipv6Addr::from(event.peer_ip),
        });
        self.record_pending_rows();
    }

    pub(super) fn new_connector_stat(&mut self, event: &ConnectorStatTelemetry) {
        self.pending.connector_stats.push(ConnectorStatRow {
            received_at: event.received_at.0 as i64,
            instance_id: self.instance_id.clone(),
            connector_identity: event.connector.to_string(),
            stat: event.name.as_str().to_owned(),
            value: event.value,
        });
    }

    /// One row per connector per slot. A repeated slot keeps its first row.
    pub(super) fn new_slot_info(&mut self, event: &SlotInfoTelemetry) {
        let msg = event.message;
        let connector = self.connector_slots.entry(event.connector).or_default();
        if connector.current.as_ref().is_some_and(|row| row.slot == msg.slot_num) {
            return;
        }
        connector.leader_state.update(msg.slot_num, msg.next_leadership.into());
        let start_at = msg.slot_start.0 as i64;
        if let Some(mut prev) = connector.current.take() {
            if msg.slot_num == prev.slot + 1 {
                prev.slot_duration_ms =
                    u32::try_from(start_at.saturating_sub(prev.start_at) / 1_000_000).ok();
            }
            self.pending.slot_info.push(prev);
        }
        connector.current = Some(SlotInfoRow {
            start_at,
            received_at: event.received_at.0 as i64,
            instance_id: self.instance_id.clone(),
            connector_identity: event.connector.to_string(),
            slot: msg.slot_num,
            state: connector.leader_state.into(),
            slot_duration_ms: None,
            slot_expected_duration_ms: msg.slot_expected_length.as_millis_u64() as u32,
        });
    }

    /// Writes each connector's current slot row, which no later slot dated.
    pub(super) fn flush_slot_info(&mut self) {
        for connector in self.connector_slots.values_mut() {
            if let Some(row) = connector.current.take() {
                self.pending.slot_info.push(row);
            }
        }
    }

    pub(super) fn new_connector_handshake(&mut self, event: &ConnectorHandshakeTelemetry) {
        self.pending.connector_handshakes.push(ConnectorHandshakeRow {
            timestamp: event.timestamp.0 as i64,
            instance_id: self.instance_id.clone(),
            connector_identity: event.connector.to_string(),
            conn_version: event.conn_version.as_str().to_owned(),
            num_threads: event.num_threads,
            filter_ofac: event.filter_ofac,
            blacklisted_accounts: event.blacklisted_accounts,
            jito_tip_weight_bps: event.jito_tip_weight_bps,
        });
    }

    pub(super) fn new_mini_block_event(&mut self, event: &MiniBlockTelemetry) {
        let row = match *event {
            MiniBlockTelemetry::Received { timestamp, miniblock, outcome } => MiniBlockEventRow {
                connector_identity: miniblock.connector.to_string(),
                slot: miniblock.slot,
                index_in_slot: miniblock.index_in_slot,
                builder_id: miniblock.builder_id.to_string(),
                protocol_fees: miniblock.reward.protocol_fees,
                jito_tips: miniblock.reward.jito_tips,
                builder_payment: miniblock.reward.builder_payment,
                execution_cost: miniblock.execution_cost.into(),
                order_count: miniblock.order_count,
                reason: outcome.as_str().to_owned(),
                ..self.mini_block_event(timestamp, "submitted", Some(miniblock.uuid))
            },
            MiniBlockTelemetry::Dispatched {
                timestamp,
                connector,
                slot,
                index_in_slot,
                builder_id,
                uuid,
                linked_to,
            } => MiniBlockEventRow {
                connector_identity: connector.to_string(),
                slot,
                index_in_slot,
                builder_id: builder_id.to_string(),
                linked_to: linked_to.into(),
                ..self.mini_block_event(timestamp, "dispatched", Some(uuid))
            },
            MiniBlockTelemetry::Chosen {
                timestamp,
                connector,
                slot,
                index_in_slot,
                builder_id,
                uuid,
                is_last,
            } => MiniBlockEventRow {
                connector_identity: connector.to_string(),
                slot,
                index_in_slot,
                builder_id: builder_id.to_string(),
                is_last,
                ..self.mini_block_event(timestamp, "round_chosen", Some(uuid))
            },
        };
        self.pending.mini_block_events.push(row);
    }

    pub(super) fn new_round_event(&mut self, event: &RoundTelemetry) {
        let row = match *event {
            RoundTelemetry::Opened {
                timestamp,
                connector,
                slot,
                index_in_slot,
                cost_budget,
                deadline,
                market_tick,
            } => MiniBlockEventRow {
                connector_identity: connector.to_string(),
                slot,
                index_in_slot,
                cost_budget,
                deadline: deadline.0 as i64,
                ..self
                    .mini_block_event(timestamp, "round_opened", None)
                    .with_market_tick(market_tick.into())
            },
            RoundTelemetry::TailOpened {
                timestamp,
                connector,
                slot,
                index_in_slot,
                builder_id,
                cost_budget,
                market_tick,
            } => MiniBlockEventRow {
                connector_identity: connector.to_string(),
                slot,
                index_in_slot,
                builder_id: builder_id.to_string(),
                cost_budget,
                ..self
                    .mini_block_event(timestamp, "tail_opened", None)
                    .with_market_tick(market_tick.into())
            },
            RoundTelemetry::BlockSealed { timestamp, connector, slot } => MiniBlockEventRow {
                connector_identity: connector.to_string(),
                slot,
                ..self.mini_block_event(timestamp, "block_sealed", None)
            },
        };
        self.pending.mini_block_events.push(row);
    }

    fn mini_block_event(
        &self,
        timestamp: Nanos,
        event: &str,
        uuid: Option<MiniBlockUuid>,
    ) -> MiniBlockEventRow {
        MiniBlockEventRow {
            timestamp: timestamp.0 as i64,
            instance_id: self.instance_id.clone(),
            event: event.to_owned(),
            mini_block_uuid: uuid,
            ..MiniBlockEventRow::default()
        }
    }

    pub(super) fn new_mini_block_order(&mut self, order: &MiniBlockOrderTelemetry) {
        let (kind, bundle_id) = match order.order_ref {
            NodeOrderRef::Tx { .. } => ("transaction", None),
            NodeOrderRef::Bundle { id } => ("bundle", Some(id)),
        };
        self.pending.transactions.push(TransactionRow {
            ingested_at: order.received_at.0 as i64,
            instance_id: self.instance_id.clone(),
            connector_identity: order.connector.to_string(),
            builder_id: order.builder_id.to_string(),
            slot: order.slot,
            index_in_slot: order.index_in_slot,
            order_index: order.order_index,
            mini_block_uuid: order.mini_block_uuid,
            order_type: kind.to_owned(),
            bundle_id: bundle_id.map(|id| id.to_string()),
            bundle_tx_index: bundle_id.map(|_| order.tx_index),
            signature: ClickhouseSignature(order.signature),
        });
    }

    pub(super) fn new_streamed_tx(&mut self, tx: &StreamedTxTelemetry) {
        let bundle_id: Option<BundleId> = tx.bundle_id.into();
        self.pending.streamed_txs.push(StreamedTxRow {
            relay_sent_at: tx.relay_sent_at.0 as i64,
            conn_received_at: tx.conn_received_at.0 as i64,
            conn_sent_at: tx.conn_sent_at.0 as i64,
            src_addr: (tx.src_addr != [0; 16]).then(|| Ipv6Addr::from(tx.src_addr)),
            instance_id: self.instance_id.clone(),
            connector_identity: tx.connector.to_string(),
            source_uri: tx.source_uri.as_str().to_owned(),
            order_type: if bundle_id.is_some() { "bundle" } else { "transaction" }.to_owned(),
            bundle_id: bundle_id.map(|id| id.to_string()),
            bundle_tx_index: bundle_id.map(|_| tx.tx_index),
            signature: ClickhouseSignature(tx.signature),
        });
    }

    /// One row per transaction result.
    pub(super) fn new_execution_result(&mut self, event: &ExecutionResultTelemetry) {
        let res = &event.result;
        let connector_identity = event.connector.to_string();
        let bundle_id = match res.orders {
            BatchOrders::Transactions { .. } => None,
            BatchOrders::Bundle { id } => Some(id.to_string()),
        };
        for (index, result) in res.results.iter().enumerate() {
            let signature = self.result_signature(event, index).map(ClickhouseSignature);
            let (execution_slot, cost_units, not_included_reason) = match *result {
                ExecutionResult::Included { execution_slot, cost_units } => {
                    (execution_slot, cost_units, String::new())
                }
                ExecutionResult::NotIncluded(reason) => (0, 0, format!("{reason:?}")),
            };
            self.pending.execution_results.push(ExecutionResultRow {
                relay_received_at: event.received_at.0 as i64,
                conn_graph_received_at: res.batch_received_at.0 as i64,
                conn_forwarded_at: res.forwarded_at.0 as i64,
                conn_result_received_at: res.res_received_at.0 as i64,
                instance_id: self.instance_id.clone(),
                connector_identity: connector_identity.clone(),
                slot: res.slot,
                mini_block_uuid: res.mini_block_uuid,
                worker: res.worker,
                order_type: if bundle_id.is_some() { "bundle" } else { "transaction" }.to_owned(),
                bundle_id: bundle_id.clone(),
                bundle_tx_index: bundle_id.as_ref().map(|_| index as u8),
                signature,
                execution_slot,
                cost_units,
                not_included_reason,
            });
        }
    }

    /// The `index`th result's transaction signature. `None` if the order is
    /// no longer stored.
    fn result_signature(
        &mut self,
        event: &ExecutionResultTelemetry,
        index: usize,
    ) -> Option<[u8; 64]> {
        let (order, tx_index) = match event.result.orders {
            BatchOrders::Transactions { .. } => (event.orders.get(index)?, 0),
            BatchOrders::Bundle { .. } => (event.orders.first()?, index),
        };
        let FfiOption::Some(handle) = order else { return None };
        stored_signature(&self.orders, handle, tx_index, &mut self.order_bytes)
    }

    pub(super) fn new_health_info(&mut self, started_at: Nanos, config_json: String) {
        let metadata = gbx_common::build_metadata!();
        self.pending.health_info.push(HealthInfoRow {
            inserted_at: Nanos::now().0 as i64,
            instance_id: self.instance_id.clone(),
            started_at: started_at.0 as i64,
            version: metadata.version.to_owned(),
            commit: metadata.commit.to_owned(),
            branch: metadata.branch.to_owned(),
            built_at: metadata.built_at.to_owned(),
            config_json,
        });
        self.record_pending_rows();
    }

    fn record_pending_rows(&self) {
        for (table, len) in [
            (BLOCK_ENGINE_RESPONSE_ERRORS_TABLE, self.pending.block_engine_errors.len()),
            (CONNECTOR_HANDSHAKES_TABLE, self.pending.connector_handshakes.len()),
            (EXECUTION_RESULTS_TABLE, self.pending.execution_results.len()),
            (HEALTH_INFO_TABLE, self.pending.health_info.len()),
            (MINI_BLOCK_EVENTS_TABLE, self.pending.mini_block_events.len()),
            (SLOT_INFO_TABLE, self.pending.slot_info.len()),
            (STREAMED_TXS_TABLE, self.pending.streamed_txs.len()),
            (TRANSACTIONS_TABLE, self.pending.transactions.len()),
        ] {
            CLICKHOUSE_PENDING_ROWS.with_label_values(&[table]).set(len as i64);
        }
    }
}

#[derive(clickhouse::Row, serde::Serialize)]
struct BlockEngineErrorRow {
    timestamp: i64,
    instance_id: String,
    grpc_method: String,
    grpc_code: u8,
    detail: String,
    peer_ip: Ipv6Addr,
}

#[derive(clickhouse::Row, serde::Serialize)]
struct HealthInfoRow {
    inserted_at: i64,
    instance_id: String,
    started_at: i64,
    version: String,
    commit: String,
    branch: String,
    built_at: String,
    config_json: String,
}

#[derive(clickhouse::Row, serde::Serialize)]
struct ConnectorStatRow {
    received_at: i64,
    instance_id: String,
    connector_identity: String,
    stat: String,
    value: u64,
}

#[derive(clickhouse::Row, serde::Serialize)]
struct SlotInfoRow {
    start_at: i64,
    received_at: i64,
    instance_id: String,
    connector_identity: String,
    slot: u64,
    state: u8,
    slot_duration_ms: Option<u32>,
    slot_expected_duration_ms: u32,
}

#[derive(clickhouse::Row, serde::Serialize)]
struct ConnectorHandshakeRow {
    timestamp: i64,
    instance_id: String,
    connector_identity: String,
    conn_version: String,
    num_threads: u8,
    filter_ofac: bool,
    blacklisted_accounts: u32,
    jito_tip_weight_bps: u16,
}

#[derive(Default, clickhouse::Row, serde::Serialize)]
struct MiniBlockEventRow {
    timestamp: i64,
    instance_id: String,
    connector_identity: String,
    slot: u64,
    index_in_slot: u32,
    event: String,
    builder_id: String,
    mini_block_uuid: Option<MiniBlockUuid>,
    protocol_fees: u64,
    jito_tips: u64,
    builder_payment: u64,
    execution_cost: Option<u64>,
    cost_budget: u64,
    deadline: i64,
    order_count: u32,
    skipped_rounds: u32,
    is_last: bool,
    reason: String,
    market_tick_signature: Option<ClickhouseSignature>,
    market_tick_timestamp_ns: i64,
    market_tick_uuid: Option<MiniBlockUuid>,
    linked_to: Option<MiniBlockUuid>,
}

impl MiniBlockEventRow {
    /// The row with the market tick its round opened with.
    fn with_market_tick(mut self, market_tick: Option<MarketTickTelemetry>) -> Self {
        if let Some(market_tick) = market_tick {
            self.market_tick_signature = Some(ClickhouseSignature(market_tick.signature));
            self.market_tick_timestamp_ns = market_tick.timestamp_ns;
            self.market_tick_uuid = Some(market_tick.uuid);
        }
        self
    }
}

#[derive(Clone, Copy, Hash, PartialEq, Eq, serde::Serialize)]
struct ClickhouseSignature(#[serde(with = "serde_big_array::BigArray")] [u8; 64]);

#[derive(clickhouse::Row, serde::Serialize)]
struct TransactionRow {
    ingested_at: i64,
    instance_id: String,
    connector_identity: String,
    builder_id: String,
    slot: u64,
    index_in_slot: u32,
    order_index: u32,
    mini_block_uuid: MiniBlockUuid,
    order_type: String,
    bundle_id: Option<String>,
    bundle_tx_index: Option<u8>,
    signature: ClickhouseSignature,
}

#[derive(clickhouse::Row, serde::Serialize)]
struct StreamedTxRow {
    relay_sent_at: i64,
    conn_received_at: i64,
    conn_sent_at: i64,
    src_addr: Option<Ipv6Addr>,
    instance_id: String,
    connector_identity: String,
    source_uri: String,
    order_type: String,
    bundle_id: Option<String>,
    bundle_tx_index: Option<u8>,
    signature: ClickhouseSignature,
}

#[derive(clickhouse::Row, serde::Serialize)]
struct ExecutionResultRow {
    relay_received_at: i64,
    conn_graph_received_at: i64,
    conn_forwarded_at: i64,
    conn_result_received_at: i64,
    instance_id: String,
    connector_identity: String,
    slot: u64,
    mini_block_uuid: MiniBlockUuid,
    worker: u8,
    order_type: String,
    bundle_id: Option<String>,
    bundle_tx_index: Option<u8>,
    signature: Option<ClickhouseSignature>,
    execution_slot: u64,
    cost_units: u64,
    not_included_reason: String,
}
