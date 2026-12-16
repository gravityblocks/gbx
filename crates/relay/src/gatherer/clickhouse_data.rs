use std::{fmt::Write as _, net::Ipv6Addr, sync::Arc};

use clickhouse::Row;
use flux::{timing::Nanos, utils::ArrayStr};
use flux_clickhouse::{BufferedTable, ClickHouse};
use flux_network::Network;
use gbx_types::{
    BundleId, ExecutionResult, MiniBlockUuid, NotIncludedReason,
    builder::messages::BuilderId,
    ffi_safety::FfiOption,
    wire::{BatchOrders, NodeOrderRef},
};
use prometheus::IntGauge;
use solana_address::Address;
use tracing::error;

use crate::{
    config::ClickhouseConfig,
    metrics::CLICKHOUSE_PENDING_ROWS,
    order_store::OrderReader,
    telemetry::{
        BlockEngineErrorTelemetry, ConnectorHandshakeTelemetry, ConnectorStatTelemetry,
        ExecutionResultTelemetry, MarketTickTelemetry, MiniBlockOrderTelemetry, MiniBlockTelemetry,
        RoundTelemetry, StreamedTxTelemetry, stored_signature,
    },
};

const BLOCK_ENGINE_RESPONSE_ERRORS_TABLE: &str = "block_engine_response_errors";
const CONNECTOR_HANDSHAKES_TABLE: &str = "connector_handshakes";
const CONNECTOR_STATS_TABLE: &str = "connector_stats";
const EXECUTION_RESULTS_TABLE: &str = "connector_execution_results";
const HEALTH_INFO_TABLE: &str = "health_info";
const MINI_BLOCK_EVENTS_TABLE: &str = "mini_block_events_v2";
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
            streamed_txs: buffered_table(STREAMED_TXS_TABLE),
            transactions: buffered_table(TRANSACTIONS_TABLE),
        }
    }
}

struct PendingRowGauges {
    block_engine_errors: IntGauge,
    connector_handshakes: IntGauge,
    connector_stats: IntGauge,
    execution_results: IntGauge,
    health_info: IntGauge,
    mini_block_events: IntGauge,
    streamed_txs: IntGauge,
    transactions: IntGauge,
}

impl PendingRowGauges {
    fn new(target: &str) -> Self {
        let gauge = |table| CLICKHOUSE_PENDING_ROWS.with_label_values(&[target, table]);
        Self {
            block_engine_errors: gauge(BLOCK_ENGINE_RESPONSE_ERRORS_TABLE),
            connector_handshakes: gauge(CONNECTOR_HANDSHAKES_TABLE),
            connector_stats: gauge(CONNECTOR_STATS_TABLE),
            execution_results: gauge(EXECUTION_RESULTS_TABLE),
            health_info: gauge(HEALTH_INFO_TABLE),
            mini_block_events: gauge(MINI_BLOCK_EVENTS_TABLE),
            streamed_txs: gauge(STREAMED_TXS_TABLE),
            transactions: gauge(TRANSACTIONS_TABLE),
        }
    }

    fn record(&self, pending: &ClickhouseBatch) {
        self.block_engine_errors.set(pending.block_engine_errors.len() as i64);
        self.connector_handshakes.set(pending.connector_handshakes.len() as i64);
        self.connector_stats.set(pending.connector_stats.len() as i64);
        self.execution_results.set(pending.execution_results.len() as i64);
        self.health_info.set(pending.health_info.len() as i64);
        self.mini_block_events.set(pending.mini_block_events.len() as i64);
        self.streamed_txs.set(pending.streamed_txs.len() as i64);
        self.transactions.set(pending.transactions.len() as i64);
    }
}

struct ClickhouseSink {
    target: String,
    pending: ClickhouseBatch,
    gauges: PendingRowGauges,
    client: ClickHouse,
}

impl ClickhouseSink {
    fn new(ch_config: &ClickhouseConfig, network: &mut Network) -> Self {
        let mut ch_url = ch_config.parsed_url().expect("validated clickhouse URL");
        ch_url.set_port(Some(ch_config.native_port)).expect("clickhouse URL has no host");
        let addr = ch_url
            .socket_addrs(|| None)
            .expect("failed to resolve clickhouse host")
            .into_iter()
            .next()
            .expect("clickhouse host has no address");
        let mut client = ClickHouse::new(addr, ch_config.connections)
            .with_credentials(&ch_config.user, ch_config.password.as_deref().unwrap_or_default())
            .with_database(&ch_config.database)
            .with_compression()
            .with_request_timeout(std::time::Duration::from_secs(90));
        for (name, value) in ch_url.query_pairs() {
            client = client.with_setting(&name, &value);
        }
        client.connect(network);
        let target = ch_config.target();
        let gauges = PendingRowGauges::new(&target);
        Self { target, pending: ClickhouseBatch::new(), gauges, client }
    }
}

pub(super) struct ClickhouseData {
    instance_id: Arc<str>,
    orders: OrderReader,
    order_bytes: Vec<u8>,
    sinks: Vec<ClickhouseSink>,
    ch_network: Network,
}

impl ClickhouseData {
    pub(super) fn new(
        instance_id: String,
        ch_configs: &[ClickhouseConfig],
        orders: OrderReader,
    ) -> Self {
        assert!(!ch_configs.is_empty(), "ClickhouseData requires at least one ClickHouse target");
        let mut ch_network = Network::default();
        let sinks = ch_configs
            .iter()
            .map(|ch_config| ClickhouseSink::new(ch_config, &mut ch_network))
            .collect();
        Self {
            instance_id: Arc::from(instance_id),
            orders,
            order_bytes: Vec::new(),
            sinks,
            ch_network,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.sinks.iter().all(|sink| sink.pending.is_empty())
    }

    pub(super) fn unflushed_targets(&self) -> Vec<&str> {
        self.sinks
            .iter()
            .filter(|sink| !sink.pending.is_empty())
            .map(|sink| sink.target.as_str())
            .collect()
    }

    pub(super) fn tick(&mut self) {
        for sink in &mut self.sinks {
            let target = sink.target.as_str();
            sink.pending.flush(&mut sink.client, |table, err| {
                error!(?err, target, table, "failed to encode clickhouse row; dropping row");
            });
        }
        self.ch_network.poll_with(|event| {
            for sink in &mut self.sinks {
                if sink.client.on_event(&event) {
                    break;
                }
            }
        });
        for sink in &mut self.sinks {
            let target = sink.target.as_str();
            sink.client.drive(&mut self.ch_network, |id, result| {
                if let Some(table) = sink.pending.on_result(id, &result) &&
                    let Err(err) = result
                {
                    error!(
                        ?err,
                        target, table, "failed to insert clickhouse rows; retaining for retry"
                    );
                }
            });
        }
    }

    fn push_row<T: Clone>(&mut self, row: T, mut push: impl FnMut(&mut ClickhouseBatch, T)) {
        if let Some((last, rest)) = self.sinks.split_last_mut() {
            for sink in rest {
                push(&mut sink.pending, row.clone());
            }
            push(&mut last.pending, row);
        }
    }

    pub(super) fn new_block_engine_error(&mut self, event: &BlockEngineErrorTelemetry) {
        let row = BlockEngineErrorRow {
            timestamp: event.timestamp.0 as i64,
            instance_id: Arc::clone(&self.instance_id),
            grpc_method: event.method,
            grpc_code: event.grpc_code,
            detail: event.detail,
            peer_ip: Ipv6Addr::from(event.peer_ip),
        };
        self.push_row(row, |batch, row| batch.block_engine_errors.push(row));
        self.record_pending_rows();
    }

    pub(super) fn new_connector_stat(&mut self, event: &ConnectorStatTelemetry) {
        let row = ConnectorStatRow {
            received_at: event.received_at.0 as i64,
            instance_id: Arc::clone(&self.instance_id),
            connector_identity: ClickhouseAddress(event.connector),
            stat: event.name,
            value: event.value,
        };
        self.push_row(row, |batch, row| batch.connector_stats.push(row));
    }

    pub(super) fn new_connector_handshake(&mut self, event: &ConnectorHandshakeTelemetry) {
        let row = ConnectorHandshakeRow {
            timestamp: event.timestamp.0 as i64,
            instance_id: Arc::clone(&self.instance_id),
            connector_identity: ClickhouseAddress(event.connector),
            conn_version: event.conn_version,
            num_threads: event.num_threads,
            filter_ofac: event.filter_ofac,
            blacklisted_accounts: event.blacklisted_accounts,
            jito_tip_weight_bps: event.jito_tip_weight_bps,
        };
        self.push_row(row, |batch, row| batch.connector_handshakes.push(row));
    }

    pub(super) fn new_mini_block_event(&mut self, event: &MiniBlockTelemetry) {
        let row = match *event {
            MiniBlockTelemetry::Received { timestamp, miniblock, outcome } => MiniBlockEventRow {
                slot: miniblock.slot,
                index_in_slot: miniblock.index_in_slot,
                builder_id: miniblock.builder_id,
                protocol_fees: miniblock.reward.protocol_fees,
                jito_tips: miniblock.reward.jito_tips,
                builder_payment: miniblock.reward.builder_payment,
                execution_cost: miniblock.execution_cost.into(),
                order_count: miniblock.order_count,
                reason: outcome.as_str(),
                ..self.mini_block_event(
                    timestamp,
                    miniblock.connector,
                    "submitted",
                    Some(miniblock.uuid),
                )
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
                slot,
                index_in_slot,
                builder_id,
                linked_to: linked_to.into(),
                ..self.mini_block_event(timestamp, connector, "dispatched", Some(uuid))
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
                slot,
                index_in_slot,
                builder_id,
                is_last,
                ..self.mini_block_event(timestamp, connector, "round_chosen", Some(uuid))
            },
        };
        self.push_row(row, |batch, row| batch.mini_block_events.push(row));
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
                slot,
                index_in_slot,
                cost_budget,
                deadline: deadline.0 as i64,
                ..self
                    .mini_block_event(timestamp, connector, "round_opened", None)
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
                slot,
                index_in_slot,
                builder_id,
                cost_budget,
                ..self
                    .mini_block_event(timestamp, connector, "tail_opened", None)
                    .with_market_tick(market_tick.into())
            },
            RoundTelemetry::BlockSealed { timestamp, connector, slot } => MiniBlockEventRow {
                slot,
                ..self.mini_block_event(timestamp, connector, "block_sealed", None)
            },
        };
        self.push_row(row, |batch, row| batch.mini_block_events.push(row));
    }

    fn mini_block_event(
        &self,
        timestamp: Nanos,
        connector: Address,
        event: &'static str,
        uuid: Option<MiniBlockUuid>,
    ) -> MiniBlockEventRow {
        MiniBlockEventRow {
            timestamp: timestamp.0 as i64,
            instance_id: Arc::clone(&self.instance_id),
            connector_identity: ClickhouseAddress(connector),
            slot: 0,
            index_in_slot: 0,
            event,
            builder_id: BuilderId::default(),
            mini_block_uuid: uuid,
            protocol_fees: 0,
            jito_tips: 0,
            builder_payment: 0,
            execution_cost: None,
            cost_budget: 0,
            deadline: 0,
            order_count: 0,
            skipped_rounds: 0,
            is_last: false,
            reason: "",
            market_tick_signature: None,
            market_tick_timestamp_ns: 0,
            market_tick_uuid: None,
            linked_to: None,
        }
    }

    pub(super) fn new_mini_block_order(&mut self, order: &MiniBlockOrderTelemetry) {
        let (order_type, bundle_id) = match order.order_ref {
            NodeOrderRef::Tx { .. } => ("transaction", None),
            NodeOrderRef::Bundle { id } => ("bundle", Some(ClickhouseBundleId(id))),
        };
        let row = TransactionRow {
            ingested_at: order.received_at.0 as i64,
            instance_id: Arc::clone(&self.instance_id),
            connector_identity: ClickhouseAddress(order.connector),
            builder_id: order.builder_id,
            slot: order.slot,
            index_in_slot: order.index_in_slot,
            order_index: order.order_index,
            mini_block_uuid: order.mini_block_uuid,
            order_type,
            bundle_id,
            bundle_tx_index: bundle_id.map(|_| order.tx_index),
            signature: ClickhouseSignature(order.signature),
        };
        self.push_row(row, |batch, row| batch.transactions.push(row));
    }

    pub(super) fn new_streamed_tx(&mut self, tx: &StreamedTxTelemetry) {
        let bundle_id = Option::<BundleId>::from(tx.bundle_id).map(ClickhouseBundleId);
        let row = StreamedTxRow {
            relay_sent_at: tx.relay_sent_at.0 as i64,
            conn_received_at: tx.conn_received_at.0 as i64,
            conn_sent_at: tx.conn_sent_at.0 as i64,
            src_addr: (tx.src_addr != [0; 16]).then(|| Ipv6Addr::from(tx.src_addr)),
            instance_id: Arc::clone(&self.instance_id),
            connector_identity: ClickhouseAddress(tx.connector),
            source_uri: tx.source_uri,
            order_type: if bundle_id.is_some() { "bundle" } else { "transaction" },
            bundle_id,
            bundle_tx_index: bundle_id.map(|_| tx.tx_index),
            signature: ClickhouseSignature(tx.signature),
        };
        self.push_row(row, |batch, row| batch.streamed_txs.push(row));
    }

    /// One row per transaction result.
    pub(super) fn new_execution_result(&mut self, event: &ExecutionResultTelemetry) {
        let res = &event.result;
        let connector_identity = ClickhouseAddress(event.connector);
        let bundle_id = match res.orders {
            BatchOrders::Transactions { .. } => None,
            BatchOrders::Bundle { id } => Some(ClickhouseBundleId(id)),
        };
        let order_type = if bundle_id.is_some() { "bundle" } else { "transaction" };
        for (index, result) in res.results.iter().enumerate() {
            let signature = self.result_signature(event, index).map(ClickhouseSignature);
            let (execution_slot, cost_units, not_included_reason) = match *result {
                ExecutionResult::Included { execution_slot, cost_units } => {
                    (execution_slot, cost_units, ClickhouseNotIncludedReason(None))
                }
                ExecutionResult::NotIncluded(reason) => {
                    (0, 0, ClickhouseNotIncludedReason(Some(reason)))
                }
            };
            let row = ExecutionResultRow {
                relay_received_at: event.received_at.0 as i64,
                conn_graph_received_at: res.batch_received_at.0 as i64,
                conn_forwarded_at: res.forwarded_at.0 as i64,
                conn_result_received_at: res.res_received_at.0 as i64,
                instance_id: Arc::clone(&self.instance_id),
                connector_identity,
                slot: res.slot,
                mini_block_uuid: res.mini_block_uuid,
                worker: res.worker,
                order_type,
                bundle_id,
                bundle_tx_index: bundle_id.map(|_| index as u8),
                signature,
                execution_slot,
                cost_units,
                not_included_reason,
            };
            self.push_row(row, |batch, row| batch.execution_results.push(row));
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

    pub(super) fn new_health_info(&mut self, started_at: Nanos, config_json: Arc<str>) {
        let metadata = gbx_common::build_metadata!();
        let row = HealthInfoRow {
            inserted_at: Nanos::now().0 as i64,
            instance_id: Arc::clone(&self.instance_id),
            started_at: started_at.0 as i64,
            version: metadata.version,
            commit: metadata.commit,
            branch: metadata.branch,
            built_at: metadata.built_at,
            config_json,
        };
        self.push_row(row, |batch, row| batch.health_info.push(row));
        self.record_pending_rows();
    }

    fn record_pending_rows(&self) {
        for sink in &self.sinks {
            sink.gauges.record(&sink.pending);
        }
    }
}

#[derive(Clone, Copy)]
struct ClickhouseAddress(Address);

impl serde::Serialize for ClickhouseAddress {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut buf = ArrayStr::<48>::new();
        let _ = write!(buf, "{}", self.0);
        serializer.serialize_str(buf.as_str())
    }
}

#[derive(Clone, Copy)]
struct ClickhouseBundleId(BundleId);

impl serde::Serialize for ClickhouseBundleId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut buf = const_hex::Buffer::<32>::new();
        serializer.serialize_str(buf.format(&self.0.0))
    }
}

#[derive(Clone, Copy)]
struct ClickhouseNotIncludedReason(Option<NotIncludedReason>);

impl serde::Serialize for ClickhouseNotIncludedReason {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some(reason) = self.0 else {
            return serializer.serialize_str("");
        };
        let mut buf = ArrayStr::<64>::new();
        let _ = write!(buf, "{reason:?}");
        serializer.serialize_str(buf.as_str())
    }
}

#[derive(Clone, clickhouse::Row, serde::Serialize)]
struct BlockEngineErrorRow {
    timestamp: i64,
    instance_id: Arc<str>,
    grpc_method: ArrayStr<128>,
    grpc_code: u8,
    detail: ArrayStr<256>,
    peer_ip: Ipv6Addr,
}

#[derive(Clone, clickhouse::Row, serde::Serialize)]
struct HealthInfoRow {
    inserted_at: i64,
    instance_id: Arc<str>,
    started_at: i64,
    version: &'static str,
    commit: &'static str,
    branch: &'static str,
    built_at: &'static str,
    config_json: Arc<str>,
}

#[derive(Clone, clickhouse::Row, serde::Serialize)]
struct ConnectorStatRow {
    received_at: i64,
    instance_id: Arc<str>,
    connector_identity: ClickhouseAddress,
    stat: ArrayStr<32>,
    value: u64,
}

#[derive(Clone, clickhouse::Row, serde::Serialize)]
struct ConnectorHandshakeRow {
    timestamp: i64,
    instance_id: Arc<str>,
    connector_identity: ClickhouseAddress,
    conn_version: ArrayStr<64>,
    num_threads: u8,
    filter_ofac: bool,
    blacklisted_accounts: u32,
    jito_tip_weight_bps: u16,
}

#[derive(Clone, clickhouse::Row, serde::Serialize)]
struct MiniBlockEventRow {
    timestamp: i64,
    instance_id: Arc<str>,
    connector_identity: ClickhouseAddress,
    slot: u64,
    index_in_slot: u32,
    event: &'static str,
    builder_id: BuilderId,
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
    reason: &'static str,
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

#[derive(Clone, clickhouse::Row, serde::Serialize)]
struct TransactionRow {
    ingested_at: i64,
    instance_id: Arc<str>,
    connector_identity: ClickhouseAddress,
    builder_id: BuilderId,
    slot: u64,
    index_in_slot: u32,
    order_index: u32,
    mini_block_uuid: MiniBlockUuid,
    order_type: &'static str,
    bundle_id: Option<ClickhouseBundleId>,
    bundle_tx_index: Option<u8>,
    signature: ClickhouseSignature,
}

#[derive(Clone, clickhouse::Row, serde::Serialize)]
struct StreamedTxRow {
    relay_sent_at: i64,
    conn_received_at: i64,
    conn_sent_at: i64,
    src_addr: Option<Ipv6Addr>,
    instance_id: Arc<str>,
    connector_identity: ClickhouseAddress,
    source_uri: ArrayStr<64>,
    order_type: &'static str,
    bundle_id: Option<ClickhouseBundleId>,
    bundle_tx_index: Option<u8>,
    signature: ClickhouseSignature,
}

#[derive(Clone, clickhouse::Row, serde::Serialize)]
struct ExecutionResultRow {
    relay_received_at: i64,
    conn_graph_received_at: i64,
    conn_forwarded_at: i64,
    conn_result_received_at: i64,
    instance_id: Arc<str>,
    connector_identity: ClickhouseAddress,
    slot: u64,
    mini_block_uuid: MiniBlockUuid,
    worker: u8,
    order_type: &'static str,
    bundle_id: Option<ClickhouseBundleId>,
    bundle_tx_index: Option<u8>,
    signature: Option<ClickhouseSignature>,
    execution_slot: u64,
    cost_units: u64,
    not_included_reason: ClickhouseNotIncludedReason,
}
