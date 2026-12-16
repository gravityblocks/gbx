use flux::{
    spine::SpineProducers,
    timing::Nanos,
    type_hash_derive::TypeHash,
    utils::{ArrayStr, ArrayVec},
};
use gbx_types::{
    BundleId, MiniBlockUuid,
    builder::{
        messages::{BuilderId, MiniBlockReward, OfferError},
        wire_view::GraphView,
    },
    consts::MAX_TXS_PER_MESSAGE,
    ffi_safety::FfiOption,
    wire::{BatchExecutionResult, BatchOrders, NodeOrderRef},
};
use solana_address::Address;

use crate::{
    block_engine::{MempoolOrder, transaction_signature_range},
    order_store::{OrderHandle, OrderReader, OrderStore},
    spine::RelaySpineProducers,
};

#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct BlockEngineErrorTelemetry {
    pub(crate) timestamp: Nanos,
    pub(crate) method: ArrayStr<128>,
    pub(crate) grpc_code: u8,
    pub(crate) detail: ArrayStr<256>,
    /// The transport peer; IPv4 addresses are stored as v6-mapped.
    pub(crate) peer_ip: [u8; 16],
}

#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) enum MiniBlockTelemetry {
    /// One per submission.
    Received { timestamp: Nanos, miniblock: MiniBlockInfo, outcome: OfferOutcome },
    Dispatched {
        timestamp: Nanos,
        #[type_hash(literal = "Address")]
        connector: Address,
        slot: u64,
        index_in_slot: u32,
        builder_id: BuilderId,
        uuid: MiniBlockUuid,
        /// The first graph of the connector's chain, if sent as a
        /// `MiniBlockGraphIncrement` linked to it.
        linked_to: FfiOption<MiniBlockUuid>,
    },
    Chosen {
        timestamp: Nanos,
        #[type_hash(literal = "Address")]
        connector: Address,
        slot: u64,
        index_in_slot: u32,
        builder_id: BuilderId,
        uuid: MiniBlockUuid,
        is_last: bool,
    },
}

/// What became of a submitted mini block.
#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) enum OfferOutcome {
    Best,
    NotBest,
    Tail,
    Rejected(OfferError),
}

impl OfferOutcome {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Best => "best",
            Self::NotBest => "not_best",
            Self::Tail => "tail",
            Self::Rejected(err) => err.as_str(),
        }
    }
}

#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct MiniBlockInfo {
    #[type_hash(literal = "Address")]
    pub(crate) connector: Address,
    pub(crate) slot: u64,
    pub(crate) index_in_slot: u32,
    pub(crate) builder_id: BuilderId,
    pub(crate) uuid: MiniBlockUuid,
    pub(crate) reward: MiniBlockReward,
    pub(crate) execution_cost: FfiOption<u64>,
    pub(crate) order_count: u32,
}

#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) enum RoundTelemetry {
    Opened {
        timestamp: Nanos,
        #[type_hash(literal = "Address")]
        connector: Address,
        slot: u64,
        index_in_slot: u32,
        cost_budget: u64,
        /// Scheduled timer close time in wall-clock nanos; zero when closing on
        /// slot progress.
        deadline: Nanos,
        market_tick: FfiOption<MarketTickTelemetry>,
    },
    TailOpened {
        timestamp: Nanos,
        #[type_hash(literal = "Address")]
        connector: Address,
        slot: u64,
        index_in_slot: u32,
        builder_id: BuilderId,
        cost_budget: u64,
        market_tick: FfiOption<MarketTickTelemetry>,
    },
    BlockSealed {
        timestamp: Nanos,
        #[type_hash(literal = "Address")]
        connector: Address,
        slot: u64,
    },
}

/// The market tick sent ahead of a round's block, as signed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, TypeHash)]
#[repr(C)]
pub(crate) struct MarketTickTelemetry {
    pub(crate) signature: [u8; 64],
    pub(crate) timestamp_ns: i64,
    /// The tick graph's uuid, which its execution result names.
    pub(crate) uuid: MiniBlockUuid,
}

/// One transaction of an order in a submitted mini block.
#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct MiniBlockOrderTelemetry {
    pub(crate) received_at: Nanos,
    #[type_hash(literal = "Address")]
    pub(crate) connector: Address,
    pub(crate) builder_id: BuilderId,
    pub(crate) mini_block_uuid: MiniBlockUuid,
    pub(crate) slot: u64,
    pub(crate) index_in_slot: u32,
    pub(crate) order_index: u32,
    pub(crate) order_ref: NodeOrderRef,
    /// Within a bundle; 0 for a loose transaction.
    pub(crate) tx_index: u8,
    pub(crate) signature: [u8; 64],
}

/// One transaction of an order streamed to block engine subscribers.
#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct StreamedTxTelemetry {
    /// Relay's clock: order streamed to block engine subscribers.
    pub(crate) relay_sent_at: Nanos,
    /// Connector's clock: order received.
    pub(crate) conn_received_at: Nanos,
    /// Connector's clock: order put on the wire; zero if unknown.
    pub(crate) conn_sent_at: Nanos,
    /// Sender address at the connector; zero if unknown.
    pub(crate) src_addr: [u8; 16],
    #[type_hash(literal = "Address")]
    pub(crate) connector: Address,
    pub(crate) source_uri: ArrayStr<64>,
    pub(crate) bundle_id: FfiOption<BundleId>,
    /// Within a bundle; 0 for a loose transaction.
    pub(crate) tx_index: u8,
    pub(crate) signature: [u8; 64],
}

/// A connector's execution result for one mini-block node, as forwarded to
/// builders. The result carries the connector's clocks.
#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct ExecutionResultTelemetry {
    /// Relay's clock: result received from the connector.
    pub(crate) received_at: Nanos,
    #[type_hash(literal = "Address")]
    pub(crate) connector: Address,
    pub(crate) result: BatchExecutionResult,
    /// Where `result.orders` are stored: one per transaction, or the bundle's.
    /// `None` if no longer stored.
    pub(crate) orders: ArrayVec<FfiOption<OrderHandle>, MAX_TXS_PER_MESSAGE>,
}

#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct ConnectorStatTelemetry {
    pub(crate) received_at: Nanos,
    #[type_hash(literal = "Address")]
    pub(crate) connector: Address,
    pub(crate) name: ArrayStr<32>,
    pub(crate) value: u64,
}

/// A slot the sequencer's slot view moved to.
#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct SlotInfoTelemetry {
    /// When the slot started, by the relay's clock.
    pub(crate) started_at: Nanos,
    /// When the progress that moved the view arrived.
    pub(crate) received_at: Nanos,
    pub(crate) slot: u64,
    #[type_hash(literal = "Address")]
    pub(crate) leader: Address,
    /// The leader's connector is active on this relay.
    pub(crate) gbx: bool,
    pub(crate) expected_duration: Nanos,
}

/// An accepted connector session handshake, with the effective Jito tip
/// weight after any config override.
#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct ConnectorHandshakeTelemetry {
    pub(crate) timestamp: Nanos,
    #[type_hash(literal = "Address")]
    pub(crate) connector: Address,
    pub(crate) conn_version: ArrayStr<64>,
    pub(crate) num_threads: u8,
    pub(crate) filter_ofac: bool,
    pub(crate) blacklisted_accounts: u32,
    pub(crate) jito_tip_weight_bps: u16,
}

/// Records every transaction of an accepted offer's orders, read from `store`.
pub(crate) fn record_mini_block_orders(
    received_at: Nanos,
    connector: Address,
    builder_id: BuilderId,
    graph: &GraphView<'_>,
    store: &OrderStore,
    p: &RelaySpineProducers,
) {
    for (order_index, node) in graph.nodes().enumerate() {
        let Some(txs) = store.entry(node.order_ref).and_then(|entry| store.transactions(entry))
        else {
            continue;
        };
        for (tx_index, tx) in txs.enumerate() {
            let Some(signature) = first_signature(tx) else { continue };
            p.produce(MiniBlockOrderTelemetry {
                received_at,
                connector,
                builder_id,
                mini_block_uuid: graph.uuid,
                slot: graph.slot,
                index_in_slot: graph.index_in_slot,
                order_index: order_index as u32,
                order_ref: node.order_ref,
                tx_index: tx_index as u8,
                signature,
            });
        }
    }
}

/// Records an execution result with its orders' handles, which the gatherer
/// reads signatures from.
pub(crate) fn record_execution_result(
    received_at: Nanos,
    connector: Address,
    result: &BatchExecutionResult,
    store: &OrderStore,
    p: &RelaySpineProducers,
) {
    let handle = |key| store.entry(key).map(|entry| entry.handle).into();
    let orders = match result.orders {
        BatchOrders::Transactions { txs } => {
            txs.iter().map(|&sig| handle(NodeOrderRef::Tx { sig })).collect()
        }
        BatchOrders::Bundle { id } => {
            std::iter::once(handle(NodeOrderRef::Bundle { id })).collect()
        }
    };
    p.produce(ExecutionResultTelemetry { received_at, connector, result: *result, orders });
}

/// Records each of an order's transactions as streamed to the block engine.
pub(crate) fn record_streamed_order<'a>(
    connector: Address,
    order: &MempoolOrder,
    txs: impl IntoIterator<Item = &'a [u8]>,
    p: &RelaySpineProducers,
) {
    let relay_sent_at = Nanos::now();
    for (tx_index, tx) in txs.into_iter().enumerate() {
        let Some(signature) = first_signature(tx) else { continue };
        p.produce(StreamedTxTelemetry {
            relay_sent_at,
            conn_received_at: order.received_at,
            conn_sent_at: order.sent_at,
            src_addr: order.src_addr,
            connector,
            source_uri: order.source_uri,
            bundle_id: order.bundle_id,
            tx_index: tx_index as u8,
            signature,
        });
    }
}

/// The signature of transaction `tx_index` of a stored order, read on another
/// thread. `None` if the store overwrote it.
pub(crate) fn stored_signature(
    reader: &OrderReader,
    handle: &OrderHandle,
    tx_index: usize,
    buf: &mut Vec<u8>,
) -> Option<[u8; 64]> {
    if !reader.read(handle, buf) {
        return None;
    }
    let start = match tx_index.checked_sub(1) {
        Some(prev) => *handle.transaction_ends.get(prev)?,
        None => 0,
    };
    let end = *handle.transaction_ends.get(tx_index)?;
    first_signature(buf.get(start..end)?)
}

fn first_signature(tx: &[u8]) -> Option<[u8; 64]> {
    transaction_signature_range(tx).and_then(|range| tx.get(range)?.get(..64)?.try_into().ok())
}

#[cfg(test)]
mod tests {
    use gbx_types::wire::{WireSharableBundle, WireSharableTx};

    use super::*;

    #[test]
    fn stored_signature_reads_each_bundle_transaction() {
        // One signature, then its 64 bytes: each tx's signature differs.
        let txs: Vec<Vec<u8>> = (1..=3).map(|n| [vec![1], vec![n; 64]].concat()).collect();
        let mut store = OrderStore::new(1024);
        let reader = store.reader();
        let bundle = WireSharableBundle {
            ext_uuid: BundleId([7; 32]),
            txs: txs.iter().map(|tx| WireSharableTx { tx_bytes: tx }).collect(),
        };
        let handle = store.insert_bundle(&bundle).unwrap().handle;

        let mut buf = Vec::new();
        for (index, n) in (1..=3).enumerate() {
            assert_eq!(stored_signature(&reader, &handle, index, &mut buf), Some([n; 64]));
        }
        assert_eq!(stored_signature(&reader, &handle, 3, &mut buf), None);
    }
}
