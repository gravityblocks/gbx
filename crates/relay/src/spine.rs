use flux::{communication::ShmemData, spine::SpineQueue, spine_derive::from_spine, tile::TileInfo};

use crate::{
    block_engine::{AuctionEvent, MempoolOrder},
    preconf::PreconfEvent,
    telemetry::{
        BlockEngineErrorTelemetry, ConnectorHandshakeTelemetry, ConnectorStatTelemetry,
        ExecutionResultTelemetry, MiniBlockOrderTelemetry, MiniBlockTelemetry, RoundTelemetry,
        SlotInfoTelemetry, StreamedTxTelemetry,
    },
};

#[from_spine("solana-relay")]
#[derive(Debug)]
pub struct RelaySpine {
    tile_info: ShmemData<TileInfo>,

    #[queue(size(2usize.pow(16)))]
    block_engine_errors: SpineQueue<BlockEngineErrorTelemetry>,

    #[queue(size(2usize.pow(10)))]
    connector_handshakes: SpineQueue<ConnectorHandshakeTelemetry>,

    #[queue(size(2usize.pow(12)))]
    connector_stats: SpineQueue<ConnectorStatTelemetry>,

    #[queue(size(2usize.pow(10)))]
    slot_info: SpineQueue<SlotInfoTelemetry>,

    #[queue(size(2usize.pow(16)))]
    mini_block_telemetry: SpineQueue<MiniBlockTelemetry>,

    #[queue(size(2usize.pow(16)))]
    round_telemetry: SpineQueue<RoundTelemetry>,

    #[queue(size(2usize.pow(19)))]
    mini_block_orders: SpineQueue<MiniBlockOrderTelemetry>,

    #[queue(size(2usize.pow(19)))]
    streamed_txs: SpineQueue<StreamedTxTelemetry>,

    #[queue(size(2usize.pow(16)))]
    execution_results: SpineQueue<ExecutionResultTelemetry>,

    #[queue(size(2usize.pow(20)))]
    mempool_orders: SpineQueue<MempoolOrder>,

    #[queue(size(2usize.pow(16)))]
    preconf_events: SpineQueue<PreconfEvent>,

    #[queue(size(2usize.pow(12)))]
    auction_events: SpineQueue<AuctionEvent>,
}
