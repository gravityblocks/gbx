use std::mem;

use flux::{
    spine::SpineAdapter,
    tile::Tile,
    timing::{Duration, Instant, Repeater},
};
use flux_network::Network;
use solana_address::Address;
use tracing::info;

use super::{AuctionEvent, BlockEngine, MempoolOrder};
use crate::{
    config::Config,
    order_store::OrderReader,
    permissions::PermissionSnapshot,
    preconf::{Preconf, PreconfEvent},
    spine::RelaySpine,
    stats::{BlockEngineStats, Lap},
};

/// Serves the searcher gRPC API and streams the network tile's mempool orders
/// and auction events to it, and sends preconfirmations of its dispatched
/// mini-blocks, off the network tile's loop.
pub struct GrpcTile {
    net: Network,
    engine: BlockEngine,
    permissions_rx: rtrb::Consumer<PermissionSnapshot>,
    orders: OrderReader,
    /// The order being read out of the order store; used once the read
    /// validates.
    bytes: Vec<u8>,
    preconf: Option<Preconf>,
    stats: BlockEngineStats,
    status_log: Repeater,
    last_loop: Instant,
}

impl GrpcTile {
    /// # Panics
    /// If `config` has no `[block_engine]`.
    #[must_use]
    pub fn new(
        config: &Config,
        orders: OrderReader,
        permissions_rx: rtrb::Consumer<PermissionSnapshot>,
        added: rtrb::Consumer<Box<[Address]>>,
    ) -> Self {
        let engine_config = config.block_engine.as_ref().expect("BlockEngine config");
        let mut net = Network::default();
        let engine = BlockEngine::new(&mut net, engine_config, &config.connectors, added);
        let addrs = &config.preconf_addrs;
        let preconf = (!addrs.is_empty()).then(|| {
            info!(?addrs, "sending preconfirmations");
            Preconf::new(addrs).expect("failed to open the preconfirmation sockets")
        });
        Self {
            net,
            engine,
            permissions_rx,
            orders,
            bytes: Vec::new(),
            preconf,
            stats: BlockEngineStats::default(),
            status_log: Repeater::every(Duration::from_secs(10)),
            last_loop: Instant::now(),
        }
    }
}

impl Tile<RelaySpine> for GrpcTile {
    fn try_init(&mut self, _adapter: &mut SpineAdapter<RelaySpine>) -> bool {
        self.last_loop = Instant::now();
        true
    }

    fn loop_body(&mut self, adapter: &mut SpineAdapter<RelaySpine>) {
        let ingestion_t = adapter.ingestion_t();
        let now = ingestion_t.internal();
        let mut lap = Lap::new(now);
        self.stats.loop_gap = self.stats.loop_gap.max(now.saturating_sub(self.last_loop));
        self.last_loop = now;

        let engine = &mut self.engine;
        while let Ok(permissions) = self.permissions_rx.pop() {
            engine.refresh(permissions.searchers);
            if let Some(preconf) = &mut self.preconf {
                preconf.refresh(permissions.preconfs);
            }
        }
        engine.take_added();
        lap.record(&mut self.stats.tick);

        if self.net.poll_with(|event| {
            if !engine.on_event(&event, ingestion_t.real(), &adapter.producers) {
                unreachable!("event from unknown network group");
            }
        }) {
            adapter.mark_work();
        }
        lap.record(&mut self.stats.poll);

        let Self { engine, orders, bytes, preconf, stats, .. } = self;

        // NOTE: this copies the order into an intermediate buffer, which
        // put_bytes then copies again.
        adapter.consume(|order: MempoolOrder, p| {
            if orders.read(&order.handle, bytes) {
                engine.on_order(&order, bytes, p);
            } else {
                stats.orders_lost += 1;
            }
        });
        adapter.consume(|event: AuctionEvent, _| engine.on_auction_event(&event));
        lap.record(&mut stats.orders);

        if let Some(preconf) = preconf.as_mut() {
            adapter.consume(|event: PreconfEvent, _| match event {
                PreconfEvent::Node(node) => {
                    stats.preconfs_dropped += preconf.on_node(&node, || {
                        let read = orders.read(&node.handle, bytes);
                        stats.orders_lost += u64::from(!read);
                        read.then_some(bytes.as_slice())
                    });
                }
                PreconfEvent::LeaderSlotStatus { slot, leader, status } => {
                    stats.preconfs_dropped += preconf.on_slot_status(slot, leader, status);
                }
            });
        }
        lap.record(&mut self.stats.preconf);

        self.engine.flush(&mut self.net);
        lap.record(&mut self.stats.flush);

        if self.status_log.fired_at(now) {
            let stats = mem::take(&mut self.stats).publish();
            info!("block engine tile status: {stats}");
            self.engine.log_status();
        }
    }

    fn teardown(mut self, _adapter: &mut SpineAdapter<RelaySpine>) {
        self.engine.shutdown(&mut self.net);
    }
}
