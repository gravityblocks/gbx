use flux::{
    spine::SpineAdapter,
    tile::Tile,
    timing::{Duration, Instant, Nanos},
};
use flux_network::{Network, NetworkCore};
use tracing::error;

use crate::{
    config::{ClickhouseConfig, Config},
    gatherer::clickhouse_data::{ClickhouseData, HEALTH_INFO_INTERVAL},
    order_store::OrderReader,
    permissions::{PermissionReader, PermissionSnapshot},
    registry::RegistryFeed,
    spine::RelaySpine,
    telemetry::{
        BlockEngineErrorTelemetry, ConnectorHandshakeTelemetry, ConnectorStatTelemetry,
        ExecutionResultTelemetry, MiniBlockOrderTelemetry, MiniBlockTelemetry, RoundTelemetry,
        StreamedTxTelemetry,
    },
};

/// Watches the validator registry and shares one network poll between
/// telemetry writes and relay permission reads.
pub struct GathererTile {
    net: Network,
    permissions: Option<PermissionReader>,
    clickhouse: Option<Clickhouse>,
    registry: RegistryFeed,
}

struct Clickhouse {
    started_at: Nanos,
    last_health_flush: Instant,
    config_json: String,
    data: ClickhouseData,
}

impl GathererTile {
    pub fn new(
        config: &Config,
        orders: OrderReader,
        permissions_tx: rtrb::Producer<PermissionSnapshot>,
        registry: RegistryFeed,
    ) -> Self {
        let mut net = Network::default();
        let clickhouse =
            config.clickhouse.as_ref().map(|ch| Clickhouse::new(&mut net, ch, config, orders));
        let permissions = config.block_engine.as_ref().map(|engine| {
            PermissionReader::new(&mut net, &engine.postgres, &config.preconf_addrs, permissions_tx)
        });
        Self { net, permissions, clickhouse, registry }
    }
}

impl Clickhouse {
    fn new(
        net: &mut NetworkCore,
        ch_config: &ClickhouseConfig,
        config: &Config,
        orders: OrderReader,
    ) -> Self {
        Self {
            started_at: Nanos::now(),
            last_health_flush: Instant::now(),
            config_json: serde_json::to_string(config).unwrap_or_default(),
            data: ClickhouseData::new(net, config.instance_id.clone(), ch_config, orders),
        }
    }

    fn poll(&mut self, net: &mut NetworkCore, now: Instant) {
        if now.elapsed_since(self.last_health_flush) >= Duration::from(HEALTH_INFO_INTERVAL) {
            self.data.new_health_info(self.started_at, self.config_json.clone());
            self.last_health_flush = now;
        }
        self.data.tick(net);
    }
}

impl Tile<RelaySpine> for GathererTile {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<RelaySpine>) {
        // Before any consume, which overwrites it with each message's.
        let now = adapter.ingestion_t().internal();
        self.registry.poll(now);

        self.net.poll_with(|event| {
            if let Some(reader) = &mut self.permissions &&
                reader.on_event(&event)
            {
                return;
            }
            if let Some(ch) = &mut self.clickhouse {
                ch.data.on_event(&event);
            }
        });
        if let Some(reader) = &mut self.permissions {
            reader.drive(&mut self.net);
        }
        if let Some(ch) = self.clickhouse.as_mut() {
            adapter.consume(|event: BlockEngineErrorTelemetry, _| {
                ch.data.new_block_engine_error(&event);
            });
            adapter.consume(|event: ConnectorHandshakeTelemetry, _| {
                ch.data.new_connector_handshake(&event);
            });
            adapter.consume(|event: ConnectorStatTelemetry, _| {
                ch.data.new_connector_stat(&event);
            });
            adapter.consume(|event: MiniBlockTelemetry, _| {
                ch.data.new_mini_block_event(&event);
            });
            adapter.consume(|event: RoundTelemetry, _| {
                ch.data.new_round_event(&event);
            });
            adapter.consume(|order: MiniBlockOrderTelemetry, _| {
                ch.data.new_mini_block_order(&order);
            });
            adapter.consume(|tx: StreamedTxTelemetry, _| {
                ch.data.new_streamed_tx(&tx);
            });
            adapter.consume(|event: ExecutionResultTelemetry, _| {
                ch.data.new_execution_result(&event);
            });
            ch.poll(&mut self.net, now);
        }
    }

    fn teardown(mut self, adapter: &mut SpineAdapter<RelaySpine>) {
        self.loop_body(adapter);
        let Some(mut ch) = self.clickhouse else { return };
        let deadline = Instant::now() + Nanos::from_secs(90);
        while !ch.data.is_empty() && Instant::now() < deadline {
            self.net.poll_with(|event| ch.data.on_event(&event));
            ch.data.tick(&mut self.net);
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        if !ch.data.is_empty() {
            error!("gatherer stopped with unflushed clickhouse rows");
        }
    }
}
