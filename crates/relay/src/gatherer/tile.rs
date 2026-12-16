use std::sync::Arc;

use flux::{
    spine::SpineAdapter,
    tile::Tile,
    timing::{Duration, Instant, Nanos},
};
use tracing::error;

use crate::{
    config::Config,
    gatherer::clickhouse_data::{ClickhouseData, HEALTH_INFO_INTERVAL},
    order_store::OrderReader,
    registry::RegistryFeed,
    spine::RelaySpine,
    telemetry::{
        BlockEngineErrorTelemetry, ConnectorHandshakeTelemetry, ConnectorStatTelemetry,
        ExecutionResultTelemetry, MiniBlockOrderTelemetry, MiniBlockTelemetry, RoundTelemetry,
        StreamedTxTelemetry,
    },
};

/// Watches the validator registry and, with `[clickhouse]` or `[[clickhouse]]`
/// configured, writes the network and block-engine tiles' telemetry there.
pub struct GathererTile {
    clickhouse: Option<Clickhouse>,
    registry: RegistryFeed,
}

struct Clickhouse {
    started_at: Nanos,
    last_health_flush: Instant,
    config_json: Arc<str>,
    data: ClickhouseData,
}

impl GathererTile {
    pub fn new(
        instance_id: String,
        config: &Config,
        orders: OrderReader,
        registry: RegistryFeed,
    ) -> Self {
        let clickhouse =
            (!config.clickhouse.is_empty()).then(|| Clickhouse::new(instance_id, config, orders));
        Self { clickhouse, registry }
    }
}

impl Clickhouse {
    fn new(instance_id: String, config: &Config, orders: OrderReader) -> Self {
        Self {
            started_at: Nanos::now(),
            last_health_flush: Instant::now(),
            config_json: Arc::from(serde_json::to_string(config).unwrap_or_default()),
            data: ClickhouseData::new(instance_id, &config.clickhouse, orders),
        }
    }

    fn poll(&mut self, now: Instant) {
        if now.elapsed_since(self.last_health_flush) >= Duration::from(HEALTH_INFO_INTERVAL) {
            self.data.new_health_info(self.started_at, Arc::clone(&self.config_json));
            self.last_health_flush = now;
        }
        self.data.tick();
    }
}

impl Tile<RelaySpine> for GathererTile {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<RelaySpine>) {
        // Before any consume, which overwrites it with each message's.
        let now = adapter.ingestion_t().internal();
        self.registry.poll(now);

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
            ch.poll(now);
        }
    }

    fn teardown(mut self, adapter: &mut SpineAdapter<RelaySpine>) {
        self.loop_body(adapter);
        let Some(mut ch) = self.clickhouse else { return };
        let deadline = Instant::now() + Nanos::from_secs(90);
        while !ch.data.is_empty() && Instant::now() < deadline {
            ch.data.tick();
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let unflushed = ch.data.unflushed_targets();
        if !unflushed.is_empty() {
            error!(targets = ?unflushed, "gatherer stopped with unflushed clickhouse rows");
        }
    }
}
