use flux::{
    spine::SpineAdapter,
    tile::Tile,
    timing::{Duration, Instant, Nanos},
};
use tracing::error;

use crate::{
    config::{ClickhouseConfig, Config},
    gatherer::clickhouse_data::{ClickhouseData, HEALTH_INFO_INTERVAL},
    order_store::OrderReader,
    registry::RegistryFeed,
    spine::RelaySpine,
    telemetry::{
        BlockEngineErrorTelemetry, ConnectorHandshakeTelemetry, ConnectorStatTelemetry,
        ExecutionResultTelemetry, MiniBlockOrderTelemetry, MiniBlockTelemetry, RoundTelemetry,
        SlotInfoTelemetry, StreamedTxTelemetry,
    },
};

/// Watches the validator registry and, with `[clickhouse]` or `[[clickhouse]]`
/// configured, writes the network and block-engine tiles' telemetry there.
pub struct GathererTile {
    clickhouses: Vec<Clickhouse>,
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
        instance_id: &str,
        config: &Config,
        orders: &OrderReader,
        registry: RegistryFeed,
    ) -> Self {
        let clickhouses = config
            .clickhouse
            .iter()
            .map(|ch| Clickhouse::new(instance_id.to_owned(), ch, config, orders.clone()))
            .collect();
        Self { clickhouses, registry }
    }
}

impl Clickhouse {
    fn new(
        instance_id: String,
        ch_config: &ClickhouseConfig,
        config: &Config,
        orders: OrderReader,
    ) -> Self {
        Self {
            started_at: Nanos::now(),
            last_health_flush: Instant::now(),
            config_json: serde_json::to_string(config).unwrap_or_default(),
            data: ClickhouseData::new(instance_id, ch_config, orders),
        }
    }

    fn poll(&mut self, now: Instant) {
        if now.elapsed_since(self.last_health_flush) >= Duration::from(HEALTH_INFO_INTERVAL) {
            self.data.new_health_info(self.started_at, self.config_json.clone());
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

        if !self.clickhouses.is_empty() {
            adapter.consume(|event: BlockEngineErrorTelemetry, _| {
                for ch in &mut self.clickhouses {
                    ch.data.new_block_engine_error(&event);
                }
            });
            adapter.consume(|event: ConnectorHandshakeTelemetry, _| {
                for ch in &mut self.clickhouses {
                    ch.data.new_connector_handshake(&event);
                }
            });
            adapter.consume(|event: ConnectorStatTelemetry, _| {
                for ch in &mut self.clickhouses {
                    ch.data.new_connector_stat(&event);
                }
            });
            adapter.consume(|event: SlotInfoTelemetry, _| {
                for ch in &mut self.clickhouses {
                    ch.data.new_slot_info(&event);
                }
            });
            adapter.consume(|event: MiniBlockTelemetry, _| {
                for ch in &mut self.clickhouses {
                    ch.data.new_mini_block_event(&event);
                }
            });
            adapter.consume(|event: RoundTelemetry, _| {
                for ch in &mut self.clickhouses {
                    ch.data.new_round_event(&event);
                }
            });
            adapter.consume(|order: MiniBlockOrderTelemetry, _| {
                for ch in &mut self.clickhouses {
                    ch.data.new_mini_block_order(&order);
                }
            });
            adapter.consume(|tx: StreamedTxTelemetry, _| {
                for ch in &mut self.clickhouses {
                    ch.data.new_streamed_tx(&tx);
                }
            });
            adapter.consume(|event: ExecutionResultTelemetry, _| {
                for ch in &mut self.clickhouses {
                    ch.data.new_execution_result(&event);
                }
            });
            for ch in &mut self.clickhouses {
                ch.poll(now);
            }
        }
    }

    fn teardown(mut self, adapter: &mut SpineAdapter<RelaySpine>) {
        self.loop_body(adapter);
        if self.clickhouses.is_empty() {
            return;
        }
        let deadline = Instant::now() + Nanos::from_secs(90);
        while self.clickhouses.iter().any(|ch| !ch.data.is_empty()) && Instant::now() < deadline {
            for ch in &mut self.clickhouses {
                ch.data.tick();
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        for ch in &self.clickhouses {
            if !ch.data.is_empty() {
                error!(
                    target = ch.data.target(),
                    "gatherer stopped with unflushed clickhouse rows"
                );
            }
        }
    }
}
