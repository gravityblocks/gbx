use flux::{
    spine::SpineAdapter,
    tile::Tile,
    timing::{Duration, Instant, Nanos},
};
use flux_network::{Network, NetworkCore};
use solana_address::Address;
use tracing::error;

use crate::{
    config::{ClickhouseConfig, Config},
    gatherer::clickhouse_data::{ClickhouseData, HEALTH_INFO_INTERVAL},
    order_store::OrderReader,
    permissions::{PermissionReader, PermissionSnapshot},
    registry::{ConfigPublisher, RegistryFeed, RelayConfigUpdate},
    relay_config::RelayConfigReader,
    spine::RelaySpine,
    telemetry::{
        BlockEngineErrorTelemetry, ConnectorHandshakeTelemetry, ConnectorStatTelemetry,
        ExecutionResultTelemetry, MiniBlockOrderTelemetry, MiniBlockTelemetry, RoundTelemetry,
        SlotInfoTelemetry, StreamedTxTelemetry,
    },
};

enum ConfigSource {
    File(RegistryFeed),
    Postgres(Box<RelayConfigReader>),
}

/// Watches dynamic relay config (Postgres or registry file) and shares one
/// network poll between telemetry writes, relay config reads and permission
/// reads.
pub struct GathererTile {
    net: Network,
    permissions: Option<PermissionReader>,
    telemetry_config: Option<(Config, String)>,
    clickhouses: Vec<Clickhouse>,
    config_source: ConfigSource,
}

struct Clickhouse {
    started_at: Nanos,
    last_health_flush: Instant,
    data: ClickhouseData,
}

impl GathererTile {
    pub fn new(
        config: &Config,
        orders: &OrderReader,
        permissions_tx: rtrb::Producer<PermissionSnapshot>,
        config_tx: rtrb::Producer<RelayConfigUpdate>,
        engine_added_tx: Option<rtrb::Producer<Box<[Address]>>>,
    ) -> Self {
        let mut net = Network::default();
        let clickhouses = config
            .clickhouse
            .iter()
            .map(|ch| Clickhouse::new(&mut net, ch, config, orders.clone()))
            .collect::<Vec<_>>();
        let telemetry_config = (!clickhouses.is_empty())
            .then(|| (config.clone(), serde_json::to_string(config).unwrap_or_default()));
        let permissions = config.block_engine.is_some().then(|| {
            let pg = config.block_engine_postgres().expect("validated at startup");
            PermissionReader::new(&mut net, pg, &config.preconf_addrs, permissions_tx)
        });
        let publisher = ConfigPublisher::new(config_tx, engine_added_tx);
        let config_source = if config.region.is_some() {
            let pg = config.relay_postgres().expect("validated at startup");
            ConfigSource::Postgres(Box::new(RelayConfigReader::new(
                &mut net, pg, config, publisher,
            )))
        } else {
            ConfigSource::File(RegistryFeed::new(config, publisher))
        };
        Self { net, permissions, telemetry_config, clickhouses, config_source }
    }

    fn poll_network(&mut self) {
        self.net.poll_with(|event| {
            if let ConfigSource::Postgres(reader) = &mut self.config_source &&
                reader.on_event(&event)
            {
                return;
            }
            if let Some(reader) = &mut self.permissions &&
                reader.on_event(&event)
            {
                return;
            }
            for ch in &mut self.clickhouses {
                if ch.data.on_event(&event) {
                    break;
                }
            }
        });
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
            data: ClickhouseData::new(net, config.instance_id.clone(), ch_config, orders),
        }
    }

    fn poll(&mut self, net: &mut NetworkCore, now: Instant, config_json: &str) {
        if now.elapsed_since(self.last_health_flush) >= Duration::from(HEALTH_INFO_INTERVAL) {
            self.data.new_health_info(self.started_at, config_json.to_owned());
            self.last_health_flush = now;
        }
        self.data.tick(net);
    }
}

impl Tile<RelaySpine> for GathererTile {
    fn loop_body(&mut self, adapter: &mut SpineAdapter<RelaySpine>) {
        // Before any consume, which overwrites it with each message's.
        let now = adapter.ingestion_t().internal();
        if let ConfigSource::File(feed) = &mut self.config_source &&
            let Some(validators) = feed.poll(now) &&
            let Some((config, json)) = &mut self.telemetry_config
        {
            config.connectors = validators.to_vec();
            *json = serde_json::to_string(config).unwrap_or_default();
        }

        self.poll_network();
        if let ConfigSource::Postgres(reader) = &mut self.config_source &&
            let Some((intercept, validators)) = reader.drive(&mut self.net, now) &&
            let Some((config, json)) = &mut self.telemetry_config
        {
            config.cost_pacer_intercept = intercept;
            config.connectors = validators;
            *json = serde_json::to_string(config).unwrap_or_default();
        }
        if let Some(reader) = &mut self.permissions {
            reader.drive(&mut self.net, now);
        }
        if let Some((_, json)) = &self.telemetry_config {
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
                ch.poll(&mut self.net, now, json);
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
            self.poll_network();
            for ch in &mut self.clickhouses {
                ch.data.tick(&mut self.net);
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
