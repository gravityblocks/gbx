use flux::{
    spine::FluxSpine,
    tile::{TileConfig, attach_tile},
    timing::Duration,
    utils::ThreadNiceness,
};
use gbx_common::{init_tracing_log, panic_hook};
use gbx_relay::{
    admin::{self, ControlMessage},
    block_engine::GrpcTile,
    config::{ClickhouseConfig, Config},
    gatherer::GathererTile,
    metrics,
    network::NetworkTile,
    order_store::{ORDER_STORE_CAPACITY, OrderStore},
    registry::RegistryFeed,
    spine::RelaySpine,
};
use tracing::{info, warn};

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");

    let path =
        std::env::args().nth(1).expect("missing config path. Run with 'path_to_config.toml'");
    let mut config = Config::load(&path);
    config.validate().unwrap_or_else(|error| panic!("invalid config at {path}: {error}"));
    let rpc_endpoint = config.take_rpc_endpoint().expect("invalid RPC endpoint");
    let webhook_url = config.take_webhook_url();
    let instance_id = config.instance_id.clone();

    let _guard = init_tracing_log("relay", &config.logging, RelaySpine::app_name(), &[]);

    info!(
        %instance_id,
        connector_listen_addr = %config.connector_listen_addr,
        connectors = config.connectors.len(),
        builders = config.builders.len(),
        "starting relay"
    );
    for c in &config.connectors {
        info!(identity = %c.identity, "connector");
    }
    for b in &config.builders {
        info!(builder_id = %b.builder_id, address = %b.addr, auction = ?b.auction, "builder");
    }

    let (control_tx, control_rx) = rtrb::RingBuffer::new(64);
    let (added_tx, added_rx) = rtrb::RingBuffer::new(4);
    let (engine_added_tx, engine_added_rx) = rtrb::RingBuffer::new(4);
    let engine_added_tx = config.block_engine.is_some().then_some(engine_added_tx);
    let registry = RegistryFeed::new(&config, added_tx, engine_added_tx);
    if config.clickhouse.is_empty() {
        warn!("clickhouse write disabled; telemetry will be lost");
    } else {
        sync_migrations(&config.clickhouse);
        for ch in &config.clickhouse {
            info!(target = %ch.target(), "writing telemetry to clickhouse");
        }
    }
    if config.block_engine.is_none() {
        info!("BlockEngine disabled");
    }
    spawn_http_servers(config.metrics_listen_addr(), config.admin_listen_addr(), control_tx);

    let spine = RelaySpine::new(None);
    let panic_hook = panic_hook(&instance_id, webhook_url);
    spine.start(Some(panic_hook), Some(std::time::Duration::from_secs(1)), |spine| {
        let order_store = OrderStore::new(ORDER_STORE_CAPACITY);
        attach_tile(
            GathererTile::new(instance_id.clone(), &config, order_store.reader(), registry),
            spine,
            TileConfig::background(Some(config.data_gatherer_core), Some(Duration::from_millis(8))),
        );

        if let Some(engine) = config.block_engine.as_ref() {
            attach_tile(
                GrpcTile::new(&config, order_store.reader(), engine_added_rx),
                spine,
                TileConfig::new(engine.core, Some(ThreadNiceness::High)),
            );
        }

        attach_tile(
            NetworkTile::new(&config, rpc_endpoint, control_rx, added_rx, order_store),
            spine,
            TileConfig::new(config.network_core, Some(ThreadNiceness::High)),
        );
    });
}

/// Brings configured `ClickHouse` databases up to date before telemetry writes
/// or `BlockEngine` searcher reads start.
fn sync_migrations(targets: &[ClickhouseConfig]) {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let mut tasks = tokio::task::JoinSet::new();
        for ch in targets {
            let target = ch.target();
            let client = ch.client();
            tasks.spawn(async move {
                if let Err(err) = gbx_relay::RELAY_MIGRATIONS.sync(&client).await {
                    warn!(%target, %err, "migration sync failed");
                }
            });
        }
        while let Some(res) = tasks.join_next().await {
            if let Err(err) = res {
                warn!(%err, "migration sync task failed");
            }
        }
    });
}

fn spawn_http_servers(
    metrics_listen_addr: std::net::SocketAddr,
    admin_listen_addr: std::net::SocketAddr,
    control_tx: rtrb::Producer<ControlMessage>,
) {
    std::thread::Builder::new()
        .name("http".into())
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(
                async move {
                    tokio::try_join!(
                        metrics::serve(metrics_listen_addr),
                        admin::serve(admin_listen_addr, control_tx),
                    )
                    .unwrap();
                },
            );
        })
        .unwrap();
}
