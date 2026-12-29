#![warn(unreachable_pub)]
pub static RELAY_MIGRATIONS: flux_clickhouse::migrations::MigrationSet<'static> =
    flux_clickhouse::migrations::MigrationSet::new(
        include_dir::include_dir!("$CARGO_MANIFEST_DIR/provisioning/migrations"),
        1,
    );

pub mod admin;
pub mod block_engine;
mod builders;
pub mod config;
mod connectors;
pub mod gatherer;
mod jito_receiver;
mod landability;
mod market_tick;
pub mod metrics;
pub mod network;
mod offers;
pub mod order_store;
mod orders;
mod permissions;
mod preconf;
pub mod registry;
pub(crate) mod rpc;
mod sequencer;
mod slot_tracker;
pub mod spine;
mod stats;
mod telemetry;
mod tpu_receiver;
mod vault;
