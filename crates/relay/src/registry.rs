use flux::timing::Instant;
use gbx_common::registry::RegistryWatch;
use solana_address::Address;

use crate::{
    config::{Config, ConnectorConfig},
    network::State,
};

/// The relay's [`RegistryWatch`]: the network tile, and the block engine tile
/// if there is one, add the validators it finds.
pub struct RegistryFeed {
    watch: RegistryWatch,
    network: rtrb::Producer<Box<[ConnectorConfig]>>,
    engine: Option<rtrb::Producer<Box<[Address]>>>,
}

impl RegistryFeed {
    #[must_use]
    pub fn new(
        config: &Config,
        network: rtrb::Producer<Box<[ConnectorConfig]>>,
        engine: Option<rtrb::Producer<Box<[Address]>>>,
    ) -> Self {
        let watch = RegistryWatch::new(config.validators_path.clone(), config.registry());
        Self { watch, network, engine }
    }

    pub(crate) fn poll(&mut self, now: Instant) {
        // Only with room in both, so neither push fails. The block engine's
        // goes first, so it has an order's connector before the network tile
        // does.
        if self.network.is_full() || self.engine.as_ref().is_some_and(rtrb::Producer::is_full) {
            return;
        }
        let Some(added) = self.watch.poll(now) else { return };
        if let Some(engine) = &mut self.engine {
            engine.push(added.iter().map(|v| v.identity).collect()).expect("checked for room");
        }
        self.network.push(added).expect("checked for room");
    }
}

impl State {
    pub(crate) fn add_validator(&mut self, config: &ConnectorConfig) {
        self.connectors.add(config);
        self.sequencer.add(config);
        if let Some(receivers) = &mut self.tpu_receiver {
            receivers.add(config);
        }
        if let Some(receiver) = &mut self.jito_receiver {
            receiver.add(config.identity);
        }
    }
}
