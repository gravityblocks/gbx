use flux::timing::Instant;
use gbx_common::registry::RegistryWatch;
use solana_address::Address;
use tracing::info;

use crate::{
    config::{Config, ConnectorConfig},
    connectors::update_jito_weight,
    network::State,
};

/// Effective dynamic config diff pushed from the gatherer tile to the network
/// tile.
#[derive(Debug, Clone)]
pub struct RelayConfigUpdate {
    /// Updated relay-wide `cost_pacer_intercept`, when changed.
    pub cost_pacer_intercept: Option<f64>,
    /// Brand-new validators to append in order (matching `BlockEngineTile`
    /// indices).
    pub added: Box<[ConnectorConfig]>,
    /// Existing validators whose settings changed or that were re-enabled.
    pub updated: Vec<ConnectorConfig>,
    /// Existing validators no longer present in the approved regional snapshot.
    pub disabled: Vec<Address>,
}

/// Sends dynamic config updates to `NetworkTile` and (for additions) to
/// `BlockEngineTile` first so connector indices stay in lockstep.
pub(crate) struct ConfigPublisher {
    network: rtrb::Producer<RelayConfigUpdate>,
    engine: Option<rtrb::Producer<Box<[Address]>>>,
}

impl ConfigPublisher {
    pub(crate) const fn new(
        network: rtrb::Producer<RelayConfigUpdate>,
        engine: Option<rtrb::Producer<Box<[Address]>>>,
    ) -> Self {
        Self { network, engine }
    }

    pub(crate) fn has_room(&self) -> bool {
        !self.network.is_full() && self.engine.as_ref().is_none_or(|tx| !tx.is_full())
    }

    pub(crate) fn send(&mut self, update: RelayConfigUpdate) {
        if !update.added.is_empty() &&
            let Some(engine) = &mut self.engine
        {
            engine
                .push(update.added.iter().map(|v| v.identity).collect())
                .expect("checked for room");
        }
        self.network.push(update).expect("checked for room");
    }
}

/// File-based registry watcher for offline / `validators_path` mode.
/// Both tiles append new validators in the same order because orders refer to
/// connector indices.
pub(crate) struct RegistryFeed {
    watch: RegistryWatch,
    publisher: ConfigPublisher,
}

impl RegistryFeed {
    pub(crate) fn new(config: &Config, publisher: ConfigPublisher) -> Self {
        let path = config.validators_path.clone().expect("RegistryFeed requires validators_path");
        let watch = RegistryWatch::new(path, config.registry());
        Self { watch, publisher }
    }

    pub(crate) fn poll(&mut self, now: Instant) -> Option<&[ConnectorConfig]> {
        if !self.publisher.has_room() {
            return None;
        }
        let changes = self.watch.poll_changes(now)?;
        self.publisher.send(RelayConfigUpdate {
            cost_pacer_intercept: None,
            added: changes.added,
            updated: changes.updated,
            disabled: Vec::new(),
        });
        Some(self.watch.validators())
    }
}

/// Deferred per-validator config change held while that validator is in
/// warmup, leading, sequencing or tailing.
#[derive(Debug, Clone)]
pub(crate) enum PendingValidatorChange {
    Upsert(ConnectorConfig),
    Disable,
}

impl State {
    fn queue_validator_change(&mut self, identity: Address, change: PendingValidatorChange) {
        let Some(&idx) = self.connectors.identity_to_info.get(&identity) else { return };
        // Reopen login on a superseding upsert only if teardown hasn't removed
        // the leader.
        self.connectors.infos[idx].enabled = matches!(change, PendingValidatorChange::Upsert(_)) &&
            self.sequencer.has_validator(&identity);
        self.pending_validators.insert(idx, change);
    }

    /// Queues a dynamic config diff from Postgres or the file watcher.
    /// Brand-new validators are appended immediately (preserving lockstep
    /// connector indices with `BlockEngineTile`); updates and disables are
    /// applied per validator once outside leadership.
    pub(crate) fn apply_config_update(&mut self, update: RelayConfigUpdate) {
        if let Some(intercept) = update.cost_pacer_intercept {
            self.pending_cost_pacer_intercept = Some(intercept);
        }
        for config in &update.added {
            self.add_validator(config);
        }
        for config in update.updated {
            self.queue_validator_change(config.identity, PendingValidatorChange::Upsert(config));
        }
        for identity in update.disabled {
            self.queue_validator_change(identity, PendingValidatorChange::Disable);
        }
    }

    /// Applies any deferred per-validator changes whose validator is no longer
    /// leading, and relay-wide settings between slots.
    pub(crate) fn apply_pending_config(&mut self) {
        if let Some(intercept) = self.pending_cost_pacer_intercept &&
            self.sequencer.is_between_slots()
        {
            self.pending_cost_pacer_intercept = None;
            self.sequencer.set_cost_pacer_intercept(intercept);
            info!(cost_pacer_intercept = intercept, "applied dynamic cost_pacer_intercept");
        }
        let mut pending = std::mem::take(&mut self.pending_validators);
        pending.retain(|&idx, change| {
            let identity = self.connectors.infos[idx].expected_identity;
            if self.sequencer.leader_state(&identity).is_some() {
                return true;
            }
            match change {
                PendingValidatorChange::Upsert(config) => self.update_validator(idx, config),
                PendingValidatorChange::Disable => self.disable_validator(idx, identity),
            }
            false
        });
        self.pending_validators = pending;
    }

    fn update_validator(&mut self, idx: usize, config: &ConnectorConfig) {
        let info = &mut self.connectors.infos[idx];
        info.enabled = true;
        info.disable_preconfs = config.disable_preconfs;
        if let Some(weight) = self.sequencer.upsert(config) &&
            update_jito_weight(&mut info.serialized_info, weight) &&
            self.sequencer.is_connected(&config.identity)
        {
            self.builders.queue_bytes(&info.serialized_info);
        }
        if let Some(receivers) = &mut self.tpu_receiver {
            receivers.update_home(idx, config.tpu_receiver.as_ref().map(|t| t.home.as_str()));
        }
        info!(identity = %config.identity, "applied validator config update");
    }

    fn disable_validator(&mut self, idx: usize, identity: Address) {
        if let Some(token) = self.connectors.infos[idx].token {
            self.connectors.disconnect(token);
        }
        self.deactivate(&identity);
        self.sequencer.remove(&identity);
        info!(%identity, "disabled validator");
    }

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
