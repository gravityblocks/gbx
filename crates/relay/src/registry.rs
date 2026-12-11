use std::{path::PathBuf, time::Duration};

use gbx_common::runtime::{background_runtime, init_background_runtime};
use solana_address::Address;
use tracing::{error, info, warn};

use crate::{
    config::{Config, ConnectorConfig, Registry},
    network::State,
};

const POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Polls the registry at `path` every 5 s and hands `on_added` the validators
/// each valid new version adds to `in_force`. Spawn it on the process's
/// background runtime.
///
/// Other changes are logged and apply at restart. A version that does not
/// parse, or that `validate` rejects, is logged and ignored. `on_added`
/// returns false to be handed the same validators at the next poll.
pub async fn watch(
    path: PathBuf,
    mut in_force: Registry,
    validate: impl Fn(&Registry) -> eyre::Result<()>,
    mut on_added: impl FnMut(&[ConnectorConfig]) -> bool,
) {
    // None: the file may have changed since `in_force` was read from it.
    let mut last: Option<String> = None;
    let mut read_failed = false;
    loop {
        tokio::time::sleep(POLL_INTERVAL).await;
        let raw = match tokio::fs::read_to_string(&path).await {
            Ok(raw) => raw,
            Err(err) => {
                if !read_failed {
                    warn!(%err, path = %path.display(), "registry file read failed");
                }
                read_failed = true;
                continue;
            }
        };
        read_failed = false;
        if last.as_ref() == Some(&raw) {
            continue;
        }
        let parsed = Registry::parse(&raw).and_then(|registry| {
            validate(&registry)?;
            Ok(registry)
        });
        let registry = match parsed {
            Ok(registry) => registry,
            Err(err) => {
                error!(
                    err = format!("{err:#}"),
                    path = %path.display(),
                    "invalid registry file; keeping the one in force"
                );
                last = Some(raw);
                continue;
            }
        };
        let added: Vec<ConnectorConfig> = registry
            .validators
            .iter()
            .filter(|v| in_force.validators.iter().all(|old| old.identity != v.identity))
            .cloned()
            .collect();
        if !added.is_empty() {
            if !on_added(&added) {
                warn!("registry: new validators not taken; retrying at the next poll");
                continue;
            }
            for validator in &added {
                info!(identity = %validator.identity, "registry: validator added");
            }
            in_force.validators.extend(added);
        }
        log_restart_only(&in_force, &registry);
        last = Some(raw);
    }
}

/// [`watch`] for the relay: a registry must also be valid with `config`, and
/// the network tile, and the block engine tile if there is one, add the new
/// validators.
pub fn watch_config(
    config: &Config,
    mut added_tx: rtrb::Producer<Box<[ConnectorConfig]>>,
    mut engine_tx: Option<rtrb::Producer<Box<[Address]>>>,
) {
    let base = config.clone();
    let validate = move |registry: &Registry| {
        let mut candidate = base.clone();
        candidate.set_registry(registry.clone());
        candidate.validate()
    };
    let on_added = move |added: &[ConnectorConfig]| {
        // Both or neither, so a retry adds nothing twice. The block engine's
        // first, so it has an order's connector before the network tile does.
        if added_tx.slots() == 0 || engine_tx.as_ref().is_some_and(|tx| tx.slots() == 0) {
            return false;
        }
        if let Some(tx) = &mut engine_tx {
            tx.push(added.iter().map(|v| v.identity).collect()).expect("checked for a slot");
        }
        added_tx.push(added.into()).expect("checked for a slot");
        true
    };
    init_background_runtime();
    background_runtime().spawn(watch(
        config.validators_path.clone(),
        config.registry(),
        validate,
        on_added,
    ));
}

fn log_restart_only(in_force: &Registry, next: &Registry) {
    for old in &in_force.validators {
        match next.validators.iter().find(|v| v.identity == old.identity) {
            None => {
                info!(identity = %old.identity, "registry: validator removed; applies at restart");
            }
            Some(new) if new != old => {
                info!(identity = %old.identity, "registry: validator changed; applies at restart");
            }
            Some(_) => {}
        }
    }
    if next.tpu_receivers != in_force.tpu_receivers {
        info!("registry: TPU receivers changed; applies at restart");
    }
}

impl State {
    pub(crate) fn add_validator(&mut self, config: &ConnectorConfig) {
        let identity = config.identity;
        let idx = self.connectors.add(config);
        self.sequencer.add(config);
        if let Some(receivers) = &mut self.tpu_receiver {
            receivers.add(config);
        }
        if config.use_jito_receiver &&
            let Some(receiver) = &mut self.jito_receiver
        {
            receiver.add(idx, identity);
        }
    }
}
