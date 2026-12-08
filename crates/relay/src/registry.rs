use std::{path::PathBuf, time::Duration};

use tracing::{error, info, warn};

use crate::{
    config::{Config, ConnectorConfig, Registry},
    jito_receiver::JitoReceiver,
    network::State,
};

const POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Polls the registry at `path` every 5 s, on a thread of its own, and hands
/// `on_added` the validators each valid new version adds to `in_force`.
///
/// Other changes are logged and apply at restart. A version that does not
/// parse, or that `validate` rejects, is logged and ignored. `on_added`
/// returns false to be handed the same validators at the next poll.
pub fn watch(
    path: PathBuf,
    mut in_force: Registry,
    validate: impl Fn(&Registry) -> eyre::Result<()> + Send + 'static,
    mut on_added: impl FnMut(&[ConnectorConfig]) -> bool + Send + 'static,
) {
    let watcher = move || {
        // None: the file may have changed since `in_force` was read from it.
        let mut last: Option<Vec<u8>> = None;
        let mut read_failed = false;
        loop {
            std::thread::sleep(POLL_INTERVAL);
            let bytes = match std::fs::read(&path) {
                Ok(bytes) => bytes,
                Err(err) => {
                    if !read_failed {
                        warn!(%err, path = %path.display(), "registry file read failed");
                    }
                    read_failed = true;
                    continue;
                }
            };
            read_failed = false;
            if last.as_deref() == Some(bytes.as_slice()) {
                continue;
            }
            let parsed = std::str::from_utf8(&bytes).map_err(eyre::Report::from).and_then(|raw| {
                let registry = Registry::parse(raw)?;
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
                    last = Some(bytes);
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
            last = Some(bytes);
        }
    };
    std::thread::Builder::new()
        .name("registry".into())
        .spawn(watcher)
        .expect("failed to spawn the registry watcher");
}

/// [`watch`] for the relay: a registry must also be valid with `config`, and
/// the network tile adds the new validators.
pub fn watch_config(config: &Config, mut added_tx: rtrb::Producer<Box<[ConnectorConfig]>>) {
    let base = config.clone();
    let validate = move |registry: &Registry| {
        let mut candidate = base.clone();
        candidate.set_registry(registry.clone());
        candidate.validate()
    };
    let on_added = move |added: &[ConnectorConfig]| added_tx.push(added.into()).is_ok();
    watch(config.validators_path.clone(), config.registry(), validate, on_added);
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
            receivers.add(idx, config);
        }
        if config.use_jito_receiver {
            match &mut self.jito_receiver {
                Some(receiver) => receiver.add(idx, identity),
                None => {
                    self.jito_receiver =
                        JitoReceiver::new(&self.jito_block_engines, [(idx, identity)]);
                }
            }
        }
    }
}
