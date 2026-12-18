//! The validator registry: the validators a region's relays and TPU receivers
//! serve, in a file they all read.

use std::{
    net::SocketAddr,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::SystemTime,
};

use flux::timing::{Duration, Instant, Repeater};
use gbx_types::{consts::MAX_ROUND_DURATION, tpu_receiver::MAX_TPU_RECEIVER_PORTS};
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};
use solana_address::Address;
use tracing::{error, info, warn};

use crate::utils::parse_strict;

#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ConnectorConfig {
    #[serde_as(as = "DisplayFromStr")]
    pub identity: Address,
    /// Count Jito tips in `MiniBlockV2` at this weight / 10000, overriding the
    /// connector's own `jito_tip_weight_bps`.
    #[serde(default)]
    pub jito_tip_weight_bps: Option<u16>,
    #[serde(rename = "round_duration_ms", with = "duration_ms")]
    pub round_duration: Duration,
    /// How long each round of the first slot of this leader's windows runs,
    /// in place of `round_duration_ms`. Alpenglow shortens that slot.
    #[serde(default, rename = "first_slot_round_duration_ms", with = "option_duration_ms")]
    pub first_slot_round_duration: Option<Duration>,
    /// Whether this leader's dispatched mini-blocks go unpreconfirmed.
    // TODO: remove once preconfirmation policies are read from Postgres.
    #[serde(default)]
    pub disable_preconfs: bool,
    /// The relay has the connector advertise a receiver as this validator's
    /// TPU and TPU-forwards.
    // TODO: a mode that keeps the port and attribution but sends the
    // connector no TPU address, for validators that advertise their own TPU
    // in front of a receiver.
    #[serde(default)]
    pub tpu_receiver: Option<ValidatorTpuReceiver>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ValidatorTpuReceiver {
    /// Never reuse one: senders cache the address, so another validator on
    /// it would be attributed their transactions. A freed index is safe only
    /// once no sender has used it for a day.
    pub port_index: u16,
    /// The receiver `id` to advertise while it is up.
    pub home: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct TpuReceiverConfig {
    pub id: String,
    /// where relays connect over TCP and UDP.
    pub addr: SocketAddr,
}

/// A registry that passed validation.
#[derive(Debug, Clone)]
pub struct Registry {
    tpu_receivers: Vec<TpuReceiverConfig>,
    validators: Vec<ConnectorConfig>,
}

#[derive(Deserialize)]
struct RawRegistry {
    #[serde(default)]
    tpu_receivers: Vec<TpuReceiverConfig>,
    #[serde(default)]
    validators: Vec<ConnectorConfig>,
}

impl Registry {
    pub fn new(
        tpu_receivers: Vec<TpuReceiverConfig>,
        validators: Vec<ConnectorConfig>,
    ) -> anyhow::Result<Self> {
        let registry = Self { tpu_receivers, validators };
        registry.validate()?;
        Ok(registry)
    }

    pub fn load(path: &Path) -> Self {
        let raw = std::fs::read_to_string(path)
            .unwrap_or_else(|err| panic!("reading registry at {}: {err}", path.display()));
        Self::parse(&raw)
            .unwrap_or_else(|err| panic!("invalid registry at {}: {err:#}", path.display()))
    }

    /// Rejects unknown fields and invalid registries.
    pub fn parse(raw: &str) -> anyhow::Result<Self> {
        let RawRegistry { tpu_receivers, validators } = parse_strict(raw)?;
        Self::new(tpu_receivers, validators)
    }

    pub fn into_parts(self) -> (Vec<TpuReceiverConfig>, Vec<ConnectorConfig>) {
        (self.tpu_receivers, self.validators)
    }

    pub fn validators(&self) -> &[ConnectorConfig] {
        &self.validators
    }

    fn validate(&self) -> anyhow::Result<()> {
        validate_tpu_receivers(&self.tpu_receivers)?;
        for (index, validator) in self.validators.iter().enumerate() {
            let identity = validator.identity;
            anyhow::ensure!(
                self.validators[..index].iter().all(|other| other.identity != identity),
                "duplicate validator: {identity}"
            );
            validate_connector(validator, &self.tpu_receivers)?;
            if let Some(tpu) = &validator.tpu_receiver {
                let port_index = tpu.port_index;
                anyhow::ensure!(
                    self.validators[..index].iter().all(|other| {
                        other.tpu_receiver.as_ref().is_none_or(|o| o.port_index != port_index)
                    }),
                    "validator {identity}: port_index {port_index} is taken"
                );
            }
        }
        Ok(())
    }
}

/// Validates that TPU receiver IDs and socket addresses are unique.
pub fn validate_tpu_receivers(tpu_receivers: &[TpuReceiverConfig]) -> anyhow::Result<()> {
    for (index, receiver) in tpu_receivers.iter().enumerate() {
        anyhow::ensure!(
            tpu_receivers[..index]
                .iter()
                .all(|other| other.id != receiver.id && other.addr != receiver.addr),
            "TPU receiver {}: duplicate id or addr",
            receiver.id
        );
    }
    Ok(())
}

/// Validates one connector's settings and optional TPU receiver binding against
/// `tpu_receivers`.
pub fn validate_connector(
    validator: &ConnectorConfig,
    tpu_receivers: &[TpuReceiverConfig],
) -> anyhow::Result<()> {
    let identity = validator.identity;
    anyhow::ensure!(
        (Duration::from_millis(10)..=Duration::from(MAX_ROUND_DURATION))
            .contains(&validator.round_duration),
        "validator {identity}: round_duration_ms must be between 10 and {} inclusive",
        MAX_ROUND_DURATION.as_millis(),
    );
    anyhow::ensure!(
        validator.first_slot_round_duration.is_none_or(|duration| {
            (Duration::from_millis(10)..=Duration::from(MAX_ROUND_DURATION)).contains(&duration)
        }),
        "validator {identity}: first_slot_round_duration_ms must be between 10 and {} inclusive",
        MAX_ROUND_DURATION.as_millis(),
    );
    anyhow::ensure!(
        validator.jito_tip_weight_bps.is_none_or(|weight| weight <= 10_000),
        "validator {identity}: jito_tip_weight_bps exceeds 10000"
    );
    if let Some(tpu) = &validator.tpu_receiver {
        anyhow::ensure!(
            tpu.port_index < MAX_TPU_RECEIVER_PORTS,
            "validator {identity}: port_index must be under {MAX_TPU_RECEIVER_PORTS}"
        );
        anyhow::ensure!(
            tpu_receivers.iter().any(|receiver| receiver.id == tpu.home),
            "validator {identity}: unknown TPU receiver {}",
            tpu.home
        );
    }
    Ok(())
}

/// Only additions allocate new connector indices. Updates keep the existing
/// identity and port binding.
#[derive(Debug)]
pub struct RegistryChanges {
    pub added: Box<[ConnectorConfig]>,
    pub updated: Vec<ConnectorConfig>,
}

/// Finds the validators added to a registry file. Poll it from a background
/// tile: a changed file is read and parsed on the caller's thread.
pub struct RegistryWatch {
    path: PathBuf,
    /// Not a `Registry`: added validators join it unchecked against the rest.
    tpu_receivers: Vec<TpuReceiverConfig>,
    validators: Vec<ConnectorConfig>,
    check: Repeater,
    /// None: the file may have changed since the registry in force was read.
    seen: Option<FileVersion>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct FileVersion {
    ino: u64,
    len: u64,
    modified: SystemTime,
}

impl RegistryWatch {
    #[must_use]
    pub fn new(path: PathBuf, in_force: Registry) -> Self {
        let (tpu_receivers, validators) = in_force.into_parts();
        Self {
            path,
            tpu_receivers,
            validators,
            check: Repeater::every(Duration::from_secs(5)),
            seen: None,
        }
    }

    /// TPU receivers only need new port bindings.
    pub fn poll(&mut self, now: Instant) -> Option<Box<[ConnectorConfig]>> {
        let changes = self.poll_changes(now)?;
        (!changes.added.is_empty()).then_some(changes.added)
    }

    pub fn validators(&self) -> &[ConnectorConfig] {
        &self.validators
    }

    /// Poll every 5 s. A malformed file leaves the last valid settings in
    /// force.
    pub fn poll_changes(&mut self, now: Instant) -> Option<RegistryChanges> {
        if !self.check.fired_at(now) {
            return None;
        }
        let read = std::fs::metadata(&self.path).and_then(|meta| {
            let version =
                FileVersion { ino: meta.ino(), len: meta.len(), modified: meta.modified()? };
            if self.seen == Some(version) {
                return Ok(None);
            }
            Ok(Some((version, std::fs::read_to_string(&self.path)?)))
        });
        let (version, raw) = match read {
            Ok(Some(read)) => read,
            Ok(None) => return None,
            Err(err) => {
                warn!(%err, path = %self.path.display(), "registry file read failed");
                return None;
            }
        };
        self.seen = Some(version);
        let registry = match Registry::parse(&raw) {
            Ok(registry) => registry,
            Err(err) => {
                error!(
                    err = format!("{err:#}"),
                    path = %self.path.display(),
                    "invalid registry file; keeping the one in force"
                );
                return None;
            }
        };
        self.apply(registry)
    }

    fn apply(&mut self, registry: Registry) -> Option<RegistryChanges> {
        if registry.tpu_receivers != self.tpu_receivers {
            info!("registry: TPU receivers changed; applies at restart");
        }
        for old in &self.validators {
            if !registry.validators.iter().any(|v| v.identity == old.identity) {
                info!(identity = %old.identity, "registry: validator removed; applies at restart");
            }
        }
        let mut added = Vec::new();
        let mut updated = Vec::new();
        for new in registry.validators {
            let identity = new.identity;
            if let Some(tpu) = &new.tpu_receiver &&
                !self.tpu_receivers.iter().any(|r| r.id == tpu.home)
            {
                info!(%identity, "registry: new TPU receiver required; applies at restart");
                continue;
            }
            if let Some(old) = self.validators.iter_mut().find(|v| v.identity == identity) {
                let old_port = old.tpu_receiver.as_ref().map(|t| t.port_index);
                let new_port = new.tpu_receiver.as_ref().map(|t| t.port_index);
                if old_port != new_port {
                    info!(%identity, "registry: validator port changed; applies at restart");
                } else if *old != new {
                    info!(%identity, "registry: validator settings updated");
                    old.clone_from(&new);
                    updated.push(new);
                }
            } else if let Some(tpu) = &new.tpu_receiver &&
                self.validators.iter().any(|v| {
                    v.tpu_receiver.as_ref().is_some_and(|t| t.port_index == tpu.port_index)
                })
            {
                // A removed validator still owns its port until restart.
                warn!(%identity, "registry: port still in use; applies at restart");
            } else {
                info!(%identity, "registry: validator added");
                added.push(new);
            }
        }
        self.validators.extend_from_slice(&added);
        (!added.is_empty() || !updated.is_empty())
            .then(|| RegistryChanges { added: added.into_boxed_slice(), updated })
    }
}

/// `Duration` as whole milliseconds in config files.
mod duration_ms {
    use flux::timing::{Duration, Nanos};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Duration, D::Error> {
        u64::deserialize(deserializer).map(Duration::from_millis)
    }

    #[allow(clippy::trivially_copy_pass_by_ref)] // serde's `with` signature
    pub(super) fn serialize<S: Serializer>(
        duration: &Duration,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        // Rounded: ticks don't convert back to exact nanos.
        (Nanos::from(*duration).as_millis().round() as u64).serialize(serializer)
    }
}

mod option_duration_ms {
    use flux::timing::Duration;
    use serde::{Deserialize, Deserializer, Serializer};

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Duration>, D::Error> {
        Option::<u64>::deserialize(deserializer).map(|ms| ms.map(Duration::from_millis))
    }

    #[allow(clippy::ref_option)] // serde's `with` signature
    pub(super) fn serialize<S: Serializer>(
        duration: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match duration {
            Some(duration) => super::duration_ms::serialize(duration, serializer),
            None => serializer.serialize_none(),
        }
    }
}
