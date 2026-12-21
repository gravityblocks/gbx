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
    /// TPU and TPU-forwards. Unset, no receiver serves it and the validator
    /// keeps its own TPU.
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
        for (index, receiver) in self.tpu_receivers.iter().enumerate() {
            anyhow::ensure!(
                self.tpu_receivers[..index]
                    .iter()
                    .all(|other| other.id != receiver.id && other.addr != receiver.addr),
                "TPU receiver {}: duplicate id or addr",
                receiver.id
            );
        }
        for (index, validator) in self.validators.iter().enumerate() {
            let identity = validator.identity;
            anyhow::ensure!(
                self.validators[..index].iter().all(|other| other.identity != identity),
                "duplicate validator: {identity}"
            );
            anyhow::ensure!(
                (Duration::from_millis(10)..=Duration::from(MAX_ROUND_DURATION))
                    .contains(&validator.round_duration),
                "validator {identity}: round_duration_ms must be between 10 and {} inclusive",
                MAX_ROUND_DURATION.as_millis(),
            );
            anyhow::ensure!(
                validator.first_slot_round_duration.is_none_or(|duration| {
                    (Duration::from_millis(10)..=Duration::from(MAX_ROUND_DURATION))
                        .contains(&duration)
                }),
                "validator {identity}: first_slot_round_duration_ms must be between 10 and {} \
                 inclusive",
                MAX_ROUND_DURATION.as_millis(),
            );
            anyhow::ensure!(
                validator.jito_tip_weight_bps.is_none_or(|weight| weight <= 10_000),
                "validator {identity}: jito_tip_weight_bps exceeds 10000"
            );
            let Some(tpu) = &validator.tpu_receiver else { continue };
            let port_index = tpu.port_index;
            anyhow::ensure!(
                port_index < MAX_TPU_RECEIVER_PORTS,
                "validator {identity}: port_index must be under {MAX_TPU_RECEIVER_PORTS}"
            );
            anyhow::ensure!(
                self.validators[..index].iter().all(|other| {
                    other.tpu_receiver.as_ref().is_none_or(|other| other.port_index != port_index)
                }),
                "validator {identity}: port_index {port_index} is taken"
            );
            anyhow::ensure!(
                self.tpu_receivers.iter().any(|receiver| receiver.id == tpu.home),
                "validator {identity}: unknown TPU receiver {}",
                tpu.home
            );
        }
        Ok(())
    }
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

    /// Every 5 s, the validators a changed file adds to the registry in
    /// force.
    ///
    /// Other changes are logged and apply at restart. A file that does not
    /// parse is logged and ignored.
    pub fn poll(&mut self, now: Instant) -> Option<Box<[ConnectorConfig]>> {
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
        for old in &self.validators {
            match registry.validators.iter().find(|v| v.identity == old.identity) {
                None => {
                    info!(identity = %old.identity, "registry: validator removed; applies at restart");
                }
                Some(new) if new != old => {
                    info!(identity = %old.identity, "registry: validator changed; applies at restart");
                }
                Some(_) => {}
            }
        }
        if registry.tpu_receivers != self.tpu_receivers {
            info!("registry: TPU receivers changed; applies at restart");
        }
        let in_force = &self.validators;
        let added: Box<[ConnectorConfig]> = registry
            .validators
            .into_iter()
            .filter(|v| in_force.iter().all(|old| old.identity != v.identity))
            .collect();
        for validator in &added {
            info!(identity = %validator.identity, "registry: validator added");
        }
        self.validators.extend_from_slice(&added);
        (!added.is_empty()).then_some(added)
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
