#![warn(unreachable_pub)]
mod admin_rpc;
mod bridge;
pub(crate) mod bundle;
mod cache;
mod config;
mod dispatch;
mod domain;
mod jito_protos;
pub mod metrics;
mod network;
mod progress;
mod schedule_check;
mod stats;
mod udp_telemetry;
mod worker_to_pack;

use std::{
    fs,
    io::ErrorKind,
    path::PathBuf,
    sync::{
        OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
};

pub use admin_rpc::{
    IdentityRpcServer, TpuAddrs, monitor_identity, restore_public_tpu_addrs,
    set_shred_receiver_addresses, set_shred_retransmit_receiver_addresses,
    wait_for_expected_identity, wait_for_expected_keypair,
};
pub use bridge::ConnectorTile;
pub use bundle::*;
pub use config::{ClientConfig, Config, RelayEndpoint};
use flux::timing::Nanos;
pub use network::{
    MAX_SHRED_RECEIVER_ADDRESSES, NetworkTile, RESERVED_RELAY_SHRED_RECEIVERS,
    dedup_shred_receivers,
};
use serde::{Deserialize, Serialize};
use serde_json::{from_slice, to_vec_pretty};
use tracing::error;

pub const APP_NAME: &str = "gravity-connector";

static FAILSAFE_PATH: OnceLock<PathBuf> = OnceLock::new();

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub(crate) enum FailsafeReason {
    NoScheduled,
}
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct Failsafe {
    pub(crate) timestamp: Nanos,
    pub(crate) reason: FailsafeReason,
}
impl Failsafe {
    pub fn init_path(path: PathBuf) {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir).unwrap_or_else(|err| {
                panic!("failed creating failsafe directory {}: {err}", dir.display())
            });
        }
        FAILSAFE_PATH.set(path).expect("failsafe path already initialised");
    }

    #[cfg_attr(feature = "test_validator", allow(dead_code))]
    pub(crate) fn write_no_schedule() {
        Self { timestamp: Nanos::now(), reason: FailsafeReason::NoScheduled }.write();
    }
    pub fn remove() {
        if let Err(err) = fs::remove_file(Self::path()) {
            if err.kind() != ErrorKind::NotFound {
                error!(?err, "failed removing failsafe");
            }
        }
    }
    pub fn read() -> Option<Self> {
        let file = match fs::read(Self::path()) {
            Ok(file) => file,
            Err(err) => {
                if err.kind() != ErrorKind::NotFound {
                    error!(?err, "Failed reading Failsafe file!");
                }
                return None;
            }
        };
        match from_slice::<Self>(&file) {
            Ok(val) => Some(val),
            Err(err) => {
                error!(?err, "Failed parsing failsafe");
                None
            }
        }
    }
    #[cfg_attr(feature = "test_validator", allow(dead_code))]
    fn write(self) {
        let serialized = match to_vec_pretty(&self) {
            Ok(ser) => ser,
            Err(err) => {
                error!(?err, "Failed serializing failsafe info!");
                return;
            }
        };
        if let Err(err) = fs::write(Self::path(), serialized) {
            error!(?err, "failed writing failsafe");
        }
    }
    pub fn path() -> PathBuf {
        FAILSAFE_PATH.get().expect("failsafe path not initialised").clone()
    }
}

#[allow(nonstandard_style)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum StopCodes {
    CONTINUE = 0,
    SIGTERM = signal_hook::consts::SIGTERM as usize,
    SIGINT = signal_hook::consts::SIGINT as usize,
    SIGQUIT = signal_hook::consts::SIGQUIT as usize,
    AGAVE_NO_PROGRESS = 128,
    AGAVE_IDENTITY_MISMATCH = 129,
    RELAY_DISCONNECTED = 130,
    UNKNOWN = 255,
}

impl StopCodes {
    /// Sets `code` unless a stop is already pending, so a signal is never
    /// overwritten.
    pub(crate) fn request(flag: &AtomicUsize, code: Self) {
        let _ = flag.compare_exchange(
            Self::CONTINUE as usize,
            code as usize,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }

    pub fn poll(flag: &AtomicUsize) -> Option<Self> {
        match Self::from(flag.load(Ordering::Relaxed)) {
            Self::CONTINUE => None,
            code => Some(code),
        }
    }

    pub fn running(flag: &AtomicUsize) -> bool {
        Self::poll(flag).is_none()
    }
}

impl From<usize> for StopCodes {
    fn from(value: usize) -> Self {
        match value {
            x if x == Self::CONTINUE as usize => Self::CONTINUE,
            x if x == Self::SIGTERM as usize => Self::SIGTERM,
            x if x == Self::SIGINT as usize => Self::SIGINT,
            x if x == Self::SIGQUIT as usize => Self::SIGQUIT,
            x if x == Self::AGAVE_NO_PROGRESS as usize => Self::AGAVE_NO_PROGRESS,
            x if x == Self::AGAVE_IDENTITY_MISMATCH as usize => Self::AGAVE_IDENTITY_MISMATCH,
            x if x == Self::RELAY_DISCONNECTED as usize => Self::RELAY_DISCONNECTED,
            _ => Self::UNKNOWN,
        }
    }
}

#[test]
fn request_never_overwrites_a_pending_stop() {
    let flag = AtomicUsize::new(0);
    StopCodes::request(&flag, StopCodes::SIGTERM);
    StopCodes::request(&flag, StopCodes::AGAVE_NO_PROGRESS);
    assert_eq!(StopCodes::poll(&flag), Some(StopCodes::SIGTERM));
}
