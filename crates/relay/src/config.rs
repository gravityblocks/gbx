use std::{
    fs::{File, OpenOptions},
    io::{ErrorKind, Read as _, Write as _},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
};

use flux::{timing::Duration, utils::ArrayStr};
use flux_network::tls::{
    ServerConfig,
    rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use gbx_common::{
    AlertWebhook, LoggingConfig, SecretString, env_string, load_config, rpc::RpcEndpoint,
};
use gbx_types::{builder::messages::BuilderId, tpu_receiver::MAX_TPU_RECEIVER_PORTS};
use rand::RngExt as _;
use serde::{Deserialize, Serialize};
use serde_with::{DeserializeFromStr, DisplayFromStr, serde_as};
use solana_address::Address;

use crate::sequencer::MAX_ROUND_DURATION;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Config {
    pub instance_id: String,
    pub network_core: usize,
    pub data_gatherer_core: usize,
    pub connector_listen_addr: SocketAddr,
    /// Optional Discord or Slack webhook; when set, panics are reported to it.
    #[serde(default, with = "env_string")]
    webhook_url: Option<AlertWebhook>,
    rpc_url: String,
    #[serde(default, with = "env_string")]
    rpc_api_key: Option<SecretString>,
    pub(crate) shred_receiver_addresses: Vec<SocketAddr>,
    #[serde(default)]
    pub(crate) shred_retransmit_receiver_addresses: Vec<SocketAddr>,
    pub(crate) shredstream_addr: SocketAddr,
    #[serde(default)]
    pub block_engine: Option<BlockEngineConfig>,
    /// Where to send preconfirmations of dispatched mini-blocks, if anywhere.
    #[serde(default)]
    pub(crate) preconf_addrs: Vec<PreconfDestination>,
    pub logging: LoggingConfig,
    #[serde(default)]
    pub clickhouse: Option<ClickhouseConfig>,
    validators_path: PathBuf,
    #[serde(skip_deserializing)]
    pub connectors: Vec<ConnectorConfig>,
    #[serde(skip_deserializing)]
    pub(crate) tpu_receivers: Vec<TpuReceiverConfig>,
    /// Share of `max_block_cost` the first round of a slot gets on top of
    /// the even split; see `Pacing::round_cost_budget`.
    pub(crate) cost_pacer_intercept: f64,
    pub builders: Vec<BuilderConfig>,
    #[serde(default)]
    pub(crate) market_tick: Option<MarketTickConfig>,
    #[serde(default)]
    pub(crate) jito_block_engines: Vec<String>,
    #[serde(default = "default_metrics_port")]
    pub(crate) metrics_port: u16,
    #[serde(default = "default_admin_listen_ip")]
    pub(crate) admin_listen_ip: IpAddr,
    #[serde(default = "default_admin_port")]
    pub(crate) admin_port: u16,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct PreconfDestination {
    pub(crate) distributor_id: DistributorId,
    pub(crate) addr: SocketAddr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, DeserializeFromStr, Serialize)]
pub(crate) struct DistributorId(ArrayStr<40>);

impl FromStr for DistributorId {
    type Err = &'static str;

    fn from_str(id: &str) -> Result<Self, Self::Err> {
        let mut bytes = id.bytes();
        if !bytes.next().is_some_and(|b| b.is_ascii_lowercase()) ||
            !bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err("distributor_id must match [a-z][a-z0-9_]{0,39}");
        }
        ArrayStr::try_from(id).map(Self).map_err(|_| "distributor_id exceeds 40 characters")
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct MarketTickConfig {
    pub(crate) keypair_path: PathBuf,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClickhouseConfig {
    // http only, native protocol doesn't support tls
    pub(crate) url: String,
    pub database: String,
    pub(crate) user: String,
    #[serde(default = "default_clickhouse_native_port")]
    pub(crate) native_port: u16,
    #[serde(default = "default_clickhouse_connections")]
    pub(crate) connections: usize,
    #[serde(default, with = "gbx_common::env_string", skip_serializing)]
    pub(crate) password: Option<String>,
}

fn default_clickhouse_native_port() -> u16 {
    9000
}

fn default_clickhouse_connections() -> usize {
    8
}

impl ClickhouseConfig {
    pub fn client(&self) -> clickhouse::Client {
        let mut client = clickhouse::Client::default()
            .with_url(&self.url)
            .with_database(&self.database)
            .with_user(&self.user);
        if let Some(password) = &self.password {
            client = client.with_password(password);
        }
        client
    }
}

impl Config {
    pub fn load(path: &str) -> Self {
        let mut config: Self = load_config(path);
        // TODO: reload the registry when it changes, so adding a validator
        // needs no restart.
        let registry = Registry::load(&Path::new(path).with_file_name(&config.validators_path));
        config.connectors = registry.validators;
        config.tpu_receivers = registry.tpu_receivers;
        config
    }

    pub fn take_rpc_endpoint(&mut self) -> eyre::Result<RpcEndpoint> {
        RpcEndpoint::new(&self.rpc_url, self.rpc_api_key.take()).map_err(|err| eyre::eyre!(err))
    }

    pub fn take_webhook_url(&mut self) -> Option<AlertWebhook> {
        self.webhook_url.take()
    }

    pub fn admin_listen_addr(&self) -> SocketAddr {
        SocketAddr::new(self.admin_listen_ip, self.admin_port)
    }

    /// Metrics are unauthenticated, so they share the admin server's IP.
    pub fn metrics_listen_addr(&self) -> SocketAddr {
        SocketAddr::new(self.admin_listen_ip, self.metrics_port)
    }
}

fn default_metrics_port() -> u16 {
    9090
}

fn default_admin_port() -> u16 {
    9093
}

fn default_admin_listen_ip() -> IpAddr {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BlockEngineConfig {
    pub(crate) postgres: PostgresConfig,
    /// Core the block engine tile is pinned to.
    pub core: usize,
    /// Plaintext gRPC address for the `searcher.SearcherService` API.
    pub(crate) listen_addr: SocketAddr,
    /// Optional TLS listener serving the same gRPC API.
    #[serde(default)]
    grpc_tls: Option<GrpcTlsConfig>,
    /// A file of 32 or more secret random bytes, which searchers' challenges
    /// and tokens are signed with. Written with a new random secret if missing.
    auth_key_path: PathBuf,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct PostgresConfig {
    pub(crate) addr: SocketAddr,
    pub(crate) database: String,
    #[serde(skip_serializing)]
    pub(crate) user: String,
    #[serde(default, with = "env_string", skip_serializing)]
    pub(crate) password: Option<SecretString>,
    /// When set, require TLS and verify the server certificate against this
    /// name.
    pub(crate) tls_server_name: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct GrpcTlsConfig {
    addr: SocketAddr,
    cert_path: PathBuf,
    key_path: PathBuf,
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

#[serde_as]
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AuctionPolicy {
    #[default]
    All,
    None,
    Validators(#[serde_as(as = "Vec<DisplayFromStr>")] Vec<Address>),
}

impl AuctionPolicy {
    #[must_use]
    #[inline]
    pub(crate) fn accepts(&self, validator: &Address) -> bool {
        match self {
            Self::All => true,
            Self::None => false,
            Self::Validators(validators) => validators.contains(validator),
        }
    }

    fn validate(&self, configured_validators: &[Address]) -> eyre::Result<()> {
        let Self::Validators(validators) = self else {
            return Ok(());
        };
        eyre::ensure!(!validators.is_empty(), "auction validator list is empty");
        for (index, validator) in validators.iter().enumerate() {
            eyre::ensure!(
                !validators[..index].contains(validator),
                "duplicate auction validator identity: {validator}"
            );
            eyre::ensure!(
                configured_validators.contains(validator),
                "unknown auction validator identity: {validator}"
            );
        }
        Ok(())
    }
}

#[serde_as]
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ConnectorConfig {
    #[serde_as(as = "DisplayFromStr")]
    pub identity: Address,
    /// Count Jito tips in `MiniBlockV2` at this weight / 10000, overriding the
    /// connector's own `jito_tip_weight_bps`.
    #[serde(default)]
    pub(crate) jito_tip_weight_bps: Option<u16>,
    #[serde(rename = "round_duration_ms", with = "duration_ms")]
    pub(crate) round_duration: Duration,
    /// How long each round of the first slot of this leader's windows runs,
    /// in place of `round_duration_ms`. Alpenglow shortens that slot.
    #[serde(default, rename = "first_slot_round_duration_ms", with = "option_duration_ms")]
    pub(crate) first_slot_round_duration: Option<Duration>,
    /// Whether this leader's dispatched mini-blocks go unpreconfirmed.
    #[serde(default)]
    pub(crate) disable_preconfs: bool,
    /// Whether this leader's connector takes `MiniBlockGraphIncrement`s: a
    /// tail graph whose link extends the graphs already sent to it goes with
    /// that link. Other graphs, and all graphs to other connectors, go as plain
    /// `MiniBlockGraph`s.
    #[serde(default)]
    pub(crate) graph_increments: bool,
    /// Unset: senders reach the validator's own TPU.
    #[serde(default)]
    pub(crate) tpu_receiver: Option<ValidatorTpuReceiver>,
    #[serde(default)]
    pub(crate) use_jito_receiver: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct ValidatorTpuReceiver {
    /// Never reuse one: senders cache the address, so another validator on
    /// it would be attributed their transactions. A freed index is safe only
    /// once no sender has used it for a day.
    pub(crate) port_index: u16,
    /// The receiver `id` to advertise while it is up.
    pub(crate) home: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct TpuReceiverConfig {
    pub(crate) id: String,
    /// where relays connect over TCP and UDP.
    pub(crate) addr: SocketAddr,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct Registry {
    #[serde(default)]
    pub(crate) tpu_receivers: Vec<TpuReceiverConfig>,
    #[serde(default)]
    pub(crate) validators: Vec<ConnectorConfig>,
}

impl Registry {
    pub(crate) fn load(path: &Path) -> Self {
        let path = path.to_str().expect("registry path is UTF-8");
        let registry: Self = load_config(path);
        registry.validate().unwrap_or_else(|error| panic!("invalid registry at {path}: {error}"));
        registry
    }

    fn validate(&self) -> eyre::Result<()> {
        for (index, receiver) in self.tpu_receivers.iter().enumerate() {
            eyre::ensure!(
                self.tpu_receivers[..index]
                    .iter()
                    .all(|other| other.id != receiver.id && other.addr != receiver.addr),
                "TPU receiver {}: duplicate id or addr",
                receiver.id
            );
        }
        for (index, validator) in self.validators.iter().enumerate() {
            let identity = validator.identity;
            eyre::ensure!(
                self.validators[..index].iter().all(|other| other.identity != identity),
                "duplicate validator: {identity}"
            );
            let Some(tpu) = &validator.tpu_receiver else { continue };
            let port_index = tpu.port_index;
            eyre::ensure!(
                port_index < MAX_TPU_RECEIVER_PORTS,
                "validator {identity}: port_index must be under {MAX_TPU_RECEIVER_PORTS}"
            );
            eyre::ensure!(
                self.validators[..index].iter().all(|other| other
                    .tpu_receiver
                    .as_ref()
                    .map(|t| t.port_index) !=
                    Some(port_index)),
                "validator {identity}: port_index {port_index} is taken"
            );
            eyre::ensure!(
                self.tpu_receivers.iter().any(|receiver| receiver.id == tpu.home),
                "validator {identity}: unknown TPU receiver {}",
                tpu.home
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct BuilderConfig {
    pub addr: SocketAddr,
    /// Instance id this builder must present in its handshake.
    #[serde(with = "builder_id_str")]
    pub builder_id: BuilderId,
    #[serde(default)]
    pub auction: AuctionPolicy,
}

impl Config {
    pub fn validate(&self) -> eyre::Result<()> {
        eyre::ensure!(
            (0.0..=1.0).contains(&self.cost_pacer_intercept),
            "cost_pacer_intercept must be within 0..=1"
        );
        eyre::ensure!(
            !self.admin_listen_ip.is_unspecified(),
            "admin_listen_ip must not be an unspecified address"
        );
        eyre::ensure!(
            self.preconf_addrs.is_empty() || self.block_engine.is_some(),
            "preconf_addrs requires [block_engine]: its tile sends the preconfirmations"
        );
        for (index, dest) in self.preconf_addrs.iter().enumerate() {
            eyre::ensure!(
                self.preconf_addrs[..index].iter().all(|other| other.addr != dest.addr),
                "duplicate preconf_addrs entry: {}",
                dest.addr
            );
        }
        for connector in &self.connectors {
            eyre::ensure!(
                (Duration::from_millis(10)..=Duration::from(MAX_ROUND_DURATION))
                    .contains(&connector.round_duration),
                "connector {}: round_duration_ms must be between 10 and {} inclusive",
                connector.identity,
                MAX_ROUND_DURATION.as_millis(),
            );
            eyre::ensure!(
                connector.first_slot_round_duration.is_none_or(|duration| {
                    (Duration::from_millis(10)..=Duration::from(MAX_ROUND_DURATION))
                        .contains(&duration)
                }),
                "connector {}: first_slot_round_duration_ms must be between 10 and {} inclusive",
                connector.identity,
                MAX_ROUND_DURATION.as_millis(),
            );
            eyre::ensure!(
                connector.jito_tip_weight_bps.is_none_or(|weight| weight <= 10_000),
                "connector {}: jito_tip_weight_bps exceeds 10000",
                connector.identity
            );
        }
        eyre::ensure!(
            !self.connectors.iter().any(|c| c.use_jito_receiver) ||
                !self.jito_block_engines.is_empty(),
            "use_jito_receiver needs jito_block_engines"
        );
        for (index, host) in self.jito_block_engines.iter().enumerate() {
            eyre::ensure!(
                !self.jito_block_engines[..index].contains(host),
                "duplicate Jito block engine: {host}"
            );
        }
        let validators =
            self.connectors.iter().map(|connector| connector.identity).collect::<Vec<_>>();
        for builder in &self.builders {
            builder
                .auction
                .validate(&validators)
                .map_err(|error| eyre::eyre!("builder {}: {error}", builder.builder_id))?;
        }
        Ok(())
    }
}

impl BlockEngineConfig {
    /// The TLS listener's address and config; gRPC requires ALPN `h2`.
    pub(crate) fn load_grpc_tls(&self) -> Option<(SocketAddr, Arc<ServerConfig>)> {
        self.grpc_tls.as_ref().map(|tls| {
            let certs = CertificateDer::pem_file_iter(&tls.cert_path)
                .and_then(Iterator::collect)
                .unwrap_or_else(|e| panic!("reading TLS cert {}: {e}", tls.cert_path.display()));
            let key = PrivateKeyDer::from_pem_file(&tls.key_path)
                .unwrap_or_else(|e| panic!("reading TLS key {}: {e}", tls.key_path.display()));
            let mut config = ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("aws-lc-rs supports standard TLS")
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .expect("invalid TLS cert or key");
            config.alpn_protocols = vec![b"h2".to_vec()];
            (tls.addr, Arc::new(config))
        })
    }

    /// Reads the auth secret from `auth_key_path`, or writes a new random one
    /// there if the file is missing. Refuses a file with any group or other
    /// permission.
    pub(crate) fn load_or_create_auth_key(&self) -> Vec<u8> {
        let path = &self.auth_key_path;
        let read = File::open(path).and_then(|mut file| {
            let mode = file.metadata()?.permissions().mode();
            assert_eq!(mode & 0o077, 0, "auth_key_path {}: open to other users", path.display());
            let mut secret = Vec::new();
            file.read_to_end(&mut secret)?;
            Ok(secret)
        });
        match read {
            Ok(secret) => {
                assert!(
                    32 <= secret.len(),
                    "auth_key_path {}: fewer than 32 bytes",
                    path.display()
                );
                secret
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                let secret = rand::rng().random::<[u8; 32]>().to_vec();
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(path)
                    .and_then(|mut file| file.write_all(&secret))
                    .unwrap_or_else(|err| {
                        panic!("writing auth_key_path {}: {err}", path.display())
                    });
                tracing::info!(path = %path.display(), "auth_key_path missing: wrote a new key");
                secret
            }
            Err(err) => panic!("reading auth_key_path {}: {err}", path.display()),
        }
    }
}

mod builder_id_str {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    use super::BuilderId;

    pub(super) fn serialize<S: Serializer>(id: &BuilderId, ser: S) -> Result<S::Ok, S::Error> {
        ser.serialize_str(id)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<BuilderId, D::Error> {
        let s = String::deserialize(de)?;
        BuilderId::try_from(s.as_str()).map_err(Error::custom)
    }
}
