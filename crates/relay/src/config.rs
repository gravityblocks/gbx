use std::{
    fs::{File, OpenOptions},
    io::{ErrorKind, Read as _, Write as _},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    str::FromStr,
    sync::Arc,
};

use flux::utils::ArrayStr;
use flux_network::tls::{
    ClientConfig, ServerConfig,
    rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
pub use gbx_common::registry::{
    ConnectorConfig, Registry, TpuReceiverConfig, ValidatorTpuReceiver,
};
use gbx_common::{
    AlertWebhook, LoggingConfig, SecretString, env_string, load_config, rpc::RpcEndpoint,
};
use gbx_types::builder::messages::BuilderId;
use rand::RngExt as _;
use serde::{Deserialize, Serialize};
use serde_with::{DeserializeFromStr, DisplayFromStr, serde_as};
use solana_address::Address;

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
    #[serde(default, deserialize_with = "deserialize_clickhouse")]
    pub clickhouse: Vec<ClickhouseConfig>,
    /// Resolved against the config file's directory on load.
    pub(crate) validators_path: PathBuf,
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

    /// Host, native port, and database, without credentials or query
    /// parameters, for logs and metrics.
    pub fn target(&self) -> String {
        let host = reqwest::Url::parse(&self.url)
            .ok()
            .and_then(|url| url.host_str().map(str::to_owned))
            .unwrap_or_else(|| self.url.clone());
        format!("{host}:{}/{}", self.native_port, self.database)
    }
}

impl Config {
    pub fn load(path: &str) -> Self {
        let mut config: Self = load_config(path);
        config.validators_path = Path::new(path).with_file_name(&config.validators_path);
        (config.tpu_receivers, config.connectors) =
            Registry::load(&config.validators_path).into_parts();
        config
    }

    pub(crate) fn registry(&self) -> Registry {
        Registry::new(self.tpu_receivers.clone(), self.connectors.clone())
            .expect("validated at load")
    }

    pub fn take_rpc_endpoint(&mut self) -> eyre::Result<RpcEndpoint> {
        RpcEndpoint::new(&self.rpc_url, self.rpc_api_key.take()).map_err(|err| eyre::eyre!(err))
    }

    pub fn take_webhook_url(&mut self) -> Option<AlertWebhook> {
        self.webhook_url.take()
    }

    /// Replaces each `ClickHouse` password and the block engine's Postgres
    /// password written `vault:<name>` with that Vault secret.
    pub fn read_vault_secrets(&mut self) -> eyre::Result<()> {
        for ch in &mut self.clickhouse {
            if let Some(name) =
                ch.password.as_deref().and_then(|p| p.strip_prefix(crate::vault::PREFIX))
            {
                ch.password = Some(crate::vault::secret(name)?);
            }
        }
        if let Some(pg) = self.block_engine.as_mut().map(|engine| &mut engine.postgres) &&
            let Some(name) =
                pg.password.as_ref().and_then(|p| p.expose().strip_prefix(crate::vault::PREFIX))
        {
            pg.password = Some(SecretString::new(crate::vault::secret(name)?));
        }
        Ok(())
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
    #[serde(skip_serializing)]
    tls_ca_path: Option<PathBuf>,
}

impl PostgresConfig {
    pub(crate) fn load_tls_config(&self) -> Option<Arc<ClientConfig>> {
        let path = self.tls_ca_path.as_ref()?;
        let mut roots = rustls::RootCertStore::empty();
        let certs: Vec<_> = CertificateDer::pem_file_iter(path)
            .and_then(Iterator::collect)
            .unwrap_or_else(|e| panic!("reading Postgres CA bundle {}: {e}", path.display()));
        for cert in certs {
            roots.add(cert).unwrap_or_else(|e| {
                panic!("invalid Postgres CA certificate in {}: {e}", path.display())
            });
        }
        assert!(!roots.is_empty(), "no certificates in Postgres CA bundle {}", path.display());
        let config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("aws-lc-rs supports standard TLS")
        .with_root_certificates(roots)
        .with_no_client_auth();
        Some(Arc::new(config))
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct GrpcTlsConfig {
    addr: SocketAddr,
    cert_path: PathBuf,
    key_path: PathBuf,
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
        for (index, ch) in self.clickhouse.iter().enumerate() {
            let target = ch.target();
            eyre::ensure!(
                !self.clickhouse[..index].iter().any(|prev| prev.target() == target),
                "duplicate ClickHouse target: {target}"
            );
        }
        eyre::ensure!(
            self.preconf_addrs.is_empty() || self.block_engine.is_some(),
            "preconf_addrs requires [block_engine]: its tile sends the preconfirmations"
        );
        if let Some(engine) = &self.block_engine {
            eyre::ensure!(
                engine.postgres.tls_ca_path.is_none() || engine.postgres.tls_server_name.is_some(),
                "block_engine.postgres.tls_ca_path requires tls_server_name"
            );
        }
        for (index, dest) in self.preconf_addrs.iter().enumerate() {
            eyre::ensure!(
                self.preconf_addrs[..index].iter().all(|other| other.addr != dest.addr),
                "duplicate preconf_addrs entry: {}",
                dest.addr
            );
        }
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

/// Accepts either `[clickhouse]` or `[[clickhouse]]` without buffering, keeping
/// strict unknown-field and path diagnostics intact.
fn deserialize_clickhouse<'de, D>(deserializer: D) -> Result<Vec<ClickhouseConfig>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::{
        MapAccess, SeqAccess, Visitor,
        value::{MapAccessDeserializer, SeqAccessDeserializer},
    };

    struct ClickhouseVisitor;

    impl<'de> Visitor<'de> for ClickhouseVisitor {
        type Value = Vec<ClickhouseConfig>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a ClickHouse config table or list of tables")
        }

        fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            ClickhouseConfig::deserialize(MapAccessDeserializer::new(map))
                .map(|single| vec![single])
        }

        fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            Vec::deserialize(SeqAccessDeserializer::new(seq))
        }
    }

    deserializer.deserialize_any(ClickhouseVisitor)
}
