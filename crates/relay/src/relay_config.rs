//! Dynamic relay settings and regional validator membership read from Postgres,
//! persisted atomically to a local cache for restarts during DB outages.
//!
//! Kept separate from `permissions.rs` so an invalid settings override never
//! blocks searcher or preconfirmation permission updates.

use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write as _,
    os::unix::fs::OpenOptionsExt as _,
    path::{Path, PathBuf},
};

use flux::timing::{Duration, Instant};
use flux_network::{NetworkCore, NetworkEvent};
use flux_postgres::Output;
use gbx_common::registry::validate_connector;
use rand::RngExt as _;
use rustc_hash::FxHashSet;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use solana_address::Address;
use tracing::{error, info, warn};

use crate::{
    config::{Config, ConnectorConfig, PostgresConfig, TpuReceiverConfig, ValidatorTpuReceiver},
    permissions::{PostgresPoller, parse},
    registry::{ConfigPublisher, RelayConfigUpdate},
};

const CACHE_SCHEMA_VERSION: u32 = 1;
const DEFAULT_ROUND_DURATION_MS: u64 = 50;

/// On-disk snapshot persisted after each accepted Postgres update.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CachedRelayConfig {
    schema_version: u32,
    instance_id: String,
    region: String,
    #[serde(default)]
    pub(crate) cost_pacer_intercept: Option<f64>,
    pub(crate) validators: Vec<ConnectorConfig>,
}

#[derive(Debug, Deserialize)]
struct DynamicRelaySettings {
    #[serde(default)]
    cost_pacer_intercept: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct DynamicValidatorSettings {
    #[serde(default = "default_round_duration_ms")]
    round_duration_ms: u64,
    #[serde(default)]
    first_slot_round_duration_ms: Option<u64>,
    #[serde(default)]
    jito_tip_weight_bps: Option<u16>,
    #[serde(default)]
    disable_preconfs: bool,
}

const fn default_round_duration_ms() -> u64 {
    DEFAULT_ROUND_DURATION_MS
}

pub(crate) fn valid_region(region: &str) -> bool {
    let mut bytes = region.bytes();
    bytes.next().is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit()) &&
        region.len() <= 40 &&
        bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

pub(crate) fn valid_instance_id(id: &str) -> bool {
    let mut bytes = id.bytes();
    bytes.next().is_some_and(|b| b.is_ascii_alphanumeric()) &&
        id.len() <= 80 &&
        bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/'))
}

fn build_query(region: &str, instance_id: &str) -> String {
    assert!(valid_region(region), "validated at startup");
    assert!(valid_instance_id(instance_id), "validated at startup");
    format!(
        "SELECT 'region_settings' AS kind, change_id::text AS id, NULL::smallint AS port_index, \
                NULL::text AS tpu_home, settings, validator_defaults \
         FROM config.region_settings_current WHERE region = '{region}' \
         UNION ALL \
         SELECT 'relay_settings', change_id::text, NULL, NULL, settings, validator_defaults \
         FROM config.relay_settings_current WHERE instance_id = '{instance_id}' \
         UNION ALL \
         SELECT 'validator', identity_pubkey, port_index, tpu_home, settings, NULL::jsonb \
         FROM config.relay_validators_current WHERE region = '{region}' \
         ORDER BY kind, id"
    )
}

pub(crate) fn load_cache(
    path: &Path,
    instance_id: &str,
    region: &str,
    tpu_receivers: &[TpuReceiverConfig],
) -> Option<CachedRelayConfig> {
    let raw = match fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return None,
        Err(err) => {
            warn!(%err, path = %path.display(), "failed reading relay config cache");
            return None;
        }
    };
    let mut cached: CachedRelayConfig = serde_json::from_str(&raw)
        .inspect_err(
            |err| warn!(%err, path = %path.display(), "ignoring corrupt relay config cache"),
        )
        .ok()?;
    if cached.schema_version != CACHE_SCHEMA_VERSION ||
        cached.instance_id != instance_id ||
        cached.region != region ||
        cached.cost_pacer_intercept.is_some_and(|v| !(0.0..=1.0).contains(&v))
    {
        warn!(path = %path.display(), "ignoring mismatched or invalid relay config cache");
        return None;
    }
    let mut seen_ids = FxHashSet::default();
    let mut seen_ports = FxHashSet::default();
    cached.validators.retain(|v| {
        if !seen_ids.insert(v.identity) ||
            validate_connector(v, tpu_receivers).is_err() ||
            v.tpu_receiver.as_ref().is_some_and(|t| !seen_ports.insert(t.port_index))
        {
            warn!(identity = %v.identity, "dropping invalid validator from config cache");
            return false;
        }
        true
    });
    info!(
        path = %path.display(),
        validators = cached.validators.len(),
        "loaded dynamic relay config from cache"
    );
    Some(cached)
}

fn save_cache(path: &Path, snapshot: &CachedRelayConfig) -> std::io::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(format!(".{}.{:016x}.tmp", std::process::id(), rand::rng().random::<u64>()));
    save_cache_via(path, Path::new(&tmp), snapshot)
}

fn save_cache_via(path: &Path, tmp: &Path, snapshot: &CachedRelayConfig) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let encoded = serde_json::to_vec_pretty(snapshot).map_err(std::io::Error::other)?;
    let mut file = OpenOptions::new().write(true).create_new(true).mode(0o600).open(tmp)?;
    let result = file
        .write_all(&encoded)
        .and_then(|()| file.sync_all())
        .and_then(|()| fs::rename(tmp, path));
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result
}

fn parse_json_object(bytes: Option<&[u8]>) -> Result<Map<String, Value>, String> {
    let Some(bytes) = bytes else { return Ok(Map::new()) };
    match serde_json::from_slice::<Value>(bytes) {
        Ok(Value::Object(map)) => Ok(map),
        Ok(_) => Err("expected JSON object".into()),
        Err(err) => Err(err.to_string()),
    }
}

fn decode_validator(
    identity: Address,
    row: &[Option<Vec<u8>>],
    defaults: &Map<String, Value>,
    tpu_receivers: &[TpuReceiverConfig],
    used_ports: &FxHashSet<u16>,
) -> Result<ConnectorConfig, String> {
    let [_, _, port_bytes, home_bytes, settings_bytes, _] = row else {
        return Err("unexpected row shape".into());
    };
    let port_index = match port_bytes.as_deref() {
        None => None,
        Some(b) => Some(parse::<u16>(b).ok_or("invalid port_index")?),
    };
    let tpu_home = match home_bytes.as_deref() {
        None => None,
        Some(b) => Some(std::str::from_utf8(b).map_err(|_| "invalid utf8 tpu_home")?.to_owned()),
    };
    let tpu_receiver = match (tpu_home, port_index) {
        (None, _) => None,
        (Some(home), Some(port_index)) => Some(ValidatorTpuReceiver { port_index, home }),
        (Some(home), None) => return Err(format!("tpu_home {home} has no port_index")),
    };

    let mut merged = defaults.clone();
    merged.extend(parse_json_object(settings_bytes.as_deref())?);
    let s: DynamicValidatorSettings =
        serde_json::from_value(Value::Object(merged)).map_err(|err| err.to_string())?;
    let cfg = ConnectorConfig {
        identity,
        jito_tip_weight_bps: s.jito_tip_weight_bps,
        round_duration: Duration::from_millis(s.round_duration_ms),
        first_slot_round_duration: s.first_slot_round_duration_ms.map(Duration::from_millis),
        disable_preconfs: s.disable_preconfs,
        tpu_receiver,
    };

    if let Some(tpu) = &cfg.tpu_receiver &&
        used_ports.contains(&tpu.port_index)
    {
        return Err(format!("duplicate port_index {} in snapshot", tpu.port_index));
    }
    validate_connector(&cfg, tpu_receivers).map_err(|err| err.to_string())?;
    Ok(cfg)
}

struct DecodedSnapshot {
    cost_pacer_intercept: f64,
    cost_pacer_intercept_override: Option<f64>,
    validators: BTreeMap<Address, ConnectorConfig>,
}

/// Decodes the `UNION ALL` Postgres output, applying per-validator validation
/// so one bad validator override keeps its last valid config without blocking
/// unrelated validators.
fn decode_snapshot(
    output: &Output,
    base_intercept: f64,
    current_intercept: f64,
    current_intercept_override: Option<f64>,
    tpu_receivers: &[TpuReceiverConfig],
    previous: &BTreeMap<Address, ConnectorConfig>,
) -> Option<DecodedSnapshot> {
    if output.tag.strip_prefix("SELECT ")?.parse::<usize>().ok()? != output.rows.len() {
        return None;
    }

    let mut region_settings = Map::new();
    let mut region_defaults = Map::new();
    let mut relay_settings = Map::new();
    let mut relay_defaults = Map::new();
    let (mut seen_region, mut seen_relay) = (false, false);

    // Pass 1: validate row shapes and extract region/instance settings.
    for row in &output.rows {
        let [Some(kind), Some(_), _, _, settings, defaults] = row.as_slice() else {
            return None;
        };
        match kind.as_slice() {
            b"region_settings" if !seen_region => {
                seen_region = true;
                region_settings = parse_json_object(settings.as_deref())
                    .inspect_err(|err| error!(%err, "invalid region settings"))
                    .ok()?;
                region_defaults = parse_json_object(defaults.as_deref())
                    .inspect_err(|err| error!(%err, "invalid region validator_defaults"))
                    .ok()?;
            }
            b"relay_settings" if !seen_relay => {
                seen_relay = true;
                relay_settings = parse_json_object(settings.as_deref())
                    .inspect_err(|err| error!(%err, "invalid relay settings"))
                    .ok()?;
                relay_defaults = parse_json_object(defaults.as_deref())
                    .inspect_err(|err| error!(%err, "invalid relay validator_defaults"))
                    .ok()?;
            }
            b"validator" => {}
            _ => return None,
        }
    }

    // Layer relay-wide settings: static TOML → region → instance.
    region_settings.extend(relay_settings);
    let (cost_pacer_intercept, cost_pacer_intercept_override) =
        match serde_json::from_value::<DynamicRelaySettings>(Value::Object(region_settings)) {
            Ok(parsed) => {
                let candidate = parsed.cost_pacer_intercept.unwrap_or(base_intercept);
                if (0.0..=1.0).contains(&candidate) {
                    (candidate, parsed.cost_pacer_intercept)
                } else {
                    error!(candidate, "cost_pacer_intercept out of 0..=1; keeping previous value");
                    (current_intercept, current_intercept_override)
                }
            }
            Err(err) => {
                error!(%err, "invalid dynamic relay settings; keeping previous value");
                (current_intercept, current_intercept_override)
            }
        };

    // Layer base validator defaults: region → instance.
    region_defaults.extend(relay_defaults);

    // Pass 2: decode each validator row with per-validator fallback.
    let mut validators = BTreeMap::new();
    let mut used_ports = FxHashSet::default();
    for row in &output.rows {
        let [Some(kind), Some(id), ..] = row.as_slice() else {
            continue;
        };
        if kind.as_slice() != b"validator" {
            continue;
        }
        let Some(identity) = parse::<Address>(id) else {
            error!("invalid validator identity pubkey in relay_validators_current");
            continue;
        };
        if validators.contains_key(&identity) {
            error!(%identity, "duplicate validator in relay_validators_current; skipping");
            continue;
        }
        let cfg =
            match decode_validator(identity, row, &region_defaults, tpu_receivers, &used_ports) {
                Ok(cfg) => cfg,
                Err(err) => {
                    error!(%identity, %err, "invalid dynamic validator config; keeping previous");
                    let Some(prev) = previous.get(&identity) else { continue };
                    prev.clone()
                }
            };
        if let Some(tpu) = &cfg.tpu_receiver &&
            !used_ports.insert(tpu.port_index)
        {
            error!(%identity, port_index = tpu.port_index, "previous validator port already in use");
            return None;
        }
        validators.insert(identity, cfg);
    }

    Some(DecodedSnapshot { cost_pacer_intercept, cost_pacer_intercept_override, validators })
}

/// Polls Postgres for regional relay settings and approved validators.
pub(crate) struct RelayConfigReader {
    poller: PostgresPoller,
    instance_id: String,
    region: String,
    cache_path: PathBuf,
    tpu_receivers: Vec<TpuReceiverConfig>,
    base_cost_pacer_intercept: f64,
    current_cost_pacer_intercept: f64,
    current_cost_pacer_intercept_override: Option<f64>,
    /// Currently active (enabled) validators in this relay.
    active: BTreeMap<Address, ConnectorConfig>,
    /// Disabled validators keep their connector indices in both tiles.
    known_identities: FxHashSet<Address>,
    publisher: ConfigPublisher,
}

impl RelayConfigReader {
    pub(crate) fn new(
        net: &mut NetworkCore,
        pg: &PostgresConfig,
        config: &Config,
        publisher: ConfigPublisher,
    ) -> Self {
        let region = config.region.clone().expect("RelayConfigReader requires region");
        let cache_path = config.cache_path.clone().expect("RelayConfigReader requires cache_path");
        let query = build_query(&region, &config.instance_id);
        let active: BTreeMap<_, _> =
            config.connectors.iter().map(|c| (c.identity, c.clone())).collect();
        Self {
            poller: PostgresPoller::new(net, pg, query, "relay dynamic config"),
            instance_id: config.instance_id.clone(),
            region,
            cache_path,
            tpu_receivers: config.tpu_receivers.clone(),
            base_cost_pacer_intercept: config.static_cost_pacer_intercept,
            current_cost_pacer_intercept: config.cost_pacer_intercept,
            current_cost_pacer_intercept_override: config.cached_cost_pacer_intercept,
            known_identities: active.keys().copied().collect(),
            active,
            publisher,
        }
    }

    pub(crate) fn on_event(&mut self, event: &NetworkEvent<'_>) -> bool {
        self.poller.on_event(event)
    }

    /// Drives the Postgres client. Returns `Some((cost_pacer_intercept,
    /// validators))` whenever the effective configuration changed, so
    /// telemetry can refresh its snapshot.
    pub(crate) fn drive(
        &mut self,
        net: &mut NetworkCore,
        now: Instant,
    ) -> Option<(f64, Vec<ConnectorConfig>)> {
        let can_query = self.publisher.has_room();
        let mut decoded = None;
        let base_intercept = self.base_cost_pacer_intercept;
        let current_intercept = self.current_cost_pacer_intercept;
        let current_override = self.current_cost_pacer_intercept_override;
        let tpu_receivers = &self.tpu_receivers;
        let active = &self.active;
        self.poller.drive(net, now, can_query, |output| {
            let Some(snapshot) = decode_snapshot(
                &output,
                base_intercept,
                current_intercept,
                current_override,
                tpu_receivers,
                active,
            ) else {
                warn!("invalid relay dynamic config snapshot");
                return false;
            };
            decoded = Some(snapshot);
            true
        });
        self.apply_snapshot(decoded?)
    }

    fn apply_snapshot(&mut self, snapshot: DecodedSnapshot) -> Option<(f64, Vec<ConnectorConfig>)> {
        #[expect(clippy::float_cmp, reason = "publish every change to the configured value")]
        let intercept_changed = snapshot.cost_pacer_intercept != self.current_cost_pacer_intercept;
        let override_changed =
            snapshot.cost_pacer_intercept_override != self.current_cost_pacer_intercept_override;
        let mut added = Vec::new();
        let mut updated = Vec::new();
        let mut disabled = Vec::new();

        for (&id, cfg) in &snapshot.validators {
            if self.known_identities.insert(id) {
                info!(identity = %id, "relay config: validator added");
                added.push(cfg.clone());
            } else if self.active.get(&id) != Some(cfg) {
                info!(identity = %id, "relay config: validator updated or re-enabled");
                updated.push(cfg.clone());
            }
        }
        for &id in self.active.keys() {
            if !snapshot.validators.contains_key(&id) {
                info!(identity = %id, "relay config: validator disabled");
                disabled.push(id);
            }
        }

        let live_changed =
            intercept_changed || !added.is_empty() || !updated.is_empty() || !disabled.is_empty();
        if !live_changed && !override_changed {
            return None;
        }

        self.current_cost_pacer_intercept = snapshot.cost_pacer_intercept;
        self.current_cost_pacer_intercept_override = snapshot.cost_pacer_intercept_override;
        self.active = snapshot.validators;

        if live_changed {
            self.publisher.send(RelayConfigUpdate {
                cost_pacer_intercept: intercept_changed
                    .then_some(self.current_cost_pacer_intercept),
                added: added.into_boxed_slice(),
                updated,
                disabled,
            });
        }

        let cached = CachedRelayConfig {
            schema_version: CACHE_SCHEMA_VERSION,
            instance_id: self.instance_id.clone(),
            region: self.region.clone(),
            cost_pacer_intercept: self.current_cost_pacer_intercept_override,
            validators: self.active.values().cloned().collect(),
        };
        if let Err(err) = save_cache(&self.cache_path, &cached) {
            warn!(%err, path = %self.cache_path.display(), "failed persisting relay config cache");
        }
        live_changed.then_some((self.current_cost_pacer_intercept, cached.validators))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::{IpAddr, Ipv4Addr, SocketAddr},
        os::unix::fs::PermissionsExt as _,
    };

    use super::*;

    fn row(cols: [Option<&str>; 6]) -> Vec<Option<Vec<u8>>> {
        cols.into_iter().map(|c| c.map(|s| s.as_bytes().to_vec())).collect()
    }

    fn receivers() -> Vec<TpuReceiverConfig> {
        vec![TpuReceiverConfig {
            id: "tpu-1".into(),
            addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 12001),
        }]
    }

    #[test]
    fn layers_settings_and_isolates_invalid_validator() {
        let (v1, v2) = (Address::new_unique(), Address::new_unique());
        let (v1_str, v2_str) = (v1.to_string(), v2.to_string());
        let prev_v2 = ConnectorConfig {
            identity: v2,
            jito_tip_weight_bps: Some(5000),
            round_duration: Duration::from_millis(60),
            first_slot_round_duration: None,
            disable_preconfs: false,
            tpu_receiver: None,
        };
        let prev = BTreeMap::from([(v2, prev_v2.clone())]);

        let out = Output {
            tag: "SELECT 4".into(),
            columns: vec![],
            rows: vec![
                row([
                    Some("region_settings"),
                    Some("c1"),
                    None,
                    None,
                    Some(r#"{"cost_pacer_intercept": 0.25, "future_flag": true}"#),
                    Some(r#"{"round_duration_ms": 65, "first_slot_round_duration_ms": 40}"#),
                ]),
                row([
                    Some("relay_settings"),
                    Some("c2"),
                    None,
                    None,
                    Some(r#"{"cost_pacer_intercept": 0.35}"#),
                    Some("{}"),
                ]),
                row([
                    Some("validator"),
                    Some(&v1_str),
                    None,
                    None,
                    Some(r#"{"first_slot_round_duration_ms": null, "jito_tip_weight_bps": 8000}"#),
                    None,
                ]),
                row([
                    Some("validator"),
                    Some(&v2_str),
                    Some("1"),
                    Some("tpu-missing"),
                    Some(r#"{"round_duration_ms": 45}"#),
                    None,
                ]),
            ],
        };
        let snap =
            decode_snapshot(&out, 0.3, 0.3, None, &receivers(), &prev).expect("snapshot decodes");

        assert!((snap.cost_pacer_intercept - 0.35).abs() < f64::EPSILON);
        assert_eq!(snap.cost_pacer_intercept_override, Some(0.35));
        let c1 = &snap.validators[&v1];
        assert_eq!(c1.round_duration, Duration::from_millis(65));
        assert_eq!(c1.first_slot_round_duration, None);
        assert_eq!(c1.jito_tip_weight_bps, Some(8000));
        assert_eq!(c1.tpu_receiver, None);
        assert_eq!(snap.validators[&v2], prev_v2);
    }

    #[test]
    fn shared_settings_require_objects_or_sql_null() {
        for kind in ["region_settings", "relay_settings"] {
            let mut out = Output {
                tag: "SELECT 1".into(),
                columns: vec![],
                rows: vec![row([Some(kind), Some("c1"), None, None, None, None])],
            };
            let decode =
                |out: &Output| decode_snapshot(out, 0.3, 0.4, Some(0.4), &[], &BTreeMap::new());
            assert!(decode(&out).is_some());
            for col in [4, 5] {
                for invalid in ["null", "[]", "1"] {
                    out.rows[0][col] = Some(invalid.as_bytes().to_vec());
                    assert!(decode(&out).is_none());
                }
                out.rows[0][col] = None;
            }
        }
    }

    #[test]
    fn ports_can_change_but_must_be_unique_within_a_snapshot() {
        let id = Address::new_unique();
        let key = id.to_string();
        let other = Address::new_unique().to_string();
        let validator =
            |key, port, home| row([Some("validator"), Some(key), Some(port), home, None, None]);
        let decode = |rows: Vec<_>, previous: &BTreeMap<_, _>| {
            let out = Output { tag: format!("SELECT {}", rows.len()), columns: vec![], rows };
            decode_snapshot(&out, 0.3, 0.3, None, &receivers(), previous).unwrap().validators
        };
        let home = Some("tpu-1");
        let assigned = decode(vec![validator(&key, "3", home)], &BTreeMap::new());
        assert_eq!(assigned[&id].tpu_receiver.as_ref().unwrap().port_index, 3);
        let moved =
            decode(vec![validator(&key, "4", home), validator(&other, "4", home)], &assigned);
        assert_eq!(moved.len(), 1);
        assert_eq!(moved[&id].tpu_receiver.as_ref().unwrap().port_index, 4);
        let cleared = decode(vec![validator(&key, "4", None)], &moved);
        assert_eq!(cleared[&id].tpu_receiver, None);
    }

    #[test]
    fn cache_rejects_mismatched_scope() {
        let dir = std::env::temp_dir().join(format!("gbx-relay-cache-{}", std::process::id()));
        let path = dir.join("config.v1");
        let tpus = receivers();
        assert!(valid_instance_id("node-1/relay"));
        assert!(!valid_instance_id("node-1'; DROP TABLE x;"));
        let snap = CachedRelayConfig {
            schema_version: CACHE_SCHEMA_VERSION,
            instance_id: "relay-a-1/relay".into(),
            region: "region-a".into(),
            cost_pacer_intercept: Some(0.4),
            validators: vec![ConnectorConfig {
                identity: Address::new_unique(),
                jito_tip_weight_bps: None,
                round_duration: Duration::from_millis(55),
                first_slot_round_duration: None,
                disable_preconfs: false,
                tpu_receiver: Some(ValidatorTpuReceiver { port_index: 0, home: "tpu-1".into() }),
            }],
        };
        save_cache(&path, &snap).unwrap();
        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        assert!(load_cache(&path, "relay-a-1/relay", "region-a", &tpus).is_some());
        assert!(load_cache(&path, "relay-b-1/relay", "region-a", &tpus).is_none());
        assert!(load_cache(&path, "relay-a-1/relay", "region-b", &tpus).is_none());
        let tmp = dir.join(format!("config.v1.{}.tmp", std::process::id()));
        fs::File::create_new(&tmp).unwrap();
        assert_eq!(
            save_cache_via(&path, &tmp, &snap).unwrap_err().kind(),
            std::io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::metadata(&tmp).unwrap().len(), 0);
        // A leftover temp file does not block subsequent saves.
        save_cache(&path, &snap).unwrap();
        fs::remove_file(tmp).unwrap();
        fs::remove_file(path).unwrap();
        fs::remove_dir(dir).unwrap();
    }
}
