use flux::timing::{Duration, Instant};
use flux_network::{NetworkCore, NetworkEvent, Token};
use flux_postgres::{Error, Output, Postgres};
use rustc_hash::{FxHashMap, FxHashSet};
use solana_address::Address;
use tracing::warn;

use crate::config::{DistributorId, PostgresConfig, PreconfDestination};

const REFRESH_SECS: u64 = 5;
const QUERY_TIMEOUT_SECS: u64 = 30;

// Read both views in one snapshot. Keep denied searcher rows for auction
// authentication. Distributors only need positive grants.
const QUERY: &str = "SELECT searcher_pubkey, identity_pubkey, flow_type, allowed,
                            NULL::text AS distributor_id
                     FROM config.relay_permissions_current
                     UNION ALL
                     SELECT NULL, identity_pubkey, NULL, allowed, distributor_id
                     FROM config.preconf_permissions_current WHERE allowed";

pub(crate) type Searchers = FxHashMap<Address, RegisteredSearcher>;
/// Socket indices in the relay's configured preconf address order, by leader.
pub(crate) type PreconfDestinations = FxHashMap<Address, Vec<usize>>;

#[derive(Default)]
pub struct PermissionSnapshot {
    pub(crate) searchers: Searchers,
    pub(crate) preconfs: PreconfDestinations,
}

#[derive(Default)]
pub(crate) struct RegisteredSearcher {
    pub(crate) tpu_relay: Vec<Address>,
    pub(crate) bundles: Vec<Address>,
}

pub(crate) fn parse<T: std::str::FromStr>(bytes: &[u8]) -> Option<T> {
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn decode(output: &Output, distributors: &[DistributorId]) -> Option<PermissionSnapshot> {
    if output.tag.strip_prefix("SELECT ")?.parse::<usize>().ok()? != output.rows.len() {
        return None;
    }
    let mut permissions = PermissionSnapshot::default();
    let mut seen = FxHashSet::default();
    let mut seen_preconfs = FxHashSet::default();
    for row in &output.rows {
        if let [None, Some(identity), None, Some(allowed), Some(id)] = row.as_slice() {
            let leader = parse(identity)?;
            let id: DistributorId = parse(id)?;
            if allowed != b"t" || !seen_preconfs.insert((leader, id)) {
                return None;
            }
            for (i, distributor) in distributors.iter().enumerate() {
                if *distributor == id {
                    permissions.preconfs.entry(leader).or_default().push(i);
                }
            }
            continue;
        }
        let [Some(key), identity, flow, Some(allowed), None] = row.as_slice() else { return None };
        let key = parse(key)?;
        let searcher = permissions.searchers.entry(key).or_default();
        let allowed = match allowed.as_slice() {
            b"t" => true,
            b"f" => false,
            _ => return None,
        };
        let (identity, flow) = match (identity, flow) {
            (None, None) if !allowed => continue,
            (Some(identity), Some(flow)) => (parse(identity)?, flow.as_slice()),
            _ => return None,
        };
        let grants = match flow {
            b"tpu_relay" => &mut searcher.tpu_relay,
            b"bundle" => &mut searcher.bundles,
            _ => return None,
        };
        if !seen.insert((key, identity, flow)) {
            return None;
        }
        if allowed {
            grants.push(identity);
        }
    }
    Some(permissions)
}

/// Periodically runs one read-only Postgres query on the gatherer's network
/// loop, reconnecting if an in-flight read stalls past `QUERY_TIMEOUT_SECS`.
pub(crate) struct PostgresPoller {
    client: Postgres,
    query: String,
    label: &'static str,
    connected: Option<(Token, Instant)>,
    pending: Option<Instant>,
    next_read: Instant,
    next_warning: Instant,
}

impl PostgresPoller {
    pub(crate) fn new(
        net: &mut NetworkCore,
        config: &PostgresConfig,
        query: String,
        label: &'static str,
    ) -> Self {
        let now = Instant::now();
        Self {
            client: config.connect(net, QUERY_TIMEOUT_SECS),
            query,
            label,
            connected: None,
            pending: None,
            next_read: now,
            next_warning: now + Duration::from_mins(1),
        }
    }

    pub(crate) fn on_event(&mut self, event: &NetworkEvent<'_>) -> bool {
        if !self.client.on_event(event) {
            return false;
        }
        match *event {
            NetworkEvent::Connected { token, .. } => self.connected = Some((token, Instant::now())),
            NetworkEvent::Disconnected { .. } => self.connected = None,
            _ => {}
        }
        true
    }

    pub(crate) fn drive(
        &mut self,
        net: &mut NetworkCore,
        now: Instant,
        can_query: bool,
        mut on_output: impl FnMut(Output) -> bool,
    ) {
        let label = self.label;
        if self.connected.is_some() && self.pending.is_none() && now >= self.next_read && can_query
        {
            self.next_read = now + Duration::from_secs(REFRESH_SECS);
            if self.client.query(&self.query).is_some() {
                self.pending = Some(now);
            } else {
                warn!("{label} query queue full");
            }
        }
        self.client.drive(net, |_, result| {
            self.pending = None;
            match result {
                Ok(output) => {
                    if on_output(output) {
                        self.next_warning = now + Duration::from_mins(1);
                    }
                }
                Err(Error::Server { code, .. }) => warn!(sqlstate = %code, "{label} read failed"),
                Err(Error::UnsupportedAuth(_)) => {
                    warn!("{label} read failed: unsupported authentication");
                }
                Err(err) => warn!(?err, "{label} read failed"),
            }
        });
        // Drain completed reads first. Queued requests survive reconnects, so
        // allow a fresh handshake before timing out a stalled socket.
        if let (Some((token, connected)), Some(started)) = (self.connected, self.pending) &&
            now.elapsed_since(started.max(connected)) >= Duration::from_secs(QUERY_TIMEOUT_SECS)
        {
            warn!("{label} read timed out");
            net.disconnect(token);
        }
        if now >= self.next_warning {
            warn!("{label} have not refreshed in the last minute");
            self.next_warning = now + Duration::from_mins(1);
        }
    }
}

pub(crate) struct PermissionReader {
    poller: PostgresPoller,
    distributors: Vec<DistributorId>,
    tx: rtrb::Producer<PermissionSnapshot>,
}

impl PermissionReader {
    pub(crate) fn new(
        net: &mut NetworkCore,
        config: &PostgresConfig,
        addrs: &[PreconfDestination],
        tx: rtrb::Producer<PermissionSnapshot>,
    ) -> Self {
        Self {
            poller: PostgresPoller::new(net, config, QUERY.to_owned(), "BlockEngine permissions"),
            distributors: addrs.iter().map(|d| d.distributor_id).collect(),
            tx,
        }
    }

    pub(crate) fn on_event(&mut self, event: &NetworkEvent<'_>) -> bool {
        self.poller.on_event(event)
    }

    pub(crate) fn drive(&mut self, net: &mut NetworkCore, now: Instant) {
        let can_query = !self.tx.is_full();
        self.poller.drive(net, now, can_query, |output| {
            let Some(snapshot) = decode(&output, &self.distributors) else {
                warn!("invalid BlockEngine permission snapshot");
                return false;
            };
            self.tx.push(snapshot).is_ok()
        });
    }
}
