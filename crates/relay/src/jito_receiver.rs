//! Subscribes to Jito's block engines as the validators of opted-in
//! connectors while they are active here, and forwards their packets and
//! bundles like the connectors forward their own. The connector signs each
//! block engine's login challenge, and drops its own subscriptions meanwhile.
//!
//! One HTTP/2 connection per block engine carries every validator's calls:
//! the access token goes with each call.

use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use flux::{
    timing::{Duration, IngestionTime, Instant, Nanos, Repeater},
    utils::{ArrayStr, ArrayVec},
};
use flux_dns::Resolver;
use flux_network::{
    Network, Token,
    grpc::{Call, Channel, ClientEvent, Code, GrpcClient, Rpc, Status},
    tls::{ClientConfig, rustls},
};
use gbx_types::{
    BundleId,
    connector::{BlockEngineChallenge, RelayToConnector},
    consts::{MAX_ALLOCATION_SZ, MAX_TXS_PER_BUNDLE},
    wire::{WireSharableBundle, WireSharableTx},
};
use http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
use rustc_hash::FxHashMap;
use solana_address::Address;
use tracing::{info, warn};

use crate::{
    block_engine::proto::{Malformed, bytes, fields, put_bytes, put_uint, string, varint},
    config::ConnectorConfig,
    connectors::Connectors,
    network::State,
    orders::Order,
    sequencer::Sequencer,
    spine::RelaySpineProducers,
};

/// `auth.Role.VALIDATOR`.
const ROLE_VALIDATOR: u64 = 2;

const MIN_RETRY: Nanos = Nanos::from_secs(1);
const MAX_RETRY: Nanos = Nanos::from_secs(30);

struct BlockEngine {
    host: String,
    /// `https://{host}/`, as the connector reports it.
    source_uri: ArrayStr<64>,
    addr: Option<SocketAddr>,
    resolve_at: Instant,
    redial: bool,
    channel: Option<Channel>,
    challenge_rpc: Option<Rpc>,
    tokens_rpc: Option<Rpc>,
}

enum Step {
    Idle,
    Challenge { call: Call, since: Instant },
    Signing { challenge: BlockEngineChallenge, since: Instant },
    Tokens { call: Call, since: Instant },
    Subscribed { packets: Call, bundles: Call },
}

struct Login {
    step: Step,
    retry_at: Instant,
    backoff: Nanos,
    /// `Bearer` header and its expiry in Unix seconds.
    access: Option<(HeaderValue, u64)>,
}

impl Login {
    fn new() -> Self {
        Self { step: Step::Idle, retry_at: Instant::now(), backoff: MIN_RETRY, access: None }
    }

    fn fail(&mut self, now: Instant) {
        self.step = Step::Idle;
        self.retry_at = now + self.backoff;
        self.backoff = (self.backoff * 2u32).min(MAX_RETRY);
    }
}

struct Validator {
    connector: usize,
    identity: Address,
    /// The connector's session while it is active here. A new session gets
    /// fresh logins and is told the relay holds the subscriptions.
    session: Option<Token>,
    /// By block engine.
    logins: Box<[Login]>,
}

#[derive(Clone, Copy)]
enum CallKind {
    Challenge,
    Tokens,
    Packets,
    Bundles,
}

#[derive(Clone, Copy)]
struct CallOwner {
    validator: usize,
    engine: usize,
    kind: CallKind,
}

pub(crate) struct StreamMessage<'a> {
    connector: usize,
    source_uri: ArrayStr<64>,
    bundles: bool,
    message: &'a [u8],
}

pub(crate) struct JitoReceiver {
    tls: Arc<ClientConfig>,
    engines: Box<[BlockEngine]>,
    validators: Vec<Validator>,
    calls: FxHashMap<Call, CallOwner>,
    /// Calls to cancel: the other stream of a subscription that ended.
    to_cancel: Vec<Call>,
    /// By validator and block engine.
    signed: Vec<(usize, usize, [u8; 64])>,
    resolver: Resolver,
    scan: Repeater,
    request: Vec<u8>,
}

impl JitoReceiver {
    /// None without block engines. With no opted-in validator it stays idle
    /// until one is added.
    pub(crate) fn new(hosts: &[String], connectors: &[ConnectorConfig]) -> Option<Self> {
        if hosts.is_empty() {
            return None;
        }
        let validators: Vec<Validator> = connectors
            .iter()
            .enumerate()
            .filter(|(_, c)| c.use_jito_receiver)
            .map(|(connector, c)| Validator {
                connector,
                identity: c.identity,
                session: None,
                logins: hosts.iter().map(|_| Login::new()).collect(),
            })
            .collect();
        let roots = rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
        let mut tls = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("aws-lc-rs supports standard TLS")
        .with_root_certificates(roots)
        .with_no_client_auth();
        tls.alpn_protocols = vec![b"h2".to_vec()];
        let engines = hosts
            .iter()
            .map(|host| BlockEngine {
                host: host.clone(),
                source_uri: ArrayStr::from_str_truncate(&format!("https://{host}/")),
                addr: None,
                resolve_at: Instant::now(),
                redial: false,
                channel: None,
                challenge_rpc: None,
                tokens_rpc: None,
            })
            .collect();
        info!(
            ?hosts,
            validators = validators.len(),
            "subscribing to Jito block engines for opted-in connectors"
        );
        Some(Self {
            tls: Arc::new(tls),
            engines,
            validators,
            calls: FxHashMap::default(),
            to_cancel: Vec::new(),
            signed: Vec::new(),
            resolver: Resolver::system().expect("failed to open the DNS resolver"),
            scan: Repeater::every(Duration::from_millis(10)),
            request: Vec::with_capacity(256),
        })
    }

    pub(crate) fn add(&mut self, connector: usize, identity: Address) {
        let logins = self.engines.iter().map(|_| Login::new()).collect();
        self.validators.push(Validator { connector, identity, session: None, logins });
    }

    pub(crate) fn tick(
        &mut self,
        client: &mut GrpcClient,
        now: Instant,
        connectors: &mut Connectors,
        sequencer: &Sequencer,
    ) {
        // Unresolved, the block engines are never dialed.
        if !self.scan.fired_at(now) || self.validators.is_empty() {
            return;
        }
        self.resolve(now);
        for v in 0..self.validators.len() {
            let validator = &mut self.validators[v];
            let session = connectors.infos[validator.connector]
                .token
                .filter(|_| sequencer.is_connected(&validator.identity));
            let active = session.is_some();
            if session != validator.session {
                validator.session = session;
                info!(identity = %validator.identity, active, "Jito receiver: connector activity changed");
                connectors.queue_to(
                    validator.connector,
                    RelayToConnector::BlockEngineSubscriptions(active),
                );
                for login in &mut validator.logins {
                    for call in step_calls(&login.step).into_iter().flatten() {
                        client.cancel(call);
                        self.calls.remove(&call);
                    }
                    *login = Login::new();
                }
            }
            if !active {
                continue;
            }
            for e in 0..self.engines.len() {
                self.advance(client, v, e, now);
            }
        }
    }

    /// Re-resolves each host every minute, or 5 s after a failed lookup, and
    /// redials it when its address stops resolving.
    fn resolve(&mut self, now: Instant) {
        let engines = &mut self.engines;
        self.resolver.poll(|e, addrs| {
            let engine = &mut engines[e];
            let Some(&ip) = addrs.first() else {
                warn!(host = %engine.host, "failed to resolve Jito block engine");
                engine.resolve_at = now + Duration::from_secs(5);
                return;
            };
            if engine
                .addr
                .is_some_and(|addr| matches!(addr.ip(), IpAddr::V4(ip) if addrs.contains(&ip)))
            {
                return;
            }
            let addr = SocketAddr::from((ip, 443));
            info!(host = %engine.host, %addr, "block engine resolved");
            engine.redial = engine.channel.is_some();
            engine.addr = Some(addr);
        });
        for (e, engine) in self.engines.iter_mut().enumerate() {
            if now < engine.resolve_at {
                continue;
            }
            engine.resolve_at = now + Duration::from_secs(60);
            if let Err(err) = self.resolver.query(e, &engine.host) {
                warn!(host = %engine.host, %err, "failed to resolve Jito block engine");
            }
        }
    }

    fn advance(&mut self, client: &mut GrpcClient, v: usize, e: usize, now: Instant) {
        let engine = &self.engines[e];
        let validator = &mut self.validators[v];
        let login = &mut validator.logins[e];
        let timed_out = match login.step {
            Step::Idle | Step::Subscribed { .. } => false,
            Step::Challenge { since, call } | Step::Tokens { since, call } => {
                let expired = Nanos::from(now.saturating_sub(since)) >= Nanos::from_secs(5);
                if expired {
                    client.cancel(call);
                    self.calls.remove(&call);
                }
                expired
            }
            Step::Signing { since, .. } => {
                Nanos::from(now.saturating_sub(since)) >= Nanos::from_secs(5)
            }
        };
        if timed_out {
            warn!(host = %engine.host, identity = %validator.identity, "Jito login step timed out");
            login.fail(now);
            return;
        }
        if !matches!(login.step, Step::Idle) || now < login.retry_at {
            return;
        }
        let Some(channel) = engine.channel.filter(|&c| client.is_connected(c)) else {
            return;
        };
        let owner = |kind| CallOwner { validator: v, engine: e, kind };
        let fresh = login.access.as_ref().filter(|(_, expires)| *expires > unix_secs() + 60);
        if let Some((bearer, _)) = fresh {
            let mut metadata = HeaderMap::with_capacity(1);
            metadata.insert(AUTHORIZATION, bearer.clone());
            let calls = [
                "/block_engine.BlockEngineValidator/SubscribePackets",
                "/block_engine.BlockEngineValidator/SubscribeBundles",
            ]
            .map(|path| {
                client.rpc(channel, path, &metadata).and_then(|rpc| client.call(&rpc, &[]))
            });
            match calls {
                [Ok(packets), Ok(bundles)] => {
                    self.calls.insert(packets, owner(CallKind::Packets));
                    self.calls.insert(bundles, owner(CallKind::Bundles));
                    login.step = Step::Subscribed { packets, bundles };
                    info!(host = %engine.host, identity = %validator.identity, "subscribing to Jito packets and bundles");
                }
                calls => {
                    for call in calls.into_iter().flatten() {
                        client.cancel(call);
                    }
                    warn!(host = %engine.host, identity = %validator.identity, "Jito subscription not sent");
                    login.fail(now);
                }
            }
            return;
        }
        login.access = None;
        self.request.clear();
        put_uint(&mut self.request, 1, ROLE_VALIDATOR);
        put_bytes(&mut self.request, 2, validator.identity.as_array());
        let call = engine.challenge_rpc.as_ref().map(|rpc| client.call(rpc, &self.request));
        if let Some(Ok(call)) = call {
            self.calls.insert(call, owner(CallKind::Challenge));
            login.step = Step::Challenge { call, since: now };
        } else {
            warn!(host = %engine.host, identity = %validator.identity, "Jito login challenge not requested");
            login.fail(now);
        }
    }

    /// The token call goes out on the next flush.
    pub(crate) fn on_signature(
        &mut self,
        connector: usize,
        challenge: BlockEngineChallenge,
        signature: &[u8; 64],
        now: Instant,
    ) {
        let Some(v) = self.validators.iter().position(|v| v.connector == connector) else {
            warn!(connector, "block engine challenge signature from a connector not opted in");
            return;
        };
        let validator = &mut self.validators[v];
        let Some(e) = validator.logins.iter().position(
            |login| matches!(login.step, Step::Signing { challenge: pending, .. } if pending == challenge),
        ) else {
            warn!(identity = %validator.identity, "signature for no pending block engine challenge");
            return;
        };
        if !challenge.verify(&validator.identity, signature) {
            warn!(host = %self.engines[e].host, identity = %validator.identity, "invalid block engine challenge signature");
            validator.logins[e].fail(now);
            return;
        }
        self.signed.push((v, e, *signature));
    }

    fn request_tokens(&mut self, client: &mut GrpcClient, now: Instant) {
        for (v, e, signature) in self.signed.drain(..) {
            let engine = &self.engines[e];
            let validator = &mut self.validators[v];
            let login = &mut validator.logins[e];
            // The session may have restarted the login since.
            let Step::Signing { challenge, .. } = login.step else { continue };
            let message = challenge.login_message(&validator.identity);
            self.request.clear();
            put_bytes(&mut self.request, 1, message.as_bytes());
            put_bytes(&mut self.request, 2, validator.identity.as_array());
            put_bytes(&mut self.request, 3, &signature);
            let call = engine.tokens_rpc.as_ref().map(|rpc| client.call(rpc, &self.request));
            if let Some(Ok(call)) = call {
                self.calls.insert(call, CallOwner {
                    validator: v,
                    engine: e,
                    kind: CallKind::Tokens,
                });
                login.step = Step::Tokens { call, since: now };
            } else {
                warn!(host = %engine.host, identity = %validator.identity, "Jito access token not requested");
                login.fail(now);
            }
        }
    }

    pub(crate) fn flush(&mut self, client: &mut GrpcClient, net: &mut Network) {
        for call in self.to_cancel.drain(..) {
            client.cancel(call);
        }
        self.request_tokens(client, Instant::now());
        for e in 0..self.engines.len() {
            let engine = &mut self.engines[e];
            if engine.redial &&
                let Some(channel) = engine.channel.take()
            {
                engine.redial = false;
                // Its calls end without `Finished`.
                client.close(net, channel);
                let now = Instant::now();
                for validator in &mut self.validators {
                    let login = &mut validator.logins[e];
                    for call in step_calls(&login.step).into_iter().flatten() {
                        self.calls.remove(&call);
                    }
                    if !matches!(login.step, Step::Idle) {
                        login.fail(now);
                    }
                }
            }
            let engine = &mut self.engines[e];
            if engine.channel.is_none() &&
                let Some(addr) = engine.addr
            {
                match client.connect_tls(net, addr, &engine.host, self.tls.clone()) {
                    Ok(channel) => {
                        let empty = HeaderMap::new();
                        engine.challenge_rpc = client
                            .rpc(channel, "/auth.AuthService/GenerateAuthChallenge", &empty)
                            .ok();
                        engine.tokens_rpc = client
                            .rpc(channel, "/auth.AuthService/GenerateAuthTokens", &empty)
                            .ok();
                        engine.channel = Some(channel);
                    }
                    Err(err) => {
                        warn!(host = %engine.host, %err, "invalid block engine host");
                        engine.addr = None;
                    }
                }
            }
        }
        client.drive(net);
    }

    fn handle_event<'a>(
        &mut self,
        event: ClientEvent<'a>,
        connectors: &mut Connectors,
        now: Instant,
    ) -> Option<StreamMessage<'a>> {
        match event {
            ClientEvent::Connected(channel) | ClientEvent::Disconnected(channel) => {
                let connected = matches!(event, ClientEvent::Connected(_));
                if let Some(engine) = self.engines.iter().find(|e| e.channel == Some(channel)) {
                    info!(host = %engine.host, connected, "Jito block engine connection");
                }
            }
            ClientEvent::Message { call, message } => {
                let &owner = self.calls.get(&call)?;
                let validator = &mut self.validators[owner.validator];
                let engine = &self.engines[owner.engine];
                let login = &mut validator.logins[owner.engine];
                match owner.kind {
                    CallKind::Challenge => {
                        if let Ok(Some(challenge)) = decode_challenge(message) {
                            login.step = Step::Signing { challenge, since: now };
                            connectors.queue_to(
                                validator.connector,
                                RelayToConnector::BlockEngineChallenge(challenge),
                            );
                        } else {
                            warn!(host = %engine.host, identity = %validator.identity, "invalid Jito login challenge");
                            login.fail(now);
                        }
                    }
                    CallKind::Tokens => {
                        if let Ok(Some(access)) = decode_access_token(message) {
                            login.access = Some(access);
                            login.step = Step::Idle;
                            login.retry_at = now;
                        } else {
                            warn!(host = %engine.host, identity = %validator.identity, "invalid Jito access token");
                            login.fail(now);
                        }
                    }
                    CallKind::Packets | CallKind::Bundles => {
                        login.backoff = MIN_RETRY;
                        return Some(StreamMessage {
                            connector: validator.connector,
                            source_uri: engine.source_uri,
                            bundles: matches!(owner.kind, CallKind::Bundles),
                            message,
                        });
                    }
                }
            }
            ClientEvent::Finished { call, status } => {
                let owner = self.calls.remove(&call)?;
                let validator = &mut self.validators[owner.validator];
                let engine = &self.engines[owner.engine];
                let login = &mut validator.logins[owner.engine];
                match (owner.kind, &login.step) {
                    (CallKind::Challenge, Step::Challenge { call: current, .. }) |
                    (CallKind::Tokens, Step::Tokens { call: current, .. })
                        if *current == call =>
                    {
                        warn!(host = %engine.host, identity = %validator.identity, ?status, "Jito login call failed");
                        login.fail(now);
                    }
                    (
                        CallKind::Packets | CallKind::Bundles,
                        &Step::Subscribed { packets, bundles },
                    ) if call == packets || call == bundles => {
                        let other = if call == packets { bundles } else { packets };
                        self.calls.remove(&other);
                        self.to_cancel.push(other);
                        warn!(host = %engine.host, identity = %validator.identity, ?status, "Jito subscription ended");
                        if is_auth_error(&status) {
                            login.access = None;
                        }
                        login.fail(now);
                    }
                    _ => {}
                }
            }
        }
        None
    }
}

impl State {
    pub(crate) fn on_jito_event(
        &mut self,
        event: ClientEvent<'_>,
        now: IngestionTime,
        p: &RelaySpineProducers,
    ) {
        let Some(receiver) = &mut self.jito_receiver else { return };
        let Some(stream) = receiver.handle_event(event, &mut self.connectors, now.internal())
        else {
            return;
        };
        let StreamMessage { connector, source_uri, bundles, message } = stream;
        let forwarded = if bundles {
            self.forward_jito_bundles(message, connector, source_uri, now, p)
        } else {
            self.forward_jito_packets(message, connector, source_uri, now, p)
        };
        if forwarded.is_err() {
            self.stats.jito_receiver_invalid += 1;
        }
    }

    /// `SubscribePacketsResponse { batch = 2 { packets = 1 } }`.
    fn forward_jito_packets(
        &mut self,
        message: &[u8],
        connector: usize,
        source_uri: ArrayStr<64>,
        now: IngestionTime,
        p: &RelaySpineProducers,
    ) -> Result<(), Malformed> {
        for field in fields(message) {
            let (2, batch) = field? else { continue };
            for packet in fields(bytes(batch)?) {
                let (1, packet) = packet? else { continue };
                let Some((tx_bytes, src_addr)) = decode_packet(bytes(packet)?)? else {
                    self.stats.jito_receiver_invalid += 1;
                    continue;
                };
                let order = Order::Tx {
                    tx: WireSharableTx { tx_bytes },
                    src_addr,
                    source_uri: Some(source_uri),
                    from_receiver: true,
                };
                self.on_order(connector, &order, now.real(), now.real(), p);
            }
        }
        Ok(())
    }

    /// `SubscribeBundlesResponse { bundles = 1 { bundle = 1 { packets = 3 },
    /// uuid = 2 } }`.
    fn forward_jito_bundles(
        &mut self,
        message: &[u8],
        connector: usize,
        source_uri: ArrayStr<64>,
        now: IngestionTime,
        p: &RelaySpineProducers,
    ) -> Result<(), Malformed> {
        for field in fields(message) {
            let (1, bundle_uuid) = field? else { continue };
            let (mut bundle, mut uuid) = (&[][..], "");
            for field in fields(bytes(bundle_uuid)?) {
                match field? {
                    (1, value) => bundle = bytes(value)?,
                    (2, value) => uuid = string(value)?,
                    _ => {}
                }
            }
            if uuid == "keep_alive_bundle" {
                continue;
            }
            let mut txs = ArrayVec::<WireSharableTx<'_>, MAX_TXS_PER_BUNDLE>::new();
            let mut valid = true;
            for field in fields(bundle) {
                let (3, packet) = field? else { continue };
                match decode_packet(bytes(packet)?)? {
                    Some((tx_bytes, _)) if txs.len() < MAX_TXS_PER_BUNDLE => {
                        txs.push(WireSharableTx { tx_bytes });
                    }
                    _ => valid = false,
                }
            }
            if !valid || txs.is_empty() {
                warn!(%uuid, "dropping invalid Jito bundle");
                self.stats.jito_receiver_invalid += 1;
                continue;
            }
            let ext_uuid = BundleId::from_hex(uuid).unwrap_or_else(|| {
                warn!(%uuid, "can't parse Jito bundle id");
                BundleId::new_synthetic()
            });
            let bundle = WireSharableBundle { ext_uuid, txs };
            let order = Order::Bundle { bundle, source_uri, from_receiver: true };
            self.on_order(connector, &order, now.real(), now.real(), p);
        }
        Ok(())
    }
}

const fn step_calls(step: &Step) -> [Option<Call>; 2] {
    match *step {
        Step::Challenge { call, .. } | Step::Tokens { call, .. } => [Some(call), None],
        Step::Subscribed { packets, bundles } => [Some(packets), Some(bundles)],
        Step::Idle | Step::Signing { .. } => [None, None],
    }
}

fn is_auth_error(status: &Status) -> bool {
    matches!(status.code, Code::Unauthenticated | Code::PermissionDenied)
}

fn unix_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

/// `GenerateAuthChallengeResponse { challenge = 1 }`.
fn decode_challenge(message: &[u8]) -> Result<Option<BlockEngineChallenge>, Malformed> {
    let mut challenge = None;
    for field in fields(message) {
        if let (1, value) = field? {
            challenge = BlockEngineChallenge::new(bytes(value)?);
        }
    }
    Ok(challenge)
}

/// `GenerateAuthTokensResponse { access_token = 1 { value = 1, expires_at_utc
/// = 2 { seconds = 1 } } }`: the `Bearer` header and expiry.
fn decode_access_token(message: &[u8]) -> Result<Option<(HeaderValue, u64)>, Malformed> {
    let mut token = None;
    for field in fields(message) {
        if let (1, value) = field? {
            token = Some(bytes(value)?);
        }
    }
    let Some(token) = token else { return Ok(None) };
    let (mut value, mut expires) = ("", 0);
    for field in fields(token) {
        match field? {
            (1, field) => value = string(field)?,
            (2, field) => {
                for timestamp in fields(bytes(field)?) {
                    if let (1, seconds) = timestamp? {
                        expires = varint(seconds)?;
                    }
                }
            }
            _ => {}
        }
    }
    if value.is_empty() {
        return Ok(None);
    }
    Ok(HeaderValue::from_str(&format!("Bearer {value}")).ok().map(|bearer| (bearer, expires)))
}

type Packet<'a> = (&'a [u8], [u8; 16]);

/// A `packet.Packet`'s transaction and sender: `data = 1` cut to `meta = 2 {
/// size = 1 }`, and `meta.addr = 2`.
fn decode_packet(packet: &[u8]) -> Result<Option<Packet<'_>>, Malformed> {
    let (mut data, mut size, mut src_addr) = (&[][..], None, [0; 16]);
    for field in fields(packet) {
        match field? {
            (1, value) => data = bytes(value)?,
            (2, value) => {
                // proto3 omits a zero size.
                size = Some(0);
                for meta in fields(bytes(value)?) {
                    match meta? {
                        (1, value) => size = Some(varint(value)?),
                        (2, value) => {
                            src_addr = match string(value)?.parse::<IpAddr>() {
                                Ok(IpAddr::V4(ip)) => ip.to_ipv6_mapped().octets(),
                                Ok(IpAddr::V6(ip)) => ip.octets(),
                                Err(_) => [0; 16],
                            };
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    let len = match size {
        Some(size) => usize::try_from(size).map_err(|_| Malformed)?,
        None => data.len(),
    };
    let tx = data.get(..len).filter(|tx| !tx.is_empty() && tx.len() <= MAX_ALLOCATION_SZ);
    Ok(tx.map(|tx| (tx, src_addr)))
}
