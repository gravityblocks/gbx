use std::net::SocketAddr;

use flux::{
    spine::SpineProducers,
    timing::{Duration, IngestionTime, Instant, Nanos, Repeater},
    utils::{ArrayStr, safe_assert},
};
use flux_network::{Group, Network, NetworkEvent, Token};
use gbx_types::{
    MiniBlockUuid,
    builder::messages::RelayToBuilder,
    connector::{
        BOOTSTRAP_MAGIC, BootstrapFrame, ConnectorToRelay, HandshakeV2, RejectReason,
        RelayToConnector, ServerHello, decode_bootstrap_frame, is_bootstrap_frame,
        verify_auth_proof,
    },
};
use rand::RngExt;
use rustc_hash::{FxBuildHasher, FxHashMap};
use solana_address::Address;
use tracing::{info, warn};

use crate::{
    admin::{ControlMessage, KickConnectorResult},
    config::ConnectorConfig,
    metrics::{CONNECTOR_RTT_US, CONNECTOR_TCP_BBR},
    network::State,
    orders::Order,
    sequencer::Sequencer,
    spine::RelaySpineProducers,
    telemetry::{self, ConnectorHandshakeTelemetry, ConnectorStatTelemetry, SlotInfoTelemetry},
    tpu_receiver::TpuReceivers,
};

const CONNECTOR_AUTH_TIMEOUT: Nanos = Nanos::from_secs(10);
/// Ping cadence while a connector leads or is about to. A lost mini-block with
/// nothing sent behind it waits out the TCP retransmit timeout (>= 200 ms); a
/// ping a few ms behind it lets the connector's ack show the gap, so the
/// kernel resends within about a round trip. Pongs do the same for progress.
const LEADER_PING_INTERVAL: Nanos = Nanos::from_millis(5);

/// Smoothed RTT at or above which a connector TCP socket switches to BBR.
const BBR_ENTER_RTT: Nanos = Nanos::from_millis(4);
/// Smoothed RTT below which a BBR socket returns to CUBIC after
/// [`BBR_EXIT_HOLD`].
const BBR_EXIT_RTT: Nanos = Nanos::from_micros(1_500);
const BBR_ENTER_HOLD: Nanos = Nanos::from_secs(15);
const BBR_EXIT_HOLD: Nanos = Nanos::from_secs(300);
const CC_RETRY_BACKOFF: Nanos = Nanos::from_secs(60);

#[derive(Default)]
struct TcpCc {
    active: Option<&'static str>,
    pending: Option<(&'static str, Instant)>,
    retry_after: Option<Instant>,
}

pub(crate) struct ConnectorInfo {
    pub(crate) expected_identity: Address,
    /// Encoded `RelayToBuilder::ConnectorInfoV2`; empty until a session is
    /// ready.
    pub(crate) serialized_info: Vec<u8>,
    /// The login socket; the relay sends on this one.
    pub(crate) token: Option<Token>,
    /// The socket that joined the session to carry orders and results; it
    /// closes with the session.
    flow_token: Option<Token>,
    /// The flow joined since the last progress. The connector may have been on
    /// another relay before it, and dropped what we sent when it activated.
    flow_rejoined: bool,
    peer_addr: Option<SocketAddr>,
    /// The oldest unanswered ping.
    pending_ping: Option<(u64, Instant)>,
    pub(crate) rtt_metric: prometheus::Histogram,
    bbr_metric: prometheus::IntGauge,
    tcp_cc: TcpCc,
    pub(crate) disable_preconfs: bool,
    /// The graphs sent since the last plain graph, if any.
    pub(crate) chain: Option<Chain>,
}

/// A connector's chain: a plain graph and the increments linked after it.
#[derive(Clone, Copy)]
pub(crate) struct Chain {
    /// The plain graph's uuid.
    pub(crate) start: MiniBlockUuid,
    /// Nodes in the chain.
    pub(crate) len: u32,
}

impl ConnectorInfo {
    /// The round trip `sequence`'s pong answers, if it answers a pending ping.
    fn record_rtt(&mut self, sequence: u64) -> Option<Duration> {
        // The connector answers only the last ping it read in a poll, so a
        // later pong answers the pending ping too. Pongs to pings sent while
        // one was pending are older, and ignored.
        if let Some((pending, sent_at)) = self.pending_ping &&
            pending <= sequence
        {
            self.pending_ping = None;
            let rtt = sent_at.elapsed();
            self.rtt_metric.observe(rtt.as_micros());
            return Some(rtt);
        }
        None
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum PendingAuth {
    Hello { peer_addr: SocketAddr },
    Proof { idx: usize, challenge: [u8; 32], peer_addr: SocketAddr },
    Handshake { idx: usize, peer_addr: SocketAddr, flow_token: Option<Token> },
}

pub(crate) struct Connectors {
    pub(crate) group: Group,
    pub(crate) flow_group: Group,
    /// By connector index. Validators added live go at the end: stored
    /// orders name the index.
    pub(crate) infos: Vec<ConnectorInfo>,
    pub(crate) identity_to_info: FxHashMap<Address, usize>,
    /// Sockets still logging in, and since when they are in their step.
    pending_auth: FxHashMap<Token, (Instant, PendingAuth)>,
    token_to_info: FxHashMap<Token, usize>,

    /// `ShredReceiverAddresses` then `ShredRetransmitReceiverAddresses`.
    shred_receiver_frames: [Box<[u8]>; 2],
    /// Sockets due both frames, sent after the poll.
    shred_receivers_due: Vec<Token>,

    next_ping: u64,
    ping_resend: Repeater,
    leader_ping_resend: Repeater,

    control_rx: rtrb::Consumer<ControlMessage>,

    to_send: Vec<(Token, ToConnector)>,
    to_disconnect: Vec<Token>,
    cc_check_due: bool,
}

impl Connectors {
    pub(crate) fn new(
        group: Group,
        flow_group: Group,
        configs: &[ConnectorConfig],
        shred_receivers: &[SocketAddr],
        shred_retransmit_receivers: &[SocketAddr],
        control_rx: rtrb::Consumer<ControlMessage>,
    ) -> Self {
        let mut connectors = Self {
            group,
            flow_group,
            infos: Vec::with_capacity(configs.len()),
            identity_to_info: FxHashMap::with_capacity_and_hasher(configs.len(), FxBuildHasher),
            pending_auth: FxHashMap::with_capacity_and_hasher(configs.len(), FxBuildHasher),
            token_to_info: FxHashMap::with_capacity_and_hasher(configs.len(), FxBuildHasher),
            shred_receiver_frames: [
                RelayToConnector::ShredReceiverAddresses(shred_receivers.to_vec()),
                RelayToConnector::ShredRetransmitReceiverAddresses(
                    shred_retransmit_receivers.to_vec(),
                ),
            ]
            .map(|message| wincode::serialize(&message).unwrap().into_boxed_slice()),
            ping_resend: Repeater::every(Duration::from_secs(1)),
            leader_ping_resend: Repeater::every(LEADER_PING_INTERVAL.into()),
            next_ping: 0,
            control_rx,
            shred_receivers_due: Vec::with_capacity(configs.len()),
            to_send: Vec::with_capacity(configs.len()),
            to_disconnect: Vec::with_capacity(configs.len()),
            cc_check_due: false,
        };
        for config in configs {
            connectors.add(config);
        }
        connectors
    }

    pub(crate) fn add(&mut self, c: &ConnectorConfig) {
        let idx = self.infos.len();
        assert!(
            self.identity_to_info.insert(c.identity, idx).is_none(),
            "duplicate connector identity: {}",
            c.identity
        );
        self.infos.push(ConnectorInfo {
            expected_identity: c.identity,
            serialized_info: Vec::with_capacity(1024),
            token: None,
            flow_token: None,
            flow_rejoined: false,
            peer_addr: None,
            pending_ping: None,
            rtt_metric: CONNECTOR_RTT_US.with_label_values(&[&c.identity.to_string()]),
            bbr_metric: CONNECTOR_TCP_BBR.with_label_values(&[&c.identity.to_string()]),
            tcp_cc: TcpCc::default(),
            disable_preconfs: c.disable_preconfs,
            chain: None,
        });
    }

    /// Login timeouts, admin requests and pings.
    pub(crate) fn tick(
        &mut self,
        now: Instant,
        sequencer: &mut Sequencer,
        mut tpu_receiver: Option<&mut TpuReceivers>,
    ) {
        self.expire_pending(now);
        while let Ok(message) = self.control_rx.pop() {
            match message {
                ControlMessage::DeleteFailsafe { identity } => self.delete_failsafe(identity),
                ControlMessage::KickConnector { identity, response_tx } => {
                    let result = self.kick(identity, sequencer);
                    if let (KickConnectorResult::Kicked, Some(receiver)) =
                        (&result, &mut tpu_receiver)
                    {
                        receiver.on_deactivated(&identity);
                    }
                    let _ = response_tx.send(result);
                }
            }
        }
        let ping_all = self.ping_resend.fired_at(now);
        let ping_leaders = self.leader_ping_resend.fired_at(now);
        self.cc_check_due |= ping_all;
        if ping_all || ping_leaders {
            let sequence = self.next_ping;
            self.next_ping = sequence.wrapping_add(1);
            for info in &mut self.infos {
                let Some(token) = info.token else { continue };
                if !ping_all && sequencer.leader_state(&info.expected_identity).is_none() {
                    continue;
                }
                if sequencer.is_connected(&info.expected_identity) {
                    info.pending_ping.get_or_insert((sequence, now));
                } else {
                    info.pending_ping = None;
                }
                self.to_send.push((token, ToConnector::Message(RelayToConnector::Ping(sequence))));
            }
        }
    }

    pub(crate) fn on_activated(&mut self, idx: usize) {
        self.shred_receivers_due.extend(self.infos[idx].token);
    }

    /// Advances `token`'s login. Returns its connector and handshake once the
    /// session is ready.
    pub(crate) fn on_login_frame(
        &mut self,
        token: Token,
        payload: &[u8],
    ) -> Option<(usize, HandshakeV2)> {
        let Some(&(_, auth)) = self.pending_auth.get(&token) else {
            warn!(?token, "message from unknown connector socket");
            self.disconnect(token);
            return None;
        };
        let step = match auth {
            PendingAuth::Hello { peer_addr } => {
                on_client_hello(&self.identity_to_info, token, peer_addr, payload)
            }
            PendingAuth::Proof { idx, challenge, peer_addr } => on_auth_proof(
                token,
                idx,
                self.infos[idx].expected_identity,
                challenge,
                peer_addr,
                payload,
            ),
            PendingAuth::Handshake { idx, peer_addr, flow_token } => {
                let Some(login) = on_handshake(token, self.infos[idx].expected_identity, payload)
                else {
                    self.disconnect(token);
                    return None;
                };
                let info = &mut self.infos[idx];
                let handshake = match login {
                    SessionLogin::Handshake(handshake) => handshake,
                    SessionLogin::Join if info.token.is_none() => {
                        warn!(identity = %info.expected_identity, "connector flow socket has no session to join");
                        self.disconnect(token);
                        return None;
                    }
                    SessionLogin::Join => {
                        self.end_session(token);
                        self.join_flow(token, idx);
                        return None;
                    }
                };
                self.pending_auth.remove(&token);
                // Moves `token` from login to ready, replacing the connector's
                // previous session.
                self.token_to_info.insert(token, idx);
                info.pending_ping = None;
                info.peer_addr = Some(peer_addr);
                info.chain = None;
                info.tcp_cc = TcpCc::default();
                info.bbr_metric.set(0);
                let previous_flow = info.flow_token.take();
                if let Some(previous) = info.token.replace(token) {
                    warn!(identity = %info.expected_identity, "connector reconnected; closing its previous session");
                    // `info.token` is already `token`, so this leaves it bound.
                    self.disconnect(previous);
                }
                if let Some(flow) = previous_flow {
                    self.disconnect(flow);
                }
                if let Some(flow) = flow_token {
                    self.join_flow(flow, idx);
                }
                return Some((idx, handshake));
            }
        };

        match step {
            Ok((next, reply)) => {
                self.pending_auth.insert(token, (Instant::now(), next));
                self.to_send.push((token, ToConnector::Bootstrap(reply)));
            }
            Err(reason) => {
                let reply = BootstrapFrame::Rejected { reason };
                self.to_send.push((token, ToConnector::Bootstrap(reply)));
                self.disconnect(token);
            }
        }

        None
    }

    fn accept_flow(&mut self, token: Token, peer_addr: SocketAddr) {
        let ip = peer_addr.ip();
        let ready =
            self.infos.iter().enumerate().filter_map(|(idx, info)| {
                (info.peer_addr?.ip() == ip).then_some((idx, info.token?))
            });
        let pending = self.pending_auth.iter().filter_map(|(&login, &(_, auth))| match auth {
            PendingAuth::Handshake { idx, peer_addr: tcp_addr, .. } if tcp_addr.ip() == ip => {
                Some((idx, login))
            }
            _ => None,
        });
        let mut candidate: Option<(usize, Token)> = None;
        let mut ambiguous = false;
        for (idx, login) in ready.chain(pending) {
            match candidate {
                Some((current, _)) if current != idx => ambiguous = true,
                Some((_, newest)) if newest.0 > login.0 => {}
                _ => candidate = Some((idx, login)),
            }
        }
        let Some((idx, login)) = candidate.filter(|_| !ambiguous) else {
            warn!(?token, %peer_addr, "UDP peer has no unique authenticated TCP connection");
            self.disconnect(token);
            return;
        };
        if self.infos[idx].token == Some(login) {
            self.join_flow(token, idx);
        } else if let Some((_, PendingAuth::Handshake { flow_token, .. })) =
            self.pending_auth.get_mut(&login)
        {
            if let Some(previous) = flow_token.replace(token) {
                self.disconnect(previous);
            }
        }
    }

    fn join_flow(&mut self, token: Token, idx: usize) {
        self.token_to_info.insert(token, idx);
        self.infos[idx].flow_rejoined = true;
        if let Some(previous) = self.infos[idx].flow_token.replace(token) {
            self.disconnect(previous);
        }
    }

    fn delete_failsafe(&mut self, identity: Address) {
        let Some(&idx) = self.identity_to_info.get(&identity) else {
            warn!(%identity, "delete-failsafe requested for unknown connector");
            return;
        };

        let Some(token) = self.infos[idx].token else {
            warn!(%identity, "delete-failsafe requested while connector disconnected");
            return;
        };

        self.queue(token, RelayToConnector::DeleteFailsafe);
        info!(%identity, "sent delete-failsafe to connector");
    }

    /// Unbinds `token` now, so its later frames find no session, and closes
    /// it after the poll.
    /// The connector whose session it ended, if any.
    pub(crate) fn disconnect(&mut self, token: Token) -> Option<Address> {
        self.to_disconnect.push(token);
        self.end_session(token)
    }

    /// Forgets `token`. Safe to call twice: whoever gets there second finds
    /// nothing.
    /// The connector whose session it ended, if any.
    pub(crate) fn end_session(&mut self, token: Token) -> Option<Address> {
        if let Some((_, auth)) = self.pending_auth.remove(&token) {
            if let PendingAuth::Handshake { flow_token: Some(flow), .. } = auth {
                self.to_disconnect.push(flow);
            }
            return None;
        }
        let Some(idx) = self.token_to_info.remove(&token) else {
            for (_, auth) in self.pending_auth.values_mut() {
                if let PendingAuth::Handshake { flow_token, .. } = auth &&
                    *flow_token == Some(token)
                {
                    *flow_token = None;
                    break;
                }
            }
            return None;
        };
        let info = &mut self.infos[idx];
        if info.flow_token == Some(token) {
            info.flow_token = None;
            return None;
        }
        // A reconnect may have bound a new token before the old one's
        // `Disconnected` arrived.
        if info.token != Some(token) {
            return None;
        }
        info.token = None;
        info.peer_addr = None;
        info.serialized_info.clear();
        info.tcp_cc = TcpCc::default();
        info.bbr_metric.set(0);
        if let Some(flow) = info.flow_token.take() {
            self.token_to_info.remove(&flow);
            self.to_disconnect.push(flow);
        }
        warn!(identity = %info.expected_identity, "connector disconnected");
        Some(info.expected_identity)
    }

    /// Rejects every login that has run past `CONNECTOR_AUTH_TIMEOUT`.
    fn expire_pending(&mut self, now: Instant) {
        let expired: Vec<Token> = self
            .pending_auth
            .iter()
            .filter(|(_, (since, _))| {
                Nanos::from(now.saturating_sub(*since)) >= CONNECTOR_AUTH_TIMEOUT
            })
            .map(|(&token, _)| token)
            .collect();
        for token in expired {
            warn!(?token, "connector login timed out");
            let reason = RejectReason::Timeout;
            self.to_send.push((token, ToConnector::Bootstrap(BootstrapFrame::Rejected { reason })));
            self.disconnect(token);
        }
    }

    pub(crate) fn log_status(&self, sequencer: &Sequencer) {
        for info in &self.infos {
            info!(
                identity = %info.expected_identity,
                connected = info.token.is_some(),
                flow = info.flow_token.is_some(),
                active = sequencer.is_connected(&info.expected_identity),
                tcp_cc = info.tcp_cc.active.unwrap_or("unknown"),
                "connector status"
            );
        }
    }

    fn kick(&mut self, identity: Address, sequencer: &mut Sequencer) -> KickConnectorResult {
        let Some(&idx) = self.identity_to_info.get(&identity) else {
            warn!(%identity, "kick requested for unknown connector");
            return KickConnectorResult::UnknownConnector;
        };

        let Some(token) = self.infos[idx].token else {
            warn!(%identity, "kick requested while connector disconnected");
            return KickConnectorResult::ConnectorDisconnected;
        };
        if let Some(leader_state) = sequencer.leader_state(&identity) {
            let current_slot = sequencer.current_slot();
            warn!(%identity, current_slot, leader_state, "refusing unsafe connector kick");
            return KickConnectorResult::Unsafe { current_slot, leader_state };
        }

        self.disconnect(token);
        let ended = sequencer.deactivate(&identity);
        safe_assert!(ended.is_none(), "kicks are refused while leading");
        info!(%identity, "kicked active connector session");

        KickConnectorResult::Kicked
    }

    pub(crate) fn queue(&mut self, token: Token, message: RelayToConnector<'static>) {
        self.to_send.push((token, ToConnector::Message(message)));
    }

    pub(crate) fn queue_to(&mut self, idx: usize, message: RelayToConnector<'static>) {
        if let Some(token) = self.infos[idx].token {
            self.queue(token, message);
        }
    }

    /// Switches idle connector TCP sockets between `cubic` and `bbr` based on
    /// smoothed ping RTT.
    pub(crate) fn sync_tcp_congestion(
        &mut self,
        net: &Network,
        now: Instant,
        sequencer: &Sequencer,
    ) {
        if !std::mem::take(&mut self.cc_check_due) {
            return;
        }
        for info in &mut self.infos {
            let Some(token) = info.token else { continue };
            if info.tcp_cc.active.is_none() {
                info.tcp_cc.active = match net.tcp_congestion(token).as_deref() {
                    Ok("cubic") => Some("cubic"),
                    Ok("bbr") => Some("bbr"),
                    Ok(_) => Some("other"),
                    Err(err) if err.kind() == std::io::ErrorKind::Unsupported => {
                        Some("unsupported")
                    }
                    Err(_) => continue,
                };
                info.bbr_metric.set(i64::from(info.tcp_cc.active == Some("bbr")));
            }
            if info.tcp_cc.active == Some("unsupported") {
                continue;
            }
            let Some(srtt) = sequencer.srtt(&info.expected_identity).map(Nanos::from) else {
                continue;
            };
            let want = if srtt >= BBR_ENTER_RTT {
                Some(("bbr", BBR_ENTER_HOLD))
            } else if srtt < BBR_EXIT_RTT {
                Some(("cubic", BBR_EXIT_HOLD))
            } else {
                None
            };
            let Some((target, hold)) =
                want.filter(|(target, _)| Some(*target) != info.tcp_cc.active)
            else {
                info.tcp_cc.pending = None;
                continue;
            };
            let since = match info.tcp_cc.pending {
                Some((prev, since)) if prev == target => since,
                _ => {
                    info.tcp_cc.pending = Some((target, now));
                    continue;
                }
            };
            if Nanos::from(now.saturating_sub(since)) < hold ||
                info.tcp_cc.retry_after.is_some_and(|after| now < after) ||
                sequencer.leader_state(&info.expected_identity).is_some() ||
                net.pending_write_bytes(token) != Some(0)
            {
                continue;
            }
            match net.set_tcp_congestion(token, target) {
                Ok(()) => {
                    let from = info.tcp_cc.active.replace(target);
                    info.tcp_cc.pending = None;
                    info.tcp_cc.retry_after = None;
                    info.bbr_metric.set(i64::from(target == "bbr"));
                    info!(
                        identity = %info.expected_identity,
                        from = from.unwrap_or("unknown"),
                        to = target,
                        srtt_us = srtt.as_micros_u64(),
                        "switched connector TCP congestion control"
                    );
                }
                Err(err) => {
                    if info.tcp_cc.retry_after.replace(now + CC_RETRY_BACKOFF).is_none() {
                        warn!(
                            identity = %info.expected_identity,
                            target,
                            %err,
                            "failed to switch connector TCP congestion control"
                        );
                    }
                }
            }
        }
    }

    pub(crate) fn flush(&mut self, net: &mut Network) {
        for (token, frame) in self.to_send.drain(..) {
            net.send_with(token, |buf| match &frame {
                ToConnector::Bootstrap(frame) => {
                    buf.extend_from_slice(&BOOTSTRAP_MAGIC);
                    wincode::serialize_into(buf, frame).unwrap();
                }
                ToConnector::Message(message) => wincode::serialize_into(buf, message).unwrap(),
            });
        }
        for token in self.shred_receivers_due.drain(..) {
            for frame in &self.shred_receiver_frames {
                net.send_with(token, |buf| buf.extend_from_slice(frame));
            }
        }
        for token in self.to_disconnect.drain(..) {
            net.disconnect(token);
        }
    }
}

enum ToConnector {
    Bootstrap(BootstrapFrame),
    Message(RelayToConnector<'static>),
}

impl State {
    pub(crate) fn on_connector_event(
        &mut self,
        event: &NetworkEvent<'_>,
        now: IngestionTime,
        p: &RelaySpineProducers,
    ) {
        match *event {
            NetworkEvent::Accepted { group, token, peer_addr } => {
                if group == self.connectors.flow_group {
                    self.connectors.accept_flow(token, peer_addr);
                } else {
                    let auth = PendingAuth::Hello { peer_addr };
                    self.connectors.pending_auth.insert(token, (Instant::now(), auth));
                }
            }
            NetworkEvent::Disconnected { group: _, token, peer_addr: _ } => {
                if let Some(identity) = self.connectors.end_session(token) {
                    self.deactivate(&identity);
                }
            }
            NetworkEvent::Message { group, token, payload, send_ts: _ } => {
                let is_udp = group == self.connectors.flow_group;
                if let Some(&idx) = self.connectors.token_to_info.get(&token) {
                    self.on_connector_message(idx, token, payload, now, p);
                } else if is_udp {
                    warn!(?token, "UDP order arrived before TCP handshake");
                    self.connectors.disconnect(token);
                } else if let Some((idx, handshake)) =
                    self.connectors.on_login_frame(token, payload)
                {
                    self.on_connector_ready(idx, handshake, p);
                }
            }
            NetworkEvent::Connected { .. } => {
                unreachable!("connector group has no outbound endpoints")
            }
        }
    }

    /// Closes `token`'s session; its connector is no longer active here.
    fn close_connector_session(&mut self, token: Token) {
        if let Some(identity) = self.connectors.disconnect(token) {
            self.deactivate(&identity);
        }
    }

    fn deactivate(&mut self, identity: &Address) {
        self.events.extend(self.sequencer.deactivate(identity));
        if let Some(receiver) = &mut self.tpu_receiver {
            receiver.on_deactivated(identity);
        }
    }

    /// A connector can move to another relay with its session here still up:
    /// only its progress stops.
    pub(crate) fn deactivate_silent_connectors(&mut self, now: Instant) {
        for idx in 0..self.connectors.infos.len() {
            let info = &self.connectors.infos[idx];
            let identity = info.expected_identity;
            let has_flow = info.flow_token.is_some();
            if self.sequencer.is_silent(&identity, has_flow, now) {
                info!(%identity, flow = has_flow, "connector sends no progress; no longer active here");
                self.deactivate(&identity);
            }
        }
    }

    fn on_connector_ready(
        &mut self,
        idx: usize,
        mut handshake: HandshakeV2,
        p: &RelaySpineProducers,
    ) {
        // A new session is active here only once it sends progress.
        self.deactivate(&handshake.identity);
        handshake.jito_tip_weight_bps =
            self.sequencer.set_jito_weight(&handshake.identity, handshake.jito_tip_weight_bps);
        p.produce(ConnectorHandshakeTelemetry {
            timestamp: Nanos::now(),
            connector: handshake.identity,
            conn_version: ArrayStr::from_str_truncate(&handshake.conn_version),
            num_threads: handshake.num_threads,
            filter_ofac: handshake.filter_ofac,
            blacklisted_accounts: handshake.blacklisted_accounts.len() as u32,
            jito_tip_weight_bps: handshake.jito_tip_weight_bps,
        });
        let identity = handshake.identity;
        let info = &mut self.connectors.infos[idx];
        info.serialized_info.clear();
        wincode::serialize_into(&mut info.serialized_info, &RelayToBuilder::ConnectorInfoV2 {
            identity,
            conn_version: handshake.conn_version,
            num_threads: handshake.num_threads,
            filter_ofac: handshake.filter_ofac,
            blacklisted_accounts: handshake.blacklisted_accounts,
            jito_tip_weight_bps: handshake.jito_tip_weight_bps,
        })
        .unwrap();
        info!(%identity, "connector session ready");
    }

    fn on_connector_message(
        &mut self,
        idx: usize,
        token: Token,
        payload: &[u8],
        now: IngestionTime,
        p: &RelaySpineProducers,
    ) {
        let ingested_at = now.real();
        let now = now.internal();
        let identity = self.connectors.infos[idx].expected_identity;
        // A bootstrap frame is only valid before the session is ready.
        let message = match wincode::deserialize::<ConnectorToRelay>(payload) {
            Ok(message) if !is_bootstrap_frame(payload) => message,
            result => {
                warn!(%identity, err = ?result.err(), "invalid connector session frame");
                self.close_connector_session(token);
                return;
            }
        };
        match message {
            ConnectorToRelay::Transaction { order, sent_at, received_at, src_addr, source_uri } => {
                let order = Order::Tx { tx: order, src_addr, source_uri, from_receiver: false };
                self.on_order(idx, &order, received_at, sent_at, p);
            }
            ConnectorToRelay::BundleV2 { bundle, source_uri, received_at, sent_at } => {
                let order = Order::Bundle { bundle, source_uri, from_receiver: false };
                self.on_order(idx, &order, received_at, sent_at, p);
            }
            ConnectorToRelay::Bundle { .. } => {
                warn!(%identity, "dropping a v1 bundle; connectors send v2");
            }
            ConnectorToRelay::ExecutionResult(res) => {
                self.events.extend(self.sequencer.on_execution_result(&identity, now, &res));
                self.builders.queue_flow(&RelayToBuilder::ExecutionResult { identity, res });
                telemetry::record_execution_result(
                    ingested_at,
                    identity,
                    &res,
                    &self.order_store,
                    p,
                );
            }
            ConnectorToRelay::Progress(progress) => {
                let returned = std::mem::take(&mut self.connectors.infos[idx].flow_rejoined);
                if returned || !self.sequencer.is_connected(&identity) {
                    self.connectors.on_activated(idx);
                    if let Some(receiver) = &mut self.tpu_receiver {
                        receiver.on_activated(idx);
                    }
                }
                if returned && let Some(receiver) = &self.jito_receiver {
                    receiver.on_returned(idx, &mut self.connectors);
                }

                let prev_slot = self.sequencer.current_slot();
                let (message, event) = self.sequencer.on_progress(&identity, now, progress);
                self.builders.queue(&RelayToBuilder::ProgressV2 { identity, message });
                let view = *self.sequencer.slot_view();
                if view.slot != prev_slot {
                    p.produce(SlotInfoTelemetry {
                        started_at: ingested_at
                            .saturating_sub(Nanos::from(now.saturating_sub(view.started_at))),
                        received_at: ingested_at,
                        slot: view.slot,
                        leader: view.leader,
                        gbx: self.sequencer.leader_here(view.slot).is_some(),
                    });
                }
                self.events.extend(event);
            }
            // ReadyForTips should be handled relay/connector side. CrankBundle needs
            // nothing here: Agave cranks the Jito tip programs itself.
            ConnectorToRelay::ReadyForTips(_) | ConnectorToRelay::CrankBundle(_) => {}
            ConnectorToRelay::Pong(sequence) => {
                if let Some(rtt) = self.connectors.infos[idx].record_rtt(sequence) {
                    self.sequencer.on_rtt(&identity, rtt);
                }
            }
            ConnectorToRelay::BlockEngineChallengeSignature { challenge, signature } => {
                if let Some(receiver) = &mut self.jito_receiver {
                    receiver.on_signature(idx, challenge, &signature, now);
                } else {
                    warn!(%identity, "block engine challenge signature without a Jito receiver");
                }
            }
            ConnectorToRelay::Stats(stats) => {
                for stat in stats.0 {
                    p.produce(ConnectorStatTelemetry {
                        received_at: ingested_at,
                        connector: identity,
                        name: ArrayStr::from_str_truncate(stat.name),
                        value: stat.value,
                    });
                }
            }
            ConnectorToRelay::Handshake(_) |
            ConnectorToRelay::HandshakeV2(_) |
            ConnectorToRelay::JoinSession => {
                warn!(%identity, ?token, "connector sent a handshake or join on a socket already in its session; closing that socket");
                self.close_connector_session(token);
            }
        }
    }
}

fn on_client_hello(
    identity_to_info: &FxHashMap<Address, usize>,
    token: Token,
    peer_addr: SocketAddr,
    payload: &[u8],
) -> Result<(PendingAuth, BootstrapFrame), RejectReason> {
    let hello = match decode_bootstrap_frame(payload) {
        Ok(BootstrapFrame::ClientHello(hello)) => hello,
        frame => {
            warn!(?token, ?frame, "expected connector client hello");
            return Err(RejectReason::InvalidHello);
        }
    };
    let Some(&idx) = identity_to_info.get(&hello.identity) else {
        let reason = RejectReason::UnknownIdentity;
        warn!(%peer_addr, identity = %hello.identity, ?reason, "connector client hello rejected");
        return Err(reason);
    };

    let challenge = rand::rng().random();
    let next = PendingAuth::Proof { idx, challenge, peer_addr };
    Ok((next, BootstrapFrame::ServerHello(ServerHello { challenge })))
}

fn on_auth_proof(
    token: Token,
    idx: usize,
    identity: Address,
    challenge: [u8; 32],
    peer_addr: SocketAddr,
    payload: &[u8],
) -> Result<(PendingAuth, BootstrapFrame), RejectReason> {
    let proof = match decode_bootstrap_frame(payload) {
        Ok(BootstrapFrame::AuthProof(proof)) => proof,
        frame => {
            warn!(?token, ?frame, "expected connector auth proof");
            return Err(RejectReason::InvalidProof);
        }
    };
    if !verify_auth_proof(&identity, &proof, &challenge) {
        warn!(?token, %identity, "connector auth proof verification failed");
        return Err(RejectReason::InvalidProof);
    }
    let next = PendingAuth::Handshake { idx, peer_addr, flow_token: None };
    Ok((next, BootstrapFrame::Accepted))
}

/// How an authenticated socket enters its connector's session.
enum SessionLogin {
    /// Starts a new session, replacing any previous one.
    Handshake(HandshakeV2),
    /// Joins the ready session as a flow socket.
    Join,
}

/// The session handshake or join, if it is one and a handshake matches the
/// authenticated `identity`. A bad one is refused without a reply.
fn on_handshake(token: Token, identity: Address, payload: &[u8]) -> Option<SessionLogin> {
    if is_bootstrap_frame(payload) {
        warn!(?token, "expected connector session handshake");
        return None;
    }
    let handshake = match wincode::deserialize(payload) {
        Ok(ConnectorToRelay::Handshake(handshake)) => HandshakeV2 {
            identity: handshake.identity,
            conn_version: handshake.conn_version,
            num_threads: handshake.num_threads,
            filter_ofac: handshake.filter_ofac,
            blacklisted_accounts: Vec::new(),
            jito_tip_weight_bps: 10_000,
        },
        Ok(ConnectorToRelay::HandshakeV2(handshake)) => handshake,
        Ok(ConnectorToRelay::JoinSession) => return Some(SessionLogin::Join),
        Ok(_) => {
            warn!(?token, "connector sent session data before handshake");
            return None;
        }
        Err(err) => {
            warn!(?token, ?err, "invalid connector session handshake");
            return None;
        }
    };
    if handshake.identity != identity || handshake.num_threads == 0 {
        warn!(
            ?token,
            authenticated_identity = %identity,
            reported_identity = %handshake.identity,
            threads = handshake.num_threads,
            "connector session handshake rejected"
        );
        return None;
    }
    Some(SessionLogin::Handshake(handshake))
}

#[cfg(test)]
mod tests {
    use flux::spine::FluxSpine;
    use gbx_common::rpc::RpcEndpoint;
    use gbx_types::{SlotProgress, ffi_safety::FfiOption};

    use super::*;
    use crate::{config::Config, network::NetworkTile, order_store::OrderStore, spine::RelaySpine};

    const CONFIG: &str = r#"
        instance_id = "TEST"
        network_core = 1
        data_gatherer_core = 2
        rpc_url = "http://127.0.0.1:1"
        connector_listen_addr = "127.0.0.1:0"
        cost_pacer_intercept = 0.3
        shred_receiver_addresses = ["127.0.0.1:1"]
        shredstream_addr = "127.0.0.1:1"
        validators_path = "validators.toml"
        jito_block_engines = ["127.0.0.1"]
        builders = []
        [logging.stdout]
        enabled = false
        level = "info"
        [logging.file]
        enabled = false
        level = "info"
        max_days = 1
    "#;
    const VALIDATORS: &str = r#"
        [[tpu_receivers]]
        id = "tpu-1"
        addr = "127.0.0.1:1"
        [[validators]]
        identity = "So11111111111111111111111111111111111111112"
        round_duration_ms = 50
        tpu_receiver = { port_index = 0, home = "tpu-1" }
    "#;
    const SESSION: Token = Token(1 << 20);

    /// A relay whose one connector has a session, but is not active yet.
    struct Relay {
        tile: NetworkTile,
        producers: RelaySpineProducers,
        identity: Address,
        now: Instant,
        _dir: tempfile::TempDir,
    }

    impl Relay {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("relay.toml");
            std::fs::write(&path, CONFIG).unwrap();
            std::fs::write(dir.path().join("validators.toml"), VALIDATORS).unwrap();
            let config = Config::load(path.to_str().unwrap());
            let rpc = RpcEndpoint::new("http://127.0.0.1:1", None).unwrap();
            let mut tile = NetworkTile::new(
                &config,
                rpc,
                rtrb::RingBuffer::new(1).1,
                rtrb::RingBuffer::new(1).1,
                OrderStore::new(64),
            );
            let producers = RelaySpine::new_with_base_dir(dir.path(), None).attach_producers(&tile);
            let identity = config.connectors[0].identity;
            tile.state.connectors.infos[0].token = Some(SESSION);
            tile.state.connectors.token_to_info.insert(SESSION, 0);
            Self { tile, producers, identity, now: Instant::now(), _dir: dir }
        }

        /// The connector starts `slot`. What the relay sends it for that.
        fn progress(&mut self, slot: u64) -> Vec<&'static str> {
            let progress = ConnectorToRelay::Progress(SlotProgress {
                slot_num: slot,
                observed_at: Nanos::now(),
                current_slot_progress: 0,
                slot_duration_override_ms: FfiOption::None,
                next_leadership: FfiOption::None,
                latest_blockhash: FfiOption::None,
            });
            let state = &mut self.tile.state;
            let event = NetworkEvent::Message {
                group: state.connectors.group,
                token: SESSION,
                payload: &wincode::serialize(&progress).unwrap(),
                send_ts: Nanos::now(),
            };
            state.on_connector_event(
                &event,
                IngestionTime::new(Nanos::now(), self.now),
                &self.producers,
            );

            self.tick_jito();
            let state = &mut self.tile.state;
            state.tpu_receiver.as_mut().unwrap().flush(&mut self.tile.net, &mut state.connectors);
            let shreds = state.connectors.shred_receivers_due.drain(..).map(|_| "shred receivers");
            let messages =
                state.connectors.to_send.drain(..).filter_map(|(_, frame)| match frame {
                    ToConnector::Message(RelayToConnector::TpuAddress(_)) => Some("TPU address"),
                    ToConnector::Message(RelayToConnector::BlockEngineSubscriptions(true)) => {
                        Some("Jito subscriptions")
                    }
                    _ => None,
                });
            shreds.chain(messages).collect()
        }

        fn tick_jito(&mut self) {
            let state = &mut self.tile.state;
            state.jito_receiver.as_mut().unwrap().tick(
                &mut self.tile.jito_client,
                self.now,
                &mut state.connectors,
                &state.sequencer,
            );
        }

        fn wait(&mut self, millis: u64) {
            self.now += Duration::from_millis(millis);
            self.tile.state.deactivate_silent_connectors(self.now);
        }
    }

    #[test]
    fn a_returning_connector_gets_its_relay_state_again() {
        let all = ["shred receivers", "TPU address", "Jito subscriptions"];
        let sorted = |mut sent: Vec<&'static str>| {
            sent.sort_unstable_by_key(|message| all.iter().position(|m| m == message));
            sent
        };
        let mut relay = Relay::new();
        assert_eq!(sorted(relay.progress(1)), all);
        relay.wait(200);
        assert_eq!(relay.progress(2), [""; 0]);

        // It returns before its silence shows.
        relay.tile.state.connectors.join_flow(Token(SESSION.0 + 1), 0);
        relay.wait(200);
        assert_eq!(sorted(relay.progress(3)), all);
        relay.wait(200);
        assert_eq!(relay.progress(4), [""; 0]);

        // It returns after, with no new flow.
        relay.wait(3_100);
        assert!(!relay.tile.state.sequencer.is_connected(&relay.identity));
        relay.tick_jito();
        relay.wait(200);
        assert_eq!(sorted(relay.progress(20)), all);
    }

    #[test]
    fn a_silent_connector_deactivates_sooner_without_a_flow() {
        let flow = Token(SESSION.0 + 1);
        let mut relay = Relay::new();
        let is_active = |relay: &Relay| relay.tile.state.sequencer.is_connected(&relay.identity);
        relay.tile.state.connectors.join_flow(flow, 0);
        relay.progress(1);
        relay.wait(1_100);
        assert!(is_active(&relay));

        // It stays while it sends progress.
        relay.progress(2);
        assert!(relay.tile.state.connectors.end_session(flow).is_none());
        relay.wait(900);
        assert!(is_active(&relay));
        relay.progress(3);
        relay.wait(900);
        assert!(is_active(&relay));

        relay.wait(200);
        assert!(!is_active(&relay));
    }
}
