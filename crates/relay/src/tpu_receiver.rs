use std::net::SocketAddr;

use flux::timing::{Duration, Instant, Nanos, Repeater};
use flux_network::{
    Group, Network, NetworkEvent, TcpGroupConfig, Token, UdpConfig, UdpGroupConfigV2,
};
use gbx_types::{
    connector::RelayToConnector,
    tpu_receiver::{RelayToTpuReceiver, TpuReceiverToRelay},
    wire::WireSharableTx,
};
use rustc_hash::FxHashMap;
use solana_address::Address;
use tracing::{info, warn};

use crate::{
    config::{ConnectorConfig, TpuReceiverConfig},
    connectors::Connectors,
    orders::Order,
    stats::LoopStats,
};

/// How long a receiver's flow must stay up, or down, before connectors
/// advertise it, or stop. Senders cache a TPU address for long, so a
/// receiver's restart must not move its validators.
const ADVERTISE_GRACE: Nanos = Nanos::from_secs(5);
/// A connector that sent no progress for this long, several slots, sends it
/// to another relay: it is no longer listed as active here.
const ACTIVE_TIMEOUT: Nanos = Nanos::from_secs(3);

/// What a receiver's flow carried.
#[allow(clippy::large_enum_variant)]
pub(crate) enum ReceiverMessage<'a> {
    Transaction(TpuReceiverTx<'a>),
    /// As `RelayToBuilder::OracleUpdate`.
    OracleUpdate {
        tx: WireSharableTx<'a>,
        seq: u64,
    },
}

pub(crate) struct TpuReceiverTx<'a> {
    pub(crate) idx: usize,
    pub(crate) order: Order<'a>,
    pub(crate) received_at: Nanos,
    pub(crate) sent_at: Nanos,
}

struct Receiver {
    /// Logs name a receiver by it, never by its address.
    id: String,
    addr: SocketAddr,
    control: Option<Token>,
    flow: Option<Token>,
    /// When the flow last connected or disconnected.
    flow_since: Instant,
    /// The flow's state once it has held for `ADVERTISE_GRACE`.
    advertised: bool,
    /// Its last `TpuAddrs`, resolved again when a validator is added: it may
    /// list validators added there first.
    listed: Vec<(Address, SocketAddr)>,
    /// By connector index.
    tpu_addrs: Vec<Option<SocketAddr>>,
}

struct Validator {
    identity: Address,
    opted_in: bool,
    /// The receivers to advertise, first choice first.
    receivers: Box<[usize]>,
    last_progress: Instant,
    tpu_routed_here: bool,
}

/// The configured TPU receivers. Each sends a validator's transactions to the
/// relay it is active at, so a connector advertises the same receiver
/// whichever relay it is on.
pub(crate) struct TpuReceivers {
    group: Group,
    flow_group: Group,
    receivers: Box<[Receiver]>,
    /// By connector index.
    validators: Vec<Validator>,
    validator_idx: FxHashMap<Address, usize>,
    /// The receivers are due the validators routed here.
    routes_due: bool,
    routed: Vec<Address>,
    /// Connectors due their TPU address.
    tpu_addrs_due: Vec<usize>,
    scan: Repeater,
}

impl TpuReceivers {
    pub(crate) fn new(
        net: &mut Network,
        configs: &[TpuReceiverConfig],
        connectors: &[ConnectorConfig],
    ) -> Self {
        let group =
            net.add_group(TcpGroupConfig { name: "tpu_receiver", ..TcpGroupConfig::default() });
        let flow_group = net.add_group(UdpGroupConfigV2 {
            name: "tpu_receiver_flow",
            socket_buf_size: Some(64 * 1024 * 1024),
            // A receiver that is down must not take the relay down with it.
            udp: UdpConfig { panic_after_unanswered_handshake: None, ..UdpConfig::lan() },
            peer_timeout: Duration::from_secs(1),
            ..UdpGroupConfigV2::default()
        });
        let now = Instant::now();
        let receivers = configs
            .iter()
            .map(|config| {
                let addr = config.addr;
                let _ = net.connect(group, addr);
                let _ = net.connect(flow_group, addr);
                info!(id = config.id, "connecting to the TPU receiver over TCP and UDP");
                Receiver {
                    id: config.id.clone(),
                    addr,
                    control: None,
                    flow: None,
                    flow_since: now,
                    advertised: false,
                    listed: Vec::new(),
                    tpu_addrs: Vec::with_capacity(connectors.len()),
                }
            })
            .collect();
        let mut receivers = Self {
            group,
            flow_group,
            receivers,
            validators: Vec::with_capacity(connectors.len()),
            validator_idx: FxHashMap::default(),
            routes_due: false,
            routed: Vec::with_capacity(connectors.len()),
            tpu_addrs_due: Vec::with_capacity(connectors.len()),
            scan: Repeater::every(Duration::from_millis(100)),
        };
        for (idx, c) in connectors.iter().enumerate() {
            receivers.add(idx, c);
        }
        receivers
    }

    /// `idx` is the next connector index.
    pub(crate) fn add(&mut self, idx: usize, c: &ConnectorConfig) {
        debug_assert_eq!(idx, self.validators.len(), "connectors are added in index order");
        let home = c.tpu_receiver.as_ref().map(|tpu| &tpu.home);
        let first = self.receivers.iter().position(|r| Some(&r.id) == home);
        let rest = (0..self.receivers.len()).filter(|&r| Some(r) != first);
        self.validators.push(Validator {
            identity: c.identity,
            opted_in: c.tpu_receiver.is_some(),
            receivers: first.into_iter().chain(rest).collect(),
            last_progress: Instant::now(),
            tpu_routed_here: false,
        });
        self.validator_idx.insert(c.identity, idx);
        for receiver in &mut self.receivers {
            let addr = receiver.listed.iter().find(|(identity, _)| *identity == c.identity);
            receiver.tpu_addrs.push(addr.map(|&(_, addr)| addr));
        }
    }

    pub(crate) fn owns(&self, group: Group) -> bool {
        group == self.group || group == self.flow_group
    }

    /// Connector `idx` became active here.
    pub(crate) fn on_activated(&mut self, idx: usize) {
        if self.validators[idx].opted_in {
            self.tpu_addrs_due.push(idx);
        }
    }

    pub(crate) fn on_progress(&mut self, idx: usize, now: Instant) {
        let validator = &mut self.validators[idx];
        validator.last_progress = now;
        if !validator.tpu_routed_here {
            validator.tpu_routed_here = true;
            self.routes_due = true;
        }
    }

    /// `identity`'s session here ended: the receivers stop sending its
    /// transactions here at once.
    pub(crate) fn on_deactivated(&mut self, identity: &Address) {
        let validator = &mut self.validators[self.validator_idx[identity]];
        if validator.tpu_routed_here {
            validator.tpu_routed_here = false;
            self.routes_due = true;
        }
    }

    pub(crate) fn tick(&mut self, now: Instant) {
        if !self.scan.fired_at(now) {
            return;
        }
        self.unroute_silent_validators(now);
        self.update_advertised_receivers(now);
    }

    /// A connector can move to another relay with its session here still up:
    /// only its progress stops.
    fn unroute_silent_validators(&mut self, now: Instant) {
        for validator in &mut self.validators {
            let silent = Nanos::from(now.saturating_sub(validator.last_progress)) > ACTIVE_TIMEOUT;
            if validator.tpu_routed_here && silent {
                validator.tpu_routed_here = false;
                self.routes_due = true;
            }
        }
    }

    fn update_advertised_receivers(&mut self, now: Instant) {
        let mut changed = false;
        for receiver in &mut self.receivers {
            if Nanos::from(now.saturating_sub(receiver.flow_since)) < ADVERTISE_GRACE {
                continue;
            }
            let came_up = receiver.flow.is_some() && !receiver.advertised;
            let went_down = receiver.flow.is_none() && receiver.advertised;
            if came_up || went_down {
                receiver.advertised = came_up;
                info!(id = receiver.id, advertised = receiver.advertised, "TPU receiver");
                changed = true;
            }
        }
        if changed {
            self.tpu_addrs_changed();
        }
    }

    pub(crate) fn flush(&mut self, net: &mut Network, connectors: &mut Connectors) {
        if std::mem::take(&mut self.routes_due) {
            self.routed.clear();
            let active = self.validators.iter().filter(|validator| validator.tpu_routed_here);
            self.routed.extend(active.map(|validator| validator.identity));
            let message = RelayToTpuReceiver::Validators(&self.routed);
            for token in self.receivers.iter().filter_map(|receiver| receiver.control) {
                net.send_with(token, |buf| wincode::serialize_into(buf, &message).unwrap());
            }
        }
        for idx in self.tpu_addrs_due.drain(..) {
            let tpu_addr = self.validators[idx].receivers.iter().find_map(|&receiver| {
                let receiver = &self.receivers[receiver];
                receiver.tpu_addrs[idx].filter(|_| receiver.advertised)
            });
            connectors.queue_to(idx, RelayToConnector::TpuAddress(tpu_addr));
        }
    }

    pub(crate) fn handle_event<'a>(
        &mut self,
        event: &NetworkEvent<'a>,
        stats: &mut LoopStats,
    ) -> Option<ReceiverMessage<'a>> {
        if event.group() == self.flow_group {
            self.on_flow_event(event, stats)
        } else {
            self.on_control_event(event);
            None
        }
    }

    fn on_flow_event<'a>(
        &mut self,
        event: &NetworkEvent<'a>,
        stats: &mut LoopStats,
    ) -> Option<ReceiverMessage<'a>> {
        match *event {
            NetworkEvent::Connected { token, peer_addr, .. } => {
                if let Some(receiver) = self.receivers.iter_mut().find(|r| r.addr == peer_addr) {
                    info!(id = receiver.id, "TPU receiver flow connected");
                    receiver.flow = Some(token);
                    receiver.flow_since = Instant::now();
                }
            }
            NetworkEvent::Disconnected { token, .. } => {
                if let Some(receiver) = self.receivers.iter_mut().find(|r| r.flow == Some(token)) {
                    warn!(id = receiver.id, "TPU receiver flow disconnected");
                    receiver.flow = None;
                    receiver.flow_since = Instant::now();
                }
            }
            NetworkEvent::Message { payload, .. } => match wincode::deserialize(payload) {
                Ok(TpuReceiverToRelay::Transaction {
                    tx,
                    received_at,
                    sent_at,
                    src_addr,
                    identity,
                }) => {
                    let idx = *self.validator_idx.get(&identity)?;
                    // Builders count a transaction with a source URI as Jito's.
                    let order = Order::Tx { tx, src_addr, source_uri: None, from_receiver: true };
                    return Some(ReceiverMessage::Transaction(TpuReceiverTx {
                        idx,
                        order,
                        received_at,
                        sent_at,
                    }));
                }
                Ok(TpuReceiverToRelay::OracleUpdate { tx, seq, received_at: _ }) => {
                    return Some(ReceiverMessage::OracleUpdate { tx, seq });
                }
                Ok(TpuReceiverToRelay::TpuAddrs(_)) | Err(_) => stats.tpu_receiver_invalid += 1,
            },
            NetworkEvent::Accepted { .. } => {
                warn!("unexpected TPU receiver flow connection");
            }
        }
        None
    }

    fn on_control_event(&mut self, event: &NetworkEvent<'_>) {
        match *event {
            NetworkEvent::Connected { token, peer_addr, .. } => {
                if let Some(receiver) = self.receivers.iter_mut().find(|r| r.addr == peer_addr) {
                    info!(id = receiver.id, "TPU receiver connected");
                    receiver.control = Some(token);
                    self.routes_due = true;
                }
            }
            NetworkEvent::Disconnected { token, .. } => {
                if let Some(receiver) = self.receivers.iter_mut().find(|r| r.control == Some(token))
                {
                    info!(id = receiver.id, "TPU receiver disconnected");
                    receiver.control = None;
                }
            }
            NetworkEvent::Message { token, payload, .. } => {
                let Ok(TpuReceiverToRelay::TpuAddrs(list)) = wincode::deserialize(payload) else {
                    warn!(?token, "invalid TPU receiver message");
                    return;
                };
                let Some(receiver) = self.receivers.iter_mut().find(|r| r.control == Some(token))
                else {
                    return;
                };
                info!(id = receiver.id, validators = list.len(), "TPU receiver addresses");
                receiver.tpu_addrs.fill(None);
                for &(identity, addr) in &list {
                    // The receiver lists the registry's validators, and may
                    // have read a newer one.
                    if let Some(&idx) = self.validator_idx.get(&identity) {
                        receiver.tpu_addrs[idx] = Some(addr);
                    }
                }
                receiver.listed = list;
                self.tpu_addrs_changed();
            }
            NetworkEvent::Accepted { .. } => {
                warn!("unexpected TPU receiver connection");
            }
        }
    }

    fn tpu_addrs_changed(&mut self) {
        let opted_in = self.validators.iter().enumerate().filter(|(_, v)| v.opted_in);
        self.tpu_addrs_due.extend(opted_in.map(|(idx, _)| idx));
    }
}
