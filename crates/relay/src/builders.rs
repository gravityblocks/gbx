use std::{iter, net::SocketAddr};

use flux::{
    spine::SpineProducers,
    timing::{Duration, Instant, Nanos, Repeater},
};
use flux_network::{Group, Network, NetworkEvent, Token};
use gbx_types::{
    builder::messages::{BuilderId, BuilderToRelay, OfferError},
    connector::RelayToConnector,
};
use rustc_hash::{FxBuildHasher, FxHashMap};
use solana_address::Address;
use tracing::{info, warn};
use wincode::{SchemaWrite, config::DefaultConfig};

use crate::{
    config::{AuctionPolicy, BuilderConfig},
    connectors::ConnectorInfo,
    network::State,
    offers::{ReceivedMiniBlock, decode},
    sequencer::Sequencer,
    spine::RelaySpineProducers,
    telemetry::{self, MiniBlockInfo, MiniBlockTelemetry, OfferOutcome},
};

pub(crate) struct BuilderInfo {
    pub(crate) builder_id: BuilderId,
    pub(crate) addr: SocketAddr,
    /// Handshake accepted: it is sent connector traffic and may send offers
    pub(crate) ready: bool,
    pub(crate) auction: AuctionPolicy,
}

pub(crate) struct Builders {
    pub(crate) group: Group,
    infos: Box<[BuilderInfo]>,
    token_to_info: FxHashMap<Token, usize>,

    connector_info_resend: Repeater,

    /// Progress and connector infos, all broadcast after each poll.
    control: Frames,
    /// Orders and execution results, broadcast within `FLOW_BUDGET`.
    flow: Frames,
    to_disconnect: Vec<Token>,
}

/// How long one loop may spend broadcasting flow; the rest waits a loop.
const FLOW_BUDGET: Nanos = Nanos::from_micros(250);
const BATCH_FRAMES: usize = 512;
const FLOW_FRAME_BYTES: usize = 1024;

/// Frames back to back in one buffer
struct Frames {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl Frames {
    fn with_capacity(frames: usize, frame_bytes: usize) -> Self {
        Self { bytes: Vec::with_capacity(frames * frame_bytes), ends: Vec::with_capacity(frames) }
    }

    fn push<T: SchemaWrite<DefaultConfig, Src = T>>(&mut self, message: &T) {
        wincode::serialize_into(&mut self.bytes, message).unwrap();
        self.ends.push(self.bytes.len());
    }

    fn push_bytes(&mut self, frame: &[u8]) {
        self.bytes.extend_from_slice(frame);
        self.ends.push(self.bytes.len());
    }

    /// Broadcasts batches until `deadline`, keeping the rest in order.
    fn broadcast(&mut self, net: &mut Network, group: Group, deadline: Option<Instant>) {
        let (mut sent, mut start) = (0, 0);
        while sent < self.ends.len() {
            let batch = &self.ends[sent..self.ends.len().min(sent + BATCH_FRAMES)];
            let frames = iter::once(start).chain(batch.iter().copied()).zip(batch.iter().copied());
            net.broadcast_many_with(group, frames, |buf, (from, to)| {
                buf.extend_from_slice(&self.bytes[from..to]);
            });
            sent += batch.len();
            start = self.ends[sent - 1];
            if deadline.is_some_and(|deadline| Instant::now() > deadline) {
                break;
            }
        }
        self.bytes.drain(..start);
        self.ends.drain(..sent);
        for end in &mut self.ends {
            *end -= start;
        }
    }
}

impl Builders {
    pub(crate) fn new(net: &mut Network, group: Group, configs: &[BuilderConfig]) -> Self {
        let mut token_to_info = FxHashMap::with_capacity_and_hasher(configs.len(), FxBuildHasher);
        let infos = configs
            .iter()
            .enumerate()
            .map(|(idx, c)| {
                token_to_info.insert(net.connect(group, c.addr), idx);
                BuilderInfo {
                    builder_id: c.builder_id,
                    addr: c.addr,
                    ready: false,
                    auction: c.auction.clone(),
                }
            })
            .collect();
        Self {
            group,
            infos,
            token_to_info,
            connector_info_resend: Repeater::every(Duration::from_secs(10)),
            control: Frames::with_capacity(64, 1024),
            flow: Frames::with_capacity(BATCH_FRAMES, FLOW_FRAME_BYTES),
            to_disconnect: Vec::with_capacity(configs.len()),
        }
    }

    /// Resends the info of every connector active on this relay: builders
    /// route a connector's offers to the relay that last sent its identity.
    pub(crate) fn tick(
        &mut self,
        now: Instant,
        connectors: &[ConnectorInfo],
        sequencer: &Sequencer,
    ) {
        if self.connector_info_resend.fired_at(now) {
            let active = connectors.iter().filter(|c| {
                !c.serialized_info.is_empty() && sequencer.is_connected(&c.expected_identity)
            });
            for info in active {
                self.control.push_bytes(&info.serialized_info);
            }
        }
    }

    pub(crate) fn queue<T: SchemaWrite<DefaultConfig, Src = T>>(&mut self, message: &T) {
        self.control.push(message);
    }

    pub(crate) fn queue_bytes(&mut self, bytes: &[u8]) {
        self.control.push_bytes(bytes);
    }

    pub(crate) fn queue_flow<T: SchemaWrite<DefaultConfig, Src = T>>(&mut self, message: &T) {
        self.flow.push(message);
    }

    pub(crate) fn log_status(&self) {
        for builder in &self.infos {
            info!(
                builder_id = %builder.builder_id,
                addr = %builder.addr,
                ready = builder.ready,
                "builder status"
            );
        }
    }

    /// All control frames, then flow until `FLOW_BUDGET` runs out.
    /// Writes queued frames, then closes the sockets being disconnected. How
    /// many flow frames wait for the next loop.
    pub(crate) fn flush(&mut self, net: &mut Network) -> usize {
        if !self.control.ends.is_empty() {
            self.control.broadcast(net, self.group, None);
        }
        if !self.flow.ends.is_empty() {
            self.flow.broadcast(net, self.group, Some(Instant::now() + FLOW_BUDGET));
        }
        for token in self.to_disconnect.drain(..) {
            net.disconnect(token);
        }
        self.flow.ends.len()
    }
}

impl State {
    pub(crate) fn on_builder_event(
        &mut self,
        event: &NetworkEvent<'_>,
        received_at: Nanos,
        p: &RelaySpineProducers,
    ) {
        match *event {
            NetworkEvent::Connected { group: _, token, peer_addr: _ } => {
                if let Some(&idx) = self.builders.token_to_info.get(&token) {
                    info!(builder_id = %self.builders.infos[idx].builder_id, "connected to builder");
                }
            }
            NetworkEvent::Disconnected { group: _, token, peer_addr: _ } => {
                if let Some(&idx) = self.builders.token_to_info.get(&token) {
                    let builder = &mut self.builders.infos[idx];
                    builder.ready = false;
                    warn!(builder_id = %builder.builder_id, "builder disconnected");
                }
            }
            NetworkEvent::Message { group: _, token, payload, send_ts: _ } => {
                self.on_builder_message(token, payload, received_at, p);
            }
            NetworkEvent::Accepted { .. } => unreachable!("builder group has no listener"),
        }
    }

    fn on_builder_message(
        &mut self,
        token: Token,
        payload: &[u8],
        received_at: Nanos,
        p: &RelaySpineProducers,
    ) {
        let Some(&idx) = self.builders.token_to_info.get(&token) else {
            warn!(?token, "message from unknown builder");
            return;
        };
        let message = match wincode::deserialize::<BuilderToRelay>(payload) {
            Ok(message) => message,
            Err(err) => {
                warn!(?token, ?err, "failed to decode builder message");
                return;
            }
        };
        match message {
            BuilderToRelay::HandshakeV2 { builder_id } => {
                let builder = &mut self.builders.infos[idx];
                builder.ready = builder_id == builder.builder_id;
                if builder.ready {
                    info!(%builder_id, "builder handshake accepted");
                } else {
                    warn!(
                        reported = %builder_id, expected = %builder.builder_id,
                        "unexpected builder identity; disconnecting"
                    );
                    self.builders.to_disconnect.push(token);
                }
            }
            _ if !self.builders.infos[idx].ready => {
                let builder_id = self.builders.infos[idx].builder_id;
                warn!(%builder_id, "builder message before accepted handshake; dropping");
            }
            BuilderToRelay::MiniBlockV2 { identity, miniblock } => match decode(&miniblock) {
                Ok(miniblock) => self.on_miniblock(idx, identity, &miniblock, received_at, p),
                Err(err) => {
                    let builder_id = self.builders.infos[idx].builder_id;
                    warn!(%builder_id, %err, "failed to decode builder mini-block");
                }
            },
            BuilderToRelay::MiniBlockV3 { identity, miniblock, link } => match decode(&miniblock) {
                Ok(miniblock) => {
                    self.on_miniblock(
                        idx,
                        identity,
                        &ReceivedMiniBlock {
                            link: match &link {
                                Some(link) if !link.fits(miniblock.graph.node_count()) => {
                                    let builder_id = self.builders.infos[idx].builder_id;
                                    info!(%builder_id, "builder's graph link does not fit its graph; sending it unlinked");
                                    None
                                }
                                link => link.as_ref(),
                            },
                            ..miniblock
                        },
                        received_at,
                        p,
                    );
                }
                Err(err) => {
                    let builder_id = self.builders.infos[idx].builder_id;
                    warn!(%builder_id, %err, "failed to decode builder mini-block");
                }
            },
            BuilderToRelay::PreviousTipReceiver { identity, slot, tip_receiver, block_builder } => {
                let connectors = &mut self.connectors;
                let Some(&connector) = connectors.identity_to_info.get(&identity) else {
                    let builder_id = self.builders.infos[idx].builder_id;
                    warn!(%builder_id, %identity, "previous-tip-receiver for unknown connector; dropping");
                    return;
                };
                let Some(token) = connectors.infos[connector].token else {
                    warn!(%identity, "connector not connected; dropping previous-tip-receiver");
                    return;
                };
                let msg =
                    RelayToConnector::PreviousTipReceiver { slot, tip_receiver, block_builder };
                connectors.queue(token, msg);
            }
        }
    }

    fn on_miniblock(
        &mut self,
        idx: usize,
        connector_identity: Address,
        miniblock: &ReceivedMiniBlock<'_>,
        received_at: Nanos,
        p: &RelaySpineProducers,
    ) {
        let builder_id = self.builders.infos[idx].builder_id;
        let graph = &miniblock.graph;
        let info = MiniBlockInfo {
            connector: connector_identity,
            slot: graph.slot,
            index_in_slot: graph.index_in_slot,
            builder_id,
            uuid: graph.uuid,
            reward: miniblock.reward,
            execution_cost: miniblock.execution_cost.into(),
            order_count: graph.node_count() as u32,
        };
        let outcome = self
            .offer(idx, connector_identity, builder_id, miniblock, received_at, p)
            .unwrap_or_else(OfferOutcome::Rejected);
        p.produce(MiniBlockTelemetry::Received {
            timestamp: received_at,
            miniblock: info,
            outcome,
        });
    }

    /// Checks, stores and offers `miniblock`, recording the orders of an
    /// accepted offer.
    fn offer(
        &mut self,
        idx: usize,
        connector_identity: Address,
        builder_id: BuilderId,
        miniblock: &ReceivedMiniBlock<'_>,
        received_at: Nanos,
        p: &RelaySpineProducers,
    ) -> Result<OfferOutcome, OfferError> {
        if !self.builders.infos[idx].auction.accepts(&connector_identity) {
            return Err(OfferError::NotEligible);
        }
        self.sequencer.validate_offer(&connector_identity, builder_id, miniblock)?;
        if let Err(err) = self.order_store.insert_orders(&miniblock.orders) {
            warn!(%builder_id, %err, "mini-block orders not stored");
            return Err(OfferError::OrdersNotStored);
        }
        let graph = &miniblock.graph;
        let dest = self
            .connectors
            .identity_to_info
            .get(&connector_identity)
            .map(|&idx| u16::try_from(idx).expect("connector index fits u16"));
        // Only orders received for `dest` count: a builder should send `dest`
        // just a reference to them, taking them for its connector's own. A
        // builder should send the bytes of orders received for any other
        // connector itself, so the relay adds nothing for those.
        let mut has_receiver_orders = false;
        for node in graph.nodes() {
            let Some(entry) = self.order_store.entry(node.order_ref) else {
                return Err(OfferError::UnknownOrders);
            };
            has_receiver_orders |= dest.is_some() && entry.received_for == dest;
        }
        let miniblock = &ReceivedMiniBlock { has_receiver_orders, ..*miniblock };
        telemetry::record_mini_block_orders(
            received_at,
            connector_identity,
            builder_id,
            graph,
            &self.order_store,
            p,
        );
        let (outcome, event) = self.sequencer.on_offer(&connector_identity, builder_id, miniblock);
        self.events.extend(event);
        Ok(outcome)
    }
}
