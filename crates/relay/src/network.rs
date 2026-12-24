use std::{collections::VecDeque, mem};

use flux::{
    spine::{SpineAdapter, SpineProducers},
    tile::Tile,
    timing::{Duration, IngestionTime, Instant, Nanos, Repeater},
};
use flux_network::{
    Group, Network, NetworkEvent, ReplayPolicy, TcpGroupConfig, UdpGroupConfigV2,
    grpc::{GrpcClient, GrpcClientConfig},
};
use gbx_common::rpc::RpcEndpoint;
use gbx_types::{
    MiniBlockUuid,
    builder::{
        messages::{BuilderId, RelayToBuilder, WireChosenMiniblockV2, WireMiniBlockBudget},
        round_control::{MiniBlockKind, RoundControlStep, WireRoundControlStep},
        typed_bytes::EncodedAs,
        wire_view::GraphView,
    },
    wire::{GraphLink, NodeOrderRef, SlotNum, WireSharableBundle, WireSharableTx},
};
use solana_address::Address;
use tracing::{info, warn};
use wincode::{SchemaRead, WriteResult, io::Writer};

use crate::{
    admin::ControlMessage,
    block_engine::{AuctionEvent, AuctionEventKind},
    builders::Builders,
    config::{Config, ConnectorConfig},
    connectors::{Chain, Connectors},
    jito_receiver::JitoReceiver,
    market_tick::{MarketTick, MarketTicker, TickStamp},
    offers::{StoredMiniBlock, write_connector_message, write_len},
    order_store::OrderStore,
    preconf::PreconfIndexer,
    rpc::spawn_updates,
    sequencer::{Event, Pacing, Sequencer},
    spine::{RelaySpine, RelaySpineProducers},
    stats::{Lap, LoopStats},
    telemetry::{MiniBlockTelemetry, RoundTelemetry},
    tpu_receiver::{ReceiverMessage, TpuReceivers},
};

#[derive(SchemaRead)]
struct BatchHeader {
    slot: u64,
    _parent_slot: u64,
    _start_index: u32,
    _end_index: u32,
    last_in_slot: bool,
}

pub struct NetworkTile {
    net: Network,
    jito_client: GrpcClient,
    state: State,
}

impl NetworkTile {
    #[must_use]
    pub fn new(
        config: &Config,
        rpc_endpoint: RpcEndpoint,
        control_rx: rtrb::Consumer<ControlMessage>,
        added_rx: rtrb::Consumer<Box<[ConnectorConfig]>>,
        order_store: OrderStore,
    ) -> Self {
        let mut net = Network::default();
        let connector_group = net.add_group(TcpGroupConfig {
            name: "connectors",
            socket_buf_size: Some(64 * 1024 * 1024),
            ..TcpGroupConfig::default()
        });
        net.listen(connector_group, config.connector_listen_addr)
            .expect("failed to bind connector listener");
        let connector_flow_group = net.add_group(UdpGroupConfigV2 {
            name: "connector_flow",
            socket_buf_size: Some(64 * 1024 * 1024),
            ..UdpGroupConfigV2::default()
        });
        net.listen(connector_flow_group, config.connector_listen_addr)
            .expect("failed to bind connector UDP listener");
        info!(addr = %config.connector_listen_addr, "listening for connectors over TCP and UDP");
        let tpu_receiver = (!config.tpu_receivers.is_empty())
            .then(|| TpuReceivers::new(&mut net, &config.tpu_receivers, &config.connectors));
        let jito_client = GrpcClient::new(&mut net, GrpcClientConfig::default())
            .expect("default gRPC client config is valid");
        let jito_receiver = JitoReceiver::new(&config.jito_block_engines, &config.connectors);
        let builder_group = net.add_group(TcpGroupConfig {
            name: "builders",
            socket_buf_size: Some(64 * 1024 * 1024),
            reconnect_interval: Duration::from_secs(1),
            replay: ReplayPolicy::Drop,
            ..TcpGroupConfig::default()
        });
        let shredstream_group = net.add_group(
            TcpGroupConfig {
                name: "shredstream_slots",
                replay: ReplayPolicy::Drop,
                ..TcpGroupConfig::default()
            }
            .with_keepalive(),
        );
        let _ = net.connect(shredstream_group, config.shredstream_addr);
        info!("connecting to shredstream");

        let market_tick = MarketTick::new(config.market_tick.as_ref().map(|config| {
            let ticker = MarketTicker::load(config).expect("failed to load market tick keypair");
            info!(signer = %ticker.pubkey(), "market tick key loaded");
            ticker
        }));

        let rpc_rx = spawn_updates(rpc_endpoint, market_tick.is_on());
        let state = State {
            connectors: Connectors::new(
                connector_group,
                connector_flow_group,
                &config.connectors,
                &config.shred_receiver_addresses,
                &config.shred_retransmit_receiver_addresses,
                control_rx,
            ),
            builders: Builders::new(&mut net, builder_group, &config.builders),
            tpu_receiver,
            jito_receiver,
            added_rx,
            sequencer: Sequencer::new(
                &config.connectors,
                Pacing {
                    cost_pacer_intercept: config.cost_pacer_intercept,
                    market_tick_cost: market_tick.cost(),
                },
                rpc_rx,
            ),
            order_store,
            preconf: (!config.preconf_addrs.is_empty()).then(PreconfIndexer::default),
            market_tick,
            open_round: None,
            announced_slot: 0,
            round_control: EncodedSteps::default(),
            events: VecDeque::with_capacity(16),
            stats: LoopStats::default(),
            status_log: Repeater::every(Duration::from_secs(10)),
            session_resend: Repeater::every(Duration::from_secs(10)),
            last_loop: Instant::now(),
            mempool_enabled: config.block_engine.is_some(),
            shredstream_group,
        };
        Self { net, jito_client, state }
    }
}

pub(crate) struct State {
    pub(crate) connectors: Connectors,
    pub(crate) builders: Builders,
    pub(crate) tpu_receiver: Option<TpuReceivers>,
    pub(crate) jito_receiver: Option<JitoReceiver>,
    /// Validators the registry watcher added.
    added_rx: rtrb::Consumer<Box<[ConnectorConfig]>>,
    pub(crate) sequencer: Sequencer,
    pub(crate) order_store: OrderStore,
    preconf: Option<PreconfIndexer>,
    market_tick: MarketTick,
    /// The round the last round control opened, until a later one closes it.
    open_round: Option<LeaderRound>,
    /// The last slot shredstream started.
    announced_slot: SlotNum,
    /// The last round control's steps; its buffers are reused.
    round_control: EncodedSteps,
    pub(crate) events: VecDeque<Event>,
    /// Whether connector orders are handed to the block engine tile.
    pub(crate) mempool_enabled: bool,
    pub(crate) stats: LoopStats,
    status_log: Repeater,
    session_resend: Repeater,
    last_loop: Instant,
    shredstream_group: Group,
}

impl State {
    fn tick(&mut self, now: Instant, jito_client: &mut GrpcClient, lap: &mut Lap) {
        let gap = now.saturating_sub(self.last_loop);
        self.last_loop = now;
        self.stats.loop_gap = self.stats.loop_gap.max(gap);

        while let Ok(added) = self.added_rx.pop() {
            for config in &added {
                self.add_validator(config);
            }
        }
        self.connectors.tick(now, &mut self.sequencer, self.tpu_receiver.as_mut());
        lap.record(&mut self.stats.connectors_tick);

        self.builders.tick(now, &self.connectors.infos, &self.sequencer);
        lap.record(&mut self.stats.builders_tick);

        if let Some(event) = self.sequencer.tick(now) {
            self.events.push_back(event);
        }
        lap.record(&mut self.stats.sequencer_tick);

        if let Some(receiver) = &mut self.tpu_receiver {
            receiver.tick(now);
        }
        if let Some(receiver) = &mut self.jito_receiver {
            receiver.tick(jito_client, now, &mut self.connectors, &self.sequencer);
        }
        if self.events.is_empty() && self.sequencer.is_idle() && self.session_resend.fired_at(now) {
            self.resend_session_state();
        }
    }

    /// Repeats the shred receivers, TPU address and Jito subscription state
    /// sent when a session activated. A connector drops them when it switches
    /// relays, even if it returns while its session here stays open.
    fn resend_session_state(&mut self) {
        for idx in 0..self.connectors.infos.len() {
            let identity = self.connectors.infos[idx].expected_identity;
            if !self.sequencer.is_connected(&identity) ||
                self.sequencer.leader_state(&identity).is_some()
            {
                continue;
            }
            self.connectors.on_activated(idx);
            if let Some(receiver) = &mut self.tpu_receiver {
                receiver.on_activated(idx);
            }
            if let Some(receiver) = &self.jito_receiver {
                receiver.resend(idx, &mut self.connectors);
            }
        }
    }

    fn flush(
        &mut self,
        net: &mut Network,
        now: Instant,
        jito_client: &mut GrpcClient,
        p: &RelaySpineProducers,
        lap: &mut Lap,
    ) {
        if let Some(receiver) = &mut self.tpu_receiver {
            receiver.flush(net, &mut self.connectors);
        }
        if let Some(receiver) = &mut self.jito_receiver {
            receiver.flush(jito_client, net);
        }
        if self.events.is_empty() && self.sequencer.is_idle() {
            self.connectors.sync_tcp_congestion(net, now, &self.sequencer);
        }
        self.connectors.flush(net);
        lap.record(&mut self.stats.connectors_flush);

        let backlog = self.builders.flush(net);
        self.stats.flow_backlog_max = self.stats.flow_backlog_max.max(backlog);
        lap.record(&mut self.stats.builders_flush);

        while let Some(event) = self.events.pop_front() {
            self.dispatch(net, event, p);
        }
        lap.record(&mut self.stats.dispatch);
    }

    /// `now` is the loop's start, before the poll: closer to when the event
    /// arrived than a fresh read.
    fn on_event(&mut self, event: &NetworkEvent<'_>, now: IngestionTime, p: &RelaySpineProducers) {
        if event.group() == self.connectors.group || event.group() == self.connectors.flow_group {
            self.on_connector_event(event, now, p);
        } else if let Some(receiver) = &mut self.tpu_receiver &&
            receiver.owns(event.group())
        {
            match receiver.handle_event(event, &mut self.stats) {
                Some(ReceiverMessage::Transaction(tx)) => {
                    self.on_order(tx.idx, &tx.order, tx.received_at, tx.sent_at, p);
                }
                Some(ReceiverMessage::OracleUpdate { tx, seq }) => {
                    self.builders.queue(&RelayToBuilder::OracleUpdate { seq, order: tx });
                }
                None => {}
            }
        } else if event.group() == self.builders.group {
            self.on_builder_event(event, now.real(), p);
        } else if event.group() == self.shredstream_group {
            self.on_shredstream_event(event, now.internal(), p);
        } else {
            unreachable!("event from unknown network group")
        }
    }

    fn on_shredstream_event(
        &mut self,
        event: &NetworkEvent<'_>,
        now: Instant,
        p: &RelaySpineProducers,
    ) {
        match event {
            NetworkEvent::Message { payload, .. } => {
                if let Ok(batch) = wincode::deserialize::<BatchHeader>(payload) {
                    // The previous slot's last shred, or the slot's own first
                    // shred, starts it.
                    let slot = batch.slot + u64::from(batch.last_in_slot);
                    if slot > self.announced_slot {
                        self.announced_slot = slot;
                        if let Some(leader) = self.sequencer.leader_at(slot) {
                            let gbx = self.sequencer.leader_here(slot).is_some();
                            p.produce(AuctionEvent {
                                leader,
                                slot,
                                kind: AuctionEventKind::NewSlot { gbx },
                            });
                        }
                    }
                    if batch.last_in_slot {
                        self.events.extend(self.sequencer.on_slot_last_shred(batch.slot, now));
                    }
                }
            }
            NetworkEvent::Connected { .. } => info!("shredstream connected"),
            NetworkEvent::Disconnected { .. } => {
                warn!("shredstream disconnected");
            }
            NetworkEvent::Accepted { .. } => {}
        }
    }

    fn log_status(&mut self) {
        let stats = mem::take(&mut self.stats).publish(self.order_store.len());
        info!(slot = self.sequencer.current_slot(), "relay network status: {stats}");
        self.connectors.log_status(&self.sequencer);
        self.builders.log_status();
    }

    fn dispatch(&mut self, net: &mut Network, event: Event, p: &RelaySpineProducers) {
        // Ahead of anything sent for its slot.
        self.market_tick.send_held(
            self.sequencer.current_slot(),
            tick_sender(net, &mut self.connectors, &self.order_store),
        );
        match event {
            Event::StartRound {
                identity,
                previous_chosen,
                budget,
                restrict,
                deadline,
                market_tick_ts,
            } => {
                let chosen = previous_chosen.as_ref().filter(|(leader, mb)| {
                    self.send_chosen(net, *leader, mb, restrict.is_some(), p)
                });
                let not_sent = previous_chosen.is_some() && chosen.is_none();
                // No mini-block of an earlier slot goes out after a later
                // slot's round opens.
                self.end_preconf_slot_before(budget.slot, p);
                // As sent to the connector.
                let chosen = chosen.map(|(leader, mb)| {
                    (*leader, WireChosenMiniblockV2 {
                        graph: EncodedAs::new(mb.graph.bytes()),
                        orders: EncodedAs::new(mb.graph.orders()),
                    })
                });
                // The connector takes graphs only for the slot under way.
                let early = budget.slot > self.sequencer.current_slot();
                let market_tick_telemetry = if let Some(market_tick_ts) = market_tick_ts {
                    self.market_tick.open(
                        identity,
                        budget.slot,
                        budget.index_in_slot,
                        self.tick_stamp(identity, budget.slot, market_tick_ts),
                        if early {
                            None
                        } else {
                            Some(tick_sender(net, &mut self.connectors, &self.order_store))
                        },
                    )
                } else {
                    // Round control lists no tick with the round's open.
                    self.market_tick.clear();
                    None
                };
                // A different leader's slot ends with no `EndSequencing`.
                let handed_over = self.open_round.filter(|open| open.leader != identity);
                self.round_control(net, chosen, RoundControlEnd::OpenRound {
                    leader: identity,
                    budget,
                    tail_winner: restrict,
                });
                self.stats.chosen_not_sent += u64::from(not_sent);
                info!(leader = %identity, slot = budget.slot, index = budget.index_in_slot, tail = restrict.is_some(), early, "round opened");
                let timestamp = Nanos::now();
                let wall_clock = |at: Instant| {
                    let now_mono = Instant::now();
                    if at >= now_mono {
                        timestamp + Nanos::from(at - now_mono)
                    } else {
                        timestamp.saturating_sub(Nanos::from(now_mono - at))
                    }
                };
                // The deadline is the tick's expected close, if the round has a
                // tick.
                p.produce(AuctionEvent {
                    leader: identity,
                    slot: budget.slot,
                    kind: AuctionEventKind::RoundOpened {
                        index_in_slot: budget.index_in_slot,
                        deadline: market_tick_ts.map(wall_clock).into(),
                    },
                });
                if let Some(LeaderRound { leader: connector, round }) = handed_over {
                    p.produce(RoundTelemetry::BlockSealed {
                        timestamp,
                        connector,
                        slot: round.slot,
                    });
                }
                p.produce(match restrict {
                    Some(builder_id) => RoundTelemetry::TailOpened {
                        timestamp,
                        connector: identity,
                        slot: budget.slot,
                        index_in_slot: budget.index_in_slot,
                        builder_id,
                        cost_budget: budget.cost_budget,
                        market_tick: market_tick_telemetry.into(),
                    },
                    None => RoundTelemetry::Opened {
                        timestamp,
                        connector: identity,
                        slot: budget.slot,
                        index_in_slot: budget.index_in_slot,
                        cost_budget: budget.cost_budget,
                        deadline: deadline.map_or(Nanos(0), wall_clock),
                        market_tick: market_tick_telemetry.into(),
                    },
                });
                if let Some((_, mb)) = previous_chosen {
                    self.sequencer.recycle(mb);
                }
            }
            Event::TailDispatch { identity, increment } => {
                let link = increment.link.as_ref();
                let not_sent =
                    !self.send_mini_block_to_connector(net, identity, &increment, link, p);
                self.stats.chosen_not_sent += u64::from(not_sent);
                self.sequencer.recycle(increment);
            }
            Event::EndSequencing { identity, slot, current_slot, last_chosen } => {
                info!(leader = %identity, slot, "sequencing ended");
                let sent =
                    last_chosen.as_ref().filter(|mb| self.send_chosen(net, identity, mb, true, p));
                self.end_preconf_slot_before(slot + 1, p);
                self.stats.chosen_not_sent += u64::from(last_chosen.is_some() && sent.is_none());
                let chosen = sent.map(|mb| {
                    (identity, WireChosenMiniblockV2 {
                        graph: EncodedAs::new(mb.graph.bytes()),
                        orders: EncodedAs::new(mb.graph.orders()),
                    })
                });
                self.market_tick.clear();
                self.round_control(net, chosen, RoundControlEnd::EndSequencing { current_slot });
                if let Some(mb) = last_chosen {
                    self.sequencer.recycle(mb);
                }
                p.produce(RoundTelemetry::BlockSealed {
                    timestamp: Nanos::now(),
                    connector: identity,
                    slot,
                });
            }
        }
    }

    fn send_chosen(
        &mut self,
        net: &mut Network,
        leader: Address,
        mb: &StoredMiniBlock,
        is_last: bool,
        p: &RelaySpineProducers,
    ) -> bool {
        let graph = mb.graph.view();
        p.produce(MiniBlockTelemetry::Chosen {
            timestamp: Nanos::now(),
            connector: leader,
            slot: graph.slot,
            index_in_slot: graph.index_in_slot,
            builder_id: mb.builder_id,
            uuid: graph.uuid,
            is_last,
        });
        // A chosen block restarts the connector's chain.
        if !self.send_mini_block_to_connector(net, leader, mb, None, p) {
            return false;
        }
        self.emit_preconfs(leader, mb, p);
        true
    }

    fn send_mini_block_to_connector(
        &mut self,
        net: &mut Network,
        leader: Address,
        mb: &StoredMiniBlock,
        link: Option<&GraphLink>,
        p: &RelaySpineProducers,
    ) -> bool {
        let graph = &mb.graph.view();
        let Some(Sent { linked_to }) = send_graph_to_connector(
            net,
            &mut self.connectors,
            &self.order_store,
            leader,
            graph,
            mb.graph.orders(),
            mb.has_receiver_orders,
            link,
        ) else {
            return false;
        };
        p.produce(MiniBlockTelemetry::Dispatched {
            timestamp: Nanos::now(),
            connector: leader,
            slot: graph.slot,
            index_in_slot: graph.index_in_slot,
            builder_id: mb.builder_id,
            uuid: graph.uuid,
            linked_to: linked_to.into(),
        });
        true
    }

    fn emit_preconfs(&mut self, leader: Address, mb: &StoredMiniBlock, p: &RelaySpineProducers) {
        let Some(preconf) = self.preconf.as_mut() else {
            return;
        };
        let connectors = &self.connectors;
        if connectors
            .identity_to_info
            .get(&leader)
            .is_some_and(|&i| connectors.infos[i].disable_preconfs)
        {
            return;
        }
        let graph = &mb.graph.view();
        let is_success = (!mb.is_static()).then(|| mb.graph.is_success());
        preconf.on_dispatch(leader, graph, is_success, &self.order_store, |event| p.produce(event));
    }

    /// Ends the preconfirmed slot if it is before `slot`.
    fn end_preconf_slot_before(&mut self, slot: u64, p: &RelaySpineProducers) {
        if let Some(preconf) = self.preconf.as_mut() {
            preconf.end_slot_before(slot, |event| p.produce(event));
        }
    }

    /// Sends every builder round control's steps ([`round_control_steps`]),
    /// one message per leader in turn; the round `end` opens, if any, becomes
    /// the open round.
    fn round_control(
        &mut self,
        net: &mut Network,
        previous_chosen: Option<(Address, WireChosenMiniblockV2<'_>)>,
        end: RoundControlEnd,
    ) {
        self.round_control.clear();
        round_control_steps(
            &mut self.round_control,
            previous_chosen,
            self.open_round.take(),
            self.market_tick.block(),
            end,
            |slot| self.sequencer.leader_here(slot),
        );
        self.open_round = match end {
            RoundControlEnd::OpenRound { leader, budget, tail_winner: _ } => {
                let round = Round { slot: budget.slot, index_in_slot: budget.index_in_slot };
                Some(LeaderRound { leader, round })
            }
            RoundControlEnd::EndSequencing { current_slot: _ } => None,
        };
        let encoded = &self.round_control;
        net.broadcast_many_with(self.builders.group, encoded.runs(), |buf, run| {
            encoded.write_message(run, buf).unwrap();
        });
    }

    /// What `identity`'s tick is signed with, stamped `at`.
    fn tick_stamp(&self, identity: Address, slot: u64, at: Instant) -> TickStamp {
        // Whole ms, as configured: ticks don't convert back to exact nanos.
        let interval_ms =
            Nanos::from(self.sequencer.round_duration(&identity, slot)).as_millis().round();
        // The wall clock plus what is left until `at`, or now if it has passed.
        let timestamp = Nanos::now() + Nanos::from(at.saturating_sub(Instant::now()));
        TickStamp {
            blockhash: self.sequencer.latest_blockhash(),
            timestamp,
            target_interval_ns: interval_ms as u64 * 1_000_000,
        }
    }
}

/// Sends a tick's graph to a leader's connector, as [`MarketTick`] takes it.
fn tick_sender<'a>(
    net: &'a mut Network,
    connectors: &'a mut Connectors,
    order_store: &'a OrderStore,
) -> impl FnOnce(Address, &GraphView<'_>, &[u8]) -> bool + 'a {
    move |leader, graph, orders| {
        send_graph_to_connector(net, connectors, order_store, leader, graph, orders, false, None)
            .is_some()
    }
}

/// Sends `graph` with its `orders` to `leader`'s connector, adding the TPU
/// and Jito receiver orders it references if `has_receiver_orders`, with
/// `link` if its `base` is the chain's length; otherwise as a plain graph,
/// which starts a new chain. `None` if the
/// connector is disconnected or refused it.
#[allow(clippy::too_many_arguments)]
fn send_graph_to_connector(
    net: &mut Network,
    connectors: &mut Connectors,
    order_store: &OrderStore,
    leader: Address,
    graph: &GraphView<'_>,
    orders: &[u8],
    has_receiver_orders: bool,
    link: Option<&GraphLink>,
) -> Option<Sent> {
    let uuid = graph.uuid;
    let Some((idx, token)) = connectors
        .identity_to_info
        .get(&leader)
        .and_then(|&idx| Some((idx, connectors.infos[idx].token?)))
    else {
        warn!(%leader, ?uuid, "leader's connector disconnected; graph not sent");
        return None;
    };
    let dest = Some(u16::try_from(idx).expect("connector index fits u16"));
    // Temporary while TPU receivers are optional: remove once all flow arrives
    // through them.
    let from_receiver = has_receiver_orders.then(|| {
        let entries = graph.nodes().filter_map(|node| {
            let entry = order_store.entry(node.order_ref)?;
            (entry.received_for == dest).then_some((node.order_ref, entry))
        });
        let txs = entries.clone().filter_map(|(order_ref, entry)| match order_ref {
            NodeOrderRef::Tx { .. } => order_store.get(entry.handle),
            NodeOrderRef::Bundle { .. } => None,
        });
        let bundles = entries.filter_map(|(order_ref, entry)| {
            let NodeOrderRef::Bundle { id } = order_ref else { return None };
            let txs = order_store.transactions(entry)?;
            let txs = txs.map(|tx_bytes| WireSharableTx { tx_bytes }).collect();
            Some(WireSharableBundle { ext_uuid: id, txs })
        });
        (txs, bundles)
    });
    let info = &mut connectors.infos[idx];
    let link = link.filter(|link| info.chain.is_some_and(|chain| link.base == chain.len));
    if !net.send_with(token, |buf| {
        write_connector_message(graph, buf, orders, from_receiver, link).unwrap();
    }) {
        warn!(%leader, ?uuid, "leader's connector refused the graph; not sent");
        info.chain = None;
        return None;
    }
    let nodes = graph.node_count() as u32;
    let linked_to = if let (Some(_), Some(chain)) = (link, info.chain.as_mut()) {
        chain.len += nodes;
        Some(chain.start)
    } else {
        info.chain = Some(Chain { start: uuid, len: nodes });
        None
    };
    Some(Sent { linked_to })
}

/// A graph sent to a connector.
struct Sent {
    /// The first graph of the connector's chain, if sent linked to it.
    linked_to: Option<MiniBlockUuid>,
}

impl Tile<RelaySpine> for NetworkTile {
    fn try_init(&mut self, _adapter: &mut SpineAdapter<RelaySpine>) -> bool {
        let started = Instant::now();
        self.state.order_store.fault_in();
        info!(elapsed_ms = started.elapsed().as_millis(), "order store faulted in");
        self.state.last_loop = Instant::now();
        true
    }

    fn loop_body(&mut self, adapter: &mut SpineAdapter<RelaySpine>) {
        let ingestion_t = adapter.ingestion_t();
        let now = ingestion_t.internal();
        let mut lap = Lap::new(now);
        let p = &adapter.producers;
        if self.net.poll_with(|event| {
            let jito = self
                .jito_client
                .on_event(&event, |jito| self.state.on_jito_event(jito, ingestion_t, p));
            if !jito {
                self.state.on_event(&event, ingestion_t, p);
            }
        }) {
            adapter.mark_work();
        }
        lap.record(&mut self.state.stats.poll);

        self.state.tick(now, &mut self.jito_client, &mut lap);
        self.state.flush(&mut self.net, now, &mut self.jito_client, &adapter.producers, &mut lap);

        if self.state.sequencer.is_idle() {
            self.state.order_store.trim();
        }
        if self.state.status_log.fired_at(now) {
            self.state.log_status();
        }
    }
}

/// A round, by its slot and its index in the slot.
#[derive(Clone, Copy, Debug)]
struct Round {
    slot: SlotNum,
    index_in_slot: u32,
}

/// A round and the leader it is for.
#[derive(Clone, Copy, Debug)]
struct LeaderRound {
    leader: Address,
    round: Round,
}

/// Round control's steps in order, encoded back to back.
#[derive(Default)]
struct EncodedSteps {
    bytes: Vec<u8>,
    steps: Vec<EncodedStep>,
}

/// A step's leader, type hash, and its encoding's range in `bytes`.
struct EncodedStep {
    leader: Address,
    id: u64,
    start: usize,
    end: usize,
}

impl EncodedSteps {
    fn clear(&mut self) {
        self.bytes.clear();
        self.steps.clear();
    }

    fn push(&mut self, leader: Address, step: RoundControlStep<'_>) {
        let start = self.bytes.len();
        let id = step.encode_into(&mut self.bytes);
        self.steps.push(EncodedStep { leader, id, start, end: self.bytes.len() });
    }

    /// Each leader's run of steps, in turn: one round control message each.
    fn runs(&self) -> impl Iterator<Item = &[EncodedStep]> {
        self.steps.chunk_by(|a, b| a.leader == b.leader)
    }

    /// Writes `run`, one leader's steps, as `RelayToBuilder::RoundControlV4`,
    /// with no `Vec` of its steps.
    fn write_message(&self, run: &[EncodedStep], mut w: impl Writer) -> WriteResult<()> {
        /// `RelayToBuilder::RoundControlV4`'s tag.
        const TAG: u32 = 14;
        w.write(&TAG.to_le_bytes())?;
        wincode::serialize_into(&mut w, &run[0].leader)?;
        write_len(&mut w, run.len())?;
        for &EncodedStep { leader: _, id, start, end } in run {
            let step = WireRoundControlStep { id, step: &self.bytes[start..end] };
            wincode::serialize_into(&mut w, &step)?;
        }
        Ok(())
    }
}

/// What round control ends with.
#[derive(Clone, Copy)]
enum RoundControlEnd {
    /// `leader`'s round `budget` names opens.
    OpenRound { leader: Address, budget: WireMiniBlockBudget, tail_winner: Option<BuilderId> },
    /// Sequencing ended with `current_slot` under way.
    EndSequencing { current_slot: SlotNum },
}

/// Appends to `steps` round control's steps, in the order the leaders were
/// sent them, each under its own leader: `previous_chosen`, the close of
/// `closed`, then `tick` and the round `end` opens, if any. An early round's
/// tick comes with its open, before the leader is sent it at its slot's start.
/// A round follows the closed one at the next index or at the next slot's
/// first; after a gap, each slot in between that `leader_of` names an active
/// leader of is sealed, as its leader ran it with no graph of ours. When
/// sequencing ends, the gap runs to its `current_slot`.
// TODO: `StartSlot` is never sent; remove it from `RoundControlStep`.
fn round_control_steps(
    steps: &mut EncodedSteps,
    previous_chosen: Option<(Address, WireChosenMiniblockV2<'_>)>,
    closed: Option<LeaderRound>,
    tick: Option<WireChosenMiniblockV2<'_>>,
    end: RoundControlEnd,
    leader_of: impl Fn(SlotNum) -> Option<Address>,
) {
    let (next_slot, sequencing_ends) = match end {
        RoundControlEnd::OpenRound { leader: _, budget, tail_winner: _ } => (budget.slot, false),
        RoundControlEnd::EndSequencing { current_slot } => (current_slot, true),
    };
    if let Some((leader, mini_block)) = previous_chosen {
        steps.push(leader, RoundControlStep::ApplyMiniBlock {
            mini_block,
            kind: MiniBlockKind::Chosen,
        });
    }
    if let Some(LeaderRound { leader, round: closed }) = closed {
        let Round { slot, index_in_slot } = closed;
        // No next round, or one in a later slot, ends the closed round's slot.
        let seals = sequencing_ends || slot < next_slot;
        steps.push(leader, RoundControlStep::CloseRound { slot, index_in_slot, seals });
        if slot + 1 < next_slot {
            warn!(%leader, ?closed, next_slot, "round control skips rounds; sealing our slots in between");
            for between in slot + 1..next_slot {
                if let Some(leader) = leader_of(between) {
                    steps.push(leader, RoundControlStep::CloseRound {
                        slot: between,
                        index_in_slot: 0,
                        seals: true,
                    });
                }
            }
        }
    }
    if let RoundControlEnd::OpenRound { leader, budget, tail_winner } = end {
        if let Some(mini_block) = tick {
            steps.push(leader, RoundControlStep::ApplyMiniBlock {
                mini_block,
                kind: MiniBlockKind::Prefix,
            });
        }
        steps.push(leader, RoundControlStep::OpenRound { budget, tail_winner });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq)]
    enum Step {
        /// The applied mini-block's first graph byte, and its kind.
        ApplyMiniBlock(u8, MiniBlockKind),
        CloseRound(SlotNum, u32, bool),
        OpenRound(SlotNum, u32),
    }

    const CHOSEN: WireChosenMiniblockV2<'static> =
        WireChosenMiniblockV2 { graph: EncodedAs::new(&[1]), orders: EncodedAs::new(&[]) };
    const TICK: WireChosenMiniblockV2<'static> =
        WireChosenMiniblockV2 { graph: EncodedAs::new(&[2]), orders: EncodedAs::new(&[]) };

    /// Leader `n`.
    fn leader(n: u8) -> Address {
        Address::new_from_array([n; 32])
    }

    /// Round control when leader 2 opens `opens` after leader `closed_by`
    /// closed `closed`, or sequencing ended in `current_slot` if nothing
    /// opens; each message as its leader's number and steps.
    fn steps(
        previous_chosen: bool,
        (closed_by, closed): (u8, Option<(SlotNum, u32)>),
        tick: bool,
        opens: Option<(SlotNum, u32)>,
        current_slot: SlotNum,
        leader_of: impl Fn(SlotNum) -> Option<u8>,
    ) -> Vec<(u8, Vec<Step>)> {
        let mut encoded = EncodedSteps::default();
        round_control_steps(
            &mut encoded,
            if previous_chosen { Some((leader(closed_by), CHOSEN)) } else { None },
            closed.map(|(slot, index_in_slot)| LeaderRound {
                leader: leader(closed_by),
                round: Round { slot, index_in_slot },
            }),
            if tick { Some(TICK) } else { None },
            match opens {
                Some((slot, index_in_slot)) => RoundControlEnd::OpenRound {
                    leader: leader(2),
                    budget: WireMiniBlockBudget { slot, index_in_slot, cost_budget: 0 },
                    tail_winner: None,
                },
                None => RoundControlEnd::EndSequencing { current_slot },
            },
            |slot| leader_of(slot).map(leader),
        );
        let mut messages = Vec::new();
        for run in encoded.runs() {
            let mut frame = Vec::new();
            encoded.write_message(run, &mut frame).unwrap();
            let Ok(RelayToBuilder::RoundControlV4 { identity, steps }) =
                wincode::deserialize_exact(&frame)
            else {
                panic!("not a RoundControlV4")
            };
            let steps = steps.iter().map(|step| match step.decode().expect("a known step") {
                RoundControlStep::ApplyMiniBlock { mini_block, kind } => {
                    Step::ApplyMiniBlock(mini_block.graph.bytes()[0], kind)
                }
                RoundControlStep::CloseRound { slot, index_in_slot, seals } => {
                    Step::CloseRound(slot, index_in_slot, seals)
                }
                RoundControlStep::OpenRound { budget, tail_winner: _ } => {
                    Step::OpenRound(budget.slot, budget.index_in_slot)
                }
                RoundControlStep::StartSlot { .. } => panic!("no StartSlot is sent"),
            });
            messages.push((identity.as_ref()[0], steps.collect()));
        }
        messages
    }

    #[test]
    fn steps_come_in_the_leaders_order() {
        assert_eq!(steps(true, (2, Some((10, 2))), true, Some((10, 3)), 10, |_| Some(2)), [(
            2,
            vec![
                Step::ApplyMiniBlock(1, MiniBlockKind::Chosen),
                Step::CloseRound(10, 2, false),
                Step::ApplyMiniBlock(2, MiniBlockKind::Prefix),
                Step::OpenRound(10, 3),
            ]
        )]);
        // A round of the next slot, early or not, ends the closed round's slot.
        assert_eq!(steps(false, (2, Some((10, 7))), true, Some((11, 0)), 10, |_| Some(2)), [(
            2,
            vec![
                Step::CloseRound(10, 7, true),
                Step::ApplyMiniBlock(2, MiniBlockKind::Prefix),
                Step::OpenRound(11, 0)
            ]
        )]);
    }

    #[test]
    fn each_leaders_steps_go_under_its_identity() {
        // Leader 1's last block and close, then leader 2's tick and open.
        assert_eq!(steps(true, (1, Some((10, 7))), true, Some((11, 0)), 11, |_| Some(2)), [
            (1, vec![
                Step::ApplyMiniBlock(1, MiniBlockKind::Chosen),
                Step::CloseRound(10, 7, true)
            ]),
            (2, vec![Step::ApplyMiniBlock(2, MiniBlockKind::Prefix), Step::OpenRound(11, 0)]),
        ]);
    }

    #[test]
    fn a_gap_seals_our_slots_in_between() {
        // Slot 12 is not ours; slot 13 is leader 3's.
        let leader_of = |slot| match slot {
            12 => None,
            13 => Some(3),
            _ => Some(2),
        };
        assert_eq!(steps(false, (2, Some((10, 2))), false, Some((14, 0)), 14, leader_of), [
            (2, vec![Step::CloseRound(10, 2, true), Step::CloseRound(11, 0, true)]),
            (3, vec![Step::CloseRound(13, 0, true)]),
            (2, vec![Step::OpenRound(14, 0)]),
        ]);
        // Sequencing ends at the slot progress reached.
        assert_eq!(steps(false, (2, Some((10, 2))), false, None, 11, leader_of), [(2, vec![
            Step::CloseRound(10, 2, true)
        ])]);
        assert_eq!(steps(false, (2, Some((10, 2))), false, None, 13, leader_of), [(2, vec![
            Step::CloseRound(10, 2, true),
            Step::CloseRound(11, 0, true),
        ])]);
    }
}
