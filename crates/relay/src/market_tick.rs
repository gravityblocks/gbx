//! Market ticks: an optional signed transaction, sent to the leader ahead of
//! a round's mini block, that writes the slot, a timestamp and the target
//! interval into the tick account of the on-chain tick program.

use flux::timing::Nanos;
use gbx_types::{
    MiniBlockUuid,
    builder::{messages::WireChosenMiniblockV2, typed_bytes::EncodedAs, wire_view::GraphView},
    wire::{BuilderOriginatedOrders, CsrNode, NodeOrderRef, WireMiniBlockGraph, WireSharableTx},
};
use solana_address::Address;
use solana_instruction::{AccountMeta, Instruction};
use solana_keypair::{Keypair, read_keypair_file};
use solana_message::{VersionedMessage, v1};
use solana_signer::Signer;
use solana_transaction::versioned::VersionedTransaction;
use tracing::warn;

use crate::{config::MarketTickConfig, rpc::SlotBlockhash, telemetry::MarketTickTelemetry};

const TICK_PROGRAM_ID: Address =
    Address::from_str_const("tickUcsEQegChaAuo9VYQQztB4ZGApY6ZT4FkULWY6N");
const TICK_ACCOUNT: Address =
    Address::from_str_const("4cG31VNF9TzFinNc7BmnjhFvGjxkY3sCETVMtMgbrhPs");
/// A tick uses 2083 CU; a failing one about 3000. A v1 transaction without a
/// limit gets 0.
const COMPUTE_UNIT_LIMIT: u32 = 5000;
/// What the leader charges a tick against its block, at most: its compute
/// unit limit plus the fixed costs of Agave's cost model (one signature, two
/// write locks, the instruction data, the accounts it loads), 1 236 CU
/// measured on a tick that ran (3 449 CU in all, 2 213 of them executed).
pub(crate) const COST_ESTIMATE: u64 = COMPUTE_UNIT_LIMIT as u64 + 1_300;
/// A tick loads about 149 KB, almost all of it the tick program's programdata
/// (148 413 bytes on mainnet, 2026-10-22), and fails if that outgrows this. A
/// v1 transaction without a limit gets 0; every 32 KiB of limit costs 8 CU.
const LOADED_ACCOUNTS_DATA_SIZE_LIMIT: u32 = 256 * 1024;

/// Blockhashes expire after 150 blocks; a slot without a block makes this
/// stricter, not looser.
const BLOCKHASH_MAX_AGE_SLOTS: u64 = 150;

/// `latest`'s blockhash, if its slot is few enough slots before `slot` for it
/// to still be valid there.
fn fresh_blockhash(latest: Option<SlotBlockhash>, slot: u64) -> Option<[u8; 32]> {
    let latest = latest?;
    if slot < latest.slot + BLOCKHASH_MAX_AGE_SLOTS { Some(latest.blockhash) } else { None }
}

/// A signed tick transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SignedTick {
    pub(crate) signature: [u8; 64],
    pub(crate) timestamp_ns: i64,
}

/// Signs the market ticks for every leader. There is one key and one tick
/// account, so one clock: timestamps increase across connectors.
pub(crate) struct MarketTicker {
    keypair: Keypair,
    last_timestamp_ns: i64,
}

impl MarketTicker {
    pub(crate) fn load(config: &MarketTickConfig) -> eyre::Result<Self> {
        let keypair = read_keypair_file(&config.keypair_path).map_err(|error| {
            eyre::eyre!("failed to load {}: {error}", config.keypair_path.display())
        })?;
        Ok(Self::new(keypair))
    }

    fn new(keypair: Keypair) -> Self {
        Self { keypair, last_timestamp_ns: 0 }
    }

    pub(crate) fn pubkey(&self) -> Address {
        self.keypair.pubkey()
    }

    /// Writes a signed tick transaction for `slot` with `latest`'s blockhash
    /// into `buf`, if that is still valid there. Without one there is no
    /// tick, and the clock does not move.
    pub(crate) fn write_tx_if_blockhash_fresh(
        &mut self,
        buf: &mut Vec<u8>,
        latest: Option<SlotBlockhash>,
        slot: u64,
        timestamp: Nanos,
        target_interval_ns: u64,
    ) -> Option<SignedTick> {
        let blockhash = fresh_blockhash(latest, slot)?;
        Some(self.write_tx(buf, slot, timestamp, target_interval_ns, blockhash))
    }

    /// Writes a signed tick transaction for `slot`, stamped `timestamp` or,
    /// if that is not past the last tick, just after it, into `buf` as v1.
    fn write_tx(
        &mut self,
        buf: &mut Vec<u8>,
        slot: u64,
        timestamp: Nanos,
        target_interval_ns: u64,
        blockhash: [u8; 32],
    ) -> SignedTick {
        // Wall-clock nanos fit an i64 until 2262.
        let timestamp_ns = (timestamp.0 as i64).max(self.last_timestamp_ns + 1);
        let tx = self.transaction(slot, timestamp_ns, target_interval_ns, blockhash);
        self.last_timestamp_ns = timestamp_ns;
        wincode::serialize_into(&mut *buf, &tx).expect("a transaction serializes");
        SignedTick { signature: tx.signatures[0].into(), timestamp_ns }
    }

    fn transaction(
        &self,
        slot: u64,
        timestamp_ns: i64,
        target_interval_ns: u64,
        blockhash: [u8; 32],
    ) -> VersionedTransaction {
        let signer = self.keypair.pubkey();
        let mut tick_data = Vec::with_capacity(25);
        tick_data.push(1); // Tick
        tick_data.extend_from_slice(&slot.to_le_bytes());
        tick_data.extend_from_slice(&timestamp_ns.to_le_bytes());
        tick_data.extend_from_slice(&target_interval_ns.to_le_bytes());
        let tick = Instruction {
            program_id: TICK_PROGRAM_ID,
            accounts: vec![AccountMeta::new(TICK_ACCOUNT, false), AccountMeta::new(signer, true)],
            data: tick_data,
        };
        let config = v1::TransactionConfig::empty()
            .with_compute_unit_limit(COMPUTE_UNIT_LIMIT)
            .with_loaded_accounts_data_size_limit(LOADED_ACCOUNTS_DATA_SIZE_LIMIT);
        let message =
            v1::Message::try_compile_with_config(&signer, &[tick], blockhash.into(), config)
                .expect("a tick has few enough accounts");
        VersionedTransaction::try_new(VersionedMessage::V1(message), &[&self.keypair])
            .expect("the tick key is the only signer")
    }
}

/// What a round's tick is signed with.
#[derive(Clone, Copy)]
pub(crate) struct TickStamp {
    /// The latest blockhash; no tick if it is too old for the round's slot.
    pub(crate) blockhash: Option<SlotBlockhash>,
    pub(crate) timestamp: Nanos,
    pub(crate) target_interval_ns: u64,
}

/// Where the open round's tick is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Status {
    /// No tick: ticks are off, the blockhash was stale, the connector did not
    /// take it, or sequencing ended.
    None,
    /// Held back from `leader`'s connector until its slot starts. Round control
    /// lists it with the round's open, so a held tick that drops stays in
    /// round control; nothing handles that. It drops when:
    /// - its slot is skipped: harmless, the slot never ran;
    /// - sequencing ends before the slot starts;
    /// - the connector refuses it.
    Held(Address),
    /// Sent to the leader's connector.
    Sent,
}

/// The open round's market tick, as a one-node graph. The relay sends it to
/// the leader after the previous chosen block, and in round control.
pub(crate) struct MarketTick {
    /// None unless ticks are on.
    ticker: Option<MarketTicker>,
    status: Status,
    /// The signed tick.
    tick: Vec<u8>,
    /// The tick's slot.
    slot: u64,
    /// The tick's graph and orders, encoded as a chosen block's.
    graph: Vec<u8>,
    orders: Vec<u8>,
}

impl MarketTick {
    pub(crate) fn new(ticker: Option<MarketTicker>) -> Self {
        Self {
            ticker,
            status: Status::None,
            tick: Vec::new(),
            slot: 0,
            graph: Vec::new(),
            orders: Vec::new(),
        }
    }

    pub(crate) fn is_on(&self) -> bool {
        self.ticker.is_some()
    }

    /// What the leader charges a round's tick against its block, at most; 0
    /// while ticks are off.
    pub(crate) fn cost(&self) -> u64 {
        if self.ticker.is_none() {
            return 0;
        }
        COST_ESTIMATE
    }

    /// The tick as round control sends it to builders; none without a tick.
    pub(crate) fn block(&self) -> Option<WireChosenMiniblockV2<'_>> {
        if self.status == Status::None {
            return None;
        }
        Some(WireChosenMiniblockV2 {
            graph: EncodedAs::new(&self.graph),
            orders: EncodedAs::new(&self.orders),
        })
    }

    /// Sends a held tick to its leader through `send` once its slot is under
    /// way: the connector takes graphs only for that slot.
    pub(crate) fn send_held(
        &mut self,
        slot_under_way: u64,
        send: impl FnOnce(Address, &GraphView<'_>, &[u8]) -> bool,
    ) {
        let Status::Held(leader) = self.status else {
            return;
        };
        // A later slot's start drops it with the next open or clear.
        if slot_under_way != self.slot {
            return;
        }
        if !send(leader, &self.graph_view(), &self.orders) {
            // Round control lists it with its round's open.
            warn!(%leader, slot = self.slot, "held market tick not sent");
            self.discard();
            return;
        }
        self.status = Status::Sent;
    }

    /// Replaces the tick with one for round `index_in_slot` of `leader`'s
    /// `slot`, if ticks are on and the blockhash is fresh, and sends it to the
    /// leader through `send`. Without `send` the tick is held until
    /// [`Self::send_held`]: the connector rejects a graph for a slot that has
    /// not started. A tick the connector does not take is dropped. Returns the
    /// telemetry of a tick sent or held.
    pub(crate) fn open(
        &mut self,
        leader: Address,
        slot: u64,
        index_in_slot: u32,
        stamp: TickStamp,
        send: Option<impl FnOnce(Address, &GraphView<'_>, &[u8]) -> bool>,
    ) -> Option<MarketTickTelemetry> {
        let telemetry = self.sign(slot, index_in_slot, stamp)?;
        let Some(send) = send else {
            self.status = Status::Held(leader);
            return Some(telemetry);
        };
        if !send(leader, &self.graph_view(), &self.orders) {
            // Round control carries only what the leader was sent.
            self.clear();
            return None;
        }
        self.status = Status::Sent;
        Some(telemetry)
    }

    /// Drops the tick.
    pub(crate) fn clear(&mut self) {
        if let Status::Held(leader) = self.status {
            // Round control lists it with its round's open.
            warn!(%leader, slot = self.slot, "held market tick dropped before it was sent");
        }
        self.discard();
    }

    /// Drops the tick; the caller has logged why.
    fn discard(&mut self) {
        self.status = Status::None;
        self.tick.clear();
        self.graph.clear();
        self.orders.clear();
    }

    /// Writes a tick for round `index_in_slot` of `slot`, if ticks are on and
    /// `stamp`'s blockhash is fresh there, leaving it unsent. Returns its
    /// telemetry record.
    fn sign(
        &mut self,
        slot: u64,
        index_in_slot: u32,
        stamp: TickStamp,
    ) -> Option<MarketTickTelemetry> {
        self.clear();
        let signed = self.ticker.as_mut()?.write_tx_if_blockhash_fresh(
            &mut self.tick,
            stamp.blockhash,
            slot,
            stamp.timestamp,
            stamp.target_interval_ns,
        )?;
        self.slot = slot;
        let tx = WireSharableTx { tx_bytes: &self.tick };
        let sig = tx.try_sig_prefix().expect("a signed tick has a signature");
        let uuid = MiniBlockUuid::new();
        let graph = WireMiniBlockGraph {
            slot,
            index_in_slot,
            uuid,
            row_offsets: vec![0, 0],
            col_indices: Vec::new(),
            nodes: vec![CsrNode { order_ref: NodeOrderRef::Tx { sig }, depth: 1 }],
        };
        let orders = BuilderOriginatedOrders { txs: vec![tx], bundles: Vec::new() };
        wincode::serialize_into(&mut self.graph, &graph).expect("a graph serializes");
        wincode::serialize_into(&mut self.orders, &orders).expect("orders serialize");
        Some(MarketTickTelemetry {
            signature: signed.signature,
            timestamp_ns: signed.timestamp_ns,
            uuid,
        })
    }

    /// The signed tick's graph, as the connector takes it.
    fn graph_view(&self) -> GraphView<'_> {
        EncodedAs::<WireMiniBlockGraph>::new(&self.graph).view().expect("the tick's graph parses")
    }
}

#[cfg(test)]
mod tests {
    use flux::timing::{Duration, Instant};
    use gbx_types::{SigPrefix, SlotProgress, connector::RelayToConnector};

    use super::*;
    use crate::{
        config::{ConnectorConfig, ValidatorTpuReceiver},
        rpc::RpcUpdate,
        sequencer::{Event, Pacing, Sequencer},
        slot_tracker::EpochLeaders,
    };

    fn ticker() -> MarketTicker {
        MarketTicker::new(Keypair::new())
    }

    fn assert_signed(tx: &VersionedTransaction) {
        let signer = tx.message.static_account_keys()[0];
        assert!(tx.signatures[0].verify(signer.as_ref(), &tx.message.serialize()));
    }

    #[test]
    fn tick_layout() {
        let ticker = ticker();
        let blockhash = [7; 32];
        let tx = ticker.transaction(453_528_069, 1_791_189_623_960_295_865, 25_000_000, blockhash);
        assert_signed(&tx);
        let VersionedMessage::V1(message) = &tx.message else { panic!("a v1 message") };
        assert_eq!(message.account_keys[0], ticker.pubkey());
        assert_eq!(message.header.num_required_signatures, 1);
        assert_eq!(message.lifetime_specifier, blockhash.into());
        assert_eq!(message.config.compute_unit_limit, Some(5000));
        assert_eq!(message.config.loaded_accounts_data_size_limit, Some(256 * 1024));
        assert_eq!(message.config.priority_fee, None);

        let [tick] = &message.instructions[..] else { panic!("one instruction") };
        assert_eq!(message.account_keys[usize::from(tick.program_id_index)], TICK_PROGRAM_ID);
        let accounts: Vec<_> =
            tick.accounts.iter().map(|&i| message.account_keys[usize::from(i)]).collect();
        assert_eq!(accounts, [TICK_ACCOUNT, ticker.pubkey()]);
        // Signed and unsigned keys each list the writable ones first.
        assert_eq!(message.header.num_readonly_signed_accounts, 0);
        let writable_unsigned =
            message.account_keys.len() - usize::from(message.header.num_readonly_unsigned_accounts);
        assert!(usize::from(tick.accounts[0]) < writable_unsigned);

        let mut data = vec![1];
        data.extend_from_slice(&453_528_069u64.to_le_bytes());
        data.extend_from_slice(&1_791_189_623_960_295_865i64.to_le_bytes());
        data.extend_from_slice(&25_000_000u64.to_le_bytes());
        assert_eq!(tick.data, data);
    }

    #[test]
    fn signed_tick_round_trips() {
        let mut ticker = ticker();
        let mut bytes = Vec::new();
        let telemetry = ticker.write_tx(&mut bytes, 1, Nanos::now(), 50_000_000, [1; 32]);
        let tx: VersionedTransaction = wincode::deserialize(&bytes).unwrap();
        assert_signed(&tx);
        assert_eq!(telemetry.signature, <[u8; 64]>::from(tx.signatures[0]));
        // The order store and the graph name the tick by its signature's
        // prefix.
        let sig = tx.signatures[0].as_ref()[..16].try_into().unwrap();
        assert_eq!(WireSharableTx { tx_bytes: &bytes }.try_sig_prefix(), Some(SigPrefix(sig)));
    }

    #[test]
    fn blockhash_is_fresh_for_149_slots() {
        let latest = Some(SlotBlockhash { slot: 1_000, blockhash: [3; 32] });
        assert_eq!(fresh_blockhash(latest, 1_000), Some([3; 32]));
        assert_eq!(fresh_blockhash(latest, 1_149), Some([3; 32]));
        assert_eq!(fresh_blockhash(latest, 1_150), None);
        assert_eq!(fresh_blockhash(None, 1_000), None);
    }

    #[test]
    fn no_tick_without_a_fresh_blockhash() {
        let mut ticker = ticker();
        let mut bytes = Vec::new();
        let latest = Some(SlotBlockhash { slot: 1_000, blockhash: [3; 32] });
        assert_eq!(
            ticker.write_tx_if_blockhash_fresh(&mut bytes, latest, 1_150, Nanos(2_000), 50_000_000),
            None
        );
        assert_eq!(bytes, [] as [u8; 0]);
        assert_eq!(ticker.last_timestamp_ns, 0);

        ticker
            .write_tx_if_blockhash_fresh(&mut bytes, latest, 1_149, Nanos(2_000), 50_000_000)
            .unwrap();
        let tx: VersionedTransaction = wincode::deserialize(&bytes).unwrap();
        assert_eq!(*tx.message.recent_blockhash(), [3; 32].into());
        assert_eq!(ticker.last_timestamp_ns, 2_000);
    }

    #[test]
    fn keeps_the_given_timestamp_unless_it_goes_back() {
        let mut ticker = ticker();
        let mut stamp_at = |timestamp| {
            ticker.write_tx(&mut Vec::new(), 1, Nanos(timestamp), 50_000_000, [1; 32]).timestamp_ns
        };
        assert_eq!(stamp_at(2_000), 2_000);
        assert_eq!(stamp_at(5_000), 5_000);
        assert_eq!(stamp_at(5_000), 5_001);
        assert_eq!(stamp_at(4_000), 5_002);
    }

    const LATEST: Option<SlotBlockhash> = Some(SlotBlockhash { slot: 1, blockhash: [3; 32] });

    fn stamp(blockhash: Option<SlotBlockhash>) -> TickStamp {
        TickStamp { blockhash, timestamp: Nanos(2_000), target_interval_ns: 50_000_000 }
    }

    fn leader() -> Address {
        Address::new_from_array([2; 32])
    }

    /// No sender, as for an early round: the tick is held.
    const HOLD: Option<Sender> = None;

    type Sender = fn(Address, &GraphView<'_>, &[u8]) -> bool;

    fn not_sent(_: Address, _: &GraphView<'_>, _: &[u8]) -> bool {
        panic!("sent")
    }

    #[test]
    fn the_tick_goes_to_the_leader_and_round_control_as_one_graph() {
        let mut market_tick = MarketTick::new(Some(ticker()));
        let mut sent = None;
        let telemetry = market_tick
            .open(
                leader(),
                5,
                2,
                stamp(LATEST),
                Some(|to, graph: &GraphView<'_>, orders: &[u8]| {
                    let mut bytes = Vec::new();
                    let none = Some((std::iter::empty(), std::iter::empty()));
                    crate::offers::write_connector_message(graph, &mut bytes, orders, none, None)
                        .unwrap();
                    sent = Some((to, bytes));
                    true
                }),
            )
            .unwrap();
        let sig = SigPrefix(telemetry.signature[..SigPrefix::LEN].try_into().unwrap());
        assert_eq!(market_tick.cost(), COST_ESTIMATE);

        // The connector decodes it as a one-node graph.
        let (to, bytes) = sent.unwrap();
        assert_eq!(to, leader());
        let Ok(RelayToConnector::MiniBlockGraph { graph, orders }) = wincode::deserialize(&bytes)
        else {
            panic!("not a graph");
        };
        assert_eq!((graph.slot, graph.index_in_slot), (5, 2));
        // Telemetry names the graph its execution result names.
        assert_eq!(telemetry.uuid, graph.uuid);
        assert_eq!((graph.row_offsets, graph.col_indices), (vec![0, 0], vec![]));
        let nodes = graph.nodes.iter().map(|node| node.order_ref).collect::<Vec<_>>();
        assert_eq!(nodes, [NodeOrderRef::Tx { sig }]);
        let [tx] = &orders.txs[..] else { panic!("one tx") };
        let tick = tx.tx_bytes.to_vec();

        // Round control carries the same graph.
        let block = market_tick.block().unwrap();
        assert_eq!(block.graph.view().unwrap().uuid, graph.uuid);
        let txs = block.orders.view().unwrap().txs().map(|tx| tx.tx_bytes).collect::<Vec<_>>();
        assert_eq!(txs, [&tick[..]]);

        // A round with no fresh blockhash has no tick: the last one is not
        // resent, and nothing is held back.
        assert!(market_tick.open(leader(), 200, 0, stamp(LATEST), HOLD).is_none());
        assert!(market_tick.block().is_none());

        // A tick the connector does not take is not in round control.
        assert!(
            market_tick
                .open(leader(), 5, 3, stamp(LATEST), Some(|_, _: &GraphView<'_>, _: &[u8]| false))
                .is_none()
        );
        assert!(market_tick.block().is_none());
    }

    #[test]
    fn no_tick_while_ticks_are_off() {
        let mut market_tick = MarketTick::new(None);
        assert_eq!(market_tick.cost(), 0);
        assert!(market_tick.open(leader(), 5, 0, stamp(LATEST), Some(not_sent)).is_none());
        assert!(market_tick.block().is_none());
    }

    /// A sequencer from slot 10, with `leader` leading the slots `ours`
    /// marks and another leader the rest.
    fn sequencer(ours: &[bool]) -> Sequencer {
        let (mut rpc, rpc_updates) = rtrb::RingBuffer::new(1);
        let other = Address::new_from_array([9; 32]);
        let leaders = ours.iter().map(|&ours| if ours { leader() } else { other }).collect();
        rpc.push(RpcUpdate::Leaders(EpochLeaders { first_slot: 10, leaders })).unwrap();
        let mut sequencer = Sequencer::new(
            &[ConnectorConfig {
                identity: leader(),
                jito_tip_weight_bps: None,
                round_duration: Duration::from_millis(50),
                first_slot_round_duration: None,
                disable_preconfs: false,
                tpu_receiver: Some(ValidatorTpuReceiver { port_index: 0, home: "tpu-1".into() }),
            }],
            Pacing { cost_pacer_intercept: 1.0, market_tick_cost: 0 },
            rpc_updates,
        );
        assert!(sequencer.tick(Instant::now()).is_none());
        sequencer
    }

    /// `slot` starts at `at`, lasting `duration_ms`, on parent blockhash
    /// `[slot; 32]`.
    fn progress(
        sequencer: &mut Sequencer,
        slot: u64,
        at: Instant,
        duration_ms: u64,
    ) -> Option<Event> {
        let progress = SlotProgress {
            slot_num: slot,
            observed_at: Nanos::now(),
            current_slot_progress: 0,
            slot_duration_override_ms: Some(duration_ms).into(),
            next_leadership: None.into(),
            latest_blockhash: Some([slot as u8; 32]).into(),
        };
        sequencer.on_progress(&leader(), at, progress).1
    }

    /// What dispatch does with the tick on `event`. `sent` collects the
    /// rounds whose ticks the leader was sent.
    fn dispatch(
        market_tick: &mut MarketTick,
        sequencer: &Sequencer,
        event: &Event,
        sent: &mut Vec<(u64, u32)>,
    ) {
        let mut to_leader = |_, graph: &GraphView<'_>, _: &[u8]| {
            sent.push((graph.slot, graph.index_in_slot));
            true
        };
        market_tick.send_held(sequencer.current_slot(), &mut to_leader);
        match event {
            Event::StartRound { identity, budget, market_tick_ts: Some(_), .. } => {
                let early = budget.slot > sequencer.current_slot();
                market_tick.open(
                    *identity,
                    budget.slot,
                    budget.index_in_slot,
                    stamp(LATEST),
                    if early { None } else { Some(&mut to_leader) },
                );
            }
            Event::StartRound { market_tick_ts: None, .. } | Event::EndSequencing { .. } => {
                market_tick.clear();
            }
            Event::TailDispatch { .. } => {}
        }
    }

    /// Runs slot 10's rounds from `t0` until slot 11's early round opens.
    /// Returns when it opened.
    fn run_slot_10(
        market_tick: &mut MarketTick,
        sequencer: &mut Sequencer,
        t0: Instant,
        sent: &mut Vec<(u64, u32)>,
    ) -> Instant {
        let event = progress(sequencer, 10, t0, 200).unwrap();
        dispatch(market_tick, sequencer, &event, sent);
        let mut now = t0;
        loop {
            now += Duration::from_millis(10);
            assert!(now < t0 + Duration::from_secs(1), "no early round");
            let Some(event) = sequencer.tick(now) else { continue };
            dispatch(market_tick, sequencer, &event, sent);
            if matches!(&event, Event::StartRound { budget, .. } if budget.slot > sequencer.current_slot())
            {
                return now;
            }
        }
    }

    #[test]
    fn an_early_rounds_tick_goes_out_once_its_slot_starts() {
        let mut market_tick = MarketTick::new(Some(ticker()));
        let mut sequencer = sequencer(&[true, true, true]);
        let mut sent = Vec::new();
        let now = run_slot_10(&mut market_tick, &mut sequencer, Instant::now(), &mut sent);

        // Held while slot 10 runs; round control has it.
        assert!(market_tick.block().is_some());
        assert!(!sent.contains(&(11, 0)));

        // Slot 11 has no room for a round 1: slot 12's early round opens, and
        // slot 11's tick goes out before it.
        let event = progress(&mut sequencer, 11, now, 20).unwrap();
        assert!(matches!(event, Event::StartRound { budget, .. } if budget.slot == 12));
        dispatch(&mut market_tick, &sequencer, &event, &mut sent);
        assert_eq!(sent.last(), Some(&(11, 0)));
    }

    #[test]
    fn a_held_tick_is_dropped_once_its_slot_passed() {
        let mut market_tick = MarketTick::new(Some(ticker()));
        let mut sequencer = sequencer(&[true, true, true]);
        let mut sent = Vec::new();
        let now = run_slot_10(&mut market_tick, &mut sequencer, Instant::now(), &mut sent);

        // The relay sees slot 12 start, not 11.
        let event = progress(&mut sequencer, 12, now, 200).unwrap();
        dispatch(&mut market_tick, &sequencer, &event, &mut sent);
        assert!(!sent.contains(&(11, 0)));
        assert_eq!(sent.last(), Some(&(12, 0)));
    }
}
