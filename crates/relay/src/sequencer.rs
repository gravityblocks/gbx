use std::{
    cmp::{Ordering, Reverse},
    mem,
};

use flux::{
    timing::{Duration, Instant, Nanos},
    utils::safe_assert,
};
use gbx_types::{
    ExecutionResult, NotIncludedReason, SlotProgress, WARMUP_SLOTS,
    builder::{
        dag::valid_chosen_order_graph,
        messages::{BuilderId, MiniBlockReward, OfferError, WireMiniBlockBudget},
        progress::SlotMessageV2,
    },
    consts::{ALPENGLOW_FIRST_SLOT_BUFFER, MAX_ROUND_DURATION, SLOT_DURATION, net_jito_weight},
    wire::BatchExecutionResult,
};
use rustc_hash::FxHashMap;
use solana_address::Address;
use tracing::warn;

use crate::{
    config::ConnectorConfig,
    offers::{ReceivedMiniBlock, StoredMiniBlock},
    rpc::{RpcUpdate, SlotBlockhash},
    slot_tracker::{MAX_BLOCK_COST, SlotTracker, SlotView},
    telemetry::OfferOutcome,
};

#[allow(clippy::large_enum_variant)]
enum State {
    Idle { is_warmup: bool },
    Sequencing(SequencingRound),
    Tailing(TailingRound),
}

impl Default for State {
    fn default() -> Self {
        Self::Idle { is_warmup: false }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Pacing {
    pub(crate) cost_pacer_intercept: f64,
    pub(crate) market_tick_cost: u64,
}

impl Pacing {
    /// Cost rounds up to R may use in all: `max_block_cost` times
    /// `clamp(intercept + (1 - intercept) * fraction, 0, 1)`, where `fraction`
    /// is the share of the slot's paced time that ends with round R. The
    /// intercept goes to round 0, which starts early and whose length is least
    /// predictable.
    fn round_cost_budget(self, fraction: f64, max_block_cost: u64) -> u64 {
        let intercept = self.cost_pacer_intercept;
        ((1.0 - intercept).mul_add(fraction.clamp(0.0, 1.0), intercept).clamp(0.0, 1.0) *
            max_block_cost as f64) as u64
    }
}

struct SequencingRound {
    leader: Address,
    slot: u64,
    index: u32,
    slot_cost_used: u64,
    round_cost_budget: u64,
    market_tick_ts: Instant,
    close: RoundClose,
    best: Option<StoredMiniBlock>,
}

enum RoundClose {
    Deadline(Instant),
    SlotMessage { not_before: Option<Instant> },
}

impl SequencingRound {
    fn budget(&self) -> WireMiniBlockBudget {
        WireMiniBlockBudget {
            slot: self.slot,
            index_in_slot: self.index,
            cost_budget: self.round_cost_budget,
        }
    }

    const fn deadline(&self) -> Option<Instant> {
        match self.close {
            RoundClose::Deadline(deadline) => Some(deadline),
            RoundClose::SlotMessage { .. } => None,
        }
    }
}

struct TailingRound {
    leader: Address,
    slot: u64,
    builder: BuilderId,
    round_index: u32,
    round_cost_budget: u64,
}

struct Leader {
    round_duration: Duration,
    first_slot_round_duration: Duration,
    jito_tip_weight_bps_override: Option<u16>,
    jito_tip_weight_bps: u16,
    /// When it last sent progress here; `Some` while it is active on this
    /// relay.
    last_progress: Option<Instant>,
    /// Its connector's last slot and that slot's expected end.
    slot_end: Option<(u64, Nanos)>,
    /// Smoothed round trip to its connector (RFC 6298), if pinged this session.
    srtt: Option<Duration>,
}

impl Leader {
    fn round_duration(&self, slot: u64) -> Duration {
        if slot.is_multiple_of(LEADER_WINDOW_SLOTS) {
            self.first_slot_round_duration
        } else {
            self.round_duration
        }
    }

    /// The shortest round it runs in `slot`: the slot's last round.
    fn min_round_duration(&self, slot: u64) -> Duration {
        self.round_duration(slot) / 2u64
    }

    /// Folds a ping's round trip into the smoothed RTT. The clamp bounds what
    /// one stalled pong can add.
    fn observe_rtt(&mut self, rtt: Duration) {
        let rtt = rtt.min(MAX_ROUND_DURATION.into());
        self.srtt = Some(self.srtt.map_or(rtt, |srtt| (srtt * 7u64 + rtt) / 8u64));
    }
}

#[allow(clippy::large_enum_variant)]
pub(crate) enum Event {
    StartRound {
        identity: Address,
        previous_chosen: Option<(Address, StoredMiniBlock)>,
        budget: WireMiniBlockBudget,
        restrict: Option<BuilderId>,
        deadline: Option<Instant>,
        /// What the round's tick is stamped with: when the round is expected
        /// to close. None for a tail, which has no tick.
        market_tick_ts: Option<Instant>,
    },
    TailDispatch {
        identity: Address,
        increment: StoredMiniBlock,
    },
    EndSequencing {
        identity: Address,
        slot: u64,
        current_slot: u64,
        last_chosen: Option<StoredMiniBlock>,
    },
}

const LEADER_WINDOW_SLOTS: u64 = 4;
/// How late past its window's grid a leader's slot may be reported before we
/// take the report as the slot's start.
const MAX_LATE_SLOT_REPORT: Nanos = Nanos::from_millis(30);
/// A connector that sent no progress for this long, several slots, moved to
/// another relay with its TCP session still up.
const ACTIVE_TIMEOUT: Nanos = Nanos::from_secs(3);

const BUF_POOL_SIZE: usize = 8;
/// 1 MiB: enough for a large mini block; a larger one grows its buffer.
const BUF_BYTES: usize = 1 << 20;

pub(crate) struct Sequencer {
    slot_tracker: SlotTracker,
    leaders: FxHashMap<Address, Leader>,
    pacing: Pacing,
    state: State,
    rpc_updates: rtrb::Consumer<RpcUpdate>,
    /// The last confirmed blockhash fetched from RPC, and its slot. Not the
    /// connectors': a connector sends one only while its leader sequences,
    /// and that working bank's hash can be newer than a builder's bank.
    latest_blockhash: Option<SlotBlockhash>,
    buf_pool: Vec<Vec<u8>>,
}

impl Sequencer {
    pub(crate) fn new(
        connectors: &[ConnectorConfig],
        pacing: Pacing,
        rpc_updates: rtrb::Consumer<RpcUpdate>,
    ) -> Self {
        let mut sequencer = Self {
            slot_tracker: SlotTracker::new(),
            leaders: FxHashMap::default(),
            pacing,
            state: State::default(),
            rpc_updates,
            latest_blockhash: None,
            buf_pool: (0..BUF_POOL_SIZE).map(|_| Vec::with_capacity(BUF_BYTES)).collect(),
        };
        for c in connectors {
            sequencer.add(c);
        }
        sequencer
    }

    pub(crate) fn add(&mut self, c: &ConnectorConfig) {
        self.leaders.insert(c.identity, Leader {
            round_duration: c.round_duration,
            first_slot_round_duration: c.first_slot_round_duration.unwrap_or(c.round_duration),
            jito_tip_weight_bps_override: c.jito_tip_weight_bps,
            jito_tip_weight_bps: net_jito_weight(c.jito_tip_weight_bps.unwrap_or(10_000)),
            last_progress: None,
            slot_end: None,
            srtt: None,
        });
    }

    pub(crate) fn round_duration(&self, identity: &Address, slot: u64) -> Duration {
        self.leaders[identity].round_duration(slot)
    }

    pub(crate) const fn latest_blockhash(&self) -> Option<SlotBlockhash> {
        self.latest_blockhash
    }

    /// Takes `identity`'s Jito tip weight from its handshake, unless config
    /// overrides it. The weight in effect.
    pub(crate) fn set_jito_weight(&mut self, identity: &Address, bps: u16) -> u16 {
        let leader = self.leaders.get_mut(identity).expect("connector identities lead");
        leader.jito_tip_weight_bps =
            net_jito_weight(leader.jito_tip_weight_bps_override.unwrap_or(bps));
        leader.jito_tip_weight_bps
    }

    pub(crate) const fn should_broadcast_flow_to_builders(&self) -> bool {
        !self.is_idle()
    }

    /// Neither leading nor about to.
    pub(crate) const fn is_idle(&self) -> bool {
        matches!(self.state, State::Idle { is_warmup: false })
    }

    pub(crate) const fn current_slot(&self) -> u64 {
        self.slot_tracker.current_slot()
    }

    pub(crate) const fn slot_view(&self) -> &SlotView {
        self.slot_tracker.current()
    }

    /// Where `identity` is in its leadership, if it is leading or about to.
    pub(crate) fn leader_state(&self, identity: &Address) -> Option<&'static str> {
        match &self.state {
            State::Sequencing(s) if s.leader == *identity => return Some("sequencing"),
            State::Tailing(t) if t.leader == *identity => return Some("tailing"),
            _ => {}
        }
        let slot = self.slot_tracker.current_slot();
        if self.leader_here(slot) == Some(*identity) {
            return Some("leading");
        }
        (1..=WARMUP_SLOTS)
            .any(|k| self.slot_tracker.leader_at(slot + k) == Some(*identity))
            .then_some("warmup")
    }

    pub(crate) fn is_connected(&self, identity: &Address) -> bool {
        self.leaders.get(identity).is_some_and(|leader| leader.last_progress.is_some())
    }

    pub(crate) fn srtt(&self, identity: &Address) -> Option<Duration> {
        self.leaders.get(identity).and_then(|leader| leader.srtt)
    }

    /// `slot`'s leader, if its connector is active on this relay.
    pub(crate) fn leader_here(&self, slot: u64) -> Option<Address> {
        self.our_leader(slot).filter(|leader| self.is_connected(leader))
    }

    /// `slot`'s leader, if the schedule covers it.
    pub(crate) fn leader_at(&self, slot: u64) -> Option<Address> {
        self.slot_tracker.leader_at(slot)
    }

    /// `slot`'s leader, if it is one of ours, on this relay or another.
    fn our_leader(&self, slot: u64) -> Option<Address> {
        self.slot_tracker.leader_at(slot).filter(|leader| self.leaders.contains_key(leader))
    }

    /// `identity`'s session here ended or was replaced: until the new one
    /// sends progress, it is active on another relay, if any. Ends its
    /// leadership here, if it was in one.
    pub(crate) fn deactivate(&mut self, identity: &Address) -> Option<Event> {
        let leader = self.leaders.get_mut(identity).expect("connector identities lead");
        leader.last_progress = None;
        leader.srtt = None;
        let slot = match &self.state {
            State::Sequencing(s) if s.leader == *identity => s.slot,
            State::Tailing(t) if t.leader == *identity => t.slot,
            State::Sequencing(_) | State::Tailing(_) | State::Idle { is_warmup: false } => {
                return None;
            }
            State::Idle { is_warmup: true } => {
                self.state = self.idle(self.slot_tracker.current_slot());
                return None;
            }
        };
        self.state = self.idle(self.slot_tracker.current_slot());
        Some(Event::EndSequencing {
            identity: *identity,
            slot,
            current_slot: self.slot_tracker.current_slot(),
            last_chosen: None,
        })
    }

    /// An active connector that sent no progress for longer than
    /// [`ACTIVE_TIMEOUT`], if any.
    pub(crate) fn silent(&self, now: Instant) -> Option<Address> {
        self.leaders.iter().find_map(|(&id, leader)| {
            let last = leader.last_progress?;
            (Nanos::from(now.saturating_sub(last)) > ACTIVE_TIMEOUT).then_some(id)
        })
    }

    fn idle(&self, slot: u64) -> State {
        let is_warmup = (1..=WARMUP_SLOTS).any(|k| self.leader_here(slot + k).is_some());
        State::Idle { is_warmup }
    }

    pub(crate) fn on_progress(
        &mut self,
        identity: &Address,
        received_at: Instant,
        progress: SlotProgress,
    ) -> (SlotMessageV2, Option<Event>) {
        self.leaders.get_mut(identity).expect("connector identities lead").last_progress =
            Some(received_at);
        let message = self.slot_message(identity, progress);
        // if leader is ours, only let the actual leader advance the slot, this
        // is to handle slow previous leaders / agave timeout logic
        if message.slot_num > self.slot_tracker.current_slot() &&
            self.leader_here(message.slot_num).is_some_and(|leader| leader != *identity)
        {
            return (message, None);
        }
        // The progress left the leader one way ago, and what we send reaches it
        // one way later: dating the slot a round trip early makes every
        // deadline the last moment to send, whatever the paths' asymmetry.
        let srtt = self.leaders[identity].srtt.unwrap_or_default();
        let started_at =
            received_at - progress.observed_at.saturating_sub(message.slot_start) - srtt;
        (message, self.on_slot_message(received_at, started_at, message))
    }

    pub(crate) fn on_rtt(&mut self, identity: &Address, rtt: Duration) {
        self.leaders.get_mut(identity).expect("connector identities lead").observe_rtt(rtt);
    }

    fn slot_message(&mut self, identity: &Address, progress: SlotProgress) -> SlotMessageV2 {
        let slot = progress.slot_num;
        let duration = Option::<u64>::from(progress.slot_duration_override_ms)
            .map_or(SLOT_DURATION, Nanos::from_millis);
        let mut slot_start = progress.observed_at;
        let first_in_window = slot.is_multiple_of(LEADER_WINDOW_SLOTS);
        // A leader reports a window's first slot only once its bank exists,
        // which trails the window timer while it replays its parent. Its
        // progress, from Agave and Firedancer alike, is the time since that
        // timer started as a percentage of its slot duration, so it dates the
        // timer the window's grid follows.
        if first_in_window {
            let mut pct = progress.current_slot_progress;
            if pct > 100 {
                warn!(%identity, slot, pct, "slot progress above 100%; clamping to 100%");
                pct = 100;
            }
            slot_start = slot_start.saturating_sub(duration * u64::from(pct) / 100u64);
        }
        let slot_expected_length = if first_in_window {
            duration.saturating_sub(ALPENGLOW_FIRST_SLOT_BUFFER)
        } else {
            duration
        };

        // A leader ends each slot of its window on a fixed grid from the
        // window's ParentReady, but Agave reports a later slot of the window
        // up to two progress steps late, at 0% progress. A later report means
        // the leader restarted its window timer, so the grid moved.
        let leader = self.leaders.get_mut(identity).expect("connector identities lead");
        if !first_in_window &&
            let Some((prev_slot, prev_end)) = leader.slot_end &&
            prev_slot + 1 == slot &&
            slot_start <= prev_end + MAX_LATE_SLOT_REPORT &&
            self.slot_tracker.leader_at(slot) == Some(*identity)
        {
            slot_start = slot_start.min(prev_end);
        }
        // Firedancer repeats a slot's progress mid-slot; keep the first
        // estimate.
        if leader.slot_end.is_none_or(|(prev_slot, _)| prev_slot < slot) {
            leader.slot_end = Some((slot, slot_start + slot_expected_length));
        }

        SlotMessageV2 {
            slot_num: slot,
            slot_start,
            slot_expected_length,
            next_leadership: progress.next_leadership,
            latest_blockhash: progress.latest_blockhash,
        }
    }

    fn on_slot_message(
        &mut self,
        received_at: Instant,
        started_at: Instant,
        msg: SlotMessageV2,
    ) -> Option<Event> {
        let slot_advanced = self.slot_tracker.on_progress(started_at, msg);
        if !slot_advanced {
            return None;
        }

        let view = self.slot_tracker.current();
        let slot = view.slot;
        let leader_here = self.leader_here(slot);
        let prev_state = mem::take(&mut self.state);

        let Some(leader) = leader_here else {
            let ended = match prev_state {
                State::Idle { .. } => None,
                State::Tailing(t) => Some((t.leader, t.slot)),
                State::Sequencing(s) => {
                    safe_assert!(s.slot < slot, "sequencing must leave its slot first");
                    Some((s.leader, s.slot))
                }
            };
            self.state = self.idle(slot);
            return ended.map(|(identity, slot_ended)| Event::EndSequencing {
                identity,
                slot: slot_ended,
                current_slot: slot,
                last_chosen: None,
            });
        };

        let (state, event) = match prev_state {
            State::Sequencing(mut s) if s.slot == slot => match s.close {
                RoundClose::SlotMessage { not_before: Some(min) } if received_at < min => {
                    s.close = RoundClose::Deadline(min);
                    (State::Sequencing(s), None)
                }
                _ => {
                    let (state, event) = self.close_round(s, received_at);
                    (state, Some(event))
                }
            },
            // A round of a slot the progress skipped never sends its block.
            _ => {
                warn!(%leader, slot, "slot started with no early round: builders start late");
                let round = self.normal_round(0, 0, received_at);
                let event = Event::StartRound {
                    identity: leader,
                    previous_chosen: None,
                    budget: round.budget(),
                    restrict: None,
                    deadline: round.deadline(),
                    market_tick_ts: Some(round.market_tick_ts),
                };
                (State::Sequencing(round), Some(event))
            }
        };
        self.state = state;
        event
    }

    pub(crate) fn on_slot_last_shred(&mut self, slot: u64, now: Instant) -> Option<Event> {
        if slot != self.slot_tracker.current_slot() ||
            self.leader_here(slot).is_some() ||
            matches!(&self.state, State::Sequencing(s) if s.slot > slot)
        {
            return None;
        }
        let leader = self.leader_here(slot + 1)?;
        let round = self.early_round(leader, slot + 1, now);
        let event = Event::StartRound {
            identity: round.leader,
            previous_chosen: None,
            budget: round.budget(),
            restrict: None,
            deadline: round.deadline(),
            market_tick_ts: Some(round.market_tick_ts),
        };
        self.state = State::Sequencing(round);
        Some(event)
    }

    pub(crate) fn tick(&mut self, now: Instant) -> Option<Event> {
        while let Ok(update) = self.rpc_updates.pop() {
            match update {
                RpcUpdate::Leaders(leaders) => self.slot_tracker.update_schedule(leaders),
                // Every fetch replaces the last, even an older one: a bogus slot lasts one refresh.
                RpcUpdate::Blockhash(latest) => self.latest_blockhash = Some(latest),
            }
        }

        let State::Sequencing(s) = &self.state else { return None };
        let RoundClose::Deadline(deadline) = s.close else { return None };
        if now <= deadline {
            return None;
        }
        let State::Sequencing(s) = mem::take(&mut self.state) else { unreachable!() };
        let (state, event) = self.close_round(s, now);
        self.state = state;
        Some(event)
    }

    fn close_round(&self, mut s: SequencingRound, now: Instant) -> (State, Event) {
        let view = self.slot_tracker.current();
        safe_assert!(s.slot == view.slot, "a round closes in its slot");
        if let Some(mb) = &s.best {
            s.slot_cost_used = s.slot_cost_used.saturating_add(mb.execution_cost.unwrap_or(0));
        }
        let leader = &self.leaders[&s.leader];
        let last_deadline = view.expected_end - leader.round_duration(view.slot);
        let next = if now + leader.min_round_duration(view.slot) <= last_deadline {
            self.normal_round(s.index + 1, s.slot_cost_used, now)
        } else if let Some(leader) = self.leader_here(s.slot + 1) {
            self.early_round(leader, s.slot + 1, now)
        } else if self.our_leader(s.slot + 1).is_none() &&
            let Some(mb) = s.best
        {
            let winner = mb.builder_id;
            let tail = TailingRound {
                leader: s.leader,
                slot: s.slot,
                builder: winner,
                round_index: s.index + 1,
                round_cost_budget: view.max_block_cost.saturating_sub(s.slot_cost_used),
            };
            let event = Event::StartRound {
                identity: s.leader,
                previous_chosen: Some((s.leader, mb)),
                budget: WireMiniBlockBudget {
                    slot: s.slot,
                    index_in_slot: tail.round_index,
                    cost_budget: tail.round_cost_budget,
                },
                restrict: Some(winner),
                deadline: None,
                market_tick_ts: None,
            };
            return (State::Tailing(tail), event);
        } else {
            // Another relay sequences our next slot, or no builder won the
            // tail.
            let event = Event::EndSequencing {
                identity: s.leader,
                slot: s.slot,
                current_slot: s.slot,
                last_chosen: s.best,
            };
            return (self.idle(s.slot), event);
        };
        let event = Event::StartRound {
            identity: next.leader,
            previous_chosen: s.best.map(|mb| (s.leader, mb)),
            budget: next.budget(),
            restrict: None,
            deadline: next.deadline(),
            market_tick_ts: Some(next.market_tick_ts),
        };
        (State::Sequencing(next), event)
    }

    fn normal_round(&self, index: u32, slot_cost_used: u64, now: Instant) -> SequencingRound {
        let view = self.slot_tracker.current();
        let leader = &self.leaders[&view.leader];
        let d = leader.round_duration(view.slot);
        // A round before the slot's end, so the leader have enough time for
        // execution.
        let last_deadline = view.expected_end - d;
        let deadline = if now + d + leader.min_round_duration(view.slot) > last_deadline {
            last_deadline
        } else {
            now + d
        };
        let paced = last_deadline - view.started_at;
        let fraction = if paced.0 == 0 {
            1.0
        } else {
            f64::from(deadline - view.started_at) / f64::from(paced)
        };
        let slot_cost_used = slot_cost_used.saturating_add(self.pacing.market_tick_cost);
        SequencingRound {
            leader: view.leader,
            slot: view.slot,
            index,
            slot_cost_used,
            round_cost_budget: self
                .pacing
                .round_cost_budget(fraction, view.max_block_cost)
                .saturating_sub(slot_cost_used),
            market_tick_ts: deadline,
            close: RoundClose::Deadline(deadline),
            best: None,
        }
    }

    fn early_round(&self, leader: Address, slot: u64, now: Instant) -> SequencingRound {
        let market_tick_cost = self.pacing.market_tick_cost;
        let round_later = now + self.leaders[&leader].round_duration(slot);
        SequencingRound {
            leader,
            slot,
            index: 0,
            slot_cost_used: market_tick_cost,
            round_cost_budget: self
                .pacing
                .round_cost_budget(0.0, MAX_BLOCK_COST)
                .saturating_sub(market_tick_cost),
            market_tick_ts: round_later,
            close: RoundClose::SlotMessage {
                not_before: slot.is_multiple_of(LEADER_WINDOW_SLOTS).then_some(round_later),
            },
            best: None,
        }
    }

    pub(crate) fn recycle(&mut self, mb: StoredMiniBlock) {
        self.buf_pool.push(mb.graph.into_buffer());
    }

    /// An offer ranked equal to the best replaces it only from the same
    /// builder: it may carry fresher orders.
    pub(crate) fn on_offer(
        &mut self,
        identity: &Address,
        builder: BuilderId,
        mb: &ReceivedMiniBlock<'_>,
    ) -> (OfferOutcome, Option<Event>) {
        match &mut self.state {
            State::Sequencing(s) => {
                let weight = self.leaders[identity].jito_tip_weight_bps;
                let rank_of = |reward, cost| rank(reward, cost, weight);
                if s.best.as_ref().is_some_and(|best| {
                    match rank_of(mb.reward, mb.execution_cost)
                        .cmp(&rank_of(best.reward, best.execution_cost))
                    {
                        Ordering::Less => true,
                        Ordering::Equal => best.builder_id != builder,
                        Ordering::Greater => false,
                    }
                }) {
                    return (OfferOutcome::NotBest, None);
                }
                let mb = mb.to_stored(builder, self.buf_pool.pop().unwrap_or_default());
                if let Some(replaced) = s.best.replace(mb) {
                    self.buf_pool.push(replaced.graph.into_buffer());
                }
                (OfferOutcome::Best, None)
            }

            State::Tailing(t) => {
                t.round_cost_budget -= mb.execution_cost.unwrap_or(0);
                let increment = mb.to_stored(builder, self.buf_pool.pop().unwrap_or_default());
                let event = Event::TailDispatch { identity: *identity, increment };
                (OfferOutcome::Tail, Some(event))
            }

            State::Idle { .. } => unreachable!("validated against an open round"),
        }
    }

    /// Ends an overdue tail when its leader's bank is unavailable, without
    /// waiting for the next slot's progress.
    pub(crate) fn on_execution_result(
        &mut self,
        identity: &Address,
        now: Instant,
        res: &BatchExecutionResult,
    ) -> Option<Event> {
        let State::Tailing(t) = &self.state else {
            return None;
        };
        if t.leader != *identity ||
            t.slot != res.slot ||
            now <= self.slot_tracker.current().expected_end ||
            !res.results.iter().any(|r| {
                matches!(r, ExecutionResult::NotIncluded(NotIncludedReason::BANK_NOT_AVAILABLE))
            })
        {
            return None;
        }
        let event = Event::EndSequencing {
            identity: t.leader,
            slot: t.slot,
            current_slot: self.slot_tracker.current_slot(),
            last_chosen: None,
        };
        self.state = self.idle(self.slot_tracker.current_slot());
        Some(event)
    }

    /// Checks round eligibility before retaining an offer's orders.
    pub(crate) fn validate_offer(
        &self,
        identity: &Address,
        builder: BuilderId,
        mb: &ReceivedMiniBlock<'_>,
    ) -> Result<(), OfferError> {
        if !self.leaders.contains_key(identity) {
            return Err(OfferError::UnknownConnector);
        }
        let (slot, index, cost_budget) = match &self.state {
            State::Sequencing(s) if s.leader == *identity => (s.slot, s.index, s.round_cost_budget),
            State::Tailing(t) if t.leader == *identity => {
                if builder != t.builder {
                    return Err(OfferError::NotTailWinner);
                }
                (t.slot, t.round_index, t.round_cost_budget)
            }
            _ => return Err(OfferError::NoRoundOpen),
        };
        if mb.graph.slot != slot {
            return Err(OfferError::SlotMismatch);
        }
        if mb.graph.index_in_slot != index {
            return Err(OfferError::IndexMismatch);
        }
        if mb.execution_cost.unwrap_or(0) > cost_budget {
            return Err(OfferError::OverBudget);
        }
        if mb.graph.node_count() == 0 || !valid_chosen_order_graph(&mb.graph) {
            return Err(OfferError::InvalidGraph);
        }
        Ok(())
    }
}

/// What offers in a round are ranked by, highest best.
fn rank(
    reward: MiniBlockReward,
    execution_cost: Option<u64>,
    jito_tip_weight_bps: u16,
) -> (u64, Reverse<u64>) {
    (reward.score(jito_tip_weight_bps), Reverse(execution_cost.unwrap_or(u64::MAX)))
}

#[cfg(test)]
mod tests {
    use gbx_types::{
        MiniBlockUuid, SigPrefix,
        builder::{messages::WireMiniblockV2, typed_bytes::EncodedAs},
        ffi_safety::FfiOption,
        wire::{BuilderOriginatedOrders, CsrNode, NodeOrderRef, WireMiniBlockGraph},
    };

    use super::*;
    use crate::{
        config::{ConnectorConfig, ValidatorTpuReceiver},
        offers::decode,
        slot_tracker::EpochLeaders,
    };

    /// Just past a deadline.
    fn eps() -> Duration {
        Duration::from_micros(1)
    }

    const MAX_BLOCK_COST: u64 = 50_000_000;

    /// A sequencer for `leader`'s active connector, with rounds of `round_ms`,
    /// `round_charge`, and no cost pacing. `leader` leads slots up to
    /// `last_ours`; one not ours leads the rest.
    fn sequencer(leader: Address, round_ms: u64, round_charge: u64, last_ours: u64) -> Sequencer {
        let mut seq = Sequencer::new(
            &[ConnectorConfig {
                identity: leader,
                jito_tip_weight_bps: None,
                round_duration: Duration::from_millis(round_ms),
                first_slot_round_duration: None,
                disable_preconfs: false,
                tpu_receiver: ValidatorTpuReceiver { port_index: 0, home: "tpu-1".into() },
            }],
            Pacing { cost_pacer_intercept: 1.0, market_tick_cost: round_charge },
            rtrb::RingBuffer::new(1).1,
        );
        seq.leaders.get_mut(&leader).unwrap().last_progress = Some(Instant::now());
        let other = Address::new_unique();
        let leaders = (0..64).map(|slot| if slot <= last_ours { leader } else { other }).collect();
        seq.slot_tracker.update_schedule(EpochLeaders { first_slot: 0, leaders });
        seq
    }

    /// Progress that starts `slot` at `at`.
    fn progress(seq: &mut Sequencer, slot: u64, at: Instant) -> Option<Event> {
        seq.on_slot_message(at, at, SlotMessageV2 {
            slot_num: slot,
            slot_start: Nanos::ZERO,
            slot_expected_length: SLOT_DURATION,
            next_leadership: FfiOption::None,
            latest_blockhash: FfiOption::None,
        })
    }

    /// An offer for `leader`'s open round, of execution cost 100.
    fn offer(seq: &mut Sequencer, leader: Address) {
        let orders =
            wincode::serialize(&BuilderOriginatedOrders { txs: vec![], bundles: vec![] }).unwrap();
        let graph = graph_of(&[1]);
        let builder = BuilderId::try_from("b").unwrap();
        seq.on_offer(&leader, builder, &received(&graph, &orders, 1));
    }

    fn market_tick_ts(event: &Event) -> Option<Instant> {
        match event {
            Event::StartRound { market_tick_ts, .. } => *market_tick_ts,
            _ => panic!("not a round start"),
        }
    }

    fn budget(event: &Event) -> u64 {
        match event {
            Event::StartRound { budget, .. } => budget.cost_budget,
            _ => panic!("not a round start"),
        }
    }

    #[test]
    fn ticks_are_stamped_when_the_mini_block_goes_out() {
        let d = Duration::from_millis(40);
        let t0 = Instant::now();
        let slot_end = t0 + SLOT_DURATION;
        let cutoff = slot_end - d;
        let late = t0 + Duration::from_millis(110);
        let leader = Address::new_unique();

        // A paced round goes out at its deadline.
        let mut seq = sequencer(leader, 40, 0, 10);
        let event = progress(&mut seq, 10, t0).unwrap();
        assert_eq!(market_tick_ts(&event), Some(t0 + d));
        let event = seq.tick(t0 + d + eps()).unwrap();
        assert_eq!(market_tick_ts(&event), Some(t0 + d + eps() + d));

        // The last one in the slot is clamped to the cutoff, and so is its
        // tick.
        let event = seq.tick(late).unwrap();
        assert_eq!(market_tick_ts(&event), Some(cutoff));

        // A tail has no tick.
        offer(&mut seq, leader);
        let event = seq.tick(cutoff + eps()).unwrap();
        assert_eq!(market_tick_ts(&event), None);

        // An early round goes out a round after it opens.
        let mut seq = sequencer(leader, 40, 0, 11);
        progress(&mut seq, 10, t0);
        seq.tick(late);
        let event = seq.tick(cutoff + eps()).unwrap();
        assert_eq!(market_tick_ts(&event), Some(cutoff + eps() + d));
    }

    /// A graph of one transaction per `sigs` byte, with no edges.
    fn graph_of(sigs: &[u8]) -> Vec<u8> {
        wincode::serialize(&WireMiniBlockGraph {
            slot: 10,
            index_in_slot: 0,
            uuid: MiniBlockUuid::new(),
            row_offsets: vec![0; sigs.len() + 1],
            col_indices: vec![],
            nodes: sigs
                .iter()
                .map(|&sig| CsrNode {
                    order_ref: NodeOrderRef::Tx { sig: SigPrefix([sig; SigPrefix::LEN]) },
                    depth: 0,
                })
                .collect(),
        })
        .unwrap()
    }

    fn received<'a>(
        graph: &'a [u8],
        orders: &'a [u8],
        protocol_fees: u64,
    ) -> ReceivedMiniBlock<'a> {
        decode(&WireMiniblockV2 {
            protocol_fees,
            jito_tips: 0,
            builder_payment: 0,
            execution_cost: Some(100),
            graph: EncodedAs::new(graph),
            orders: EncodedAs::new(orders),
            is_success: &[],
        })
        .unwrap()
    }

    #[test]
    fn every_round_leaves_room_for_its_charge() {
        let d = Duration::from_millis(50);
        let t0 = Instant::now();
        let charge = 6_300;
        let late = t0 + Duration::from_millis(180);
        let leader = Address::new_unique();

        // Each round's charge counts as used in its slot, set when the round
        // opens, whenever its start is dispatched.
        let mut seq = sequencer(leader, 50, charge, 10);
        let event = progress(&mut seq, 10, t0).unwrap();
        assert_eq!(budget(&event), MAX_BLOCK_COST - charge);
        let event = seq.tick(t0 + d + eps()).unwrap();
        assert_eq!(budget(&event), MAX_BLOCK_COST - 2 * charge);

        // A tail, with no tick, has what is left of the slot.
        offer(&mut seq, leader);
        let event = seq.tick(late).unwrap();
        assert_eq!(budget(&event), MAX_BLOCK_COST - 2 * charge - 100);

        // An early round's starts its slot's count; the next round adds its
        // own.
        let mut seq = sequencer(leader, 50, charge, 11);
        progress(&mut seq, 10, t0);
        let event = seq.tick(late).unwrap();
        assert_eq!(budget(&event), MAX_BLOCK_COST - charge);
        let event = progress(&mut seq, 11, t0 + SLOT_DURATION).unwrap();
        assert_eq!(budget(&event), MAX_BLOCK_COST - 2 * charge);
    }

    #[test]
    fn an_equal_offer_replaces_only_its_own_builders_best() {
        let orders =
            wincode::serialize(&BuilderOriginatedOrders { txs: vec![], bundles: vec![] }).unwrap();
        let (a, b) = (BuilderId::try_from("a").unwrap(), BuilderId::try_from("b").unwrap());
        let (first, again, other) = (graph_of(&[1]), graph_of(&[1]), graph_of(&[2]));
        let leader = Address::new_unique();
        let mut seq = sequencer(leader, 50, 0, 10);
        progress(&mut seq, 10, Instant::now());
        let mut offer = |builder, graph: &[u8], fees| {
            let (outcome, _) = seq.on_offer(&leader, builder, &received(graph, &orders, fees));
            let State::Sequencing(round) = &seq.state else { unreachable!() };
            (outcome, round.best.as_ref().unwrap().graph.view().uuid)
        };

        let (outcome, held) = offer(a, &first, 10);
        assert!(matches!(outcome, OfferOutcome::Best));

        // another builder at the same rank does not displace it
        let (outcome, best) = offer(b, &other, 10);
        assert!(matches!(outcome, OfferOutcome::NotBest));
        assert_eq!(best, held);

        // nor does the incumbent builder's own lower-ranked offer
        let (outcome, best) = offer(a, &other, 9);
        assert!(matches!(outcome, OfferOutcome::NotBest));
        assert_eq!(best, held);

        // the same orders again replace it, under the later uuid
        let (outcome, best) = offer(a, &again, 10);
        assert!(matches!(outcome, OfferOutcome::Best));
        assert_ne!(best, held);
        let held = best;

        // and so do other orders at the same rank
        let (outcome, best) = offer(a, &other, 10);
        assert!(matches!(outcome, OfferOutcome::Best));
        assert_ne!(best, held);
    }

    #[test]
    fn silent_connector_deactivates_and_stops_opening_rounds() {
        let leader = Address::new_unique();
        let other = Address::new_unique();
        let mut seq = Sequencer::new(
            &[ConnectorConfig {
                identity: leader,
                jito_tip_weight_bps: None,
                round_duration: Duration::from_millis(50),
                first_slot_round_duration: None,
                disable_preconfs: false,
                tpu_receiver: ValidatorTpuReceiver { port_index: 0, home: "tpu-1".into() },
            }],
            Pacing { cost_pacer_intercept: 1.0, market_tick_cost: 0 },
            rtrb::RingBuffer::new(1).1,
        );
        // `leader` leads slots 11..15; another validator leads 0..11 and
        // 15..64.
        let leaders =
            (0..64).map(|slot| if (11..15).contains(&slot) { leader } else { other }).collect();
        seq.slot_tracker.update_schedule(EpochLeaders { first_slot: 0, leaders });

        let t0 = Instant::now();
        let slot_progress = |slot| SlotProgress {
            slot_num: slot,
            observed_at: Nanos::now(),
            current_slot_progress: 0,
            slot_duration_override_ms: FfiOption::None,
            next_leadership: FfiOption::None,
            latest_blockhash: FfiOption::None,
        };
        seq.on_progress(&leader, t0, slot_progress(10));
        assert!(seq.is_connected(&leader));

        // Still active before `ACTIVE_TIMEOUT`.
        assert_eq!(seq.silent(t0 + Duration::from_secs(2)), None);
        assert!(seq.is_connected(&leader));

        // Open an early round for slot 11 while still active.
        assert!(matches!(
            seq.on_slot_last_shred(10, t0 + Duration::from_secs(2)),
            Some(Event::StartRound { identity, .. }) if identity == leader
        ));

        // Past `ACTIVE_TIMEOUT`, the leader is reported silent and deactivating
        // ends its open round.
        let after = t0 + ACTIVE_TIMEOUT + Duration::from_millis(200);
        assert_eq!(seq.silent(after), Some(leader));
        let event = seq.deactivate(&leader);
        assert!(matches!(
            event,
            Some(Event::EndSequencing { identity, slot: 11, .. }) if identity == leader
        ));
        assert_eq!(seq.silent(after), None);
        assert!(!seq.is_connected(&leader));
        assert!(seq.leader_here(11).is_none());
        assert!(seq.on_slot_last_shred(10, after).is_none());

        // Sending progress again reactivates the connector.
        seq.on_progress(&leader, after + Duration::from_millis(100), slot_progress(10));
        assert!(seq.is_connected(&leader));
        assert_eq!(seq.leader_here(11), Some(leader));
    }
}
