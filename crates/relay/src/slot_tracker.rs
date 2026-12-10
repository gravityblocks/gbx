use flux::timing::{Instant, Nanos};
use gbx_types::builder::progress::SlotMessageV2;
use solana_address::Address;
use tracing::warn;

pub(crate) const SLOT_DURATION: Nanos = Nanos::from_millis(200);
pub(crate) const MAX_BLOCK_COST: u64 = 50_000_000;

pub(crate) struct EpochLeaders {
    pub(crate) first_slot: u64,
    pub(crate) leaders: Vec<Address>,
}

impl EpochLeaders {
    fn leader_at(&self, slot: u64) -> Option<Address> {
        let index = usize::try_from(slot.checked_sub(self.first_slot)?).ok()?;
        self.leaders.get(index).copied()
    }
}

#[derive(Default)]
struct LeaderSchedule {
    current: Option<EpochLeaders>,
    next: Option<EpochLeaders>,
}

impl LeaderSchedule {
    pub(crate) fn leader_at(&self, slot: u64) -> Option<Address> {
        self.current
            .as_ref()
            .and_then(|epoch| epoch.leader_at(slot))
            .or_else(|| self.next.as_ref().and_then(|epoch| epoch.leader_at(slot)))
    }

    /// Installs a complete current or next epoch, already checked by the RPC
    /// fetcher.
    fn insert_epoch(&mut self, epoch: EpochLeaders) {
        self.maybe_advance(epoch.first_slot);
        if self.current.as_ref().is_none_or(|current| epoch.first_slot == current.first_slot) {
            self.current = Some(epoch);
        } else {
            self.next = Some(epoch);
        }
    }

    /// Promotes the cached next epoch when the supplied slot enters it.
    pub(crate) fn maybe_advance(&mut self, slot: u64) {
        if self.next.as_ref().is_some_and(|epoch| slot >= epoch.first_slot) {
            self.current = self.next.take();
        }
    }
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SlotView {
    pub(crate) slot: u64,
    pub(crate) leader: Address,
    /// When the slot started, by the relay's clock: when the relay heard of
    /// it, less how late its connector reported it and a round trip to it.
    pub(crate) started_at: Instant,
    pub(crate) expected_end: Instant,
    pub(crate) max_block_cost: u64,
}

pub(crate) struct SlotTracker {
    leader_schedule: LeaderSchedule,
    current: SlotView,
}

impl SlotTracker {
    pub(crate) fn new() -> Self {
        Self { leader_schedule: LeaderSchedule::default(), current: SlotView::default() }
    }

    pub(crate) fn update_schedule(&mut self, epoch: EpochLeaders) {
        self.leader_schedule.insert_epoch(epoch);
    }

    pub(crate) const fn current(&self) -> &SlotView {
        &self.current
    }

    pub(crate) const fn current_slot(&self) -> u64 {
        self.current.slot
    }

    /// `slot`'s leader, if the schedule covers it.
    pub(crate) fn leader_at(&self, slot: u64) -> Option<Address> {
        self.leader_schedule.leader_at(slot)
    }

    /// Returns whether the current slot advanced. `started_at` is when the
    /// slot started, by the relay's clock.
    // TODO:
    // - Shorten `expected_end` by the time a slot takes to fill, so the tail
    //   round does not fall mid-slot.
    // - Move the per-leader slot activation length here.
    pub(crate) fn on_progress(&mut self, started_at: Instant, progress: SlotMessageV2) -> bool {
        if progress.slot_num <= self.current.slot {
            return false;
        }

        let Some(leader) = self.leader_schedule.leader_at(progress.slot_num) else {
            warn!(slot = progress.slot_num, "leader schedule unavailable for observed slot");
            return false;
        };

        self.current = SlotView {
            slot: progress.slot_num,
            leader,
            started_at,
            expected_end: started_at + progress.slot_expected_length,
            max_block_cost: MAX_BLOCK_COST,
        };

        self.leader_schedule.maybe_advance(progress.slot_num);
        true
    }
}
