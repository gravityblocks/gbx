use flux::timing::Nanos;
use gbx_types::{
    LeaderState, NextLeaderRange, SlotProgress, WARMUP_SLOTS,
    consts::{ALPENGLOW_FIRST_SLOT_BUFFER, SLOT_DURATION},
    wire::SlotNum,
};

use crate::config::LEADER_WINDOW_SLOTS;

const PRE_WARMUP_RETENTION_SLOTS: u64 = 5;

#[derive(Clone, Copy, Default)]
pub(crate) struct ConnectorProgressTracker {
    pub(crate) current_slot: SlotNum,
    pub(crate) leader_state: LeaderState,
    pub(crate) first_progress_observed_at: Nanos,
    pub(crate) expected_end: Nanos,
    next_sequencing_slot: Option<SlotNum>,
}

impl ConnectorProgressTracker {
    pub(crate) fn retain_for_scheduling(&self) -> bool {
        self.next_sequencing_slot.is_some_and(|next| {
            self.current_slot.saturating_add(WARMUP_SLOTS + PRE_WARMUP_RETENTION_SLOTS) >= next
        })
    }

    pub(crate) fn update(&mut self, progress: SlotProgress) -> bool {
        if self.current_slot != progress.slot_num || self.first_progress_observed_at == Nanos::ZERO
        {
            self.first_progress_observed_at = progress.observed_at;
            let duration = Option::<u64>::from(progress.slot_duration_override_ms)
                .map_or(SLOT_DURATION, Nanos::from_millis);
            self.expected_end = progress.observed_at + duration;
            // A window's first slot is reported once its bank exists. Its
            // progress is the share of the slot that has passed by then.
            if progress.slot_num.is_multiple_of(LEADER_WINDOW_SLOTS as u64) {
                let passed = duration * u64::from(progress.current_slot_progress.min(100)) / 100u64;
                self.expected_end =
                    self.expected_end.saturating_sub(passed + ALPENGLOW_FIRST_SLOT_BUFFER);
            }
        }
        self.current_slot = progress.slot_num;
        let next_leadership: Option<NextLeaderRange> = progress.next_leadership.into();
        self.next_sequencing_slot = next_leadership.map(|next| next.start);
        self.leader_state.update(progress.slot_num, next_leadership)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_windows_first_slot_is_dated_from_its_progress() {
        let expected_end = |slot_num, current_slot_progress| {
            let mut tracker = ConnectorProgressTracker::default();
            tracker.update(SlotProgress {
                slot_num,
                observed_at: Nanos::from_millis(1_000),
                current_slot_progress,
                slot_duration_override_ms: None.into(),
                next_leadership: None.into(),
                latest_blockhash: None.into(),
            });
            tracker.expected_end
        };

        // Reported 40 ms into its 144 ms.
        assert_eq!(expected_end(4, 20), Nanos::from_millis(1_104));
        assert_eq!(expected_end(5, 0), Nanos::from_millis(1_200));
    }
}
