use flux::timing::Nanos;

/// An order sent less than this before its slot's expected end can miss the
/// slot's last round. Must exceed a round, a late slot report (30 ms) and the
/// trip to the relay together.
const LATE_ORDER_MARGIN: Nanos = Nanos::from_millis(100);

/// When the first and the last order of a slot were sent to the relay.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SentOrders {
    pub(crate) first_at: Nanos,
    pub(crate) last_at: Nanos,
}

impl SentOrders {
    pub(crate) fn record(sent: &mut Option<Self>, at: Nanos) {
        sent.get_or_insert(Self { first_at: at, last_at: at }).last_at = at;
    }
}

/// Tracks whether a leadership's slots schedule the orders sent for them.
#[derive(Default)]
pub(crate) struct ScheduleCheck {
    /// The previous slot scheduled nothing and sent an order too late for its
    /// last round, so the current slot must schedule it.
    pub(crate) has_carried_order: bool,
    /// A slot missed its schedule and no later slot has scheduled since.
    has_missed: bool,
}

impl ScheduleCheck {
    /// Ends a sequencing slot in which `num_scheduled` transactions were
    /// scheduled. Returns whether it had orders to schedule and scheduled none.
    pub(crate) fn end_slot(
        &mut self,
        expected_end: Nanos,
        sent: Option<SentOrders>,
        num_scheduled: usize,
    ) -> bool {
        if 0 < num_scheduled {
            *self = Self::default();
            return false;
        }

        let late_from = expected_end.saturating_sub(LATE_ORDER_MARGIN);
        let missed = self.has_carried_order || sent.is_some_and(|sent| sent.first_at < late_from);
        self.has_carried_order = sent.is_some_and(|sent| late_from <= sent.last_at);
        self.has_missed |= missed;
        missed
    }

    /// Ends the leadership. Returns whether it ended on a missed schedule.
    pub(crate) fn end_leadership(&mut self) -> bool {
        std::mem::take(self).has_missed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EXPECTED_END: Nanos = Nanos::from_millis(1_200);

    /// Ends a slot that runs from 1000 ms to an expected 1200 ms, with orders
    /// sent at `sent_ms` into it.
    fn end_slot(check: &mut ScheduleCheck, sent_ms: &[u64], num_scheduled: usize) -> bool {
        let mut sent = None;
        for ms in sent_ms {
            SentOrders::record(&mut sent, Nanos::from_millis(1_000 + ms));
        }
        check.end_slot(EXPECTED_END, sent, num_scheduled)
    }

    #[test]
    fn a_late_order_is_the_next_slots_to_schedule() {
        // Slots 482748294 and 482748295 on testnet.
        let mut check = ScheduleCheck::default();
        assert!(!end_slot(&mut check, &[176], 0));
        assert!(!end_slot(&mut check, &[], 1));
        assert!(!check.end_leadership());

        // Unscheduled there too, it is a miss.
        assert!(!end_slot(&mut check, &[176], 0));
        assert!(end_slot(&mut check, &[], 0));
        assert!(check.end_leadership());
    }

    #[test]
    fn a_late_order_in_the_last_slot_is_no_miss() {
        // Slots 482759780 to 482759783 on testnet. The last slot runs past its
        // expected end.
        let mut check = ScheduleCheck::default();
        assert!(!end_slot(&mut check, &[86], 3));
        assert!(!end_slot(&mut check, &[177, 188], 0));
        assert!(!end_slot(&mut check, &[], 2));
        assert!(!end_slot(&mut check, &[250], 0));
        assert!(check.has_carried_order);
        assert!(!check.end_leadership());
        assert!(!check.has_carried_order);

        // Nor does it count towards the next leadership.
        assert!(!end_slot(&mut check, &[], 0));
        assert!(!check.end_leadership());
    }

    #[test]
    fn a_late_order_may_be_scheduled_in_its_own_slot() {
        let mut check = ScheduleCheck::default();
        assert!(!end_slot(&mut check, &[120], 1));
        assert!(!end_slot(&mut check, &[], 0));
        assert!(!check.end_leadership());
    }

    #[test]
    fn an_unscheduled_order_is_a_miss_until_a_later_slot_schedules() {
        let mut check = ScheduleCheck::default();
        // A late order does not hide an earlier one.
        assert!(end_slot(&mut check, &[20, 190], 0));
        assert!(!end_slot(&mut check, &[20], 1));
        assert!(!check.end_leadership());

        assert!(end_slot(&mut check, &[20], 0));
        assert!(!end_slot(&mut check, &[], 0));
        assert!(check.end_leadership());
    }
}
