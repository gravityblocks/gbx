use flux::timing::{Duration, Instant, Nanos};

use crate::metrics::NETWORK_STATUS;

/// Counts and longest stage times since the last status tick, which
/// publishes and resets them.
#[derive(Default)]
pub(crate) struct LoopStats {
    /// Longest time between two loop starts: how long a frame can wait unread.
    pub(crate) loop_gap: Duration,
    pub(crate) poll: Duration,
    pub(crate) connectors_tick: Duration,
    pub(crate) builders_tick: Duration,
    pub(crate) sequencer_tick: Duration,
    pub(crate) connectors_flush: Duration,
    pub(crate) builders_flush: Duration,
    pub(crate) dispatch: Duration,
    /// Most builder flow frames left waiting by the forwarding budget.
    pub(crate) flow_backlog_max: usize,
    pub(crate) orders_forwarded: u64,
    pub(crate) orders_dropped_dead: u64,
    pub(crate) mempool_published: u64,
    /// Chosen mini-blocks not sent: orders overwritten, or the leader's
    /// connector disconnected or refused them.
    pub(crate) chosen_not_sent: u64,
    /// TPU receiver flow frames that weren't a transaction or an oracle
    /// update: a `TpuAddrs` frame, or one that did not decode.
    pub(crate) tpu_receiver_invalid: u64,
    /// TPU receiver transactions kept from builders: their connector isn't
    /// active here.
    pub(crate) tpu_receiver_inactive: u64,
    /// Jito receiver packets, bundles and messages that didn't decode.
    pub(crate) jito_receiver_invalid: u64,
    pub(crate) jito_receiver_inactive: u64,
}

impl LoopStats {
    /// Sets the `network_status` gauges, with the order store's current size.
    /// The same as a log line.
    pub(crate) fn publish(&self, order_store_entries: usize) -> String {
        publish([
            ("loop_gap_max_ns", ns(self.loop_gap)),
            ("poll_max_ns", ns(self.poll)),
            ("connectors_tick_max_ns", ns(self.connectors_tick)),
            ("builders_tick_max_ns", ns(self.builders_tick)),
            ("sequencer_tick_max_ns", ns(self.sequencer_tick)),
            ("connectors_flush_max_ns", ns(self.connectors_flush)),
            ("builders_flush_max_ns", ns(self.builders_flush)),
            ("dispatch_max_ns", ns(self.dispatch)),
            ("flow_backlog_max", self.flow_backlog_max as i64),
            ("orders_forwarded", self.orders_forwarded as i64),
            ("orders_dropped_dead", self.orders_dropped_dead as i64),
            ("mempool_published", self.mempool_published as i64),
            ("order_store_entries", order_store_entries as i64),
            ("chosen_not_sent", self.chosen_not_sent as i64),
            ("tpu_receiver_invalid", self.tpu_receiver_invalid as i64),
            ("tpu_receiver_inactive", self.tpu_receiver_inactive as i64),
            ("jito_receiver_invalid", self.jito_receiver_invalid as i64),
            ("jito_receiver_inactive", self.jito_receiver_inactive as i64),
        ])
    }
}

/// The block engine tile's counts and longest stage times since the last
/// status tick, which publishes and resets them.
#[derive(Default)]
pub(crate) struct BlockEngineStats {
    pub(crate) loop_gap: Duration,
    pub(crate) poll: Duration,
    pub(crate) orders: Duration,
    pub(crate) tick: Duration,
    pub(crate) flush: Duration,
    pub(crate) preconf: Duration,
    /// Orders lapped in the dcache before they were read.
    pub(crate) orders_lost: u64,
    /// Preconfirmation datagrams the socket didn't take.
    pub(crate) preconfs_dropped: u64,
}

impl BlockEngineStats {
    /// Sets its `network_status` gauges. The same as a log line.
    pub(crate) fn publish(&self) -> String {
        publish([
            ("block_engine_loop_gap_max_ns", ns(self.loop_gap)),
            ("block_engine_poll_max_ns", ns(self.poll)),
            ("block_engine_orders_max_ns", ns(self.orders)),
            ("block_engine_tick_max_ns", ns(self.tick)),
            ("block_engine_flush_max_ns", ns(self.flush)),
            ("block_engine_preconf_max_ns", ns(self.preconf)),
            ("block_engine_orders_lost", self.orders_lost as i64),
            ("preconfs_dropped", self.preconfs_dropped as i64),
        ])
    }
}

fn ns(duration: Duration) -> i64 {
    Nanos::from(duration).0 as i64
}

fn publish<const N: usize>(stats: [(&str, i64); N]) -> String {
    for (stat, value) in stats {
        NETWORK_STATUS.with_label_values(&[stat]).set(value);
    }
    stats.map(|(stat, value)| format!("{stat}={value}")).join(" ")
}

/// Times consecutive stages with one clock read each.
pub(crate) struct Lap(Instant);

impl Lap {
    pub(crate) const fn new(start: Instant) -> Self {
        Self(start)
    }

    /// Keeps the time since the last lap in `longest`, if it is longer.
    pub(crate) fn record(&mut self, longest: &mut Duration) {
        let now = Instant::now();
        *longest = (*longest).max(now.saturating_sub(self.0));
        self.0 = now;
    }
}
