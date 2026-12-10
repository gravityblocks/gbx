use std::collections::VecDeque;

use gbx_types::{
    BundleId, SigPrefix,
    order::{BundleOffset, TxBytesOffset},
};
use rts_alloc::Allocator;
use rustc_hash::{FxBuildHasher, FxHashMap};
use tracing::info;

const EXPECTED_ORDERS_PER_SLOT: usize = 100_000;

/// All data that is kept for a full leadership (generally 4 slots)
pub(crate) struct StateCache {
    // tx sig-prefix -> offset, also serves as dedup
    txs: FxHashMap<SigPrefix, TxBytesOffset>,
    // bundle id -> tx offsets
    bundles: FxHashMap<BundleId, Vec<TxBytesOffset>>,
    allocs: VecDeque<TxBytesOffset>,
    /// Retired allocations occupy the front; new orders append behind them.
    retired_allocs: usize,
    retired_bundles: VecDeque<Vec<TxBytesOffset>>,
}

impl Default for StateCache {
    fn default() -> Self {
        Self::new()
    }
}

impl StateCache {
    pub(crate) fn new() -> Self {
        Self {
            txs: FxHashMap::with_capacity_and_hasher(EXPECTED_ORDERS_PER_SLOT, FxBuildHasher),
            bundles: FxHashMap::with_capacity_and_hasher(EXPECTED_ORDERS_PER_SLOT, FxBuildHasher),
            allocs: VecDeque::with_capacity(EXPECTED_ORDERS_PER_SLOT),
            retired_allocs: 0,
            retired_bundles: VecDeque::with_capacity(EXPECTED_ORDERS_PER_SLOT),
        }
    }

    /// Takes ownership of memory, returns whether the tx is new
    pub(crate) fn new_tx(&mut self, sig_prefix: SigPrefix, tx: TxBytesOffset) -> bool {
        self.allocs.push_back(tx);
        self.txs.insert(sig_prefix, tx).is_none()
    }

    pub(crate) fn new_bundle(&mut self, bundle: BundleOffset) {
        self.allocs.extend(bundle.txs.iter().copied());
        self.bundles.insert(bundle.ext_uuid, bundle.txs);
    }

    pub(crate) fn get_bundle_offsets(&self, id: &BundleId) -> Option<&[TxBytesOffset]> {
        self.bundles.get(id).map(Vec::as_slice)
    }

    pub(crate) fn get_tx_offset(&self, sig_prefix: &SigPrefix) -> Option<TxBytesOffset> {
        self.txs.get(sig_prefix).copied()
    }

    pub(crate) fn clear(&mut self) {
        info!(
            txs = self.txs.len(),
            bundles = self.bundles.len(),
            allocs = self.allocs.len() - self.retired_allocs,
            "retiring cached orders"
        );

        self.retired_allocs = self.allocs.len();
        self.txs.clear();
        self.retired_bundles.extend(self.bundles.drain().map(|(_, txs)| txs));
    }

    pub(crate) fn free_retired(&mut self, allocator: &Allocator, limit: usize) {
        if self.retired_allocs > 0 {
            let count = self.retired_allocs.min(limit);
            for tx in self.allocs.drain(..count) {
                tx.free(allocator);
            }
            self.retired_allocs -= count;
        }

        if !self.retired_bundles.is_empty() {
            let count = self.retired_bundles.len().min(limit);
            self.retired_bundles.drain(..count);
        }
    }
}
