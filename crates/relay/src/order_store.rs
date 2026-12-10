use std::{
    collections::VecDeque,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering, fence},
    },
};

use crossbeam_utils::CachePadded;
use flux::{type_hash_derive::TypeHash, utils::ArrayVec};
use gbx_types::{
    SigPrefix,
    builder::wire_view::OrdersView,
    consts::MAX_TXS_PER_BUNDLE,
    wire::{NodeOrderRef, WireSharableBundle, WireSharableTx},
};
use rustc_hash::{FxBuildHasher, FxHashMap};

/// Orders the index is reserved for: 2^22 slots. Removals leave tombstones,
/// which only an inline rehash clears, unless the table stays sparse: capped
/// at `MAX_INDEXED_ORDERS`, a quarter of its slots, churn leaves almost none.
const INDEX_CAPACITY: usize = 1 << 21;

/// The most orders indexed at once; a new one past it evicts the oldest.
/// ~30 minutes of flow on average, ~200 s at a leadership's peak.
const MAX_INDEXED_ORDERS: usize = 1_000_000;

/// 8 GiB: ~30 minutes of mempool flow at ~4 MB/s, so a chosen mini-block's
/// orders are still stored when it is sent.
pub const ORDER_STORE_CAPACITY: usize = 1 << 33;

/// The writer announces `capacity / ANNOUNCE_STEPS` ahead, 1 MiB of the 8 GiB
/// store, so readers' cached position changes once per ~1k orders rather than
/// per insert. Readers lose that much of a lap's margin.
const ANNOUNCE_STEPS: usize = 8192;

/// An order's transactions in this store, valid until their bytes are
/// overwritten.
#[derive(Clone, Copy, TypeHash)]
#[repr(C)]
pub(crate) struct OrderHandle {
    position: usize,
    /// Cumulative transaction end offsets; the last is the order's length.
    pub(crate) transaction_ends: ArrayVec<usize, MAX_TXS_PER_BUNDLE>,
}

impl OrderHandle {
    fn len(&self) -> usize {
        self.transaction_ends.last().copied().unwrap_or_default()
    }
}

// `ArrayVec` has no `Debug`.
impl std::fmt::Debug for OrderHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrderHandle")
            .field("position", &self.position)
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

pub(crate) struct OrderEntry {
    pub(crate) handle: OrderHandle,
    pub(crate) sent_to_builders: bool,
    pub(crate) sent_to_mempool: bool,
    /// The connector a TPU receiver transaction or Jito receiver order was
    /// sent to builders as.
    /// Builders should send that connector only a reference to it, since they
    /// take it for the connector's own order, so the relay attaches its bytes
    /// to offers for that connector. Builders should send its bytes to every
    /// other connector themselves, hence the index, not a flag. Temporary:
    /// remove it once every transaction reaches the relay through a TPU
    /// receiver.
    pub(crate) received_for: Option<u16>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum StoreError {
    #[error("empty order")]
    Empty,
    #[error("order exceeds store capacity")]
    TooLarge,
    #[error("transaction has no readable signature prefix")]
    InvalidTransaction,
}

/// Fixed-capacity payload ring with deduplication while entries remain
/// resident.
///
/// Capacity excludes the index and insertion queue. Handles belong to this
/// store; an [`OrderReader`] reads them on other threads.
pub struct OrderStore {
    ring: Arc<Ring>,
    position: usize,
    /// How far readers have been told the bytes may be written: at least
    /// `position`.
    announced: usize,
    orders: FxHashMap<NodeOrderRef, OrderEntry>,
    /// Each indexed order's position, oldest first, for eviction.
    inserts: VecDeque<(NodeOrderRef, usize)>,
}

impl OrderStore {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity.is_power_of_two(), "order store capacity must be a power of two");
        Self {
            ring: Arc::new(Ring::new(capacity)),
            position: 0,
            announced: 0,
            orders: FxHashMap::with_capacity_and_hasher(INDEX_CAPACITY, FxBuildHasher),
            inserts: VecDeque::with_capacity(MAX_INDEXED_ORDERS),
        }
    }

    /// Maps every page of the bytes and the index, so their first use faults
    /// nothing in. Call on the thread that uses the store, before any insert.
    pub(crate) fn fault_in(&mut self) {
        const PAGE_SIZE: usize = 4096;

        let bytes = self.ring.bytes;
        for offset in (0..self.ring.capacity).step_by(PAGE_SIZE) {
            // Volatile: the allocation is already zero, so a plain write of
            // zero could be elided.
            unsafe { bytes.add(offset).write_volatile(0) };
        }
        let handle = OrderHandle { position: 0, transaction_ends: ArrayVec::default() };
        for n in 0..INDEX_CAPACITY as u64 {
            let mut sig = [0; SigPrefix::LEN];
            sig[..8].copy_from_slice(&n.to_le_bytes());
            let key = NodeOrderRef::Tx { sig: SigPrefix(sig) };
            self.orders.insert(key, OrderEntry {
                handle,
                sent_to_builders: false,
                sent_to_mempool: false,
                received_for: None,
            });
            if self.inserts.len() < MAX_INDEXED_ORDERS {
                self.inserts.push_back((key, 0));
            }
        }
        self.orders.clear();
        self.inserts.clear();
    }

    pub(crate) fn len(&self) -> usize {
        self.orders.len()
    }

    pub fn reader(&self) -> OrderReader {
        OrderReader(Arc::clone(&self.ring))
    }

    pub(crate) fn trim(&mut self) {
        const IDLE_RETAINED_ORDERS: usize = 200_000;
        const TRIM_BATCH: usize = 250;

        let excess = self.inserts.len().saturating_sub(IDLE_RETAINED_ORDERS).min(TRIM_BATCH);
        for (key, _) in self.inserts.drain(..excess) {
            self.orders.remove(&key);
        }
    }

    pub(crate) fn insert_tx(
        &mut self,
        tx: WireSharableTx<'_>,
    ) -> Result<&mut OrderEntry, StoreError> {
        let sig = tx.try_sig_prefix().ok_or(StoreError::InvalidTransaction)?;
        self.insert(NodeOrderRef::Tx { sig }, &[tx])
    }

    pub(crate) fn insert_bundle(
        &mut self,
        bundle: &WireSharableBundle<'_>,
    ) -> Result<&mut OrderEntry, StoreError> {
        if bundle.txs.iter().any(|tx| tx.try_sig_prefix().is_none()) {
            return Err(StoreError::InvalidTransaction);
        }
        self.insert(NodeOrderRef::Bundle { id: bundle.ext_uuid }, &bundle.txs)
    }

    fn insert(
        &mut self,
        key: NodeOrderRef,
        txs: &[WireSharableTx<'_>],
    ) -> Result<&mut OrderEntry, StoreError> {
        if txs.is_empty() || txs.iter().any(|tx| tx.tx_bytes.is_empty()) {
            return Err(StoreError::Empty);
        }
        if self.orders.contains_key(&key) {
            return Ok(self.orders.get_mut(&key).unwrap());
        }
        let mut len = 0usize;
        let mut transaction_ends = ArrayVec::new();
        for tx in txs {
            let end = len.checked_add(tx.tx_bytes.len()).ok_or(StoreError::TooLarge)?;
            if end > self.ring.capacity {
                return Err(StoreError::TooLarge);
            }
            transaction_ends.push(end);
            len = end;
        }
        let capacity = self.ring.capacity;
        let mut position = self.position;
        let mut offset = position & (capacity - 1);
        if len > capacity - offset {
            position =
                position.checked_add(capacity - offset).expect("order store position overflow");
            offset = 0;
        }
        let end = position.checked_add(len).expect("order store position overflow");
        let oldest = end.saturating_sub(capacity);
        while self.inserts.front().is_some_and(|&(_, position)| position < oldest) {
            let (key, _) = self.inserts.pop_front().unwrap();
            self.orders.remove(&key);
        }
        if self.inserts.len() == MAX_INDEXED_ORDERS {
            let (key, _) = self.inserts.pop_front().unwrap();
            self.orders.remove(&key);
        }

        // Announced before the bytes it overwrites, for readers' checks.
        if end > self.announced {
            self.announced = end + capacity / ANNOUNCE_STEPS;
            self.ring.position.store(self.announced, Ordering::Relaxed);
            fence(Ordering::Release);
        }
        for (tx, &end) in txs.iter().zip(&transaction_ends) {
            let start = offset + end - tx.tx_bytes.len();
            // Only the store writes, and `offset + len` is within capacity.
            unsafe {
                self.ring
                    .bytes
                    .add(start)
                    .copy_from_nonoverlapping(tx.tx_bytes.as_ptr(), tx.tx_bytes.len());
            }
        }
        self.position = end;
        self.inserts.push_back((key, position));
        Ok(self.orders.entry(key).or_insert(OrderEntry {
            handle: OrderHandle { position, transaction_ends },
            sent_to_builders: false,
            sent_to_mempool: false,
            received_for: None,
        }))
    }

    /// Stores a mini block's builder-originated orders.
    pub(crate) fn insert_orders(&mut self, orders: &OrdersView<'_>) -> Result<(), StoreError> {
        for tx in orders.txs() {
            self.insert_tx(tx)?;
        }
        for bundle in orders.bundles() {
            self.insert_bundle(&bundle)?;
        }
        Ok(())
    }

    /// `entry`'s transactions, in order. `None` if its bytes were overwritten.
    pub(crate) fn transactions<'a>(
        &'a self,
        entry: &'a OrderEntry,
    ) -> Option<impl Iterator<Item = &'a [u8]>> {
        let bytes = self.get(entry.handle)?;
        let mut start = 0;
        Some(entry.handle.transaction_ends.iter().map(move |&end| {
            let tx = &bytes[start..end];
            start = end;
            tx
        }))
    }

    pub(crate) fn entry(&self, key: NodeOrderRef) -> Option<&OrderEntry> {
        self.orders.get(&key)
    }

    /// Returns None if any of the order's bytes have been overwritten.
    pub(crate) fn get(&self, handle: OrderHandle) -> Option<&[u8]> {
        let capacity = self.ring.capacity;
        let len = handle.len();
        if handle.position < self.position.saturating_sub(capacity) ||
            handle.position.checked_add(len)? > self.position
        {
            return None;
        }
        let offset = handle.position & (capacity - 1);
        if offset.checked_add(len)? > capacity {
            return None;
        }
        // Written in full, and only `&mut self` writes again.
        Some(unsafe { std::slice::from_raw_parts(self.ring.bytes.add(offset), len) })
    }
}

/// Reads an [`OrderStore`]'s bytes on another thread.
#[derive(Clone)]
pub struct OrderReader(Arc<Ring>);

impl OrderReader {
    /// Copies `handle`'s bytes, which the store has written, into `buf`.
    /// False if the store overwrote them, before or during the copy.
    pub(crate) fn read(&self, handle: &OrderHandle, buf: &mut Vec<u8>) -> bool {
        let ring = &*self.0;
        let offset = handle.position & (ring.capacity - 1);
        let len = handle.len();
        buf.clear();
        buf.reserve(len);
        // Races a lapping write, which the check below catches.
        unsafe {
            buf.as_mut_ptr().copy_from_nonoverlapping(ring.bytes.add(offset), len);
            buf.set_len(len);
        }
        fence(Ordering::Acquire);
        let announced = ring.position.load(Ordering::Relaxed);
        handle.position >= announced.saturating_sub(ring.capacity)
    }
}

/// The store's bytes, and how far its writer has announced writing them.
struct Ring {
    /// On its own cache line: written once per announce step, read per
    /// streamed order.
    position: CachePadded<AtomicUsize>,
    bytes: *mut u8,
    capacity: usize,
}

// Shared only through `OrderStore`, the one writer, and `OrderReader`.
unsafe impl Send for Ring {}
unsafe impl Sync for Ring {}

impl Ring {
    fn new(capacity: usize) -> Self {
        let bytes = Box::into_raw(vec![0u8; capacity].into_boxed_slice()).cast::<u8>();
        Self { position: CachePadded::new(AtomicUsize::new(0)), bytes, capacity }
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        drop(unsafe {
            Box::from_raw(std::ptr::slice_from_raw_parts_mut(self.bytes, self.capacity))
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader gets an order's bytes until the store writes over them.
    #[test]
    fn reader_detects_overwritten_orders() {
        // A signature count, then the first signature: each tx's prefix
        // differs.
        let txs: Vec<[u8; 17]> = (1..=4).map(|n| [n; 17]).collect();
        let mut store = OrderStore::new(64);
        let reader = store.reader();
        let mut insert =
            |tx: &[u8]| store.insert_tx(WireSharableTx { tx_bytes: tx }).unwrap().handle;
        let first = insert(&txs[0]);
        let second = insert(&txs[1]);
        let mut buf = Vec::new();
        assert!(reader.read(&first, &mut buf));
        assert_eq!(buf, txs[0]);

        // The fourth doesn't fit before the end, so it wraps over the first.
        insert(&txs[2]);
        insert(&txs[3]);
        assert!(!reader.read(&first, &mut buf));
        assert!(reader.read(&second, &mut buf));
        assert_eq!(buf, txs[1]);
    }
}
