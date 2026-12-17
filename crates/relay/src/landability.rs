//! The slot feed supplies transaction data. Only a matching confirmed RPC
//! blockhash makes it eligible for filtering.

use std::{
    collections::{BTreeMap, VecDeque},
    hash::Hash,
};

use agave_transaction_view::transaction_view::SanitizedTransactionView;
use flux::timing::Nanos;
use gbx_types::wire::WireSharableTx;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};
use solana_clock::{MAX_PROCESSING_AGE, MAX_RECENT_BLOCKHASHES};
use solana_svm_transaction::svm_message::SVMStaticMessage;
use wincode::{SchemaRead, adapter::DefaultOnEmptyRead};

use crate::rpc::{ConfirmedBlock, SlotBlockhash};

const PENDING_SLOTS: u64 = 64;
type Signature = [u8; 64];
type Blockhash = [u8; 32];
// The feed encodes a nonce as its account followed by its stored hash.
type Nonce = [[u8; 32]; 2];

#[derive(SchemaRead)]
pub(crate) struct BatchHeader {
    pub(crate) slot: u64,
    parent_slot: u64,
    start_index: u32,
    end_index: u32,
    pub(crate) last_in_slot: bool,
}

#[derive(SchemaRead)]
struct Batch<'a> {
    header: BatchHeader,
    _first_shred_at: Nanos,
    signatures: &'a [Signature],
    blockhash: Option<Blockhash>,
    #[wincode(with = "DefaultOnEmptyRead<&'a [Nonce]>")]
    nonces: &'a [Nonce],
}

#[derive(Default)]
struct Pending {
    parent: u64,
    next_index: u32,
    signatures: Vec<Signature>,
    nonces: Vec<Nonce>,
    blockhash: Option<Blockhash>,
}

// Limit both memory and rehashing on the network thread. Eviction can only
// let more orders through.
struct Cache<T> {
    keys: FxHashSet<T>,
    fifo: VecDeque<T>,
}

impl<T: Copy + Eq + Hash> Cache<T> {
    fn new(capacity: usize) -> Self {
        Self {
            keys: FxHashSet::with_capacity_and_hasher(capacity * 2, FxBuildHasher),
            fifo: VecDeque::with_capacity(capacity),
        }
    }

    fn insert(&mut self, key: T) {
        if self.keys.insert(key) {
            if self.fifo.len() == self.fifo.capacity() {
                self.keys.remove(&self.fifo.pop_front().unwrap());
            }
            self.fifo.push_back(key);
        }
    }
}

pub(crate) struct Landability {
    pending: BTreeMap<u64, Pending>,
    newest_slot: u64,
    confirmed: VecDeque<ConfirmedBlock>,
    hashes: FxHashMap<Blockhash, u64>,
    signatures: Cache<Signature>,
    spent: Cache<Nonce>,
}

impl Landability {
    pub(crate) fn new() -> Self {
        Self {
            pending: BTreeMap::new(),
            newest_slot: 0,
            confirmed: VecDeque::with_capacity(MAX_RECENT_BLOCKHASHES + 1),
            hashes: FxHashMap::with_capacity_and_hasher(
                2 * (MAX_RECENT_BLOCKHASHES + 1),
                FxBuildHasher,
            ),
            signatures: Cache::new(1 << 18),
            spent: Cache::new(1 << 16),
        }
    }

    pub(crate) fn latest(&self) -> Option<SlotBlockhash> {
        self.confirmed.back().map(|block| block.hash)
    }

    pub(crate) fn disconnect(&mut self) {
        self.pending.clear();
    }

    pub(crate) fn on_frame(&mut self, payload: &[u8]) -> Option<BatchHeader> {
        let Ok(batch) = wincode::deserialize::<Batch>(payload) else {
            // Header-only feeds still drive slot timing.
            return wincode::deserialize(payload).ok();
        };
        let header = batch.header;
        let slot = header.slot;
        self.newest_slot = self.newest_slot.max(slot);
        let floor = self.newest_slot.saturating_sub(PENDING_SLOTS);
        while self.pending.first_key_value().is_some_and(|(&s, _)| s < floor) {
            self.pending.pop_first();
        }
        if slot < floor {
            return Some(header);
        }
        // The feed emits contiguous batches in index order within each slot.
        // A gap or a change of parent invalidates the partial block.
        let pending = self
            .pending
            .entry(slot)
            .or_insert_with(|| Pending { parent: header.parent_slot, ..Pending::default() });
        if pending.parent != header.parent_slot ||
            pending.next_index != header.start_index ||
            pending.blockhash.is_some() ||
            header.start_index > header.end_index ||
            header.last_in_slot != batch.blockhash.is_some()
        {
            self.pending.remove(&slot);
            return Some(header);
        }
        pending.next_index = header.end_index.saturating_add(1);
        pending.signatures.extend_from_slice(batch.signatures);
        pending.nonces.extend_from_slice(batch.nonces);
        if let Some(hash) = batch.blockhash {
            pending.blockhash = Some(hash);
            if self.latest().is_some_and(|tip| tip.slot >= slot) {
                self.promote(slot);
            }
        }
        Some(header)
    }

    pub(crate) fn confirm(&mut self, block: ConfirmedBlock) {
        self.hashes.insert(block.hash.blockhash, block.last_valid_height);
        self.confirmed.push_back(block);
        if self.confirmed.len() > MAX_RECENT_BLOCKHASHES {
            let oldest = self.confirmed.pop_front().unwrap();
            self.hashes.remove(&oldest.hash.blockhash);
        }
        self.promote(block.hash.slot);
    }

    fn promote(&mut self, slot: u64) {
        let Some(hash) = self.pending.get(&slot).and_then(|p| p.blockhash) else { return };
        let Some(index) = self.confirmed.iter().rposition(|b| b.hash.slot == slot) else { return };
        let block = self.confirmed[index];
        if block.hash.blockhash != hash {
            return;
        }
        let pending = self.pending.remove(&slot).unwrap();
        for sig in pending.signatures {
            self.signatures.insert(sig);
        }
        // An advance instruction can use a recent blockhash and fail without
        // spending a nonce. Rule that out with a full window of prior hashes.
        let age = MAX_PROCESSING_AGE + 1;
        if index >= age &&
            block.last_valid_height - self.confirmed[index - age].last_valid_height == age as u64
        {
            for nonce in pending.nonces {
                if !self.hashes.contains_key(&nonce[1]) {
                    self.spent.insert(nonce);
                }
            }
        }
    }

    pub(crate) fn is_dead(&self, tx: WireSharableTx<'_>) -> bool {
        let Some(tip) = self.confirmed.back() else { return false };
        let Ok(view) = SanitizedTransactionView::try_new_sanitized(tx.tx_bytes) else {
            return false;
        };
        if self.signatures.keys.contains(view.signatures()[0].as_array()) {
            return true;
        }
        let hash = view.recent_blockhash().to_bytes();
        if let Some(account) = view.get_durable_nonce(false) {
            self.spent.keys.contains(&[account.to_bytes(), hash])
        } else {
            // Skipped slots do not advance last-valid heights.
            self.hashes
                .get(&hash)
                .is_some_and(|height| tip.last_valid_height - height > MAX_PROCESSING_AGE as u64)
        }
    }
}

#[cfg(test)]
mod tests {
    use solana_address::Address;
    use solana_keypair::Keypair;
    use solana_message::{Message, VersionedMessage};
    use solana_signer::Signer as _;
    use solana_transaction::versioned::VersionedTransaction;

    use super::*;

    fn signed_tx(blockhash: [u8; 32], nonce: Option<Address>) -> (Vec<u8>, [u8; 64]) {
        let payer = Keypair::new();
        let key = payer.pubkey();
        let mut msg = match nonce {
            Some(account) => Message::new_with_nonce(vec![], Some(&key), &account, &key),
            None => Message::new(&[], Some(&key)),
        };
        msg.recent_blockhash = blockhash.into();
        let tx = VersionedTransaction::try_new(VersionedMessage::Legacy(msg), &[&payer]).unwrap();
        let sig = *tx.signatures[0].as_array();
        (wincode::serialize(&tx).unwrap(), sig)
    }

    fn slot_hash(slot: u64) -> [u8; 32] {
        let mut h = [0u8; 32];
        h[..8].copy_from_slice(&slot.to_le_bytes());
        h[31] = 0xaa;
        h
    }

    fn block(slot: u64) -> ConfirmedBlock {
        ConfirmedBlock {
            hash: SlotBlockhash { slot, blockhash: slot_hash(slot) },
            last_valid_height: slot + MAX_PROCESSING_AGE as u64,
        }
    }

    fn frame(slot: u64, signatures: &[Signature], nonces: &[Nonce]) -> Vec<u8> {
        wincode::serialize(&(
            slot,
            slot - 1,
            0_u32,
            31_u32,
            true,
            Nanos::ZERO,
            signatures,
            Some(slot_hash(slot)),
            nonces,
            Nanos::ZERO,
        ))
        .unwrap()
    }

    #[test]
    fn requires_the_matching_confirmed_block_in_either_arrival_order() {
        let mut filter = Landability::new();
        let (tx_bytes, sig) = signed_tx(slot_hash(9), None);
        let tx = WireSharableTx { tx_bytes: &tx_bytes };
        let header = wincode::serialize(&(10_u64, 9_u64, 0_u32, 31_u32, true)).unwrap();
        assert!(filter.on_frame(&header).unwrap().last_in_slot);
        filter.on_frame(&frame(10, &[sig], &[]));
        assert!(!filter.is_dead(tx));
        let mut fork = block(10);
        fork.hash.blockhash = [42; 32];
        filter.confirm(fork);
        filter.confirm(block(11));
        assert!(!filter.is_dead(tx));
        let mut other = sig;
        other[63] ^= 1;
        filter.on_frame(&frame(11, &[other], &[]));
        assert!(!filter.is_dead(tx));
        filter.confirm(block(12));
        filter.on_frame(&frame(12, &[sig], &[]));
        assert!(filter.is_dead(tx));
        assert!(!filter.is_dead(WireSharableTx { tx_bytes: &tx_bytes[..65] }));
    }

    #[test]
    fn requires_contiguous_batches_from_one_connection() {
        let (tx_bytes, sig) = signed_tx(slot_hash(1), None);
        let tx = WireSharableTx { tx_bytes: &tx_bytes };
        let mut filter = Landability::new();
        for slot in 2_u64..=4 {
            let first =
                (slot, slot - 1, 0_u32, 31_u32, false, Nanos::ZERO, &[sig][..], None::<Blockhash>);
            filter.on_frame(&wincode::serialize(&first).unwrap());
            if slot == 2 {
                filter.disconnect();
            }
            let start = if slot == 3 { 33_u32 } else { 32_u32 };
            let last = (
                slot,
                slot - 1,
                start,
                63_u32,
                true,
                Nanos::ZERO,
                &[] as &[Signature],
                Some(slot_hash(slot)),
            );
            filter.on_frame(&wincode::serialize(&last).unwrap());
            filter.confirm(block(slot));
            assert_eq!(filter.is_dead(tx), slot == 4);
        }
    }

    #[test]
    fn matches_the_exact_spent_nonce_and_excludes_recent_hashes() {
        let mut filter = Landability::new();
        let account = Address::new_unique();
        let other = Address::new_unique();
        let stored = [42; 32];
        let dead = signed_tx(stored, Some(account)).0;
        let live = signed_tx(stored, Some(other)).0;
        let recent = signed_tx(slot_hash(2), Some(account)).0;
        for slot in 1..=151 {
            filter.confirm(block(slot));
        }
        let advances = [[account.to_bytes(), stored], [account.to_bytes(), slot_hash(2)]];
        filter.on_frame(&frame(152, &[], &advances));
        assert!(!filter.is_dead(WireSharableTx { tx_bytes: &dead }));
        filter.confirm(block(152));
        assert!(filter.is_dead(WireSharableTx { tx_bytes: &dead }));
        assert!(!filter.is_dead(WireSharableTx { tx_bytes: &live }));
        assert!(!filter.is_dead(WireSharableTx { tx_bytes: &recent }));
        filter.on_frame(&frame(154, &[], &[[other.to_bytes(), stored]]));
        filter.confirm(block(154));
        assert!(!filter.is_dead(WireSharableTx { tx_bytes: &live }));
    }

    #[test]
    fn only_expires_known_non_nonce_hashes_by_block_height() {
        let mut filter = Landability::new();
        let bytes = signed_tx(slot_hash(1), None).0;
        let tx = WireSharableTx { tx_bytes: &bytes };
        filter.confirm(block(1));
        let mut tip = block(151);
        tip.hash.slot = 200;
        filter.confirm(tip);
        assert!(!filter.is_dead(tx));
        filter.confirm(ConfirmedBlock { hash: block(201).hash, ..block(152) });
        assert!(filter.is_dead(tx));
        let nonce = signed_tx(slot_hash(1), Some(Address::new_unique())).0;
        assert!(!filter.is_dead(WireSharableTx { tx_bytes: &nonce }));
        let unknown = signed_tx(slot_hash(2), None).0;
        assert!(!filter.is_dead(WireSharableTx { tx_bytes: &unknown }));
    }
}
