//! Use complete slots whose blockhash matches confirmed RPC.

use std::{
    collections::{BTreeMap, VecDeque, hash_map::Entry},
    hash::Hash,
};

use agave_transaction_view::transaction_view::SanitizedTransactionView;
use flux::timing::Nanos;
use rustc_hash::{FxBuildHasher, FxHashMap};
use solana_clock::{MAX_PROCESSING_AGE, MAX_RECENT_BLOCKHASHES};
use solana_svm_transaction::svm_message::SVMStaticMessage;
use wincode::{SchemaRead, adapter::DefaultOnEmptyRead};

use crate::rpc::SlotBlockhash;

type Signature = [u8; 64];
// Nonce account followed by the stored hash.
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
    blockhash: Option<[u8; 32]>,
    #[wincode(with = "DefaultOnEmptyRead<&'a [Nonce]>")]
    nonces: &'a [Nonce],
}

#[derive(Default)]
struct Pending {
    parent: u64,
    next_index: u32,
    signatures: Vec<Signature>,
    nonces: Vec<Nonce>,
    blockhash: Option<[u8; 32]>,
}

struct History<K, const N: usize, V = ()> {
    entries: FxHashMap<K, V>,
    fifo: VecDeque<(K, V)>,
}

impl<K, const N: usize, V> Default for History<K, N, V> {
    fn default() -> Self {
        Self {
            entries: FxHashMap::with_capacity_and_hasher(2 * N, FxBuildHasher),
            fifo: VecDeque::with_capacity(N),
        }
    }
}

impl<K: Copy + Hash + Eq, const N: usize, V: Copy> History<K, N, V> {
    fn insert(&mut self, key: K, value: V) {
        if let Entry::Vacant(entry) = self.entries.entry(key) {
            entry.insert(value);
            if self.fifo.len() == N {
                let (oldest, _) = self.fifo.pop_front().unwrap();
                self.entries.remove(&oldest);
            }
            self.fifo.push_back((key, value));
        }
    }
}

#[derive(Default)]
pub(crate) struct Landability {
    pending: BTreeMap<u64, Pending>,
    confirmed: History<[u8; 32], MAX_RECENT_BLOCKHASHES, SlotBlockhash>,
    signatures: History<Signature, { 1 << 18 }>,
    spent: History<Nonce, { 1 << 16 }>,
}

impl Landability {
    pub(crate) fn latest(&self) -> Option<SlotBlockhash> {
        self.confirmed.fifo.back().map(|&(_, block)| block)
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
        pending.blockhash = batch.blockhash;
        if self.pending.len() > 64 {
            self.pending.pop_first();
        }
        if header.last_in_slot && self.latest().is_some_and(|b| b.slot >= slot) {
            self.promote(slot);
        }
        Some(header)
    }

    pub(crate) fn confirm(&mut self, block: SlotBlockhash) {
        self.confirmed.insert(block.blockhash, block);
        self.promote(block.slot);
    }

    fn promote(&mut self, slot: u64) {
        let Some(hash) = self.pending.get(&slot).and_then(|p| p.blockhash) else { return };
        let blocks = &self.confirmed.fifo;
        let Some(i) = blocks.iter().rposition(|&(h, b)| b.slot == slot && h == hash) else {
            return;
        };
        let pending = self.pending.remove(&slot).unwrap();
        for sig in pending.signatures {
            self.signatures.insert(sig, ());
        }
        // An advance can fail under a normal recent hash. Only infer a spent
        // nonce when we know every hash that was valid before this block.
        let age = MAX_PROCESSING_AGE + 1;
        if i < age ||
            blocks[i].1.last_valid_height - blocks[i - age].1.last_valid_height != age as u64
        {
            return;
        }
        for nonce in pending.nonces {
            if !self.confirmed.entries.contains_key(&nonce[1]) {
                self.spent.insert(nonce, ());
            }
        }
    }

    pub(crate) fn is_dead(&self, bytes: &[u8]) -> bool {
        let Some(tip) = self.latest() else { return false };
        let Ok(tx) = SanitizedTransactionView::try_new_sanitized(bytes) else { return false };
        if self.signatures.entries.contains_key(tx.signatures()[0].as_array()) {
            return true;
        }
        let hash = tx.recent_blockhash().to_bytes();
        if let Some(account) = tx.get_durable_nonce(false) {
            return self.spent.entries.contains_key(&[account.to_bytes(), hash]);
        }
        // Skipped slots do not advance last-valid heights.
        self.confirmed.entries.get(&hash).is_some_and(|block| {
            tip.last_valid_height - block.last_valid_height > MAX_PROCESSING_AGE as u64
        })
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

    fn tx(hash: [u8; 32], nonce: Option<Address>) -> Vec<u8> {
        let payer = Keypair::new();
        let key = payer.pubkey();
        let mut msg = match nonce {
            Some(account) => Message::new_with_nonce(vec![], Some(&key), &account, &key),
            None => Message::new(&[], Some(&key)),
        };
        msg.recent_blockhash = hash.into();
        let tx = VersionedTransaction::try_new(VersionedMessage::Legacy(msg), &[&payer]).unwrap();
        wincode::serialize(&tx).unwrap()
    }

    fn block(slot: u64) -> SlotBlockhash {
        SlotBlockhash {
            slot,
            blockhash: [slot as u8; 32],
            last_valid_height: slot + MAX_PROCESSING_AGE as u64,
        }
    }

    fn frame(slot: u64, signatures: &[Signature], nonces: &[Nonce]) -> Vec<u8> {
        let header = (slot, slot - 1, 0_u32, 31_u32, true);
        let hash = Some(block(slot).blockhash);
        wincode::serialize(&(header, Nanos::ZERO, signatures, hash, nonces, Nanos::ZERO)).unwrap()
    }

    #[test]
    fn requires_matching_confirmation_in_either_arrival_order() {
        let mut filter = Landability::default();
        let bytes = tx([1; 32], None);
        let sig = *SanitizedTransactionView::try_new_sanitized(&bytes).unwrap().signatures()[0]
            .as_array();
        let header = (2_u64, 1_u64, 0_u32, 31_u32, true);
        assert!(filter.on_frame(&wincode::serialize(&header).unwrap()).unwrap().last_in_slot);
        filter.on_frame(&frame(2, &[sig], &[]));
        assert!(!filter.is_dead(&bytes));
        filter.confirm(SlotBlockhash { blockhash: [42; 32], ..block(2) });
        filter.confirm(block(3));
        let mut other = sig;
        other[63] ^= 1;
        filter.on_frame(&frame(3, &[other], &[]));
        assert!(!filter.is_dead(&bytes));
        filter.confirm(block(4));
        filter.on_frame(&frame(4, &[sig], &[]));
        assert!(filter.is_dead(&bytes));
        assert!(!filter.is_dead(&bytes[..65]));
    }

    #[test]
    fn requires_contiguous_batches_from_one_connection() {
        let mut filter = Landability::default();
        let bytes = tx([1; 32], None);
        let sigs = SanitizedTransactionView::try_new_sanitized(&bytes).unwrap();
        for slot in 2_u64..=4 {
            let first = (slot, slot - 1, 0_u32, 31_u32, false);
            let data = (first, Nanos::ZERO, sigs.signatures(), None::<[u8; 32]>);
            filter.on_frame(&wincode::serialize(&data).unwrap());
            if slot == 2 {
                filter.disconnect();
            }
            let start = if slot == 3 { 33_u32 } else { 32_u32 };
            let last = (slot, slot - 1, start, 63_u32, true);
            let data = (last, Nanos::ZERO, 0_u64, Some(block(slot).blockhash));
            filter.on_frame(&wincode::serialize(&data).unwrap());
            filter.confirm(block(slot));
            assert_eq!(filter.is_dead(&bytes), slot == 4);
        }
    }

    #[test]
    fn spent_nonces_require_an_exact_pair_and_complete_history() {
        let mut filter = Landability::default();
        let a = Address::new_unique();
        let b = Address::new_unique();
        let stored = [255; 32];
        let advances = [[a.to_bytes(), stored], [a.to_bytes(), [2; 32]]];
        for slot in 1..=151 {
            filter.confirm(block(slot));
        }
        filter.on_frame(&frame(152, &[], &advances));
        assert!(!filter.is_dead(&tx(stored, Some(a))));
        filter.confirm(block(152));
        assert!(filter.is_dead(&tx(stored, Some(a))));
        assert!(!filter.is_dead(&tx(stored, Some(b))));
        assert!(!filter.is_dead(&tx([2; 32], Some(a))));
        filter.on_frame(&frame(154, &[], &[[b.to_bytes(), stored]]));
        filter.confirm(block(154));
        assert!(!filter.is_dead(&tx(stored, Some(b))));
    }

    #[test]
    fn only_expires_known_non_nonce_hashes_by_block_height() {
        let mut filter = Landability::default();
        let bytes = tx([1; 32], None);
        filter.confirm(block(1));
        filter.confirm(SlotBlockhash { slot: 200, ..block(151) });
        assert!(!filter.is_dead(&bytes));
        filter.confirm(SlotBlockhash { slot: 201, ..block(152) });
        assert!(filter.is_dead(&bytes));
        assert!(!filter.is_dead(&tx([1; 32], Some(Address::new_unique()))));
        assert!(!filter.is_dead(&tx([2; 32], None)));
    }
}
