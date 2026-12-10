//! Encoded wire sections read in place.

use std::mem;

use wincode::{
    ReadError, ReadResult,
    config::{Config, DefaultConfig},
    len::SeqLen,
};

use crate::{
    MiniBlockUuid,
    wire::{CsrNode, SlotNum, WireSharableBundle, WireSharableTx},
};

/// An encoded `WireMiniBlockGraph`, read in place.
#[derive(Clone, Copy)]
pub struct GraphView<'a> {
    pub slot: SlotNum,
    pub index_in_slot: u32,
    pub uuid: MiniBlockUuid,
    /// Little-endian `u32`s, as bytes: the frame may leave them unaligned.
    pub row_offsets: &'a [[u8; 4]],
    pub col_indices: &'a [[u8; 4]],
    node_count: usize,
    /// The nodes' encoding, after their count.
    nodes: &'a [u8],
    /// The whole encoding.
    bytes: &'a [u8],
}

impl<'a> GraphView<'a> {
    /// Reads `bytes`, checking every node decodes and nothing trails.
    pub fn parse(bytes: &'a [u8]) -> ReadResult<Self> {
        Self::read(bytes, true)
    }

    /// Without `check_nodes`, takes the rest as the nodes, as they come last.
    fn read(bytes: &'a [u8], check_nodes: bool) -> ReadResult<Self> {
        let mut r = bytes;
        let slot = get(&mut r)?;
        let index_in_slot = get(&mut r)?;
        let uuid = get(&mut r)?;
        let row_offsets = get(&mut r)?;
        let col_indices = get(&mut r)?;
        let (node_count, nodes) = if check_nodes {
            read_seq::<CsrNode>(&mut r)?
        } else {
            (read_len(&mut r)?, mem::take(&mut r))
        };
        if !r.is_empty() {
            return Err(ReadError::TrailingBytes);
        }
        Ok(Self { slot, index_in_slot, uuid, row_offsets, col_indices, node_count, nodes, bytes })
    }

    pub const fn node_count(&self) -> usize {
        self.node_count
    }

    pub fn nodes(&self) -> impl ExactSizeIterator<Item = CsrNode> + Clone + use<'a> {
        seq(self.nodes, self.node_count)
    }

    /// The graph's whole encoding.
    pub const fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// Reads bytes [`Self::parse`] already accepted, skipping the node checks.
    pub fn parse_unchecked(bytes: &'a [u8]) -> ReadResult<Self> {
        Self::read(bytes, false)
    }
}

/// Encoded `BuilderOriginatedOrders`, read in place.
#[derive(Clone, Copy)]
pub struct OrdersView<'a> {
    tx_count: usize,
    txs: &'a [u8],
    bundle_count: usize,
    bundles: &'a [u8],
    /// The whole encoding.
    bytes: &'a [u8],
}

impl<'a> OrdersView<'a> {
    /// Reads `bytes`, checking every order decodes and nothing trails.
    pub fn parse(bytes: &'a [u8]) -> ReadResult<Self> {
        let mut r = bytes;
        let (tx_count, txs) = read_seq::<WireSharableTx>(&mut r)?;
        let (bundle_count, bundles) = read_seq::<WireSharableBundle>(&mut r)?;
        if !r.is_empty() {
            return Err(ReadError::TrailingBytes);
        }
        Ok(Self { tx_count, txs, bundle_count, bundles, bytes })
    }

    pub fn txs(&self) -> impl ExactSizeIterator<Item = WireSharableTx<'a>> + use<'a> {
        seq(self.txs, self.tx_count)
    }

    pub fn bundles(&self) -> impl ExactSizeIterator<Item = WireSharableBundle<'a>> + use<'a> {
        seq(self.bundles, self.bundle_count)
    }

    /// The whole encoding.
    pub const fn bytes(&self) -> &'a [u8] {
        self.bytes
    }

    /// The transactions' encoding, after their count.
    pub const fn encoded_txs(&self) -> &'a [u8] {
        self.txs
    }

    /// The bundles' encoding, after their count.
    pub const fn encoded_bundles(&self) -> &'a [u8] {
        self.bundles
    }
}

fn get<'a, T: wincode::SchemaRead<'a, DefaultConfig, Dst = T>>(r: &mut &'a [u8]) -> ReadResult<T> {
    T::get(r)
}

/// Reads a sequence's count, checking each of its elements decodes. The count
/// and the elements' encoding.
fn read_seq<'a, T: wincode::SchemaRead<'a, DefaultConfig, Dst = T>>(
    r: &mut &'a [u8],
) -> ReadResult<(usize, &'a [u8])> {
    let count = read_len(r)?;
    let start = *r;
    for _ in 0..count {
        get::<T>(r)?;
    }
    Ok((count, &start[..start.len() - r.len()]))
}

fn read_len(r: &mut &[u8]) -> ReadResult<usize> {
    <<DefaultConfig as Config>::LengthEncoding as SeqLen<DefaultConfig>>::read(r)
}

/// The `count` elements of a sequence `read_seq` checked.
fn seq<'a, T: wincode::SchemaRead<'a, DefaultConfig, Dst = T>>(
    mut bytes: &'a [u8],
    count: usize,
) -> impl ExactSizeIterator<Item = T> + Clone + use<'a, T> {
    (0..count).map(move |_| get(&mut bytes).expect("checked by read_seq"))
}
