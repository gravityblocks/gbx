//! Wire types shared by the connector, the relay and builders: the mini-block
//! graph, its orders and execution results. Never change existing layouts;
//! add a versioned type instead.

mod order;

use agave_scheduler_bindings::execution_message_flags::{ALL_OR_NOTHING, DROP_ON_FAILURE};
use flux::{
    timing::Nanos,
    type_hash_derive::{TypeHash, type_hash_lock},
    utils::ArrayVec,
};
pub use order::{WireSharableBundle, WireSharableTx};
use serde::{Deserialize, Serialize};
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::{
    BundleId, MiniBlockUuid, NotIncludedReason, SigPrefix,
    consts::{MAX_TXS_PER_BUNDLE, MAX_TXS_PER_MESSAGE},
    execution_result::ExecutionResult,
};

wincode::pod_wrapper! {
    unsafe struct PodBundleId(BundleId);
}

pub type ThreadIdx = u8;
pub type NumThreads = u8;
pub type CuCost = u64;
pub type SlotNum = u64;

/// Mini-block dependency DAG in CSR form.
///
/// Node `i`'s successors are `col_indices[row_offsets[i]..row_offsets[i + 1]]`;
/// edge `i -> s` means `i` must complete before `s` is ready. The connector
/// derives in-degrees itself.
#[derive(Debug, Clone, SchemaRead, SchemaWrite, TypeHash)]
#[type_hash_lock(hash = 12249800253876661219)]
pub struct WireMiniBlockGraph {
    pub slot: SlotNum,
    pub index_in_slot: u32,
    pub uuid: MiniBlockUuid,
    pub row_offsets: Vec<u32>,
    pub col_indices: Vec<u32>,
    pub nodes: Vec<CsrNode>,
}

/// Whether CSR adjacency over `node_count` nodes is one a connector takes:
/// offsets run from 0 to the edge count without going back, and every edge
/// runs forward, to a later node. `value` reads an entry.
pub fn valid_csr<T: Copy>(
    node_count: usize,
    row_offsets: &[T],
    col_indices: &[T],
    value: impl Fn(T) -> u32,
) -> bool {
    let offset = |i: usize| value(row_offsets[i]) as usize;
    row_offsets.len() == node_count + 1 &&
        offset(0) == 0 &&
        offset(node_count) == col_indices.len() &&
        (0..node_count).all(|source| {
            let (start, end) = (offset(source), offset(source + 1));
            start <= end &&
                end <= col_indices.len() &&
                col_indices[start..end].iter().all(|&target| {
                    let target = value(target) as usize;
                    source < target && target < node_count
                })
        })
}

/// A link with more prior edges than this is rejected.
pub const MAX_PRIOR_EDGES: usize = 1 << 16;

/// Ties a graph to the earlier graphs of its slot.
///
/// The graphs a connector gets in a slot, in order, form a chain that numbers
/// their nodes consecutively: the graph's node `i` is chain node `base + i`.
/// A plain `RelayToConnector::MiniBlockGraph` has no link: it waits for
/// every earlier graph and restarts the chain, its nodes being `0..n`.
///
/// Edge `from -> to` means chain node `from` (`< base`, in an earlier graph)
/// must complete before this graph's node `to`. An edge from a node the
/// connector never got, or already completed, is satisfied.
#[derive(Debug, Clone, Default, SchemaRead, SchemaWrite, TypeHash)]
#[type_hash_lock(hash = 4525807381870850206)]
pub struct GraphLink {
    pub base: u32,
    pub prior_edges: Vec<PriorEdge>,
}

impl GraphLink {
    /// Whether a connector takes this link with a graph of `node_count`
    /// nodes: at most [`MAX_PRIOR_EDGES`] edges, each from a chain node before
    /// `base` to a node of the graph, and chain indices that fit a `u32`.
    pub fn fits(&self, node_count: usize) -> bool {
        u32::try_from(node_count).is_ok_and(|n| self.base.checked_add(n).is_some()) &&
            self.prior_edges.len() <= MAX_PRIOR_EDGES &&
            self.prior_edges
                .iter()
                .all(|edge| edge.from < self.base && (edge.to as usize) < node_count)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, SchemaRead, SchemaWrite, TypeHash)]
#[repr(C)]
pub struct PriorEdge {
    /// Chain index of the predecessor, `< base`.
    pub from: u32,
    /// The successor's index in this graph's `nodes`.
    pub to: u32,
}

#[derive(Debug, Clone, Copy, SchemaRead, SchemaWrite, TypeHash)]
#[repr(C)]
pub struct CsrNode {
    pub order_ref: NodeOrderRef,
    pub depth: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, SchemaRead, SchemaWrite, TypeHash, Hash)]
#[repr(C)]
pub enum NodeOrderRef {
    Tx {
        sig: SigPrefix,
    },
    Bundle {
        #[wincode(with = "PodBundleId")]
        #[type_hash(literal = "BundleId")]
        id: BundleId,
    },
}

/// Builder-originated bytes for a graph: loose txs plus every referenced bundle
/// (the connector resolves graph nodes only from these, so send them all).
#[derive(SchemaRead, SchemaWrite, TypeHash)]
#[type_hash_lock(hash = 10747889205355569549)]
pub struct BuilderOriginatedOrders<'a> {
    pub txs: Vec<WireSharableTx<'a>>,
    pub bundles: Vec<WireSharableBundle<'a>>,
}

#[derive(Debug, Copy, Clone, SchemaRead, SchemaWrite, Serialize, Deserialize, TypeHash)]
#[type_hash_lock(hash = 3424787256992275135)]
#[repr(C)]
pub struct BatchExecutionResult {
    pub slot: SlotNum,
    pub mini_block_uuid: MiniBlockUuid,
    /// Which orders these results pertain to (connector owns batch
    /// composition).
    pub orders: BatchOrders,
    pub results: ArrayVec<ExecutionResult, MAX_TXS_PER_MESSAGE>,
    // network received it
    pub batch_received_at: Nanos,
    // forwarded to agave
    pub forwarded_at: Nanos,
    // agave returned it
    pub res_received_at: Nanos,
    pub worker: ThreadIdx,
}

impl BatchExecutionResult {
    pub fn reject_orders(
        slot: SlotNum,
        mini_block_uuid: MiniBlockUuid,
        orders: BatchOrders,
        num_txs: usize,
        received_at: Nanos,
        failure: NotIncludedReason,
    ) -> Self {
        assert!(num_txs <= MAX_TXS_PER_MESSAGE, "num_txs too large");
        // Same shape as a real failed bundle: the failing tx's reason first,
        // the rest all-or-nothing failures.
        let results = (0..num_txs)
            .map(|i| {
                ExecutionResult::NotIncluded(if i == 0 {
                    failure
                } else {
                    NotIncludedReason::ALL_OR_NOTHING_BATCH_FAILURE
                })
            })
            .collect();
        Self {
            slot,
            mini_block_uuid,
            orders,
            results,
            batch_received_at: received_at,
            forwarded_at: Nanos::ZERO,
            res_received_at: Nanos::ZERO,
            worker: ThreadIdx::MAX,
        }
    }
}

/// Currently we assume these are always together, such that if any tx fails the
/// whole bundle reverts. Since we can't specify the index of which txs are
/// allowed to fail this is probably ok to assume
pub const BUNDLE_EXECUTION_FLAGS: u16 = ALL_OR_NOTHING | DROP_ON_FAILURE;

const _: () = assert!(MAX_TXS_PER_BUNDLE <= MAX_TXS_PER_MESSAGE);

#[allow(clippy::large_enum_variant)]
#[derive(
    Debug,
    Clone,
    Copy,
    SchemaRead,
    SchemaWrite,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    TypeHash,
)]
#[repr(C)]
pub enum BatchOrders {
    Transactions {
        txs: ArrayVec<SigPrefix, MAX_TXS_PER_MESSAGE>,
    },
    Bundle {
        #[wincode(with = "PodBundleId")]
        #[type_hash(literal = "BundleId")]
        id: BundleId,
    },
}

impl BatchOrders {
    pub fn execution_flags(&self) -> u16 {
        match self {
            Self::Transactions { .. } => 0,
            Self::Bundle { .. } => BUNDLE_EXECUTION_FLAGS,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn csr_edges_run_forward_within_bounds() {
        let valid = |offsets: &[u32], cols: &[u32]| valid_csr(2, offsets, cols, |v| v);
        assert!(valid(&[0, 1, 1], &[1]));
        assert!(valid(&[0, 0, 0], &[]));
        // Backward or self edges, targets past the graph, bad offsets.
        assert!(!valid(&[0, 0, 1], &[0]));
        assert!(!valid(&[0, 1, 1], &[0]));
        assert!(!valid(&[0, 1, 1], &[2]));
        assert!(!valid(&[0, 2, 1], &[1]));
        assert!(!valid(&[1, 1, 1], &[1]));
        assert!(!valid(&[0, 1], &[1]));
    }

    fn link(base: u32, edges: &[(u32, u32)]) -> GraphLink {
        GraphLink {
            base,
            prior_edges: edges.iter().map(|&(from, to)| PriorEdge { from, to }).collect(),
        }
    }

    #[test]
    fn a_link_fits_within_its_chain_and_graph() {
        assert!(link(0, &[]).fits(2));
        assert!(link(3, &[(0, 0), (2, 1)]).fits(2));
        // An edge from the graph itself or later, or to no node of it.
        assert!(!link(3, &[(3, 0)]).fits(2));
        assert!(!link(3, &[(2, 2)]).fits(2));
        assert!(!link(u32::MAX, &[]).fits(2));
        assert!(link(1, &vec![(0, 0); MAX_PRIOR_EDGES]).fits(1));
        assert!(!link(1, &vec![(0, 0); MAX_PRIOR_EDGES + 1]).fits(1));
    }
}
