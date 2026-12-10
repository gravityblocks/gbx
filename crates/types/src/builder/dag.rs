//! Dependency graphs of mini blocks: [`DagBuilder`] plans a graph's edges,
//! [`TailChain`] the links of tail increments to the chain before them, and
//! [`valid_chosen_order_graph`] checks a graph a builder sent.
#![deny(missing_docs, clippy::missing_docs_in_private_items)]

use rustc_hash::{FxBuildHasher, FxHashMap};
use solana_address::Address;

use crate::{
    builder::wire_view::GraphView,
    wire::{GraphLink, MAX_PRIOR_EDGES, PriorEdge, valid_csr},
};

/// The accounts an order locks.
pub trait OrderLocks {
    /// Calls `f` with each account the order writes.
    fn for_each_write_lock(&self, f: impl FnMut(&Address));
    /// Calls `f` with each account the order only reads.
    fn for_each_read_lock(&self, f: impl FnMut(&Address));
}

/// The last writer of each account, and the nodes that read it since.
#[derive(Default)]
struct AccountLocks {
    /// The last node that wrote each account.
    last_writer: FxHashMap<Address, u32>,
    /// The nodes that read each account since its last writer.
    readers: FxHashMap<Address, Vec<u32>>,
}

impl AccountLocks {
    /// Empty, with room for `capacity` accounts.
    fn with_capacity(capacity: usize) -> Self {
        Self {
            last_writer: FxHashMap::with_capacity_and_hasher(capacity, FxBuildHasher),
            readers: FxHashMap::with_capacity_and_hasher(capacity, FxBuildHasher),
        }
    }

    /// Forgets every node, keeping the capacity.
    fn clear(&mut self) {
        self.last_writer.clear();
        self.readers.clear();
    }

    /// Sets `predecessors` to the recorded nodes `order` must follow, in
    /// ascending order: the last writer of each account it locks, and the
    /// readers since of each account it writes.
    fn predecessors<T: OrderLocks>(&self, order: &T, predecessors: &mut Vec<u32>) {
        predecessors.clear();
        order.for_each_write_lock(|addr| {
            predecessors.extend(self.last_writer.get(addr));
            predecessors.extend(self.readers.get(addr).into_iter().flatten());
        });
        order.for_each_read_lock(|addr| {
            predecessors.extend(self.last_writer.get(addr));
        });
        predecessors.sort_unstable();
        predecessors.dedup();
    }

    /// Records `order` as `node`, after every node recorded so far.
    fn record<T: OrderLocks>(&mut self, order: &T, node: u32) {
        order.for_each_write_lock(|addr| {
            self.last_writer.insert(*addr, node);
            self.readers.remove(addr);
        });
        order.for_each_read_lock(|addr| {
            self.readers.entry(*addr).or_default().push(node);
        });
    }
}

/// The successor capacity of a new [`Node`].
const DEFAULT_SUCCESSORS_CAPACITY: usize = 128;

/// A node of [`DagBuilder`]'s graph.
struct Node {
    /// The later nodes that must follow this one, ascending.
    successors: Vec<u32>,
    /// The number of nodes on the longest path from this one to the end of
    /// the graph, this one included.
    depth: u32,
}

impl Node {
    /// No successors, with room for `capacity`.
    fn with_capacity(capacity: usize) -> Self {
        Self { successors: Vec::with_capacity(capacity), depth: 0 }
    }
}

impl Default for Node {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_SUCCESSORS_CAPACITY)
    }
}

/// Plans mini-block dependency DAGs from resolved order locks. Reuses its
/// scratch buffers across [`plan`](Self::plan) calls instead of allocating on
/// every mini-block.
#[derive(Default)]
pub struct DagBuilder {
    /// One node per order; past [`order_count`](Self::order_count), spare.
    nodes: Vec<Node>,
    /// The orders of the last [`plan`](Self::plan).
    order_count: usize,
    /// The locks of the orders planned so far.
    locks: AccountLocks,
    /// Scratch: the predecessors of one order.
    predecessors: Vec<u32>,
}

impl DagBuilder {
    /// Empty, with no capacity.
    pub fn new() -> Self {
        Self::default()
    }

    /// Empty, with room for `node_capacity` orders.
    #[must_use]
    pub fn with_capacity(node_capacity: usize) -> Self {
        Self {
            nodes: (0..node_capacity)
                .map(|_| Node::with_capacity(DEFAULT_SUCCESSORS_CAPACITY))
                .collect(),
            order_count: 0,
            locks: AccountLocks::with_capacity(node_capacity),
            predecessors: Vec::new(),
        }
    }

    /// Forgets the last plan, keeping the capacity.
    pub fn clear(&mut self) {
        for node in self.nodes.iter_mut().take(self.order_count) {
            node.successors.clear();
            node.depth = 0;
        }
        self.locks.clear();
        self.order_count = 0;
    }

    /// Plans the graph of `orders` and each node's depth. An order gets an
    /// edge from the last earlier writer of each account it locks and, for a
    /// write, from the readers since; any two conflicting orders are then
    /// joined by a path. `orders` must already be in the mini-block's
    /// intended execution order.
    pub fn plan<T: OrderLocks>(&mut self, orders: &[T]) {
        self.clear();
        while self.nodes.len() < orders.len() {
            self.nodes.push(Node::default());
        }
        self.order_count = orders.len();

        for (idx, order) in orders.iter().enumerate() {
            self.locks.predecessors(order, &mut self.predecessors);
            for &p in &self.predecessors {
                self.nodes[p as usize].successors.push(idx as u32);
            }
            self.locks.record(order, idx as u32);
        }

        for idx in (0..self.order_count).rev() {
            self.nodes[idx].depth = self.nodes[idx]
                .successors
                .iter()
                .map(|&s| self.nodes[s as usize].depth)
                .max()
                .unwrap_or(0) +
                1;
        }
    }

    /// The number of orders of the last plan.
    pub fn order_count(&self) -> usize {
        self.order_count
    }

    /// The orders that must follow order `idx`, ascending.
    pub fn successors(&self, idx: usize) -> &[u32] {
        &self.nodes[idx].successors
    }

    /// The number of orders on the longest path from order `idx` to the end
    /// of the graph, `idx` included.
    pub fn depth(&self, idx: usize) -> u32 {
        self.nodes[idx].depth
    }

    /// The graph's edges as `(row_offsets, col_indices)`: the successors of
    /// order `i` are `col_indices[row_offsets[i]..row_offsets[i + 1]]`.
    #[must_use]
    pub fn to_csr(&self) -> (Vec<u32>, Vec<u32>) {
        let mut row_offsets = Vec::with_capacity(self.order_count + 1);
        let mut col_indices = Vec::new();
        row_offsets.push(0);
        for node in self.nodes.iter().take(self.order_count) {
            col_indices.extend_from_slice(&node.successors);
            row_offsets.push(col_indices.len() as u32);
        }
        (row_offsets, col_indices)
    }
}

/// Plans the links of a tail's increments to its chosen block.
///
/// The chain is the chosen block's nodes, then each increment's. An
/// increment's `GraphLink` holds edges from the chain to its nodes, by the
/// rule of [`DagBuilder::plan`]. Reuses its buffers across
/// [`start`](Self::start) calls.
#[derive(Default)]
pub struct TailChain {
    /// Chain nodes so far: the next increment's `base`.
    len: u32,
    /// The locks of the chain's nodes.
    locks: AccountLocks,
    /// Scratch: the predecessors of one order.
    predecessors: Vec<u32>,
    /// False before [`start`](Self::start), and once the chain no longer
    /// matches the relay's.
    linked: bool,
}

impl TailChain {
    /// Empty and unlinked, until [`start`](Self::start).
    pub fn new() -> Self {
        Self::default()
    }

    /// Starts the chain at a chosen block, `chosen` in the order of its
    /// graph's nodes.
    pub fn start<T: OrderLocks>(&mut self, chosen: &[T]) {
        self.len = 0;
        self.locks.clear();
        for order in chosen {
            self.locks.record(order, self.len);
            self.len += 1;
        }
        self.linked = true;
    }

    /// The link of the next increment, `increment` in the order of its graph's
    /// nodes, and adds them to the chain. Holds only edges from the chain
    /// before the increment; the increment's graph orders its own nodes.
    /// `None` once the chain is unlinked, or over [`MAX_PRIOR_EDGES`]; the
    /// rest of the tail is then plain.
    pub fn link<T: OrderLocks>(&mut self, increment: &[T]) -> Option<GraphLink> {
        if !self.linked {
            return None;
        }
        let base = self.len;
        let mut prior_edges = Vec::new();
        for (to, order) in increment.iter().enumerate() {
            self.locks.predecessors(order, &mut self.predecessors);
            let prior = self.predecessors.iter().take_while(|&&from| from < base);
            prior_edges.extend(prior.map(|&from| PriorEdge { from, to: to as u32 }));
            if MAX_PRIOR_EDGES < prior_edges.len() {
                self.linked = false;
                return None;
            }
            self.locks.record(order, self.len);
            self.len += 1;
        }
        Some(GraphLink { base, prior_edges })
    }

    /// Call when an increment was not sent, or the tail was rebuilt instead
    /// of added to.
    pub fn unlink(&mut self) {
        self.linked = false;
    }
}

/// Whether `graph` is one a connector takes. See [`valid_csr`].
#[must_use]
pub fn valid_chosen_order_graph(graph: &GraphView<'_>) -> bool {
    valid_csr(graph.node_count(), graph.row_offsets, graph.col_indices, u32::from_le_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        MiniBlockUuid, SigPrefix,
        wire::{CsrNode, NodeOrderRef, WireMiniBlockGraph},
    };

    struct TestOrder {
        sig: u8,
        writes: Vec<Address>,
        reads: Vec<Address>,
    }

    impl OrderLocks for TestOrder {
        fn for_each_write_lock(&self, mut f: impl FnMut(&Address)) {
            self.writes.iter().for_each(&mut f);
        }

        fn for_each_read_lock(&self, mut f: impl FnMut(&Address)) {
            self.reads.iter().for_each(&mut f);
        }
    }

    #[test]
    fn orders_to_wire_miniblock() {
        let a = Address::new_from_array([1; 32]);
        let b = Address::new_from_array([2; 32]);
        let c = Address::new_from_array([3; 32]);
        let orders = [
            TestOrder { sig: 1, writes: vec![a], reads: vec![b] },
            TestOrder { sig: 2, writes: vec![], reads: vec![a] },
            TestOrder { sig: 3, writes: vec![a, b], reads: vec![] },
            TestOrder { sig: 4, writes: vec![c], reads: vec![] },
        ];

        let mut builder = DagBuilder::new();
        builder.plan(&orders);
        let (row_offsets, col_indices) = builder.to_csr();
        let nodes = orders
            .iter()
            .enumerate()
            .map(|(idx, order)| CsrNode {
                order_ref: NodeOrderRef::Tx { sig: SigPrefix([order.sig; SigPrefix::LEN]) },
                depth: builder.depth(idx),
            })
            .collect();
        let graph = WireMiniBlockGraph {
            slot: 1,
            index_in_slot: 0,
            uuid: MiniBlockUuid::new(),
            row_offsets,
            col_indices,
            nodes,
        };
        let graph = wincode::serialize(&graph).unwrap();
        assert!(valid_chosen_order_graph(&GraphView::parse(&graph).unwrap()));
    }

    /// A tail of three increments after a chosen block of four orders.
    #[test]
    fn tail_increments_link_to_the_chain() {
        let acc = |i: u8| Address::new_from_array([i; 32]);
        let order = |writes: &[u8], reads: &[u8]| TestOrder {
            sig: 0,
            writes: writes.iter().map(|&i| acc(i)).collect(),
            reads: reads.iter().map(|&i| acc(i)).collect(),
        };
        let link = |base: u32, edges: &[(u32, u32)]| {
            Some((base, edges.iter().map(|&(from, to)| PriorEdge { from, to }).collect()))
        };
        // Each link must also be one the relay sends on.
        let parts = |link: Option<GraphLink>, nodes: usize| {
            link.map(|l| {
                assert!(l.fits(nodes));
                (l.base, l.prior_edges)
            })
        };

        let mut chain = TailChain::new();
        // A, B, C, D.
        chain.start(&[order(&[1], &[]), order(&[2], &[]), order(&[3], &[]), order(&[4], &[])]);
        // E writes what B writes; F conflicts with nothing.
        let increment = [order(&[2], &[]), order(&[5], &[])];
        assert_eq!(parts(chain.link(&increment), increment.len()), link(4, &[(1, 0)]));
        // G reads what D and E write; H writes what F writes; I conflicts
        // with nothing.
        let increment = [order(&[], &[4, 2]), order(&[5], &[]), order(&[6], &[])];
        assert_eq!(
            parts(chain.link(&increment), increment.len()),
            link(6, &[(3, 0), (4, 0), (5, 1)])
        );
        // J writes what D wrote and G read; K writes it after J, so waits for
        // D and G through J.
        let increment = [order(&[4], &[]), order(&[4], &[])];
        assert_eq!(parts(chain.link(&increment), increment.len()), link(9, &[(3, 0), (6, 0)]));

        chain.unlink();
        assert!(chain.link(&[order(&[1], &[])]).is_none());
    }
}
