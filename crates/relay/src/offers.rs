//! Builders' offers as the relay receives, keeps and forwards them.

use gbx_types::{
    builder::{
        messages::{BuilderId, MiniBlockReward, WireMiniblockV2},
        wire_view::{GraphView, OrdersView},
    },
    wire::{CuCost, GraphLink, NodeOrderRef, WireSharableBundle, WireSharableTx},
};
use tracing::warn;
use wincode::{
    ReadError, ReadResult, WriteResult,
    config::{Config, DefaultConfig},
    io::Writer,
    len::SeqLen,
};

/// Reads `mb`'s graph and orders in place, checking `is_success` against the
/// graph.
pub(crate) fn decode<'a>(mb: &WireMiniblockV2<'a>) -> ReadResult<ReceivedMiniBlock<'a>> {
    let graph = mb.graph.view()?;
    let orders = mb.orders.view()?;
    let is_success_valid = mb.is_success.is_empty() ||
        (mb.is_success.len() == graph.node_count() && mb.is_success.iter().all(|&s| s <= 1));
    if !is_success_valid {
        return Err(ReadError::InvalidValue("is_success doesn't match the graph's nodes"));
    }

    // bundles marked as reverting makes no sense
    let bundle_reverts = graph.nodes().zip(mb.is_success).any(|(node, &is_success)| {
        is_success == 0 && matches!(node.order_ref, NodeOrderRef::Bundle { .. })
    });
    if bundle_reverts {
        return Err(ReadError::InvalidValue("is_success has a bundle reverting"));
    }
    Ok(ReceivedMiniBlock {
        reward: MiniBlockReward {
            protocol_fees: mb.protocol_fees,
            jito_tips: mb.jito_tips,
            builder_payment: mb.builder_payment,
        },
        execution_cost: mb.execution_cost,
        graph,
        orders,
        is_success: mb.is_success,
        has_receiver_orders: false,
        link: None,
    })
}

/// A builder's mini block, its sections read in place from the frame.
pub(crate) struct ReceivedMiniBlock<'a> {
    pub(crate) reward: MiniBlockReward,
    pub(crate) execution_cost: Option<CuCost>,
    pub(crate) graph: GraphView<'a>,
    pub(crate) orders: OrdersView<'a>,
    /// Checked against the graph's nodes.
    pub(crate) is_success: &'a [u8],
    pub(crate) has_receiver_orders: bool,
    /// The builder's link, if it sent one that [`GraphLink::fits`] the graph.
    pub(crate) link: Option<&'a GraphLink>,
}

/// A mini block kept past its frame. Its orders are in the order store,
/// keyed by the graph's nodes; `graph` also keeps the orders its builder
/// sent, to forward as sent.
pub(crate) struct StoredMiniBlock {
    pub(crate) builder_id: BuilderId,
    pub(crate) reward: MiniBlockReward,
    pub(crate) execution_cost: Option<CuCost>,
    pub(crate) graph: StoredGraph,
    pub(crate) has_receiver_orders: bool,
    /// As in [`ReceivedMiniBlock`].
    pub(crate) link: Option<GraphLink>,
}

impl StoredMiniBlock {
    /// A builder's static fallback, not simulated: no reward, cost or
    /// outcomes.
    pub(crate) fn is_static(&self) -> bool {
        self.reward == MiniBlockReward::default() ||
            self.execution_cost.is_none() ||
            self.graph.is_success().is_empty()
    }
}

impl ReceivedMiniBlock<'_> {
    pub(crate) fn to_stored(&self, builder_id: BuilderId, buf: Vec<u8>) -> StoredMiniBlock {
        let simulated = self.reward != MiniBlockReward::default() && self.execution_cost.is_some();
        if simulated && self.is_success.is_empty() {
            warn!(
                uuid = ?self.graph.uuid,
                slot = self.graph.slot,
                "simulated mini-block has no is_success; taken as static"
            );
        }
        StoredMiniBlock {
            builder_id,
            reward: self.reward,
            execution_cost: self.execution_cost,
            graph: store_graph(self.graph, self.is_success, &self.orders, buf),
            has_receiver_orders: self.has_receiver_orders,
            link: self.link.cloned(),
        }
    }
}

/// Copies `graph` out of its frame into `bytes`, a recycled buffer,
/// with its nodes' `is_success` and the builder's `orders`.
pub(crate) fn store_graph(
    graph: GraphView<'_>,
    is_success: &[u8],
    orders: &OrdersView<'_>,
    mut bytes: Vec<u8>,
) -> StoredGraph {
    bytes.clear();
    bytes.reserve(graph.bytes().len() + is_success.len() + orders.bytes().len());
    bytes.extend_from_slice(graph.bytes());
    bytes.extend_from_slice(is_success);
    bytes.extend_from_slice(orders.bytes());
    let graph_len = graph.bytes().len();
    StoredGraph { bytes, graph_len, orders_start: graph_len + is_success.len() }
}

/// Writes `graph` as `RelayToConnector::MiniBlockGraph`, or
/// `MiniBlockGraphIncrement` with `link`. `from_receiver` holds the
/// transactions and bundles the relay received for this connector, which
/// it has never seen.
pub(crate) fn write_connector_message<'t, 'b>(
    graph: &GraphView<'_>,
    mut w: impl Writer,
    orders: &[u8],
    from_receiver: Option<(
        impl Iterator<Item = &'t [u8]> + Clone,
        impl Iterator<Item = WireSharableBundle<'b>> + Clone,
    )>,
    link: Option<&GraphLink>,
) -> WriteResult<()> {
    /// `RelayToConnector::MiniBlockGraph`'s and
    /// `MiniBlockGraphIncrement`'s tags.
    const GRAPH_TAG: u32 = 0;
    const INCREMENT_TAG: u32 = 7;
    let tag = if link.is_some() { INCREMENT_TAG } else { GRAPH_TAG };
    w.write(&tag.to_le_bytes())?;
    w.write(graph.bytes())?;
    if let Some(link) = link {
        wincode::serialize_into(&mut w, link)?;
    }
    let (txs, bundles) = from_receiver.unzip();
    let tx_count = txs.clone().map_or(0, Iterator::count);
    let bundle_count = bundles.clone().map_or(0, Iterator::count);
    if tx_count + bundle_count == 0 {
        return Ok(w.write(orders)?);
    }
    let orders = OrdersView::parse(orders).expect("parsed on receipt");
    write_len(&mut w, orders.txs().len() + tx_count)?;
    w.write(orders.encoded_txs())?;
    for tx_bytes in txs.into_iter().flatten() {
        wincode::serialize_into(&mut w, &WireSharableTx { tx_bytes })?;
    }
    write_len(&mut w, orders.bundles().len() + bundle_count)?;
    w.write(orders.encoded_bundles())?;
    for bundle in bundles.into_iter().flatten() {
        wincode::serialize_into(&mut w, &bundle)?;
    }
    Ok(())
}
/// A graph's encoding, kept past its frame, followed by its nodes'
/// `is_success` and the builder's encoded orders.
pub(crate) struct StoredGraph {
    bytes: Vec<u8>,
    graph_len: usize,
    orders_start: usize,
}

impl StoredGraph {
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes[..self.graph_len]
    }

    /// Per node, 1 success, 0 revert; empty if the builder sent none.
    pub(crate) fn is_success(&self) -> &[u8] {
        &self.bytes[self.graph_len..self.orders_start]
    }

    /// The encoded `BuilderOriginatedOrders` the builder sent: only the orders
    /// it originated, not every node's.
    pub(crate) fn orders(&self) -> &[u8] {
        &self.bytes[self.orders_start..]
    }

    /// Skips the node checks made on receipt.
    pub(crate) fn view(&self) -> GraphView<'_> {
        GraphView::parse_unchecked(self.bytes()).expect("parsed on receipt")
    }

    pub(crate) fn into_buffer(self) -> Vec<u8> {
        self.bytes
    }
}

pub(crate) fn write_len(w: impl Writer, len: usize) -> WriteResult<()> {
    <<DefaultConfig as Config>::LengthEncoding as SeqLen<DefaultConfig>>::write(w, len)
}

#[cfg(test)]
mod tests {
    use flux::utils::ArrayVec;
    use gbx_types::{
        BundleId, MiniBlockUuid, SigPrefix,
        builder::typed_bytes::EncodedAs,
        connector::RelayToConnector,
        wire::{BuilderOriginatedOrders, CsrNode, NodeOrderRef, PriorEdge, WireMiniBlockGraph},
    };

    use super::*;

    /// `is_success` is empty, or one 0 or 1 per node.
    #[test]
    fn decode_checks_is_success() {
        let node = |sig| CsrNode {
            order_ref: NodeOrderRef::Tx { sig: SigPrefix([sig; SigPrefix::LEN]) },
            depth: 0,
        };
        let graph = wincode::serialize(&WireMiniBlockGraph {
            slot: 1,
            index_in_slot: 0,
            uuid: MiniBlockUuid::new(),
            row_offsets: vec![0, 0, 0],
            col_indices: vec![],
            nodes: vec![node(1), node(2)],
        })
        .unwrap();
        let orders = wincode::serialize(&BuilderOriginatedOrders {
            txs: vec![WireSharableTx { tx_bytes: &[1] }, WireSharableTx { tx_bytes: &[2] }],
            bundles: vec![],
        })
        .unwrap();
        let decode = |is_success: &[u8]| {
            decode(&WireMiniblockV2 {
                protocol_fees: 10,
                jito_tips: 0,
                builder_payment: 0,
                execution_cost: None,
                graph: EncodedAs::new(&graph),
                orders: EncodedAs::new(&orders),
                is_success,
            })
            .map(|mb| (mb.orders.txs().len(), mb.graph.node_count()))
        };
        assert_eq!(decode(&[]).unwrap(), (2, 2));
        assert_eq!(decode(&[1, 0]).unwrap(), (2, 2));
        assert!(decode(&[1]).is_err());
        assert!(decode(&[1, 2]).is_err());
    }

    /// The views read gravity's encodings, from unaligned frames too, and the
    /// connector message, carrying the builder's orders as sent, decodes as
    /// gravity's.
    #[test]
    fn views_match_gravity_encoding() {
        let bundle_id = BundleId([7; 32]);
        let graph = WireMiniBlockGraph {
            slot: 5,
            index_in_slot: 2,
            uuid: MiniBlockUuid::new(),
            row_offsets: vec![0, 1, 1],
            col_indices: vec![1],
            nodes: vec![
                CsrNode {
                    order_ref: NodeOrderRef::Tx { sig: SigPrefix([1; SigPrefix::LEN]) },
                    depth: 2,
                },
                CsrNode { order_ref: NodeOrderRef::Bundle { id: bundle_id }, depth: 1 },
            ],
        };
        // A signature count, then the first signature: the tx's prefix is `[1;
        // 16]`.
        let (tx, bundle_tx_a, bundle_tx_b) = ([1; 17], [2; 18], [3; 17]);
        let mut bundle_txs = ArrayVec::new();
        bundle_txs.push(WireSharableTx { tx_bytes: &bundle_tx_a });
        bundle_txs.push(WireSharableTx { tx_bytes: &bundle_tx_b });
        let orders = BuilderOriginatedOrders {
            txs: vec![WireSharableTx { tx_bytes: &tx }],
            bundles: vec![WireSharableBundle { ext_uuid: bundle_id, txs: bundle_txs }],
        };
        let graph_bytes = wincode::serialize(&graph).unwrap();
        let orders_bytes = wincode::serialize(&orders).unwrap();

        // One byte in, so the `u32`s sit unaligned.
        let unaligned = [&[0][..], &graph_bytes].concat();
        let view = GraphView::parse(&unaligned[1..]).unwrap();
        assert_eq!((view.slot, view.index_in_slot, view.uuid), (5, 2, graph.uuid));
        let read =
            |words: &[[u8; 4]]| words.iter().map(|w| u32::from_le_bytes(*w)).collect::<Vec<_>>();
        assert_eq!(read(view.row_offsets), graph.row_offsets);
        assert_eq!(read(view.col_indices), graph.col_indices);
        let nodes = view.nodes().map(|node| (node.order_ref, node.depth)).collect::<Vec<_>>();
        let expected =
            graph.nodes.iter().map(|node| (node.order_ref, node.depth)).collect::<Vec<_>>();
        assert_eq!(nodes, expected);
        assert!(GraphView::parse(&[&graph_bytes[..], &[0]].concat()).is_err());

        let orders_view = OrdersView::parse(&orders_bytes).unwrap();
        let txs = orders_view.txs().map(|tx| tx.tx_bytes).collect::<Vec<_>>();
        assert_eq!(txs, [&tx[..]]);
        let bundles = orders_view
            .bundles()
            .map(|b| (b.ext_uuid, b.txs.iter().map(|tx| tx.tx_bytes).collect::<Vec<_>>()))
            .collect::<Vec<_>>();
        assert_eq!(bundles, [(bundle_id, vec![&bundle_tx_a[..], &bundle_tx_b[..]])]);
        assert!(OrdersView::parse(&orders_bytes[..orders_bytes.len() - 1]).is_err());

        // The bundle came from a connector, so the builder sends only the tx,
        // and only the tx is forwarded.
        let builder_orders = BuilderOriginatedOrders {
            txs: vec![WireSharableTx { tx_bytes: &tx }],
            bundles: Vec::new(),
        };
        let builder_orders_bytes = wincode::serialize(&builder_orders).unwrap();
        let builder_orders_view = OrdersView::parse(&builder_orders_bytes).unwrap();
        // A recycled buffer's old bytes are cleared.
        let stored = store_graph(view, &[1, 0], &builder_orders_view, vec![9; 64]);
        assert_eq!(
            (stored.bytes(), stored.is_success(), stored.orders()),
            (&graph_bytes[..], &[1, 0][..], &builder_orders_bytes[..])
        );
        let stored_nodes = stored.view().nodes().map(|node| (node.order_ref, node.depth));
        assert_eq!(stored_nodes.collect::<Vec<_>>(), expected);

        let mut frame = Vec::new();
        let none = Some((std::iter::empty(), std::iter::empty()));
        write_connector_message(&view, &mut frame, stored.orders(), none, None).unwrap();
        let Ok(RelayToConnector::MiniBlockGraph { graph: sent, orders: sent_orders }) =
            wincode::deserialize(&frame)
        else {
            panic!("not a mini-block graph");
        };
        assert_eq!(wincode::serialize(&sent).unwrap(), graph_bytes);
        assert_eq!(wincode::serialize(&sent_orders).unwrap(), builder_orders_bytes);

        let receiver_tx = [4; 17];
        let receiver_bundle = WireSharableBundle {
            ext_uuid: bundle_id,
            txs: std::iter::once(WireSharableTx { tx_bytes: &bundle_tx_a }).collect(),
        };
        let mut frame = Vec::new();
        let from_receiver =
            Some((std::iter::once(&receiver_tx[..]), std::iter::once(receiver_bundle)));
        write_connector_message(&view, &mut frame, stored.orders(), from_receiver.clone(), None)
            .unwrap();
        let Ok(RelayToConnector::MiniBlockGraph { orders: sent_orders, .. }) =
            wincode::deserialize(&frame)
        else {
            panic!("not a mini-block graph");
        };
        let expected = BuilderOriginatedOrders {
            txs: vec![WireSharableTx { tx_bytes: &tx }, WireSharableTx { tx_bytes: &receiver_tx }],
            bundles: vec![receiver_bundle],
        };
        assert_eq!(
            wincode::serialize(&sent_orders).unwrap(),
            wincode::serialize(&expected).unwrap()
        );

        // With a link it goes as an increment, the link after the graph.
        let link = GraphLink { base: 3, prior_edges: vec![PriorEdge { from: 1, to: 0 }] };
        let mut frame = Vec::new();
        write_connector_message(&view, &mut frame, stored.orders(), from_receiver, Some(&link))
            .unwrap();
        let Ok(RelayToConnector::MiniBlockGraphIncrement {
            graph: sent,
            link: sent_link,
            orders: sent_orders,
        }) = wincode::deserialize(&frame)
        else {
            panic!("not a mini-block graph increment");
        };
        assert_eq!(wincode::serialize(&sent).unwrap(), graph_bytes);
        assert_eq!((sent_link.base, sent_link.prior_edges), (link.base, link.prior_edges));
        assert_eq!(
            wincode::serialize(&sent_orders).unwrap(),
            wincode::serialize(&expected).unwrap()
        );
    }
}
