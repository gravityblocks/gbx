use flux::{spine::SpineProducers, timing::Nanos, utils::ArrayStr};
use gbx_types::{
    builder::messages::RelayToBuilder,
    wire::{WireSharableBundle, WireSharableTx},
};
use tracing::debug;

use crate::{block_engine::MempoolOrder, network::State, spine::RelaySpineProducers};

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Copy)]
pub(crate) enum Order<'a> {
    Tx {
        tx: WireSharableTx<'a>,
        src_addr: [u8; 16],
        source_uri: Option<ArrayStr<64>>,
        from_receiver: bool,
    },
    Bundle {
        bundle: WireSharableBundle<'a>,
        source_uri: ArrayStr<64>,
        from_receiver: bool,
    },
}

impl State {
    pub(crate) fn on_order(
        &mut self,
        idx: usize,
        order: &Order<'_>,
        received_at: Nanos,
        sent_at: Nanos,
        p: &RelaySpineProducers,
    ) {
        let dead = match order {
            Order::Tx { tx, .. } => self.landability.is_dead(*tx),
            Order::Bundle { bundle, .. } => {
                bundle.txs.iter().any(|&tx| self.landability.is_dead(tx))
            }
        };
        if dead {
            self.stats.orders_dropped_dead += 1;
            return;
        }
        let identity = self.connectors.infos[idx].expected_identity;
        let stored = match order {
            Order::Tx { tx, .. } => self.order_store.insert_tx(*tx),
            Order::Bundle { bundle, .. } => self.order_store.insert_bundle(bundle),
        };
        let entry = match stored {
            Ok(entry) => entry,
            Err(err) => {
                debug!(%identity, %err, "connector order not stored; dropping");
                return;
            }
        };
        if self.mempool_enabled && !entry.sent_to_mempool {
            entry.sent_to_mempool = true;
            // TODO: move stats to data gatherer
            self.stats.mempool_published += 1;
            let (src_addr, source_uri, bundle_id) = match order {
                Order::Tx { src_addr, source_uri, .. } => {
                    (*src_addr, source_uri.unwrap_or_default(), None)
                }
                Order::Bundle { bundle, source_uri, .. } => {
                    ([0; 16], *source_uri, Some(bundle.ext_uuid))
                }
            };
            p.produce(MempoolOrder {
                connector: idx,
                handle: entry.handle,
                received_at,
                sent_at,
                src_addr,
                source_uri,
                bundle_id: bundle_id.into(),
            });
        }
        if !self.sequencer.should_broadcast_flow_to_builders() || entry.sent_to_builders {
            return;
        }
        if let Order::Tx { from_receiver: true, .. } | Order::Bundle { from_receiver: true, .. } =
            *order
        {
            // A receiver sends a validator's transactions to the relay it is
            // active at, so few arrive here for one that just left. Builders
            // would reference the transaction in its offers at its new relay,
            // which never saw it and rejects it as an unknown order, so only
            // searchers get it.
            if !self.sequencer.is_connected(&identity) {
                // Only the TPU receiver's transactions have no source URI.
                if let Order::Tx { source_uri: None, .. } = *order {
                    self.stats.tpu_receiver_inactive += 1;
                } else {
                    self.stats.jito_receiver_inactive += 1;
                }
                return;
            }
            entry.received_for = Some(u16::try_from(idx).expect("connector index fits u16"));
        }
        entry.sent_to_builders = true;
        self.stats.orders_forwarded += 1;
        let message = match *order {
            Order::Tx { tx, src_addr, source_uri, from_receiver: _ } => {
                RelayToBuilder::TransactionV2 {
                    identity,
                    order: tx,
                    received_at,
                    sent_at,
                    src_addr,
                    source_uri,
                }
            }
            Order::Bundle { bundle, source_uri, from_receiver: _ } => {
                RelayToBuilder::BundleV2 { identity, bundle, source_uri, received_at, sent_at }
            }
        };
        self.builders.queue_flow(&message);
    }
}
