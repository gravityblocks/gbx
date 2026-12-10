mod dag;

pub(crate) use dag::{Dag, ValidatedGraph};
use flux::timing::Nanos;
use gbx_types::{
    MiniBlockUuid,
    wire::{BatchOrders, SlotNum},
};

pub(crate) const MAX_INFLIGHT_PER_WORKER: u8 = 1;

pub(crate) struct PendingBatch {
    pub(crate) orders: BatchOrders,
    pub(crate) worker: u8,
    pub(crate) node: u32,
    pub(crate) graph_id: (SlotNum, MiniBlockUuid),
    pub(crate) received_at: Nanos,
    pub(crate) forwarded_at: Nanos,
}
