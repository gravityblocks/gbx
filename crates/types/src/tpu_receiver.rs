//! Messages between the relay and its TPU receivers.

use std::net::SocketAddr;

use flux::{timing::Nanos, type_hash::TypeHash as _, type_hash_derive::TypeHash};
use solana_address::Address;
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::wire::WireSharableTx;

pub const MAX_TPU_RECEIVER_PORTS: u16 = 64;

#[derive(SchemaRead, SchemaWrite, TypeHash)]
pub enum TpuReceiverToRelay<'a> {
    #[wincode(tag = 0)]
    #[variant_hash_lock(hash = 15969407035793824173)]
    Transaction {
        tx: WireSharableTx<'a>,
        received_at: Nanos,
        sent_at: Nanos,
        // octets
        src_addr: [u8; 16],
        #[type_hash(literal = "Address")]
        identity: Address,
    },
    #[wincode(tag = 1)]
    #[variant_hash_lock(hash = 8141647079979996151)]
    TpuAddrs(#[type_hash(literal = "Vec<(Address, SocketAddr)>")] Vec<(Address, SocketAddr)>),
    /// An oracle update the receiver admitted. `seq` is as in
    /// `RelayToBuilder::OracleUpdate`, `received_at` as in `Transaction`.
    #[wincode(tag = 2)]
    #[variant_hash_lock(hash = 7066336993858139672)]
    OracleUpdate { tx: WireSharableTx<'a>, seq: u64, received_at: Nanos },
}

#[derive(SchemaRead, SchemaWrite, TypeHash)]
pub enum RelayToTpuReceiver<'a> {
    #[wincode(tag = 0)]
    #[variant_hash_lock(hash = 6337199285949295357)]
    /// The validators active at this relay, in full, on connect and on every
    /// change. The receiver sends a validator's transactions to the relay
    /// that listed it last.
    Validators(#[type_hash(literal = "&[Address]")] &'a [Address]),
}

const _: u64 = TpuReceiverToRelay::<'static>::TYPE_HASH;
const _: u64 = RelayToTpuReceiver::<'static>::TYPE_HASH;
