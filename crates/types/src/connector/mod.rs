//! Wire messages between the connector and the relay. Never change existing
//! message layouts or tags; add a versioned message with a new tag instead.

mod block_engine;
mod bootstrap;

use std::{fmt, net::SocketAddr};

pub use block_engine::BlockEngineChallenge;
pub use bootstrap::{
    AuthProof, BOOTSTRAP_MAGIC, BootstrapDecodeError, BootstrapFrame, ClientHello, RejectReason,
    ServerHello, decode_bootstrap_frame, encode_bootstrap_frame, is_bootstrap_frame,
    sign_auth_proof, verify_auth_proof,
};
use flux::{
    timing::Nanos,
    type_hash::TypeHash as _,
    type_hash_derive::{TypeHash, type_hash_lock},
    utils::ArrayStr,
};
use solana_address::Address;
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::{
    SlotProgress,
    wire::{
        BatchExecutionResult, BuilderOriginatedOrders, GraphLink, NumThreads, SlotNum,
        WireMiniBlockGraph, WireSharableBundle, WireSharableTx,
    },
};

wincode::pod_wrapper! {
    unsafe struct PodPubkey(Address);
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, SchemaRead, SchemaWrite, TypeHash)]
pub enum ConnectorToRelay<'a> {
    #[wincode(tag = 0)]
    #[variant_hash_lock(hash = 4794541602876907051)]
    Handshake(Handshake),
    #[wincode(tag = 1)]
    #[variant_hash_lock(hash = 15553544706703837370)]
    Transaction {
        order: WireSharableTx<'a>,
        sent_at: Nanos,
        received_at: Nanos,
        // octets
        src_addr: [u8; 16],
        #[type_hash(literal = "Option<ArrayStr<64>>")]
        source_uri: Option<ArrayStr<64>>,
    },
    #[wincode(tag = 3)]
    #[variant_hash_lock(hash = 7496585282283553959)]
    ExecutionResult(BatchExecutionResult),
    #[wincode(tag = 4)]
    #[variant_hash_lock(hash = 6361072417372184195)]
    ReadyForTips(u64),
    #[wincode(tag = 5)]
    #[variant_hash_lock(hash = 3040596784727574630)]
    CrankBundle(WireSharableBundle<'a>),
    #[wincode(tag = 6)]
    #[variant_hash_lock(hash = 15346603244184813191)]
    Bundle {
        bundle: WireSharableBundle<'a>,
        #[type_hash(literal = "ArrayStr<64>")]
        source_uri: ArrayStr<64>,
        received_at: Nanos,
    },
    #[wincode(tag = 8)]
    #[variant_hash_lock(hash = 14212782123760833152)]
    Pong(u64),
    #[wincode(tag = 9)]
    #[variant_hash_lock(hash = 2475858445845975024)]
    Progress(SlotProgress),
    #[wincode(tag = 10)]
    #[variant_hash_lock(hash = 3429576002834434680)]
    HandshakeV2(HandshakeV2),
    #[wincode(tag = 11)]
    #[variant_hash_lock(hash = 5426591807247749692)]
    BundleV2 {
        bundle: WireSharableBundle<'a>,
        #[type_hash(literal = "ArrayStr<64>")]
        source_uri: ArrayStr<64>,
        received_at: Nanos,
        sent_at: Nanos,
    },
    #[wincode(tag = 12)]
    #[variant_hash_lock(hash = 12005915648471750429)]
    JoinSession,
    #[wincode(tag = 13)]
    #[variant_hash_lock(hash = 4119941791392075659)]
    Stats(WireStats<'a>),
    #[wincode(tag = 14)]
    #[variant_hash_lock(hash = 10687423079248257193)]
    BlockEngineChallengeSignature { challenge: BlockEngineChallenge, signature: [u8; 64] },
}

#[derive(Debug, Clone, Copy, SchemaRead, SchemaWrite, TypeHash)]
#[type_hash_lock(hash = 12127812632170828464)]
pub struct WireStat<'a> {
    #[type_hash(literal = "&str")]
    pub name: &'a str,
    pub value: u64,
}

#[derive(Debug, Default, Clone, SchemaRead, SchemaWrite, TypeHash)]
pub struct WireStats<'a>(#[type_hash(literal = "Vec<WireStat>")] pub Vec<WireStat<'a>>);

impl<'a> WireStats<'a> {
    pub fn new(stats: impl IntoIterator<Item = (&'a str, u64)>) -> Self {
        Self(stats.into_iter().map(|(name, value)| WireStat { name, value }).collect())
    }
}

impl fmt::Display for WireStats<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, stat) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(" ")?;
            }
            write!(f, "{}={}", stat.name, stat.value)?;
        }
        Ok(())
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(SchemaRead, SchemaWrite, TypeHash)]
pub enum RelayToConnector<'a> {
    #[wincode(tag = 0)]
    #[variant_hash_lock(hash = 8239226797523936668)]
    MiniBlockGraph { graph: WireMiniBlockGraph, orders: BuilderOriginatedOrders<'a> },
    #[wincode(tag = 1)]
    #[variant_hash_lock(hash = 12916170468364795704)]
    DeleteFailsafe,
    #[wincode(tag = 2)]
    #[variant_hash_lock(hash = 5902881443722056567)]
    PreviousTipReceiver {
        slot: SlotNum,
        #[wincode(with = "PodPubkey")]
        #[type_hash(literal = "Address")]
        tip_receiver: Address,
        #[wincode(with = "PodPubkey")]
        #[type_hash(literal = "Address")]
        block_builder: Address,
    },
    #[wincode(tag = 3)]
    #[variant_hash_lock(hash = 7239721341995911731)]
    ShredReceiverAddresses(#[type_hash(literal = "Vec<SocketAddr>")] Vec<SocketAddr>),
    #[wincode(tag = 4)]
    #[variant_hash_lock(hash = 11288686033654685328)]
    Ping(u64),
    #[wincode(tag = 5)]
    #[variant_hash_lock(hash = 15304356515203031581)]
    ShredRetransmitReceiverAddresses(#[type_hash(literal = "Vec<SocketAddr>")] Vec<SocketAddr>),
    /// The TPU address the validator should advertise while connected to this
    /// relay; `None` to advertise its own.
    #[wincode(tag = 6)]
    #[variant_hash_lock(hash = 1961711985074833240)]
    TpuAddress(#[type_hash(literal = "Option<SocketAddr>")] Option<SocketAddr>),
    /// A [`Self::MiniBlockGraph`] that extends the earlier graphs of its slot
    /// rather than waiting for them to finish: see [`GraphLink`].
    #[wincode(tag = 7)]
    #[variant_hash_lock(hash = 18164852304502031680)]
    MiniBlockGraphIncrement {
        graph: WireMiniBlockGraph,
        link: GraphLink,
        orders: BuilderOriginatedOrders<'a>,
    },
    #[wincode(tag = 8)]
    #[variant_hash_lock(hash = 12480644233696127214)]
    BlockEngineChallenge(BlockEngineChallenge),
    #[wincode(tag = 9)]
    #[variant_hash_lock(hash = 7277339456489310526)]
    BlockEngineSubscriptions(bool),
}

const _: u64 = ConnectorToRelay::<'static>::TYPE_HASH;
const _: u64 = RelayToConnector::<'static>::TYPE_HASH;

#[derive(Debug, Clone, SchemaRead, SchemaWrite, TypeHash)]
#[type_hash_lock(hash = 17404160882666623473)]
pub struct Handshake {
    /// Vote identity of the validator
    #[wincode(with = "PodPubkey")]
    #[type_hash(literal = "Address")]
    pub identity: Address,
    /// Connector version
    pub conn_version: String,
    /// Number of threads available for execution
    pub num_threads: NumThreads,
    pub filter_ofac: bool,
}

#[derive(Debug, Clone, SchemaRead, SchemaWrite, TypeHash)]
#[type_hash_lock(hash = 11449034829116556660)]
pub struct HandshakeV2 {
    /// Vote identity of the validator
    #[wincode(with = "PodPubkey")]
    #[type_hash(literal = "Address")]
    pub identity: Address,
    /// Connector version
    pub conn_version: String,
    /// Number of threads available for execution
    pub num_threads: NumThreads,
    pub filter_ofac: bool,
    pub blacklisted_accounts: Vec<[u8; 32]>,
    /// Count Jito tip value times this weight / `10_000`.
    /// Other transaction fee revenue is unaffected.
    /// Must be in `0..=10_000`. This neither discovers nor changes commission.
    pub jito_tip_weight_bps: u16,
}
