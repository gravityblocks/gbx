//! Messages between the relay and builders.

use flux::{timing::Nanos, type_hash::TypeHash as _, type_hash_derive::TypeHash, utils::ArrayStr};
use solana_address::Address;
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::{
    builder::{
        progress::SlotMessageV2, round_control::WireRoundControlStep, typed_bytes::EncodedAs,
    },
    wire::{
        BatchExecutionResult, BuilderOriginatedOrders, CuCost, GraphLink, NumThreads, SlotNum,
        WireMiniBlockGraph, WireSharableBundle, WireSharableTx,
    },
};

pub type BuilderId = ArrayStr<64>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, SchemaRead, SchemaWrite, TypeHash)]
pub struct WireMiniBlockBudget {
    pub slot: SlotNum,
    pub index_in_slot: u32,
    pub cost_budget: CuCost,
}

/// A builder's mini block as sent: its sections stay encoded, borrowed from
/// the frame.
#[derive(SchemaRead, SchemaWrite, TypeHash)]
pub struct WireMiniblockV2<'a> {
    // 50% base fees + priority fees
    pub protocol_fees: u64,
    pub jito_tips: u64,
    // separate payment the builder will settle separately
    pub builder_payment: u64,
    pub execution_cost: Option<CuCost>,
    /// The connector's encoding, so it can be forwarded as is.
    pub graph: EncodedAs<'a, WireMiniBlockGraph>,
    pub orders: EncodedAs<'a, BuilderOriginatedOrders<'static>>,
    /// One byte per node of `graph`'s `nodes`, in that order: 1 if the node's
    /// order succeeded in the builder's simulation, 0 if it reverted. Empty
    /// when the builder reports no outcomes. Not `&[bool]`: wincode can't
    /// borrow one, as it must check each byte; the encoding is the same.
    pub is_success: &'a [u8],
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, TypeHash)]
#[repr(C)]
pub struct MiniBlockReward {
    pub protocol_fees: u64,
    pub jito_tips: u64,
    pub builder_payment: u64,
}

impl MiniBlockReward {
    /// What the mini block is ranked by: Jito tips count at
    /// `jito_tip_weight_bps` / 10000.
    #[must_use]
    pub fn score(self, jito_tip_weight_bps: u16) -> u64 {
        let jito_tips = (u128::from(self.jito_tips) * u128::from(jito_tip_weight_bps.min(10_000)) /
            10_000) as u64;
        self.protocol_fees.saturating_add(jito_tips).saturating_add(self.builder_payment)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error, TypeHash)]
#[repr(u8)]
pub enum OfferError {
    #[error("builder not eligible for the connector")]
    NotEligible,
    #[error("unknown connector")]
    UnknownConnector,
    #[error("no round open")]
    NoRoundOpen,
    #[error("not the tail's winner")]
    NotTailWinner,
    #[error("slot mismatch")]
    SlotMismatch,
    #[error("index mismatch")]
    IndexMismatch,
    #[error("cost over budget")]
    OverBudget,
    #[error("invalid or empty graph")]
    InvalidGraph,
    #[error("orders not stored")]
    OrdersNotStored,
    #[error("graph references unknown orders")]
    UnknownOrders,
}

impl OfferError {
    /// The telemetry reason for this rejection.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotEligible => "builder_not_eligible",
            Self::UnknownConnector => "unknown_connector",
            Self::NoRoundOpen => "no_round_open",
            Self::NotTailWinner => "not_tail_winner",
            Self::SlotMismatch => "slot_mismatch",
            Self::IndexMismatch => "index_mismatch",
            Self::OverBudget => "cost_over_budget",
            Self::InvalidGraph => "invalid_or_empty_graph",
            Self::OrdersNotStored => "orders_not_stored",
            Self::UnknownOrders => "unknown_orders",
        }
    }
}

pub use chosen::WireChosenMiniblockV2;

mod chosen {
    use flux::type_hash_derive::TypeHash;
    use wincode_derive::{SchemaRead, SchemaWrite};

    // Written as before, so the type hash, and `ApplyMiniBlock`'s step id,
    // stay those of the unchanged encoding.
    use crate::builder::typed_bytes::{
        BuilderOriginatedOrdersAt5 as BuilderOriginatedOrders, EncodedAs,
    };
    use crate::wire::WireMiniBlockGraph;

    /// The mini block chosen last round, as sent to its connector.
    #[derive(SchemaRead, SchemaWrite, TypeHash)]
    pub struct WireChosenMiniblockV2<'a> {
        pub graph: EncodedAs<'a, WireMiniBlockGraph>,
        pub orders: EncodedAs<'a, BuilderOriginatedOrders<'static>>,
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(SchemaRead, SchemaWrite, TypeHash)]
pub enum RelayToBuilder<'a> {
    #[wincode(tag = 8)]
    #[variant_hash_lock(hash = 2217829532884370731)]
    ConnectorInfoV2 {
        #[type_hash(literal = "Address")]
        identity: Address,
        conn_version: String,
        num_threads: NumThreads,
        filter_ofac: bool,
        /// Accounts to exclude, alongside OFAC filtering when enabled.
        blacklisted_accounts: Vec<[u8; 32]>,
        /// Count Jito tips at this weight / 10000.
        jito_tip_weight_bps: u16,
    },
    #[wincode(tag = 9)]
    #[variant_hash_lock(hash = 4548520668339629427)]
    ProgressV2 {
        #[type_hash(literal = "Address")]
        identity: Address,
        message: SlotMessageV2,
    },
    #[wincode(tag = 12)]
    #[variant_hash_lock(hash = 13424515850070790292)]
    ExecutionResult {
        #[type_hash(literal = "Address")]
        identity: Address,
        res: BatchExecutionResult,
    },
    #[wincode(tag = 14)]
    #[variant_hash_lock(hash = 12085234704464254873)]
    RoundControlV4 {
        #[type_hash(literal = "Address")]
        identity: Address,
        /// The leader's steps since the last round control, in its order. A
        /// new step does not move this variant's hash: it travels as a
        /// `WireRoundControlStep`.
        steps: Vec<WireRoundControlStep<'a>>,
    },
    /// An enrolled oracle's update, forwarded from the TPU receiver.
    ///
    /// `seq`: the update's sequence number; higher is newer.
    ///
    /// The receiver checks the signer, program calls and fee, not account
    /// owners: the builder must check that the update writes only accounts its
    /// program owns, fee payer aside, and reads only those and sysvars.
    #[wincode(tag = 15)]
    #[variant_hash_lock(hash = 15138610832266325858)]
    OracleUpdate { seq: u64, order: WireSharableTx<'a> },
    #[wincode(tag = 16)]
    #[variant_hash_lock(hash = 9498248299249454609)]
    TransactionV2 {
        #[type_hash(literal = "Address")]
        identity: Address,
        order: WireSharableTx<'a>,
        // received in connector
        received_at: Nanos,
        // sent from connector to relay
        sent_at: Nanos,
        // octets
        src_addr: [u8; 16],
        #[type_hash(literal = "Option<ArrayStr<64>>")]
        source_uri: Option<ArrayStr<64>>,
    },
    #[wincode(tag = 17)]
    #[variant_hash_lock(hash = 1452010622925897441)]
    BundleV2 {
        #[type_hash(literal = "Address")]
        identity: Address,
        bundle: WireSharableBundle<'a>,
        #[type_hash(literal = "ArrayStr<64>")]
        source_uri: ArrayStr<64>,
        // received in connector
        received_at: Nanos,
        // sent from connector to relay
        sent_at: Nanos,
    },
}

impl RelayToBuilder<'_> {
    pub fn connector_identity(&self) -> Option<Address> {
        match self {
            Self::ConnectorInfoV2 { identity, .. } |
            Self::ProgressV2 { identity, .. } |
            Self::TransactionV2 { identity, .. } |
            Self::BundleV2 { identity, .. } |
            Self::ExecutionResult { identity, .. } |
            Self::RoundControlV4 { identity, .. } => Some(*identity),
            Self::OracleUpdate { .. } => None,
        }
    }
}

#[derive(SchemaRead, SchemaWrite, TypeHash)]
pub enum BuilderToRelay<'a> {
    #[wincode(tag = 2)]
    #[variant_hash_lock(hash = 10777759595398272486)]
    PreviousTipReceiver {
        #[type_hash(literal = "Address")]
        identity: Address,
        slot: SlotNum,
        #[type_hash(literal = "Address")]
        tip_receiver: Address,
        #[type_hash(literal = "Address")]
        block_builder: Address,
    },
    #[wincode(tag = 3)]
    #[variant_hash_lock(hash = 16385423924024107253)]
    HandshakeV2 {
        #[type_hash(literal = "ArrayStr<64>")]
        builder_id: BuilderId,
    },
    #[wincode(tag = 4)]
    #[variant_hash_lock(hash = 12703533580624668727)]
    MiniBlockV2 {
        #[type_hash(literal = "Address")]
        identity: Address,
        miniblock: WireMiniblockV2<'a>,
    },
    /// A [`Self::MiniBlockV2`] with an optional `GraphLink`: edges from nodes
    /// sent earlier to this graph's nodes. `base` and each `from` number nodes
    /// from the first of the builder's chosen block the tail follows, then its
    /// tail increments. A tail increment keeps its link only if that block
    /// started the connector's chain and `base` is the count sent since.
    #[wincode(tag = 5)]
    #[variant_hash_lock(hash = 5763117174520688515)]
    MiniBlockV3 {
        #[type_hash(literal = "Address")]
        identity: Address,
        miniblock: WireMiniblockV2<'a>,
        link: Option<GraphLink>,
    },
}

const _: u64 = RelayToBuilder::<'static>::TYPE_HASH;
const _: u64 = BuilderToRelay::<'static>::TYPE_HASH;
