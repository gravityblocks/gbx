//! The leader's round control steps, sent in `RelayToBuilder::RoundControlV4`.

#[macro_use]
mod step_macro;

use flux::type_hash_derive::TypeHash;
pub use step_macro::WireRoundControlStep;
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::{
    builder::messages::{BuilderId, WireChosenMiniblockV2, WireMiniBlockBudget},
    wire::SlotNum,
};

round_control_steps! {
    /// The leader was sent this mini-block, encoded as sent to its connector.
    ApplyMiniBlock<'a> {
        mini_block: WireChosenMiniblockV2<'a>,
        kind: MiniBlockKind,
    },
    /// The round is over; `seals` ends its slot.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    CloseRound {
        slot: SlotNum,
        index_in_slot: u32,
        seals: bool,
    },
    /// The round `budget` names opens. Its `cost_budget` is what the round's
    /// offers may cost: the relay has taken off what it sent the leader for the
    /// round itself.
    OpenRound {
        budget: WireMiniBlockBudget,
        /// A tail round: only this builder may offer.
        #[type_hash(literal = "Option<ArrayStr<64>>")]
        tail_winner: Option<BuilderId>,
    },
    /// The leader's bank for `slot` is ready. Slots after `parent_slot` and
    /// before `slot` never ran, nor did anything applied to them.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    StartSlot {
        slot: SlotNum,
        /// The slot the bank is built on; `None` when the relay does not know it.
        parent_slot: Option<SlotNum>,
        /// The parent's last blockhash; `None` when the leader's progress carried none.
        parent_blockhash: Option<[u8; 32]>,
    },
}

// Builders on either side of a change to the orders' type still read this
// step only while its id holds; see `BuilderOriginatedOrdersAt5`.
const _: () =
    assert!(<ApplyMiniBlock as flux::type_hash::TypeHash>::TYPE_HASH == 10_646_996_897_134_195_703);

/// Whose mini-block the leader was sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, SchemaRead, SchemaWrite, TypeHash)]
#[repr(u8)]
pub enum MiniBlockKind {
    /// A builder's block, chosen for its round.
    Chosen,
    /// The relay's own block, run at the head of its round.
    Prefix,
}

#[cfg(test)]
mod tests {
    use solana_address::Address;

    use super::*;
    use crate::builder::messages::RelayToBuilder;

    #[test]
    fn a_step_this_build_cannot_read_is_skipped() {
        let close = |slot| {
            let mut bytes = Vec::new();
            let id = RoundControlStep::CloseRound { slot, index_in_slot: 0, seals: false }
                .encode_into(&mut bytes);
            (id, bytes)
        };
        let (id, before) = close(1);
        let (_, after) = close(5);
        let (_, unknown) = close(2);
        // A known id whose bytes are not that step: one byte more, one less.
        let (_, mut longer) = close(3);
        longer.push(0);
        let (_, mut shorter) = close(4);
        shorter.pop();
        let steps = [(id, &before), (99, &unknown), (id, &longer), (id, &shorter), (id, &after)];
        let bytes = wincode::serialize(&RelayToBuilder::RoundControlV4 {
            identity: Address::default(),
            steps: steps
                .map(|(id, step)| WireRoundControlStep { id, step: step.as_slice() })
                .into(),
        })
        .unwrap();

        let RelayToBuilder::RoundControlV4 { steps, .. } = wincode::deserialize(&bytes).unwrap()
        else {
            panic!("not a RoundControlV4");
        };
        let slots: Vec<_> = steps
            .iter()
            .map(|step| match step.decode() {
                Some(RoundControlStep::CloseRound { slot, .. }) => Some(slot),
                Some(_) => panic!("decoded another step"),
                None => None,
            })
            .collect();
        assert_eq!(slots, [Some(1), None, None, None, Some(5)]);
    }
}
