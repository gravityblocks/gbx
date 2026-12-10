use flux::{
    timing::Nanos,
    type_hash_derive::{TypeHash, type_hash_lock},
};
use serde::{Deserialize, Serialize};
use wincode::{SchemaRead, SchemaWrite};

use crate::{NextLeaderRange, ffi_safety::FfiOption, wire::SlotNum};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, TypeHash, SchemaRead, SchemaWrite)]
#[type_hash_lock(hash = 14225699826065326468)]
#[repr(C)]
pub struct SlotMessageV2 {
    pub slot_num: SlotNum,
    pub slot_start: Nanos,
    pub slot_expected_length: Nanos,
    pub next_leadership: FfiOption<NextLeaderRange>,
    // set only when sequencing
    pub latest_blockhash: FfiOption<[u8; 32]>,
}
