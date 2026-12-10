pub const MAX_ALLOCATION_SZ: usize = 4096;
pub const MAX_TXS_PER_BUNDLE: usize = 10;
pub const MAX_TX_SZ: usize = solana_message::v1::MAX_TRANSACTION_SIZE;
const _: () = assert!(MAX_TX_SZ <= MAX_ALLOCATION_SZ);
const ALLOCATOR_SIZE_DIVISOR: u32 = 2 * 1024 * 1024;
// rts-alloc file size should fit u32
pub const MAX_ALLOCATOR_FILE_SIZE: usize =
    (u32::MAX - (u32::MAX % ALLOCATOR_SIZE_DIVISOR)) as usize;

pub const MAX_TXS_PER_MESSAGE: usize = 16;
