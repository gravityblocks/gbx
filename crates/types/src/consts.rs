use flux::timing::Nanos;

pub const MAX_ALLOCATION_SZ: usize = 4096;
pub const MAX_TXS_PER_BUNDLE: usize = 10;
pub const MAX_TX_SZ: usize = solana_message::v1::MAX_TRANSACTION_SIZE;
const _: () = assert!(MAX_TX_SZ <= MAX_ALLOCATION_SZ);
const ALLOCATOR_SIZE_DIVISOR: u32 = 2 * 1024 * 1024;
// rts-alloc file size should fit u32
pub const MAX_ALLOCATOR_FILE_SIZE: usize =
    (u32::MAX - (u32::MAX % ALLOCATOR_SIZE_DIVISOR)) as usize;

pub const MAX_TXS_PER_MESSAGE: usize = 16;

pub const SLOT_DURATION: Nanos = Nanos::from_millis(200);
/// Alpenglow leaders finish their window this much early, all of it taken from
/// the first slot (Agave `TIME_TO_COMPLETE_BLOCK_BROADCAST` +
/// `BLOCK_PRODUCTION_BUFFER`).
pub const ALPENGLOW_FIRST_SLOT_BUFFER: Nanos = Nanos::from_millis(56);
/// A shortest round, half of one, and a round's margin fit a window's first
/// slot, the shortest. The slot's round 0 runs before the slot starts.
pub const MAX_ROUND_DURATION: Nanos =
    Nanos((SLOT_DURATION.0 - ALPENGLOW_FIRST_SLOT_BUFFER.0) * 2 / 3);

/// Jito keeps ~3% of tips plus a ~3% distribution fee before the leader's
/// commission applies, so the fees scale the weight rather than offset it.
const JITO_FEE_BPS: u16 = 600;

/// The weight the relay scores Jito tips at for a leader whose Jito tip
/// weight is `bps`: what the leader keeps after Jito's fees.
#[must_use]
pub const fn net_jito_weight(bps: u16) -> u16 {
    let bps = if bps < 10_000 { bps } else { 10_000 };
    (bps as u32 * (10_000 - JITO_FEE_BPS) as u32 / 10_000) as u16
}
