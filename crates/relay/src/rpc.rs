use std::{fmt, time::Duration};

use flux::utils::ArrayVec;
use gbx_common::{
    rpc::{RpcEndpoint, rpc_client},
    runtime::{background_runtime, init_background_runtime},
};
use solana_address::Address;
use solana_commitment_config::CommitmentConfig;
use solana_hash::Hash;
use solana_rpc_client::{
    api::config::{RpcBlockConfig, TransactionDetails},
    nonblocking::rpc_client::RpcClient,
};
use tokio::time::{MissedTickBehavior, interval, sleep};
use tracing::{info, warn};

use crate::slot_tracker::EpochLeaders;

const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
const BLOCKHASH_REFRESH_INTERVAL: Duration = Duration::from_millis(500);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

/// The blockhash of a confirmed bank, and its slot.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SlotBlockhash {
    pub(crate) slot: u64,
    pub(crate) blockhash: [u8; 32],
}

#[derive(Clone, Copy)]
pub(crate) struct ConfirmedBlock {
    pub(crate) hash: SlotBlockhash,
    pub(crate) last_valid_height: u64,
}

pub(crate) fn spawn_blockhashes(endpoint: RpcEndpoint) -> rtrb::Consumer<ConfirmedBlock> {
    init_background_runtime();
    let client = rpc_client(endpoint, CommitmentConfig::confirmed(), REQUEST_TIMEOUT);
    let (mut tx, rx) = rtrb::RingBuffer::new(16);
    background_runtime().spawn(async move {
        let mut refresh = interval(BLOCKHASH_REFRESH_INTERVAL);
        refresh.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut last_height = 0;
        while !tx.is_abandoned() {
            refresh.tick().await;
            let response = match client
                .get_latest_blockhash_with_commitment_and_context(CommitmentConfig::confirmed())
                .await
            {
                Ok(response) => response,
                Err(err) => {
                    warn!(err = %Causes(&err), "could not fetch RPC blockhash");
                    continue;
                }
            };
            let (hash, last_valid_height) = response.value;
            if last_valid_height <= last_height {
                continue;
            }
            let tip = ConfirmedBlock {
                hash: SlotBlockhash { slot: response.context.slot, blockhash: hash.to_bytes() },
                last_valid_height,
            };
            // Fetch headers for missed blocks. Bound catch-up after an
            // outage. The filter detects any remaining gap by height.
            let mut blocks = ArrayVec::<_, 8>::new();
            blocks.push(tip);
            let mut block = tip;
            while last_height != 0 && block.last_valid_height > last_height + 1 && !blocks.is_full()
            {
                match parent_block(&client, block).await {
                    Ok(parent) => {
                        blocks.push(parent);
                        block = parent;
                    }
                    Err(err) => {
                        warn!(err = %Causes(&*err), "could not fetch confirmed parent block");
                        break;
                    }
                }
            }
            for block in blocks.iter().rev() {
                if tx.push(*block).is_err() {
                    break;
                }
                last_height = block.last_valid_height;
            }
        }
    });
    rx
}

async fn parent_block(
    client: &RpcClient,
    block: ConfirmedBlock,
) -> Result<ConfirmedBlock, Box<dyn std::error::Error + Send + Sync>> {
    let header = client
        .get_block_with_config(block.hash.slot, RpcBlockConfig {
            transaction_details: Some(TransactionDetails::None),
            rewards: Some(false),
            commitment: Some(CommitmentConfig::confirmed()),
            ..RpcBlockConfig::default()
        })
        .await?;
    if header.blockhash.parse::<Hash>()?.to_bytes() != block.hash.blockhash {
        return Err("confirmed blockhash mismatch".into());
    }
    Ok(ConfirmedBlock {
        hash: SlotBlockhash {
            slot: header.parent_slot,
            blockhash: header.previous_blockhash.parse::<Hash>()?.to_bytes(),
        },
        last_valid_height: block.last_valid_height - 1,
    })
}

pub(crate) fn spawn_leaders(endpoint: RpcEndpoint) -> rtrb::Consumer<EpochLeaders> {
    init_background_runtime();
    let runtime = background_runtime();
    let client = rpc_client(endpoint, CommitmentConfig::finalized(), REQUEST_TIMEOUT);
    let (mut tx, rx) = rtrb::RingBuffer::new(8);
    runtime.spawn(async move {
        let mut epoch_schedule = None;
        let mut sent_epochs = [None; 2];
        while !tx.is_abandoned() {
            if epoch_schedule.is_none() {
                match client.get_epoch_schedule().await {
                    Ok(schedule) => epoch_schedule = Some(schedule),
                    Err(err) => warn!(err = %Causes(&err), "could not fetch RPC epoch boundaries"),
                }
            }
            if let Some(epoch_schedule) = &epoch_schedule {
                match client.get_epoch_info().await {
                    Ok(position) => {
                        for epoch in [position.epoch, position.epoch + 1] {
                            if sent_epochs.contains(&Some(epoch)) {
                                continue;
                            }
                            let first_slot = epoch_schedule.get_first_slot_in_epoch(epoch);
                            let fetched = match fetch_epoch(
                                &client,
                                first_slot,
                                epoch_schedule.get_slots_in_epoch(epoch),
                            ).await {
                                Ok(fetched) => fetched,
                                Err(err) => {
                                    warn!(epoch, err = %Causes(&*err), "could not fetch RPC leader schedule; retrying");
                                    break;
                                }
                            };
                            tx.push(EpochLeaders { first_slot, leaders: fetched })
                                .unwrap();
                            sent_epochs = [sent_epochs[1], Some(epoch)];
                            info!(epoch, first_slot, "loaded RPC leader schedule");
                        }
                    }
                    Err(err) => warn!(err = %Causes(&err), "could not fetch RPC epoch position"),
                }
            }
            sleep(REFRESH_INTERVAL).await;
        }
    });
    rx
}

async fn fetch_epoch(
    client: &RpcClient,
    first_slot: u64,
    slot_count: u64,
) -> Result<Vec<Address>, Box<dyn std::error::Error + Send + Sync>> {
    if slot_count == 0 || first_slot.checked_add(slot_count).is_none() {
        return Err("invalid epoch slot range".into());
    }
    let schedule = client
        .get_leader_schedule(Some(first_slot))
        .await?
        .ok_or("leader schedule not published yet")?;
    let mut leaders = vec![None; usize::try_from(slot_count)?];
    for (identity, offsets) in schedule {
        let leader = identity.parse::<Address>()?;
        for offset in offsets {
            let entry = leaders.get_mut(offset).ok_or("leader slot outside epoch")?;
            if entry.replace(leader).is_some() {
                return Err("duplicate leader slot".into());
            }
        }
    }
    leaders
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| "incomplete leader schedule".into())
}

/// An error and its causes, `: `-separated, so a log shows why a request
/// failed ("error sending request: operation timed out"). A cause with its
/// error's message, as `ClientError` repeats its kind's, is shown once.
struct Causes<'a>(&'a (dyn std::error::Error + 'static));

impl fmt::Display for Causes<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut last = self.0.to_string();
        formatter.write_str(&last)?;
        let mut source = self.0.source();
        while let Some(cause) = source {
            let message = cause.to_string();
            if message != last {
                write!(formatter, ": {message}")?;
            }
            last = message;
            source = cause.source();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Chained(&'static str, Option<Box<Self>>);

    impl fmt::Display for Chained {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str(self.0)
        }
    }

    impl std::error::Error for Chained {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            self.1.as_deref().map(|cause| cause as _)
        }
    }

    #[test]
    fn causes_follow_the_error_once_each() {
        let timed_out = Chained("operation timed out", None);
        let kind = Chained("error sending request", Some(Box::new(timed_out)));
        let error = Chained("error sending request", Some(Box::new(kind)));
        assert_eq!(Causes(&error).to_string(), "error sending request: operation timed out");
        assert_eq!(Causes(&Chained("RPC request failed", None)).to_string(), "RPC request failed");
    }
}
