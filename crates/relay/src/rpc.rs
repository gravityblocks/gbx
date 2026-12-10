use std::{fmt, time::Duration};

use gbx_common::{
    rpc::{RpcEndpoint, rpc_client},
    runtime::{background_runtime, init_background_runtime},
};
use solana_address::Address;
use solana_commitment_config::CommitmentConfig;
use solana_rpc_client::nonblocking::rpc_client::RpcClient;
use tokio::time::{Instant, sleep_until};
use tracing::{info, warn};

use crate::slot_tracker::EpochLeaders;

const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
/// A blockhash stays valid for 150 slots, 30 s at 200 ms, so with fetches
/// every 5 s, held up by at most a few timed-out schedule requests, several
/// failed fetches in a row still leave one to sign with.
const BLOCKHASH_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
/// Per request attempt, from connecting to the end of the body. Every call
/// fits well inside it (the whole leader schedule, ~3 MB, takes ~0.25 s with
/// parsing), and it bounds how long the schedule refresh holds up the blockhash
/// refresh, which runs in the same loop.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) enum RpcUpdate {
    Leaders(EpochLeaders),
    Blockhash(SlotBlockhash),
}

/// The blockhash of a confirmed bank, and its slot.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SlotBlockhash {
    pub(crate) slot: u64,
    pub(crate) blockhash: [u8; 32],
}

/// Refreshes the leader schedule from RPC, and the blockhash if
/// `fetch_blockhash`.
pub(crate) fn spawn_updates(
    endpoint: RpcEndpoint,
    fetch_blockhash: bool,
) -> rtrb::Consumer<RpcUpdate> {
    init_background_runtime();
    let runtime = background_runtime();
    let client = rpc_client(endpoint, CommitmentConfig::finalized(), REQUEST_TIMEOUT);
    let (mut tx, rx) = rtrb::RingBuffer::new(8);
    runtime.spawn(async move {
        let mut epoch_schedule = None;
        let mut sent_epochs = [None; 2];
        let mut next_blockhash_refresh = Instant::now();
        let mut next_schedule_refresh = Instant::now();
        loop {
            if fetch_blockhash && next_blockhash_refresh <= Instant::now() {
                match client
                    .get_latest_blockhash_with_commitment_and_context(CommitmentConfig::confirmed())
                    .await
                {
                    Ok(response) => tx
                        .push(RpcUpdate::Blockhash(SlotBlockhash {
                            slot: response.context.slot,
                            blockhash: response.value.0.to_bytes(),
                        }))
                        .unwrap(),
                    Err(err) => warn!(err = %Causes(&err), "could not fetch RPC blockhash"),
                }
                next_blockhash_refresh = Instant::now() + BLOCKHASH_REFRESH_INTERVAL;
            }
            if next_schedule_refresh <= Instant::now() {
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
                                tx.push(RpcUpdate::Leaders(EpochLeaders { first_slot, leaders: fetched }))
                                    .unwrap();
                                sent_epochs = [sent_epochs[1], Some(epoch)];
                                info!(epoch, first_slot, "loaded RPC leader schedule");
                            }
                        }
                        Err(err) => warn!(err = %Causes(&err), "could not fetch RPC epoch position"),
                    }
                }
                next_schedule_refresh = Instant::now() + REFRESH_INTERVAL;
            }
            if tx.is_abandoned() {
                return;
            }
            let next = if fetch_blockhash {
                next_schedule_refresh.min(next_blockhash_refresh)
            } else {
                next_schedule_refresh
            };
            sleep_until(next).await;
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
