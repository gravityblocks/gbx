use std::time::Duration;

use gbx_common::runtime::{background_runtime, init_background_runtime};
use rustc_hash::FxHashMap;
use solana_address::Address;
use tracing::{info, warn};

const REFRESH_INTERVAL: Duration = Duration::from_mins(1);

pub(super) struct RegisteredSearcher {
    pub(super) mempool_enabled: bool,
    /// Connector identities whose orders this searcher's streams leave out.
    pub(super) denied_identities: Vec<Address>,
}

pub(super) type Searchers = FxHashMap<Address, RegisteredSearcher>;

/// Loads the registered searchers, then reloads them every minute on the
/// background runtime, onto the returned queue.
pub(super) fn spawn_searcher_updates(
    client: clickhouse::Client,
) -> eyre::Result<(Searchers, rtrb::Consumer<Searchers>)> {
    init_background_runtime();
    let runtime = background_runtime();
    let initial = runtime.block_on(load(&client))?;
    let mempool_enabled = initial.values().filter(|searcher| searcher.mempool_enabled).count();
    info!(count = initial.len(), mempool_enabled, "loaded BlockEngine registered searchers");

    let (mut tx, updates) = rtrb::RingBuffer::new(4);
    runtime.spawn(async move {
        while !tx.is_abandoned() {
            tokio::time::sleep(REFRESH_INTERVAL).await;
            match load(&client).await {
                // A full list, so a skipped one is made up by the next.
                Ok(searchers) => {
                    if tx.push(searchers).is_err() {
                        warn!("block engine tile is not taking registered searcher updates");
                    }
                }
                Err(err) => warn!(?err, "registered searcher refresh failed"),
            }
        }
    });
    Ok((initial, updates))
}

async fn load(client: &clickhouse::Client) -> eyre::Result<Searchers> {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct Row {
        pubkey: [u8; 32],
        mempool_enabled: bool,
        denied_identities: Vec<[u8; 32]>,
    }

    let rows: Vec<Row> = client
        .query(
            "SELECT pubkey, mempool_enabled, denied_identities FROM registered_searchers FINAL \
             WHERE is_active",
        )
        .fetch_all()
        .await?;

    Ok(rows
        .into_iter()
        .map(|row| {
            let searcher = RegisteredSearcher {
                mempool_enabled: row.mempool_enabled,
                denied_identities: row.denied_identities.into_iter().map(Address::from).collect(),
            };
            (Address::from(row.pubkey), searcher)
        })
        .collect())
}
