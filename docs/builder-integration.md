# Builder integration

Block builder access to GBX relays is permissioned. Reach out via
[Telegram](https://t.me/gravityblocks) to onboard before connecting to staging
or mainnet relays.

## Starting points

- Wire messages and scoring: [`crates/types/src/builder/messages.rs`](../crates/types/src/builder/messages.rs) (`RelayToBuilder`, `BuilderToRelay`, `WireMiniblockV2`, `MiniBlockReward`, `OfferError`).
- Round control steps: [`crates/types/src/builder/round_control/mod.rs`](../crates/types/src/builder/round_control/mod.rs) (`StartSlot`, `OpenRound`, `CloseRound`, `ApplyMiniBlock`).
- DAG and tail helpers: [`crates/types/src/builder/dag.rs`](../crates/types/src/builder/dag.rs) (`DagBuilder`, `TailChain`, `valid_chosen_order_graph`).
- Oracle account validation: [`crates/types/src/builder/oracle.rs`](../crates/types/src/builder/oracle.rs) (`verify_oracle_update`, `OracleAccountsError`).
- Relay builder loop: [`crates/relay/src/builders.rs`](../crates/relay/src/builders.rs).
- Auction pacing and ranking: [`crates/relay/src/sequencer.rs`](../crates/relay/src/sequencer.rs).
- Offer decoding and validation: [`crates/relay/src/offers.rs`](../crates/relay/src/offers.rs).

## Connection and routing

- Relays dial configured builder TCP endpoints outbound using `flux-network` framing and `wincode`-serialized `RelayToBuilder` and `BuilderToRelay` messages.
- Send `BuilderToRelay::HandshakeV2 { builder_id }` immediately after connecting. The relay drops messages until the handshake matches its configured `builder_id`.
- Multiple relays can run per region. Relays periodically resend `RelayToBuilder::ConnectorInfoV2` for their active validators. Route offers for a validator to the relay that last sent its identity.

## Round lifecycle and state sync

- Track leader windows and rounds from `RelayToBuilder::RoundControlV4` (`StartSlot`, `ApplyMiniBlock`, `CloseRound`, `OpenRound`), `ProgressV2`, and `ExecutionResult`.
- Apply every `ApplyMiniBlock` to your simulated state in order, including winning mini-blocks from other builders (`MiniBlockKind::Chosen`) and relay-generated market ticks.
- Round 0 of a slot opens before the slot starts so its winner is ready when the slot begins.
- On the last slot of a leadership, the final round's winner receives `OpenRound { tail_winner: Some(builder_id) }` and can stream tail increments (`BuilderToRelay::MiniBlockV3` with `GraphLink`) as they arrive while `cost_budget` remains.
- Send `BuilderToRelay::PreviousTipReceiver` when needed to report the previous slot's tip receiver and block builder to the connector.

## Offers, DAGs, and scoring

- Use `DagBuilder` to build the CSR dependency graph (`WireMiniBlockGraph`) from account read/write locks, and `TailChain` to build `GraphLink` edges for linked tail increments.
- Reference orders forwarded by that relay for the target validator by `NodeOrderRef`. Include full bytes in `WireMiniblockV2::orders` (`BuilderOriginatedOrders`) for any builder-originated order or order sourced elsewhere; missing orders fail with `OfferError::UnknownOrders`.
- Offers are ranked by `(MiniBlockReward::score(jito_tip_weight_bps), Reverse(execution_cost.unwrap_or(u64::MAX)))`. Higher reward wins; lower compute cost breaks ties. An equal-ranked offer replaces the current best only if it comes from the same builder.
- Keep `execution_cost` within the round's `cost_budget` (`OfferError::OverBudget`).
- Set `is_success` to one byte per graph node (`1` succeeded, `0` reverted), or leave it empty for an unsimulated fallback. Never mark a bundle node as reverting (`0`), or `offers::decode` rejects the mini-block.

## Constraints and marketplace rules

- Enforce `filter_ofac` and `blacklisted_accounts` from `ConnectorInfoV2`.
- Weight Jito tips using `jito_tip_weight_bps` from `ConnectorInfoV2`.
- Validate `RelayToBuilder::OracleUpdate` (Maker Priority) against account state with `verify_oracle_update` (`crates/types/src/builder/oracle.rs`): aside from the fee payer (and read-only invoked programs or the instructions sysvar), every referenced account must exist, every writable account must be owned by the invoked oracle program with at least one written, and every read-only account must be owned by that program or the sysvar owner. Track the highest `seq` per written account (excluding the fee payer) across a GBX leader's slots, drop stale updates, and place held updates at the top of the block as documented at `https://docs.gravityblocks.xyz/marketplace-features/maker-priority`.
- Enforce marketplace marker accounts (`jitodontfront`, `dontfront`, and staked vote accounts) as documented at `https://docs.gravityblocks.xyz/marketplace-features/marker-accounts`.
