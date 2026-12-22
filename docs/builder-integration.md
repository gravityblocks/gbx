# Builder integration

Block builder access to GBX relays is currently permissioned. Reach out via
[Telegram](https://t.me/gravityblocks) before starting the integration.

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

## Offers, DAGs, and scoring

- Use `DagBuilder` to build the CSR dependency graph (`WireMiniBlockGraph`) from account read/write locks, and `TailChain` to build `GraphLink` edges for linked tail increments.
- Reference orders forwarded by that relay for the target validator by `NodeOrderRef`. Include full bytes in `WireMiniblockV2::orders` (`BuilderOriginatedOrders`) for any builder-originated order or order sourced elsewhere; missing orders fail with `OfferError::UnknownOrders`.
- Report actual simulated values expected on chain for `execution_cost`, `protocol_fees` (50% base fees plus priority fees), and raw `jito_tips` (>99.9% accuracy expected). Do not pre-scale `jito_tips` on the wire: the relay applies `ConnectorInfoV2::jito_tip_weight_bps` when ranking offers.
- If selected, `builder_payment` creates an obligation for the builder to pay the validator. This is done via GBX, which handles settlement with the validator directly.
- Offers are ranked by `(MiniBlockReward::score(jito_tip_weight_bps), Reverse(execution_cost))`. Higher reward wins; lower compute cost breaks ties. An equal-ranked offer replaces the current best only if it comes from the same builder.
- Keep `execution_cost` within the round's `cost_budget` (`OfferError::OverBudget`).
- Set `is_success` to one byte per graph node (`1` succeeded, `0` reverted). Never mark a bundle node as reverting (`0`), or `offers::decode` rejects the mini-block.

## Validator constraints and marketplace rules

- **Account filtering (`filter_ofac`, `blacklisted_accounts`):** Both fields in `ConnectorInfoV2` are per validator (`identity`). For a validator's slots, exclude any transaction (or bundle containing a transaction) that references an address in `blacklisted_accounts`. When `filter_ofac` is `true`, also exclude transactions referencing Solana addresses on the [OFAC SDN list](https://sanctionslistservice.ofac.treas.gov/api/PublicationPreview/exports/SDN_ADVANCED.XML) (refresh at least every 10 minutes).
- **Jito tip weighting (`jito_tip_weight_bps`):** Scale Jito tips by `ConnectorInfoV2::jito_tip_weight_bps` / 10,000 when choosing transactions for a validator, matching `MiniBlockReward::score`. The relay sends the weight net of Jito's fees (`consts::net_jito_weight`). An estimate made before the leader is known can use `net_jito_weight(10_000)` (9400), the weight for a leader that keeps all Jito tips.
- **Maker priority (`RelayToBuilder::OracleUpdate`):** Upstream ingestion checks the registered signer, invoked program, compute limit, and fee, but does not have bank state to verify account owners. Before admitting or scheduling an `OracleUpdate` for a leader's slot, call `verify_oracle_update` (`crates/types/src/builder/oracle.rs`) against your current bank state (returning `Some(owner)` only for existing accounts with non-zero lamports, `None` otherwise) and drop any update that fails. For valid updates, track the highest `seq` per written account (excluding the fee payer) across a GBX leader's slots: keep a new update only if its `seq` is higher than previously seen for at least one written account, drop stale updates, and place held updates at the top of the block throughout the auction (see [`maker-priority`](https://docs.gravityblocks.xyz/marketplace-features/maker-priority)).
- **Marker accounts:** Enforce `jitodontfront`, `dontfront`, and staked vote account opt-outs as documented at [`marker-accounts`](https://docs.gravityblocks.xyz/marketplace-features/marker-accounts).
