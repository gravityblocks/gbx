# GBX

Read [`README.md`](README.md) for crates and build commands, [`crates/connector/README.md`](crates/connector/README.md) for validator setup, [`crates/protos/README.md`](crates/protos/README.md) for the searcher gRPC API, and [`docs/builder-integration.md`](docs/builder-integration.md) for building or debugging a block builder integration.

## Communication

- Be concise and direct. Use short sentences and the active voice.
- Give one instruction in each sentence. Use the same term for the same item.
- Do not change commands, code, identifiers, or quotations to meet these rules.

## Engineering priorities

Make the smallest complete change that solves the request and preserves existing behavior.

- Change only the requested behavior and its necessary supporting code.
- Do not refactor, rename, reformat, or clean up unrelated code or comments.
- Reuse established patterns. Add abstractions or dependencies only when required.
- Do not add unused or speculative code.
- Do not trade correctness, clarity, or required validation for a smaller diff.
- Protect hot paths. Avoid unnecessary allocations, copies, locks, syscalls, serialization, and logging.
- Run the smallest relevant validation. Do not report completion with known failures.
- Report unrelated issues instead of fixing them.

## Architecture

- `gbx-relay` (`crates/relay`): runs leader-slot auctions, forwards order flow to builders, scores offers, dispatches winning mini-blocks to connectors, and serves the read-only searcher gRPC API.
- `gbx-connector` (`crates/connector`): validator sidecar for Agave and Jito-Solana.
- `gbx-types` (`crates/types`): shared `wincode` wire types for connectors, relays, and builders.
- `gbx-protos` (`crates/protos`): Jito-compatible read-only searcher gRPC definitions.
- `gbx-common` (`crates/common`): shared runtime, RPC, and metrics utilities.

### Flux queues

Relay tiles pass messages through `RelaySpine` (`crates/relay/src/spine.rs`). `adapter.produce(msg)` and `adapter.consume(|msg: T, _|)` select the queue by message type `T`. Search for the message type, not the field name, to find every producer and consumer before changing or removing a flow.

## Verification

- Run `just fmt`, `just clippy`, and `just typos` for Rust changes. Run narrowly filtered tests with `cargo test`, or `just lint` for a full check.
- Run `just migration-validate` when changing ClickHouse migrations in `crates/relay/provisioning/migrations`.
- For documentation-only changes, check links, `just typos`, and `git diff --check`.
- Add tests only when asked, when fixing a demonstrated bug, or when covering an uncovered safety-critical invariant or stable external contract.

## Code style

- `unsafe`: add `// SAFETY:` only when the invariant is not obvious.
- Import tracing macros and call `error!`, `warn!`, `info!`, `debug!` directly, not `tracing::error!`.
- Comment only an invariant, ordering requirement, workaround, or non-obvious reason. Do not restate code.
