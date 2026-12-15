# GBX

[Gravity Block Exchange](https://docs.gravityblocks.xyz) (GBX) is an open and
neutral marketplace for Solana blockspace.

Validators supply blockspace. Users, traders, and applications create demand
for inclusion and ordering. Block builders compete to allocate that capacity by
selecting and ordering transactions. GBX brings them all together in a single
market.

- **Competitive auctions:** independent block builders compete for each
  validator's blockspace, and every submission is scored only by the rewards
  it produces for the validator.
- **Shared market rules:** ordering and execution rules apply across all
  connected validators, and new ones ship without validator client releases.
- **Validator control:** validators set the limits for their own slots, and
  fall back to their native scheduler if GBX becomes unavailable.

## Crates

| Crate | Path | What it is |
| --- | --- | --- |
| `gbx-connector` | [`crates/connector`](crates/connector) | The validator's sidecar. It connects to the relay and schedules the mini blocks into the validator. |
| `gbx-relay` | [`crates/relay`](crates/relay) | Runs the auction. It forwards order flow to block builders, runs rounds through each leader slot, and sends each round's best mini block to the leader's connector. |
| `gbx-types` | [`crates/types`](crates/types) | The wire types shared by the connector, the relay and block builders. |
| `gbx-protos` | [`crates/protos`](crates/protos) | Block engine gRPC API. |
| `gbx-common` | [`crates/common`](crates/common) | Shared utils. |

## Building

The toolchain is pinned in [`rust-toolchain.toml`](rust-toolchain.toml).

```sh
cargo build -p gbx-connector --profile release-prod
cargo build -p gbx-relay --profile release-prod
just lint   # fmt, clippy, typos, unused dependencies, tests
```

The connector's [README](crates/connector/README.md) covers running it beside a
validator. See [docs/builder-integration.md](docs/builder-integration.md) for
integrating a block builder.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). [NOTICE](NOTICE)
lists the code derived from Jito.
