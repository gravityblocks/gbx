typos_version := "1.52.2"
# chmig at the flux commit in Cargo.lock checks the migrations with the code that runs them.
chmig_flux_rev := `sed -n 's|^source = "git+https://github.com/gattaca-com/flux.git#\(.*\)"$|\1|p' Cargo.lock | sort -u`

# `just` with no argument lists the recipes instead of running the first one.
_default:
  @just --list

fmt:
  cargo fmt

fmt-check:
  cargo fmt --check

clippy:
  cargo clippy --workspace --all-features --no-deps --all-targets -- -D warnings

clippy-fix:
  cargo clippy --workspace --fix --allow-dirty --all-features --all-targets --no-deps -- -D warnings

test:
  cargo test --workspace --lib --tests --bins

machete:
  cargo install cargo-machete@0.10.1 --locked
  cargo machete
  ./check_workspace_deps.sh

typos:
  cargo install typos-cli@{{typos_version}} --locked
  typos

fix-typos:
  cargo install typos-cli@{{typos_version}} --locked
  typos -w

migration-validate:
  cargo install --git https://github.com/gattaca-com/flux.git --rev {{chmig_flux_rev}} --locked --features cli --bin chmig flux-clickhouse
  chmig --migrations-dir crates/relay/provisioning/migrations --compatibility-lint-baseline 1 validate

advisories:
  cargo install cargo-deny@0.22.1 --locked
  cargo deny --locked check advisories

lint: fmt clippy typos machete test

