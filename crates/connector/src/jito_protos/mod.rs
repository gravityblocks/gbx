//! Bindings for the Jito block engine protos in `mev-protos/`, vendored from
//! jito-labs/mev-protos. To regenerate them run: REGENERATE_PROTO=1 cargo build
//! -p gbx-connector
#![allow(warnings, clippy::all, clippy::pedantic, clippy::nursery)]

pub mod auth {
    include!("generated/auth.rs");
}

pub mod packet {
    include!("generated/packet.rs");
}

pub mod shared {
    include!("generated/shared.rs");
}

pub mod bundle {
    include!("generated/bundle.rs");
}

pub mod block_engine {
    include!("generated/block_engine.rs");
}
