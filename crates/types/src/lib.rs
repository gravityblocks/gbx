//! Types shared by the GBX connector, relay and builders: the core at the
//! root, and each peer's protocol with the relay in its module.

pub mod builder;
mod c_types;
pub mod connector;
pub mod consts;
mod execution_result;
pub mod ffi_safety;
pub mod order;
mod order_type;
mod progress;
pub mod tpu_receiver;
mod uuid;
pub mod wire;

pub use c_types::*;
pub use execution_result::{ExecutionResult, NotIncludedReason};
pub use order_type::OrderType;
pub use progress::*;
pub use uuid::*;
pub use wire::{NumThreads, ThreadIdx};
