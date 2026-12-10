//! The round control step framework: [`round_control_steps!`] and the wire
//! form it encodes to and decodes from.

use flux::type_hash_derive::TypeHash;
use tracing::warn;
use wincode_derive::{SchemaRead, SchemaWrite};

#[cfg(doc)]
use super::RoundControlStep;

/// Declares each round control step's struct and [`RoundControlStep`], whose
/// variants have the same fields, with its `encode_into` and
/// [`WireRoundControlStep::decode`], so each step is written once. A struct
/// takes the attributes written on its step and its fields; a variant points
/// to its struct.
macro_rules! round_control_steps {
    ($(
        $(#[$meta:meta])*
        $step:ident $(<$lt:lifetime>)? {
            $($(#[$field_meta:meta])* $field:ident: $ty:ty),* $(,)?
        }
    ),+ $(,)?) => {
        $(
            $(#[$meta])*
            #[derive(
                ::wincode_derive::SchemaRead,
                ::wincode_derive::SchemaWrite,
                ::flux::type_hash_derive::TypeHash,
            )]
            pub struct $step $(<$lt>)? {
                $($(#[$field_meta])* pub $field: $ty,)*
            }
        )+

        /// One step of the leader's, in its order.
        ///
        /// On the wire a step is named by its struct's type hash, which changes
        /// with its layout (and its type's or a field's name). A new or changed
        /// step therefore has a new id, and [`WireRoundControlStep::decode`]
        /// skips an id it does not know. Step types and what they reach carry no
        /// `#[wincode(tag)]`: the type hash does not cover it.
        pub enum RoundControlStep<'a> {
            $(
                #[doc = concat!("See [`", stringify!($step), "`].")]
                $step { $($field: $ty),* },
            )+
        }

        impl RoundControlStep<'_> {
            /// Appends this step's encoding, for a [`WireRoundControlStep`] to
            /// borrow, to `buf`; returns its struct's type hash.
            pub fn encode_into(self, buf: &mut Vec<u8>) -> u64 {
                match self {
                    $(Self::$step { $($field),* } => {
                        $crate::builder::round_control::step_macro::encode_step(&$step { $($field),* }, buf)
                    })+
                }
            }
        }

        impl<'a> $crate::builder::round_control::WireRoundControlStep<'a> {
            /// The step, or `None` to skip it: logged at info for an `id` this
            /// build does not know (a new or changed step), at warn for a known
            /// `id` whose bytes do not decode to exactly that step.
            pub fn decode(&self) -> Option<RoundControlStep<'a>> {
                use ::flux::type_hash::TypeHash as _;
                match self.id {
                    $(id if id == $step::TYPE_HASH => self
                        .read::<$step>()
                        .map(|$step { $($field),* }| RoundControlStep::$step { $($field),* }),)+
                    id => {
                        ::tracing::info!(id, "skipping unknown round control step");
                        None
                    }
                }
            }
        }

        // Two steps with one hash would decode as the first listed.
        const _: () = {
            use ::flux::type_hash::TypeHash as _;
            let ids = [$($step::TYPE_HASH),+];
            let mut i = 0;
            while i < ids.len() {
                let mut j = i + 1;
                while j < ids.len() {
                    assert!(ids[i] != ids[j], "two round control steps share a type hash");
                    j += 1;
                }
                i += 1;
            }
        };
    };
}

pub(super) fn encode_step<T>(step: &T, buf: &mut Vec<u8>) -> u64
where
    T: wincode::SchemaWrite<wincode::config::DefaultConfig, Src = T> + flux::type_hash::TypeHash,
{
    wincode::serialize_into(buf, step).expect("a round control step encodes");
    T::TYPE_HASH
}

/// A [`RoundControlStep`] as sent: its type's hash and its encoding.
#[derive(SchemaRead, SchemaWrite, TypeHash)]
pub struct WireRoundControlStep<'a> {
    pub id: u64,
    pub step: &'a [u8],
}

impl<'a> WireRoundControlStep<'a> {
    pub(super) fn read<T>(&self) -> Option<T>
    where
        T: wincode::SchemaRead<'a, wincode::config::DefaultConfig, Dst = T>,
    {
        match wincode::deserialize_exact(self.step) {
            Ok(step) => Some(step),
            Err(err) => {
                warn!(id = self.id, ?err, "round control step does not decode; skipping");
                None
            }
        }
    }
}
