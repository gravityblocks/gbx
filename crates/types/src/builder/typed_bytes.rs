//! A type's encoding carried as bytes, hashed and read as that type.

use std::marker::PhantomData;

use flux::type_hash::{self, TypeHash};
use wincode::ReadResult;
use wincode_derive::{SchemaRead, SchemaWrite};

use crate::{
    builder::wire_view::{GraphView, OrdersView},
    wire::{BuilderOriginatedOrders, WireMiniBlockGraph},
};

/// `T`'s encoding, carried as bytes: sent as a `&[u8]`, hashed as `T`, so a
/// change to `T` changes the hash of the message that carries it.
#[derive(SchemaRead, SchemaWrite)]
pub struct EncodedAs<'a, T> {
    bytes: &'a [u8],
    encodes: PhantomData<fn() -> T>,
}

impl<'a, T> EncodedAs<'a, T> {
    /// `bytes`, taken to be `T`'s encoding.
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, encodes: PhantomData }
    }

    /// `T`'s encoding.
    pub const fn bytes(&self) -> &'a [u8] {
        self.bytes
    }
}

impl<'a, T: InPlaceView<'a>> EncodedAs<'a, T> {
    /// `T`'s view of these bytes.
    pub fn view(&self) -> ReadResult<T::View> {
        T::parse(self.bytes)
    }
}

impl<T> Clone for EncodedAs<'_, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for EncodedAs<'_, T> {}

impl<T: TypeHash> TypeHash for EncodedAs<'_, T> {
    const TYPE_HASH: u64 = type_hash::hash_u64(
        type_hash::fnv1a64_str(0xcbf2_9ce4_8422_2325, "EncodedAs"),
        T::TYPE_HASH,
    );
}

/// `BuilderOriginatedOrders`, hashed as before the bundle limit rose above 5.
///
/// Its encoding of bundles of at most 5 txs is unchanged. A round control step
/// is named by its type hash, so a step carrying orders keeps its id and relays
/// and builders on either side of the change still read each other.
pub struct BuilderOriginatedOrdersAt5<'a>(PhantomData<&'a ()>);

impl TypeHash for BuilderOriginatedOrdersAt5<'_> {
    const TYPE_HASH: u64 = 13_577_110_504_667_255_382;
}

/// A wire type with a view that reads its encoding in place.
pub trait InPlaceView<'a> {
    type View;

    fn parse(bytes: &'a [u8]) -> ReadResult<Self::View>;
}

impl<'a> InPlaceView<'a> for WireMiniBlockGraph {
    type View = GraphView<'a>;

    fn parse(bytes: &'a [u8]) -> ReadResult<GraphView<'a>> {
        GraphView::parse(bytes)
    }
}

impl<'a> InPlaceView<'a> for BuilderOriginatedOrders<'_> {
    type View = OrdersView<'a>;

    fn parse(bytes: &'a [u8]) -> ReadResult<OrdersView<'a>> {
        OrdersView::parse(bytes)
    }
}

impl<'a> InPlaceView<'a> for BuilderOriginatedOrdersAt5<'_> {
    type View = OrdersView<'a>;

    fn parse(bytes: &'a [u8]) -> ReadResult<OrdersView<'a>> {
        OrdersView::parse(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `EncodedAs` is sent as the plain bytes it replaced.
    #[test]
    fn encoded_as_is_its_bytes_on_the_wire() {
        let bytes = [1, 2, 3];
        let encoded = EncodedAs::<WireMiniBlockGraph>::new(&bytes);
        assert_eq!(wincode::serialize(&encoded).unwrap(), wincode::serialize(&&bytes[..]).unwrap());
    }
}
