use wincode_derive::{SchemaRead, SchemaWrite};

#[derive(
    serde_repr::Serialize_repr,
    serde_repr::Deserialize_repr,
    SchemaRead,
    SchemaWrite,
    Debug,
    Clone,
    PartialEq,
    Eq,
    Copy,
    Default,
)]
#[repr(i8)]
pub enum OrderType {
    #[default]
    Tx = 1,
    Bundle = 2,
}
