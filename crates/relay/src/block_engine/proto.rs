//! Protobuf wire format for the auth and searcher services, after
//! [mev-protos](https://github.com/jito-labs/mev-protos).
//!
//! Requests decode into views that borrow the request bytes, and replies are
//! written straight into the output buffer. Unknown fields are skipped, as
//! protobuf requires.

use std::{fmt::Write, net::Ipv6Addr};

use flux::{timing::Nanos, utils::ArrayStr};
use flux_network::{
    PayloadBuf,
    grpc::{Code, Status},
};

/// `auth.Role.SEARCHER`.
pub(super) const ROLE_SEARCHER: i32 = 1;

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Malformed;

impl From<Malformed> for Status {
    fn from(_: Malformed) -> Self {
        Self::new(Code::Internal, "failed to decode Protobuf message")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Value<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
    Fixed,
}

/// Iterates the top-level fields of one message.
pub(crate) struct Fields<'a> {
    rest: &'a [u8],
}

pub(crate) fn fields(message: &[u8]) -> Fields<'_> {
    Fields { rest: message }
}

fn take_varint(input: &mut &[u8]) -> Result<u64, Malformed> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = input.split_first().ok_or(Malformed)?;
        *input = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            return Ok(value);
        }
    }
    Err(Malformed)
}

impl<'a> Iterator for Fields<'a> {
    type Item = Result<(u32, Value<'a>), Malformed>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        let field = self.read();
        if field.is_err() {
            self.rest = &[];
        }
        Some(field)
    }
}

impl<'a> Fields<'a> {
    fn read(&mut self) -> Result<(u32, Value<'a>), Malformed> {
        let key = take_varint(&mut self.rest)?;
        let number = u32::try_from(key >> 3).map_err(|_| Malformed)?;
        let value = match key & 7 {
            0 => Value::Varint(take_varint(&mut self.rest)?),
            1 => self.skip(8)?,
            2 => {
                let len = usize::try_from(take_varint(&mut self.rest)?).map_err(|_| Malformed)?;
                let (bytes, rest) = self.rest.split_at_checked(len).ok_or(Malformed)?;
                self.rest = rest;
                Value::Bytes(bytes)
            }
            5 => self.skip(4)?,
            _ => return Err(Malformed),
        };
        Ok((number, value))
    }

    fn skip(&mut self, len: usize) -> Result<Value<'a>, Malformed> {
        self.rest = self.rest.get(len..).ok_or(Malformed)?;
        Ok(Value::Fixed)
    }
}

pub(crate) fn bytes(value: Value<'_>) -> Result<&[u8], Malformed> {
    if let Value::Bytes(bytes) = value { Ok(bytes) } else { Err(Malformed) }
}

pub(crate) fn varint(value: Value<'_>) -> Result<u64, Malformed> {
    if let Value::Varint(value) = value { Ok(value) } else { Err(Malformed) }
}

pub(crate) fn string(value: Value<'_>) -> Result<&str, Malformed> {
    std::str::from_utf8(bytes(value)?).map_err(|_| Malformed)
}

/// `auth.GenerateAuthChallengeRequest`.
pub(super) struct GenerateAuthChallengeRequestView<'a> {
    pub(crate) role: i32,
    pub(crate) pubkey: &'a [u8],
}

impl<'a> GenerateAuthChallengeRequestView<'a> {
    pub(super) fn decode(message: &'a [u8]) -> Result<Self, Malformed> {
        let mut request = Self { role: 0, pubkey: &[] };
        for field in fields(message) {
            match field? {
                // int32 keeps the low 32 bits of the varint.
                (1, value) => request.role = varint(value)? as i32,
                (2, value) => request.pubkey = bytes(value)?,
                _ => {}
            }
        }
        Ok(request)
    }
}

/// `auth.GenerateAuthTokensRequest`.
pub(super) struct GenerateAuthTokensRequestView<'a> {
    pub(crate) challenge: &'a str,
    pub(crate) client_pubkey: &'a [u8],
    pub(crate) signed_challenge: &'a [u8],
}

impl<'a> GenerateAuthTokensRequestView<'a> {
    pub(super) fn decode(message: &'a [u8]) -> Result<Self, Malformed> {
        let mut request = Self { challenge: "", client_pubkey: &[], signed_challenge: &[] };
        for field in fields(message) {
            match field? {
                (1, value) => request.challenge = string(value)?,
                (2, value) => request.client_pubkey = bytes(value)?,
                (3, value) => request.signed_challenge = bytes(value)?,
                _ => {}
            }
        }
        Ok(request)
    }
}

/// `auth.RefreshAccessTokenRequest`.
pub(super) struct RefreshAccessTokenRequestView<'a> {
    pub(crate) refresh_token: &'a str,
}

impl<'a> RefreshAccessTokenRequestView<'a> {
    pub(super) fn decode(message: &'a [u8]) -> Result<Self, Malformed> {
        let mut request = Self { refresh_token: "" };
        for field in fields(message) {
            if let (1, value) = field? {
                request.refresh_token = string(value)?;
            }
        }
        Ok(request)
    }
}

/// A reply buffer: a `PayloadBuf` for replies, or a `Vec` for stream messages.
pub(crate) trait Out {
    fn put(&mut self, bytes: &[u8]);
}

impl Out for Vec<u8> {
    fn put(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

impl Out for PayloadBuf<'_> {
    fn put(&mut self, bytes: &[u8]) {
        self.extend_from_slice(bytes);
    }
}

const fn varint_len(value: u64) -> usize {
    (64 - (value | 1).leading_zeros() as usize).div_ceil(7)
}

fn put_varint(out: &mut impl Out, mut value: u64) {
    let mut encoded = [0u8; 10];
    let mut len = 0;
    while value >= 0x80 {
        encoded[len] = (value as u8) | 0x80;
        value >>= 7;
        len += 1;
    }
    encoded[len] = value as u8;
    out.put(&encoded[..=len]);
}

/// Encoded size of a length-delimited field with `len` content bytes.
const fn bytes_field_len(field: u32, len: usize) -> usize {
    varint_len((field as u64) << 3) + varint_len(len as u64) + len
}

/// Encoded size of a varint field numbered below 16, omitted when zero.
const fn uint_field_len(value: u64) -> usize {
    if value == 0 { 0 } else { 1 + varint_len(value) }
}

fn put_len_key(out: &mut impl Out, field: u32, len: usize) {
    put_varint(out, (u64::from(field) << 3) | 2);
    put_varint(out, len as u64);
}

pub(crate) fn put_bytes(out: &mut impl Out, field: u32, bytes: &[u8]) {
    put_len_key(out, field, bytes.len());
    out.put(bytes);
}

pub(crate) fn put_uint(out: &mut impl Out, field: u32, value: u64) {
    if value != 0 {
        put_varint(out, u64::from(field) << 3);
        put_varint(out, value);
    }
}

/// `GenerateAuthChallengeResponse { challenge = 1 }`.
pub(super) fn put_auth_challenge_response(out: &mut impl Out, challenge: &str) {
    put_bytes(out, 1, challenge.as_bytes());
}

/// `auth.Token { value = 1, expires_at_utc = 2 }`.
pub(super) struct Token {
    pub(super) value: String,
    pub(super) expires_at_secs: u64,
}

fn put_token(out: &mut impl Out, field: u32, token: &Token) {
    let ns = token.expires_at_secs * NANOS_PER_SEC;
    put_len_key(
        out,
        field,
        bytes_field_len(1, token.value.len()) + bytes_field_len(2, timestamp_len(ns)),
    );
    put_bytes(out, 1, token.value.as_bytes());
    put_timestamp(out, 2, ns);
}

/// `GenerateAuthTokensResponse { access_token = 1, refresh_token = 2 }`.
pub(super) fn put_auth_tokens_response(out: &mut impl Out, access: &Token, refresh: &Token) {
    put_token(out, 1, access);
    put_token(out, 2, refresh);
}

/// `RefreshAccessTokenResponse { access_token = 1 }`.
pub(super) fn put_refresh_access_token_response(out: &mut impl Out, access: &Token) {
    put_token(out, 1, access);
}

const NANOS_PER_SEC: u64 = 1_000_000_000;

/// Encoded size of a `google.protobuf.Timestamp` of `ns` since the epoch.
const fn timestamp_len(ns: u64) -> usize {
    uint_field_len(ns / NANOS_PER_SEC) + uint_field_len(ns % NANOS_PER_SEC)
}

/// A `google.protobuf.Timestamp { seconds = 1, nanos = 2 }` field of `ns`
/// since the epoch.
fn put_timestamp(out: &mut impl Out, field: u32, ns: u64) {
    put_len_key(out, field, timestamp_len(ns));
    put_uint(out, 1, ns / NANOS_PER_SEC);
    put_uint(out, 2, ns % NANOS_PER_SEC);
}

/// A `shared.Header { ts = 1 }` field 1 stamped now.
pub(super) fn put_header(out: &mut Vec<u8>) {
    let ns = Nanos::now().0;
    put_len_key(out, 1, bytes_field_len(1, timestamp_len(ns)));
    put_timestamp(out, 1, ns);
}

/// A `searcher.NewSlot { gbx = 1 }` field.
pub(super) fn put_new_slot(out: &mut Vec<u8>, field: u32, gbx: bool) {
    put_len_key(out, field, uint_field_len(gbx.into()));
    put_uint(out, 1, gbx.into());
}

/// A `searcher.RoundOpened { index_in_slot = 1, deadline = 2 }` field.
pub(super) fn put_round_opened(
    out: &mut Vec<u8>,
    field: u32,
    index_in_slot: u32,
    deadline_ns: Option<u64>,
) {
    let deadline_len = match deadline_ns {
        Some(ns) => bytes_field_len(2, timestamp_len(ns)),
        None => 0,
    };
    put_len_key(out, field, uint_field_len(index_in_slot.into()) + deadline_len);
    put_uint(out, 1, index_in_slot.into());
    if let Some(ns) = deadline_ns {
        put_timestamp(out, 2, ns);
    }
}

/// A mempool transaction with the sender IP when known. Readers may truncate
/// data to meta.size.
pub(super) fn put_mempool_packet(out: &mut Vec<u8>, data: &[u8], src_addr: [u8; 16]) {
    if src_addr == [0; 16] {
        put_packet(out, 3, data);
        return;
    }

    let mut addr = ArrayStr::<45>::new();
    write!(addr, "{}", Ipv6Addr::from(src_addr).to_canonical()).expect("IP address fits");
    let meta_len = uint_field_len(data.len() as u64) + bytes_field_len(2, addr.len());
    put_len_key(out, 3, bytes_field_len(1, data.len()) + bytes_field_len(2, meta_len));
    put_bytes(out, 1, data);
    put_len_key(out, 2, meta_len);
    put_uint(out, 1, data.len() as u64);
    put_bytes(out, 2, addr.as_bytes());
}

/// A `packet.Packet { data = 1 }` field. Where `data` starts in `out`.
pub(super) fn put_packet(out: &mut Vec<u8>, field: u32, data: &[u8]) -> usize {
    put_len_key(out, field, bytes_field_len(1, data.len()));
    put_bytes(out, 1, data);
    out.len() - data.len()
}
