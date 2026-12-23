use std::{
    net::{IpAddr, SocketAddr},
    ops::Range,
};

use flux::{
    spine::SpineProducers,
    timing::{Duration, Instant, Nanos},
    type_hash_derive::TypeHash,
    utils::ArrayStr,
};
use flux_network::{
    Network, NetworkCore, NetworkEvent, PayloadBuf, Token,
    grpc::{Closed, Code, GrpcConfig, GrpcServer, Request, Response, Status, Stream},
};
use gbx_types::{
    BundleId,
    ffi_safety::FfiOption,
    wire::{WireSharableBundle, WireSharableTx},
};
use rustc_hash::FxHashMap;
use solana_address::Address;
use solana_message::{MESSAGE_VERSION_PREFIX, v1::V1_PREFIX};
use solana_signature::SIGNATURE_BYTES;
use tracing::{info, warn};

use crate::{
    config::{BlockEngineConfig, ConnectorConfig},
    order_store::OrderHandle,
    permissions::Searchers,
    spine::RelaySpineProducers,
    telemetry::{BlockEngineErrorTelemetry, record_streamed_order},
};

/// A mempool notification is sent early once its batch reaches this.
const MAX_BATCH_BYTES: usize = 256 * 1024;
/// Every path `Service::route` serves.
const SERVED_PATHS: [&[u8]; 6] = [
    b"/auth.AuthService/GenerateAuthChallenge",
    b"/auth.AuthService/GenerateAuthTokens",
    b"/auth.AuthService/RefreshAccessToken",
    b"/searcher.SearcherService/SubscribeMempool",
    b"/searcher.SearcherService/SubscribeBundles",
    b"/searcher.SearcherService/SubscribeAuctions",
];
/// Unsent bytes a subscriber's stream may hold before it is dropped as lagging:
/// enough for a slow subscriber to ride out a leadership's burst of flow.
const MAX_QUEUED_BYTES: usize = 64 * 1024 * 1024;
/// Largest request message accepted. An auth call carries at most a pubkey, a
/// challenge and a signature, or a token; a subscription carries nothing.
const MAX_REQUEST_BYTES: usize = 1024;
/// A connection is closed when its preface, or a frame, header block or
/// request message it started, stays incomplete this long.
const PARTIAL_INPUT_TIMEOUT_SECS: u64 = 10;
/// Concurrent connections accepted on each of the plaintext and TLS listeners.
const MAX_CONNECTIONS: usize = 1024;
/// Concurrent connections one peer address may hold on each listener, so a
/// single address cannot fill `MAX_CONNECTIONS`.
const MAX_CONNECTIONS_PER_IP: usize = 64;
/// A connection with no call open this long gets GOAWAY and is closed once its
/// accepted calls finish. An open subscription keeps its connection.
const IDLE_TIMEOUT_SECS: u64 = 5 * 60;

mod auth;
pub(crate) mod proto;
mod tile;

use auth::AuthState;
use proto::{put_bytes, put_header, put_new_slot, put_packet, put_round_opened, put_uint};
pub use tile::GrpcTile;

/// A connector's first-seen order to stream, its bytes in the order store.
#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct MempoolOrder {
    /// Index into the configured connectors.
    pub(crate) connector: usize,
    pub(crate) handle: OrderHandle,
    /// Connector's clock: order received.
    pub(crate) received_at: Nanos,
    /// Connector's clock: order put on the wire; zero if unknown.
    pub(crate) sent_at: Nanos,
    /// Sender address at the connector; zero if unknown.
    pub(crate) src_addr: [u8; 16],
    pub(crate) source_uri: ArrayStr<64>,
    /// `None` for a loose transaction.
    pub(crate) bundle_id: FfiOption<BundleId>,
}

/// A slot or auction boundary to stream to searchers.
#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct AuctionEvent {
    #[type_hash(literal = "Address")]
    pub(crate) leader: Address,
    pub(crate) slot: u64,
    pub(crate) kind: AuctionEventKind,
}

#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) enum AuctionEventKind {
    /// The previous slot's last shred, or the slot's first shred, was seen.
    /// `gbx` when a GBX leader leads the slot, so its auction's rounds follow.
    NewSlot { gbx: bool },
    /// An auction round of a GBX slot. `deadline` is its estimated close,
    /// wall clock, if it has one.
    RoundOpened { index_in_slot: u32, deadline: FfiOption<Nanos> },
}

pub(crate) struct BlockEngine {
    grpc: GrpcServer,
    service: Service,
    buf: Vec<u8>,
    /// Each connector's identity and its transactions since the last flush, by
    /// connector index.
    tx_batches: Vec<(Address, Vec<u8>)>,
    /// The identities of connectors the registry added, in connector index
    /// order.
    added: rtrb::Consumer<Box<[Address]>>,
}

struct Service {
    auth: AuthState,
    mempool: Topic,
    bundles: Topic,
    auctions: Topic,
}

#[derive(Clone, Copy)]
enum Feed {
    Mempool,
    Bundles,
    Auctions,
}

impl Feed {
    fn name(self) -> &'static str {
        match self {
            Self::Mempool => "mempool",
            Self::Bundles => "bundles",
            Self::Auctions => "auctions",
        }
    }
}

struct Topic {
    feed: Feed,
    subscribers: FxHashMap<Stream, Subscriber>,
    by_validator: FxHashMap<Address, Vec<Stream>>,
}

struct Subscriber {
    connection: Token,
    searcher: Address,
    peer_addr: SocketAddr,
}

impl BlockEngine {
    pub(crate) fn new(
        net: &mut NetworkCore,
        config: &BlockEngineConfig,
        connectors: &[ConnectorConfig],
        added: rtrb::Consumer<Box<[Address]>>,
    ) -> Self {
        let mut grpc = GrpcServer::new(net, GrpcConfig {
            max_message_size: MAX_REQUEST_BYTES,
            max_queued_bytes: MAX_QUEUED_BYTES,
            max_accepts_per_poll: Some(4),
            ..GrpcConfig::default()
        })
        .expect("failed to add BlockEngine group");
        grpc.set_partial_input_timeout(Duration::from_secs(PARTIAL_INPUT_TIMEOUT_SECS));
        grpc.set_idle_timeout(Duration::from_secs(IDLE_TIMEOUT_SECS));
        grpc.set_max_connections(net, MAX_CONNECTIONS);
        grpc.set_max_connections_per_ip(net, MAX_CONNECTIONS_PER_IP);
        grpc.listen(net, config.listen_addr).expect("failed to bind BlockEngine listener");
        info!(addr = %config.listen_addr, "BlockEngine gRPC listening");
        if let Some((addr, tls)) = config.load_grpc_tls() {
            grpc.listen_tls(net, addr, tls).expect("failed to bind BlockEngine TLS listener");
            info!(%addr, "BlockEngine TLS gRPC listening");
        }
        Self {
            grpc,
            service: Service {
                auth: AuthState::new(Searchers::default(), &config.load_or_create_auth_key()),
                mempool: Topic::new(Feed::Mempool),
                bundles: Topic::new(Feed::Bundles),
                auctions: Topic::new(Feed::Auctions),
            },
            buf: Vec::with_capacity(4_096),
            tx_batches: connectors
                .iter()
                .map(|c| (c.identity, Vec::with_capacity(MAX_BATCH_BYTES)))
                .collect(),
            added,
        }
    }

    fn take_added(&mut self) {
        while let Ok(added) = self.added.pop() {
            let batches =
                added.iter().map(|&identity| (identity, Vec::with_capacity(MAX_BATCH_BYTES)));
            self.tx_batches.extend(batches);
        }
    }

    pub(crate) fn on_event(
        &mut self,
        event: &NetworkEvent<'_>,
        now: Nanos,
        p: &RelaySpineProducers,
    ) -> bool {
        let service = &mut self.service;
        if let NetworkEvent::Disconnected { token, .. } = *event {
            service.disconnect(token);
        }
        self.grpc.on_event(event, |request, reply| {
            let NetworkEvent::Message { token, .. } = *event else { unreachable!() };
            service.route(token, request, reply, now).unwrap_or_else(|status| {
                if status.code == Code::ResourceExhausted {
                    // TODO: Sample rate-limit errors and write them to
                    // ClickHouse.
                    return status.into();
                }
                // A path the service does not serve is the peer's own text:
                // it is recorded as the detail, under one method name.
                let path = String::from_utf8_lossy(request.path());
                let (method, detail) = if SERVED_PATHS.contains(&request.path()) {
                    (&*path, status.message.as_ref())
                } else {
                    ("unknown", &*path)
                };
                p.produce(BlockEngineErrorTelemetry {
                    timestamp: Nanos::now(),
                    method: ArrayStr::from_str_truncate(method),
                    grpc_code: status.code as u8,
                    detail: ArrayStr::from_str_truncate(detail),
                    peer_ip: match request.peer().ip() {
                        IpAddr::V4(ip) => ip.to_ipv6_mapped().octets(),
                        IpAddr::V6(ip) => ip.octets(),
                    },
                });
                status.into()
            })
        })
    }

    pub(crate) fn log_status(&self) {
        let Service { auth: _, mempool, bundles, auctions } = &self.service;
        info!(
            mempool_subscribers = mempool.subscribers.len(),
            bundle_subscribers = bundles.subscribers.len(),
            auction_subscribers = auctions.subscribers.len(),
            "block engine status"
        );
        for topic in [mempool, bundles, auctions] {
            for sub in topic.subscribers.values() {
                info!(topic = topic.feed.name(), searcher = %sub.searcher, peer_addr = %sub.peer_addr, "block engine subscriber");
            }
        }
    }

    /// Sends this loop's transaction batches, then writes out everything
    /// queued.
    pub(crate) fn flush(&mut self, net: &mut NetworkCore) {
        for (identity, batch) in &mut self.tx_batches {
            if !batch.is_empty() {
                send_tx_batch(&mut self.grpc, &mut self.service.mempool, identity, batch);
            }
        }
        self.grpc.drive(net);
    }

    pub(crate) fn shutdown(&mut self, net: &mut Network) {
        const SHUTDOWN_GRACE_SECS: u64 = 1;

        self.grpc.shutdown();
        let deadline = Instant::now() + Duration::from_secs(SHUTDOWN_GRACE_SECS);
        while !self.grpc.is_idle() && Instant::now() < deadline {
            net.poll_with(|event| {
                self.grpc.on_event(&event, |_, _| {
                    Status::new(Code::Unavailable, "shutting down").into()
                });
            });
            self.grpc.drive(net);
        }
    }

    /// Streams `order`, whose transactions are `bytes`.
    pub(crate) fn on_order(&mut self, order: &MempoolOrder, bytes: &[u8], p: &RelaySpineProducers) {
        if order.connector >= self.tx_batches.len() {
            // Its connector was added since the loop started: the watcher
            // queues an addition here before the network tile can see it.
            self.take_added();
        }
        let identity = self.tx_batches[order.connector].0;
        match Option::from(order.bundle_id) {
            None => {
                self.queue_transaction(order.connector, bytes, order.src_addr);
                record_streamed_order(identity, order, [bytes], p);
            }
            Some(ext_uuid) => {
                let mut start = 0;
                let txs = order
                    .handle
                    .transaction_ends
                    .iter()
                    .map(|&end| {
                        let tx_bytes = &bytes[start..end];
                        start = end;
                        WireSharableTx { tx_bytes }
                    })
                    .collect();
                let bundle = WireSharableBundle { ext_uuid, txs };
                self.queue_bundle(&bundle, &identity);
                let txs = bundle.txs.iter().map(|tx| tx.tx_bytes);
                record_streamed_order(identity, order, txs, p);
            }
        }
    }

    /// Queues `event` on each subscriber's stream; written out in `flush`.
    pub(crate) fn on_auction_event(&mut self, event: &AuctionEvent) {
        let auctions = &mut self.service.auctions;
        if auctions.subscribers.is_empty() {
            return;
        }
        encode_auction_event(&mut self.buf, event);
        auctions.subscribers.retain(|&stream, sub| {
            let Err(closed) = self.grpc.send(stream, &self.buf) else { return true };
            if closed == Closed::Lagged {
                warn!(searcher = %sub.searcher, peer_addr = %sub.peer_addr, topic = "auctions", "subscription lagged");
            }
            false
        });
    }

    /// Batches `tx` into `connector`'s notification, sent at the end of the
    /// loop or once it is full.
    fn queue_transaction(&mut self, connector: usize, tx: &[u8], src_addr: [u8; 16]) {
        if self.service.mempool.subscribers.is_empty() {
            return;
        }
        let (identity, batch) = &mut self.tx_batches[connector];
        proto::put_mempool_packet(batch, tx, src_addr);
        if batch.len() >= MAX_BATCH_BYTES {
            send_tx_batch(&mut self.grpc, &mut self.service.mempool, identity, batch);
        }
    }

    /// Queues `bundle`, signatures zeroed, on each subscriber's stream; written
    /// out in `flush`.
    fn queue_bundle(&mut self, bundle: &WireSharableBundle<'_>, identity: &Address) {
        if self.service.bundles.subscribers.is_empty() {
            return;
        }
        if encode_jito_bundle(&mut self.buf, bundle, identity).is_none() {
            warn!(bundle_id = %bundle.ext_uuid, "Jito bundle has an invalid signature layout");
            return;
        }
        self.service.bundles.send_flow(&mut self.grpc, &self.buf, identity);
    }

    /// Revoke lost subscriptions and replace the grants of every surviving
    /// stream.
    fn refresh(&mut self, searchers: Searchers) {
        let Service { auth, mempool, bundles, auctions } = &mut self.service;
        auth.refresh(searchers);
        info!(registered = auth.num_searchers(), "registered searchers refreshed");
        for topic in [mempool, bundles, auctions] {
            topic.by_validator.values_mut().for_each(Vec::clear);
            topic.subscribers.retain(|&stream, sub| {
                let Some(validators) = auth.access(&sub.searcher, topic.feed) else {
                    info!(searcher = %sub.searcher, peer_addr = %sub.peer_addr, topic = topic.feed.name(), "subscription revoked");
                    let _ = self.grpc.finish(stream, &Status::ok());
                    return false;
                };
                for &identity in validators {
                    topic.by_validator.entry(identity).or_default().push(stream);
                }
                true
            });
            topic.by_validator.retain(|_, streams| !streams.is_empty());
        }
    }
}

impl Topic {
    fn new(feed: Feed) -> Self {
        Self { feed, subscribers: FxHashMap::default(), by_validator: FxHashMap::default() }
    }

    fn send_flow(&mut self, grpc: &mut GrpcServer, message: &[u8], identity: &Address) {
        let Some(streams) = self.by_validator.get(identity) else { return };
        let before = self.subscribers.len();
        for &stream in streams {
            let Err(closed) = grpc.send(stream, message) else { continue };
            let removed = self.subscribers.remove(&stream);
            if let (Closed::Lagged, Some(sub)) = (closed, removed) {
                warn!(searcher = %sub.searcher, peer_addr = %sub.peer_addr, topic = self.feed.name(), "subscription lagged");
            }
        }
        if self.subscribers.len() != before {
            self.prune_closed();
        }
    }

    fn prune_closed(&mut self) {
        self.by_validator.retain(|_, streams| {
            streams.retain(|stream| self.subscribers.contains_key(stream));
            !streams.is_empty()
        });
    }
}

impl Service {
    fn disconnect(&mut self, connection: Token) {
        for topic in [&mut self.mempool, &mut self.bundles, &mut self.auctions] {
            let before = topic.subscribers.len();
            topic.subscribers.retain(|_, sub| sub.connection != connection);
            if topic.subscribers.len() != before {
                topic.prune_closed();
            }
        }
    }

    /// `status` for a request refused before its auth call or token was read,
    /// which counts against `peer`'s limit; the limit's own status past it.
    fn rejected(&mut self, peer: IpAddr, now: Nanos, status: Status) -> Status {
        match self.auth.check_peer_rate_limit(peer, now) {
            Ok(()) => status,
            Err(limited) => limited.into(),
        }
    }

    fn route(
        &mut self,
        connection: Token,
        request: &Request<'_>,
        reply: &mut PayloadBuf<'_>,
        now: Nanos,
    ) -> Result<Response, Status> {
        let peer_addr = request.peer();
        let method = match request.path() {
            b"/auth.AuthService/GenerateAuthChallenge" => {
                let message = proto::GenerateAuthChallengeRequestView::decode(request.message())
                    .map_err(|malformed| self.rejected(peer_addr.ip(), now, malformed.into()))?;
                return Ok(self.auth.generate_auth_challenge(
                    &message,
                    peer_addr.ip(),
                    now,
                    reply,
                )?);
            }
            b"/auth.AuthService/GenerateAuthTokens" => {
                let message = proto::GenerateAuthTokensRequestView::decode(request.message())
                    .map_err(|malformed| self.rejected(peer_addr.ip(), now, malformed.into()))?;
                return Ok(self.auth.generate_auth_tokens(&message, peer_addr.ip(), now, reply)?);
            }
            b"/auth.AuthService/RefreshAccessToken" => {
                let message = proto::RefreshAccessTokenRequestView::decode(request.message())
                    .map_err(|malformed| self.rejected(peer_addr.ip(), now, malformed.into()))?;
                return Ok(self.auth.refresh_access_token(&message, peer_addr.ip(), now, reply)?);
            }
            path => {
                let Some(method) = path.strip_prefix(b"/searcher.SearcherService/") else {
                    let status = Status::new(Code::Unimplemented, "");
                    return Err(self.rejected(peer_addr.ip(), now, status));
                };
                method
            }
        };

        // we are in /searcher.SearcherService/

        let searcher =
            self.auth.authenticate(request.header("authorization"), peer_addr.ip(), now)?;
        let topic = match method {
            b"SubscribeMempool" => &mut self.mempool,
            b"SubscribeBundles" => &mut self.bundles,
            b"SubscribeAuctions" => &mut self.auctions,
            _ => return Err(Status::new(Code::Unimplemented, "")),
        };
        let Some(validators) = self.auth.access(&searcher, topic.feed) else {
            warn!(%searcher, %peer_addr, topic = topic.feed.name(), "subscription rejected: no access");
            return Err(Status::new(Code::PermissionDenied, "no access to this subscription"));
        };
        // Flux reports individual stream resets on the next send. Bound
        // retained handles if a client repeatedly cancels while its
        // feed is idle.
        let limit = GrpcConfig::default().http2.max_concurrent_streams as usize;
        if topic.subscribers.values().filter(|sub| sub.connection == connection).count() >= limit {
            return Err(Status::new(Code::ResourceExhausted, "subscription limit, reconnect"));
        }
        info!(%searcher, %peer_addr, topic = topic.feed.name(), "subscription established");
        let stream = request.stream();
        topic.subscribers.insert(stream, Subscriber { connection, searcher, peer_addr });
        for &identity in validators {
            topic.by_validator.entry(identity).or_default().push(stream);
        }
        Ok(Response::Stream)
    }
}

/// Sends `batch`'s transactions, from `identity`, as one
/// `PendingTxNotification`, and empties it.
fn send_tx_batch(
    grpc: &mut GrpcServer,
    mempool: &mut Topic,
    identity: &Address,
    batch: &mut Vec<u8>,
) {
    put_bytes(batch, 4, identity.as_ref());
    mempool.send_flow(grpc, batch, identity);
    batch.clear();
}

/// A `JitoBundle` of `bundle` with its signatures zeroed. `None` if a
/// transaction's signatures can't be found.
fn encode_jito_bundle(
    buf: &mut Vec<u8>,
    bundle: &WireSharableBundle<'_>,
    identity: &Address,
) -> Option<()> {
    buf.clear();
    put_header(buf);
    put_bytes(buf, 2, identity.as_ref());
    put_bytes(buf, 3, &bundle.ext_uuid.0);
    for tx in &bundle.txs {
        let signatures = transaction_signature_range(tx.tx_bytes)?;
        let start = put_packet(buf, 4, tx.tx_bytes);
        buf[start + signatures.start..start + signatures.end].fill(0);
    }
    Some(())
}

/// A `searcher.AuctionEvent` of `event`.
fn encode_auction_event(buf: &mut Vec<u8>, event: &AuctionEvent) {
    buf.clear();
    put_header(buf);
    put_bytes(buf, 2, event.leader.as_ref());
    put_uint(buf, 3, event.slot);
    // The `event` oneof: `new_slot = 4`, `round_opened = 5`.
    match event.kind {
        AuctionEventKind::NewSlot { gbx } => put_new_slot(buf, 4, gbx),
        AuctionEventKind::RoundOpened { index_in_slot, deadline } => {
            put_round_opened(buf, 5, index_in_slot, Option::from(deadline).map(|d: Nanos| d.0));
        }
    }
}

pub(crate) fn transaction_signature_range(bytes: &[u8]) -> Option<Range<usize>> {
    let first_byte = *bytes.first()?;
    let (signature_start, signature_count) = match first_byte {
        // Legacy and v0 use a one-byte compact-u16 count followed by signatures.
        count if count != 0 && count & MESSAGE_VERSION_PREFIX == 0 => (1usize, usize::from(count)),
        // V1 starts with its version and signature count and stores signatures last.
        V1_PREFIX => (0usize, usize::from(*bytes.get(1)?)),
        _ => return None,
    };
    if signature_count == 0 {
        return None;
    }
    let signatures_len = signature_count.checked_mul(SIGNATURE_BYTES)?;
    if first_byte == V1_PREFIX {
        let start = bytes.len().checked_sub(signatures_len)?;
        (start >= 2).then_some(start..bytes.len())
    } else {
        let end = signature_start.checked_add(signatures_len)?;
        (end <= bytes.len()).then_some(signature_start..end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block_engine::proto::{Value, fields};

    /// The fields of `kind`'s `AuctionEvent` after the header, leader and slot.
    fn event_fields(kind: AuctionEventKind) -> Vec<(u32, Value<'static>)> {
        let mut buf = Vec::new();
        let leader = Address::new_from_array([7; 32]);
        encode_auction_event(&mut buf, &AuctionEvent { leader, slot: 42, kind });
        let fields: Vec<_> = fields(buf.leak()).map(Result::unwrap).collect();
        assert!(matches!(fields[0], (1, Value::Bytes(_))), "header first");
        assert_eq!(fields[1..3], [(2, Value::Bytes(&[7; 32])), (3, Value::Varint(42))]);
        fields[3..].to_vec()
    }

    #[test]
    fn auction_events_encode_as_the_searcher_proto() {
        let new_slot = |gbx| event_fields(AuctionEventKind::NewSlot { gbx });
        assert_eq!(new_slot(false), [(4, Value::Bytes(&[]))]);
        assert_eq!(new_slot(true), [(4, Value::Bytes(&[0x08, 1]))]);

        let kind = AuctionEventKind::RoundOpened {
            index_in_slot: 3,
            deadline: FfiOption::Some(Nanos(1_500_000_000_123)),
        };
        let [(5, Value::Bytes(round))] = event_fields(kind)[..] else { panic!("no RoundOpened") };
        let round: Vec<_> = fields(round).map(Result::unwrap).collect();
        assert_eq!(round[0], (1, Value::Varint(3)));
        let (2, Value::Bytes(deadline)) = round[1] else { panic!("no deadline") };
        let deadline: Vec<_> = fields(deadline).map(Result::unwrap).collect();
        assert_eq!(deadline, [(1, Value::Varint(1_500)), (2, Value::Varint(123))]);
        let tail = AuctionEventKind::RoundOpened { index_in_slot: 3, deadline: FfiOption::None };
        assert_eq!(event_fields(tail), [(5, Value::Bytes(&[0x08, 3]))]);
    }
}
