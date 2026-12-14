//! Preconfirmations: the transactions of each simulated mini-block
//! dispatched to a connector, sent after it as TXN\0 v4 UDP datagrams, and
//! SLOT v1 datagrams around each leader slot's TXN datagrams. The network
//! tile hands each dispatched mini-block's nodes and each slot status to the
//! block engine tile, which reads the transactions from the order store and
//! sends them, off the network tile's loop.

use std::{
    io, mem,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
    os::fd::{AsRawFd, RawFd},
    ptr,
};

use flux::type_hash_derive::TypeHash;
use gbx_types::{MiniBlockUuid, builder::wire_view::GraphView};
use solana_address::Address;
use tracing::{info, warn};

use crate::{
    config::PreconfDestination,
    order_store::{OrderHandle, OrderStore},
    permissions::PreconfDestinations,
};

const MAGIC: [u8; 4] = *b"TXN\0";
const VERSION: u8 = 4;
/// Magic, version, slot, transaction index, status, payload length,
/// fragment index and fragment count.
const HEADER_LEN: usize = 4 + 1 + 8 + 8 + 1 + 2 + 1 + 1;
const MAX_FRAGMENT_PAYLOAD: usize = 1232;
const MAX_FRAGMENTS: usize = 4;

const REVERT: u8 = 0;
const SUCCESS: u8 = 1;

const SLOT_STATUS_MAGIC: [u8; 4] = *b"SLOT";
const SLOT_STATUS_VERSION: u8 = 1;
/// Magic, version, slot and status.
const SLOT_STATUS_LEN: usize = 4 + 1 + 8 + 1;

const DATAGRAM_CAP: usize = HEADER_LEN + MAX_FRAGMENT_PAYLOAD;
/// Datagrams per `sendmmsg`.
const BATCH: usize = 256;
/// Holds a full `BATCH` with its `sk_buff` overhead; the kernel caps it at
/// `2 * net.core.wmem_max`.
const SEND_BUF: libc::c_int = 64 * 1024 * 1024;

/// Where sending a leader slot's TXN datagrams stands, not the validator's
/// bank: a slot's TXN datagrams follow its `BankCreated`, and none follow its
/// `BankFrozen`. Values and meanings match Helius's slot-status notifications:
/// <https://www.helius.dev/docs/pre-confirmations/preconf-subscribe#slot-status-notification-message-type-128>
#[derive(Clone, Copy, Debug, PartialEq, Eq, TypeHash)]
#[repr(u8)]
pub(crate) enum LeaderSlotStatus {
    BankCreated = 0,
    BankFrozen = 1,
}

#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) enum PreconfEvent {
    Node(PreconfNode),
    LeaderSlotStatus {
        slot: u64,
        #[type_hash(literal = "Address")]
        leader: Address,
        status: LeaderSlotStatus,
    },
}

/// A simulated mini-block's stored node, in dispatch order.
#[derive(Clone, Copy, Debug, TypeHash)]
#[repr(C)]
pub(crate) struct PreconfNode {
    pub(crate) slot: u64,
    pub(crate) uuid: MiniBlockUuid,
    pub(crate) handle: OrderHandle,
    /// Its first transaction's index in `slot`.
    pub(crate) first_index: u64,
    pub(crate) is_success: bool,
    /// The mini-block's last stored node: its datagrams go out with it.
    pub(crate) is_last: bool,
}

/// Numbers the transactions of dispatched mini-blocks through each slot, and
/// emits the simulated ones' nodes to preconfirm.
#[derive(Default)]
pub(crate) struct PreconfIndexer {
    slot: u64,
    /// The next transaction's index in `slot`.
    next_index: u64,
    /// The slot whose `BankCreated` was emitted last, until its `BankFrozen`.
    open_slot: Option<(u64, Address)>,
}

impl PreconfIndexer {
    /// `is_success` has one status per node; `None` for a static mini-block,
    /// whose transactions only take their positions. A simulated
    /// mini-block's nodes follow its slot's `BankCreated`, and the open
    /// slot's `BankFrozen` if it is another.
    pub(crate) fn on_dispatch(
        &mut self,
        leader: Address,
        graph: &GraphView<'_>,
        is_success: Option<&[u8]>,
        store: &OrderStore,
        mut emit: impl FnMut(PreconfEvent),
    ) {
        if graph.slot != self.slot {
            self.slot = graph.slot;
            self.next_index = 0;
        }
        let mut pending = None;
        for (i, node) in graph.nodes().enumerate() {
            let Some(entry) = store.entry(node.order_ref) else {
                continue;
            };
            let first_index = self.next_index;
            self.next_index += entry.handle.transaction_ends.len() as u64;
            let Some(is_success) = is_success else {
                continue;
            };
            let node = PreconfNode {
                slot: graph.slot,
                uuid: graph.uuid,
                handle: entry.handle,
                first_index,
                is_success: is_success[i] == 1,
                is_last: false,
            };
            match pending.replace(node) {
                Some(previous) => emit(PreconfEvent::Node(previous)),
                None => self.open_slot(graph.slot, leader, &mut emit),
            }
        }
        if let Some(last) = pending {
            emit(PreconfEvent::Node(PreconfNode { is_last: true, ..last }));
        }
    }

    /// Emits the open slot's `BankFrozen` if it is before `slot`: none of
    /// its mini-blocks are dispatched after this.
    pub(crate) fn end_slot_before(&mut self, slot: u64, mut emit: impl FnMut(PreconfEvent)) {
        if let Some((open, leader)) = self.open_slot &&
            open < slot
        {
            self.open_slot = None;
            emit(PreconfEvent::LeaderSlotStatus {
                slot: open,
                leader,
                status: LeaderSlotStatus::BankFrozen,
            });
        }
    }

    fn open_slot(&mut self, slot: u64, leader: Address, emit: &mut impl FnMut(PreconfEvent)) {
        if self.open_slot == Some((slot, leader)) {
            return;
        }
        if let Some((open, previous)) = self.open_slot {
            emit(PreconfEvent::LeaderSlotStatus {
                slot: open,
                leader: previous,
                status: LeaderSlotStatus::BankFrozen,
            });
        }
        self.open_slot = Some((slot, leader));
        emit(PreconfEvent::LeaderSlotStatus {
            slot,
            leader,
            status: LeaderSlotStatus::BankCreated,
        });
    }
}

pub(crate) struct Preconf {
    sockets: Vec<UdpSocket>,
    destinations: PreconfDestinations,
    /// Remember the slot and leader from `BankCreated` so we can look up
    /// destinations without repeating the leader in every `PreconfNode`.
    open_slot: Option<(u64, Address)>,
    batch: DatagramBatch,
}

struct DatagramBatch {
    /// The current mini-block's datagrams, `DATAGRAM_CAP` bytes apart.
    datagrams: Vec<u8>,
    /// Each datagram's length.
    lens: Vec<usize>,
    /// The current mini-block's transactions encoded.
    txs: usize,
    /// A `sendmmsg`'s iovecs and headers, one per datagram, kept across
    /// flushes.
    iovecs: Box<[libc::iovec; BATCH]>,
    msgs: Box<[libc::mmsghdr; BATCH]>,
}

// SAFETY: the raw pointers in `iovecs` and `msgs` are written right before
// each `sendmmsg` and only read by it, on the thread that owns the batch.
#[allow(clippy::non_send_fields_in_send_ty)]
unsafe impl Send for DatagramBatch {}

impl Preconf {
    pub(crate) fn new(addrs: &[PreconfDestination]) -> io::Result<Self> {
        let sockets = addrs.iter().map(|d| connect(d.addr)).collect::<io::Result<_>>()?;
        Ok(Self {
            sockets,
            destinations: PreconfDestinations::default(),
            open_slot: None,
            batch: DatagramBatch::new(),
        })
    }

    pub(crate) fn refresh(&mut self, destinations: PreconfDestinations) {
        self.destinations = destinations;
        if self.open_slot.is_some_and(|(_, leader)| !self.destinations.contains_key(&leader)) {
            self.batch.clear();
        }
    }

    /// Encodes `node`'s transactions, a bundle's in turn; with the
    /// mini-block's last node, sends them all. `read` returns the node's bytes,
    /// `None` if the store overwrote them. How many datagrams were dropped.
    pub(crate) fn on_node<'a>(
        &mut self,
        node: &PreconfNode,
        read: impl FnOnce() -> Option<&'a [u8]>,
    ) -> u64 {
        let Some((slot, leader)) = self.open_slot else { return 0 };
        if slot != node.slot {
            return 0;
        }
        let Some(indices) = self.destinations.get_mut(&leader) else { return 0 };
        if let Some(order) = read() {
            let status = if node.is_success { SUCCESS } else { REVERT };
            let mut start = 0;
            for (index, &end) in (node.first_index..).zip(&node.handle.transaction_ends) {
                self.batch.encode(node.slot, index, status, &order[start..end]);
                start = end;
            }
        }
        if !node.is_last {
            return 0;
        }
        let dropped = self.batch.flush(&self.sockets, indices);
        info!(
            slot = node.slot,
            uuid = ?node.uuid,
            txs = self.batch.txs,
            datagrams = self.batch.lens.len(),
            dropped,
            "preconfirmed mini-block"
        );
        self.batch.clear();
        dropped
    }

    /// Sends `slot`'s status to its authorized destinations. How many sends
    /// failed.
    pub(crate) fn on_slot_status(
        &mut self,
        slot: u64,
        leader: Address,
        status: LeaderSlotStatus,
    ) -> u64 {
        if status == LeaderSlotStatus::BankCreated {
            self.open_slot = Some((slot, leader));
            self.batch.clear();
        } else if self.open_slot == Some((slot, leader)) {
            self.open_slot = None;
        } else {
            return 0;
        }
        let Some(indices) = self.destinations.get(&leader) else { return 0 };
        let datagram = encode_slot_status(slot, status);
        let mut dropped = 0;
        for &i in indices {
            if let Err(err) = self.sockets[i].send(&datagram) {
                warn!(slot, ?status, %err, "failed to send leader slot status");
                dropped += 1;
            }
        }
        info!(slot, ?status, dropped, "sent leader slot status");
        dropped
    }
}

impl DatagramBatch {
    fn new() -> Self {
        // SAFETY: all-zero iovecs and message headers are valid and empty.
        let mut msgs: Box<[libc::mmsghdr; BATCH]> = Box::new(unsafe { mem::zeroed() });
        for msg in &mut *msgs {
            msg.msg_hdr.msg_iovlen = 1;
        }
        Self {
            datagrams: vec![0; BATCH * DATAGRAM_CAP],
            lens: Vec::with_capacity(BATCH),
            txs: 0,
            iovecs: Box::new(unsafe { mem::zeroed() }),
            msgs,
        }
    }

    fn clear(&mut self) {
        self.lens.clear();
        self.txs = 0;
    }

    /// Appends `tx`'s datagrams.
    fn encode(&mut self, slot: u64, index: u64, status: u8, tx: &[u8]) {
        let Some(frag_count) = fragment_count(tx.len()) else {
            warn!(slot, len = tx.len(), "transaction too large to preconfirm");
            return;
        };
        for frag_index in 0..frag_count {
            let start = self.lens.len() * DATAGRAM_CAP;
            if self.datagrams.len() < start + DATAGRAM_CAP {
                self.datagrams.resize(start + DATAGRAM_CAP, 0);
            }
            let len = encode_fragment(
                (&mut self.datagrams[start..start + DATAGRAM_CAP]).try_into().unwrap(),
                slot,
                index,
                status,
                tx,
                frag_index,
                frag_count,
            );
            self.lens.push(len);
        }
        self.txs += 1;
    }

    /// Sends the encoded datagrams to each active address, starting from the
    /// next one each mini-block so none is always last. How many were
    /// dropped, across them.
    fn flush(&mut self, sockets: &[UdpSocket], indices: &mut [usize]) -> u64 {
        let dropped = indices.iter().map(|&i| self.flush_to(sockets[i].as_raw_fd())).sum();
        indices.rotate_left(1);
        dropped
    }

    /// Sends the encoded datagrams on `fd`, up to `BATCH` per `sendmmsg`. How
    /// many were dropped.
    fn flush_to(&mut self, fd: RawFd) -> u64 {
        let mut dropped = 0;
        let mut next = 0;
        while next < self.lens.len() {
            let count = (self.lens.len() - next).min(BATCH);
            for i in 0..count {
                let start = (next + i) * DATAGRAM_CAP;
                self.iovecs[i] = libc::iovec {
                    iov_base: self.datagrams[start..].as_mut_ptr().cast(),
                    iov_len: self.lens[next + i],
                };
                self.msgs[i].msg_hdr.msg_iov = &raw mut self.iovecs[i];
            }
            // SAFETY: the first `count` headers each point at one iovec into
            // `self.datagrams`; both outlive the call.
            let sent = unsafe { libc::sendmmsg(fd, self.msgs.as_mut_ptr(), count as u32, 0) };
            if sent > 0 {
                next += sent as usize;
                continue;
            }
            if sent == 0 {
                dropped += 1;
                next += 1;
                continue;
            }
            match io::Error::last_os_error().raw_os_error() {
                // A full send buffer fails the rest too: drop them.
                Some(libc::EAGAIN | libc::ENOBUFS) => {
                    dropped += (self.lens.len() - next) as u64;
                    break;
                }
                Some(libc::EINTR) => {}
                // A failing datagram ends the call: drop it and go on after it.
                _ => {
                    dropped += 1;
                    next += 1;
                }
            }
        }
        dropped
    }
}

/// A non-blocking UDP socket connected to `addr`.
fn connect(addr: SocketAddr) -> io::Result<UdpSocket> {
    let local: SocketAddr = match addr {
        SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
    };
    let socket = UdpSocket::bind(local)?;
    // SAFETY: `SEND_BUF` is promoted to `'static` and its size is passed.
    let ret = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            ptr::from_ref(&SEND_BUF).cast(),
            mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if ret != 0 {
        return Err(io::Error::last_os_error());
    }
    let mut granted: libc::c_int = 0;
    let mut len = mem::size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: `granted` is an initialized `c_int` and `len` is its byte size.
    let ret = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            ptr::from_mut(&mut granted).cast(),
            ptr::from_mut(&mut len),
        )
    };
    // Linux reports double the granted size.
    if ret == 0 && i64::from(granted) < 2 * i64::from(SEND_BUF) {
        warn!(
            %addr,
            requested = SEND_BUF,
            granted_doubled = granted,
            "preconf UDP send buffer clamped; raise net.core.wmem_max",
        );
    }
    socket.connect(addr)?;
    socket.set_nonblocking(true)?;
    Ok(socket)
}

/// Fragments a `len`-byte transaction needs; `None` past `MAX_FRAGMENTS`.
fn fragment_count(len: usize) -> Option<u8> {
    let count = len.div_ceil(MAX_FRAGMENT_PAYLOAD).max(1);
    (count <= MAX_FRAGMENTS).then_some(count as u8)
}

/// Writes `tx`'s `frag_index` fragment's datagram into `buf`. Its length.
fn encode_fragment(
    buf: &mut [u8; HEADER_LEN + MAX_FRAGMENT_PAYLOAD],
    slot: u64,
    index: u64,
    status: u8,
    tx: &[u8],
    frag_index: u8,
    frag_count: u8,
) -> usize {
    let start = usize::from(frag_index) * MAX_FRAGMENT_PAYLOAD;
    let payload = &tx[start..(start + MAX_FRAGMENT_PAYLOAD).min(tx.len())];
    let header = [
        &MAGIC[..],
        &[VERSION],
        &slot.to_le_bytes(),
        &index.to_le_bytes(),
        &[status],
        &(payload.len() as u16).to_le_bytes(),
        &[frag_index, frag_count],
    ];
    let mut len = 0;
    for part in header.into_iter().chain([payload]) {
        buf[len..len + part.len()].copy_from_slice(part);
        len += part.len();
    }
    len
}

fn encode_slot_status(slot: u64, status: LeaderSlotStatus) -> [u8; SLOT_STATUS_LEN] {
    let mut datagram = [0; SLOT_STATUS_LEN];
    datagram[..4].copy_from_slice(&SLOT_STATUS_MAGIC);
    datagram[4] = SLOT_STATUS_VERSION;
    datagram[5..13].copy_from_slice(&slot.to_le_bytes());
    datagram[13] = status as u8;
    datagram
}

#[cfg(test)]
mod tests {
    use flux::utils::ArrayVec;
    use gbx_types::{
        BundleId, MiniBlockUuid, SigPrefix,
        builder::wire_view::OrdersView,
        wire::{
            BuilderOriginatedOrders, CsrNode, NodeOrderRef, WireMiniBlockGraph, WireSharableBundle,
            WireSharableTx,
        },
    };

    use super::*;

    fn authorized(addrs: [SocketAddr; 2]) -> Preconf {
        let destinations = [
            PreconfDestination { addr: addrs[0], distributor_id: "north".parse().unwrap() },
            PreconfDestination { addr: addrs[1], distributor_id: "south".parse().unwrap() },
        ];
        let mut preconf = Preconf::new(&destinations).unwrap();
        preconf.refresh(std::iter::once((Address::default(), vec![0, 1])).collect());
        preconf
    }

    /// Transactions go out to every address in node order, a bundle's in
    /// turn, indexed on through the slot and from 0 in the next, with their
    /// node's status.
    #[test]
    fn sends_in_node_order() {
        let (socket, other) =
            (UdpSocket::bind("127.0.0.1:0").unwrap(), UdpSocket::bind("127.0.0.1:0").unwrap());
        let addrs = [socket.local_addr().unwrap(), other.local_addr().unwrap()];
        let mut preconf = authorized(addrs);

        // A signature count, then the first signature: the tx's prefix is `[1;
        // 16]`.
        let (tx, bundle_tx_a, bundle_tx_b) = ([1; 17], [2; 18], [3; 17]);
        let bundle_id = BundleId([7; 32]);
        let mut bundle_txs = ArrayVec::new();
        bundle_txs.push(WireSharableTx { tx_bytes: &bundle_tx_a });
        bundle_txs.push(WireSharableTx { tx_bytes: &bundle_tx_b });
        let orders = wincode::serialize(&BuilderOriginatedOrders {
            txs: vec![WireSharableTx { tx_bytes: &tx }],
            bundles: vec![WireSharableBundle { ext_uuid: bundle_id, txs: bundle_txs }],
        })
        .unwrap();
        let mut store = OrderStore::new(1 << 12);
        store.insert_orders(&OrdersView::parse(&orders).unwrap()).unwrap();

        let graph = |slot| {
            wincode::serialize(&WireMiniBlockGraph {
                slot,
                index_in_slot: 0,
                uuid: MiniBlockUuid::new(),
                row_offsets: vec![0, 0, 0],
                col_indices: vec![],
                // The bundle first: node order, not the orders' order.
                nodes: vec![
                    CsrNode { order_ref: NodeOrderRef::Bundle { id: bundle_id }, depth: 1 },
                    CsrNode {
                        order_ref: NodeOrderRef::Tx { sig: SigPrefix([1; SigPrefix::LEN]) },
                        depth: 1,
                    },
                ],
            })
            .unwrap()
        };
        let recv_on = |socket: &UdpSocket, count| {
            let mut buf = [0; HEADER_LEN + MAX_FRAGMENT_PAYLOAD];
            (0..count)
                .map(|_| {
                    let len = socket.recv(&mut buf).unwrap();
                    let index = u64::from_le_bytes(buf[13..21].try_into().unwrap());
                    (index, buf[21], buf[HEADER_LEN..len].to_vec())
                })
                .collect::<Vec<_>>()
        };
        // Both addresses get the same datagrams.
        let recv = |count| {
            let received = recv_on(&socket, count);
            assert_eq!(recv_on(&other, count), received);
            received
        };

        // A slot status, as `(slot, status)`; both addresses get the same.
        let recv_status = || {
            let statuses = [&socket, &other].map(|socket| {
                let mut buf = [0; SLOT_STATUS_LEN + 1];
                assert_eq!(socket.recv(&mut buf).unwrap(), SLOT_STATUS_LEN);
                assert_eq!(&buf[..5], b"SLOT\x01");
                (u64::from_le_bytes(buf[5..13].try_into().unwrap()), buf[13])
            });
            assert_eq!(statuses[0], statuses[1]);
            statuses[0]
        };
        let (created, frozen) =
            (LeaderSlotStatus::BankCreated as u8, LeaderSlotStatus::BankFrozen as u8);

        let dispatch = |indexer: &mut PreconfIndexer, graph: &[u8], is_success: Option<&[u8]>| {
            let mut events = Vec::new();
            let view = GraphView::parse(graph).unwrap();
            indexer.on_dispatch(Address::default(), &view, is_success, &store, |event| {
                events.push(event);
            });
            // One per stored node of a simulated mini-block, only the last
            // flagged; none for a static one.
            let flags = events
                .iter()
                .filter_map(|event| match event {
                    PreconfEvent::Node(node) => Some(node.is_last),
                    PreconfEvent::LeaderSlotStatus { .. } => None,
                })
                .collect::<Vec<_>>();
            assert_eq!(flags, if is_success.is_some() { &[false, true][..] } else { &[] });
            events
        };
        // As the block engine tile sends them. How many datagrams were dropped.
        let mut deliver = |events: Vec<PreconfEvent>| -> u64 {
            events
                .into_iter()
                .map(|event| match event {
                    PreconfEvent::Node(node) => preconf.on_node(&node, || store.get(node.handle)),
                    PreconfEvent::LeaderSlotStatus { slot, leader, status } => {
                        preconf.on_slot_status(slot, leader, status)
                    }
                })
                .sum()
        };

        let mut indexer = PreconfIndexer::default();
        let (slot_5, slot_6) = (graph(5), graph(6));
        assert_eq!(deliver(dispatch(&mut indexer, &slot_5, Some(&[1, 0]))), 0);
        assert_eq!(recv_status(), (5, created));
        assert_eq!(recv(3), [
            (0, SUCCESS, bundle_tx_a.to_vec()),
            (1, SUCCESS, bundle_tx_b.to_vec()),
            (2, REVERT, tx.to_vec()),
        ]);
        // A static mini-block sends nothing but takes its positions.
        assert!(dispatch(&mut indexer, &slot_5, None).is_empty());
        deliver(dispatch(&mut indexer, &slot_5, Some(&[1, 1])));
        let indices = recv(3).into_iter().map(|(index, status, _)| (index, status));
        assert_eq!(indices.collect::<Vec<_>>(), [(6, SUCCESS), (7, SUCCESS), (8, SUCCESS)]);
        // The next slot's first mini-block ends the open slot.
        deliver(dispatch(&mut indexer, &slot_6, Some(&[1, 1])));
        assert_eq!([recv_status(), recv_status()], [(5, frozen), (6, created)]);
        assert_eq!(recv(3)[0].0, 0);

        let mut ended = Vec::new();
        indexer.end_slot_before(6, |event| ended.push(event));
        assert!(ended.is_empty());
        indexer.end_slot_before(7, |event| ended.push(event));
        deliver(ended);
        assert_eq!(recv_status(), (6, frozen));
    }

    /// Each mini-block starts from the next address.
    #[test]
    fn rotates_first_address() {
        let addrs = ["127.0.0.1:1".parse().unwrap(), "127.0.0.1:2".parse().unwrap()];
        let mut preconf = authorized(addrs);
        preconf.on_slot_status(1, Address::default(), LeaderSlotStatus::BankCreated);
        for expected in [addrs[0], addrs[1], addrs[0]] {
            let indices = preconf.destinations.get_mut(&Address::default()).unwrap();
            assert_eq!(preconf.sockets[indices[0]].peer_addr().unwrap(), expected);
            preconf.batch.flush(&preconf.sockets, indices);
        }
    }

    #[test]
    fn encodes_txn_v4_fragments() {
        let mut buf = [0; HEADER_LEN + MAX_FRAGMENT_PAYLOAD];

        let len = encode_fragment(&mut buf, 7, 3, SUCCESS, &[9; 10], 0, 1);
        let mut expected = b"TXN\0\x04".to_vec();
        expected.extend_from_slice(&7u64.to_le_bytes());
        expected.extend_from_slice(&3u64.to_le_bytes());
        expected.extend_from_slice(&[SUCCESS, 10, 0, 0, 1]);
        expected.extend_from_slice(&[9; 10]);
        assert_eq!(&buf[..len], expected);

        let tx: Vec<u8> = (0..=MAX_FRAGMENT_PAYLOAD).map(|i| i as u8).collect();
        assert_eq!(fragment_count(tx.len()), Some(2));
        let len = encode_fragment(&mut buf, 7, 3, REVERT, &tx, 1, 2);
        assert_eq!(&buf[HEADER_LEN - 5..HEADER_LEN], &[REVERT, 1, 0, 1, 2]);
        assert_eq!(&buf[HEADER_LEN..len], &tx[MAX_FRAGMENT_PAYLOAD..]);

        assert_eq!(fragment_count(MAX_FRAGMENTS * MAX_FRAGMENT_PAYLOAD), Some(4));
        assert_eq!(fragment_count(MAX_FRAGMENTS * MAX_FRAGMENT_PAYLOAD + 1), None);
    }

    #[test]
    fn encodes_slot_v1() {
        let mut expected = b"SLOT\x01".to_vec();
        expected.extend_from_slice(&7u64.to_le_bytes());
        expected.push(1);
        assert_eq!(encode_slot_status(7, LeaderSlotStatus::BankFrozen)[..], expected);
        assert_eq!(encode_slot_status(7, LeaderSlotStatus::BankCreated)[13], 0);
    }
}
