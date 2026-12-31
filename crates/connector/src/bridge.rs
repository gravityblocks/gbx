use std::{
    collections::VecDeque,
    num::NonZeroUsize,
    sync::atomic::{AtomicUsize, Ordering},
};

use agave_scheduler_bindings::{
    LEADER_READY, LEADER_STARTING, MAX_TRANSACTIONS_PER_MESSAGE, PackToExecutionWorkerMessage,
    ProgressMessage as AgaveProgressMessage, SharableTransactionBatchRegion,
    SharableTransactionRegion, TpuToPackMessage, tpu_message_flags,
};
use agave_scheduler_handshake::ClientWorkerSession;
use flux::{
    timing::{Duration, IngestionTime, Instant, Nanos, Repeater},
    utils::{ArrayVec, safe_assert, safe_assert_eq},
};
use gbx_types::{
    BundleId, ExecutionResult, LeaderState, MiniBlockUuid, NotIncludedReason, SigPrefix,
    SlotProgress,
    consts::MAX_TXS_PER_MESSAGE,
    order::{BundleOffset, TxBytesOffset},
    wire::{
        BUNDLE_EXECUTION_FLAGS, BatchExecutionResult, BatchOrders, NodeOrderRef, SlotNum,
        WireMiniBlockGraph,
    },
};
use rts_alloc::Allocator;
use rustc_hash::{FxBuildHasher, FxHashMap};
use shaq::spsc::Consumer;
use solana_address::Address;
use solana_transaction::versioned::VersionedTransaction;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use crate::{
    StopCodes,
    bundle::{CrankTrigger, PrevTipConfig},
    cache::StateCache,
    config::{ClientVariant, LEADER_WINDOW_SLOTS},
    dispatch::{Dag, MAX_INFLIGHT_PER_WORKER, PendingBatch, ValidatedGraph},
    metrics,
    network::{NetworkTile, RelayEvent},
    progress::ConnectorProgressTracker,
    schedule_check::ScheduleCheck,
    stats::{Lap, LoopStats},
    worker_to_pack::{BatchId, ExecutionMsg},
};

/// Bound fanout dedup state while the connector is not scheduling.
const INACTIVE_DEDUP_WINDOW_SLOTS: u64 = 8;
const MAX_TX_FREES_PER_LOOP: usize = 256;

struct AgaveWorkers {
    workers: Vec<ClientWorkerSession>,
    last_sent: Vec<Instant>,

    slow_worker_dur: Duration,
    ping_dur: Duration,

    thread_inflight: Vec<u8>,
}

impl AgaveWorkers {
    fn new(workers: Vec<ClientWorkerSession>) -> Self {
        let num_workers = workers.len();
        Self {
            last_sent: vec![Instant::now(); workers.len()],
            workers,

            slow_worker_dur: Duration::from_micros(50),
            ping_dur: Duration::from_micros(500),

            thread_inflight: vec![0; num_workers],
        }
    }

    fn send_worker_message(&mut self, i: usize, msg: PackToExecutionWorkerMessage) {
        let worker = &mut self.workers[i];
        let start = Instant::now();

        worker.pack_to_worker.try_write(msg).expect("failed sending check request");
        let now = Instant::now();
        self.last_sent[i] = now;

        let el = now.saturating_sub(start);
        if el > self.slow_worker_dur {
            warn!(%el, worker = i, "slow worker send");
        }
    }

    fn maybe_ping(&mut self) {
        for (i, ping) in self.last_sent.iter_mut().enumerate() {
            // A worker with a batch in flight is already awake; pinging it
            // only queues responses behind the batch.
            if self.thread_inflight[i] == 0 && ping.elapsed() > self.ping_dur {
                // this will fail immediately in the agave and worker and
                // trigger a
                // WorkerToPackError::Invalid
                let msg = PackToExecutionWorkerMessage {
                    flags: 0,
                    max_working_slot: 0,
                    batch: SharableTransactionBatchRegion {
                        num_transactions: 0,
                        transactions_offset: 0,
                    },
                };
                let worker = &mut self.workers[i];
                let start = Instant::now();

                worker.pack_to_worker.try_write(msg).expect("failed sending check request");
                let now = Instant::now();
                *ping = now;

                let el = now.saturating_sub(start);
                if el > self.slow_worker_dur {
                    warn!(%el, worker = i, "slow worker ping");
                }
            }
        }
    }

    fn len(&self) -> usize {
        self.workers.len()
    }
}

pub struct ConnectorTile<'a> {
    network: &'a mut NetworkTile,
    pending_relay_events: VecDeque<RelayEvent>,
    tpu_to_pack: Consumer<TpuToPackMessage>,
    progress_tracker: Consumer<AgaveProgressMessage>,
    last_slot_seen: SlotNum,
    workers: AgaveWorkers,
    slot_info: ConnectorProgressTracker,
    cache: StateCache,
    allocator: Allocator,
    slot_duration_override_ms: Option<[u64; LEADER_WINDOW_SLOTS]>,
    client_variant: ClientVariant,
    last_progress: Instant,
    valid_schedule: usize,
    /// Failsafe if the leadership ends on a missed schedule.
    schedule_check: ScheduleCheck,

    dag: Dag,
    pending_scheduled: FxHashMap<BatchId, PendingBatch>,
    pending_graph: VecDeque<(Nanos, ValidatedGraph)>,

    // jito
    connector_crank_enabled: bool,
    cranked_this_leader: bool,
    tx_buffer: Vec<u8>,
    crank_bundle_rx: &'a mut mpsc::Receiver<VersionedTransaction>,
    crank_trigger_tx: mpsc::Sender<CrankTrigger>,
    /// Waiting for execution of the crank bundle
    pending_jito: Option<(BatchId, Instant)>,
    /// Latest crank bundle ready to send
    crank_bundle: Option<BundleOffset>,
    inflight_crank_req: Option<Instant>,
    last_crank_attempt: Instant,
    prev_tip_config: Option<PrevTipConfig>,
    stats: LoopStats,
    stats_repeater: Repeater,
}

impl<'a> ConnectorTile<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        network: &'a mut NetworkTile,
        tpu_to_pack: Consumer<TpuToPackMessage>,
        progress_tracker: Consumer<AgaveProgressMessage>,
        workers: Vec<ClientWorkerSession>,
        connector_crank_enabled: bool,
        crank_bundle_rx: &'a mut mpsc::Receiver<VersionedTransaction>,
        crank_trigger_tx: mpsc::Sender<CrankTrigger>,
        allocator: Allocator,
        slot_duration_override_ms: Option<[u64; LEADER_WINDOW_SLOTS]>,
        client_variant: ClientVariant,
    ) -> Self {
        Self {
            network,
            pending_relay_events: VecDeque::with_capacity(16),
            tpu_to_pack,
            progress_tracker,
            last_slot_seen: 0,
            workers: AgaveWorkers::new(workers),
            slot_info: ConnectorProgressTracker::default(),
            cache: StateCache::new(),

            allocator,
            slot_duration_override_ms,
            client_variant,
            last_progress: Instant::now(),
            valid_schedule: 0,
            schedule_check: ScheduleCheck::default(),

            dag: Dag::new(),
            pending_scheduled: FxHashMap::with_capacity_and_hasher(1024, FxBuildHasher),
            pending_graph: VecDeque::with_capacity(10),

            connector_crank_enabled,
            cranked_this_leader: false,
            tx_buffer: Vec::with_capacity(4096),
            crank_bundle_rx,
            crank_trigger_tx,
            pending_jito: None,
            crank_bundle: None,
            inflight_crank_req: None,
            last_crank_attempt: Instant::now(),
            prev_tip_config: None,
            stats: LoopStats::default(),
            stats_repeater: Repeater::every(Duration::from_secs(10)),
        }
    }

    pub fn run(mut self, stop: &AtomicUsize) {
        let mut last_loop = Instant::now();
        while stop.load(Ordering::Relaxed) == StopCodes::CONTINUE as usize {
            let now = Instant::now();
            self.stats.loop_gap = self.stats.loop_gap.max(now.saturating_sub(last_loop));
            last_loop = now;
            let mut lap = Lap::new(now);

            self.handle_progress_message();
            lap.record(&mut self.stats.progress);
            self.handle_tpu();
            lap.record(&mut self.stats.tpu);
            self.handle_workers_messages();
            lap.record(&mut self.stats.workers);

            if matches!(self.slot_info.leader_state, LeaderState::Warmup | LeaderState::Sequencing)
            {
                self.workers.maybe_ping();
            }
            lap.record(&mut self.stats.ping);

            self.recv_crank_bundle();
            self.maybe_crank();
            lap.record(&mut self.stats.crank);

            if let Some(code) = self.network.loop_body(
                &self.allocator,
                &self.slot_info,
                &mut self.cache,
                &mut self.pending_relay_events,
            ) {
                StopCodes::request(stop, code);
                break;
            }
            lap.record(&mut self.stats.network);

            self.handle_relay_events();
            lap.record(&mut self.stats.relay_events);

            if self.slot_info.leader_state == LeaderState::Sequencing {
                self.dispatch();
            }
            lap.record(&mut self.stats.dispatch);

            self.network.flush_relay(&self.allocator);
            lap.record(&mut self.stats.flush);

            self.cache.free_retired(&self.allocator, MAX_TX_FREES_PER_LOOP);
            lap.record(&mut self.stats.cleanup);

            if self.stats_repeater.fired() {
                let shmem_outstanding_bytes = self.allocator.outstanding_allocation_bytes();
                metrics::SHMEM_OUTSTANDING_BYTES.set(shmem_outstanding_bytes as i64);
                let udp = self.network.take_udp_stats();
                let stats = std::mem::take(&mut self.stats).to_wire(shmem_outstanding_bytes, &udp);
                info!(slot = self.slot_info.current_slot, "connector loop stats: {stats}");
                self.network.send_stats(stats);
            }

            self.check_progress(stop);
        }
        metrics::READY.set(0);
    }

    fn handle_relay_events(&mut self) {
        while let Some(event) = self.pending_relay_events.pop_front() {
            match event {
                RelayEvent::MiniBlockGraph { received_at, graph } => {
                    self.ingest_graph(received_at, graph);
                }
                RelayEvent::RejectedMiniBlockGraph { received_at, graph, reason } => {
                    self.reject_graph(received_at, &graph, reason);
                }
                RelayEvent::PreviousTipReceiver { slot, tip_receiver, block_builder } => {
                    self.handle_previous_tip_receiver(slot, tip_receiver, block_builder);
                }
            }
        }
    }

    /// Here we receive raw packets from TPU, after sigverify. The deduper there
    /// is probabilistic + resets periodically so it is possible we receive
    /// duplicates here
    fn handle_tpu(&mut self) {
        const TPU_DRAIN_BUDGET_US: u64 = 250;
        const TPU_READ_BATCH: NonZeroUsize = NonZeroUsize::new(64).unwrap();

        let start = IngestionTime::now();
        let budget = Duration::from_micros(TPU_DRAIN_BUDGET_US);
        let retain_for_scheduling = self.slot_info.retain_for_scheduling();

        loop {
            let elapsed = start.internal().elapsed();
            if elapsed >= budget {
                break;
            }
            let Some(batch) = self.tpu_to_pack.try_reserve_read_batch(TPU_READ_BATCH) else {
                break;
            };
            let received_at = start.real() + Nanos::from(elapsed);
            for msg in batch {
                let tx_offset =
                    TxBytesOffset::new(msg.transaction.offset, msg.transaction.length as usize);

                if !retain_for_scheduling && msg.flags & tpu_message_flags::IS_SIMPLE_VOTE != 0 {
                    tx_offset.free(&self.allocator);
                    continue;
                }

                // SAFETY: `tx_offset` refers to the live allocation received
                // from Agave.
                let Some(sig_prefix) =
                    (unsafe { SigPrefix::try_from_allocator(tx_offset, &self.allocator) })
                else {
                    tx_offset.free(&self.allocator);
                    continue;
                };
                if !self.network.dedup_transaction(sig_prefix) {
                    tx_offset.free(&self.allocator);
                    continue;
                }

                if retain_for_scheduling && !self.cache.new_tx(sig_prefix, tx_offset) {
                    continue;
                }

                self.network.queue_tpu_transaction(
                    tx_offset,
                    received_at,
                    msg.src_addr,
                    retain_for_scheduling,
                );
            }
        }
    }

    /// Here we are get memory created in agave: `ExecutionResponseRegion`,
    /// and the `SharableTransactionBatchRegion`
    fn handle_workers_messages(&mut self) {
        for worker in &mut self.workers.workers {
            while let Some(batch) = worker.worker_to_pack.try_reserve_read_batch(NonZeroUsize::MAX)
            {
                for msg in batch {
                    let Some(exec) = ExecutionMsg::try_decode(&msg, &self.allocator) else {
                        continue;
                    };

                    let res_received_at = Nanos::now();

                    let batch_id = exec.id();

                    let results = exec.iter_results().collect::<ArrayVec<_, MAX_TXS_PER_MESSAGE>>();

                    if let Some((wait_hash, sent_at)) = &self.pending_jito &&
                        *wait_hash == batch_id
                    {
                        // crank bundle executed
                        if results.iter().all(|r| matches!(r, ExecutionResult::Included { .. })) {
                            info!(
                                time =% sent_at.elapsed(),
                                "crank bundle was successful, processing bundles for this slot"
                            );
                            self.cranked_this_leader = true;
                            self.crank_bundle = None;
                            self.network.send_ready_for_tips(self.slot_info.current_slot);
                        } else if results.iter().any(|r| {
                            matches!(
                                r,
                                ExecutionResult::NotIncluded(
                                    NotIncludedReason::INSTRUCTION_ERROR |
                                        NotIncludedReason::SANITIZE_FAILURE
                                )
                            )
                        }) {
                            info!(
                                time =% sent_at.elapsed(),
                                ?results,
                                "crank bundle hit an instruction error (a validator likely cranked first), ready for tips"
                            );
                            self.cranked_this_leader = true;
                            self.crank_bundle = None;
                            self.network.send_ready_for_tips(self.slot_info.current_slot);
                        } else {
                            info!(
                                time =% sent_at.elapsed(),
                                ?results,
                                "crank bundle failed, will retry"
                            );
                        }
                        self.pending_jito = None;
                        self.workers.thread_inflight[0] =
                            self.workers.thread_inflight[0].saturating_sub(1);
                    } else if let Some(pending) = self.pending_scheduled.remove(&batch_id) {
                        let w = pending.worker as usize;
                        self.workers.thread_inflight[w] =
                            self.workers.thread_inflight[w].saturating_sub(1);

                        // Ignore results for a since-cleared or superseded
                        // graph.
                        if self.dag.owns(pending.node, pending.graph_id) {
                            let has_other_in_flight =
                                !self.pending_scheduled.is_empty() || self.pending_jito.is_some();
                            self.dag.apply_results(
                                pending.node,
                                results.as_ref(),
                                has_other_in_flight,
                            );
                        }

                        let result = BatchExecutionResult {
                            slot: pending.graph_id.0,
                            mini_block_uuid: pending.graph_id.1,
                            orders: pending.orders,
                            results,
                            batch_received_at: pending.received_at,
                            forwarded_at: pending.forwarded_at,
                            res_received_at,
                            worker: pending.worker,
                        };
                        self.network.queue_execution_result(&result);
                    } else {
                        debug!("missing batch for offsets after end of leadership");
                        safe_assert_eq!(self.slot_info.leader_state, LeaderState::Inactive);
                    }

                    exec.free(&self.allocator);
                }
            }
        }
    }

    fn handle_progress_message(&mut self) {
        while let Some(agave_progress) = self.progress_tracker.try_read() {
            self.last_progress = Instant::now();
            metrics::record_agave_progress();
            // If we're in a leader slot, without a working bank, for all
            // intents and purposes, we're not in a leader slot.
            if self.slot_info.current_slot == agave_progress.current_slot ||
                agave_progress.leader_state == LEADER_STARTING
            {
                continue;
            }
            // Without a bank, Alpenglow agave extrapolates the slot from a
            // clock votor re-anchors on every ParentReady, including ones for
            // already-finalized mid-window slots, so it steps back by one.
            if agave_progress.leader_state != LEADER_READY &&
                agave_progress.current_slot < self.slot_info.current_slot
            {
                continue;
            }
            let slot_num_backwards = if self.slot_info.current_slot > agave_progress.current_slot {
                warn!(
                    ?agave_progress,
                    current_slot = self.slot_info.current_slot,
                    "agave progress message slot going backward, likely after a long previous slot"
                );
                true
            } else {
                false
            };

            let client_adjustment_ms = if self.client_variant == ClientVariant::Agave {
                if cfg!(feature = "test_validator") { 25 } else { -40 }
            } else {
                0
            };
            let slot_duration_override_ms = self.slot_duration_override_ms.map(|durations| {
                durations[(agave_progress.current_slot % LEADER_WINDOW_SLOTS as u64) as usize]
                    .saturating_add_signed(client_adjustment_ms)
            });
            let progress =
                SlotProgress::from_agave_progress(agave_progress, slot_duration_override_ms);

            #[cfg(feature = "test_validator")]
            let progress = {
                use gbx_types::{NextLeaderRange, ffi_safety::FfiOption};
                const CYCLE_LENGTH: u64 = 12;
                const LEADER_SLOTS: u64 = 4;
                // Cycles on-off leadership for test-validator
                let current_slot = progress.slot_num;
                let cycle = current_slot / CYCLE_LENGTH;
                let pos_in_cycle = current_slot % CYCLE_LENGTH;

                let leader_cycle = if pos_in_cycle < LEADER_SLOTS { cycle } else { cycle + 1 };
                let leader_start = leader_cycle * CYCLE_LENGTH;
                let leader_end = leader_start + LEADER_SLOTS - 1;

                SlotProgress {
                    next_leadership: FfiOption::Some(NextLeaderRange {
                        start: leader_start,
                        end: leader_end,
                    }),
                    ..progress
                }
            };

            // We don't perform 0-scheduled check both if we've just moved
            // backwards, and also if we've just moved forwards
            // after moving backwards.
            let sent_orders = self.network.take_sent_orders();
            if self.slot_info.leader_state == LeaderState::Sequencing &&
                (self.last_slot_seen < agave_progress.current_slot || 0 < self.valid_schedule) &&
                self.schedule_check.end_slot(
                    self.slot_info.expected_end,
                    sent_orders,
                    self.valid_schedule,
                )
            {
                // was supposed to be sequencing but did not receive anything.
                // Leadership is lost anyway, so keep going until it ends.
                error!(
                    slot = self.slot_info.current_slot,
                    "nothing scheduled for slot, triggering failsafe at end of leadership unless a later slot schedules!"
                );
            }

            if !slot_num_backwards && self.pending_jito.take().is_some() {
                warn!("crank bundle execution result never arrived");
                self.workers.thread_inflight[0] = self.workers.thread_inflight[0].saturating_sub(1);
            }

            self.last_slot_seen = self.last_slot_seen.max(agave_progress.current_slot);
            self.valid_schedule = 0;

            let prev_slot = self.slot_info.current_slot;
            let prev_state = self.slot_info.leader_state;
            let was_retaining = self.slot_info.retain_for_scheduling();
            let exited = self.slot_info.update(progress);
            let is_retaining = self.slot_info.retain_for_scheduling();

            if agave_progress.leader_range_end < agave_progress.current_slot &&
                matches!(prev_state, LeaderState::Warmup | LeaderState::Sequencing)
            {
                warn!(
                    slot = agave_progress.current_slot,
                    stale_start = agave_progress.next_leader_slot,
                    stale_end = agave_progress.leader_range_end,
                    ?prev_state,
                    "agave still reports an already-ended leader window, likely skipped; ignoring it"
                );
            }

            if self.slot_info.leader_state != LeaderState::Sequencing {
                let has_late_order = self.schedule_check.has_carried_order;
                if self.schedule_check.end_leadership() {
                    let msg = format!(
                        "leadership ended at slot {} with unscheduled slots, triggering failsafe and exiting!",
                        self.slot_info.current_slot
                    );
                    error!("{msg}");

                    #[cfg(not(feature = "test_validator"))]
                    {
                        use crate::Failsafe;
                        Failsafe::write_no_schedule();
                        panic!("{msg}");
                    }
                } else if has_late_order {
                    warn!(
                        slot = prev_slot,
                        "leadership ended with a late order unscheduled, not counting it towards the failsafe"
                    );
                }
            }

            // Off-window orders must not suppress retention when its window
            // begins.
            let started_retaining = !was_retaining && is_retaining;
            let rotated_inactive_window = self.slot_info.leader_state == LeaderState::Inactive &&
                prev_slot / INACTIVE_DEDUP_WINDOW_SLOTS !=
                    self.slot_info.current_slot / INACTIVE_DEDUP_WINDOW_SLOTS;
            if started_retaining || (rotated_inactive_window && !exited) {
                self.network.clear_block_engine_dedup();
            }

            // Progress must reach the relay before results from the old slot
            // and any ReadyForTips notification for the new slot.
            self.network.send_progress(progress, exited);

            // Each slot is an independent graph. In-flight batches keep
            // draining; their stale graph_id keeps them off the next dag.
            self.reject_undispatched();
            self.dag.on_new_slot();

            // slot number is not monotonic, so Warmup -> Inactive -> Warmup is
            // possible in case we sent some orders during the first
            // Warmup, we don't want to clear them here
            if exited && prev_state != LeaderState::Warmup {
                info!("exiting from leadership state");
                self.network.drop_retained_relay_orders();
                self.cache.clear();
                self.pending_scheduled.clear();
                self.workers.thread_inflight.fill(0);
            }

            match self.slot_info.leader_state {
                LeaderState::Inactive => {
                    info!(slot = self.slot_info.current_slot, "new slot (not active)");
                    self.cranked_this_leader = false;
                    self.crank_bundle = None;
                    self.inflight_crank_req = None;
                    self.prev_tip_config = None;
                }
                LeaderState::Warmup => {
                    info!(slot = self.slot_info.current_slot, "new slot (warming up)");
                }
                LeaderState::Cooldown(x) => {
                    info!(
                        slot = self.slot_info.current_slot,
                        cooldown_start = x,
                        "new slot (cooling down)"
                    );
                    self.cranked_this_leader = false;
                    self.crank_bundle = None;
                    self.inflight_crank_req = None;
                    self.prev_tip_config = None;
                }
                LeaderState::Sequencing => {
                    info!(slot = self.slot_info.current_slot, "new slot (sequencing)");
                    if self.cranked_this_leader || !self.connector_crank_enabled {
                        self.network.send_ready_for_tips(self.slot_info.current_slot);
                        info!(from_first_progress =% self.slot_info.first_progress_observed_at.elapsed(), "no crank bundle needed for this slot");
                    } else if self.crank_bundle.is_some() {
                        self.send_crank_bundle();
                    } else {
                        warn!(
                            slot = self.slot_info.current_slot,
                            "still waiting to receive crank bundle!"
                        );
                    }
                }
            }
        }
    }

    fn ingest_graph(&mut self, received_at: Nanos, graph: ValidatedGraph) {
        self.pending_graph.push_back((received_at, graph));
        self.load_pending();
    }

    /// Loads queued graphs once the dag drains; linked graphs of the loaded
    /// slot extend it right away. Keeps arrival order.
    fn load_pending(&mut self) {
        while let Some((received_at, graph)) = self.pending_graph.front() {
            if self.dag.is_empty() {
                self.dag.load(*received_at, graph);
            } else if self.dag.extends(graph) {
                self.dag.append(*received_at, graph);
            } else {
                return;
            }
            self.pending_graph.pop_front();
        }
    }

    fn reject_graph(
        &mut self,
        received_at: Nanos,
        graph: &WireMiniBlockGraph,
        reason: NotIncludedReason,
    ) {
        warn!(
            graph_slot = graph.slot,
            current_slot = self.slot_info.current_slot,
            leader_state = ?self.slot_info.leader_state,
            ?reason,
            "rejecting mini-block graph"
        );
        for node in &graph.nodes {
            self.reject_order_ref(node.order_ref, reason, (graph.slot, graph.uuid), received_at);
        }
    }

    fn dispatch(&mut self) {
        self.load_pending();
        for worker in 0..self.workers.len() {
            if self.workers.thread_inflight[worker] < MAX_INFLIGHT_PER_WORKER {
                if !self.dispatch_one(worker) {
                    break;
                }
            }
        }
    }

    /// Returns false when nothing is ready to dispatch.
    fn dispatch_one(&mut self, worker: usize) -> bool {
        let Some(node) = self.dag.take_ready() else {
            return false;
        };

        let (graph_id, graph_received_at) = self.dag.node_graph(node);
        let order_ref = self.dag.order_ref(node);
        let single_offset;
        let (offsets, orders) = match order_ref {
            NodeOrderRef::Bundle { id } => {
                let Some(txs) = self.cache.get_bundle_offsets(&id) else {
                    self.dag.complete(node);
                    self.reject_order_ref(
                        order_ref,
                        NotIncludedReason::UNKNOWN_ORDERS,
                        graph_id,
                        graph_received_at,
                    );
                    return true;
                };
                (txs, BatchOrders::Bundle { id })
            }
            NodeOrderRef::Tx { sig } => {
                let Some(offset) = self.cache.get_tx_offset(&sig) else {
                    self.dag.complete(node);
                    self.reject_order_ref(
                        order_ref,
                        NotIncludedReason::UNKNOWN_ORDERS,
                        graph_id,
                        graph_received_at,
                    );
                    return true;
                };
                single_offset = offset;
                let mut sigs: ArrayVec<SigPrefix, MAX_TXS_PER_MESSAGE> = ArrayVec::new();
                sigs.push(sig);
                (std::slice::from_ref(&single_offset), BatchOrders::Transactions { txs: sigs })
            }
        };
        let (msg, batch_id) =
            self.handle_schedule_inner(offsets, orders.execution_flags(), graph_id.0);
        let num_txs = msg.batch.num_transactions;

        self.workers.thread_inflight[worker] =
            self.workers.thread_inflight[worker].saturating_add(1);
        self.valid_schedule += num_txs as usize;

        self.workers.send_worker_message(worker, msg);

        let prev = self.pending_scheduled.insert(batch_id, PendingBatch {
            orders,
            worker: worker as u8,
            node,
            graph_id,
            received_at: graph_received_at,
            forwarded_at: Nanos::now(),
        });
        // A collision loses the previous batch's node and wedges the dag.
        safe_assert!(prev.is_none(), "batch id collision in pending_scheduled");
        true
    }

    fn reject_order_ref(
        &mut self,
        order_ref: NodeOrderRef,
        failure: NotIncludedReason,
        graph_id: (SlotNum, MiniBlockUuid),
        received_at: Nanos,
    ) {
        let (orders, num_txs) = match order_ref {
            NodeOrderRef::Tx { sig } => {
                let mut one = ArrayVec::new();
                one.push(sig);
                (BatchOrders::Transactions { txs: one }, 1)
            }
            NodeOrderRef::Bundle { id } => {
                // 1 if the bundle never made it into the cache.
                let num_txs =
                    self.cache.get_bundle_offsets(&id).map_or(1usize, <[TxBytesOffset]>::len);
                (BatchOrders::Bundle { id }, num_txs)
            }
        };
        let result = BatchExecutionResult::reject_orders(
            graph_id.0,
            graph_id.1,
            orders,
            num_txs,
            received_at,
            failure,
        );
        self.network.queue_execution_result(&result);
    }

    /// Return undispatched orders to the relay so builders can reschedule them.
    fn reject_undispatched(&mut self) {
        let undispatched: Vec<_> = self.dag.undispatched().collect();
        for (r, graph_id, received_at) in undispatched {
            self.reject_order_ref(r, NotIncludedReason::SLOT_ENDED, graph_id, received_at);
        }
        while let Some((received_at, graph)) = self.pending_graph.pop_front() {
            for n in &graph.nodes {
                self.reject_order_ref(
                    n.order_ref,
                    NotIncludedReason::SLOT_ENDED,
                    (graph.slot, graph.uuid),
                    received_at,
                );
            }
        }
    }

    // need to return the PackToExecutionWorkerMessage to avoid annoying borrow
    // checker
    fn handle_schedule_inner(
        &self,
        txs: &[TxBytesOffset], // assume <= MAX_TXS_PER_MESSAGE, > 0
        execution_flags: u16,
        max_working_slot: u64,
    ) -> (PackToExecutionWorkerMessage, BatchId) {
        assert!(!txs.is_empty());
        assert!(txs.len() <= MAX_TXS_PER_MESSAGE);

        let batch_ptr = self
            .allocator
            .allocate(
                (size_of::<SharableTransactionRegion>() * MAX_TRANSACTIONS_PER_MESSAGE) as u32,
            )
            .expect("failed to allocate");

        let mut msg = PackToExecutionWorkerMessage {
            flags: execution_flags,
            max_working_slot,
            batch: SharableTransactionBatchRegion {
                num_transactions: 0,
                transactions_offset: unsafe { self.allocator.offset(batch_ptr) },
            },
        };

        for tx in txs {
            let tx = SharableTransactionRegion { offset: tx.0.offset, length: tx.0.length as u32 };
            unsafe {
                self.allocator
                    .ptr_from_offset(msg.batch.transactions_offset)
                    .cast::<SharableTransactionRegion>()
                    .add(usize::from(msg.batch.num_transactions))
                    .write(tx);
            };
            msg.batch.num_transactions += 1;
        }

        (msg, BatchId(msg.batch.transactions_offset))
    }

    fn handle_previous_tip_receiver(
        &mut self,
        slot: u64,
        tip_receiver: Address,
        block_builder: Address,
    ) {
        if !self.connector_crank_enabled || self.cranked_this_leader {
            return;
        }
        let prev = PrevTipConfig { tip_receiver, block_builder };
        self.prev_tip_config = Some(prev);
        info!(
            slot,
            %tip_receiver,
            %block_builder,
            from_first_progress =% self.slot_info.first_progress_observed_at.elapsed(),
            "received previous tip receiver from relay"
        );
        self.trigger_crank_build(slot, Some(prev));
    }

    fn trigger_crank_build(&mut self, slot: u64, prev: Option<PrevTipConfig>) {
        if let Some(sent_at) = &self.inflight_crank_req {
            if sent_at.elapsed() < Duration::from_millis(200) {
                return;
            }
            warn!("crank build request timed out, retrying");
        }
        if let Err(err) = self.crank_trigger_tx.try_send(CrankTrigger { slot, prev }) {
            error!(?err, "failed to trigger crank");
            return;
        }
        self.inflight_crank_req = Some(Instant::now());
    }

    fn maybe_crank(&mut self) {
        if !self.connector_crank_enabled || self.cranked_this_leader || self.pending_jito.is_some()
        {
            return;
        }
        if self.slot_info.leader_state != LeaderState::Sequencing {
            return;
        }
        if self.last_crank_attempt.elapsed() < Duration::from_millis(15) {
            return;
        }

        let prev = if let Some(prev) = self.prev_tip_config {
            Some(prev)
        } else if self.slot_info.first_progress_observed_at.elapsed() >= Nanos::from_millis(100) {
            None
        } else {
            return;
        };

        self.last_crank_attempt = Instant::now();
        self.trigger_crank_build(self.slot_info.current_slot, prev);

        self.send_crank_bundle();
    }

    fn recv_crank_bundle(&mut self) {
        let Ok(crank) = self.crank_bundle_rx.try_recv() else { return };
        self.inflight_crank_req = None;
        info!(from_first_progress =% self.slot_info.first_progress_observed_at.elapsed(), "received crank bundle");

        self.tx_buffer.clear();
        bincode::serialize_into(&mut self.tx_buffer, &crank).expect("failed serialization");

        // safe since we generated this internally
        match BundleOffset::new_unchecked(
            BundleId::new_synthetic(),
            std::iter::once(self.tx_buffer.as_slice()),
            &self.allocator,
        ) {
            Ok(bundle) => {
                self.cache.new_bundle(bundle.clone());
                self.crank_bundle = Some(bundle);
                if self.slot_info.leader_state == LeaderState::Sequencing &&
                    self.pending_jito.is_none()
                {
                    self.send_crank_bundle();
                }
            }
            Err(err) => {
                warn!(?err, "failed to allocate crank bundle into shmem");
            }
        }
    }

    fn send_crank_bundle(&mut self) {
        let Some(bundle) = self.crank_bundle.as_ref() else {
            return;
        };
        let (msg, hash) = self.handle_schedule_inner(
            &bundle.txs,
            BUNDLE_EXECUTION_FLAGS,
            self.slot_info.current_slot,
        );

        self.workers.send_worker_message(0, msg);
        // Keep the dispatch loop off worker 0 while the crank bundle executes.
        self.workers.thread_inflight[0] = self.workers.thread_inflight[0].saturating_add(1);
        self.pending_jito = Some((hash, Instant::now()));
    }

    fn check_progress(&self, stop: &AtomicUsize) {
        if self.last_progress.elapsed() > Duration::from_secs(2) {
            warn!("no recent update from agave, is the validator restarting?");
            StopCodes::request(stop, StopCodes::AGAVE_NO_PROGRESS);
        }
    }
}
