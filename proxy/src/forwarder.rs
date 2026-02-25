// proxy/src/forwarder.rs
use std::{
    collections::HashSet,
    net::IpAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    thread::{Builder, JoinHandle},
    time::{Duration, Instant},
};

use arc_swap::ArcSwap;
use crossbeam_channel::{Receiver, RecvError};
use jito_protos::shredstream::Entry as PbEntry;
use log::{debug, info};
use solana_ledger::shred::ReedSolomonCache;
use solana_metrics::datapoint_info;
use solana_net_utils::SocketConfig;
use solana_perf::{
    packet::{PacketBatch, PacketBatchRecycler},
    recycler::Recycler,
};
use solana_sdk::clock::Slot;
use solana_streamer::streamer::{self, StreamerReceiveStats};
use tokio::sync::broadcast::Sender;

use crate::{
    deduper::{self, Deduper},
    deshred,
    deshred::{ComparableShred, ShredsStateTracker},
    ShredstreamProxyError,
};

pub const DEDUPER_FALSE_POSITIVE_RATE: f64 = 0.001;
pub const DEDUPER_NUM_BITS: u64 = 637_534_199;
pub const DEDUPER_RESET_CYCLE: Duration = Duration::from_secs(5 * 60);

struct LocalMetrics {
    received: u64,
    duplicate: u64,
    last_flush: Instant,
}

impl LocalMetrics {
    fn new() -> Self {
        Self {
            received: 0,
            duplicate: 0,
            last_flush: Instant::now(),
        }
    }

    #[inline]
    fn flush(&mut self, metrics: &ShredMetrics) {
        if self.received > 0 {
            metrics
                .received
                .fetch_add(self.received, Ordering::Relaxed);
            self.received = 0;
        }
        if self.duplicate > 0 {
            metrics
                .duplicate
                .fetch_add(self.duplicate, Ordering::Relaxed);
            self.duplicate = 0;
        }
        self.last_flush = Instant::now();
    }

    #[inline]
    fn maybe_flush(&mut self, metrics: &ShredMetrics) {
        if self.last_flush.elapsed() > Duration::from_millis(100) {
            self.flush(metrics);
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn start_forwarder_threads(
    src_addr: IpAddr,
    src_port: u16,
    num_threads: Option<usize>,
    deduper: Arc<ArcSwap<Deduper<2, [u8]>>>,
    should_reconstruct_shreds: bool,
    entry_sender: Arc<Sender<PbEntry>>,
    forward_stats: Arc<StreamerReceiveStats>,
    metrics: Arc<ShredMetrics>,
    shutdown_receiver: Receiver<()>,
    exit: Arc<AtomicBool>,
) -> Vec<JoinHandle<()>> {
    let num_threads = num_threads
        .unwrap_or_else(|| usize::from(std::thread::available_parallelism().unwrap()).min(4));

    let recycler: PacketBatchRecycler = Recycler::warmed(100, 1024);

    let (_port, sockets) = solana_net_utils::multi_bind_in_range_with_config(
        src_addr,
        (src_port, src_port + 1),
        SocketConfig::default().reuseport(true),
        num_threads,
    )
    .unwrap_or_else(|_| {
        panic!("Failed to bind listener sockets. Check that port {src_port} is not in use.")
    });

    let (reconstruct_tx, reconstruct_rx) = crossbeam_channel::bounded::<PacketBatch>(1_024);
    let mut thread_hdls = Vec::with_capacity(num_threads + 1);

    if should_reconstruct_shreds {
        let metrics = metrics.clone();
        let exit = exit.clone();
        let hdl = Builder::new()
            .name("shred_reconstructor".to_string())
            .spawn(move || {
                let mut all_shreds = ahash::HashMap::<
                    Slot,
                    (
                        ahash::HashMap<u32, HashSet<ComparableShred>>,
                        ShredsStateTracker,
                    ),
                >::default();
                let mut slot_fec_indexes_to_iterate = Vec::<(Slot, u32)>::new();
                let mut deshredded_entries =
                    Vec::<(Slot, Vec<solana_entry::entry::Entry>, Vec<u8>)>::new();
                let mut highest_slot_seen: Slot = 0;
                let rs_cache = ReedSolomonCache::default();

                while !exit.load(Ordering::Relaxed) {
                    match reconstruct_rx.recv_timeout(Duration::from_millis(100)) {
                        Ok(pkt_batch) => {
                            let start_time = Instant::now();
                            let packet_count = pkt_batch.len();

                            let recovered_count = deshred::reconstruct_shreds(
                                pkt_batch,
                                &mut all_shreds,
                                &mut slot_fec_indexes_to_iterate,
                                &mut deshredded_entries,
                                &mut highest_slot_seen,
                                &rs_cache,
                                &metrics,
                            );

                            let processing_time_us = start_time.elapsed().as_micros() as u64;
                            metrics
                                .packets_processed
                                .fetch_add(packet_count as u64, Ordering::Relaxed);
                            metrics
                                .total_processing_time_us
                                .fetch_add(processing_time_us, Ordering::Relaxed);
                            metrics
                                .shreds_reconstructed
                                .fetch_add(recovered_count as u64, Ordering::Relaxed);

                            let entries_count: usize = deshredded_entries
                                .iter()
                                .map(|(_, entries, _)| entries.len())
                                .sum();
                            let transactions_count: u64 = deshredded_entries
                                .iter()
                                .map(|(_, entries, _)| {
                                    entries.iter().map(|e| e.transactions.len() as u64).sum::<u64>()
                                })
                                .sum();

                            metrics
                                .entries_extracted
                                .fetch_add(entries_count as u64, Ordering::Relaxed);
                            metrics
                                .transactions_extracted
                                .fetch_add(transactions_count, Ordering::Relaxed);

                            deshredded_entries.drain(..).for_each(
                                |(slot, _entries, entries_bytes)| {
                                    let _ = entry_sender.send(PbEntry {
                                        slot,
                                        entries: entries_bytes,
                                    });
                                },
                            );
                        }
                        Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
                        Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
                    }
                }
            })
            .unwrap();
        thread_hdls.push(hdl);
    }

    let thread_hdls_from_sockets: Vec<JoinHandle<()>> = sockets
        .into_iter()
        .enumerate()
        .flat_map(|(thread_id, incoming_shred_socket)| {
            let (packet_sender, packet_receiver) = crossbeam_channel::unbounded();
            let listen_thread = streamer::receiver(
                format!("ssListen{thread_id}"),
                Arc::new(incoming_shred_socket),
                exit.clone(),
                packet_sender,
                recycler.clone(),
                forward_stats.clone(),
                Duration::default(),
                false,
                None,
                false,
            );

            let deduper = deduper.clone();
            let metrics = metrics.clone();
            let shutdown_receiver = shutdown_receiver.clone();
            let reconstruct_tx = reconstruct_tx.clone();
            let exit = exit.clone();

            let send_thread = Builder::new()
                .name(format!("ssPxyTx_{thread_id}"))
                .spawn(move || {
                    let mut local_metrics = LocalMetrics::new();

                    while !exit.load(Ordering::Relaxed) {
                        crossbeam_channel::select! {
                            recv(packet_receiver) -> maybe_packet_batch => {
                                let res = recv_from_channel_and_forward(
                                    maybe_packet_batch,
                                    &deduper,
                                    should_reconstruct_shreds,
                                    &reconstruct_tx,
                                    &mut local_metrics,
                                );

                                if res.is_err() {
                                    break;
                                }

                                local_metrics.maybe_flush(&metrics);
                            }

                            recv(shutdown_receiver) -> _ => {
                                break;
                            }
                        }
                    }
                    local_metrics.flush(&metrics);
                    info!("Exiting forwarder thread {thread_id}.");
                })
                .unwrap();

            vec![listen_thread, send_thread]
        })
        .collect();

    thread_hdls.extend(thread_hdls_from_sockets);
    thread_hdls
}

fn recv_from_channel_and_forward(
    maybe_packet_batch: Result<PacketBatch, RecvError>,
    deduper: &ArcSwap<Deduper<2, [u8]>>,
    should_reconstruct_shreds: bool,
    reconstruct_tx: &crossbeam_channel::Sender<PacketBatch>,
    local_metrics: &mut LocalMetrics,
) -> Result<(), ShredstreamProxyError> {
    let packet_batch = maybe_packet_batch.map_err(ShredstreamProxyError::RecvError)?;

    local_metrics.received += packet_batch.len() as u64;

    debug!(
        "Got batch of {} packets, total size in bytes: {}",
        packet_batch.len(),
        packet_batch.iter().map(|x| x.meta().size).sum::<usize>()
    );

    let mut packet_batch_vec = vec![packet_batch];

    let deduper_guard = deduper.load();
    let num_deduped =
        deduper::dedup_packets_and_count_discards(&deduper_guard, &mut packet_batch_vec);
    drop(deduper_guard);

    local_metrics.duplicate += num_deduped;

    if should_reconstruct_shreds {
        for batch in packet_batch_vec {
            if batch.iter().all(|p| p.meta().discard()) {
                continue;
            }
            let _ = reconstruct_tx.try_send(batch);
        }
    }

    Ok(())
}

pub fn start_forwarder_accessory_thread(
    deduper: Arc<ArcSwap<Deduper<2, [u8]>>>,
    metrics: Arc<ShredMetrics>,
    metrics_update_interval_ms: u64,
    shutdown_receiver: Receiver<()>,
    exit: Arc<AtomicBool>,
) -> JoinHandle<()> {
    Builder::new()
        .name("ssPxyAccessory".to_string())
        .spawn(move || {
            let metrics_tick =
                crossbeam_channel::tick(Duration::from_millis(metrics_update_interval_ms));
            let deduper_reset_tick = crossbeam_channel::tick(Duration::from_secs(2));
            let mut rng = rand::thread_rng();
            while !exit.load(Ordering::Relaxed) {
                crossbeam_channel::select! {
                    recv(deduper_reset_tick) -> _ => {
                        let current = deduper.load();
                        if current.should_reset(DEDUPER_FALSE_POSITIVE_RATE, DEDUPER_RESET_CYCLE) {
                            let new_deduper = Deduper::<2, [u8]>::new(
                                &mut rng,
                                DEDUPER_NUM_BITS,
                            );
                            deduper.store(Arc::new(new_deduper));
                            info!("Deduper reset (saturated or expired)");
                        }
                    }

                    recv(metrics_tick) -> _ => {
                        metrics.report();
                        metrics.reset();
                    }

                    recv(shutdown_receiver) -> _ => {
                        break;
                    }
                }
            }
        })
        .unwrap()
}

pub struct ShredMetrics {
    pub received: AtomicU64,
    pub success_forward: AtomicU64,
    pub fail_forward: AtomicU64,
    pub duplicate: AtomicU64,

    pub enabled_grpc_service: bool,
    pub recovered_count: AtomicU64,
    pub entry_count: AtomicU64,
    pub txn_count: AtomicU64,
    pub unknown_start_position_count: AtomicU64,
    pub fec_recovery_error_count: AtomicU64,
    pub bincode_deserialize_error_count: AtomicU64,
    pub unknown_start_position_error_count: AtomicU64,

    pub packets_processed: AtomicU64,
    pub total_processing_time_us: AtomicU64,
    pub shreds_reconstructed: AtomicU64,
    pub entries_extracted: AtomicU64,
    pub transactions_extracted: AtomicU64,
    pub last_metrics_report: Mutex<Instant>,

    pub agg_received_cumulative: AtomicU64,
    pub agg_success_forward_cumulative: AtomicU64,
    pub agg_fail_forward_cumulative: AtomicU64,
    pub duplicate_cumulative: AtomicU64,
}

impl Default for ShredMetrics {
    fn default() -> Self {
        Self::new(false)
    }
}

impl ShredMetrics {
    pub fn new(enabled_grpc_service: bool) -> Self {
        Self {
            enabled_grpc_service,
            received: Default::default(),
            success_forward: Default::default(),
            fail_forward: Default::default(),
            duplicate: Default::default(),
            recovered_count: Default::default(),
            entry_count: Default::default(),
            txn_count: Default::default(),
            unknown_start_position_count: Default::default(),
            fec_recovery_error_count: Default::default(),
            bincode_deserialize_error_count: Default::default(),
            unknown_start_position_error_count: Default::default(),
            packets_processed: Default::default(),
            total_processing_time_us: Default::default(),
            shreds_reconstructed: Default::default(),
            entries_extracted: Default::default(),
            transactions_extracted: Default::default(),
            last_metrics_report: Mutex::new(Instant::now()),
            agg_received_cumulative: Default::default(),
            agg_success_forward_cumulative: Default::default(),
            agg_fail_forward_cumulative: Default::default(),
            duplicate_cumulative: Default::default(),
        }
    }

    pub fn report(&self) {
        datapoint_info!(
            "raiden_shredstream_proxy-connection_metrics",
            ("received", self.received.load(Ordering::Relaxed), i64),
            ("duplicate", self.duplicate.load(Ordering::Relaxed), i64),
        );

        let packets_processed = self.packets_processed.load(Ordering::Relaxed);
        let shreds_reconstructed = self.shreds_reconstructed.load(Ordering::Relaxed);
        let entries_extracted = self.entries_extracted.load(Ordering::Relaxed);
        let transactions_extracted = self.transactions_extracted.load(Ordering::Relaxed);

        if self.enabled_grpc_service {
            datapoint_info!(
                "raiden_shredstream_proxy-service_metrics",
                (
                    "recovered_count",
                    self.recovered_count.swap(0, Ordering::Relaxed),
                    i64
                ),
                (
                    "entry_count",
                    self.entry_count.swap(0, Ordering::Relaxed),
                    i64
                ),
                ("txn_count", self.txn_count.swap(0, Ordering::Relaxed), i64),
                (
                    "unknown_start_position_count",
                    self.unknown_start_position_count.swap(0, Ordering::Relaxed),
                    i64
                ),
                (
                    "fec_recovery_error_count",
                    self.fec_recovery_error_count.swap(0, Ordering::Relaxed),
                    i64
                ),
                (
                    "bincode_deserialize_error_count",
                    self.bincode_deserialize_error_count
                        .swap(0, Ordering::Relaxed),
                    i64
                ),
                (
                    "unknown_start_position_error_count",
                    self.unknown_start_position_error_count
                        .swap(0, Ordering::Relaxed),
                    i64
                ),
                ("packets_processed", packets_processed, i64),
                ("shreds_reconstructed", shreds_reconstructed, i64),
                ("entries_extracted", entries_extracted, i64),
                ("transactions_extracted", transactions_extracted, i64),
            );
        }
    }

    pub fn reset(&self) {
        self.agg_received_cumulative
            .fetch_add(self.received.swap(0, Ordering::Relaxed), Ordering::Relaxed);
        self.agg_success_forward_cumulative.fetch_add(
            self.success_forward.swap(0, Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.agg_fail_forward_cumulative.fetch_add(
            self.fail_forward.swap(0, Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.duplicate_cumulative
            .fetch_add(self.duplicate.swap(0, Ordering::Relaxed), Ordering::Relaxed);

        self.packets_processed.store(0, Ordering::Relaxed);
        self.total_processing_time_us.store(0, Ordering::Relaxed);
        self.shreds_reconstructed.store(0, Ordering::Relaxed);
        self.entries_extracted.store(0, Ordering::Relaxed);
        self.transactions_extracted.store(0, Ordering::Relaxed);
    }
}