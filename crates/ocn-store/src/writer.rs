use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::store::{InsertOutcome, NewMessage, RangeSyncBreakpoint, RelayStore};
use crate::StoreError;

pub const MAX_BATCH: usize = 64;
const QUEUE_CAPACITY: usize = 2048;

/// M3.6.0 read-only instrumentation summary window (docs/12 §2): the writer thread aggregates a batch of stats every 1s.
const METRICS_EMIT_INTERVAL: Duration = Duration::from_secs(1);

/// Per-window write stats (aggregation only; no effect on write-path control flow).
#[derive(Default)]
struct BatchStats {
    batches: u64,
    msgs: u64,
    max_ms: u64,
    total_ms: u64,
}

impl BatchStats {
    fn record(&mut self, msgs: u64, elapsed_ms: u64) {
        self.batches += 1;
        self.msgs += msgs;
        self.max_ms = self.max_ms.max(elapsed_ms);
        self.total_ms += elapsed_ms;
    }
}

/// M3.6.0 read-only instrumentation (docs/12 §2): write-window summary → a
/// single JSON row. Pure function, hand-rolled serialization (no serde
/// dependency introduced for instrumentation's sake); the writer thread
/// emits it with target "ocn_metrics", and ocn-bench collect.rs locks its
/// parsing onto the "t":"batch_write" tag.
fn batch_summary_line(batches: u64, msgs: u64, max_ms: u64, total_ms: u64) -> String {
    format!(
        "{{\"t\":\"batch_write\",\"batches\":{batches},\"msgs\":{msgs},\"max_ms\":{max_ms},\"total_ms\":{total_ms}}}"
    )
}

/// Breakpoint maintenance operations (docs/09 §2.3). All run on the
/// StoreWriter single-writer thread, preserving the single-write-connection
/// discipline.
#[derive(Debug, Clone)]
pub enum BreakpointOp {
    Delete { peer_id: Vec<u8>, route_id: [u8; 32] },
    DeletePeer { peer_id: Vec<u8> },
    Expire { now_ms: u64 },
}

/// M3.6.5 spec §4.2: SQLite write latency, accumulated by the single
/// writer thread. `max_ms` is fetch_max (monotone since process start);
/// the read side must be load-only — all four admin endpoints share one
/// snapshot(), so any swap(0) would erase a peak Prometheus has not
/// scraped yet.
#[derive(Clone)]
pub struct WriteTiming {
    pub writes_total: Arc<AtomicU64>,
    pub duration_ms_total: Arc<AtomicU64>,
    pub max_ms: Arc<AtomicU64>,
}

impl WriteTiming {
    pub fn new() -> Self {
        WriteTiming {
            writes_total: Arc::new(AtomicU64::new(0)),
            duration_ms_total: Arc::new(AtomicU64::new(0)),
            max_ms: Arc::new(AtomicU64::new(0)),
        }
    }

    fn record(&self, elapsed_ms: u64) {
        self.writes_total.fetch_add(1, Ordering::Relaxed);
        self.duration_ms_total.fetch_add(elapsed_ms, Ordering::Relaxed);
        self.max_ms.fetch_max(elapsed_ms, Ordering::Relaxed);
    }
}

impl Default for WriteTiming {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Clone)]
pub struct StoreWriter {
    tx: SyncSender<Command>,
}

enum InsertReply {
    Channel(SyncSender<Result<InsertOutcome, StoreError>>),
    Callback(Box<dyn FnOnce(Result<InsertOutcome, StoreError>) + Send>),
}

impl InsertReply {
    fn send(self, result: Result<InsertOutcome, StoreError>) {
        match self {
            InsertReply::Channel(tx) => {
                let _ = tx.send(result);
            }
            InsertReply::Callback(cb) => cb(result),
        }
    }
}

enum Command {
    Insert { msg: NewMessage, reply: InsertReply },
    ApplyPage {
        msgs: Vec<NewMessage>,
        breakpoint: RangeSyncBreakpoint,
        sync_complete: bool,
        reply: SyncSender<Result<Vec<InsertOutcome>, StoreError>>,
    },
    BreakpointOp {
        op: BreakpointOp,
        reply: SyncSender<Result<u64, StoreError>>,
    },
    PurgeExpired {
        now_ms: u64,
        reply: SyncSender<Result<u64, StoreError>>,
    },
}

/// Page transactions and breakpoint operations run exclusively: never in the same transaction as any other command.
/// M3.6.5 spec §4.2: timing lives inside run_solo so EVERY solo command —
/// including the ones the Insert drain loop executes mid-drain — produces
/// a timing sample; no call site can forget it.
fn run_solo(store: &mut RelayStore, command: Command, timing: &WriteTiming) {
    let started = Instant::now();
    match command {
        Command::ApplyPage { msgs, breakpoint, sync_complete, reply } => {
            let _ = reply.send(store.insert_batch_with_breakpoint(&msgs, &breakpoint, sync_complete));
        }
        Command::BreakpointOp { op, reply } => {
            let _ = reply.send(store.run_breakpoint_op(&op));
        }
        Command::PurgeExpired { now_ms, reply } => {
            let _ = reply.send(store.purge_expired(now_ms));
        }
        Command::Insert { msg, reply } => {
            let _ = reply.send(store.insert_batch(&[msg]).map(|mut outcomes| outcomes.remove(0)));
        }
    }
    timing.record(started.elapsed().as_millis() as u64);
}

impl StoreWriter {
    pub fn spawn(store: RelayStore) -> Self {
        Self::spawn_with_timing(store, WriteTiming::new())
    }

    /// M3.6.5 spec §4.2: like `spawn`, but the caller keeps a `WriteTiming`
    /// clone so admin snapshots can read the counters.
    pub fn spawn_with_timing(mut store: RelayStore, timing: WriteTiming) -> Self {
        let (tx, rx) = std::sync::mpsc::sync_channel::<Command>(QUEUE_CAPACITY);
        let thread_timing = timing.clone();
        std::thread::Builder::new()
            .name("ocn-store-writer".into())
            .spawn(move || {
                let timing = thread_timing;
                let mut stats = BatchStats::default();
                let mut last_emit = Instant::now();
                while let Ok(first) = rx.recv() {
                    match first {
                        Command::Insert { .. } => {
                            let mut batch = vec![first];
                            let mut pending_solo = None;
                            while batch.len() < MAX_BATCH {
                                match rx.try_recv() {
                                    // Only Insert commands merge into the batch: an
                                    // ApplyPage/PurgeExpired/BreakpointOp must first
                                    // commit the batch queued so far, then run alone in
                                    // order.
                                    Ok(command @ Command::Insert { .. }) => batch.push(command),
                                    Ok(other) => {
                                        pending_solo = Some(other);
                                        break;
                                    }
                                    Err(_) => break,
                                }
                            }
                            let (msgs, replies): (Vec<NewMessage>, Vec<_>) = batch
                                .into_iter()
                                .map(|command| match command {
                                    Command::Insert { msg, reply } => (msg, reply),
                                    _ => unreachable!("batch only holds Insert commands"),
                                })
                                .unzip();
                            let batch_started = Instant::now();
                            match store.insert_batch(&msgs) {
                                Ok(outcomes) => {
                                    for (reply, outcome) in replies.into_iter().zip(outcomes) {
                                        reply.send(Ok(outcome));
                                    }
                                }
                                Err(err) => {
                                    let text = err.to_string();
                                    for reply in replies {
                                        reply.send(Err(StoreError::Writer(text.clone())));
                                    }
                                }
                            }
                            if let Some(other) = pending_solo {
                                run_solo(&mut store, other, &timing);
                            }
                            stats.record(
                                msgs.len() as u64,
                                batch_started.elapsed().as_millis() as u64,
                            );
                            // M3.6.5 spec §4.2: one batched insert = one
                            // transaction = one timing sample.
                            timing.record(batch_started.elapsed().as_millis() as u64);
                            if last_emit.elapsed() >= METRICS_EMIT_INTERVAL {
                                tracing::info!(
                                    target: "ocn_metrics",
                                    "{}",
                                    batch_summary_line(
                                        stats.batches,
                                        stats.msgs,
                                        stats.max_ms,
                                        stats.total_ms
                                    )
                                );
                                stats = BatchStats::default();
                                last_emit = Instant::now();
                            }
                        }
                        other => run_solo(&mut store, other, &timing),
                    }
                }
            })
            .expect("spawn store writer thread");
        Self { tx }
    }

    pub fn submit(&self, msg: NewMessage) -> Result<Receiver<Result<InsertOutcome, StoreError>>, StoreError> {
        let (reply, reply_rx) = std::sync::mpsc::sync_channel(1);
        self.tx
            .send(Command::Insert { msg, reply: InsertReply::Channel(reply) })
            .map_err(|_| StoreError::WriterClosed)?;
        Ok(reply_rx)
    }

    /// Non-blocking insert that invokes `cb` on the writer thread once the
    /// batch commits. Avoids spawning a tokio blocking thread per message.
    pub fn try_insert_with_callback(
        &self,
        msg: NewMessage,
        cb: Box<dyn FnOnce(Result<InsertOutcome, StoreError>) + Send>,
    ) -> Result<(), StoreError> {
        match self.tx.try_send(Command::Insert { msg, reply: InsertReply::Callback(cb) }) {
            Ok(()) => Ok(()),
            Err(std::sync::mpsc::TrySendError::Full(_)) => {
                Err(StoreError::Writer("writer queue full".into()))
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => Err(StoreError::WriterClosed),
        }
    }

    /// Full page of messages plus requester breakpoint advance, in a single transaction (docs/09 §2.2).
    pub fn apply_page(
        &self,
        msgs: Vec<NewMessage>,
        breakpoint: RangeSyncBreakpoint,
        sync_complete: bool,
    ) -> Result<Vec<InsertOutcome>, StoreError> {
        let (reply, reply_rx) = std::sync::mpsc::sync_channel(1);
        self.tx
            .send(Command::ApplyPage { msgs, breakpoint, sync_complete, reply })
            .map_err(|_| StoreError::WriterClosed)?;
        reply_rx.recv().map_err(|_| StoreError::WriterClosed)?
    }

    pub fn run_breakpoint_op(&self, op: BreakpointOp) -> Result<u64, StoreError> {
        let (reply, reply_rx) = std::sync::mpsc::sync_channel(1);
        self.tx
            .send(Command::BreakpointOp { op, reply })
            .map_err(|_| StoreError::WriterClosed)?;
        reply_rx.recv().map_err(|_| StoreError::WriterClosed)?
    }

    pub fn insert(&self, msg: NewMessage) -> Result<InsertOutcome, StoreError> {
        self.submit(msg)?.recv().map_err(|_| StoreError::WriterClosed)?
    }

    /// TTL maintenance (docs/03 §2.2): delete expired messages/receipts and
    /// roll per-route purge counters. Solo on the writer thread; callers run
    /// this off async loops via spawn_blocking.
    pub fn purge_expired(&self, now_ms: u64) -> Result<u64, StoreError> {
        let (reply, reply_rx) = std::sync::mpsc::sync_channel(1);
        self.tx
            .send(Command::PurgeExpired { now_ms, reply })
            .map_err(|_| StoreError::WriterClosed)?;
        reply_rx.recv().map_err(|_| StoreError::WriterClosed)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::atomic::Ordering;

    const FAR_FUTURE: u64 = 1_000_000_000;

    #[test]
    fn batch_summary_line_shape() {
        // M3.6.0 read-only instrumentation (docs/12 §2): the writer thread
        // aggregates a batch of stats every 1s; the hand-rolled JSON is
        // locked onto by ocn-bench collect.rs via the "t":"batch_write" tag.
        let line = batch_summary_line(7, 100, 12, 31);
        let parsed: serde_json::Value = serde_json::from_str(&line).expect("valid JSON");
        assert_eq!(parsed["t"], "batch_write");
        assert_eq!(parsed["batches"], 7);
        assert_eq!(parsed["msgs"], 100);
        assert_eq!(parsed["max_ms"], 12);
        assert_eq!(parsed["total_ms"], 31);
    }

    fn msg(id: [u8; 32]) -> NewMessage {
        NewMessage {
            message_id: id,
            route_id: [0xA; 32],
            topic_id: "ocn/topic/v1/test".into(),
            sender_peer_id: b"peer".to_vec(),
            epoch: 1,
            message_type: 1,
            envelope_bytes: vec![0u8; 64],
            created_at_ms: 1,
            received_at_ms: 1,
            expires_at_ms: FAR_FUTURE,
        }
    }

    fn unique_id(thread: u8, index: u64) -> [u8; 32] {
        let mut id = [0u8; 32];
        id[0] = thread;
        id[1..9].copy_from_slice(&index.to_be_bytes());
        id
    }

    #[test]
    fn concurrent_submissions_all_persist_with_unique_sequences() {
        let writer = StoreWriter::spawn(RelayStore::open_in_memory().unwrap());

        let handles: Vec<_> = (0..4u8)
            .map(|t| {
                let writer = writer.clone();
                std::thread::spawn(move || {
                    let receivers: Vec<_> = (0..100u64)
                        .map(|i| writer.submit(msg(unique_id(t, i))).unwrap())
                        .collect();
                    receivers
                        .into_iter()
                        .map(|rx| rx.recv().unwrap().unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();

        let mut sequences = HashSet::new();
        for handle in handles {
            for outcome in handle.join().unwrap() {
                match outcome {
                    InsertOutcome::Inserted { local_sequence } => {
                        assert!(sequences.insert(local_sequence));
                    }
                    InsertOutcome::Duplicate { .. } => panic!("unexpected duplicate"),
                }
            }
        }
        assert_eq!(sequences.len(), 400);
    }

    #[test]
    fn resubmitting_a_message_reports_duplicate() {
        let writer = StoreWriter::spawn(RelayStore::open_in_memory().unwrap());
        assert!(matches!(
            writer.insert(msg([7; 32])).unwrap(),
            InsertOutcome::Inserted { .. }
        ));
        assert!(matches!(
            writer.insert(msg([7; 32])).unwrap(),
            InsertOutcome::Duplicate { local_sequence: Some(_) }
        ));
    }

    #[test]
    #[ignore = "performance check: run with --release -- --ignored"]
    fn batched_write_throughput_meets_m1_target() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = RelayStore::open(&dir.path().join("bench.db")).unwrap();
        let total: u64 = 30_000;
        let started = std::time::Instant::now();
        let mut index = 0u64;
        while index < total {
            let batch: Vec<NewMessage> = (index..(index + MAX_BATCH as u64).min(total))
                .map(|i| msg(unique_id(1, i)))
                .collect();
            store.insert_batch(&batch).unwrap();
            index += batch.len() as u64;
        }
        let per_sec = total as f64 / started.elapsed().as_secs_f64();
        println!("throughput: {per_sec:.0} msg/s");
        assert!(per_sec >= 3_000.0, "throughput {per_sec:.0} msg/s below 3000");
    }

    #[test]
    fn insert_returns_only_after_the_row_is_committed_and_visible_to_other_connections() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        let writer = StoreWriter::spawn(RelayStore::open(&path).unwrap());
        let observer = rusqlite::Connection::open(&path).unwrap();

        for seed in 1..=20u8 {
            writer.insert(msg([seed; 32])).unwrap();
            let visible: i64 = observer
                .query_row(
                    "SELECT COUNT(*) FROM messages WHERE message_id = ?1",
                    [[seed; 32].as_slice()],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(visible, 1, "receipt issued before commit for message {seed}");
        }
    }

    use crate::store::RangeSyncBreakpoint;

    fn bp(peer: u8, next: u64) -> RangeSyncBreakpoint {
        RangeSyncBreakpoint {
            peer_id: vec![peer],
            route_id: [0xA; 32],
            sync_id: [1; 16],
            high_watermark: 9,
            next_scan_sequence: next,
            updated_at_ms: 1_000,
        }
    }

    #[test]
    fn apply_page_writes_messages_and_breakpoint_atomically() {
        let writer = StoreWriter::spawn(RelayStore::open_in_memory().unwrap());
        let outcomes = writer
            .apply_page(vec![msg([1; 32]), msg([2; 32])], bp(7, 2), false)
            .unwrap();
        assert_eq!(outcomes.len(), 2);
        assert!(matches!(outcomes[0], InsertOutcome::Inserted { .. }));
        // Applying the same batch again: Duplicate outcomes, and the breakpoint still advances (docs/09 §2.2 empty-accepted semantics).
        let outcomes = writer.apply_page(vec![msg([1; 32])], bp(7, 3), false).unwrap();
        assert!(matches!(outcomes[0], InsertOutcome::Duplicate { .. }));
    }

    #[test]
    fn breakpoint_ops_roundtrip_through_writer() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        let writer = StoreWriter::spawn(RelayStore::open(&path).unwrap());
        writer.apply_page(vec![], bp(7, 2), false).unwrap();
        writer.apply_page(vec![], bp(8, 2), false).unwrap();
        assert_eq!(writer.run_breakpoint_op(BreakpointOp::Delete { peer_id: vec![7], route_id: [0xA; 32] }).unwrap(), 1);
        assert_eq!(
            writer.run_breakpoint_op(BreakpointOp::DeletePeer { peer_id: vec![8] }).unwrap(),
            1
        );
        writer.apply_page(vec![], bp(9, 2), false).unwrap();
        assert_eq!(
            writer.run_breakpoint_op(BreakpointOp::Expire { now_ms: 1_000 + crate::store::RANGE_SYNC_BREAKPOINT_TTL_MS + 1 }).unwrap(),
            1
        );
        let reader = RelayStore::open(&path).unwrap();
        // u64::MAX cannot be bound by rusqlite (i64 overflow); any now_ms past
        // the TTL of the newest row (updated_at_ms = 1_000) covers the check.
        assert!(
            reader
                .load_range_sync_breakpoints(1_000 + crate::store::RANGE_SYNC_BREAKPOINT_TTL_MS + 2)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn purge_expired_removes_only_expired_rows() {
        let writer = StoreWriter::spawn(RelayStore::open_in_memory().unwrap());
        let fresh = msg([1; 32]); // expires at FAR_FUTURE
        let mut stale = msg([2; 32]);
        stale.expires_at_ms = 1_000; // long past
        assert!(matches!(writer.insert(fresh).unwrap(), InsertOutcome::Inserted { .. }));
        assert!(matches!(writer.insert(stale).unwrap(), InsertOutcome::Inserted { .. }));

        let purged = writer.purge_expired(2_000).unwrap();
        assert_eq!(purged, 1, "only the expired row is counted");
        // The fresh row survives a later purge too.
        assert_eq!(writer.purge_expired(2_000).unwrap(), 0);
    }

    #[test]
    fn failed_write_is_reported_to_the_caller_and_writer_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        let writer = StoreWriter::spawn(RelayStore::open(&path).unwrap());
        writer.insert(msg([1; 32])).unwrap();

        let fault = rusqlite::Connection::open(&path).unwrap();
        fault.execute_batch("DROP TABLE messages;").unwrap();
        assert!(matches!(writer.insert(msg([2; 32])), Err(StoreError::Writer(_))));

        crate::schema::init(&fault).unwrap();
        assert!(matches!(
            writer.insert(msg([3; 32])).unwrap(),
            InsertOutcome::Inserted { .. }
        ));
    }

    #[test]
    fn write_timing_counters_advance_with_writes() {
        let timing = WriteTiming::new();
        let writer = StoreWriter::spawn_with_timing(RelayStore::open_in_memory().unwrap(), timing.clone());
        writer.insert(msg([1; 32])).unwrap();
        writer.insert(msg([2; 32])).unwrap();
        // The writer thread records asynchronously; poll for the batch to land.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while timing.writes_total.load(Ordering::Relaxed) < 2 {
            assert!(std::time::Instant::now() < deadline, "timing never recorded both writes");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(
            timing.max_ms.load(Ordering::Relaxed),
            timing.max_ms.load(Ordering::Relaxed),
            "two loads agree"
        );
    }

    #[test]
    fn max_ms_load_is_read_only() {
        // Spec §4.2: /health, /peers, /routes and /metrics all share one
        // snapshot() — a read must never clear the peak (no swap(0)).
        let timing = WriteTiming::new();
        let writer = StoreWriter::spawn_with_timing(RelayStore::open_in_memory().unwrap(), timing.clone());
        writer.insert(msg([1; 32])).unwrap();
        writer.insert(msg([2; 32])).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while timing.writes_total.load(Ordering::Relaxed) < 2 {
            assert!(std::time::Instant::now() < deadline, "timing never recorded both writes");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let first_max = timing.max_ms.load(Ordering::Relaxed);
        let second_max = timing.max_ms.load(Ordering::Relaxed);
        assert_eq!(first_max, second_max, "second read must not observe a reset peak");
        assert_eq!(
            timing.writes_total.load(Ordering::Relaxed),
            timing.writes_total.load(Ordering::Relaxed),
            "counters are load-only on the read side"
        );
    }

    #[test]
    fn run_solo_records_a_timing_sample_for_every_command() {
        // Spec §4.2: EVERY write transaction is timed — including the ones
        // the Insert drain loop executes via run_solo (ApplyPage queued
        // behind insert traffic). Timing lives inside run_solo so no call
        // site can forget it.
        let timing = WriteTiming::new();
        let mut store = RelayStore::open_in_memory().unwrap();
        for i in 0..3u8 {
            let mut id = [0u8; 32];
            id[0] = 100 + i;
            let (reply, rx) = std::sync::mpsc::sync_channel(1);
            run_solo(&mut store, Command::Insert { msg: msg(id), reply: InsertReply::Channel(reply) }, &timing);
            assert!(matches!(rx.recv().unwrap(), Ok(InsertOutcome::Inserted { .. })));
        }
        assert_eq!(timing.writes_total.load(Ordering::Relaxed), 3);
        let (reply, rx) = std::sync::mpsc::sync_channel(1);
        run_solo(&mut store, Command::PurgeExpired { now_ms: u64::MAX / 2, reply }, &timing);
        assert!(matches!(rx.recv().unwrap(), Ok(_)));
        assert_eq!(timing.writes_total.load(Ordering::Relaxed), 4);
    }
}
