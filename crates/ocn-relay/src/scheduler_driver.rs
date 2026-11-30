//! M3.5.4 driver: bounded-channel actor executing scheduler decisions.
//! One peer's RPC wait never blocks another (one runner per active task,
//! bounded by the scheduler's own active cap).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use libp2p::PeerId;
use ocn_core::OcnError;
use ocn_net::protocol::RANGE_SYNC_FEATURE;
use ocn_proto::v1::RelayRangeSyncRequest;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{interval, MissedTickBehavior};

use crate::node::RelayChannels;
use crate::scheduler::{
    metrics_json_line, AntiEntropyScheduler, PageFailure, PageSummary, RestoredBreakpoint,
    SchedulerConfig, SchedulerDecision, SchedulerInput, SchedulerMetrics,
};

pub const TRIGGER_CHANNEL_CAP: usize = 1024;
pub const STATS_CHANNEL_CAP: usize = 16;
const DRIVER_TICK_MS: u64 = 500;
const HANDSHAKE_CAP: usize = 8;
/// Weyl-sequence jitter factor source: deterministic, no `rand` dependency.
const WEYL: f64 = 0.618_033_988_749_894_9;

#[derive(Clone)]
pub struct SchedulerDriverHandle {
    stats: mpsc::Sender<oneshot::Sender<SchedulerMetrics>>,
}

impl SchedulerDriverHandle {
    pub(crate) fn new(stats: mpsc::Sender<oneshot::Sender<SchedulerMetrics>>) -> Self {
        Self { stats }
    }

    pub async fn metrics(&self) -> Option<SchedulerMetrics> {
        let (tx, rx) = oneshot::channel();
        self.stats.send(tx).await.ok()?;
        rx.await.ok()
    }
}

pub fn jitter_ms(base_ms: u64, counter: &mut u64) -> u64 {
    *counter += 1;
    let frac = (*counter as f64 * WEYL).fract();
    (base_ms as f64 * (0.8 + 0.4 * frac)) as u64
}

pub fn build_page_request(
    config: &SchedulerConfig,
    now_ms: u64,
    route_id: &[u8; 32],
    sync_id: [u8; 16],
    high_watermark: u64,
    after_local_sequence: u64,
    halved: bool,
) -> RelayRangeSyncRequest {
    RelayRangeSyncRequest {
        route_id: route_id.to_vec(),
        window_start_ms: now_ms.saturating_sub(config.sync_window_ms),
        window_end_ms: now_ms,
        known_message_ids: Vec::new(),
        after_local_sequence,
        high_watermark,
        max_messages: if halved { 50 } else { 100 },
        max_bytes: if halved { 512 * 1024 } else { 1_048_576 },
        sync_id: sync_id.to_vec(),
        want_summary: false,
    }
}

pub fn classify_response_error(code: u32) -> PageFailure {
    match code {
        3003 => PageFailure::NotReady,
        4004 => PageFailure::InvalidCursor,
        2002 => PageFailure::Unauthorized,
        3002 => PageFailure::Overloaded,
        4006 => PageFailure::SyncLimit,
        _ => PageFailure::Transport,
    }
}

pub fn classify_transport_error(error: OcnError) -> PageFailure {
    if error == OcnError::ReplicationFailed {
        PageFailure::PersistFailed
    } else {
        PageFailure::Transport
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// Driver main loop. `trigger_tx` and `trigger_rx` are created and shared by
/// `node::spawn`. The Driver only holds a `WeakSender`: once the Relay task
/// ends (releasing `scheduler_tx` on drop) and all in-flight runners finish,
/// the channel closes, `recv()` returns `None`, and the driver exits.
/// The Driver's lifetime is determined by the trigger channel closing; the
/// stats channel closing only disables that branch.
pub fn spawn_driver(
    relay: RelayChannels,
    config: SchedulerConfig,
    trigger_rx: mpsc::Receiver<SchedulerInput>,
    trigger_tx: mpsc::Sender<SchedulerInput>,
    stats_rx: mpsc::Receiver<oneshot::Sender<SchedulerMetrics>>,
) {
    let relay = Arc::new(relay);
    tokio::spawn(async move {
        let mut scheduler = AntiEntropyScheduler::new(config.clone());
        let mut trigger_rx = trigger_rx;
        let mut stats_rx = stats_rx;
        let mut tick = interval(Duration::from_millis(DRIVER_TICK_MS));
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let jitter_counter = Arc::new(AtomicU64::new(0));
        let handshake_in_flight = Arc::new(AtomicUsize::new(0));
        let handshake_peers = Arc::new(std::sync::Mutex::new(std::collections::HashSet::<PeerId>::new()));
        // Do not keep a strong sender: otherwise the driver itself would hold
        // the trigger channel open forever and the relay could not end it.
        let trigger_weak = trigger_tx.downgrade();
        drop(trigger_tx);
        let mut stats_alive = true;

        // M3.5.5 startup restoration (docs/09 §2.4): load persisted breakpoints
        // -> restored tasks + sync_counter seeding (prevents new tasks from
        // reusing an old sync_id and hitting the responder's leftover session).
        // Runs once, before the event loop; a load failure does not block
        // startup (breakpoints stay in the store and are reclaimed by the 60s
        // expiry maintenance); log a warn and skip restoration.
        match relay.load_range_sync_breakpoints().await {
            Ok(breakpoints) => {
                let seed = breakpoints
                    .iter()
                    .filter_map(|bp| {
                        bp.sync_id
                            .get(..8)
                            .map(|prefix| u64::from_be_bytes(prefix.try_into().unwrap()))
                    })
                    .max()
                    .unwrap_or(0);
                scheduler.restore_sync_counter(seed);
                let items: Vec<RestoredBreakpoint> = breakpoints
                    .into_iter()
                    .filter_map(|bp| {
                        let peer = PeerId::from_bytes(&bp.peer_id).ok()?;
                        Some(RestoredBreakpoint {
                            peer,
                            route_id: bp.route_id,
                            sync_id: bp.sync_id,
                            high_watermark: bp.high_watermark,
                            next_scan_sequence: bp.next_scan_sequence,
                        })
                    })
                    .collect();
                for decision in scheduler.on_input(SchedulerInput::RestoreBreakpoints { items, now_ms: now_ms() }) {
                    execute(decision, &relay, &config, &trigger_weak, &jitter_counter, &handshake_in_flight, &handshake_peers).await;
                }
            }
            Err(error) => {
                tracing::warn!(%error, "failed to load persisted range-sync breakpoints; startup resume disabled")
            }
        }
        let mut last_breakpoint_maintenance = std::time::Instant::now();
        // M3.6.0 read-only instrumentation (docs/12 §2): emit a scheduler
        // metrics snapshot every 5s.
        let mut last_metrics_emit = std::time::Instant::now();

        loop {
            tokio::select! {
                input = trigger_rx.recv() => {
                    let Some(input) = input else { break };
                    for decision in scheduler.on_input(input) {
                        execute(decision, &relay, &config, &trigger_weak, &jitter_counter, &handshake_in_flight, &handshake_peers).await;
                    }
                }
                _ = tick.tick() => {
                    for decision in scheduler.on_input(SchedulerInput::Tick { now_ms: now_ms() }) {
                        execute(decision, &relay, &config, &trigger_weak, &jitter_counter, &handshake_in_flight, &handshake_peers).await;
                    }
                    // M3.6.0 read-only instrumentation: a scheduler metrics
                    // snapshot every 5s (docs/12 §2); purely observational
                    // output, affects no scheduling decisions.
                    if last_metrics_emit.elapsed() >= Duration::from_secs(5) {
                        last_metrics_emit = std::time::Instant::now();
                        tracing::info!(
                            target: "ocn_metrics",
                            "{}",
                            metrics_json_line(&scheduler.metrics())
                        );
                    }
                    // Breakpoint expiry maintenance every 60s, independent of
                    // Peer cleanup (docs/09 §7.5).
                    if last_breakpoint_maintenance.elapsed() >= Duration::from_secs(60) {
                        last_breakpoint_maintenance = std::time::Instant::now();
                        let relay = Arc::clone(&relay);
                        tokio::spawn(async move {
                            // On failure just warn; retry next cycle (docs/09 §9).
                            if relay.expire_range_sync_breakpoints().await.is_err() {
                                tracing::warn!("range sync breakpoint expiry sweep failed");
                            }
                        });
                    }
                }
                request = stats_rx.recv(), if stats_alive => {
                    match request {
                        Some(tx) => { let _ = tx.send(scheduler.metrics()); }
                        // The stats channel closing only disables this branch;
                        // the driver's lifetime is determined by the trigger channel.
                        None => stats_alive = false,
                    }
                }
            }
        }
    });
}

async fn execute(
    decision: SchedulerDecision,
    relay: &Arc<RelayChannels>,
    config: &SchedulerConfig,
    trigger_weak: &mpsc::WeakSender<SchedulerInput>,
    jitter_counter: &Arc<AtomicU64>,
    handshake_in_flight: &Arc<AtomicUsize>,
    handshake_peers: &Arc<std::sync::Mutex<std::collections::HashSet<PeerId>>>,
) {
    match decision {
        SchedulerDecision::RetryAfter { delay_ms, wake } => {
            let trigger_weak = trigger_weak.clone();
            let counter = Arc::clone(jitter_counter);
            tokio::spawn(async move {
                let mut c = counter.fetch_add(1, Ordering::SeqCst);
                let jittered = jitter_ms(delay_ms, &mut c);
                tokio::time::sleep(Duration::from_millis(jittered)).await;
                // Sleep first, upgrade after: do not hold a strong sender during
                // the backoff, so channel closing is not postponed.
                if let Some(trigger_tx) = trigger_weak.upgrade() {
                    let _ = trigger_tx.send(SchedulerInput::RetryDue { wake, now_ms: now_ms() }).await;
                }
            });
        }
        SchedulerDecision::StartHandshake { peer } => {
            // Upgrade the WeakSender before taking budget: if the upgrade fails
            // (channel closed), an in-flight slot that would never be returned
            // must not leak.
            let Some(trigger_tx) = trigger_weak.upgrade() else { return };
            {
                let mut in_flight_set = handshake_peers.lock().unwrap_or_else(|e| e.into_inner());
                if in_flight_set.contains(&peer) {
                    return;
                }
                if handshake_in_flight.load(Ordering::SeqCst) >= HANDSHAKE_CAP {
                    tracing::warn!(peer = %peer, "scheduler handshake budget exhausted, tick sweep will retry");
                    return;
                }
                in_flight_set.insert(peer);
            }
            handshake_in_flight.fetch_add(1, Ordering::SeqCst);
            let relay = Arc::clone(relay);
            let budget = Arc::clone(handshake_in_flight);
            let peers = Arc::clone(handshake_peers);
            tokio::spawn(async move {
                let input = match relay.handshake_peer(peer).await {
                    Ok(response) => SchedulerInput::HandshakeSucceeded {
                        peer,
                        role: response.role,
                        supports_range_sync: response
                            .common_features
                            .iter()
                            .any(|feature| feature == RANGE_SYNC_FEATURE),
                        now_ms: now_ms(),
                    },
                    Err(_) => SchedulerInput::HandshakeFailed { peer, now_ms: now_ms() },
                };
                let _ = trigger_tx.send(input).await;
                if let Ok(mut guard) = peers.lock() {
                    guard.remove(&peer);
                }
                budget.fetch_sub(1, Ordering::SeqCst);
            });
        }
        SchedulerDecision::RunPage { peer, route_id, sync_id, high_watermark, after_local_sequence, halved } => {
            let relay = Arc::clone(relay);
            let Some(trigger_tx) = trigger_weak.upgrade() else { return };
            let config = config.clone();
            tokio::spawn(async move {
                let request = build_page_request(
                    &config,
                    now_ms(),
                    &route_id,
                    sync_id,
                    high_watermark,
                    after_local_sequence,
                    halved,
                );
                let response = relay.range_sync(peer, request).await;
                let now = now_ms();
                let input = match response {
                    Err(error) => SchedulerInput::PageFailed {
                        peer,
                        route_id,
                        failure: classify_transport_error(error),
                        now_ms: now,
                    },
                    Ok(response) => match response.error {
                        Some(error) => SchedulerInput::PageFailed {
                            peer,
                            route_id,
                            failure: classify_response_error(error.code),
                            now_ms: now,
                        },
                        None => SchedulerInput::PageApplied {
                            peer,
                            route_id,
                            page: PageSummary {
                                high_watermark: response.high_watermark,
                                next_scan_sequence: response.next_scan_sequence,
                                has_more: response.has_more,
                                sync_complete: response.sync_complete,
                                cache_gap: response.cache_gap,
                                returned_messages: response.returned_messages,
                                gap_through_sequence: response.gap_through_sequence,
                            },
                            now_ms: now,
                        },
                    },
                };
                let _ = trigger_tx.send(input).await;
            });
        }
        SchedulerDecision::PurgePeerBreakpoints { peer } => {
            // Unauthorized expulsion (docs/09 §2.3): the scheduler has already
            // confirmed; delete all persisted breakpoints of this Peer here
            // (through the StoreWriter single writer, persistence semantics).
            let relay = Arc::clone(relay);
            tokio::spawn(async move {
                match relay.delete_peer_range_sync_breakpoints(peer).await {
                    Ok(count) if count > 0 => {
                        tracing::info!(peer = %peer, count, "purged peer range-sync breakpoints")
                    }
                    Err(error) => {
                        tracing::warn!(peer = %peer, %error, "failed to purge peer range-sync breakpoints")
                    }
                    _ => {}
                }
            });
        }
        SchedulerDecision::ReportUnrecoverableGap { route_id, gap_through_sequence, tried } => {
            // Unrecoverable report, surface 2: the log (docs/09 §5). Surface 1
            // is the metric counter (unrecoverable_gaps inside the state
            // machine). This decision spawns no async work; no spawn needed.
            tracing::warn!(
                route = %ocn_core::redact::fingerprint(&route_id),
                gap_through = gap_through_sequence,
                tried_peers = tried,
                "range sync gap unrecoverable with currently known relays"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::PeerId;
    use ocn_core::OcnError;

    #[test]
    fn page_request_uses_window_empty_known_ids_and_halving() {
        let config = SchedulerConfig::default();
        let request = build_page_request(
            &config,
            10_000_000,
            &[0x5a; 32],
            [1; 16],
            7,
            3,
            false,
        );
        assert_eq!(request.route_id, vec![0x5a; 32]);
        assert_eq!(request.window_start_ms, 10_000_000 - config.sync_window_ms);
        assert_eq!(request.window_end_ms, 10_000_000);
        assert!(request.known_message_ids.is_empty());
        assert_eq!(request.after_local_sequence, 3);
        assert_eq!(request.high_watermark, 7);
        assert_eq!(request.max_messages, 100);
        assert_eq!(request.max_bytes, 1_048_576);
        assert_eq!(request.sync_id, vec![1; 16]);
        let halved = build_page_request(&config, 10_000_000, &[0x5a; 32], [1; 16], 7, 3, true);
        assert_eq!(halved.max_messages, 50);
        assert_eq!(halved.max_bytes, 512 * 1024);
    }

    #[test]
    fn response_errors_map_to_failure_kinds() {
        assert_eq!(classify_response_error(3003), PageFailure::NotReady);
        assert_eq!(classify_response_error(4004), PageFailure::InvalidCursor);
        assert_eq!(classify_response_error(2002), PageFailure::Unauthorized);
        assert_eq!(classify_response_error(3002), PageFailure::Overloaded);
        assert_eq!(classify_response_error(4006), PageFailure::SyncLimit);
        assert_eq!(classify_response_error(1002), PageFailure::Transport);
    }

    #[test]
    fn transport_errors_distinguish_replication_failure() {
        assert_eq!(classify_transport_error(OcnError::ReplicationFailed), PageFailure::PersistFailed);
        assert_eq!(classify_transport_error(OcnError::RelayUnavailable), PageFailure::Transport);
    }

    #[test]
    fn jitter_stays_within_twenty_percent() {
        let mut counter = 0u64;
        let mut min = f64::MAX;
        let mut max = f64::MIN;
        for _ in 0..1_000 {
            let jittered = jitter_ms(10_000, &mut counter);
            let ratio = jittered as f64 / 10_000.0;
            min = min.min(ratio);
            max = max.max(ratio);
        }
        assert!(min >= 0.8 && max <= 1.2, "jitter within ±20%, got [{min}, {max}]");
    }

    #[tokio::test]
    async fn trigger_channel_full_does_not_block() {
        let (trigger_tx, trigger_rx) = tokio::sync::mpsc::channel::<SchedulerInput>(1);
        let (stats_tx, stats_rx) = tokio::sync::mpsc::channel(1);
        let handle = SchedulerDriverHandle { stats: stats_tx };
        // Fill the trigger channel
        trigger_tx.try_send(SchedulerInput::Tick { now_ms: 1 }).unwrap();
        // The handle offers no trigger; verify here that try_send returns Err
        // immediately when full (the Swarm loop relies on this semantics)
        assert!(trigger_tx.try_send(SchedulerInput::Tick { now_ms: 2 }).is_err());
        drop(trigger_rx);
        drop(stats_rx);
        drop(handle);
    }

    //
    // M3.5.4.1 Task A: StartHandshake budget semantics (upgrade the WeakSender
    // before taking a slot)
    //

    fn execute_params()
        -> (Arc<crate::node::RelayChannels>, SchedulerConfig, Arc<AtomicU64>, Arc<AtomicUsize>) {
        (
            Arc::new(crate::node::RelayChannels::unanswered()),
            SchedulerConfig::default(),
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicUsize::new(0)),
        )
    }

    /// A failed WeakSender upgrade (trigger channel closed) must not consume a
    /// handshake budget slot — the old implementation did fetch_add before the
    /// upgrade, so the failure path leaked a slot that would never be returned.
    #[tokio::test]
    async fn start_handshake_upgrade_failure_does_not_leak_budget_slot() {
        let (trigger_tx, _trigger_rx) = mpsc::channel::<SchedulerInput>(1);
        let trigger_weak = trigger_tx.downgrade();
        drop(trigger_tx); // only Weak left: the upgrade is guaranteed to fail
        let (relay, config, jitter, budget) = execute_params();
        let peers = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        execute(
            SchedulerDecision::StartHandshake { peer: PeerId::random() },
            &relay,
            &config,
            &trigger_weak,
            &jitter,
            &budget,
            &peers,
        )
        .await;
        assert_eq!(
            budget.load(Ordering::SeqCst),
            0,
            "a failed weak upgrade must not consume a handshake budget slot"
        );
    }

    /// Normal path: executing the decision takes a slot; once the handshake
    /// ends (no one answers -> RelayUnavailable -> HandshakeFailed fed back),
    /// the slot is returned.
    #[tokio::test]
    async fn start_handshake_takes_and_releases_budget_slot() {
        let (trigger_tx, mut trigger_rx) = mpsc::channel::<SchedulerInput>(4);
        let trigger_weak = trigger_tx.downgrade();
        let (relay, config, jitter, budget) = execute_params();
        let peers = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        execute(
            SchedulerDecision::StartHandshake { peer: PeerId::random() },
            &relay,
            &config,
            &trigger_weak,
            &jitter,
            &budget,
            &peers,
        )
        .await;
        assert_eq!(budget.load(Ordering::SeqCst), 1, "slot taken as soon as the decision executes");
        match trigger_rx.recv().await.expect("runner feeds back a result") {
            SchedulerInput::HandshakeFailed { .. } => {}
            other => panic!("unanswered handshake must feed back HandshakeFailed, got {other:?}"),
        }
        assert_eq!(budget.load(Ordering::SeqCst), 0, "slot released after the runner finishes");
        drop(trigger_tx);
    }
}
