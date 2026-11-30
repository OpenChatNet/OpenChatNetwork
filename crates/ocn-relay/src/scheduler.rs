//! M3.5.4 Anti-Entropy scheduler: pure decision state machine.
//! No I/O, no clock reads (`now_ms` arrives inside every input), no RNG —
//! deterministic unit testing per docs/08 §2.

use std::collections::{HashMap, HashSet, VecDeque};

use libp2p::PeerId;
use ocn_proto::v1::NodeRole;
use sha2::{Digest, Sha256};

/// Engineering initial values, not protocol SLAs (docs/08 §11).
#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    pub anti_entropy_interval_ms: u64,
    pub sync_window_ms: u64,
    pub pending_cap_global: usize,
    pub pending_cap_per_peer: usize,
    pub active_cap_global: usize,
    pub active_cap_per_peer: usize,
    pub fresh_after_success_ms: u64,
    pub handshake_retry_max: u32,
    pub backoff_base_ms: u64,
    pub backoff_cap_ms: u64,
    pub backoff_giveup: u32,
    pub subscribe_debounce_ms: u64,
    pub invalid_cursor_rebuild_max: u32,
    pub unauthorized_cooldown_ms: u64,
    pub not_ready_backoff_ms: u64,
    pub invalid_cursor_cooldown_ms: u64,
    pub giveup_cooldown_ms: u64,
    /// Idle eviction threshold for disconnected Peer state (docs/09 §6): a
    /// PeerState disconnected longer than this with no protective condition
    /// met is evicted (no hard cap, §6.5).
    pub peer_idle_evict_ms: u64,
    /// Throttle interval for the Peer cleanup scan (docs/09 §6).
    pub peer_cleanup_interval_ms: u64,
    /// Optional Range Sync peer allowlist: when non-empty, only listed Relay
    /// PeerIds are authorized to invoke `/ocn/range-sync/1.0.0`, preventing
    /// arbitrary clients from self-declaring `NodeRole::Relay`.
    pub allowed_range_sync_peers: HashSet<PeerId>,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            anti_entropy_interval_ms: 60_000,
            sync_window_ms: 600_000,
            pending_cap_global: 1024,
            pending_cap_per_peer: 8,
            active_cap_global: 16,
            active_cap_per_peer: 2,
            fresh_after_success_ms: 300_000,
            handshake_retry_max: 3,
            backoff_base_ms: 2_000,
            backoff_cap_ms: 60_000,
            backoff_giveup: 6,
            subscribe_debounce_ms: 5_000,
            invalid_cursor_rebuild_max: 3,
            unauthorized_cooldown_ms: 300_000,
            not_ready_backoff_ms: 2_000,
            invalid_cursor_cooldown_ms: 60_000,
            giveup_cooldown_ms: 60_000,
            peer_idle_evict_ms: 3_600_000,
            peer_cleanup_interval_ms: 60_000,
            allowed_range_sync_peers: HashSet::new(),
        }
    }
}

/// Content fed back from Page Applied (docs/08 §6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageSummary {
    pub high_watermark: u64,
    pub next_scan_sequence: u64,
    pub has_more: bool,
    pub sync_complete: bool,
    pub cache_gap: bool,
    pub returned_messages: u32,
    /// When cache_gap=true, the sequence through which the gap extends (the
    /// responder's 4004 carries it back with the page); the unrecoverable
    /// report carries this value upward (docs/09 §4.2).
    pub gap_through_sequence: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageFailure {
    Transport,
    NotReady,
    InvalidCursor,
    Unauthorized,
    PersistFailed,
    Overloaded,
    SyncLimit,
}

/// Wake target of a RetryAfter; the Driver feeds back RetryDue after a
/// jittered delay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Wake {
    Handshake(PeerId),
    Task(PeerId, [u8; 32]),
}

/// Breakpoints loaded from the persistence layer at startup (docs/09 §2.4):
/// restored as pending tasks carrying the original sync_id/H/
/// next_scan_sequence; never overwrites existing pending/active tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoredBreakpoint {
    pub peer: PeerId,
    pub route_id: [u8; 32],
    pub sync_id: [u8; 16],
    pub high_watermark: u64,
    pub next_scan_sequence: u64,
}

#[derive(Debug, Clone)]
pub enum SchedulerInput {
    Tick { now_ms: u64 },
    PeerConnected { peer: PeerId, now_ms: u64 },
    PeerDisconnected { peer: PeerId, now_ms: u64 },
    HandshakeSucceeded { peer: PeerId, role: i32, supports_range_sync: bool, now_ms: u64 },
    HandshakeFailed { peer: PeerId, now_ms: u64 },
    PeerSubscribed { peer: PeerId, route_id: [u8; 32], now_ms: u64 },
    RoutePresent { route_id: [u8; 32] },
    RouteExpired { route_id: [u8; 32] },
    RouteActive { route_id: [u8; 32] },
    /// Trigger source 5 (reserved): gap from a trusted propagation digest. No
    /// component produces this event in the current stage.
    PropagationGap { route_id: [u8; 32], now_ms: u64 },
    PageApplied { peer: PeerId, route_id: [u8; 32], page: PageSummary, now_ms: u64 },
    PageFailed { peer: PeerId, route_id: [u8; 32], failure: PageFailure, now_ms: u64 },
    RetryDue { wake: Wake, now_ms: u64 },
    /// Startup breakpoint restoration (M3.5.5, docs/09 §2.4): injected by the
    /// driver after it loads persisted breakpoints at startup.
    RestoreBreakpoints { items: Vec<RestoredBreakpoint>, now_ms: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchedulerDecision {
    StartHandshake { peer: PeerId },
    RunPage {
        peer: PeerId,
        route_id: [u8; 32],
        sync_id: [u8; 16],
        high_watermark: u64,
        after_local_sequence: u64,
        halved: bool,
    },
    /// The Driver sends `RetryDue` after a ±20% jitter delay.
    RetryAfter { delay_ms: u64, wake: Wake },
    /// Unauthorized formal expulsion (docs/09 §2.3): after the scheduler
    /// confirms, the Driver deletes all persisted breakpoints of this Peer
    /// (decision first; the deletion must carry persistence semantics).
    PurgePeerBreakpoints { peer: PeerId },
    /// E ⊆ tried and no active/pending recovery task: none of the currently
    /// known Relays can fill this gap (docs/09 §4.2). `tried` is the number of
    /// Peers already attempted in this recovery cycle.
    /// The Driver is responsible for the log warning (surface 2); the metric
    /// counting lives inside the state machine (surface 1).
    ReportUnrecoverableGap {
        route_id: [u8; 32],
        gap_through_sequence: u64,
        tried: usize,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchedulerMetrics {
    pub active_tasks: usize,
    pub pending_tasks: usize,
    pub per_peer_active: HashMap<PeerId, usize>,
    pub tasks_succeeded: u64,
    pub tasks_failed: u64,
    pub recovery_completed: u64,
    pub gap_reports: u64,
    pub cooldown_now: usize,
    pub deduped_requests: u64,
    pub rejected_queue: u64,
    /// Number of persisted breakpoints restored as pending tasks at startup
    /// (M3.5.5, docs/09 §2.4).
    pub restored_breakpoints: u64,
    /// Number of gaps judged unrecoverable (docs/09 §4.2, counted at most
    /// once per recovery cycle).
    pub unrecoverable_gaps: u64,
    /// Count of trigger events dropped when the trigger channel's queue was
    /// full (docs/08 §2). The pure state machine itself never increments this
    /// field — it cannot see channel drops; the Swarm-side `forward_trigger`
    /// increments it when `try_send` fails (a Relay-side atomic counter), and
    /// `RelayHandle::anti_entropy_stats()` adds it before returning the
    /// snapshot.
    pub dropped_triggers: u64,
    /// Number of disconnected Peers evicted by the idle cleanup (docs/09 §6).
    pub peers_evicted: u64,
    pub last_success_ms: HashMap<(PeerId, [u8; 32]), u64>,
}

/// M3.6.0 read-only instrumentation (docs/12 §2): SchedulerMetrics -> a single
/// JSON line. Pure function, hand-serialized (no serde dependency introduced
/// for instrumentation); scheduler_driver emits it every 5s with target
/// "ocn_metrics", and ocn-bench collect.rs pins its parsing on the
/// "t":"sched_metrics" tag (the tracing prefix is stripped by the parser).
pub fn metrics_json_line(m: &SchedulerMetrics) -> String {
    let peers = m
        .per_peer_active
        .iter()
        .map(|(peer, count)| format!("\"{peer}\":{count}"))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        concat!(
            "{{\"t\":\"sched_metrics\",\"active\":{},\"pending\":{},\"peers_active\":{{{}}},",
            "\"ok\":{},\"fail\":{},\"recovery\":{},\"gaps\":{},\"cooldown\":{},\"dedup\":{},",
            "\"rejected\":{},\"restored_bp\":{},\"unrecoverable\":{},\"dropped\":{}}}"
        ),
        m.active_tasks,
        m.pending_tasks,
        peers,
        m.tasks_succeeded,
        m.tasks_failed,
        m.recovery_completed,
        m.gap_reports,
        m.cooldown_now,
        m.deduped_requests,
        m.rejected_queue,
        m.restored_breakpoints,
        m.unrecoverable_gaps,
        m.dropped_triggers,
    )
}

/// Scheduler-side state of a single Peer (docs/08 §7).
#[derive(Debug, Clone, Default)]
struct PeerState {
    connected: bool,
    role: Option<i32>,
    supports_range_sync: bool,
    handshake_attempts: u32,
    peer_cooldown_until_ms: u64,
    /// Handshake retry backoff: `HandshakeFailed` sets it to now + backoff;
    /// reconnect/success clears it. Neither the Tick scan nor RetryDue may
    /// resend StartHandshake earlier than this moment (a decision dropped due
    /// to a full budget does not advance this moment; the recovery path is
    /// unaffected).
    handshake_not_before_ms: u64,
    /// Disconnection time (injected now_ms); cleared on reconnect. Used only
    /// by Peer cleanup (docs/09 §6.2).
    disconnected_at_ms: Option<u64>,
    subscribed_routes: HashSet<[u8; 32]>,
}

impl PeerState {
    fn eligible(&self, now_ms: u64) -> bool {
        self.connected
            && self.peer_cooldown_until_ms <= now_ms
            && self.role == Some(NodeRole::Relay as i32)
            && self.supports_range_sync
    }
}

/// Task waiting to be scheduled (docs/08 §5.1): keyed by (Peer, Route), see
/// `TaskKey`.
#[derive(Debug, Clone, Default)]
struct PendingTask {
    sync_id: Option<[u8; 16]>, // None = open a new snapshot at dispatch (H=0); continuation pages reuse the same id
    high_watermark: u64,
    next_scan_sequence: u64,
    consecutive_failures: u32,
    invalid_cursor_rebuilds: u32,
    halved: bool,
    recovery: bool,
    /// Consumed from Task 6 onward (dispatch-timeout cleanup judges by enqueue time).
    #[allow(dead_code)]
    enqueued_at_ms: u64,
}

/// Active task (docs/08 §5.1): advanced by `PageApplied`/`PageFailed` after dispatch.
#[derive(Debug, Clone)]
struct ActiveTask {
    sync_id: [u8; 16],
    high_watermark: u64,
    next_scan_sequence: u64,
    consecutive_failures: u32,
    invalid_cursor_rebuilds: u32,
    halved: bool,
    recovery: bool,
}

type TaskKey = (PeerId, [u8; 32]);

pub struct AntiEntropyScheduler {
    config: SchedulerConfig,
    peers: HashMap<PeerId, PeerState>,
    metrics: SchedulerMetrics,
    pending: HashMap<TaskKey, PendingTask>,
    /// FIFO dispatch order.
    pending_order: VecDeque<TaskKey>,
    active: HashMap<TaskKey, ActiveTask>,
    cooldown: HashMap<TaskKey, u64 /*until_ms*/>,
    fresh: HashMap<TaskKey, u64 /*until_ms*/>,
    known_routes: HashSet<[u8; 32]>,
    active_routes: HashSet<[u8; 32]>,
    subscribed_seen: HashMap<TaskKey, u64>,
    /// Routes currently in gap recovery: marked by on_cache_gap when recovery
    /// candidates exist, cleared once the recovery task reports sync_complete
    /// (docs/08 §7 cache_gap row).
    route_recovery: HashSet<[u8; 32]>,
    /// Peers already attempted per Route in the current recovery cycle
    /// (docs/09 §4.1): the Peer that reported the gap enters the set
    /// immediately, and a recovery candidate enters when it actually acquires
    /// execution quota (RunPage dispatch) — merely being enqueued does not
    /// count as attempted. In-memory state, never persisted; cleared on
    /// recovery success and re-arming (PeerSubscribed/PropagationGap)
    /// (docs/09 §4.3).
    route_tried: HashMap<[u8; 32], HashSet<PeerId>>,
    last_inspect_ms: u64,
    /// Monotonic counter for next_sync_id (first 8 bytes of the deterministic id).
    sync_counter: u64,
    /// Time of the last Peer cleanup scan (docs/09 §6): cleanup is throttled by
    /// peer_cleanup_interval_ms.
    last_peer_cleanup_ms: u64,
}

impl AntiEntropyScheduler {
    pub fn new(config: SchedulerConfig) -> Self {
        Self {
            config,
            peers: HashMap::new(),
            metrics: SchedulerMetrics::default(),
            pending: HashMap::new(),
            pending_order: VecDeque::new(),
            active: HashMap::new(),
            cooldown: HashMap::new(),
            fresh: HashMap::new(),
            known_routes: HashSet::new(),
            active_routes: HashSet::new(),
            subscribed_seen: HashMap::new(),
            route_recovery: HashSet::new(),
            route_tried: HashMap::new(),
            last_inspect_ms: 0,
            sync_counter: 0,
            last_peer_cleanup_ms: 0,
        }
    }

    pub fn metrics(&self) -> SchedulerMetrics {
        let mut metrics = self.metrics.clone();
        metrics.active_tasks = self.active.len();
        metrics.pending_tasks = self.pending.len();
        metrics.cooldown_now = self.cooldown.len();
        metrics.per_peer_active = self.active.keys().fold(HashMap::new(), |mut acc, (p, _)| {
            *acc.entry(*p).or_insert(0) += 1;
            acc
        });
        metrics
    }

    pub fn on_input(&mut self, input: SchedulerInput) -> Vec<SchedulerDecision> {
        match input {
            SchedulerInput::RoutePresent { route_id } => {
                self.known_routes.insert(route_id);
                Vec::new()
            }
            SchedulerInput::RouteExpired { route_id } => {
                self.known_routes.remove(&route_id);
                self.pending.retain(|(_, r), _| *r != route_id);
                self.pending_order.retain(|(_, r)| *r != route_id);
                self.route_recovery.remove(&route_id);
                self.route_tried.remove(&route_id);
                self.fresh.retain(|(_, r), _| *r != route_id);
                Vec::new()
            }
            SchedulerInput::RouteActive { route_id } => {
                self.known_routes.insert(route_id);
                self.active_routes.insert(route_id);
                Vec::new()
            }
            SchedulerInput::PeerSubscribed { peer, route_id, now_ms } => {
                // Re-arming source 1 (docs/09 §4.3): a new Peer joins this
                // Route. Clear tried and keep active tasks and their execution
                // quota (the new recovery cycle counts from scratch).
                self.route_tried.remove(&route_id);
                self.on_peer_subscribed(peer, route_id, now_ms)
            }
            SchedulerInput::PropagationGap { route_id, now_ms } => {
                // Re-arming source 2 (docs/09 §4.3): a new propagation gap
                // trigger. Clear tried and keep active tasks. Trigger source 5
                // (reserved, docs/08 §3): a merely-present Route is also
                // eligible (§4 item 1).
                self.route_tried.remove(&route_id);
                for peer in self.candidates_for_route(route_id, now_ms) {
                    self.enqueue_candidate(peer, route_id, now_ms, true);
                }
                self.try_dispatch(now_ms)
            }
            SchedulerInput::Tick { now_ms } => self.on_tick(now_ms),
            SchedulerInput::PeerConnected { peer, now_ms } => self.on_peer_connected(peer, now_ms),
            SchedulerInput::PeerDisconnected { peer, now_ms } => self.on_peer_disconnected(peer, now_ms),
            SchedulerInput::HandshakeSucceeded { peer, role, supports_range_sync, now_ms } => {
                self.on_handshake_succeeded(peer, role, supports_range_sync, now_ms)
            }
            SchedulerInput::HandshakeFailed { peer, now_ms } => self.on_handshake_failed(peer, now_ms),
            SchedulerInput::PageFailed { peer, route_id, failure, now_ms } => {
                self.on_page_failed(peer, route_id, failure, now_ms)
            }
            SchedulerInput::RetryDue { wake: Wake::Handshake(peer), now_ms } => {
                let Some(state) = self.peers.get(&peer) else { return Vec::new() };
                if state.connected
                    && state.handshake_attempts < self.config.handshake_retry_max
                    // jitter can make RetryDue arrive early: if the backoff
                    // moment has not been reached, suppress it and let a later
                    // Tick scan resend after expiry
                    && now_ms >= state.handshake_not_before_ms
                {
                    return vec![SchedulerDecision::StartHandshake { peer }];
                }
                Vec::new()
            }
            SchedulerInput::RetryDue { wake: Wake::Task(peer, route_id), now_ms } => {
                if self.cooldown.get(&(peer, route_id)).is_some_and(|until| *until > now_ms) {
                    return Vec::new(); // backoff/cooldown not yet expired: do not revive
                }
                self.try_dispatch(now_ms)
            }
            SchedulerInput::RestoreBreakpoints { items, now_ms: _ } => {
                for item in items {
                    let key = (item.peer, item.route_id);
                    if self.pending.contains_key(&key) || self.active.contains_key(&key) {
                        continue; // task already exists: the restored item does not overwrite existing scheduling
                    }
                    if self.pending.len() >= self.config.pending_cap_global {
                        // Restored items that do not fit create no task; the
                        // breakpoint rows are reclaimed by the expiry mechanism
                        // (docs/09 §2.4).
                        continue;
                    }
                    self.pending.insert(
                        key,
                        PendingTask {
                            sync_id: Some(item.sync_id),
                            high_watermark: item.high_watermark,
                            next_scan_sequence: item.next_scan_sequence,
                            ..Default::default()
                        },
                    );
                    self.pending_order.push_back(key);
                    self.metrics.restored_breakpoints += 1;
                }
                // Note: do not run try_dispatch here — restoration happens at
                // startup (before the event loop, when no Peer is eligible
                // yet), and try_dispatch would remove pending tasks whose peer
                // is not yet eligible; a restored task must stay in pending
                // until the peer reconnects and handshakes successfully (the
                // merged enqueue of trigger source 1 preserves the original
                // sync_id breakpoint).
                Vec::new()
            }
            SchedulerInput::PageApplied { peer, route_id, page, now_ms } => {
                let key = (peer, route_id);
                let Some(task) = self.active.get_mut(&key) else {
                    return Vec::new(); // late result (task already removed)
                };
                if page.high_watermark != 0 {
                    task.high_watermark = page.high_watermark; // pin H on the first page
                }
                let recovery = task.recovery;
                if page.cache_gap {
                    // gap handling is finalized in Task 6; for now stop the task and use the filler stub (docs/08 §7)
                    return self.on_cache_gap(peer, route_id, recovery, page.gap_through_sequence, now_ms);
                }
                task.next_scan_sequence = page.next_scan_sequence;
                if page.sync_complete || !page.has_more {
                    self.active.remove(&key);
                    self.metrics.tasks_succeeded += 1;
                    if recovery {
                        self.metrics.recovery_completed += 1;
                        self.route_recovery.remove(&route_id);
                        // This gap is closed: tried history no longer constrains the next cycle (docs/09 §4.1)
                        self.route_tried.remove(&route_id);
                    }
                    self.metrics.last_success_ms.insert(key, now_ms);
                    self.fresh.insert(key, now_ms + self.config.fresh_after_success_ms);
                    // Success releases quota and route exclusivity: dispatch queued candidates immediately (Ruling C tail dispatch)
                    return self.try_dispatch(now_ms);
                }
                let decision = SchedulerDecision::RunPage {
                    peer,
                    route_id,
                    sync_id: task.sync_id,
                    high_watermark: task.high_watermark,
                    after_local_sequence: task.next_scan_sequence,
                    halved: task.halved,
                };
                if recovery {
                    // Only actually acquiring execution quota counts as
                    // attempted (docs/09 §4.1): being selected but not executed
                    // does not enter tried, preventing repeated selection of
                    // the same Peer.
                    self.route_tried.entry(route_id).or_default().insert(peer);
                }
                vec![decision]
            }
        }
    }

    fn on_peer_connected(&mut self, peer: PeerId, now_ms: u64) -> Vec<SchedulerDecision> {
        let state = self.peers.entry(peer).or_default();
        state.connected = true;
        state.handshake_attempts = 0; // reset on reconnect (docs/08 §7 Peer disconnected row)
        // Sessions exist per connection: a reconnect must re-handshake before
        // dispatch (trigger source 3 "reconnection recovery" is carried by the
        // re-handshake path: PeerConnected → StartHandshake →
        // HandshakeSucceeded → trigger source 1 produces candidates for all
        // active Routes and dispatches immediately). If dispatch reused the
        // pre-disconnect role directly, RunPage would arrive before the peer
        // recorded our session, be rejected with 2002, and trigger the default
        // 300s Peer-level cooldown.
        state.role = None;
        state.supports_range_sync = false;
        state.handshake_not_before_ms = 0; // new connection: can handshake immediately (backoff does not span connections)
        state.disconnected_at_ms = None; // cleared on reconnect: a connected Peer does not participate in cleanup (docs/09 §6.2)
        let _ = now_ms;
        vec![SchedulerDecision::StartHandshake { peer }]
    }

    fn on_peer_disconnected(&mut self, peer: PeerId, now_ms: u64) -> Vec<SchedulerDecision> {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.connected = false;
            state.disconnected_at_ms = Some(now_ms); // start of the idle-cleanup clock (docs/09 §6.2)
        }
        // Clear all pending/active entries of this Peer (Task 4's active is
        // cleared in lockstep by the retain calls)
        self.pending.retain(|(p, _), _| *p != peer);
        self.pending_order.retain(|(p, _)| *p != peer);
        self.active.retain(|(p, _), _| *p != peer);
        Vec::new()
    }

    fn on_handshake_succeeded(
        &mut self,
        peer: PeerId,
        role: i32,
        supports_range_sync: bool,
        now_ms: u64,
    ) -> Vec<SchedulerDecision> {
        let Some(state) = self.peers.get_mut(&peer) else { return Vec::new() };
        state.role = Some(role);
        state.supports_range_sync = supports_range_sync;
        state.handshake_attempts = 0;
        state.handshake_not_before_ms = 0;
        if !state.eligible(now_ms) {
            return Vec::new(); // Client / no range-sync support: no candidates
        }
        // Trigger source 1 (docs/08 §3): produce candidates for all active
        // Routes and dispatch immediately (Ruling A)
        let routes: Vec<[u8; 32]> = self.active_routes.iter().copied().collect();
        self.enqueue_all_routes(peer, now_ms, routes.into_iter());
        self.try_dispatch(now_ms)
    }

    fn on_peer_subscribed(
        &mut self,
        peer: PeerId,
        route_id: [u8; 32],
        now_ms: u64,
    ) -> Vec<SchedulerDecision> {
        let key = (peer, route_id);
        if let Some(seen) = self.subscribed_seen.get(&key) {
            if now_ms < seen + self.config.subscribe_debounce_ms {
                self.metrics.deduped_requests += 1;
                return Vec::new();
            }
        }
        self.subscribed_seen.insert(key, now_ms);
        if let Some(state) = self.peers.get_mut(&peer) {
            state.subscribed_routes.insert(route_id);
        }
        if !self.known_routes.contains(&route_id) {
            return Vec::new(); // local subscription not yet confirmed (docs/08 §3 trigger source 2)
        }
        if self.peers.get(&peer).is_some_and(|state| state.eligible(now_ms)) {
            self.enqueue_candidate(peer, route_id, now_ms, false);
            // Tail dispatch on the enqueue path (Ruling C); when pending
            // already exists, the merge is counted inside enqueue
            self.try_dispatch(now_ms)
        } else if self.peers.get(&peer).is_some_and(|state| state.connected) {
            vec![SchedulerDecision::StartHandshake { peer }]
        } else {
            Vec::new()
        }
    }

    fn on_tick(&mut self, now_ms: u64) -> Vec<SchedulerDecision> {
        if now_ms.saturating_sub(self.last_inspect_ms) >= self.config.anti_entropy_interval_ms {
            // Inspection (trigger source 4): every due inspection refreshes the cadence (Ruling C)
            self.last_inspect_ms = now_ms;
            let routes: Vec<[u8; 32]> = self.active_routes.iter().copied().collect();
            for route in routes {
                for peer in self.candidates_for_route(route, now_ms) {
                    self.enqueue_candidate(peer, route, now_ms, false);
                }
            }
            self.fresh.retain(|_, until| *until > now_ms);
            self.cooldown.retain(|_, until| *until > now_ms);
            self.subscribed_seen.retain(|_, seen| {
                now_ms < *seen + 2 * self.config.subscribe_debounce_ms
            });
        }
        if now_ms.saturating_sub(self.last_peer_cleanup_ms) >= self.config.peer_cleanup_interval_ms {
            self.last_peer_cleanup_ms = now_ms;
            self.sweep_idle_peers(now_ms);
        }
        let mut decisions = self.sweep_unhandshaked_peers(now_ms);
        // Dispatch is not constrained by the inspection interval (Ruling C)
        decisions.extend(self.try_dispatch(now_ms));
        decisions
    }

    /// Tick scan: resend StartHandshake to connected but not-yet-handshaked
    /// (role == None) Peers — this recovers decisions dropped when the
    /// Driver's in-flight handshake budget (HANDSHAKE_CAP) was full (otherwise
    /// such a Peer would never become eligible and its messages would never be
    /// pulled). attempts and the backoff gate keep genuinely failed Peers on
    /// their existing give-up/retry path: attempts only increments on
    /// HandshakeFailed (a dropped decision has attempts == 0 and does not
    /// advance handshake_not_before_ms), so the recovery path is unaffected by
    /// the backoff gate.
    /// At most one resend per Peer per tick.
    fn sweep_unhandshaked_peers(&mut self, now_ms: u64) -> Vec<SchedulerDecision> {
        self.peers
            .iter()
            .filter(|(_, state)| {
                state.connected
                    && state.role.is_none()
                    && state.handshake_attempts < self.config.handshake_retry_max
                    && now_ms >= state.handshake_not_before_ms
            })
            .map(|(peer, _)| SchedulerDecision::StartHandshake { peer: *peer })
            .collect()
    }

    /// Peer state cleanup (docs/09 §6): only clears the in-memory Peer table;
    /// does not touch route_recovery, route_tried, or SQLite breakpoints (two
    /// independent mechanisms). All protective conditions are **re-checked** at
    /// cleanup time — after disconnecting, a Peer may still accumulate new
    /// pending/active tasks or cooldowns; do not rely on the state snapshot
    /// taken at disconnect.
    fn sweep_idle_peers(&mut self, now_ms: u64) {
        let idle_cutoff = now_ms.saturating_sub(self.config.peer_idle_evict_ms);
        let evictable: Vec<PeerId> = self
            .peers
            .iter()
            .filter(|(peer, state)| {
                !state.connected
                    && state.disconnected_at_ms.is_some_and(|at| at <= idle_cutoff)
                    && !self.peer_is_protected(peer, state, now_ms)
            })
            .map(|(peer, _)| *peer)
            .collect();
        for peer in evictable {
            self.peers.remove(&peer);
            self.fresh.retain(|(p, _), _| *p != peer);
            self.subscribed_seen.retain(|(p, _), _| *p != peer);
            self.metrics.last_success_ms.retain(|(p, _), _| *p != peer);
            self.metrics.peers_evicted += 1;
        }
    }

    /// The three protective condition categories (docs/09 §6.1). connected is
    /// already filtered in the sweep's outer layer; the pending/active/task
    /// cooldown judgments all happen here, re-queried at scan time.
    fn peer_is_protected(&self, peer: &PeerId, state: &PeerState, now_ms: u64) -> bool {
        state.peer_cooldown_until_ms > now_ms
            || state.handshake_not_before_ms > now_ms
            || self.pending.keys().any(|(p, _)| p == peer)
            || self.active.keys().any(|(p, _)| p == peer)
            || self.cooldown.iter().any(|((p, _), until)| p == peer && *until > now_ms)
    }

    /// Enqueue a candidate; returns whether a recovery task currently exists
    /// for this key (newly enqueued, upgraded, or already flagged).
    fn enqueue_candidate(&mut self, peer: PeerId, route_id: [u8; 32], now_ms: u64, recovery: bool) -> bool {
        if !self.known_routes.contains(&route_id) {
            return false;
        }
        let key = (peer, route_id);
        if let Some(existing) = self.pending.get_mut(&key) {
            if recovery && !existing.recovery {
                // A gap recovery candidate upgrades an existing ordinary
                // candidate into a recovery task (Ruling F: the gap itself
                // shows this Route needs recovery); upgrading is not dedup.
                existing.recovery = true;
                return true;
            }
            // Pending merge (docs/08 §3 debounce, layer 2 of 2)
            self.metrics.deduped_requests += 1;
            return existing.recovery;
        }
        if !recovery && self.fresh.get(&key).is_some_and(|until| *until > now_ms) {
            self.metrics.deduped_requests += 1; // not needed this time (docs/08 §4 item 7)
            return false; // gap recovery candidates are not constrained by the fresh window (Ruling F)
        }
        if self.cooldown.get(&key).is_some_and(|until| *until > now_ms) {
            return false; // enqueue during cooldown is silently dropped; a trigger revives it after expiry
        }
        let per_peer = self.pending.keys().filter(|(p, _)| *p == peer).count();
        if per_peer >= self.config.pending_cap_per_peer
            || self.pending.len() >= self.config.pending_cap_global
        {
            self.metrics.rejected_queue += 1;
            return false;
        }
        self.pending.insert(
            key,
            PendingTask { enqueued_at_ms: now_ms, recovery, ..Default::default() },
        );
        self.pending_order.push_back(key);
        recovery
    }

    fn candidates_for_route(&self, route_id: [u8; 32], now_ms: u64) -> Vec<PeerId> {
        // Priority (docs/08 §8): Subscribed neighbors > eligible Relays whose
        // handshake succeeded most recently
        let mut subscribed = Vec::new();
        let mut others = Vec::new();
        for (peer, state) in &self.peers {
            if !state.eligible(now_ms) {
                continue;
            }
            if state.subscribed_routes.contains(&route_id) {
                subscribed.push(*peer);
            } else {
                others.push(*peer);
            }
        }
        subscribed.extend(others);
        subscribed
    }

    fn enqueue_all_routes(&mut self, peer: PeerId, now_ms: u64, routes: impl Iterator<Item = [u8; 32]>) {
        for route in routes {
            self.enqueue_candidate(peer, route, now_ms, false);
        }
    }

    fn on_handshake_failed(&mut self, peer: PeerId, now_ms: u64) -> Vec<SchedulerDecision> {
        let Some(state) = self.peers.get_mut(&peer) else { return Vec::new() };
        state.handshake_attempts += 1;
        if state.handshake_attempts >= self.config.handshake_retry_max {
            return Vec::new(); // give up, wait for the next PeerConnected
        }
        let backoff = self
            .config
            .backoff_base_ms
            .saturating_mul(1 << (state.handshake_attempts - 1).min(6))
            .min(self.config.backoff_cap_ms);
        // Backoff gate: neither the Tick scan nor RetryDue may resend the
        // handshake earlier than this moment (the Tick scan therefore does not
        // bypass handshake retry backoff, M3.5.4.1 requirement 3).
        state.handshake_not_before_ms = now_ms + backoff;
        vec![SchedulerDecision::RetryAfter { delay_ms: backoff, wake: Wake::Handshake(peer) }]
    }

    /// Restart anti-collision (docs/09 §2.4): sync_counter is seeded with the
    /// maximum of the first 8 bytes (big-endian u64) of the loaded breakpoints'
    /// sync_ids, so new task ids are strictly greater than old ones.
    pub fn restore_sync_counter(&mut self, seed: u64) {
        self.sync_counter = seed;
    }

    /// Deterministic sync_id: the counter as 8 big-endian bytes ‖ the first
    /// 8 bytes of sha256(peer‖route).
    pub(crate) fn next_sync_id(&mut self, peer: &PeerId, route_id: &[u8; 32]) -> [u8; 16] {
        self.sync_counter += 1;
        let mut hasher = Sha256::new();
        hasher.update(peer.to_bytes());
        hasher.update(route_id);
        let digest = hasher.finalize();
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&self.sync_counter.to_be_bytes());
        id[8..].copy_from_slice(&digest[..8]);
        id
    }

    /// FIFO dispatch: global ≤ active_cap_global, per Peer ≤
    /// active_cap_per_peer, one active task per Route at a time (across Peers;
    /// Ruling D1/D6: repeated triggers from the same Peer also stay queued and
    /// must not overwrite an existing active task); after skipping a saturated
    /// Peer, the scan continues (fairness).
    fn try_dispatch(&mut self, now_ms: u64) -> Vec<SchedulerDecision> {
        let mut decisions = Vec::new();
        let mut scanned = 0;
        while scanned < self.pending_order.len() {
            let key = self.pending_order[scanned];
            scanned += 1;
            let Some(task) = self.pending.get(&key) else {
                self.pending_order.remove(scanned - 1);
                scanned -= 1;
                continue;
            };
            if self.active.len() >= self.config.active_cap_global {
                break; // global quota exhausted, stop scanning
            }
            let (peer, route_id) = key;
            if !self.peers.get(&peer).is_some_and(|state| state.eligible(now_ms)) {
                if task.sync_id.is_some() {
                    // Breakpoint restoration task (docs/09 §2.4): the peer has
                    // not come back yet — stay in pending and wait, do not
                    // evict. An absent-peer item carrying sync_id can only come
                    // from RestoreBreakpoints (on_peer_disconnected already
                    // cleared that Peer's pending on disconnect); it cannot leak
                    // without bound: bounded by pending_cap_global, and the 24h
                    // breakpoint expiry purge eventually reclaims the persisted
                    // rows.
                    continue;
                }
                self.pending.remove(&key);
                self.pending_order.remove(scanned - 1);
                scanned -= 1;
                continue;
            }
            if self.active.keys().any(|(_, r)| *r == route_id) {
                continue; // one task per Route: stay queued, try again later
            }
            if self.active.keys().filter(|(p, _)| *p == peer).count()
                >= self.config.active_cap_per_peer
            {
                continue; // per-Peer quota: skip and keep scanning (fairness)
            }
            if !task.recovery && self.fresh.get(&key).is_some_and(|until| *until > now_ms) {
                // Gap recovery candidates are not constrained by the fresh
                // window (Ruling F, consistent with the enqueue side): having
                // just synced locally does not mean the peer can fill the gap.
                self.pending.remove(&key);
                self.pending_order.remove(scanned - 1);
                scanned -= 1;
                self.metrics.deduped_requests += 1;
                continue;
            }
            if self.cooldown.get(&key).is_some_and(|until| *until > now_ms) {
                continue; // in backoff/cooldown: stay queued, try again later (revived after expiry by RetryDue/triggers)
            }
            let mut task = task.clone();
            let sync_id = match task.sync_id {
                Some(id) => id,
                None => {
                    let id = self.next_sync_id(&peer, &route_id);
                    task.sync_id = Some(id);
                    id
                }
            };
            self.pending.remove(&key);
            self.pending_order.remove(scanned - 1);
            scanned -= 1;
            let active = ActiveTask {
                sync_id,
                high_watermark: task.high_watermark,
                next_scan_sequence: task.next_scan_sequence,
                consecutive_failures: task.consecutive_failures,
                invalid_cursor_rebuilds: task.invalid_cursor_rebuilds,
                halved: task.halved,
                recovery: task.recovery,
            };
            self.active.insert(key, active);
            if task.recovery {
                // Only actually acquiring execution quota counts as attempted
                // (docs/09 §4.1): being selected but not executed does not
                // enter tried, preventing repeated selection of the same Peer.
                self.route_tried.entry(route_id).or_default().insert(peer);
            }
            decisions.push(SchedulerDecision::RunPage {
                peer,
                route_id,
                sync_id,
                high_watermark: task.high_watermark,
                after_local_sequence: task.next_scan_sequence,
                halved: task.halved,
            });
        }
        decisions
    }

    /// cache_gap handling (Ruling F + docs/09 §4.1/§4.2): stop the task, count
    /// a gap, put the (Peer, Route) into `giveup_cooldown_ms` cooldown, add the
    /// gap-reporting Peer to tried, enqueue recovery candidates for the other
    /// eligible Peers (recovery=true, bypassing fresh, filtered by tried —
    /// after a failure do not repeatedly pick the same Peer) and dispatch
    /// immediately; mark `route_recovery` when recovery candidates exist. When
    /// no candidate is enqueued, distinguish two kinds of "no progress":
    /// E empty, or Peers still left to try (cooling / unhandshaked / awaiting
    /// with backoff) -> wait;
    /// E non-empty and E ⊆ tried and no active/pending recovery task ->
    /// ReportUnrecoverableGap (an M3.5.5 report; not counted as tasks_failed).
    fn on_cache_gap(
        &mut self,
        peer: PeerId,
        route_id: [u8; 32],
        recovery: bool,
        gap_through_sequence: u64,
        now_ms: u64,
    ) -> Vec<SchedulerDecision> {
        let key = (peer, route_id);
        self.active.remove(&key);
        self.metrics.gap_reports += 1;
        // Both the original gap Peer and failed recovery Peers enter tried
        // (docs/09 §4.1).
        self.route_tried.entry(route_id).or_default().insert(peer);
        if recovery {
            // This gap task was itself a recovery attempt that failed: clear
            // the flag first, and re-mark it after new recovery candidates
            // enqueue successfully (no residue when there are no candidates)
            self.route_recovery.remove(&route_id);
        }
        self.cooldown.insert(key, now_ms + self.config.giveup_cooldown_ms);
        let mut recovering = false;
        for other in self.candidates_for_route(route_id, now_ms) {
            if other == peer || self.route_tried.get(&route_id).is_some_and(|tried| tried.contains(&other)) {
                continue; // tried-set filter: after a failure do not repeatedly pick the same Peer
            }
            if self.enqueue_candidate(other, route_id, now_ms, true) {
                recovering = true;
            }
        }
        if recovering {
            self.route_recovery.insert(route_id);
            return self.try_dispatch(now_ms);
        }
        // No candidate enqueued: distinguish "E empty, or Peers still left to
        // try (cooling / unhandshaked / awaiting with backoff: wait)" from
        // "E non-empty and E ⊆ tried and no active/pending recovery task
        // (currently unrecoverable)" (docs/09 §4.2). E = candidates_for_route
        // (the eligible set: connected+handshaked+Relay+range-sync+no
        // Peer-level cooldown; task-level cooldowns and tried do not remove
        // Peers from E — a cooling Peer that has not been tried must wait,
        // not be declared dead).
        let eligible = self.candidates_for_route(route_id, now_ms);
        let has_active_recovery =
            self.active.iter().any(|((_, route), task)| *route == route_id && task.recovery);
        let has_pending_recovery =
            self.pending.iter().any(|((_, route), task)| *route == route_id && task.recovery);
        if !eligible.is_empty()
            && !has_active_recovery
            && !has_pending_recovery
            && eligible.iter().all(|p| self.route_tried.get(&route_id).is_some_and(|t| t.contains(p)))
        {
            self.metrics.unrecoverable_gaps += 1;
            let tried = self.route_tried[&route_id].len();
            return vec![SchedulerDecision::ReportUnrecoverableGap {
                route_id,
                gap_through_sequence,
                tried,
            }];
        }
        self.try_dispatch(now_ms)
    }

    /// Exponential backoff sequence (docs/08 §11): 2/4/8/16/32s, capped at
    /// `backoff_cap_ms`.
    pub(crate) fn backoff_for_failures(&self, failures: u32) -> u64 {
        let shift = failures.saturating_sub(1).min(5);
        self.config
            .backoff_base_ms
            .saturating_mul(1 << shift)
            .min(self.config.backoff_cap_ms)
    }

    /// Give up a task (docs/08 §7): enter cooldown and clear any pending left
    /// over for this key — a trigger may have enqueued new candidates before
    /// the failure feedback arrived; leaving them would bypass the cooldown
    /// and be dispatched immediately by try_dispatch.
    fn abandon_task(&mut self, key: TaskKey, now_ms: u64, cooldown_ms: u64) {
        self.pending.remove(&key);
        self.pending_order.retain(|k| *k != key);
        self.cooldown.insert(key, now_ms + cooldown_ms);
    }

    /// On failure, return to pending and enter backoff cooldown; the breakpoint
    /// (sync_id/H/next) and all counters are carried back.
    /// After `backoff_giveup` consecutive failures, give up (counts
    /// tasks_failed + a long cooldown).
    fn requeue_with_backoff(
        &mut self,
        key: TaskKey,
        mut task: ActiveTask,
        backoff_ms: u64,
        now_ms: u64,
    ) -> Vec<SchedulerDecision> {
        task.consecutive_failures += 1;
        if task.consecutive_failures >= self.config.backoff_giveup {
            self.metrics.tasks_failed += 1;
            self.abandon_task(key, now_ms, self.config.giveup_cooldown_ms);
            return Vec::new();
        }
        let pending = PendingTask {
            sync_id: Some(task.sync_id),
            high_watermark: task.high_watermark,
            next_scan_sequence: task.next_scan_sequence,
            consecutive_failures: task.consecutive_failures,
            invalid_cursor_rebuilds: task.invalid_cursor_rebuilds,
            halved: task.halved,
            recovery: task.recovery,
            enqueued_at_ms: now_ms,
        };
        self.pending.insert(key, pending);
        if !self.pending_order.contains(&key) {
            self.pending_order.push_back(key);
        }
        self.cooldown.insert(key, now_ms + backoff_ms);
        vec![SchedulerDecision::RetryAfter { delay_ms: backoff_ms, wake: Wake::Task(key.0, key.1) }]
    }

    /// Failure classification handling (docs/08 §7 table).
    fn on_page_failed(
        &mut self,
        peer: PeerId,
        route_id: [u8; 32],
        failure: PageFailure,
        now_ms: u64,
    ) -> Vec<SchedulerDecision> {
        let key = (peer, route_id);
        let Some(mut task) = self.active.remove(&key) else {
            return Vec::new(); // late result (task already removed)
        };
        match failure {
            PageFailure::Unauthorized => {
                // Clear all tasks of this Peer + a Peer-level 300s cooldown
                self.metrics.tasks_failed += 1;
                let until = now_ms + self.config.unauthorized_cooldown_ms;
                self.pending.retain(|(p, _), _| *p != peer);
                self.pending_order.retain(|(p, _)| *p != peer);
                self.active.retain(|(p, _), _| *p != peer);
                if let Some(state) = self.peers.get_mut(&peer) {
                    state.peer_cooldown_until_ms = until;
                }
                // The expulsion must be confirmed by this decision before all
                // persisted breakpoints of the Peer are deleted (docs/09
                // §2.3): the deletion runs through the Driver and carries
                // persistence semantics.
                vec![SchedulerDecision::PurgePeerBreakpoints { peer }]
            }
            PageFailure::InvalidCursor => {
                let rebuilds = task.invalid_cursor_rebuilds + 1;
                if rebuilds > self.config.invalid_cursor_rebuild_max {
                    self.metrics.tasks_failed += 1;
                    self.abandon_task(key, now_ms, self.config.invalid_cursor_cooldown_ms);
                    return Vec::new();
                }
                // Discard-breakpoint rebuild: a new sync_id is generated at
                // dispatch (H=0/after=0) and dispatched immediately; the new
                // session does not inherit the old backoff cooldown, so first
                // clear any cooldown left over for this key
                self.cooldown.remove(&key);
                self.pending.insert(
                    key,
                    PendingTask {
                        invalid_cursor_rebuilds: rebuilds,
                        recovery: task.recovery,
                        enqueued_at_ms: now_ms,
                        ..Default::default()
                    },
                );
                if !self.pending_order.contains(&key) {
                    self.pending_order.push_back(key);
                }
                self.try_dispatch(now_ms)
            }
            PageFailure::NotReady => {
                // Fixed 2s backoff, counted the same way until giveup
                self.requeue_with_backoff(key, task, self.config.not_ready_backoff_ms, now_ms)
            }
            PageFailure::Overloaded | PageFailure::SyncLimit => {
                task.halved = true;
                let backoff = self.backoff_for_failures(task.consecutive_failures + 1);
                self.requeue_with_backoff(key, task, backoff, now_ms)
            }
            PageFailure::Transport | PageFailure::PersistFailed => {
                // Breakpoint kept in the PendingTask (sync_id/H/next all carried back)
                let backoff = self.backoff_for_failures(task.consecutive_failures + 1);
                self.requeue_with_backoff(key, task, backoff, now_ms)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_proto::v1::NodeRole;

    fn config() -> SchedulerConfig {
        SchedulerConfig::default()
    }

    #[test]
    fn metrics_json_line_is_parseable_and_complete() {
        // M3.6.0 read-only instrumentation (docs/12 §2): hand-built JSON (no
        // serde dependency); parsing is pinned by ocn-bench collect.rs on the
        // "t":"sched_metrics" tag.
        let mut metrics = SchedulerMetrics::default();
        metrics.active_tasks = 1;
        metrics.pending_tasks = 2;
        metrics.tasks_succeeded = 4;
        metrics.tasks_failed = 5;
        metrics.recovery_completed = 6;
        metrics.gap_reports = 7;
        metrics.cooldown_now = 8;
        metrics.deduped_requests = 9;
        metrics.rejected_queue = 10;
        metrics.restored_breakpoints = 11;
        metrics.unrecoverable_gaps = 12;
        metrics.dropped_triggers = 13;
        let line = metrics_json_line(&metrics);
        let parsed: serde_json::Value = serde_json::from_str(&line).expect("valid JSON");
        assert_eq!(parsed["t"], "sched_metrics");
        assert_eq!(parsed["active"], 1);
        assert_eq!(parsed["pending"], 2);
        assert!(parsed["peers_active"].is_object());
        assert_eq!(parsed["ok"], 4);
        assert_eq!(parsed["fail"], 5);
        assert_eq!(parsed["recovery"], 6);
        assert_eq!(parsed["gaps"], 7);
        assert_eq!(parsed["cooldown"], 8);
        assert_eq!(parsed["dedup"], 9);
        assert_eq!(parsed["rejected"], 10);
        assert_eq!(parsed["restored_bp"], 11);
        assert_eq!(parsed["unrecoverable"], 12);
        assert_eq!(parsed["dropped"], 13);
    }

    #[test]
    fn fresh_scheduler_reports_zero_metrics_and_ignores_inputs() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 1_000 });
        assert!(decisions.is_empty());
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 0);
        assert_eq!(metrics.pending_tasks, 0);
        assert_eq!(metrics.tasks_succeeded, 0);
        assert_eq!(metrics.tasks_failed, 0);
    }

    #[test]
    fn default_config_matches_documented_constants() {
        let config = SchedulerConfig::default();
        assert_eq!(config.anti_entropy_interval_ms, 60_000);
        assert_eq!(config.sync_window_ms, 600_000);
        assert_eq!(config.pending_cap_global, 1024);
        assert_eq!(config.pending_cap_per_peer, 8);
        assert_eq!(config.active_cap_global, 16);
        assert_eq!(config.active_cap_per_peer, 2);
        assert_eq!(config.fresh_after_success_ms, 300_000);
        assert_eq!(config.handshake_retry_max, 3);
        assert_eq!(config.backoff_base_ms, 2_000);
        assert_eq!(config.backoff_cap_ms, 60_000);
        assert_eq!(config.backoff_giveup, 6);
        assert_eq!(config.subscribe_debounce_ms, 5_000);
        assert_eq!(config.invalid_cursor_rebuild_max, 3);
        assert_eq!(config.unauthorized_cooldown_ms, 300_000);
    }

    fn peer() -> PeerId {
        PeerId::random()
    }

    fn handshake_ok(peer: PeerId, now_ms: u64) -> SchedulerInput {
        SchedulerInput::HandshakeSucceeded {
            peer,
            role: NodeRole::Relay as i32,
            supports_range_sync: true,
            now_ms,
        }
    }

    const ROUTE: [u8; 32] = [0x5a; 32];
    const OTHER_ROUTE: [u8; 32] = [0x5b; 32];

    /// Handshake + activate ROUTE; returns the scheduler.
    fn ready() -> (AntiEntropyScheduler, PeerId) {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(handshake_ok(p, 2_000));
        (scheduler, p)
    }

    #[test]
    fn new_connected_peer_triggers_handshake() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
    }

    #[test]
    fn handshake_failure_retries_with_backoff_then_gives_up_until_reconnect() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        // Failure 1: retry after a 2s backoff
        let decisions = scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 2_000 });
        assert_eq!(
            decisions,
            vec![SchedulerDecision::RetryAfter {
                delay_ms: 2_000,
                wake: Wake::Handshake(p),
            }]
        );
        // RetryDue due: the second StartHandshake
        let decisions = scheduler.on_input(SchedulerInput::RetryDue {
            wake: Wake::Handshake(p),
            now_ms: 4_000,
        });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        // Failure 2: backoff 4s; failure 3: backoff 8s; failure 4 (over max=3): give up, wait for reconnect
        scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 5_000 });
        scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Handshake(p), now_ms: 9_000 });
        scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 10_000 });
        scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Handshake(p), now_ms: 18_000 });
        let decisions = scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 19_000 });
        assert!(decisions.is_empty(), "attempts exhausted: wait for reconnect");
        // Reconnect resets the counter and handshakes again
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 30_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
    }

    #[test]
    fn handshake_success_records_eligible_peer_and_reconnect_rehandshakes() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        let decisions = scheduler.on_input(handshake_ok(p, 2_000));
        assert!(decisions.is_empty(), "no active routes yet, no candidates");
        // Sessions exist per connection: a handshaked Peer that reconnects must
        // re-handshake (rather than dispatching directly with the
        // pre-disconnect role — that would send RunPage before the peer
        // recorded the session, and be rejected with 2002)
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 3_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
    }

    #[test]
    fn disconnected_peer_is_not_eligible() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(handshake_ok(p, 2_000));
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 3_000 });
        // After disconnect, this Peer no longer produces tasks (Task 3's
        // triggers check connected). Behavioral assertions live in Task 3;
        // here we just confirm PeerDisconnected does not panic and yields no
        // decisions.
        assert!(scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 3_500 }).is_empty());
    }

    #[test]
    fn handshake_success_enqueues_candidates_for_active_routes_only() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RoutePresent { route_id: ROUTE });
        // Only RoutePresent (no active): no candidates (docs/08 §4)
        scheduler.on_input(handshake_ok(p, 2_000));
        assert_eq!(scheduler.metrics().pending_tasks, 0);
        // Reconnect after RouteActive: the reconnect itself only triggers a
        // re-handshake, no dispatch (sessions exist per connection)
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 3_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        assert_eq!(scheduler.metrics().pending_tasks, 0);
        // Re-handshake succeeds (trigger source 1, carrying trigger source 3's
        // recovery semantics): candidates are produced and dispatched immediately
        let decisions = scheduler.on_input(handshake_ok(p, 3_500));
        assert!(decisions.iter().any(|d| matches!(
            d,
            SchedulerDecision::RunPage { peer, route_id, .. } if *peer == p && *route_id == ROUTE
        )));
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 1);
        assert_eq!(metrics.pending_tasks, 0);
    }

    #[test]
    fn repeated_triggers_merge_into_one_pending_task() {
        let (mut scheduler, p) = ready();
        for now_ms in [3_000u64, 3_100, 3_200] {
            scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms });
        }
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        assert_eq!(scheduler.metrics().deduped_requests, 2, "debounce window merges repeats");
    }

    #[test]
    fn subscribed_after_debounce_window_creates_new_candidate() {
        // A subscription after both the fresh window (1s) and the debounce
        // window (5s) expired produces a new candidate (not swallowed, not
        // deduped). The route is idle at this point, so per Ruling C the
        // candidate is dispatched immediately as a new task within the
        // subscription path (hence pending returns to zero instead of staying
        // queued — this deviation from D2's literal assertion is recorded in
        // the task report).
        let mut custom = config();
        custom.fresh_after_success_ms = 1_000;
        let mut scheduler = AntiEntropyScheduler::new(custom);
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(handshake_ok(p, 2_000)); // trigger source 1: dispatch immediately
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: p,
            route_id: ROUTE,
            page: PageSummary {
                high_watermark: 3,
                next_scan_sequence: 3,
                has_more: false,
                sync_complete: true,
                cache_gap: false,
                returned_messages: 3,
                gap_through_sequence: 0,
            },
            now_ms: 2_600,
        }); // success: fresh until 3_600
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms: 3_000 });
        assert_eq!(
            scheduler.metrics().deduped_requests, 1,
            "3_000 is still inside the fresh window (until 3_600): deduped"
        );
        let decisions = scheduler.on_input(SchedulerInput::PeerSubscribed {
            peer: p,
            route_id: ROUTE,
            now_ms: 8_100,
        }); // fresh expired (3_600 < 8_100) and outside the debounce window (3_000+5s): new candidate
        assert!(
            decisions.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })),
            "new candidate created, not deduped"
        );
        let metrics = scheduler.metrics();
        assert_eq!(metrics.deduped_requests, 1, "the 8_100 subscription was not counted as deduped");
        assert_eq!(metrics.active_tasks, 1);
        assert_eq!(metrics.pending_tasks, 0);
    }

    #[test]
    fn subscribed_to_unknown_route_is_ignored() {
        let (mut scheduler, p) = ready();
        scheduler.on_input(SchedulerInput::PeerSubscribed {
            peer: p,
            route_id: OTHER_ROUTE, // never RoutePresent/Active
            now_ms: 3_000,
        });
        assert_eq!(scheduler.metrics().pending_tasks, 0);
    }

    #[test]
    fn subscribed_from_unhandshaked_peer_triggers_handshake() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        let decisions = scheduler.on_input(SchedulerInput::PeerSubscribed {
            peer: p,
            route_id: ROUTE,
            now_ms: 2_000,
        });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        assert_eq!(scheduler.metrics().pending_tasks, 0);
    }

    #[test]
    fn tick_inspects_on_interval_and_enqueues_candidates() {
        let (mut scheduler, _p) = ready();
        // ready()'s handshake (trigger source 1) already dispatched: active=1,
        // pending=0 (Ruling D1)
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_500 }); // interval not reached: no inspection, dispatch idles
        assert_eq!(scheduler.metrics().pending_tasks, 0);
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_001 }); // first inspection: the route already has an active task (one task per route), candidate stays queued
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        scheduler.on_input(SchedulerInput::Tick { now_ms: 122_002 }); // genuinely the second inspection: merged
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        assert_eq!(scheduler.metrics().deduped_requests, 1, "second inspect merged");
    }

    #[test]
    fn propagation_gap_enqueues_for_present_route() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RoutePresent { route_id: ROUTE }); // present only, not active
        scheduler.on_input(handshake_ok(p, 2_000)); // trigger source 1 only looks at active Routes: no candidates
        let decisions = scheduler.on_input(SchedulerInput::PropagationGap { route_id: ROUTE, now_ms: 3_000 });
        // gap candidates dispatch immediately (Ruling D3)
        assert!(decisions.iter().any(|d| matches!(
            d,
            SchedulerDecision::RunPage { peer, .. } if *peer == p
        )));
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 1, "gap recovery may use a merely-present Route");
        assert_eq!(metrics.pending_tasks, 0);
    }

    #[test]
    fn queue_caps_reject_instead_of_growing() {
        let mut custom = config();
        custom.pending_cap_per_peer = 2;
        custom.pending_cap_global = 3;
        let mut scheduler = AntiEntropyScheduler::new(custom);
        let p1 = peer();
        let p2 = peer();
        for p in [p1, p2] {
            scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
            scheduler.on_input(handshake_ok(p, 2_000));
        }
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: OTHER_ROUTE });
        let third = [0x5c; 32];
        scheduler.on_input(SchedulerInput::RouteActive { route_id: third });
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 });
        // 3 active Routes × 2 Peers = 6 candidates, but the global cap is 3 and
        // the per-Peer cap is 2
        let metrics = scheduler.metrics();
        assert!(metrics.pending_tasks <= 3);
        assert!(metrics.rejected_queue >= 3, "excess candidates rejected and counted");
    }

    #[test]
    fn peer_disconnect_removes_its_pending_tasks() {
        let (mut scheduler, p) = ready();
        // The inspection enqueues a candidate again, but the route already has
        // an active task dispatched by the handshake (one task per route) ->
        // stays in pending
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 });
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 63_000 });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.pending_tasks, 0);
        assert_eq!(metrics.active_tasks, 0, "disconnect also clears this Peer's active tasks");
    }

    /// Trigger source 3 (reconnection recovery) is carried by the re-handshake
    /// path: a reconnect does not dispatch (sessions exist per connection,
    /// otherwise RunPage would arrive before the peer recorded the session and
    /// be rejected with 2002); after the re-handshake succeeds, trigger source
    /// 1 immediately produces candidates for active Routes and dispatches.
    #[test]
    fn reconnect_requires_rehandshake_before_dispatch() {
        let (mut scheduler, p) = ready(); // the handshake (trigger source 1) already dispatched the ROUTE task
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 3_000 });
        assert_eq!(scheduler.metrics().active_tasks, 0, "disconnect clears active tasks");
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 4_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        // Session not rebuilt: even when the inspection comes due, no task may
        // be produced or dispatched for this Peer (the Tick scan resending
        // StartHandshake is expected — re-handshake is precisely the
        // precondition for recovery)
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 });
        assert!(
            decisions.iter().all(|d| matches!(d, SchedulerDecision::StartHandshake { .. })),
            "unhandshaked peer must not dispatch RunPage"
        );
        let metrics = scheduler.metrics();
        assert_eq!(metrics.pending_tasks, 0);
        assert_eq!(metrics.active_tasks, 0);
        // Re-handshake succeeds: candidates dispatch immediately (recovery semantics carried here)
        let decisions = scheduler.on_input(handshake_ok(p, 62_100));
        assert!(decisions.iter().any(|d| matches!(
            d,
            SchedulerDecision::RunPage { peer, route_id, .. } if *peer == p && *route_id == ROUTE
        )));
        assert_eq!(scheduler.metrics().active_tasks, 1);
    }

    /// Recovery path after a full budget caused the Driver to drop a
    /// StartHandshake decision: the Tick scan resends StartHandshake to
    /// connected but unhandshaked (role == None) Peers (at most once per Peer
    /// per tick); a Peer whose attempts hit the cap takes the existing give-up
    /// path and the scan no longer resends.
    #[test]
    fn tick_rehandshakes_connected_unhandshaked_peers() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        // Simulate the Driver dropping the decision due to a full budget: feed back no handshake result
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 61_000 });
        assert_eq!(
            decisions,
            vec![SchedulerDecision::StartHandshake { peer: p }],
            "tick sweep recovers a dropped handshake decision"
        );
        // attempts gate: after genuine failures exhaust retry_max the give-up
        // path is entered, and the scan no longer resends
        for _ in 0..config().handshake_retry_max {
            scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 61_100 });
        }
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 122_000 });
        assert!(
            decisions.is_empty(),
            "peer at handshake_retry_max must stay in the giveup path"
        );
    }

    /// The Tick scan must not bypass handshake retry backoff (M3.5.4.1
    /// requirement 3): during the RetryAfter backoff period after
    /// HandshakeFailed, the scan does not resend; once the backoff expires it
    /// resumes. A decision dropped due to a full budget does not advance the
    /// backoff moment, so the recovery path is unaffected by this gate (proven
    /// by the previous test).
    #[test]
    fn handshake_backoff_gates_tick_sweep() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        // Failure 1: attempts=1, backoff 2s -> not_before = 2_000 + 2_000 = 4_000
        scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 2_000 });
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 3_000 });
        assert!(
            decisions.is_empty(),
            "tick sweep must not bypass the 2s handshake retry backoff"
        );
        // An early RetryDue (jitter 0.8x) is likewise suppressed by the backoff gate
        let decisions = scheduler.on_input(SchedulerInput::RetryDue {
            wake: Wake::Handshake(p),
            now_ms: 3_900,
        });
        assert!(decisions.is_empty(), "early RetryDue must be suppressed by backoff");
        // Backoff expired: the scan resumes resending
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 4_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        // Reconnect clears the backoff: re-handshake immediately
        scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 4_100 });
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 4_200 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
    }

    /// 12 Peers connect at once (> HANDSHAKE_CAP = 8): the budget-overflowing
    /// StartHandshake decisions are dropped by the Driver (invisible to the
    /// state machine); after the budget frees up, the Tick scan resends them,
    /// all 12 Peers eventually complete the handshake, and the Tick after
    /// completion no longer resends.
    #[test]
    fn twelve_peer_burst_all_eventually_complete_handshake() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let peers: Vec<PeerId> = (0..12).map(|_| PeerId::random()).collect();
        for (i, p) in peers.iter().enumerate() {
            let decisions =
                scheduler.on_input(SchedulerInput::PeerConnected { peer: *p, now_ms: 1_000 + i as u64 });
            assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: *p }]);
        }
        // The first 8 decisions execute and succeed (within budget); the last 4
        // are dropped by the budget — the state machine is unaware
        for p in peers.iter().take(8) {
            scheduler.on_input(handshake_ok(*p, 1_500));
        }
        // The Tick after the budget frees up: resends for exactly the 4 Peers whose handshake is incomplete
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 61_000 });
        let mut reswept: Vec<PeerId> = decisions
            .into_iter()
            .filter_map(|d| match d {
                SchedulerDecision::StartHandshake { peer } => Some(peer),
                _ => None,
            })
            .collect();
        reswept.sort();
        let mut expected = peers.iter().skip(8).copied().collect::<Vec<_>>();
        expected.sort();
        assert_eq!(reswept, expected, "sweep re-handshakes exactly the budget-dropped peers");
        // All 4 recovery handshakes succeed
        for p in peers.iter().skip(8) {
            scheduler.on_input(handshake_ok(*p, 61_500));
        }
        // After everything completes: the Tick no longer resends a handshake to any Peer
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 122_000 });
        assert!(
            decisions.iter().all(|d| !matches!(d, SchedulerDecision::StartHandshake { .. })),
            "completed handshakes must not be re-initiated by the tick sweep"
        );
    }

    /// A disconnected Peer must not be handshaked by the Tick scan (M3.5.4.1 requirement 5).
    #[test]
    fn disconnected_peer_is_not_swept_for_handshake() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 1_100 });
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 61_000 });
        assert!(
            decisions.is_empty(),
            "disconnected peers must not be handshaked by the tick sweep"
        );
    }

    //
    // Task 4: dispatch, quotas, fairness, sync_id, and the paging success path
    //

    #[test]
    fn handshake_trigger_dispatches_first_page_with_new_snapshot() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        // Trigger source 1 (Ruling D5): RunPage is returned by the
        // HandshakeSucceeded input itself
        let decisions = scheduler.on_input(handshake_ok(p, 2_000));
        assert_eq!(decisions.len(), 1);
        match &decisions[0] {
            SchedulerDecision::RunPage {
                peer,
                route_id,
                sync_id,
                high_watermark,
                after_local_sequence,
                halved,
            } => {
                assert_eq!(*peer, p);
                assert_eq!(*route_id, ROUTE);
                assert_eq!(sync_id.len(), 16);
                assert_eq!(*high_watermark, 0, "first page opens a new snapshot");
                assert_eq!(*after_local_sequence, 0);
                assert!(!*halved);
            }
            other => panic!("expected RunPage, got {other:?}"),
        }
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 1);
        assert_eq!(metrics.pending_tasks, 0);
        // A subsequent Tick (before the inspection interval) produces no decisions
        assert!(scheduler.on_input(SchedulerInput::Tick { now_ms: 2_600 }).is_empty());
    }

    #[test]
    fn sync_ids_are_deterministic_per_task_and_unique() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        let a = scheduler.next_sync_id(&p, &ROUTE);
        let b = scheduler.next_sync_id(&p, &ROUTE);
        assert_ne!(a, b, "counter prefix makes every task id unique");
    }

    #[test]
    fn page_applied_advances_breakpoint_and_requests_next_page() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        // The first page is dispatched by trigger source 1 (handshake) (Ruling D5)
        let first = scheduler.on_input(handshake_ok(p, 2_000)).into_iter().next().unwrap();
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: p,
            route_id: ROUTE,
            page: PageSummary {
                high_watermark: 7,
                next_scan_sequence: 2,
                has_more: true,
                sync_complete: false,
                cache_gap: false,
                returned_messages: 2,
                gap_through_sequence: 0,
            },
            now_ms: 3_000,
        });
        assert_eq!(decisions.len(), 1);
        match &decisions[0] {
            SchedulerDecision::RunPage { sync_id, high_watermark, after_local_sequence, .. } => {
                assert_eq!(*high_watermark, 7, "H fixed from first response");
                assert_eq!(*after_local_sequence, 2, "breakpoint advanced");
                if let SchedulerDecision::RunPage { sync_id: first_id, .. } = &first {
                    assert_eq!(sync_id, first_id, "same sync_id across pages");
                }
            }
            other => panic!("expected RunPage, got {other:?}"),
        }
    }

    #[test]
    fn sync_complete_closes_task_writes_fresh_and_counts_success() {
        let (mut scheduler, p) = ready();
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_600 });
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: p,
            route_id: ROUTE,
            page: PageSummary {
                high_watermark: 7,
                next_scan_sequence: 7,
                has_more: false,
                sync_complete: true,
                cache_gap: false,
                returned_messages: 7,
                gap_through_sequence: 0,
            },
            now_ms: 3_000,
        });
        assert!(decisions.is_empty());
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 0);
        assert_eq!(metrics.tasks_succeeded, 1);
        assert_eq!(metrics.last_success_ms.get(&(p, ROUTE)), Some(&3_000u64));
        // A re-trigger inside the fresh window counts as dedup (completing the
        // fresh test semantics of Task 3)
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms: 3_500 });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.pending_tasks, 0);
        assert_eq!(metrics.deduped_requests, 1);
    }

    #[test]
    fn empty_snapshot_completes_task() {
        let (mut scheduler, p) = ready();
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_600 });
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: p,
            route_id: ROUTE,
            page: PageSummary {
                high_watermark: 0,
                next_scan_sequence: 0,
                has_more: false,
                sync_complete: true,
                cache_gap: false,
                returned_messages: 0,
                gap_through_sequence: 0,
            },
            now_ms: 3_000,
        });
        assert!(decisions.is_empty(), "empty responder snapshot must complete, not loop");
        assert_eq!(scheduler.metrics().tasks_succeeded, 1);
    }

    #[test]
    fn global_active_cap_is_sixteen() {
        let mut custom = config();
        custom.active_cap_global = 3; // shrink for the test
        let mut scheduler = AntiEntropyScheduler::new(custom);
        // Dispatch happens at the handshake (trigger source 1), so decisions
        // from all inputs must be accumulated
        let mut all = Vec::new();
        let routes: Vec<[u8; 32]> = (0..4).map(|i| [0x60 + i; 32]).collect();
        for route in &routes {
            all.extend(scheduler.on_input(SchedulerInput::RouteActive { route_id: *route }));
        }
        for _ in 0..3 {
            let p = PeerId::random();
            all.extend(scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 }));
            all.extend(scheduler.on_input(handshake_ok(p, 2_000)));
        }
        all.extend(scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 }));
        let run_pages = all
            .iter()
            .filter(|d| matches!(d, SchedulerDecision::RunPage { .. }))
            .count();
        assert!(run_pages <= 3, "global active cap enforced");
        assert!(scheduler.metrics().active_tasks <= 3);
    }

    #[test]
    fn per_peer_active_cap_is_two() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let mut all = Vec::new();
        let routes: Vec<[u8; 32]> = (0..3).map(|i| [0x60 + i; 32]).collect();
        for route in &routes {
            all.extend(scheduler.on_input(SchedulerInput::RouteActive { route_id: *route }));
        }
        let p = peer();
        all.extend(scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 }));
        all.extend(scheduler.on_input(handshake_ok(p, 2_000)));
        all.extend(scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 }));
        let run_pages = all
            .iter()
            .filter(|d| matches!(d, SchedulerDecision::RunPage { .. }))
            .count();
        assert!(run_pages <= 2, "per-peer active cap enforced");
        assert_eq!(scheduler.metrics().per_peer_active.get(&p), Some(&2));
    }

    #[test]
    fn single_active_task_per_route_across_peers() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let mut all = Vec::new();
        all.extend(scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE }));
        let peers: Vec<PeerId> = (0..3).map(|_| PeerId::random()).collect();
        for p in &peers {
            all.extend(scheduler.on_input(SchedulerInput::PeerConnected { peer: *p, now_ms: 1_000 }));
            all.extend(scheduler.on_input(handshake_ok(*p, 2_000)));
        }
        all.extend(scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 }));
        let run_pages = all
            .iter()
            .filter(|d| matches!(d, SchedulerDecision::RunPage { .. }))
            .count();
        assert_eq!(run_pages, 1, "one active sync per route regardless of peer");
        assert_eq!(scheduler.metrics().active_tasks, 1);
    }

    #[test]
    fn dispatch_skips_saturated_peer_and_serves_others() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let mut all = Vec::new();
        let routes: Vec<[u8; 32]> = (0..3).map(|i| [0x60 + i; 32]).collect();
        for route in &routes {
            all.extend(scheduler.on_input(SchedulerInput::RouteActive { route_id: *route }));
        }
        let saturated = peer();
        let other = peer();
        // saturated enqueues 3 first (after hitting the per-Peer cap of 2, the
        // 3rd stays pending), other follows
        all.extend(scheduler.on_input(SchedulerInput::PeerConnected { peer: saturated, now_ms: 1_000 }));
        all.extend(scheduler.on_input(handshake_ok(saturated, 2_000)));
        all.extend(scheduler.on_input(SchedulerInput::PeerConnected { peer: other, now_ms: 1_000 }));
        all.extend(scheduler.on_input(handshake_ok(other, 2_000)));
        all.extend(scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 }));
        // saturated dispatches only 2; other still gets a task (not blocked by
        // the saturated peer at the head of the queue)
        let saturated_pages = all.iter().filter(|d| matches!(
            d, SchedulerDecision::RunPage { peer, .. } if *peer == saturated
        )).count();
        let other_pages = all.iter().filter(|d| matches!(
            d, SchedulerDecision::RunPage { peer, .. } if *peer == other
        )).count();
        assert_eq!(saturated_pages, 2);
        assert!(other_pages >= 1, "fairness: later peer is not starved");
    }

    #[test]
    fn empty_local_cache_is_never_a_skip_reason() {
        // There is no "skip when the local cache is empty" path: a new task
        // (no local state at all) is dispatched as usual.
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        // RunPage is returned by trigger source 1 (handshake) (Ruling D5)
        let decisions = scheduler.on_input(handshake_ok(p, 2_000));
        assert!(decisions.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
        assert!(scheduler.on_input(SchedulerInput::Tick { now_ms: 2_600 }).is_empty());
    }

    //
    // Task 5: failure classification, exponential backoff, give-up/rebuild/purge rules
    //

    /// Dispatch one page request and feed back one failure; returns (the RunPage
    /// at dispatch, the decisions produced by the failure feedback).
    /// Note: ready()'s handshake input has already dispatched the first page
    /// (Ruling D5) and the first iteration's Tick yields no decisions, so an
    /// equivalent RunPage is constructed from the existing active task;
    /// subsequent iterations produce a new RunPage via the Tick's tail dispatch
    /// of the pending task that returned after failure.
    fn dispatch_then_fail(
        scheduler: &mut AntiEntropyScheduler,
        p: PeerId,
        failure: PageFailure,
        now_ms: u64,
    ) -> (Option<SchedulerDecision>, Vec<SchedulerDecision>) {
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms });
        let run = decisions
            .into_iter()
            .find(|d| matches!(d, SchedulerDecision::RunPage { .. }))
            .or_else(|| {
                scheduler.active.get(&(p, ROUTE)).map(|task| SchedulerDecision::RunPage {
                    peer: p,
                    route_id: ROUTE,
                    sync_id: task.sync_id,
                    high_watermark: task.high_watermark,
                    after_local_sequence: task.next_scan_sequence,
                    halved: task.halved,
                })
            });
        let feedback = scheduler.on_input(SchedulerInput::PageFailed {
            peer: p,
            route_id: ROUTE,
            failure,
            now_ms: now_ms + 100,
        });
        (run, feedback)
    }

    #[test]
    fn transport_failures_back_off_exponentially() {
        let (mut scheduler, p) = ready();
        let (first, _) = dispatch_then_fail(&mut scheduler, p, PageFailure::Transport, 2_600);
        let first_id = match first.unwrap() {
            SchedulerDecision::RunPage { sync_id, .. } => sync_id,
            other => panic!("{other:?}"),
        };
        // Failure 1: 2s; the RetryDue retry when due keeps the breakpoint and sync_id
        let decisions = scheduler.on_input(SchedulerInput::RetryDue {
            wake: Wake::Task(p, ROUTE),
            now_ms: 4_800,
        });
        match &decisions[0] {
            SchedulerDecision::RunPage { sync_id, .. } => assert_eq!(*sync_id, first_id),
            other => panic!("{other:?}"),
        }
        scheduler.on_input(SchedulerInput::PageFailed {
            peer: p, route_id: ROUTE, failure: PageFailure::Transport, now_ms: 5_000,
        });
        scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: 9_100 });
        scheduler.on_input(SchedulerInput::PageFailed {
            peer: p, route_id: ROUTE, failure: PageFailure::Transport, now_ms: 9_200,
        });
        // Failure 3's backoff is 8s (exponential): a RetryDue that has not come
        // due (cooling until 17_200) does not dispatch
        let decisions = scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: 9_300 });
        assert!(decisions.is_empty(), "cooldown not expired yet (8s backoff)");
        let decisions = scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: 17_300 });
        assert!(decisions.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
    }

    #[test]
    fn backoff_sequence_is_two_four_eight_sixteen_thirty_two_capped() {
        let scheduler = AntiEntropyScheduler::new(config());
        assert_eq!(scheduler.backoff_for_failures(1), 2_000);
        assert_eq!(scheduler.backoff_for_failures(2), 4_000);
        assert_eq!(scheduler.backoff_for_failures(3), 8_000);
        assert_eq!(scheduler.backoff_for_failures(4), 16_000);
        assert_eq!(scheduler.backoff_for_failures(5), 32_000);
        assert_eq!(scheduler.backoff_for_failures(6), 60_000, "capped at 60s");
        assert_eq!(scheduler.backoff_for_failures(9), 60_000);
    }

    #[test]
    fn giveup_after_six_consecutive_failures() {
        let (mut scheduler, p) = ready();
        let mut now = 2_600u64;
        for _ in 0..6 {
            dispatch_then_fail(&mut scheduler, p, PageFailure::Transport, now);
            now += 70_000; // enough to clear any backoff
            scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: now });
        }
        let metrics = scheduler.metrics();
        assert_eq!(metrics.tasks_failed, 1, "task given up after 6 consecutive failures");
        assert_eq!(metrics.active_tasks, 0);
        assert_eq!(metrics.pending_tasks, 0);
        // Triggers inside the cooldown (until 412_700) do not revive: the
        // enqueue is blocked by the cooldown gate and must not be dispatched
        // early by the tail dispatch either
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms: 360_000 });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.pending_tasks, 0);
        assert_eq!(metrics.active_tasks, 0);
        // After the cooldown expires, a trigger revives it (preserving the original intent intact)
        scheduler.on_input(SchedulerInput::Tick { now_ms: now });
        assert_eq!(scheduler.metrics().active_tasks, 1, "cooldown expired, trigger revives the task");
    }

    #[test]
    fn backoff_holds_against_other_trigger_sources() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: OTHER_ROUTE });
        // Trigger source 1: each of the two Routes dispatches one active task (per-Peer cap 2)
        scheduler.on_input(handshake_ok(p, 2_000));
        assert_eq!(scheduler.metrics().active_tasks, 2);
        // ROUTE fails once: 2s backoff (cooling until 4_700), the task returns
        // to pending carrying its breakpoint
        scheduler.on_input(SchedulerInput::PageFailed {
            peer: p, route_id: ROUTE, failure: PageFailure::Transport, now_ms: 2_700,
        });
        // OTHER_ROUTE succeeds inside the backoff window: the success path's
        // tail dispatch must not dispatch ROUTE early
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: p,
            route_id: OTHER_ROUTE,
            page: PageSummary {
                high_watermark: 1, next_scan_sequence: 1,
                has_more: false, sync_complete: true, cache_gap: false, returned_messages: 1,
                gap_through_sequence: 0,
            },
            now_ms: 3_000,
        });
        assert!(decisions.is_empty(), "cooldown-locked task must not dispatch early");
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 0);
        assert_eq!(metrics.pending_tasks, 1, "task stays queued through the backoff window");
        // After the cooldown expires, RetryDue dispatches normally
        let decisions = scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: 4_800 });
        assert!(decisions.iter().any(|d| matches!(
            d,
            SchedulerDecision::RunPage { route_id, .. } if *route_id == ROUTE
        )));
        assert_eq!(scheduler.metrics().active_tasks, 1);
    }

    #[test]
    fn invalid_cursor_rebuilds_with_fresh_sync_id_then_cooldowns() {
        let (mut scheduler, p) = ready();
        let (first, rebuild) = dispatch_then_fail(&mut scheduler, p, PageFailure::InvalidCursor, 2_600);
        let first_id = match first.unwrap() {
            SchedulerDecision::RunPage { sync_id, .. } => sync_id,
            other => panic!("{other:?}"),
        };
        // The rebuild dispatches immediately (no backoff; the decision is
        // returned by the PageFailed input itself), and sync_id must change
        match &rebuild[0] {
            SchedulerDecision::RunPage { sync_id, high_watermark, after_local_sequence, .. } => {
                assert_ne!(*sync_id, first_id, "rebuild must open a fresh sync session");
                assert_eq!(*high_watermark, 0);
                assert_eq!(*after_local_sequence, 0);
            }
            other => panic!("{other:?}"),
        }
        // More than 3 consecutive rebuilds: cooldown, no infinite retry
        let mut now = 2_800u64;
        for _ in 0..3 {
            dispatch_then_fail(&mut scheduler, p, PageFailure::InvalidCursor, now);
            now += 10;
            scheduler.on_input(SchedulerInput::Tick { now_ms: now });
        }
        let metrics = scheduler.metrics();
        assert_eq!(metrics.tasks_failed, 1);
        assert_eq!(metrics.pending_tasks, 0);
        assert_eq!(metrics.active_tasks, 0);
    }

    #[test]
    fn unauthorized_purges_peer_tasks_and_cooldowns_peer() {
        let (mut scheduler, p) = ready();
        scheduler.on_input(SchedulerInput::RouteActive { route_id: OTHER_ROUTE });
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 });
        // ready()'s handshake already dispatched the ROUTE task (Ruling D5): the
        // inspection dispatches OTHER_ROUTE as well (active=2) and leaves one
        // pending candidate for the already-occupied ROUTE -> 3 total (the
        // brief wrote 2 because it did not count the handshake dispatch)
        assert_eq!(scheduler.metrics().pending_tasks + scheduler.metrics().active_tasks, 3);
        scheduler.on_input(SchedulerInput::PageFailed {
            peer: p, route_id: ROUTE, failure: PageFailure::Unauthorized, now_ms: 62_100,
        });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 0);
        assert_eq!(metrics.pending_tasks, 0, "all tasks of the peer purged");
        // Peer-level cooldown: the inspection no longer builds tasks for this Peer
        scheduler.on_input(SchedulerInput::Tick { now_ms: 200_000 });
        assert_eq!(scheduler.metrics().pending_tasks, 0, "peer cooldown 300s");
        scheduler.on_input(SchedulerInput::Tick { now_ms: 400_000 });
        // Cooldown expired: the inspection rebuilds candidates and dispatches
        // immediately per Ruling C (hence revival is asserted via the active
        // task count)
        assert!(
            scheduler.metrics().pending_tasks + scheduler.metrics().active_tasks > 0,
            "cooldown expired, inspect re-enqueues"
        );
    }

    #[test]
    fn persist_failure_keeps_breakpoint() {
        let (mut scheduler, p) = ready();
        let (first, _) = dispatch_then_fail(&mut scheduler, p, PageFailure::PersistFailed, 2_600);
        let first_id = match first.unwrap() {
            SchedulerDecision::RunPage { sync_id, .. } => sync_id,
            other => panic!("{other:?}"),
        };
        // Breakpoint kept: after RetryDue comes due, continuation uses the same
        // sync_id (both H and next carried back)
        let decisions = scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: 4_800 });
        match &decisions[0] {
            SchedulerDecision::RunPage { sync_id, .. } => assert_eq!(*sync_id, first_id),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn overloaded_and_sync_limit_set_halved_flag() {
        let (mut scheduler, p) = ready();
        dispatch_then_fail(&mut scheduler, p, PageFailure::Overloaded, 2_600);
        let decisions = scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: 4_800 });
        match &decisions[0] {
            SchedulerDecision::RunPage { halved, .. } => assert!(*halved),
            other => panic!("{other:?}"),
        }
    }

    //
    // Task 6: cache gap recovery and recovery-completion semantics
    //

    #[test]
    fn cache_gap_reports_and_recovers_via_another_peer() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        let b = peer();
        let c = peer();
        for p in [b, c] {
            scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        }
        // b handshakes first (trigger source 1, Ruling D5): RunPage is returned
        // by the HandshakeSucceeded input
        let decisions = scheduler.on_input(handshake_ok(b, 2_000));
        assert!(
            decisions.iter().any(|d| matches!(
                d,
                SchedulerDecision::RunPage { peer, route_id, .. } if *peer == b && *route_id == ROUTE
            )),
            "b dispatched first"
        );
        // c handshakes next: its candidate stays queued due to one task per
        // Route (across Peers)
        scheduler.on_input(handshake_ok(c, 2_000));
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        // b reports cache_gap (this page's messages were persisted, PageApplied semantics)
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: b,
            route_id: ROUTE,
            page: PageSummary {
                high_watermark: 9, next_scan_sequence: 4,
                has_more: false, sync_complete: false, cache_gap: true, returned_messages: 4,
                gap_through_sequence: 0,
            },
            now_ms: 62_500,
        });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.gap_reports, 1);
        // on_cache_gap tail dispatch (Ruling C): the recovery candidate (c) is
        // dispatched immediately; c, upgraded to a recovery task, occupies the
        // Route's single active slot
        match decisions.first() {
            Some(SchedulerDecision::RunPage { peer, .. }) => assert_eq!(*peer, c),
            other => panic!("recovery candidate for c expected, got {other:?}"),
        }
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 1, "recovery task for c dispatched immediately");
        assert_eq!(
            metrics.per_peer_active.get(&b).copied().unwrap_or(0),
            0,
            "gapped task removed"
        );
        // b is in gap cooldown: the next round of input builds no task for b
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_600 });
        let b_active = scheduler.metrics().per_peer_active.get(&b).copied().unwrap_or(0);
        assert_eq!(b_active, 0, "b is in gap cooldown");
        // The recovery task completes -> recovery_completed and the route_recovery flag cleared
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: c,
            route_id: ROUTE,
            page: PageSummary {
                high_watermark: 9, next_scan_sequence: 9,
                has_more: false, sync_complete: true, cache_gap: false, returned_messages: 5,
                gap_through_sequence: 0,
            },
            now_ms: 63_000,
        });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.recovery_completed, 1);
        assert_eq!(metrics.tasks_succeeded, 1);
    }

    #[test]
    fn gap_with_no_other_peer_reports_and_waits() {
        let (mut scheduler, p) = ready();
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_600 });
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: p,
            route_id: ROUTE,
            page: PageSummary {
                high_watermark: 9, next_scan_sequence: 4,
                has_more: false, sync_complete: false, cache_gap: true, returned_messages: 4,
                gap_through_sequence: 0,
            },
            now_ms: 3_000,
        });
        // M3.5.5: after a single-Peer gap, E={p} ⊆ tried and no pending
        // recovery task -> unrecoverable (previously it only waited; from Task
        // 5 on an explicit report is given).
        assert_eq!(
            decisions,
            vec![SchedulerDecision::ReportUnrecoverableGap {
                route_id: ROUTE,
                gap_through_sequence: 0,
                tried: 1,
            }]
        );
        assert_eq!(scheduler.metrics().gap_reports, 1);
        assert_eq!(scheduler.metrics().unrecoverable_gaps, 1);
        assert_eq!(scheduler.metrics().tasks_failed, 0);
    }

    // M3.5.5 Task 5: the tried set, the exhaustion judgment, and re-arming.
    // Reuses the existing helpers: config() / peer() / handshake_ok(p, t) (the
    // same setup pattern as cache_gap_reports_and_recovers_via_another_peer:
    // RouteActive -> PeerConnected×N -> handshake_ok in sequence; one task per
    // Route, the first to handshake holds the active task, the rest are pending
    // candidates).

    fn run_page_to(decisions: &[SchedulerDecision], target: PeerId) -> Option<&SchedulerDecision> {
        decisions.iter().find(|d| matches!(
            d,
            SchedulerDecision::RunPage { peer, .. } if *peer == target
        ))
    }

    fn setup_two_peers_with_a_active() -> (AntiEntropyScheduler, PeerId, PeerId) {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let (a, b) = (peer(), peer());
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        for p in [a, b] {
            scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        }
        assert!(run_page_to(&scheduler.on_input(handshake_ok(a, 2_000)), a).is_some());
        scheduler.on_input(handshake_ok(b, 2_100));
        (scheduler, a, b)
    }

    /// A PageSummary with a gap: cache_gap=true and the gap extends through `gap`.
    fn gap_page(gap: u64) -> PageSummary {
        PageSummary {
            high_watermark: 10, next_scan_sequence: 0, has_more: false,
            sync_complete: false, cache_gap: true, returned_messages: 0,
            gap_through_sequence: gap,
        }
    }

    #[test]
    fn recovery_gap_moves_to_next_candidate_not_back_to_tried_peer() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let (a, b, c) = (peer(), peer(), peer());
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        for p in [a, b, c] {
            scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        }
        assert!(run_page_to(&scheduler.on_input(handshake_ok(a, 2_000)), a).is_some());
        scheduler.on_input(handshake_ok(b, 2_100));
        scheduler.on_input(handshake_ok(c, 2_200));
        // a reports a gap: a enters tried, and the recovery candidate is
        // dispatched to b immediately.
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: a, route_id: ROUTE, page: gap_page(9), now_ms: 3_000,
        });
        assert!(run_page_to(&decisions, b).is_some(), "recovery candidate goes to b");
        // b's recovery task also reports a gap: switch to c, not back to a/b.
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: b, route_id: ROUTE, page: gap_page(9), now_ms: 4_000,
        });
        assert!(run_page_to(&decisions, c).is_some(), "next candidate is c");
        assert!(run_page_to(&decisions, a).is_none() && run_page_to(&decisions, b).is_none());
    }

    #[test]
    fn exhaustion_reports_unrecoverable_once_per_episode() {
        let (mut scheduler, a, b) = setup_two_peers_with_a_active();
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: a, route_id: ROUTE, page: gap_page(9), now_ms: 3_000,
        });
        // b's recovery task reports a gap: E={a,b} (the eligible set does not
        // filter by task cooldown), E ⊆ tried, no active/pending recovery task
        // -> unrecoverable, reported once.
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: b, route_id: ROUTE, page: gap_page(9), now_ms: 4_000,
        });
        assert_eq!(
            decisions,
            vec![SchedulerDecision::ReportUnrecoverableGap { route_id: ROUTE, gap_through_sequence: 9, tried: 2 }]
        );
        assert_eq!(scheduler.metrics().unrecoverable_gaps, 1);
        // No new trigger: a late duplicate input is not counted again (the task
        // is removed; PageApplied exits early).
        scheduler.on_input(SchedulerInput::PageApplied { peer: b, route_id: ROUTE, page: gap_page(9), now_ms: 5_000 });
        assert_eq!(scheduler.metrics().unrecoverable_gaps, 1);
    }

    #[test]
    fn gap_with_pending_recovery_task_waits_not_unrecoverable() {
        let (mut scheduler, a, b) = setup_two_peers_with_a_active();
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: a, route_id: ROUTE, page: gap_page(9), now_ms: 3_000,
        });
        // b's recovery task fails with a transport failure (not a gap): the
        // task returns to pending with a backoff (still a recovery task; b is
        // already in tried). A pending recovery task exists -> exhaustion is
        // not declared; wait for the retry (docs/09 §4.2 "Peer temporarily
        // cooling -> not yet treated as a permanent failure").
        let decisions = scheduler.on_input(SchedulerInput::PageFailed {
            peer: b, route_id: ROUTE, failure: PageFailure::Transport, now_ms: 4_000,
        });
        assert!(decisions.iter().all(|d| !matches!(d, SchedulerDecision::ReportUnrecoverableGap { .. })));
        assert_eq!(scheduler.metrics().unrecoverable_gaps, 0);
        assert_eq!(scheduler.metrics().pending_tasks, 1, "recovery task requeued with backoff");
    }

    #[test]
    fn gap_with_all_candidates_cooldown_waits_not_unrecoverable() {
        // The E-empty branch (docs/09 §4.2): when the gap arrives, the eligible
        // set E is empty -> wait, do not declare unrecoverable. Note E includes
        // the Peer that reported the gap itself (it was eligible when the task
        // was dispatched), so this test makes both ends unselectable: b enters
        // a Peer-level 300s cooldown via Unauthorized (a Peer-level cooldown
        // makes eligible=false, unlike the task-level cooldown which does not
        // remove a Peer from E); a, which held the active task, reconnects
        // (sessions exist per connection: role cleared, active task kept), so
        // it is also unhandshaked when its gap feedback arrives -> E={} -> wait.
        let mut scheduler = AntiEntropyScheduler::new(config());
        let (a, b) = (peer(), peer());
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        for p in [a, b] {
            scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        }
        // b handshakes first and takes the ROUTE task; Unauthorized expulsion ->
        // b Peer-level cooldown until 302_100
        assert!(run_page_to(&scheduler.on_input(handshake_ok(b, 2_000)), b).is_some());
        scheduler.on_input(SchedulerInput::PageFailed {
            peer: b, route_id: ROUTE, failure: PageFailure::Unauthorized, now_ms: 2_100,
        });
        // After b's expulsion ROUTE is idle: a's handshake takes over the active task
        assert!(run_page_to(&scheduler.on_input(handshake_ok(a, 2_200)), a).is_some());
        // a reconnects: role cleared, active task kept
        scheduler.on_input(SchedulerInput::PeerConnected { peer: a, now_ms: 2_400 });
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: a, route_id: ROUTE, page: gap_page(9), now_ms: 2_500,
        });
        assert!(decisions.iter().all(|d| !matches!(d, SchedulerDecision::ReportUnrecoverableGap { .. })));
        assert_eq!(scheduler.metrics().gap_reports, 1, "gap processed, not an early return");
        assert_eq!(scheduler.metrics().unrecoverable_gaps, 0);
    }

    #[test]
    fn rearm_on_new_subscription_clears_tried_keeps_active_tasks() {
        let (mut scheduler, a, b) = setup_two_peers_with_a_active();
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: a, route_id: ROUTE, page: gap_page(9), now_ms: 3_000,
        });
        // While b's recovery task is in flight, a new subscription to the Route
        // arrives: clear tried, leave active tasks alone.
        let active_before = scheduler.metrics().active_tasks;
        assert_eq!(active_before, 1);
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: peer(), route_id: ROUTE, now_ms: 3_500 });
        assert_eq!(scheduler.metrics().active_tasks, active_before, "re-arm keeps active tasks");
        // After re-arming, b reporting a gap no longer declares exhaustion
        // (tried was cleared; b merely re-enters tried).
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: b, route_id: ROUTE, page: gap_page(9), now_ms: 4_000,
        });
        assert_eq!(scheduler.metrics().unrecoverable_gaps, 0, "re-armed route is not exhausted");
    }

    #[test]
    fn recovery_success_clears_tried_and_route_state() {
        let (mut scheduler, a, b) = setup_two_peers_with_a_active();
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: a, route_id: ROUTE, page: gap_page(9), now_ms: 3_000,
        });
        // b's recovery succeeds: this gap is closed and tried is cleared.
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: b, route_id: ROUTE,
            page: PageSummary {
                high_watermark: 10, next_scan_sequence: 10, has_more: false,
                sync_complete: true, cache_gap: false, returned_messages: 5,
                gap_through_sequence: 0,
            },
            now_ms: 4_000,
        });
        assert_eq!(scheduler.metrics().recovery_completed, 1);
        // a's gap task cooldown of 60s has passed (3_000 + 60_000 < 64_000): a
        // new subscription triggers rebuilding a's task (deterministic
        // dispatch); when a gaps again -> tried has been cleared, so b can
        // become a recovery candidate again (no "all tried" memory).
        let decisions = scheduler.on_input(SchedulerInput::PeerSubscribed {
            peer: a, route_id: ROUTE, now_ms: 64_100,
        });
        assert!(run_page_to(&decisions, a).is_some(), "a re-armed after cooldown");
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: a, route_id: ROUTE, page: gap_page(9), now_ms: 65_000,
        });
        assert!(run_page_to(&decisions, b).is_some(), "cleared tried allows b again");
    }

    #[test]
    fn invalid_cursor_rebuild_preserves_recovery_flag() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RoutePresent { route_id: ROUTE }); // present only: the handshake produces no candidates
        scheduler.on_input(handshake_ok(p, 2_000));
        // PropagationGap produces recovery=true candidates and dispatches
        // immediately (Ruling D3)
        let gap = scheduler.on_input(SchedulerInput::PropagationGap { route_id: ROUTE, now_ms: 3_000 });
        assert!(gap.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
        // The recovery task hits InvalidCursor: the rebuild must not lose the recovery flag
        let rebuild = scheduler.on_input(SchedulerInput::PageFailed {
            peer: p,
            route_id: ROUTE,
            failure: PageFailure::InvalidCursor,
            now_ms: 3_500,
        });
        assert!(
            rebuild.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })),
            "rebuild dispatches immediately with a fresh sync session"
        );
        // The rebuilt task completes: counted as recovery_completed (not merely tasks_succeeded)
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: p,
            route_id: ROUTE,
            page: PageSummary {
                high_watermark: 5, next_scan_sequence: 5,
                has_more: false, sync_complete: true, cache_gap: false, returned_messages: 5,
                gap_through_sequence: 0,
            },
            now_ms: 4_000,
        });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.recovery_completed, 1, "rebuilt task keeps recovery semantics");
        assert_eq!(metrics.tasks_succeeded, 1);
    }

    // M3.5.5 Task 4: breakpoint restoration and sync_counter seeding
    // Reuses this module's existing helpers: config() / peer() /
    // handshake_ok(p, t) / ready() (scheduler.rs tests, the same set as the
    // cache_gap tests).

    #[test]
    fn restored_breakpoints_resume_with_persisted_sync_id_and_h() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        // The restore input precedes the connection: while the peer has not
        // come back, the task waits in pending (docs/09 §2.4).
        let decisions = scheduler.on_input(SchedulerInput::RestoreBreakpoints {
            items: vec![RestoredBreakpoint {
                peer: p,
                route_id: ROUTE,
                sync_id: [0xAB; 16],
                high_watermark: 77,
                next_scan_sequence: 33,
            }],
            now_ms: 1_000,
        });
        assert!(!decisions.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
        assert_eq!(scheduler.metrics().restored_breakpoints, 1);
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        // The Peer comes back and handshakes successfully: the restored task is
        // dispatched, with sync_id/H/after carried back verbatim.
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_500 });
        let decisions = scheduler.on_input(handshake_ok(p, 2_000));
        let run_page = decisions.iter().find_map(|d| match d {
            SchedulerDecision::RunPage { sync_id, high_watermark, after_local_sequence, .. } =>
                Some((*sync_id, *high_watermark, *after_local_sequence)),
            _ => None,
        });
        assert_eq!(run_page, Some(([0xAB; 16], 77, 33)));
    }

    #[test]
    fn restored_task_waits_for_unconnected_peer() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer(); // never connected
        let decisions = scheduler.on_input(SchedulerInput::RestoreBreakpoints {
            items: vec![RestoredBreakpoint { peer: p, route_id: ROUTE, sync_id: [1; 16], high_watermark: 5, next_scan_sequence: 2 }],
            now_ms: 1_000,
        });
        assert!(!decisions.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
        assert_eq!(scheduler.metrics().pending_tasks, 1, "restored task waits in pending");
    }

    /// The Tick-driven try_dispatch must not evict a restored task whose peer
    /// has not come back (fix round 1, docs/09 §2.4): the driver Ticks every
    /// 500ms, so the restored task must survive any number of Ticks until the
    /// peer reconnects, and its dispatch on reconnect must carry the persisted
    /// breakpoint back verbatim.
    #[test]
    fn tick_does_not_evict_restored_task_for_unconnected_peer() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer(); // never connected
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(SchedulerInput::RestoreBreakpoints {
            items: vec![RestoredBreakpoint {
                peer: p,
                route_id: ROUTE,
                sync_id: [0xCD; 16],
                high_watermark: 9,
                next_scan_sequence: 4,
            }],
            now_ms: 1_000,
        });
        // Multiple Ticks (including ones crossing the inspection interval) must
        // neither evict it nor dispatch it early
        for now_ms in [1_500u64, 2_000, 62_000, 122_000] {
            let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms });
            assert!(
                !decisions.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })),
                "no dispatch while the peer is away (tick {now_ms})"
            );
        }
        assert_eq!(
            scheduler.metrics().pending_tasks, 1,
            "restored task survives driver ticks while the peer is unconnected"
        );
        // The peer comes back and handshakes successfully: the merged enqueue
        // keeps the original breakpoint, and RunPage carries it back verbatim
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 123_000 });
        let decisions = scheduler.on_input(handshake_ok(p, 124_000));
        let run_page = decisions.iter().find_map(|d| match d {
            SchedulerDecision::RunPage { sync_id, high_watermark, after_local_sequence, .. } =>
                Some((*sync_id, *high_watermark, *after_local_sequence)),
            _ => None,
        });
        assert_eq!(run_page, Some(([0xCD; 16], 9, 4)));
    }

    #[test]
    fn restored_breakpoints_seed_sync_counter() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        // The maximum counter prefix among loaded breakpoints is 500: new task
        // ids must start from 501.
        scheduler.restore_sync_counter(500);
        let id = scheduler.next_sync_id(&peer(), &ROUTE);
        assert_eq!(u64::from_be_bytes(id[..8].try_into().unwrap()), 501);
    }

    #[test]
    fn unauthorized_purge_emits_breakpoint_deletion_decision() {
        let (mut scheduler, p) = ready();
        let decisions = scheduler.on_input(SchedulerInput::PageFailed {
            peer: p,
            route_id: ROUTE,
            failure: PageFailure::Unauthorized,
            now_ms: 62_100,
        });
        assert_eq!(
            decisions,
            vec![SchedulerDecision::PurgePeerBreakpoints { peer: p }],
            "purge must be confirmed by the scheduler before breakpoints are deleted"
        );
    }

    #[test]
    fn late_retry_due_is_ignored_after_success() {
        let (mut scheduler, p) = ready();
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_600 });
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: p,
            route_id: ROUTE,
            page: PageSummary {
                high_watermark: 3, next_scan_sequence: 3,
                has_more: false, sync_complete: true, cache_gap: false, returned_messages: 3,
                gap_through_sequence: 0,
            },
            now_ms: 3_000,
        });
        // A late RetryDue after success must not revive the task
        let decisions = scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: 3_100 });
        assert!(decisions.is_empty());
        assert_eq!(scheduler.metrics().active_tasks, 0);
    }

    // M3.5.5 Task 6: Peer state cleanup (docs/09 §6)
    // Note: on_peer_disconnected already clears that Peer's pending/active
    // (existing behavior), so "tasks remaining after disconnect" can only come
    // from new inputs after the disconnect (e.g. RestoreBreakpoints).

    #[test]
    fn idle_disconnected_peer_is_evicted_with_auxiliary_tables() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        // While connected, subscribed_seen/fresh residue is produced.
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms: 1_500 });
        scheduler.on_input(handshake_ok(p, 1_600));
        // Disconnect clears pending/active, but
        // fresh/subscribed_seen/last_success_ms remain.
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 2_000 });
        let now = 2_000 + 3_600_000 + 61_000;
        scheduler.on_input(SchedulerInput::Tick { now_ms: now });
        assert_eq!(scheduler.metrics().peers_evicted, 1);
    }

    #[test]
    fn peer_with_post_disconnect_task_is_not_evicted() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 2_000 });
        // A new task enters pending after the disconnect: cleanup must re-check
        // the protective conditions (docs/09 §6.1).
        scheduler.on_input(SchedulerInput::RestoreBreakpoints {
            items: vec![RestoredBreakpoint { peer: p, route_id: ROUTE, sync_id: [1; 16], high_watermark: 5, next_scan_sequence: 2 }],
            now_ms: 3_000,
        });
        let now = 2_000 + 3_600_000 + 61_000;
        scheduler.on_input(SchedulerInput::Tick { now_ms: now });
        assert_eq!(scheduler.metrics().peers_evicted, 0, "pending task protects the peer row");
    }

    #[test]
    fn peer_with_unexpired_cooldown_is_not_evicted() {
        // The default 1h idle threshold >> all cooldown durations, so cooldown
        // protection is a no-op under the default config; shrink the idle
        // threshold to 1s so the 60s gap cooldown spans the cleanup window and
        // the protective condition itself is exercised.
        let mut cfg = config();
        cfg.peer_idle_evict_ms = 1_000;
        let mut scheduler = AntiEntropyScheduler::new(cfg);
        let p = peer();
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        assert!(scheduler.on_input(handshake_ok(p, 1_100)).iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
        // (p, ROUTE) enters a 60s gap cooldown, then disconnects.
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: p, route_id: ROUTE, page: gap_page(9), now_ms: 2_000,
        });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 2_100 });
        // Idle 1s is full and the cleanup interval has passed (61_000 − 0 ≥
        // 60s), but the task cooldown has not expired (till 62_000): protected.
        // (Deviation record: the brief's original 3_200 does not satisfy the
        // 60s cleanup-interval gate — the scan would not run and the protection
        // branch would go uncovered; changed to 61_000 ∈ [60_000, 62_000).)
        scheduler.on_input(SchedulerInput::Tick { now_ms: 61_000 });
        assert_eq!(scheduler.metrics().peers_evicted, 0, "unexpired route cooldown protects the peer row");
        // The next scan after the cooldown expires (interval passed 123_000 −
        // 61_000 ≥ 60s): clearable.
        scheduler.on_input(SchedulerInput::Tick { now_ms: 123_000 });
        assert_eq!(scheduler.metrics().peers_evicted, 1);
    }

    #[test]
    fn reconnected_peer_is_never_evicted() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 2_000 });
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 3_000 }); // reconnect resets
        scheduler.on_input(SchedulerInput::Tick { now_ms: 3_000 + 3_600_000 + 61_000 });
        assert_eq!(scheduler.metrics().peers_evicted, 0, "connected peers are protected");
    }

    #[test]
    fn cleanup_scan_is_throttled_to_interval() {
        // Shrink the idle threshold to 1s (as in the cooldown protection test):
        // the second Peer's idle time is also full by the final Tick, so
        // peers_evicted stopping at 1 can only be attributed to the 60s
        // throttle gate (if the gate failed, both Peers would be cleared and
        // the count would be 2).
        let mut cfg = config();
        cfg.peer_idle_evict_ms = 1_000;
        let mut scheduler = AntiEntropyScheduler::new(cfg);
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 2_000 });
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_000 + 3_600_000 + 1_000 }); // past idle and more than 60s since the last cleanup (0)
        assert_eq!(scheduler.metrics().peers_evicted, 1);
        // Disconnect another Peer (disconnected at 3_605_000; by the final Tick
        // at 3_606_000 its 1s idle is also full): only 3s since the previous
        // scan < 60s, the gate skips this scan round.
        let q = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: q, now_ms: 2_000 + 3_600_000 + 2_000 });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: q, now_ms: 2_000 + 3_600_000 + 3_000 });
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_000 + 3_600_000 + 4_000 });
        assert_eq!(scheduler.metrics().peers_evicted, 1, "scan throttled to 60s interval");
    }
}
