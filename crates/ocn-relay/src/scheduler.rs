//! M3.5.4 Anti-Entropy scheduler: pure decision state machine.
//! No I/O, no clock reads (`now_ms` arrives inside every input), no RNG —
//! deterministic unit testing per docs/08 §2.

use std::collections::{HashMap, HashSet};

use libp2p::PeerId;
use ocn_proto::v1::NodeRole;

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
        }
    }
}

/// Page Applied 回喂内容（docs/08 §6.2）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageSummary {
    pub high_watermark: u64,
    pub next_scan_sequence: u64,
    pub has_more: bool,
    pub sync_complete: bool,
    pub cache_gap: bool,
    pub returned_messages: u32,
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

/// RetryAfter 的唤醒目标；Driver 抖动延迟后以 RetryDue 回喂。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Wake {
    Handshake(PeerId),
    Task(PeerId, [u8; 32]),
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
    RouteActive { route_id: [u8; 32] },
    /// 触发源 5（预留）：可信传播摘要缺口。本阶段无组件产生该事件。
    PropagationGap { route_id: [u8; 32], now_ms: u64 },
    PageApplied { peer: PeerId, route_id: [u8; 32], page: PageSummary, now_ms: u64 },
    PageFailed { peer: PeerId, route_id: [u8; 32], failure: PageFailure, now_ms: u64 },
    RetryDue { wake: Wake, now_ms: u64 },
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
    /// Driver 以 ±20% jitter 延迟后发送 `RetryDue`。
    RetryAfter { delay_ms: u64, wake: Wake },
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
    pub last_success_ms: HashMap<(PeerId, [u8; 32]), u64>,
}

/// 单个 Peer 的调度侧状态（docs/08 §7）。
#[derive(Debug, Clone, Default)]
struct PeerState {
    connected: bool,
    role: Option<i32>,
    supports_range_sync: bool,
    handshake_attempts: u32,
    /// Task 3 起消费（候选过滤）。
    #[allow(dead_code)]
    peer_cooldown_until_ms: u64,
    /// Task 3 起消费（触发源 2 订阅去重）。
    #[allow(dead_code)]
    subscribed_routes: HashSet<[u8; 32]>,
}

impl PeerState {
    /// Task 3 起消费（候选筛选）。
    #[allow(dead_code)]
    fn eligible(&self, now_ms: u64) -> bool {
        self.connected
            && self.peer_cooldown_until_ms <= now_ms
            && self.role == Some(NodeRole::Relay as i32)
            && self.supports_range_sync
    }
}

pub struct AntiEntropyScheduler {
    config: SchedulerConfig,
    peers: HashMap<PeerId, PeerState>,
    metrics: SchedulerMetrics,
}

impl AntiEntropyScheduler {
    pub fn new(config: SchedulerConfig) -> Self {
        Self { config, peers: HashMap::new(), metrics: SchedulerMetrics::default() }
    }

    pub fn metrics(&self) -> SchedulerMetrics {
        let mut metrics = self.metrics.clone();
        metrics.active_tasks = 0; // Task 4 起填真值
        metrics.pending_tasks = 0;
        metrics.cooldown_now = 0;
        metrics
    }

    pub fn on_input(&mut self, input: SchedulerInput) -> Vec<SchedulerDecision> {
        match input {
            SchedulerInput::PeerConnected { peer, now_ms } => self.on_peer_connected(peer, now_ms),
            SchedulerInput::PeerDisconnected { peer, .. } => {
                if let Some(state) = self.peers.get_mut(&peer) {
                    state.connected = false;
                }
                Vec::new() // 任务清理在 Task 3 加入
            }
            SchedulerInput::HandshakeSucceeded { peer, role, supports_range_sync, .. } => {
                let Some(state) = self.peers.get_mut(&peer) else { return Vec::new() };
                state.role = Some(role);
                state.supports_range_sync = supports_range_sync;
                state.handshake_attempts = 0;
                // 触发源 1 的候选生成在 Task 3（需要 active_routes）
                Vec::new()
            }
            SchedulerInput::HandshakeFailed { peer, now_ms } => self.on_handshake_failed(peer, now_ms),
            SchedulerInput::RetryDue { wake: Wake::Handshake(peer), now_ms } => {
                let Some(state) = self.peers.get(&peer) else { return Vec::new() };
                if state.connected && state.handshake_attempts < self.config.handshake_retry_max {
                    return vec![SchedulerDecision::StartHandshake { peer }];
                }
                let _ = now_ms;
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    fn on_peer_connected(&mut self, peer: PeerId, now_ms: u64) -> Vec<SchedulerDecision> {
        let state = self.peers.entry(peer).or_default();
        state.connected = true;
        state.handshake_attempts = 0; // 重连重置（docs/08 §7 Peer 断开行）
        let _ = now_ms;
        if state.role.is_some() {
            // 已握手的 Peer 重连：候选生成在 Task 3（触发源 3）
            return Vec::new();
        }
        vec![SchedulerDecision::StartHandshake { peer }]
    }

    fn on_handshake_failed(&mut self, peer: PeerId, now_ms: u64) -> Vec<SchedulerDecision> {
        let Some(state) = self.peers.get_mut(&peer) else { return Vec::new() };
        state.handshake_attempts += 1;
        if state.handshake_attempts >= self.config.handshake_retry_max {
            return Vec::new(); // 放弃，等下次 PeerConnected
        }
        let backoff = self
            .config
            .backoff_base_ms
            .saturating_mul(1 << (state.handshake_attempts - 1).min(6))
            .min(self.config.backoff_cap_ms);
        let _ = now_ms;
        vec![SchedulerDecision::RetryAfter { delay_ms: backoff, wake: Wake::Handshake(peer) }]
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
        // 失败 1：退避 2s 后重试
        let decisions = scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 2_000 });
        assert_eq!(
            decisions,
            vec![SchedulerDecision::RetryAfter {
                delay_ms: 2_000,
                wake: Wake::Handshake(p),
            }]
        );
        // RetryDue 到期：第二次 StartHandshake
        let decisions = scheduler.on_input(SchedulerInput::RetryDue {
            wake: Wake::Handshake(p),
            now_ms: 4_000,
        });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        // 失败 2：退避 4s；失败 3：退避 8s；失败 4（超过 max=3）：放弃，等重连
        scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 5_000 });
        scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Handshake(p), now_ms: 9_000 });
        scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 10_000 });
        scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Handshake(p), now_ms: 18_000 });
        let decisions = scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 19_000 });
        assert!(decisions.is_empty(), "attempts exhausted: wait for reconnect");
        // 重连重置计数，再次握手
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 30_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
    }

    #[test]
    fn handshake_success_records_eligible_peer_and_no_duplicate_handshake() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        let decisions = scheduler.on_input(handshake_ok(p, 2_000));
        assert!(decisions.is_empty(), "no active routes yet, no candidates");
        // 已握手的 Peer 再连接不重复握手
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 3_000 });
        assert!(decisions.is_empty());
    }

    #[test]
    fn disconnected_peer_is_not_eligible() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(handshake_ok(p, 2_000));
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 3_000 });
        // 断开后该 Peer 不再产生任务（Task 3 的触发会查 connected）
        // 行为级断言在 Task 3；此处确认 PeerDisconnected 不 panic 且无决策。
        assert!(scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 3_500 }).is_empty());
    }
}
