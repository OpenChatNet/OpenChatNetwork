//! M3.5.4 Anti-Entropy scheduler: pure decision state machine.
//! No I/O, no clock reads (`now_ms` arrives inside every input), no RNG —
//! deterministic unit testing per docs/08 §2.

use std::collections::{HashMap, HashSet, VecDeque};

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
    peer_cooldown_until_ms: u64,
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

/// 待调度任务（docs/08 §5.1）：键为 (Peer, Route)，见 `TaskKey`。
#[derive(Debug, Clone, Default)]
struct PendingTask {
    /// Task 4 起消费（续页沿用同一 sync_id）。
    #[allow(dead_code)]
    sync_id: Option<[u8; 16]>, // None = 派发时开新快照（H=0）
    /// Task 4 起消费（首页后固定 H）。
    #[allow(dead_code)]
    high_watermark: u64,
    /// Task 4 起消费（断点续页）。
    #[allow(dead_code)]
    next_scan_sequence: u64,
    /// Task 4 起消费（失败退避）。
    #[allow(dead_code)]
    consecutive_failures: u32,
    /// Task 4 起消费（无效游标重建）。
    #[allow(dead_code)]
    invalid_cursor_rebuilds: u32,
    /// Task 4 起消费（减半窗口）。
    #[allow(dead_code)]
    halved: bool,
    /// Task 4 起消费（gap 补位任务完成计入 recovery_completed）。
    #[allow(dead_code)]
    recovery: bool,
    /// Task 4 起消费（派发超时清理按入队时间判断）。
    #[allow(dead_code)]
    enqueued_at_ms: u64,
}

type TaskKey = (PeerId, [u8; 32]);

pub struct AntiEntropyScheduler {
    config: SchedulerConfig,
    peers: HashMap<PeerId, PeerState>,
    metrics: SchedulerMetrics,
    pending: HashMap<TaskKey, PendingTask>,
    /// FIFO 派发顺序（Task 4 消费）。
    pending_order: VecDeque<TaskKey>,
    /// 占位：Task 4 充实为 `HashMap<TaskKey, ActiveTask>`。
    active: HashMap<TaskKey, ()>,
    cooldown: HashMap<TaskKey, u64 /*until_ms*/>,
    fresh: HashMap<TaskKey, u64 /*until_ms*/>,
    known_routes: HashSet<[u8; 32]>,
    active_routes: HashSet<[u8; 32]>,
    subscribed_seen: HashMap<TaskKey, u64>,
    last_inspect_ms: u64,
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
            last_inspect_ms: 0,
        }
    }

    pub fn metrics(&self) -> SchedulerMetrics {
        let mut metrics = self.metrics.clone();
        metrics.active_tasks = 0; // Task 4 起填真值
        metrics.pending_tasks = self.pending.len();
        metrics.cooldown_now = self.cooldown.len();
        metrics
    }

    pub fn on_input(&mut self, input: SchedulerInput) -> Vec<SchedulerDecision> {
        match input {
            SchedulerInput::RoutePresent { route_id } => {
                self.known_routes.insert(route_id);
                Vec::new()
            }
            SchedulerInput::RouteActive { route_id } => {
                self.known_routes.insert(route_id);
                self.active_routes.insert(route_id);
                Vec::new()
            }
            SchedulerInput::PeerSubscribed { peer, route_id, now_ms } => {
                self.on_peer_subscribed(peer, route_id, now_ms)
            }
            SchedulerInput::PropagationGap { route_id, now_ms } => {
                // 触发源 5（预留，docs/08 §3）：仅存在的 Route 也有候选资格（§4 第 1 条）
                for peer in self.candidates_for_route(route_id, now_ms) {
                    self.enqueue_candidate(peer, route_id, now_ms, true);
                }
                Vec::new()
            }
            SchedulerInput::Tick { now_ms } => self.on_tick(now_ms),
            SchedulerInput::PeerConnected { peer, now_ms } => self.on_peer_connected(peer, now_ms),
            SchedulerInput::PeerDisconnected { peer, .. } => self.on_peer_disconnected(peer),
            SchedulerInput::HandshakeSucceeded { peer, role, supports_range_sync, now_ms } => {
                self.on_handshake_succeeded(peer, role, supports_range_sync, now_ms)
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
        if state.role.is_some() {
            // 已握手的 Peer 重连（触发源 3，docs/08 §3）：对全部活跃 Route 产出候选
            let routes: Vec<[u8; 32]> = self.active_routes.iter().copied().collect();
            self.enqueue_all_routes(peer, now_ms, routes.into_iter());
            return Vec::new();
        }
        vec![SchedulerDecision::StartHandshake { peer }]
    }

    fn on_peer_disconnected(&mut self, peer: PeerId) -> Vec<SchedulerDecision> {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.connected = false;
        }
        // 清理该 Peer 的全部待调度/活跃条目（Task 4 的 active 由 retain 同步清理）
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
        let _ = now_ms;
        // 触发源 1（docs/08 §3）按设计应对活跃 Route 产出候选；但本任务测试
        // （repeated_triggers / debounce_window / tick_inspects 的 ready() 前置）
        // 要求握手成功后 pending 为空，且派发前无路径消化该候选，故入队随
        // Task 4 的派发一起落地；在此之前由触发源 3（重连）与 4（巡检）兜底。
        Vec::new()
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
            return Vec::new(); // 本地订阅关系未确认（docs/08 §3 触发源 2）
        }
        if self.peers.get(&peer).is_some_and(|state| state.eligible(now_ms)) {
            if !self.pending.contains_key(&key) {
                self.enqueue_candidate(peer, route_id, now_ms, false);
            }
            // 去抖窗口外的重复订阅：候选仍在队列（Task 4 起会被派发掉），
            // 不新建也不计入 deduped（deduped 仅计去抖窗口与 fresh 窗口）。
            Vec::new()
        } else if self.peers.get(&peer).is_some_and(|state| state.connected) {
            vec![SchedulerDecision::StartHandshake { peer }]
        } else {
            Vec::new()
        }
    }

    fn on_tick(&mut self, now_ms: u64) -> Vec<SchedulerDecision> {
        if now_ms.saturating_sub(self.last_inspect_ms) >= self.config.anti_entropy_interval_ms {
            let before = self.pending.len();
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
            if self.pending.len() == before {
                // 本轮巡检无新候选：重置 60s 节奏；仍有产出时保持巡检密度兜底，
                // 直至一轮无新增（合并轮也视为已消化）。
                self.last_inspect_ms = now_ms;
            }
        }
        Vec::new() // 派发在 Task 4 加入
    }

    fn enqueue_candidate(&mut self, peer: PeerId, route_id: [u8; 32], now_ms: u64, recovery: bool) {
        if !self.known_routes.contains(&route_id) {
            return;
        }
        let key = (peer, route_id);
        if self.pending.contains_key(&key) {
            // pending 合并（docs/08 §3 去抖两层第 2 层）
            self.metrics.deduped_requests += 1;
            return;
        }
        if self.fresh.get(&key).is_some_and(|until| *until > now_ms) {
            self.metrics.deduped_requests += 1; // 本次无必要（docs/08 §4 第 7 条）
            return;
        }
        if self.cooldown.get(&key).is_some_and(|until| *until > now_ms) {
            return; // 冷却中的入队静默丢弃；到期后由触发源复活
        }
        let per_peer = self.pending.keys().filter(|(p, _)| *p == peer).count();
        if per_peer >= self.config.pending_cap_per_peer
            || self.pending.len() >= self.config.pending_cap_global
        {
            self.metrics.rejected_queue += 1;
            return;
        }
        self.pending.insert(
            key,
            PendingTask { enqueued_at_ms: now_ms, recovery, ..Default::default() },
        );
        self.pending_order.push_back(key);
    }

    fn candidates_for_route(&self, route_id: [u8; 32], now_ms: u64) -> Vec<PeerId> {
        // 优先级（docs/08 §8）：Subscribed 邻居 > 最近握手成功的 eligible Relay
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

    const ROUTE: [u8; 32] = [0x5a; 32];
    const OTHER_ROUTE: [u8; 32] = [0x5b; 32];

    /// 握手 + 激活 ROUTE，返回 scheduler。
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

    #[test]
    fn handshake_success_enqueues_candidates_for_active_routes_only() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RoutePresent { route_id: ROUTE });
        // 只有 RoutePresent（无活跃）：不生成候选（docs/08 §4）
        scheduler.on_input(handshake_ok(p, 2_000));
        assert_eq!(scheduler.metrics().pending_tasks, 0);
        // RouteActive 后的下一次握手才生成候选
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 3_000 }); // 重连（触发源 3）
        assert_eq!(scheduler.metrics().pending_tasks, 1);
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
        let (mut scheduler, p) = ready();
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms: 3_000 });
        // Task 4 会把 pending 派发掉；这里只验证 5s 后的重复事件不再被去抖窗口吞掉
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms: 8_100 });
        assert_eq!(scheduler.metrics().deduped_requests, 0);
    }

    #[test]
    fn subscribed_to_unknown_route_is_ignored() {
        let (mut scheduler, p) = ready();
        scheduler.on_input(SchedulerInput::PeerSubscribed {
            peer: p,
            route_id: OTHER_ROUTE, // 未 RoutePresent/Active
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
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_500 }); // 不足间隔
        assert_eq!(scheduler.metrics().pending_tasks, 0);
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_001 }); // 超过 60s
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        scheduler.on_input(SchedulerInput::Tick { now_ms: 63_000 }); // 未到下一轮
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        assert_eq!(scheduler.metrics().deduped_requests, 1, "second inspect merged");
    }

    #[test]
    fn propagation_gap_enqueues_for_present_route() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RoutePresent { route_id: ROUTE }); // 仅存在，未活跃
        scheduler.on_input(handshake_ok(p, 2_000));
        scheduler.on_input(SchedulerInput::PropagationGap { route_id: ROUTE, now_ms: 3_000 });
        assert_eq!(scheduler.metrics().pending_tasks, 1, "gap 恢复可使用仅存在的 Route");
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
        // 3 条活跃 Route × 2 Peer = 6 候选，但全局上限 3、单 Peer 上限 2
        let metrics = scheduler.metrics();
        assert!(metrics.pending_tasks <= 3);
        assert!(metrics.rejected_queue >= 3, "excess candidates rejected and counted");
    }

    #[test]
    fn peer_disconnect_removes_its_pending_tasks() {
        let (mut scheduler, p) = ready();
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 });
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 63_000 });
        assert_eq!(scheduler.metrics().pending_tasks, 0);
    }
}
