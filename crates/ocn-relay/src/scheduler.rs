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
    /// 断连 Peer 状态的闲置清理阈值（docs/09 §6）：断连超过该时长且无任何
    /// 保护条件的 PeerState 被逐出（无硬上限，§6.5）。
    pub peer_idle_evict_ms: u64,
    /// Peer 清理扫描的节流间隔（docs/09 §6）。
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

/// Page Applied 回喂内容（docs/08 §6.2）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageSummary {
    pub high_watermark: u64,
    pub next_scan_sequence: u64,
    pub has_more: bool,
    pub sync_complete: bool,
    pub cache_gap: bool,
    pub returned_messages: u32,
    /// cache_gap=true 时缺口截至的 sequence（响应方 4004 随页带回）；
    /// 不可恢复报告向上携带该值（docs/09 §4.2）。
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

/// RetryAfter 的唤醒目标；Driver 抖动延迟后以 RetryDue 回喂。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Wake {
    Handshake(PeerId),
    Task(PeerId, [u8; 32]),
}

/// 启动时从持久层加载的断点（docs/09 §2.4）：恢复为携带原 sync_id/H/
/// next_scan_sequence 的 pending 任务，绝不覆盖现有 pending/active。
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
    /// 触发源 5（预留）：可信传播摘要缺口。本阶段无组件产生该事件。
    PropagationGap { route_id: [u8; 32], now_ms: u64 },
    PageApplied { peer: PeerId, route_id: [u8; 32], page: PageSummary, now_ms: u64 },
    PageFailed { peer: PeerId, route_id: [u8; 32], failure: PageFailure, now_ms: u64 },
    RetryDue { wake: Wake, now_ms: u64 },
    /// 启动断点恢复（M3.5.5，docs/09 §2.4）：driver 启动时加载持久断点后注入。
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
    /// Driver 以 ±20% jitter 延迟后发送 `RetryDue`。
    RetryAfter { delay_ms: u64, wake: Wake },
    /// Unauthorized 正式清退（docs/09 §2.3）：调度器确认后由 Driver 删除该
    /// Peer 的全部持久断点（决策先行，删除必须具备持久化语义）。
    PurgePeerBreakpoints { peer: PeerId },
    /// E ⊆ tried 且无活动/待发恢复任务：当前已知 Relay 均无法补齐该缺口
    ///（docs/09 §4.2）。`tried` 为本次恢复周期已尝试的 Peer 数。
    /// Driver 负责日志告警（表面 2）；指标计数在状态机内（表面 1）。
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
    /// 启动恢复为 pending 任务的持久断点数（M3.5.5，docs/09 §2.4）。
    pub restored_breakpoints: u64,
    /// 判定为不可恢复的缺口次数（docs/09 §4.2，每恢复周期至多计一次）。
    pub unrecoverable_gaps: u64,
    /// 触发通道队满时被丢弃的触发事件计数（docs/08 §2）。
    /// 纯状态机自身永不递增该字段——它看不到通道丢弃；由 Swarm 侧
    /// `forward_trigger` 在 `try_send` 失败时递增（Relay 侧原子计数器），
    /// `RelayHandle::anti_entropy_stats()` 返回快照前叠加。
    pub dropped_triggers: u64,
    /// 被闲置清理逐出的断连 Peer 数（docs/09 §6）。
    pub peers_evicted: u64,
    pub last_success_ms: HashMap<(PeerId, [u8; 32]), u64>,
}

/// M3.6.0 只读插桩（docs/12 §2）：SchedulerMetrics → 单行 JSON。
/// 纯函数、手工序列化（不为插桩引入 serde 依赖）；scheduler_driver 每
/// 5s 以 target "ocn_metrics" 输出，ocn-bench collect.rs 以
/// "t":"sched_metrics" tag 锁定解析（tracing 前缀由解析器剥除）。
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

/// 单个 Peer 的调度侧状态（docs/08 §7）。
#[derive(Debug, Clone, Default)]
struct PeerState {
    connected: bool,
    role: Option<i32>,
    supports_range_sync: bool,
    handshake_attempts: u32,
    peer_cooldown_until_ms: u64,
    /// 握手重试退避：`HandshakeFailed` 置为 now + backoff，重连/成功清零。
    /// Tick 扫描与 RetryDue 都不得早于该时刻重发 StartHandshake
    /// （预算满被丢弃的决策不会推进该时刻，恢复路径不受影响）。
    handshake_not_before_ms: u64,
    /// 断连时刻（注入 now_ms）；重连清零。Peer 清理专用（docs/09 §6.2）。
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

/// 待调度任务（docs/08 §5.1）：键为 (Peer, Route)，见 `TaskKey`。
#[derive(Debug, Clone, Default)]
struct PendingTask {
    sync_id: Option<[u8; 16]>, // None = 派发时开新快照（H=0）；续页沿用同一 id
    high_watermark: u64,
    next_scan_sequence: u64,
    consecutive_failures: u32,
    invalid_cursor_rebuilds: u32,
    halved: bool,
    recovery: bool,
    /// Task 6 起消费（派发超时清理按入队时间判断）。
    #[allow(dead_code)]
    enqueued_at_ms: u64,
}

/// 活动任务（docs/08 §5.1）：派发后由 `PageApplied`/`PageFailed` 推进。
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
    /// FIFO 派发顺序。
    pending_order: VecDeque<TaskKey>,
    active: HashMap<TaskKey, ActiveTask>,
    cooldown: HashMap<TaskKey, u64 /*until_ms*/>,
    fresh: HashMap<TaskKey, u64 /*until_ms*/>,
    known_routes: HashSet<[u8; 32]>,
    active_routes: HashSet<[u8; 32]>,
    subscribed_seen: HashMap<TaskKey, u64>,
    /// 正处于 gap 恢复中的 Route：on_cache_gap 在存在恢复候选时标记，
    /// 恢复任务 sync_complete 后清除（docs/08 §7 cache_gap 行）。
    route_recovery: HashSet<[u8; 32]>,
    /// 每条 Route 本次恢复周期已尝试的 Peer（docs/09 §4.1）：报 gap 的
    /// 原始 Peer 立即入集合，恢复候选在真正取得执行配额（RunPage 派发）时
    /// 入集合——仅入队不算已尝试。内存态，绝不持久化；恢复成功与重新武装
    ///（PeerSubscribed/PropagationGap）清空（docs/09 §4.3）。
    route_tried: HashMap<[u8; 32], HashSet<PeerId>>,
    last_inspect_ms: u64,
    /// next_sync_id 的单调计数器（确定性 id 的前 8 字节）。
    sync_counter: u64,
    /// 上次 Peer 清理扫描时刻（docs/09 §6）：清理按 peer_cleanup_interval_ms 节流。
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
                // 重新武装源 1（docs/09 §4.3）：新 Peer 加入该 Route。清 tried、
                // 保留活动任务及其执行配额（新恢复周期从头计数）。
                self.route_tried.remove(&route_id);
                self.on_peer_subscribed(peer, route_id, now_ms)
            }
            SchedulerInput::PropagationGap { route_id, now_ms } => {
                // 重新武装源 2（docs/09 §4.3）：新的传播缺口触发。清 tried、
                // 保留活动任务。触发源 5（预留，docs/08 §3）：仅存在的 Route
                // 也有候选资格（§4 第 1 条）。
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
                    // jitter 可使 RetryDue 提前到达：未到退避时刻则压下，
                    // 由后续 Tick 扫描在到期后重发
                    && now_ms >= state.handshake_not_before_ms
                {
                    return vec![SchedulerDecision::StartHandshake { peer }];
                }
                Vec::new()
            }
            SchedulerInput::RetryDue { wake: Wake::Task(peer, route_id), now_ms } => {
                if self.cooldown.get(&(peer, route_id)).is_some_and(|until| *until > now_ms) {
                    return Vec::new(); // 退避/冷却未到期：不复活
                }
                self.try_dispatch(now_ms)
            }
            SchedulerInput::RestoreBreakpoints { items, now_ms: _ } => {
                for item in items {
                    let key = (item.peer, item.route_id);
                    if self.pending.contains_key(&key) || self.active.contains_key(&key) {
                        continue; // 已有任务：恢复项不覆盖现有调度
                    }
                    if self.pending.len() >= self.config.pending_cap_global {
                        // 装不下的恢复项不创建任务；断点行由过期机制回收
                        //（docs/09 §2.4）。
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
                // 注意：此处不走 try_dispatch——恢复发生在启动时（事件循环
                // 之前，尚无 eligible Peer），而 try_dispatch 会移除对端尚未
                // eligible 的 pending 任务；恢复任务必须在 pending 等到对端
                // 重连并握手成功（触发源 1 的合并入队保留原 sync_id 断点）。
                Vec::new()
            }
            SchedulerInput::PageApplied { peer, route_id, page, now_ms } => {
                let key = (peer, route_id);
                let Some(task) = self.active.get_mut(&key) else {
                    return Vec::new(); // 迟到结果（任务已移除）
                };
                if page.high_watermark != 0 {
                    task.high_watermark = page.high_watermark; // 首页固定 H
                }
                let recovery = task.recovery;
                if page.cache_gap {
                    // gap 处理在 Task 6 定稿；先停止该任务并走补位 stub（docs/08 §7）
                    return self.on_cache_gap(peer, route_id, recovery, page.gap_through_sequence, now_ms);
                }
                task.next_scan_sequence = page.next_scan_sequence;
                if page.sync_complete || !page.has_more {
                    self.active.remove(&key);
                    self.metrics.tasks_succeeded += 1;
                    if recovery {
                        self.metrics.recovery_completed += 1;
                        self.route_recovery.remove(&route_id);
                        // 本次缺口闭环：tried 历史不再约束下一周期（docs/09 §4.1）
                        self.route_tried.remove(&route_id);
                    }
                    self.metrics.last_success_ms.insert(key, now_ms);
                    self.fresh.insert(key, now_ms + self.config.fresh_after_success_ms);
                    // 成功释放配额与路由独占：立即派发排队候选（Ruling C 尾部派发）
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
                    // 真正取得执行配额才算已尝试（docs/09 §4.1）：
                    // 被选中未执行不入 tried，防止反复选择同一 Peer。
                    self.route_tried.entry(route_id).or_default().insert(peer);
                }
                vec![decision]
            }
        }
    }

    fn on_peer_connected(&mut self, peer: PeerId, now_ms: u64) -> Vec<SchedulerDecision> {
        let state = self.peers.entry(peer).or_default();
        state.connected = true;
        state.handshake_attempts = 0; // 重连重置（docs/08 §7 Peer 断开行）
        // 会话按连接存在：重连必须重新握手后才可派发（触发源 3「断线恢复」由
        // 重握手路径承载：PeerConnected → StartHandshake → HandshakeSucceeded →
        // 触发源 1 对全部活跃 Route 产出候选并立即派发）。若沿用断开前的角色
        // 直接派发，RunPage 会在对端记录本端会话之前到达，被 2002 拒绝并
        // 触发默认 300s 的 Peer 级冷却。
        state.role = None;
        state.supports_range_sync = false;
        state.handshake_not_before_ms = 0; // 新连接：立即可握手（退避不跨连接）
        state.disconnected_at_ms = None; // 重连清零：连接中的 Peer 不参与清理（docs/09 §6.2）
        let _ = now_ms;
        vec![SchedulerDecision::StartHandshake { peer }]
    }

    fn on_peer_disconnected(&mut self, peer: PeerId, now_ms: u64) -> Vec<SchedulerDecision> {
        if let Some(state) = self.peers.get_mut(&peer) {
            state.connected = false;
            state.disconnected_at_ms = Some(now_ms); // 闲置清理的计时起点（docs/09 §6.2）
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
        state.handshake_not_before_ms = 0;
        if !state.eligible(now_ms) {
            return Vec::new(); // Client / 不支持 range sync：不产出候选
        }
        // 触发源 1（docs/08 §3）：对全部活跃 Route 产出候选并立即派发（Ruling A）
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
            return Vec::new(); // 本地订阅关系未确认（docs/08 §3 触发源 2）
        }
        if self.peers.get(&peer).is_some_and(|state| state.eligible(now_ms)) {
            self.enqueue_candidate(peer, route_id, now_ms, false);
            // 入队路径（Ruling C）尾部派发；pending 已存在时在 enqueue 内合并计数
            self.try_dispatch(now_ms)
        } else if self.peers.get(&peer).is_some_and(|state| state.connected) {
            vec![SchedulerDecision::StartHandshake { peer }]
        } else {
            Vec::new()
        }
    }

    fn on_tick(&mut self, now_ms: u64) -> Vec<SchedulerDecision> {
        if now_ms.saturating_sub(self.last_inspect_ms) >= self.config.anti_entropy_interval_ms {
            // 巡检（触发源 4）：每次到点的巡检都刷新节奏（Ruling C）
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
        // 派发不受巡检间隔约束（Ruling C）
        decisions.extend(self.try_dispatch(now_ms));
        decisions
    }

    /// Tick 扫描：对已连接但尚未握手（role == None）的 Peer 重发
    /// StartHandshake——Driver 在飞握手预算（HANDSHAKE_CAP）满时丢弃的决策
    /// 由此恢复（否则该 Peer 永远不 eligible，消息永不被拉取）。attempts
    /// 与退避门控保证真实失败的 Peer 维持既有放弃/重试路径：attempts 仅在
    /// HandshakeFailed 递增（被丢弃的决策 attempts == 0、不推进
    /// handshake_not_before_ms），故恢复路径不受退避门控影响。
    /// 每 Peer 每 tick 至多重发一次。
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

    /// Peer 状态清理（docs/09 §6）：只清内存 Peer 表，不触碰
    /// route_recovery、route_tried 或 SQLite 断点（两套独立机制）。
    /// 清理时**重新检查**全部保护条件——断连后 Peer 仍可能产生新的
    /// pending/active 任务或冷却，不依赖断连时的状态快照。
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

    /// 三类保护条件（docs/09 §6.1）。connected 已在 sweep 外层过滤；
    /// pending/active/任务冷却三类判定都在此处、扫描时重查。
    fn peer_is_protected(&self, peer: &PeerId, state: &PeerState, now_ms: u64) -> bool {
        state.peer_cooldown_until_ms > now_ms
            || state.handshake_not_before_ms > now_ms
            || self.pending.keys().any(|(p, _)| p == peer)
            || self.active.keys().any(|(p, _)| p == peer)
            || self.cooldown.iter().any(|((p, _), until)| p == peer && *until > now_ms)
    }

    /// 入队候选；返回该键当前是否存在恢复任务（新入队、升级或本就带标记）。
    fn enqueue_candidate(&mut self, peer: PeerId, route_id: [u8; 32], now_ms: u64, recovery: bool) -> bool {
        if !self.known_routes.contains(&route_id) {
            return false;
        }
        let key = (peer, route_id);
        if let Some(existing) = self.pending.get_mut(&key) {
            if recovery && !existing.recovery {
                // gap 恢复候选将既有普通候选升级为恢复任务（Ruling F：
                // gap 本身说明该 Route 需要恢复）；升级不是去重
                existing.recovery = true;
                return true;
            }
            // pending 合并（docs/08 §3 去抖两层第 2 层）
            self.metrics.deduped_requests += 1;
            return existing.recovery;
        }
        if !recovery && self.fresh.get(&key).is_some_and(|until| *until > now_ms) {
            self.metrics.deduped_requests += 1; // 本次无必要（docs/08 §4 第 7 条）
            return false; // gap 恢复候选不受 fresh 窗口约束（Ruling F）
        }
        if self.cooldown.get(&key).is_some_and(|until| *until > now_ms) {
            return false; // 冷却中的入队静默丢弃；到期后由触发源复活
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
        // 退避门控：Tick 扫描与 RetryDue 均不得早于该时刻重发握手
        // （Tick 扫描由此不绕过握手重试退避，M3.5.4.1 要求 3）。
        state.handshake_not_before_ms = now_ms + backoff;
        vec![SchedulerDecision::RetryAfter { delay_ms: backoff, wake: Wake::Handshake(peer) }]
    }

    /// 重启反碰撞（docs/09 §2.4）：sync_counter 播种为已加载断点
    /// sync_id 前 8 字节（大端 u64）的最大值，新任务 id 严格大于旧 id。
    pub fn restore_sync_counter(&mut self, seed: u64) {
        self.sync_counter = seed;
    }

    /// 确定性 sync_id：计数器大端 8 字节 ‖ sha256(peer‖route) 前 8 字节。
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

    /// FIFO 派发：全局 ≤ active_cap_global、单 Peer ≤ active_cap_per_peer、
    /// 单 Route 同时一个活动任务（跨 Peer，Ruling D1/D6：同 Peer 重复触发同样留队，
    /// 不得覆盖既有活动任务）；饱和 Peer 跳过后继续扫描（公平性）。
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
                break; // 全局配额耗尽，停止扫描
            }
            let (peer, route_id) = key;
            if !self.peers.get(&peer).is_some_and(|state| state.eligible(now_ms)) {
                if task.sync_id.is_some() {
                    // 断点恢复任务（docs/09 §2.4）：对端尚未回来——留在
                    // pending 等待，不逐出。带 sync_id 的 absent-peer 项只可能
                    // 来自 RestoreBreakpoints（Peer 断开时 on_peer_disconnected
                    // 已清空其 pending）；不会无界泄漏：受 pending_cap_global
                    // 约束，且 24h 断点过期清理最终回收持久行。
                    continue;
                }
                self.pending.remove(&key);
                self.pending_order.remove(scanned - 1);
                scanned -= 1;
                continue;
            }
            if self.active.keys().any(|(_, r)| *r == route_id) {
                continue; // 单 Route 单任务：留队稍后再试
            }
            if self.active.keys().filter(|(p, _)| *p == peer).count()
                >= self.config.active_cap_per_peer
            {
                continue; // 单 Peer 配额：跳过并继续扫描（公平性）
            }
            if !task.recovery && self.fresh.get(&key).is_some_and(|until| *until > now_ms) {
                // gap 恢复候选不受 fresh 窗口约束（Ruling F，与 enqueue 侧一致）：
                // 本地刚同步过不代表对端补得上缺口。
                self.pending.remove(&key);
                self.pending_order.remove(scanned - 1);
                scanned -= 1;
                self.metrics.deduped_requests += 1;
                continue;
            }
            if self.cooldown.get(&key).is_some_and(|until| *until > now_ms) {
                continue; // 退避/冷却中：留队稍后再试（到期由 RetryDue/触发源复活）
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
                // 真正取得执行配额才算已尝试（docs/09 §4.1）：
                // 被选中未执行不入 tried，防止反复选择同一 Peer。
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

    /// cache_gap 处理（Ruling F + docs/09 §4.1/§4.2）：停止该任务、计 gap、
    /// 该 (Peer, Route) 冷却 `giveup_cooldown_ms`、报 gap 的 Peer 入 tried、
    /// 为其余 eligible Peer 入队恢复候选（recovery=true，绕过 fresh，tried
    /// 过滤——失败后不反复选同一 Peer）并立即派发；存在恢复候选时标记
    /// `route_recovery`。无候选入队时区分两种「无进展」：
    /// E 为空或仍有待试 Peer（冷却/未握手/带退避待发）→ 等待；
    /// E 非空且 E ⊆ tried 且无活动/待发恢复任务 → ReportUnrecoverableGap
    ///（M3.5.5 报告，不计 tasks_failed）。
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
        // 原始 gap Peer 与失败的恢复 Peer 都入 tried（docs/09 §4.1）。
        self.route_tried.entry(route_id).or_default().insert(peer);
        if recovery {
            // 该 gap 任务本身即恢复尝试且已失败：先清标记，
            // 新恢复候选成功入队后再重新标记（无候选时不留残留）
            self.route_recovery.remove(&route_id);
        }
        self.cooldown.insert(key, now_ms + self.config.giveup_cooldown_ms);
        let mut recovering = false;
        for other in self.candidates_for_route(route_id, now_ms) {
            if other == peer || self.route_tried.get(&route_id).is_some_and(|tried| tried.contains(&other)) {
                continue; // tried 集合过滤：失败后不反复选同一 Peer
            }
            if self.enqueue_candidate(other, route_id, now_ms, true) {
                recovering = true;
            }
        }
        if recovering {
            self.route_recovery.insert(route_id);
            return self.try_dispatch(now_ms);
        }
        // 无候选入队：区分「E 为空或仍有待试 Peer（冷却/未握手/带退避待发，等待）」
        // 与「E 非空且 E ⊆ tried 且无活动/待发恢复任务（当前不可恢复）」
        //（docs/09 §4.2）。E = candidates_for_route（eligible 集合：
        // connected+handshaked+Relay+range-sync+无 Peer 级冷却；
        // 任务级冷却与 tried 不从 E 中剔除——未试过的冷却 Peer 必须等待而非判死）。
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

    /// 指数退避序列（docs/08 §11）：2/4/8/16/32s，封顶 `backoff_cap_ms`。
    pub(crate) fn backoff_for_failures(&self, failures: u32) -> u64 {
        let shift = failures.saturating_sub(1).min(5);
        self.config
            .backoff_base_ms
            .saturating_mul(1 << shift)
            .min(self.config.backoff_cap_ms)
    }

    /// 放弃任务（docs/08 §7）：进入冷却，并清理该键残留的 pending——
    /// 触发源可能在失败回馈前已入队新候选，留存会绕过冷却被 try_dispatch 立即派发。
    fn abandon_task(&mut self, key: TaskKey, now_ms: u64, cooldown_ms: u64) {
        self.pending.remove(&key);
        self.pending_order.retain(|k| *k != key);
        self.cooldown.insert(key, now_ms + cooldown_ms);
    }

    /// 失败重回 pending 并进入退避冷却；断点（sync_id/H/next）与计数全部带回。
    /// 连续失败达到 `backoff_giveup` 则放弃（计数 tasks_failed + 长冷却）。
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

    /// 失败分类处理（docs/08 §7 表）。
    fn on_page_failed(
        &mut self,
        peer: PeerId,
        route_id: [u8; 32],
        failure: PageFailure,
        now_ms: u64,
    ) -> Vec<SchedulerDecision> {
        let key = (peer, route_id);
        let Some(mut task) = self.active.remove(&key) else {
            return Vec::new(); // 迟到结果（任务已移除）
        };
        match failure {
            PageFailure::Unauthorized => {
                // 清空该 Peer 全部任务 + Peer 级 300s 冷却
                self.metrics.tasks_failed += 1;
                let until = now_ms + self.config.unauthorized_cooldown_ms;
                self.pending.retain(|(p, _), _| *p != peer);
                self.pending_order.retain(|(p, _)| *p != peer);
                self.active.retain(|(p, _), _| *p != peer);
                if let Some(state) = self.peers.get_mut(&peer) {
                    state.peer_cooldown_until_ms = until;
                }
                // 清退需由本决策确认后才删除该 Peer 的全部持久断点
                // （docs/09 §2.3）：删除经 Driver 执行，具备持久化语义。
                vec![SchedulerDecision::PurgePeerBreakpoints { peer }]
            }
            PageFailure::InvalidCursor => {
                let rebuilds = task.invalid_cursor_rebuilds + 1;
                if rebuilds > self.config.invalid_cursor_rebuild_max {
                    self.metrics.tasks_failed += 1;
                    self.abandon_task(key, now_ms, self.config.invalid_cursor_cooldown_ms);
                    return Vec::new();
                }
                // 丢弃断点重建：新 sync_id 在派发时生成（H=0/after=0），立即派发；
                // 新会话不继承旧退避冷却，先清除该键可能残留的冷却项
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
                // 固定 2s 退避，同样计数直至 giveup
                self.requeue_with_backoff(key, task, self.config.not_ready_backoff_ms, now_ms)
            }
            PageFailure::Overloaded | PageFailure::SyncLimit => {
                task.halved = true;
                let backoff = self.backoff_for_failures(task.consecutive_failures + 1);
                self.requeue_with_backoff(key, task, backoff, now_ms)
            }
            PageFailure::Transport | PageFailure::PersistFailed => {
                // 断点保留在 PendingTask（sync_id/H/next 全部带回）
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
        // M3.6.0 只读插桩（docs/12 §2）：手工 JSON（无 serde 依赖），
        // 由 ocn-bench collect.rs 以 "t":"sched_metrics" tag 锁定解析。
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
    fn handshake_success_records_eligible_peer_and_reconnect_rehandshakes() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        let decisions = scheduler.on_input(handshake_ok(p, 2_000));
        assert!(decisions.is_empty(), "no active routes yet, no candidates");
        // 会话按连接存在：已握手的 Peer 重连必须重新握手（而非沿用断开前的
        // 角色直接派发——那会在对端记录会话前发出 RunPage，被 2002 拒绝）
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
        // RouteActive 后重连：重连本身只触发重新握手，不派发（会话按连接存在）
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 3_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        assert_eq!(scheduler.metrics().pending_tasks, 0);
        // 重新握手成功（触发源 1，承载触发源 3 的恢复语义）：候选生成并立即派发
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
        // fresh 窗口（1s）与去抖窗口（5s）均过期后的订阅产生新候选（不吞、不去重）。
        // 路由此时空闲，候选按 Ruling C 在订阅路径内立即派发为新任务
        // （因此 pending 归零而非留队——报告中记录该与 D2 字面断言的偏差）。
        let mut custom = config();
        custom.fresh_after_success_ms = 1_000;
        let mut scheduler = AntiEntropyScheduler::new(custom);
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(handshake_ok(p, 2_000)); // 触发源 1：立即派发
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
        }); // 成功：fresh 至 3_600
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms: 3_000 });
        assert_eq!(
            scheduler.metrics().deduped_requests, 1,
            "3_000 仍在 fresh 窗口（至 3_600）内：被去重"
        );
        let decisions = scheduler.on_input(SchedulerInput::PeerSubscribed {
            peer: p,
            route_id: ROUTE,
            now_ms: 8_100,
        }); // fresh 已过期（3_600 < 8_100）且在去抖窗口（3_000+5s）外：新候选
        assert!(
            decisions.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })),
            "new candidate created, not deduped"
        );
        let metrics = scheduler.metrics();
        assert_eq!(metrics.deduped_requests, 1, "8_100 的订阅未被计入去重");
        assert_eq!(metrics.active_tasks, 1);
        assert_eq!(metrics.pending_tasks, 0);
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
        // ready() 的握手（触发源 1）已派发：active=1、pending=0（Ruling D1）
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_500 }); // 不足间隔：无巡检，派发空转
        assert_eq!(scheduler.metrics().pending_tasks, 0);
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_001 }); // 首轮巡检：路由已有活动任务（单路由单任务），候选留队
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        scheduler.on_input(SchedulerInput::Tick { now_ms: 122_002 }); // 真正的第二轮巡检：合并
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        assert_eq!(scheduler.metrics().deduped_requests, 1, "second inspect merged");
    }

    #[test]
    fn propagation_gap_enqueues_for_present_route() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RoutePresent { route_id: ROUTE }); // 仅存在，未活跃
        scheduler.on_input(handshake_ok(p, 2_000)); // 触发源 1 只看活跃 Route：无候选
        let decisions = scheduler.on_input(SchedulerInput::PropagationGap { route_id: ROUTE, now_ms: 3_000 });
        // gap 候选立即派发（Ruling D3）
        assert!(decisions.iter().any(|d| matches!(
            d,
            SchedulerDecision::RunPage { peer, .. } if *peer == p
        )));
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 1, "gap 恢复可使用仅存在的 Route");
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
        // 3 条活跃 Route × 2 Peer = 6 候选，但全局上限 3、单 Peer 上限 2
        let metrics = scheduler.metrics();
        assert!(metrics.pending_tasks <= 3);
        assert!(metrics.rejected_queue >= 3, "excess candidates rejected and counted");
    }

    #[test]
    fn peer_disconnect_removes_its_pending_tasks() {
        let (mut scheduler, p) = ready();
        // 巡检再入队候选，但路由已有握手派发的活动任务（单路由单任务）→ 留在 pending
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 });
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 63_000 });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.pending_tasks, 0);
        assert_eq!(metrics.active_tasks, 0, "断开同时清理该 Peer 的活动任务");
    }

    /// 触发源 3（断线恢复）经重握手路径承载：重连不派发（会话按连接存在，
    /// 否则 RunPage 会在对端记录会话前到达并被 2002 拒绝），重新握手成功后
    /// 由触发源 1 立即对活跃 Route 产出候选并派发。
    #[test]
    fn reconnect_requires_rehandshake_before_dispatch() {
        let (mut scheduler, p) = ready(); // 握手（触发源 1）已派发 ROUTE 任务
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 3_000 });
        assert_eq!(scheduler.metrics().active_tasks, 0, "断开清理活动任务");
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 4_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        // 会话未重建：即使巡检到点也不得为该 Peer 产生或派发任务
        // （Tick 扫描重发 StartHandshake 属预期——重握手正是恢复前提）
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 });
        assert!(
            decisions.iter().all(|d| matches!(d, SchedulerDecision::StartHandshake { .. })),
            "unhandshaked peer must not dispatch RunPage"
        );
        let metrics = scheduler.metrics();
        assert_eq!(metrics.pending_tasks, 0);
        assert_eq!(metrics.active_tasks, 0);
        // 重新握手成功：候选立即派发（恢复语义由此承载）
        let decisions = scheduler.on_input(handshake_ok(p, 62_100));
        assert!(decisions.iter().any(|d| matches!(
            d,
            SchedulerDecision::RunPage { peer, route_id, .. } if *peer == p && *route_id == ROUTE
        )));
        assert_eq!(scheduler.metrics().active_tasks, 1);
    }

    /// 预算满导致 StartHandshake 决策被 Driver 丢弃后的恢复路径：
    /// Tick 扫描对已连接但未握手（role == None）的 Peer 重发 StartHandshake
    /// （每 Peer 每 tick 至多一次）；attempts 达上限的 Peer 走既有放弃路径，
    /// 扫描不再重发。
    #[test]
    fn tick_rehandshakes_connected_unhandshaked_peers() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        // 模拟 Driver 侧预算满丢弃决策：不回喂任何握手结果
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 61_000 });
        assert_eq!(
            decisions,
            vec![SchedulerDecision::StartHandshake { peer: p }],
            "tick sweep recovers a dropped handshake decision"
        );
        // attempts 门控：真实失败耗尽 retry_max 后进入放弃路径，扫描不再重发
        for _ in 0..config().handshake_retry_max {
            scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 61_100 });
        }
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 122_000 });
        assert!(
            decisions.is_empty(),
            "peer at handshake_retry_max must stay in the giveup path"
        );
    }

    /// Tick 扫描不得绕过握手重试退避（M3.5.4.1 要求 3）：HandshakeFailed 后
    /// 的 RetryAfter 退避期内，扫描不重发；退避到期后恢复重发。预算满被丢弃
    /// 的决策不推进退避时刻，恢复路径不受该门控影响（上一测试已证）。
    #[test]
    fn handshake_backoff_gates_tick_sweep() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        // 失败 1：attempts=1，退避 2s → not_before = 2_000 + 2_000 = 4_000
        scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 2_000 });
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 3_000 });
        assert!(
            decisions.is_empty(),
            "tick sweep must not bypass the 2s handshake retry backoff"
        );
        // 提前到达的 RetryDue（jitter 0.8x）同样被退避门控压下
        let decisions = scheduler.on_input(SchedulerInput::RetryDue {
            wake: Wake::Handshake(p),
            now_ms: 3_900,
        });
        assert!(decisions.is_empty(), "early RetryDue must be suppressed by backoff");
        // 退避到期：扫描恢复重发
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 4_000 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
        // 重连清零退避：立即重握手
        scheduler.on_input(SchedulerInput::HandshakeFailed { peer: p, now_ms: 4_100 });
        let decisions = scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 4_200 });
        assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: p }]);
    }

    /// 12 个 Peer 同时连接（> HANDSHAKE_CAP = 8）：预算外的 StartHandshake
    /// 决策被 Driver 丢弃（对状态机不可见）；预算释放后由 Tick 扫描重发，
    /// 最终 12 个 Peer 全部完成握手，且完成后的 Tick 不再重发。
    #[test]
    fn twelve_peer_burst_all_eventually_complete_handshake() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let peers: Vec<PeerId> = (0..12).map(|_| PeerId::random()).collect();
        for (i, p) in peers.iter().enumerate() {
            let decisions =
                scheduler.on_input(SchedulerInput::PeerConnected { peer: *p, now_ms: 1_000 + i as u64 });
            assert_eq!(decisions, vec![SchedulerDecision::StartHandshake { peer: *p }]);
        }
        // 前 8 个决策被执行并成功（预算内）；后 4 个被预算丢弃——状态机无感知
        for p in peers.iter().take(8) {
            scheduler.on_input(handshake_ok(*p, 1_500));
        }
        // 预算释放后的 Tick：恰好为未完成握手的 4 个 Peer 重发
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
        // 4 个恢复握手全部成功
        for p in peers.iter().skip(8) {
            scheduler.on_input(handshake_ok(*p, 61_500));
        }
        // 全部完成后：Tick 不再对任何 Peer 重发握手
        let decisions = scheduler.on_input(SchedulerInput::Tick { now_ms: 122_000 });
        assert!(
            decisions.iter().all(|d| !matches!(d, SchedulerDecision::StartHandshake { .. })),
            "completed handshakes must not be re-initiated by the tick sweep"
        );
    }

    /// 已断开的 Peer 不得由 Tick 扫描发起握手（M3.5.4.1 要求 5）。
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
    // Task 4：派发、配额、公平性、sync_id 与分页成功路径
    //

    #[test]
    fn handshake_trigger_dispatches_first_page_with_new_snapshot() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        // 触发源 1（Ruling D5）：RunPage 由 HandshakeSucceeded 输入本身返回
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
        // 随后的 Tick（未到巡检间隔）不再产生决策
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
        // 首页由触发源 1（握手）派发（Ruling D5）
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
        // fresh 窗口内的再次触发计去重（补齐 Task 3 的 fresh 测试语义）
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
        custom.active_cap_global = 3; // 缩小以便测试
        let mut scheduler = AntiEntropyScheduler::new(custom);
        // 派发发生在握手（触发源 1），需累计全部输入的决策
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
        // saturated 先入队 3 条（达单 Peer 上限 2 后第 3 条仍 pending），other 随后
        all.extend(scheduler.on_input(SchedulerInput::PeerConnected { peer: saturated, now_ms: 1_000 }));
        all.extend(scheduler.on_input(handshake_ok(saturated, 2_000)));
        all.extend(scheduler.on_input(SchedulerInput::PeerConnected { peer: other, now_ms: 1_000 }));
        all.extend(scheduler.on_input(handshake_ok(other, 2_000)));
        all.extend(scheduler.on_input(SchedulerInput::Tick { now_ms: 62_000 }));
        // saturated 只派 2 条，other 仍能获得任务（不被队首饱和 Peer 阻塞）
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
        // 不存在「本地缓存为空则跳过」的路径：新任务（无任何本地状态）照常派发。
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        // RunPage 由触发源 1（握手）返回（Ruling D5）
        let decisions = scheduler.on_input(handshake_ok(p, 2_000));
        assert!(decisions.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
        assert!(scheduler.on_input(SchedulerInput::Tick { now_ms: 2_600 }).is_empty());
    }

    //
    // Task 5：失败分类、指数退避、放弃/重建/清退规则
    //

    /// 派发一次页请求并回馈一次失败，返回 (派发时的 RunPage, 失败回馈产生的决策)。
    /// 注：ready() 的握手输入本身已派发首页（Ruling D5），首个迭代 Tick 无决策，
    /// 此时以既有活动任务构造等效 RunPage；后续迭代由失败重回的 pending 经
    /// Tick 的尾部派发产出新的 RunPage。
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
        // 失败 1：2s；RetryDue 到期重试保留断点与 sync_id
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
        // 失败 3 的退避为 8s（指数）：未到期（冷却至 17_200）的 RetryDue 不派发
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
            now += 70_000; // 足够越过任何退避
            scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: now });
        }
        let metrics = scheduler.metrics();
        assert_eq!(metrics.tasks_failed, 1, "task given up after 6 consecutive failures");
        assert_eq!(metrics.active_tasks, 0);
        assert_eq!(metrics.pending_tasks, 0);
        // 冷却期内（至 412_700）触发不复活：入队被冷却门拦截，也不得被尾部派发提前派出
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms: 360_000 });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.pending_tasks, 0);
        assert_eq!(metrics.active_tasks, 0);
        // 冷却到期后触发恢复（保留原意完整性）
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
        // 触发源 1：两条 Route 各派发一个活动任务（单 Peer 上限 2）
        scheduler.on_input(handshake_ok(p, 2_000));
        assert_eq!(scheduler.metrics().active_tasks, 2);
        // ROUTE 失败一次：2s 退避（冷却至 4_700），任务带断点重回 pending
        scheduler.on_input(SchedulerInput::PageFailed {
            peer: p, route_id: ROUTE, failure: PageFailure::Transport, now_ms: 2_700,
        });
        // OTHER_ROUTE 在退避窗口内成功：成功路径的尾部派发不得提前派发 ROUTE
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
        // 冷却到期后 RetryDue 正常派发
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
        // 重建立即派发（无退避；决策由 PageFailed 输入本身返回），且 sync_id 必须变化
        match &rebuild[0] {
            SchedulerDecision::RunPage { sync_id, high_watermark, after_local_sequence, .. } => {
                assert_ne!(*sync_id, first_id, "rebuild must open a fresh sync session");
                assert_eq!(*high_watermark, 0);
                assert_eq!(*after_local_sequence, 0);
            }
            other => panic!("{other:?}"),
        }
        // 连续重建超过 3 次：冷却，不再无限重试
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
        // ready() 的握手已派发 ROUTE 任务（Ruling D5）：巡检再派发 OTHER_ROUTE（active=2），
        // 并为已被占用的 ROUTE 留一个 pending 候选 → 合计 3（brief 按 2 写，系未计入握手派发）
        assert_eq!(scheduler.metrics().pending_tasks + scheduler.metrics().active_tasks, 3);
        scheduler.on_input(SchedulerInput::PageFailed {
            peer: p, route_id: ROUTE, failure: PageFailure::Unauthorized, now_ms: 62_100,
        });
        let metrics = scheduler.metrics();
        assert_eq!(metrics.active_tasks, 0);
        assert_eq!(metrics.pending_tasks, 0, "all tasks of the peer purged");
        // Peer 级冷却：巡检不再为该 Peer 建任务
        scheduler.on_input(SchedulerInput::Tick { now_ms: 200_000 });
        assert_eq!(scheduler.metrics().pending_tasks, 0, "peer cooldown 300s");
        scheduler.on_input(SchedulerInput::Tick { now_ms: 400_000 });
        // 冷却到期：巡检重建候选并按 Ruling C 立即派发（故以活动任务计数断言复活）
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
        // 断点保留：RetryDue 到期后以同一 sync_id 续传（H/next 均带回）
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
    // Task 6：cache gap 恢复与恢复完成语义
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
        // b 先握手（触发源 1，Ruling D5）：RunPage 由 HandshakeSucceeded 输入返回
        let decisions = scheduler.on_input(handshake_ok(b, 2_000));
        assert!(
            decisions.iter().any(|d| matches!(
                d,
                SchedulerDecision::RunPage { peer, route_id, .. } if *peer == b && *route_id == ROUTE
            )),
            "b dispatched first"
        );
        // c 随后握手：候选因单 Route 单任务（跨 Peer）留队
        scheduler.on_input(handshake_ok(c, 2_000));
        assert_eq!(scheduler.metrics().pending_tasks, 1);
        // b 报告 cache_gap（本页消息已持久化，PageApplied 语义）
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
        // on_cache_gap 尾部派发（Ruling C）：恢复候选立即派出（c），
        // 被升级为恢复任务的 c 占据该 Route 的唯一活动槽位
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
        // b 处于 gap 冷却：下一轮输入不为 b 建任务
        scheduler.on_input(SchedulerInput::Tick { now_ms: 62_600 });
        let b_active = scheduler.metrics().per_peer_active.get(&b).copied().unwrap_or(0);
        assert_eq!(b_active, 0, "b is in gap cooldown");
        // 恢复任务完成 → recovery_completed 并清 route_recovery 标记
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
        // M3.5.5：单 Peer gap 后 E={p} ⊆ tried 且无待发恢复任务 → 不可恢复
        //（此前仅等待；Task 5 起给出显式报告）。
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

    // M3.5.5 Task 5: tried 集合、耗尽判定与重新武装。
    // 复用既有 helper：config() / peer() / handshake_ok(p, t)（与
    // cache_gap_reports_and_recovers_via_another_peer 同一建立模式：
    // RouteActive → PeerConnected×N → handshake_ok 依次握手；单 Route 单任务，
    // 首个握手者持有活动任务，其余为 pending 候选）。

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

    /// 带 gap 的 PageSummary：cache_gap=true 且缺口截至 gap。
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
        // a 报 gap：a 入 tried，恢复候选立即派给 b。
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: a, route_id: ROUTE, page: gap_page(9), now_ms: 3_000,
        });
        assert!(run_page_to(&decisions, b).is_some(), "recovery candidate goes to b");
        // b 的恢复任务也报 gap：换 c，不回 a/b。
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
        // b 的恢复任务报 gap：E={a,b}（eligible 集不含任务冷却过滤）、
        // E ⊆ tried、无活动/待发恢复任务 → 不可恢复，报告一次。
        let decisions = scheduler.on_input(SchedulerInput::PageApplied {
            peer: b, route_id: ROUTE, page: gap_page(9), now_ms: 4_000,
        });
        assert_eq!(
            decisions,
            vec![SchedulerDecision::ReportUnrecoverableGap { route_id: ROUTE, gap_through_sequence: 9, tried: 2 }]
        );
        assert_eq!(scheduler.metrics().unrecoverable_gaps, 1);
        // 无新触发：迟到的重复输入不再计（任务已移除，PageApplied 早退）。
        scheduler.on_input(SchedulerInput::PageApplied { peer: b, route_id: ROUTE, page: gap_page(9), now_ms: 5_000 });
        assert_eq!(scheduler.metrics().unrecoverable_gaps, 1);
    }

    #[test]
    fn gap_with_pending_recovery_task_waits_not_unrecoverable() {
        let (mut scheduler, a, b) = setup_two_peers_with_a_active();
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: a, route_id: ROUTE, page: gap_page(9), now_ms: 3_000,
        });
        // b 的恢复任务传输失败（非 gap）：任务带退避回到 pending（仍是恢复任务，
        // b 已在 tried）。存在待发恢复任务 → 不判耗尽，等待重试（docs/09 §4.2
        // 「Peer 暂时冷却 → 暂不视为永久失败」）。
        let decisions = scheduler.on_input(SchedulerInput::PageFailed {
            peer: b, route_id: ROUTE, failure: PageFailure::Transport, now_ms: 4_000,
        });
        assert!(decisions.iter().all(|d| !matches!(d, SchedulerDecision::ReportUnrecoverableGap { .. })));
        assert_eq!(scheduler.metrics().unrecoverable_gaps, 0);
        assert_eq!(scheduler.metrics().pending_tasks, 1, "recovery task requeued with backoff");
    }

    #[test]
    fn gap_with_all_candidates_cooldown_waits_not_unrecoverable() {
        // E 为空分支（docs/09 §4.2）：gap 到达时 eligible 集合 E 为空 → 等待，
        // 不判不可恢复。注意 E 含报 gap 的 Peer 本身（任务派发时 eligible），
        // 故本测试同时让两端不可选：b 经 Unauthorized 进入 Peer 级 300s 冷却
        //（Peer 级冷却使 eligible=false，区别于不把 Peer 移出 E 的任务级
        // 冷却）；a 持有活动任务后重连（会话按连接存在：role 清空、活动任务
        // 保留），其 gap 回馈到达时亦未握手 → E={} → 等待。
        let mut scheduler = AntiEntropyScheduler::new(config());
        let (a, b) = (peer(), peer());
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        for p in [a, b] {
            scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        }
        // b 先握手取得 ROUTE 任务；Unauthorized 清退 → b Peer 级冷却至 302_100
        assert!(run_page_to(&scheduler.on_input(handshake_ok(b, 2_000)), b).is_some());
        scheduler.on_input(SchedulerInput::PageFailed {
            peer: b, route_id: ROUTE, failure: PageFailure::Unauthorized, now_ms: 2_100,
        });
        // b 清退后 ROUTE 空闲：a 握手即接手活动任务
        assert!(run_page_to(&scheduler.on_input(handshake_ok(a, 2_200)), a).is_some());
        // a 重连：role 清空、活动任务保留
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
        // b 的恢复任务在飞时收到新订阅该 Route：清 tried、不动活动任务。
        let active_before = scheduler.metrics().active_tasks;
        assert_eq!(active_before, 1);
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: peer(), route_id: ROUTE, now_ms: 3_500 });
        assert_eq!(scheduler.metrics().active_tasks, active_before, "re-arm keeps active tasks");
        // 重新武装后 b 报 gap 不再判耗尽（tried 已清，b 只重新入 tried）。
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
        // b 恢复成功：本次缺口闭环，tried 清空。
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
        // a 的 gap 任务冷却 60s 已过（3_000 + 60_000 < 64_000）：新订阅触发
        // 重建 a 的任务（确定性派发），a 再次 gap → tried 已清空，b 可再次
        // 成为恢复候选（无「已试尽」记忆）。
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
        scheduler.on_input(SchedulerInput::RoutePresent { route_id: ROUTE }); // 仅存在：握手不产候选
        scheduler.on_input(handshake_ok(p, 2_000));
        // PropagationGap 产出 recovery=true 候选并立即派发（Ruling D3）
        let gap = scheduler.on_input(SchedulerInput::PropagationGap { route_id: ROUTE, now_ms: 3_000 });
        assert!(gap.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
        // 恢复任务遇 InvalidCursor：重建不得丢失 recovery 标记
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
        // 重建后的任务完成：计入 recovery_completed（而非仅 tasks_succeeded）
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

    // M3.5.5 Task 4: 断点恢复与 sync_counter 播种
    // 复用本模块既有 helper：config() / peer() / handshake_ok(p, t) / ready()
    // （scheduler.rs tests，与 cache_gap 测试同一套）。

    #[test]
    fn restored_breakpoints_resume_with_persisted_sync_id_and_h() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        // 恢复输入先于连接：对端未回来时任务在 pending 等待（docs/09 §2.4）。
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
        // Peer 回来并握手成功：恢复任务派发，sync_id/H/after 原样带回。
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
        let p = peer(); // 从未连接
        let decisions = scheduler.on_input(SchedulerInput::RestoreBreakpoints {
            items: vec![RestoredBreakpoint { peer: p, route_id: ROUTE, sync_id: [1; 16], high_watermark: 5, next_scan_sequence: 2 }],
            now_ms: 1_000,
        });
        assert!(!decisions.iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
        assert_eq!(scheduler.metrics().pending_tasks, 1, "restored task waits in pending");
    }

    /// Tick 驱动的 try_dispatch 不得逐出对端未回来的恢复任务（fix round 1，
    /// docs/09 §2.4）：driver 每 500ms Tick 一次，恢复任务必须穿过任意次
    /// Tick 存活到对端重连，且重连派发时原样带回持久断点。
    #[test]
    fn tick_does_not_evict_restored_task_for_unconnected_peer() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer(); // 从未连接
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
        // 多个 Tick（含跨巡检间隔的到点）不得逐出，也不得提前派发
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
        // 对端回来并握手成功：合并入队保留原断点，RunPage 原样带回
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
        // 已加载断点的最大计数器前缀是 500：新任务的 id 必须从 501 起。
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
        // 成功后迟到的 RetryDue 不得复活任务
        let decisions = scheduler.on_input(SchedulerInput::RetryDue { wake: Wake::Task(p, ROUTE), now_ms: 3_100 });
        assert!(decisions.is_empty());
        assert_eq!(scheduler.metrics().active_tasks, 0);
    }

    // M3.5.5 Task 6: Peer 状态清理（docs/09 §6）
    // 注意：on_peer_disconnected 已清理该 Peer 的 pending/active（既有行为），
    // 所以「断连后仍有任务」只能来自断连之后的新输入（如 RestoreBreakpoints）。

    #[test]
    fn idle_disconnected_peer_is_evicted_with_auxiliary_tables() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        // 连接期间产生 subscribed_seen/fresh 残留。
        scheduler.on_input(SchedulerInput::PeerSubscribed { peer: p, route_id: ROUTE, now_ms: 1_500 });
        scheduler.on_input(handshake_ok(p, 1_600));
        // 断连清理 pending/active，但 fresh/subscribed_seen/last_success_ms 留存。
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
        // 断连后新任务进入 pending：清理必须重查保护条件（docs/09 §6.1）。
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
        // 默认 1h 闲置 >> 所有冷却时长，冷却保护对默认配置是空转；把闲置
        // 阈值调小到 1s，让 60s gap 冷却跨过清理窗口，验证保护条件本身。
        let mut cfg = config();
        cfg.peer_idle_evict_ms = 1_000;
        let mut scheduler = AntiEntropyScheduler::new(cfg);
        let p = peer();
        scheduler.on_input(SchedulerInput::RouteActive { route_id: ROUTE });
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        assert!(scheduler.on_input(handshake_ok(p, 1_100)).iter().any(|d| matches!(d, SchedulerDecision::RunPage { .. })));
        // (p, ROUTE) 进入 60s gap 冷却，随后断连。
        scheduler.on_input(SchedulerInput::PageApplied {
            peer: p, route_id: ROUTE, page: gap_page(9), now_ms: 2_000,
        });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 2_100 });
        // 闲置 1s 已满、清理间隔已过（61_000 − 0 ≥ 60s），但任务冷却
        // 未到期（till 62_000）：保护。
        //（偏离记录：brief 原值 3_200 不满足 60s 清理间隔门控，扫描不会
        // 执行、保护分支未被覆盖；改为 61_000 ∈ [60_000, 62_000)。）
        scheduler.on_input(SchedulerInput::Tick { now_ms: 61_000 });
        assert_eq!(scheduler.metrics().peers_evicted, 0, "unexpired route cooldown protects the peer row");
        // 冷却到期后的下一轮扫描（间隔已过 123_000 − 61_000 ≥ 60s）：可清。
        scheduler.on_input(SchedulerInput::Tick { now_ms: 123_000 });
        assert_eq!(scheduler.metrics().peers_evicted, 1);
    }

    #[test]
    fn reconnected_peer_is_never_evicted() {
        let mut scheduler = AntiEntropyScheduler::new(config());
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 2_000 });
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 3_000 }); // 重连清零
        scheduler.on_input(SchedulerInput::Tick { now_ms: 3_000 + 3_600_000 + 61_000 });
        assert_eq!(scheduler.metrics().peers_evicted, 0, "connected peers are protected");
    }

    #[test]
    fn cleanup_scan_is_throttled_to_interval() {
        // 闲置阈值缩到 1s（同冷却保护测试）：让第二个 Peer 在末轮 Tick 时
        // 闲置已满——peers_evicted 停在 1 只能归因于 60s 节流门控
        //（门控失效则两个 Peer 都被清，计数为 2）。
        let mut cfg = config();
        cfg.peer_idle_evict_ms = 1_000;
        let mut scheduler = AntiEntropyScheduler::new(cfg);
        let p = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: p, now_ms: 1_000 });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: p, now_ms: 2_000 });
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_000 + 3_600_000 + 1_000 }); // 越过闲置且距上次清理（0）超过 60s
        assert_eq!(scheduler.metrics().peers_evicted, 1);
        // 再断连另一个 Peer（断连于 3_605_000，末轮 Tick 3_606_000 时闲置 1s
        // 已满）：距上轮扫描仅 3s < 60s，门控跳过本轮扫描。
        let q = peer();
        scheduler.on_input(SchedulerInput::PeerConnected { peer: q, now_ms: 2_000 + 3_600_000 + 2_000 });
        scheduler.on_input(SchedulerInput::PeerDisconnected { peer: q, now_ms: 2_000 + 3_600_000 + 3_000 });
        scheduler.on_input(SchedulerInput::Tick { now_ms: 2_000 + 3_600_000 + 4_000 });
        assert_eq!(scheduler.metrics().peers_evicted, 1, "scan throttled to 60s interval");
    }
}
