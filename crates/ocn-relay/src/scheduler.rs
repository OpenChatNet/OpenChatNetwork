//! M3.5.4 Anti-Entropy scheduler: pure decision state machine.
//! No I/O, no clock reads (`now_ms` arrives inside every input), no RNG —
//! deterministic unit testing per docs/08 §2.

use std::collections::HashMap;

use libp2p::PeerId;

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

#[derive(Debug, Clone)]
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

pub struct AntiEntropyScheduler {
    /// Task 2 起消费（no-op 骨架阶段尚未读取）。
    #[allow(dead_code)]
    config: SchedulerConfig,
    metrics: SchedulerMetrics,
}

impl AntiEntropyScheduler {
    pub fn new(config: SchedulerConfig) -> Self {
        Self { config, metrics: SchedulerMetrics::default() }
    }

    pub fn metrics(&self) -> SchedulerMetrics {
        let mut metrics = self.metrics.clone();
        metrics.active_tasks = 0; // Task 4 起填真值
        metrics.pending_tasks = 0;
        metrics.cooldown_now = 0;
        metrics
    }

    pub fn on_input(&mut self, input: SchedulerInput) -> Vec<SchedulerDecision> {
        let _ = input;
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
