//! Local admin API (docs/03 §11.2): snapshot data types, rendering and the
//! Axum server. This file holds the data types; `node.rs` builds snapshots
//! from the swarm event loop (single writer), handlers only read.

/// Point-in-time view of relay state, built by the swarm event loop on
/// request. Plain data only — no locks, no handles.
#[derive(Debug, Clone)]
pub struct AdminSnapshot {
    pub uptime_secs: u64,
    pub watermark: u64,
    pub connected_peers: usize,
    pub peers: Vec<PeerBrief>,
    pub routes: Vec<RouteBrief>,
    pub intake: IntakeSnapshot,
}

#[derive(Debug, Clone)]
pub struct PeerBrief {
    pub peer_id: String,
    pub role: String,
    pub addr: Option<String>,
}

/// Redacted route view. `route` is `ocn_core::redact::fingerprint` output
/// (4-byte hex prefix) — the full 32-byte RouteID must never appear here.
#[derive(Debug, Clone)]
pub struct RouteBrief {
    pub route: String,
    pub subscribers: usize,
}

/// Four-source intake counters (W7b, M3.6.2), copied out of the event loop.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct IntakeSnapshot {
    pub gossip_n: u64,
    pub msg_n: u64,
    pub rs_n: u64,
    pub ae_n: u64,
    pub gossip_b: u64,
    pub msg_b: u64,
    pub rs_b: u64,
    pub ae_b: u64,
}

/// Clone-able, method-only view for the admin server task. Built by
/// `RelayHandle::admin_handle`; keeps the owned `RelayHandle` (and its
/// JoinHandle) exclusively in `run_daemon` for the final graceful stop.
#[derive(Clone)]
pub struct AdminHandle {
    pub(crate) channels: crate::node::RelayChannels,
    pub(crate) scheduler: crate::scheduler_driver::SchedulerDriverHandle,
    pub(crate) dropped_triggers: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

impl AdminHandle {
    pub async fn snapshot(&self) -> Result<AdminSnapshot, ocn_core::OcnError> {
        self.channels.admin_snapshot().await
    }

    /// Scheduler metrics with the relay-side dropped-trigger counter
    /// overlaid, same as `RelayHandle::anti_entropy_stats`.
    pub async fn scheduler_metrics(&self) -> Option<crate::scheduler::SchedulerMetrics> {
        let mut metrics = self.scheduler.metrics().await?;
        metrics.dropped_triggers += self
            .dropped_triggers
            .load(std::sync::atomic::Ordering::SeqCst);
        Some(metrics)
    }

    pub async fn request_shutdown(&self) {
        let _ = self.channels.request_shutdown().await;
    }
}
