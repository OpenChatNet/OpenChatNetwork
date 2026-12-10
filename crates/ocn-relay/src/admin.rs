//! Local admin API (docs/03 §11.2): snapshot data types, rendering and the
//! Axum server. This file holds the data types; `node.rs` builds snapshots
//! from the swarm event loop (single writer), handlers only read.

use serde_json::{json, Value};

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use std::net::SocketAddr;
use tokio::net::TcpListener;

use crate::scheduler::SchedulerMetrics;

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
    /// M3.6.3 spec §6: ticket verification cache counters.
    pub ticket_cache_hits: u64,
    pub ticket_cache_misses: u64,
    /// M3.6.4 overload protection (docs/03 §7): submit-gate and quota counters.
    pub peer_rate_limited_total: u64,
    pub route_rate_limited_total: u64,
    pub routes_admission_rejected_total: u64,
    pub quota_evicted_messages_total: u64,
    pub quota_evicted_bytes_total: u64,
    /// M3.6.5 spec §5: real health state ("ONLINE"/"DEGRADED"/"OVERLOADED"),
    /// evaluated by the relay at maintenance ticks and snapshot builds.
    pub health_state: &'static str,
    /// M3.6.5 spec §4.2: SQLite write latency (writer-thread accumulators,
    /// read side is load-only).
    pub sqlite_writes_total: u64,
    pub sqlite_write_duration_ms_total: u64,
    /// Monotone since process start (fetch_max; never reset by a read).
    pub sqlite_write_max_ms: u64,
    /// M3.6.5 spec §4.1: live cache size (SUM(cached_bytes) recomputed at
    /// the write-transaction close point).
    pub cached_bytes: u64,
    /// docs/13 Phase 1: AutoNAT verdict set — "UNKNOWN" / "PUBLIC" / "PRIVATE".
    /// Under `role = public` this is a watchdog reading, not the gate.
    pub nat_status: &'static str,
    /// Whether the relay currently publishes the DHT provider record.
    pub announcing: bool,
    /// The address list of the current advertisement.
    pub advertised_addresses: Vec<String>,
    /// docs/13 §9.5: listen addresses that could not be bound, each as
    /// `"<address>: <error>"`. The relay serves on the others.
    pub listen_failures: Vec<String>,
    /// docs/13 §9.4: "disabled" / "searching" / "mapped" /
    /// "gateway_not_found" / "non_routable_gateway".
    pub upnp_status: &'static str,
    /// docs/13 §9.4: the Kademlia mode in force ("client" / "server").
    pub kad_mode: &'static str,
    /// Routing-table entries right now, and the peers removed as dead since the process started (stability batch spec §4.3).
    pub kad_peers: usize,
    pub kad_evicted_peers_total: u64,
    /// docs/15 §3.8: the temporary blob store (all zero and `enabled = false` when blob is off).
    pub blob: crate::blob::BlobSnapshot,
}

#[derive(Debug, Clone)]
pub struct PeerBrief {
    pub peer_id: String,
    pub role: String,
    pub addr: Option<String>,
}

/// In-memory route lifecycle state (M3.6.3 spec §3). EXPIRED is not a
/// stored state — expiry is the maintenance tick's delete action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteStatus {
    Active,
    Idle,
}

impl RouteStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            RouteStatus::Active => "active",
            RouteStatus::Idle => "idle",
        }
    }
}

/// Redacted route view. `route` is `ocn_core::redact::fingerprint` output
/// (4-byte hex prefix) — the full 32-byte RouteID must never appear here.
#[derive(Debug, Clone)]
pub struct RouteBrief {
    pub route: String,
    pub subscribers: usize,
    /// M3.6.3 spec §6: "active" while live subscribers exist, "idle" inside
    /// the retention window; an expired route simply disappears from the list.
    pub status: &'static str,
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

/// Prometheus text format (version 0.0.4). All label values are fixed
/// source names, numeric gauges/counters only — no escaping needed.
/// Per-peer maps and `last_success_ms` are deliberately NOT exported
/// (label-cardinality rule, docs/11 M3.6.5).
pub fn render_prometheus(snap: &AdminSnapshot, sched: &SchedulerMetrics) -> String {
    /// `labels` (e.g. `{source="gossip"}`) appear on the sample line only —
    /// HELP/TYPE always carry the bare metric name per exposition format.
    fn emit(out: &mut String, _kind: &str, name: &str, labels: &str, _help: &str, value: u64) {
        out.push_str(&format!("{name}{labels} {value}\n"));
    }
    /// Declare a metric family: exactly one HELP and one TYPE line, emitted
    /// once per family — the exposition format rejects duplicates.
    fn declare(out: &mut String, kind: &str, name: &str, help: &str) {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} {kind}\n"));
    }
    let mut out = String::new();
    declare(&mut out, "gauge", "ocn_uptime_secs", "Seconds since relay start.");
    emit(&mut out, "gauge", "ocn_uptime_secs", "", "", snap.uptime_secs);
    declare(&mut out, "gauge", "ocn_watermark", "Highest local_sequence persisted.");
    emit(&mut out, "gauge", "ocn_watermark", "", "", snap.watermark);
    declare(&mut out, "gauge", "ocn_connected_peers", "Currently connected peers.");
    emit(&mut out, "gauge", "ocn_connected_peers", "", "", snap.connected_peers as u64);
    // M3.6.3 spec §6: `ocn_active_routes` now filters by status (was the
    // all-routes count — a semantic fix, noted in the implementation record);
    // idle routes get their own gauge.
    let active_routes = snap.routes.iter().filter(|r| r.status == "active").count() as u64;
    let idle_routes = snap.routes.iter().filter(|r| r.status == "idle").count() as u64;
    declare(&mut out, "gauge", "ocn_active_routes", "Active routes with live subscribers.");
    emit(&mut out, "gauge", "ocn_active_routes", "", "", active_routes);
    declare(&mut out, "gauge", "ocn_idle_routes", "Idle routes inside the retention window.");
    emit(&mut out, "gauge", "ocn_idle_routes", "", "", idle_routes);
    declare(&mut out, "counter", "ocn_ticket_cache_hits_total", "Ticket verifications served from cache.");
    emit(&mut out, "counter", "ocn_ticket_cache_hits_total", "", "", snap.ticket_cache_hits);
    declare(&mut out, "counter", "ocn_ticket_cache_misses_total", "Ticket verifications requiring a signature check.");
    emit(&mut out, "counter", "ocn_ticket_cache_misses_total", "", "", snap.ticket_cache_misses);
    // M3.6.4 overload protection (docs/03 §7).
    declare(&mut out, "counter", "ocn_peer_rate_limited_total", "Submits rejected by the peer rate limiter (OCN_3006).");
    emit(&mut out, "counter", "ocn_peer_rate_limited_total", "", "", snap.peer_rate_limited_total);
    declare(&mut out, "counter", "ocn_route_rate_limited_total", "Submits rejected by the route rate limiter (OCN_3006).");
    emit(&mut out, "counter", "ocn_route_rate_limited_total", "", "", snap.route_rate_limited_total);
    declare(&mut out, "counter", "ocn_routes_admission_rejected_total", "Route admissions rejected at the active-route cap (OCN_3002).");
    emit(&mut out, "counter", "ocn_routes_admission_rejected_total", "", "", snap.routes_admission_rejected_total);
    declare(&mut out, "counter", "ocn_quota_evicted_messages_total", "Cache messages evicted by quota enforcement.");
    emit(&mut out, "counter", "ocn_quota_evicted_messages_total", "", "", snap.quota_evicted_messages_total);
    declare(&mut out, "counter", "ocn_quota_evicted_bytes_total", "Cache payload bytes evicted by quota enforcement.");
    emit(&mut out, "counter", "ocn_quota_evicted_bytes_total", "", "", snap.quota_evicted_bytes_total);
    // M3.6.5: SQLite write latency + cache size.
    declare(&mut out, "counter", "ocn_sqlite_writes_total", "SQLite write transactions executed.");
    emit(&mut out, "counter", "ocn_sqlite_writes_total", "", "", snap.sqlite_writes_total);
    declare(&mut out, "counter", "ocn_sqlite_write_duration_ms_total", "Total SQLite write transaction milliseconds.");
    emit(&mut out, "counter", "ocn_sqlite_write_duration_ms_total", "", "", snap.sqlite_write_duration_ms_total);
    declare(&mut out, "gauge", "ocn_sqlite_write_max_ms", "Slowest single SQLite write since process start (monotone).");
    emit(&mut out, "gauge", "ocn_sqlite_write_max_ms", "", "", snap.sqlite_write_max_ms);
    declare(&mut out, "gauge", "ocn_cached_bytes", "Live cache bytes across all routes.");
    emit(&mut out, "gauge", "ocn_cached_bytes", "", "", snap.cached_bytes);
    // Stability batch spec §4.3: the dead-peer reaper's counter.
    declare(&mut out, "counter", "ocn_kad_dead_peers_evicted_total", "Routing-table peers removed as dead since the process started.");
    emit(&mut out, "counter", "ocn_kad_dead_peers_evicted_total", "", "", snap.kad_evicted_peers_total);
    // docs/15 §3.8: the temporary blob store.
    declare(&mut out, "gauge", "ocn_blob_bytes", "Bytes reserved by blobs on disk, staging and ready.");
    emit(&mut out, "gauge", "ocn_blob_bytes", "", "", snap.blob.bytes);
    declare(&mut out, "gauge", "ocn_blob_ready_count", "Promoted blobs on disk.");
    emit(&mut out, "gauge", "ocn_blob_ready_count", "", "", snap.blob.ready_count);
    declare(&mut out, "gauge", "ocn_blob_staging_count", "Blobs mid-upload.");
    emit(&mut out, "gauge", "ocn_blob_staging_count", "", "", snap.blob.staging_count);
    declare(&mut out, "counter", "ocn_blob_puts_total", "Blob chunks accepted.");
    emit(&mut out, "counter", "ocn_blob_puts_total", "", "", snap.blob.puts_total);
    declare(&mut out, "counter", "ocn_blob_gets_total", "Blob chunks served.");
    emit(&mut out, "counter", "ocn_blob_gets_total", "", "", snap.blob.gets_total);
    declare(&mut out, "counter", "ocn_blob_rejected_quota_total", "Uploads refused by the route or total quota (OCN_5004).");
    emit(&mut out, "counter", "ocn_blob_rejected_quota_total", "", "", snap.blob.rejected_quota_total);
    declare(&mut out, "counter", "ocn_blob_rejected_auth_total", "Blob requests refused at the ticket gate.");
    emit(&mut out, "counter", "ocn_blob_rejected_auth_total", "", "", snap.blob.rejected_auth_total);
    declare(&mut out, "counter", "ocn_blob_hash_mismatch_total", "Uploads whose ciphertext did not match their hash (OCN_5008).");
    emit(&mut out, "counter", "ocn_blob_hash_mismatch_total", "", "", snap.blob.hash_mismatch_total);
    declare(&mut out, "counter", "ocn_blob_expired_deleted_total", "Blobs deleted by the TTL and idle sweeps.");
    emit(&mut out, "counter", "ocn_blob_expired_deleted_total", "", "", snap.blob.expired_deleted_total);
    declare(&mut out, "counter", "ocn_blob_expired_bytes_total", "Blob bytes released by the TTL and idle sweeps.");
    emit(&mut out, "counter", "ocn_blob_expired_bytes_total", "", "", snap.blob.expired_bytes_total);
    declare(&mut out, "counter", "ocn_intake_messages_total", "Messages accepted per source.");
    declare(&mut out, "counter", "ocn_intake_bytes_total", "Payload bytes accepted per source.");
    for (source, n, b) in [
        ("gossip", snap.intake.gossip_n, snap.intake.gossip_b),
        ("submit", snap.intake.msg_n, snap.intake.msg_b),
        ("range_sync", snap.intake.rs_n, snap.intake.rs_b),
        ("anti_entropy", snap.intake.ae_n, snap.intake.ae_b),
    ] {
        emit(
            &mut out,
            "counter",
            "ocn_intake_messages_total",
            &format!("{{source=\"{source}\"}}"),
            "",
            n,
        );
        emit(
            &mut out,
            "counter",
            "ocn_intake_bytes_total",
            &format!("{{source=\"{source}\"}}"),
            "",
            b,
        );
    }
    declare(&mut out, "gauge", "ocn_scheduler_active_tasks", "Active anti-entropy tasks.");
    emit(&mut out, "gauge", "ocn_scheduler_active_tasks", "", "", sched.active_tasks as u64);
    declare(&mut out, "gauge", "ocn_scheduler_pending_tasks", "Pending anti-entropy tasks.");
    emit(&mut out, "gauge", "ocn_scheduler_pending_tasks", "", "", sched.pending_tasks as u64);
    declare(&mut out, "counter", "ocn_scheduler_tasks_succeeded_total", "Anti-entropy tasks succeeded.");
    emit(&mut out, "counter", "ocn_scheduler_tasks_succeeded_total", "", "", sched.tasks_succeeded);
    declare(&mut out, "counter", "ocn_scheduler_tasks_failed_total", "Anti-entropy tasks failed.");
    emit(&mut out, "counter", "ocn_scheduler_tasks_failed_total", "", "", sched.tasks_failed);
    declare(&mut out, "counter", "ocn_scheduler_recovery_completed_total", "Gap recoveries completed.");
    emit(&mut out, "counter", "ocn_scheduler_recovery_completed_total", "", "", sched.recovery_completed);
    declare(&mut out, "counter", "ocn_scheduler_gap_reports_total", "Client gap reports handled.");
    emit(&mut out, "counter", "ocn_scheduler_gap_reports_total", "", "", sched.gap_reports);
    declare(&mut out, "counter", "ocn_scheduler_deduped_requests_total", "Deduplicated scheduler requests.");
    emit(&mut out, "counter", "ocn_scheduler_deduped_requests_total", "", "", sched.deduped_requests);
    declare(&mut out, "counter", "ocn_scheduler_rejected_queue_total", "Requests rejected on queue caps.");
    emit(&mut out, "counter", "ocn_scheduler_rejected_queue_total", "", "", sched.rejected_queue);
    declare(&mut out, "counter", "ocn_scheduler_dropped_triggers_total", "Triggers dropped on channel caps.");
    emit(&mut out, "counter", "ocn_scheduler_dropped_triggers_total", "", "", sched.dropped_triggers);
    declare(&mut out, "counter", "ocn_scheduler_restored_breakpoints_total", "Breakpoints restored at startup.");
    emit(&mut out, "counter", "ocn_scheduler_restored_breakpoints_total", "", "", sched.restored_breakpoints);
    declare(&mut out, "counter", "ocn_scheduler_unrecoverable_gaps_total", "Gaps judged unrecoverable.");
    emit(&mut out, "counter", "ocn_scheduler_unrecoverable_gaps_total", "", "", sched.unrecoverable_gaps);
    declare(&mut out, "counter", "ocn_scheduler_peers_evicted_total", "Idle peers evicted.");
    emit(&mut out, "counter", "ocn_scheduler_peers_evicted_total", "", "", sched.peers_evicted);
    out
}

/// docs/03 §11.2 health payload. `state` is the relay-evaluated health
/// state (M3.6.5); everything else is unchanged from M3.6.3.
pub fn health_json(snap: &AdminSnapshot, version: &str) -> Value {
    json!({
        "state": snap.health_state,
        "uptime_secs": snap.uptime_secs,
        "version": version,
        "nat_status": snap.nat_status,
        "announcing": snap.announcing,
        "advertised_addresses": snap.advertised_addresses,
        "listen_failures": snap.listen_failures,
        "upnp_status": snap.upnp_status,
        "kad_mode": snap.kad_mode,
        "kad_peers": snap.kad_peers,
        "kad_evicted_peers_total": snap.kad_evicted_peers_total,
        "blob": {
            "enabled": snap.blob.enabled,
            "bytes": snap.blob.bytes,
            "limit_bytes": snap.blob.limit_bytes,
            "ready_count": snap.blob.ready_count,
            "staging_count": snap.blob.staging_count,
        },
    })
}

pub fn peers_json(snap: &AdminSnapshot) -> Value {
    json!({
        "count": snap.peers.len(),
        "peers": snap.peers.iter().map(|p| json!({
            "peer_id": p.peer_id,
            "role": p.role,
            "addr": p.addr,
        })).collect::<Vec<_>>(),
    })
}

pub fn routes_json(snap: &AdminSnapshot) -> Value {
    json!({
        "count": snap.routes.len(),
        "routes": snap.routes.iter().map(|r| json!({
            "route": redact_route_label(&r.route),
            "subscribers": r.subscribers,
            "status": r.status,
        })).collect::<Vec<_>>(),
    })
}

/// Defense in depth against upstream redaction regressions: whatever lands
/// in `RouteBrief.route`, never emit more than a fingerprint-shaped prefix
/// (8 hex chars + ellipsis, matching `ocn_core::redact::fingerprint`).
fn redact_route_label(label: &str) -> String {
    let mut out: String = label.chars().take(8).collect();
    out.push('\u{2026}');
    out
}

/// Bind the admin API to an already-bound listener. Returns the actual
/// address (useful for :0) and a receiver that fires once a shutdown
/// request has been acknowledged by the relay loop. Binding is done by the
/// caller, so port conflicts surface as a loud io error in `run_daemon`,
/// never inside this function.
pub fn spawn_admin(
    listener: TcpListener,
    handle: AdminHandle,
    version: &'static str,
) -> (SocketAddr, tokio::sync::oneshot::Receiver<()>) {
    let addr = listener.local_addr().expect("listener is bound");
    let (stop, stopped_rx) = StopSignal::new();
    let app = Router::new()
        .route("/admin/v1/health", get(health))
        .route("/admin/v1/metrics", get(metrics))
        .route("/admin/v1/peers", get(peers))
        .route("/admin/v1/routes", get(routes))
        .route("/admin/v1/shutdown", post(shutdown))
        .with_state((handle, stop, version));
    tokio::spawn(async move {
        // Server errors after startup are logged; the admin API never takes
        // the relay down with it.
        if let Err(err) = axum::serve(listener, app).await {
            tracing::warn!("admin server ended: {err}");
        }
    });
    (addr, stopped_rx)
}

/// Clone-able wrapper for the oneshot shutdown signal. Axum state must be
/// `Clone`, and `tokio::sync::oneshot::Sender` is not — so park it behind an
/// `Arc<Mutex<Option<_>>>` and fire it at most once (idempotent, like the
/// relay-side shutdown itself).
#[derive(Clone)]
struct StopSignal(std::sync::Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>);

impl StopSignal {
    fn new() -> (Self, tokio::sync::oneshot::Receiver<()>) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        (Self(std::sync::Arc::new(std::sync::Mutex::new(Some(tx)))), rx)
    }

    fn fire(&self) {
        if let Some(tx) = self.0.lock().unwrap().take() {
            let _ = tx.send(());
        }
    }
}

type AdminState = (AdminHandle, StopSignal, &'static str);

async fn health(State((handle, _, version)): State<AdminState>) -> Response {
    match handle.snapshot().await {
        Ok(snap) => Json(health_json(&snap, version)).into_response(),
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "relay unavailable").into_response(),
    }
}

async fn metrics(State((handle, _, _)): State<AdminState>) -> Response {
    let snap = match handle.snapshot().await {
        Ok(snap) => snap,
        Err(_) => return (StatusCode::SERVICE_UNAVAILABLE, "relay unavailable").into_response(),
    };
    let sched = match handle.scheduler_metrics().await {
        Some(sched) => sched,
        None => return (StatusCode::SERVICE_UNAVAILABLE, "relay unavailable").into_response(),
    };
    let body = render_prometheus(&snap, &sched);
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        body,
    )
        .into_response()
}

async fn peers(State((handle, _, _)): State<AdminState>) -> Response {
    match handle.snapshot().await {
        Ok(snap) => Json(peers_json(&snap)).into_response(),
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "relay unavailable").into_response(),
    }
}

async fn routes(State((handle, _, _)): State<AdminState>) -> Response {
    match handle.snapshot().await {
        Ok(snap) => Json(routes_json(&snap)).into_response(),
        Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "relay unavailable").into_response(),
    }
}

/// Idempotent graceful shutdown: same stop path as ctrl_c. 202 even if the
/// relay already stopped (the command send fails silently).
/// Requires a custom `X-OCN-Admin` header to block browser simple-request CSRF.
async fn shutdown(
    headers: axum::http::HeaderMap,
    State((handle, stop, _)): State<AdminState>,
) -> StatusCode {
    if !headers.contains_key("x-ocn-admin") {
        return StatusCode::FORBIDDEN;
    }
    handle.request_shutdown().await;
    stop.fire();
    StatusCode::ACCEPTED
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::BlobSnapshot;
    use crate::scheduler::SchedulerMetrics;
    use std::collections::HashMap;

    fn sample_snapshot() -> AdminSnapshot {
        AdminSnapshot {
            uptime_secs: 42,
            watermark: 100,
            connected_peers: 2,
            peers: vec![
                PeerBrief { peer_id: "12D3AAA".into(), role: "relay".into(), addr: Some("/ip4/127.0.0.1/tcp/9".into()) },
                PeerBrief { peer_id: "12D3BBB".into(), role: "unknown".into(), addr: None },
            ],
            routes: vec![
                RouteBrief { route: "abababab…".into(), subscribers: 3, status: "active" },
                RouteBrief { route: "02defaced".into(), subscribers: 0, status: "idle" },
            ],
            intake: IntakeSnapshot { gossip_n: 5, msg_n: 6, rs_n: 7, ae_n: 8, gossip_b: 50, msg_b: 60, rs_b: 70, ae_b: 80 },
            ticket_cache_hits: 5,
            ticket_cache_misses: 2,
            peer_rate_limited_total: 3,
            route_rate_limited_total: 4,
            routes_admission_rejected_total: 1,
            quota_evicted_messages_total: 7,
            quota_evicted_bytes_total: 2100,
            // M3.6.5: health state + SQLite write latency + cache size.
            health_state: "ONLINE",
            sqlite_writes_total: 11,
            sqlite_write_duration_ms_total: 23,
            sqlite_write_max_ms: 9,
            cached_bytes: 4096,
            nat_status: "UNKNOWN",
            announcing: true,
            advertised_addresses: vec![],
            listen_failures: vec![],
            upnp_status: "disabled",
            kad_mode: "server",
            kad_peers: 3,
            kad_evicted_peers_total: 1,
            blob: BlobSnapshot {
                enabled: true,
                bytes: 2048,
                limit_bytes: 2 * 1024 * 1024,
                ready_count: 2,
                staging_count: 1,
                puts_total: 9,
                gets_total: 4,
                rejected_quota_total: 0,
                rejected_auth_total: 1,
                hash_mismatch_total: 0,
                expired_deleted_total: 3,
                expired_bytes_total: 1024,
            },
        }
    }

    fn sample_scheduler() -> SchedulerMetrics {
        SchedulerMetrics {
            active_tasks: 1,
            pending_tasks: 2,
            per_peer_active: HashMap::new(),
            tasks_succeeded: 10,
            tasks_failed: 1,
            recovery_completed: 3,
            gap_reports: 0,
            cooldown_now: 0,
            deduped_requests: 4,
            rejected_queue: 0,
            restored_breakpoints: 2,
            unrecoverable_gaps: 0,
            dropped_triggers: 0,
            peers_evicted: 1,
            last_success_ms: HashMap::new(),
        }
    }

    #[test]
    fn prometheus_text_is_well_formed() {
        let text = render_prometheus(&sample_snapshot(), &sample_scheduler());
        for needle in [
            "# TYPE ocn_connected_peers gauge",
            "ocn_connected_peers 2",
            "ocn_active_routes 1",
            "ocn_idle_routes 1",
            "ocn_ticket_cache_hits_total 5",
            "ocn_ticket_cache_misses_total 2",
            "ocn_intake_messages_total{source=\"gossip\"} 5",
            "ocn_intake_bytes_total{source=\"anti_entropy\"} 80",
            "ocn_scheduler_tasks_succeeded_total 10",
            "ocn_uptime_secs 42",
            // M3.6.4: overload-protection counters.
            "ocn_peer_rate_limited_total 3",
            "ocn_route_rate_limited_total 4",
            "ocn_routes_admission_rejected_total 1",
            "ocn_quota_evicted_messages_total 7",
            "ocn_quota_evicted_bytes_total 2100",
            // M3.6.5: SQLite write latency + cache size.
            "# TYPE ocn_sqlite_writes_total counter",
            "ocn_sqlite_writes_total 11",
            "# TYPE ocn_sqlite_write_duration_ms_total counter",
            "ocn_sqlite_write_duration_ms_total 23",
            "# TYPE ocn_sqlite_write_max_ms gauge",
            "ocn_sqlite_write_max_ms 9",
            "# TYPE ocn_cached_bytes gauge",
            "ocn_cached_bytes 4096",
            // Stability batch spec §4.3: the dead-peer reaper's counter.
            "ocn_kad_dead_peers_evicted_total 1",
        ] {
            assert!(text.contains(needle), "missing {needle} in:\n{text}");
        }
        // Every metric line has a HELP and TYPE declaration.
        for line in text.lines().filter(|l| l.starts_with("ocn_")) {
            let name = line.split('{').next().unwrap().split(' ').next().unwrap();
            assert!(text.contains(&format!("# TYPE {name} ")), "{name} lacks TYPE");
        }
        // Exposition format allows exactly one HELP and one TYPE line per
        // metric family — a real Prometheus rejects duplicates.
        for line in text.lines().filter(|l| l.starts_with("# TYPE ")) {
            let count = text.lines().filter(|l| *l == line).count();
            assert_eq!(count, 1, "duplicate declaration: {line}");
        }
    }

    #[test]
    fn routes_output_never_contains_full_route_id() {
        let full = "ab".repeat(32); // 64 hex chars of a real route id
        let snap = AdminSnapshot { routes: vec![RouteBrief { route: full.clone(), subscribers: 0, status: "active" }], ..sample_snapshot() };
        // Even if a caller passes raw hex, the renderer must not emit it
        // unchecked: /routes JSON and /metrics both stay fingerprint-shaped.
        let json = routes_json(&snap).to_string();
        let metrics = render_prometheus(&snap, &sample_scheduler());
        assert!(!json.contains(&full));
        assert!(!metrics.contains(&full));
    }

    #[test]
    fn json_shapes_match_spec() {
        let health = health_json(&sample_snapshot(), "0.1.0");
        assert_eq!(health["state"], "ONLINE");
        assert_eq!(health["uptime_secs"], 42);
        assert_eq!(health["version"], "0.1.0");

        // M3.6.5: the state travels with the snapshot, no hardcoding.
        let degraded = AdminSnapshot { health_state: "DEGRADED", ..sample_snapshot() };
        assert_eq!(health_json(&degraded, "0.1.0")["state"], "DEGRADED");

        let peers = peers_json(&sample_snapshot());
        assert_eq!(peers["count"], 2);
        assert_eq!(peers["peers"][0]["peer_id"], "12D3AAA");
        assert_eq!(peers["peers"][0]["role"], "relay");

        let routes = routes_json(&sample_snapshot());
        assert_eq!(routes["count"], 2);
        assert_eq!(routes["routes"][0]["subscribers"], 3);
        assert_eq!(routes["routes"][0]["status"], "active");
        assert_eq!(routes["routes"][1]["status"], "idle");
    }

    #[test]
    fn health_json_carries_the_reachability_fields() {
        // docs/13 Phase 1: an operator reads `status` to learn whether the
        // relay is listed and what the advertisement says.
        let listed = AdminSnapshot {
            nat_status: "PUBLIC",
            announcing: true,
            advertised_addresses: vec!["/dns4/relay.example.com/udp/4001/quic-v1".into()],
            ..sample_snapshot()
        };
        let health = health_json(&listed, "0.1.0");
        assert_eq!(health["nat_status"], "PUBLIC");
        assert_eq!(health["announcing"], true);
        assert_eq!(health["advertised_addresses"], json!(["/dns4/relay.example.com/udp/4001/quic-v1"]));

        let unlisted = AdminSnapshot { nat_status: "UNKNOWN", announcing: false, advertised_addresses: vec![], ..sample_snapshot() };
        let health = health_json(&unlisted, "0.1.0");
        assert_eq!(health["nat_status"], "UNKNOWN");
        assert_eq!(health["announcing"], false);
        assert_eq!(health["advertised_addresses"], json!([]));
    }

    #[test]
    fn health_json_names_the_failed_listeners() {
        // docs/13 §9.5 item 1: a host without IPv6 still starts; the
        // operator learns which listener did not from `status`.
        let snapshot = AdminSnapshot {
            listen_failures: vec!["/ip6/::/udp/4001/quic-v1: Address family not supported".into()],
            ..sample_snapshot()
        };
        let health = health_json(&snapshot, "0.1.0");
        assert_eq!(
            health["listen_failures"],
            json!(["/ip6/::/udp/4001/quic-v1: Address family not supported"])
        );
    }

    #[test]
    fn health_json_carries_the_upnp_and_kad_readings() {
        // docs/13 §9.4: an operator reads `status` to learn whether the
        // gateway mapped anything and which DHT role the relay plays.
        let snapshot = AdminSnapshot {
            upnp_status: "non_routable_gateway",
            kad_mode: "client",
            listen_failures: vec![],
            ..sample_snapshot()
        };
        let health = health_json(&snapshot, "0.1.0");
        assert_eq!(health["upnp_status"], "non_routable_gateway");
        assert_eq!(health["kad_mode"], "client");
        assert_eq!(health["listen_failures"], json!([]));
        assert_eq!(health["kad_evicted_peers_total"], 1);
        assert_eq!(health["kad_peers"], 3);
    }

    #[test]
    fn blob_counters_show_in_the_metrics_and_the_health_payload() {
        let text = render_prometheus(&sample_snapshot(), &sample_scheduler());
        for line in [
            "# TYPE ocn_blob_bytes gauge",
            "ocn_blob_bytes 2048",
            "ocn_blob_ready_count 2",
            "ocn_blob_staging_count 1",
            "ocn_blob_puts_total 9",
            "ocn_blob_gets_total 4",
            "ocn_blob_rejected_quota_total 0",
            "ocn_blob_rejected_auth_total 1",
            "ocn_blob_hash_mismatch_total 0",
            "ocn_blob_expired_deleted_total 3",
            "ocn_blob_expired_bytes_total 1024",
        ] {
            assert!(text.lines().any(|found| found == line), "missing {line}");
        }
        let health = health_json(&sample_snapshot(), "0.1.0");
        assert_eq!(
            health["blob"],
            json!({"enabled": true, "bytes": 2048, "limit_bytes": 2_097_152, "ready_count": 2, "staging_count": 1})
        );
    }
}
