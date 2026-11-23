use std::collections::HashMap;
use std::time::{Duration, Instant};

use libp2p::PeerId;
use ocn_core::OcnError;
use ocn_proto::v1::{CacheSyncRequest, RelayRangeSyncRequest};
use prost::Message;
use sha2::{Digest, Sha256};

const DOMAIN: &[u8] = b"OCN-SYNC-REQUEST-V1";
const TTL: Duration = Duration::from_secs(600);
const MAX_SESSIONS: usize = 10_000;
const MAX_SYNC_REPLAY_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SyncRequestFingerprint(pub [u8; 32]);

#[derive(Debug, Clone)]
struct Session {
    route_id: Vec<u8>,
    high_watermark: u64,
    next_scan_sequence: u64,
    fingerprint: SyncRequestFingerprint,
    shape_fingerprint: SyncRequestFingerprint,
    response_bytes: Option<Vec<u8>>,
    expires_at: Instant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayDecision {
    New,
    Continue,
    Replay(Vec<u8>),
    InProgress,
}

pub struct SyncReplayCache {
    sessions: HashMap<(PeerId, Vec<u8>), Session>,
}

impl Default for SyncReplayCache {
    fn default() -> Self {
        Self::new()
    }
}

impl SyncReplayCache {
    pub fn new() -> Self {
        Self { sessions: HashMap::new() }
    }

    pub fn fingerprint(request: &CacheSyncRequest) -> SyncRequestFingerprint {
        let mut canonical = request.clone();
        canonical.admission_ticket = None;
        let body = canonical.encode_to_vec();
        let mut hasher = Sha256::new();
        hasher.update(DOMAIN);
        hasher.update(body);
        SyncRequestFingerprint(hasher.finalize().into())
    }

    pub fn shape_fingerprint(request: &CacheSyncRequest) -> SyncRequestFingerprint {
        let mut canonical = request.clone();
        canonical.after_local_sequence = 0;
        Self::fingerprint(&canonical)
    }

    pub fn known_high_watermark(&mut self, peer: PeerId, sync_id: &[u8]) -> Option<u64> {
        self.prune();
        self.sessions.get(&(peer, sync_id.to_vec())).map(|session| session.high_watermark)
    }

    pub fn begin(&mut self, peer: PeerId, request: &CacheSyncRequest) -> Result<ReplayDecision, OcnError> {
        self.prune();
        let key = (peer, request.sync_id.clone());
        let fingerprint = Self::fingerprint(request);
        let shape_fingerprint = Self::shape_fingerprint(request);
        let Some(session) = self.sessions.get(&key) else {
            self.reserve(peer, request, fingerprint)?;
            return Ok(ReplayDecision::New);
        };
        if session.route_id != request.route_id || session.high_watermark != request.high_watermark {
            return Err(OcnError::InvalidCursor);
        }
        if session.fingerprint == fingerprint {
            return Ok(match &session.response_bytes {
                Some(response) => ReplayDecision::Replay(response.clone()),
                None => ReplayDecision::InProgress,
            });
        }
        if request.after_local_sequence == session.next_scan_sequence
            && request.after_local_sequence != 0
            && shape_fingerprint == session.shape_fingerprint
        {
            self.reserve(peer, request, fingerprint)?;
            return Ok(ReplayDecision::Continue);
        }
        Err(OcnError::InvalidCursor)
    }

    pub fn complete(
        &mut self,
        peer: PeerId,
        sync_id: Vec<u8>,
        route_id: Vec<u8>,
        high_watermark: u64,
        next_scan_sequence: u64,
        fingerprint: SyncRequestFingerprint,
        shape_fingerprint: SyncRequestFingerprint,
        response_bytes: Vec<u8>,
    ) {
        // Enforce global 8 MiB response byte budget (mirroring RangeSyncSessions)
        // so cached sync responses cannot exhaust relay RAM.
        let mut total_bytes: usize = self
            .sessions
            .values()
            .filter_map(|s| s.response_bytes.as_ref().map(|b| b.len()))
            .sum();
        if let Some(prev) = self.sessions.get(&(peer, sync_id.clone())) {
            if let Some(b) = prev.response_bytes.as_ref() {
                total_bytes = total_bytes.saturating_sub(b.len());
            }
        }
        let incoming_len = response_bytes.len();
        let store_bytes = if incoming_len <= MAX_SYNC_REPLAY_BYTES {
            while total_bytes.saturating_add(incoming_len) > MAX_SYNC_REPLAY_BYTES {
                let oldest = self
                    .sessions
                    .iter()
                    .filter(|(_, s)| s.response_bytes.is_some())
                    .min_by_key(|(_, s)| s.expires_at)
                    .map(|(k, _)| k.clone());
                let Some(evict_key) = oldest else { break };
                if let Some(s) = self.sessions.get_mut(&evict_key) {
                    if let Some(evicted) = s.response_bytes.take() {
                        total_bytes = total_bytes.saturating_sub(evicted.len());
                    }
                }
            }
            Some(response_bytes)
        } else {
            None
        };
        self.sessions.insert(
            (peer, sync_id),
            Session {
                route_id,
                high_watermark,
                next_scan_sequence,
                fingerprint,
                shape_fingerprint,
                response_bytes: store_bytes,
                expires_at: Instant::now() + TTL,
            },
        );
    }

    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    pub fn abort(&mut self, peer: PeerId, sync_id: &[u8]) {
        self.sessions.remove(&(peer, sync_id.to_vec()));
    }

    fn reserve(
        &mut self,
        peer: PeerId,
        request: &CacheSyncRequest,
        fingerprint: SyncRequestFingerprint,
    ) -> Result<(), OcnError> {
        if self.sessions.len() >= MAX_SESSIONS {
            self.prune();
            if self.sessions.len() >= MAX_SESSIONS {
                self.sessions.keys().next().cloned().map(|key| self.sessions.remove(&key));
            }
        }
        self.sessions.insert(
            (peer, request.sync_id.clone()),
            Session {
                route_id: request.route_id.clone(),
                high_watermark: request.high_watermark,
                next_scan_sequence: request.after_local_sequence,
                fingerprint,
                shape_fingerprint: Self::shape_fingerprint(request),
                response_bytes: None,
                expires_at: Instant::now() + TTL,
            },
        );
        Ok(())
    }

    fn prune(&mut self) {
        let now = Instant::now();
        self.sessions.retain(|_, session| session.expires_at > now);
    }
}

const RANGE_SYNC_TTL: Duration = Duration::from_secs(600);
const MAX_RANGE_SYNC_SESSIONS: usize = 10_000;

/// 全局响应字节预算（docs/09 §3.1）：8 MiB 硬上限，按实际占用计费，
/// 不含会话元数据。
pub const RANGE_REPLAY_BUDGET_BYTES: usize = 8 * 1_048_576;

const RANGE_FINGERPRINT_DOMAIN: &[u8] = b"OCN-RANGE-SYNC-REQUEST-V1";

/// 逻辑页指纹：窗口字段置零（同一逻辑页的重试即使 window 随时间平移，
/// 也必须命中重放缓存——请求方重试会用新的 now 重建 window）。
pub fn range_fingerprint(request: &RelayRangeSyncRequest) -> [u8; 32] {
    let mut canonical = request.clone();
    canonical.window_start_ms = 0;
    canonical.window_end_ms = 0;
    let body = canonical.encode_to_vec();
    let mut hasher = Sha256::new();
    hasher.update(RANGE_FINGERPRINT_DOMAIN);
    hasher.update(body);
    hasher.finalize().into()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RangeReplayDecision {
    /// 无会话：新快照（H 由调用方 resolve）。
    New,
    /// 会话绑定有效但响应字节不可用（未完成或被逐出）：用会话原 H 重扫。
    Proceed,
    /// 精确重放最近响应字节。
    Replay(Vec<u8>),
    /// 同一请求在途：不可重放为空。
    InProgress,
}

#[derive(Debug, Clone)]
struct RangeSyncSession {
    route_id: [u8; 32],
    high_watermark: u64,
    last_scan_sequence: u64,
    fingerprint: Option<[u8; 32]>,
    response_bytes: Option<Vec<u8>>,
    completed_at: Option<Instant>,
    expires_at: Instant,
}

/// In-memory state for `/ocn/range-sync/1.0.0` (M3.5.3 + M3.5.5).
/// It fixes `(peer, sync_id)` to one Route and one responder-local H, and
/// caches the most recent response page bytes for exact replay under a global
/// byte budget (LRU by completion time evicts bytes, never the binding).
pub struct RangeSyncSessions {
    sessions: HashMap<(PeerId, Vec<u8>), RangeSyncSession>,
    replay_bytes: usize,
}

impl Default for RangeSyncSessions {
    fn default() -> Self {
        Self::new()
    }
}

impl RangeSyncSessions {
    pub fn new() -> Self {
        Self { sessions: HashMap::new(), replay_bytes: 0 }
    }

    /// `requested_h == 0` opens a new fixed-H snapshot; anything else must match
    /// the snapshot already bound to this `(peer, sync_id)`. A missing session
    /// (responder restart / TTL expiry) may resume from a caller-supplied valid H.
    pub fn begin(
        &mut self,
        peer: PeerId,
        request: &RelayRangeSyncRequest,
        resolved_h: u64,
    ) -> Result<RangeReplayDecision, OcnError> {
        self.prune();
        let route_id: [u8; 32] = request
            .route_id
            .clone()
            .try_into()
            .map_err(|_| OcnError::InvalidFormat)?;
        let key = (peer, request.sync_id.clone());
        let fingerprint = range_fingerprint(request);
        // 判定顺序（顺序即语义）：
        // 1) 会话存在 → 路由必须一致、H 必须等于会话 H（H=0 请求跳过直接
        //    H 比较——resolved_h 由响应方从自身水位固定，与请求方无关）。
        // 2) 指纹命中 → 该页已完成则重放（有字节）或用原 H 重扫（字节被
        //    逐出/超限未缓存，completed_at=Some）；未完成（completed_at=None）
        //    才是 InProgress。指纹命中优先于「H=0 快照不可重置」守卫：
        //    字节级相同的请求是重试不是重置（docs/07 §10 第 2 行）。
        // 3) 指纹不命中且 H=0 → 快照重置尝试，InvalidCursor（旧语义 (a)）。
        // 4) 指纹不命中且 H=会话 H → 续页，Proceed（用会话原 H 重扫）。
        let Some(session) = self.sessions.get(&key) else {
            if request.high_watermark != 0 {
                // 旧语义 (b)：无会话但调用方带了 H —— 允许 caller-supplied H
                // 续传（响应方重启/TTL 过期后的恢复路径）。
                self.reserve(key, route_id, request.high_watermark, Some(fingerprint));
                return Ok(RangeReplayDecision::Proceed);
            }
            self.reserve(key, route_id, resolved_h, Some(fingerprint));
            return Ok(RangeReplayDecision::New);
        };
        if session.route_id != route_id {
            return Err(OcnError::InvalidCursor);
        }
        if request.high_watermark != 0 && session.high_watermark != resolved_h {
            return Err(OcnError::InvalidCursor);
        }
        if session.fingerprint == Some(fingerprint) {
            return Ok(match (&session.completed_at, &session.response_bytes) {
                (Some(_), Some(bytes)) => RangeReplayDecision::Replay(bytes.clone()),
                (Some(_), None) => RangeReplayDecision::Proceed,
                (None, _) => RangeReplayDecision::InProgress,
            });
        }
        if request.high_watermark == 0 {
            return Err(OcnError::InvalidCursor); // 旧语义 (a)：快照不可重置
        }
        Ok(RangeReplayDecision::Proceed)
    }

    pub fn complete(
        &mut self,
        peer: PeerId,
        sync_id: &[u8],
        next_scan_sequence: u64,
        fingerprint: [u8; 32],
        response_bytes: Vec<u8>,
    ) {
        let key = (peer, sync_id.to_vec());
        self.prune();
        // 单响应超预算：直接不缓存字节（docs/09 §3.1 第 2 条护栏）。
        let response_bytes = if response_bytes.len() > RANGE_REPLAY_BUDGET_BYTES {
            None
        } else {
            Some(response_bytes)
        };
        // 回收旧字节，再按 LRU 逐出直到放得下。
        if let Some(session) = self.sessions.get_mut(&key) {
            if let Some(old) = session.response_bytes.take() {
                self.replay_bytes -= old.len();
            }
        }
        if let Some(bytes) = &response_bytes {
            while self.replay_bytes + bytes.len() > RANGE_REPLAY_BUDGET_BYTES {
                let victim = self
                    .sessions
                    .iter()
                    .filter(|(_, session)| session.response_bytes.is_some())
                    .min_by_key(|(_, session)| session.completed_at.unwrap_or(session.expires_at))
                    .map(|(key, _)| key.clone());
                let Some(victim) = victim else { break };
                if let Some(old) = self.sessions.get_mut(&victim).and_then(|s| s.response_bytes.take()) {
                    self.replay_bytes -= old.len();
                }
            }
            self.replay_bytes += bytes.len();
        }
        let now = Instant::now();
        match self.sessions.get_mut(&key) {
            Some(session) => {
                session.last_scan_sequence = next_scan_sequence;
                session.fingerprint = Some(fingerprint);
                session.response_bytes = response_bytes;
                session.completed_at = Some(now);
                session.expires_at = now + RANGE_SYNC_TTL;
            }
            None => {
                self.reserve(key.clone(), [0; 32], 0, Some(fingerprint));
                if let Some(session) = self.sessions.get_mut(&key) {
                    session.last_scan_sequence = next_scan_sequence;
                    session.response_bytes = response_bytes;
                    session.completed_at = Some(now);
                    session.expires_at = now + RANGE_SYNC_TTL;
                }
            }
        }
    }

    pub fn replay_bytes(&self) -> usize {
        self.replay_bytes
    }

    /// The responder-local H this `(peer, sync_id)` is bound to. A cache-miss
    /// rescan (`Proceed`) must use exactly this H, never a fresh snapshot.
    pub fn session_high_watermark(&self, peer: PeerId, sync_id: &[u8]) -> Option<u64> {
        self.sessions
            .get(&(peer, sync_id.to_vec()))
            .map(|session| session.high_watermark)
    }

    pub fn abort(&mut self, peer: PeerId, sync_id: &[u8]) {
        self.remove(&(peer, sync_id.to_vec()));
    }

    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    pub fn last_scan_sequence(&self, peer: PeerId, sync_id: &[u8]) -> Option<u64> {
        self.sessions
            .get(&(peer, sync_id.to_vec()))
            .map(|session| session.last_scan_sequence)
    }

    fn reserve(
        &mut self,
        key: (PeerId, Vec<u8>),
        route_id: [u8; 32],
        high_watermark: u64,
        fingerprint: Option<[u8; 32]>,
    ) {
        if self.sessions.len() >= MAX_RANGE_SYNC_SESSIONS {
            self.prune();
            if self.sessions.len() >= MAX_RANGE_SYNC_SESSIONS {
                if let Some(oldest) = self.sessions.keys().next().cloned() {
                    self.remove(&oldest);
                }
            }
        }
        self.sessions.insert(
            key,
            RangeSyncSession {
                route_id,
                high_watermark,
                last_scan_sequence: 0,
                fingerprint,
                response_bytes: None,
                completed_at: None,
                expires_at: Instant::now() + RANGE_SYNC_TTL,
            },
        );
    }

    fn remove(&mut self, key: &(PeerId, Vec<u8>)) {
        if let Some(session) = self.sessions.remove(key) {
            if let Some(bytes) = session.response_bytes {
                self.replay_bytes -= bytes.len();
            }
        }
    }

    fn prune(&mut self) {
        let now = Instant::now();
        let expired: Vec<(PeerId, Vec<u8>)> = self
            .sessions
            .iter()
            .filter(|(_, session)| session.expires_at <= now)
            .map(|(key, _)| key.clone())
            .collect();
        for key in expired {
            self.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer() -> PeerId {
        PeerId::random()
    }

    fn request(after: u64, high: u64, max_bytes: u32) -> CacheSyncRequest {
        CacheSyncRequest {
            route_id: vec![7; 32],
            after_local_sequence: after,
            max_messages: 100,
            max_bytes,
            high_watermark: high,
            sync_id: vec![9; 16],
            ..Default::default()
        }
    }

    #[test]
    fn identical_requests_have_identical_fingerprints() {
        assert_eq!(SyncReplayCache::fingerprint(&request(0, 42, 1000)), SyncReplayCache::fingerprint(&request(0, 42, 1000)));
    }

    #[test]
    fn every_request_parameter_change_changes_the_fingerprint() {
        let base = request(0, 42, 1000);
        for changed in [request(1, 42, 1000), request(0, 43, 1000), request(0, 42, 2000)] {
            assert_ne!(SyncReplayCache::fingerprint(&base), SyncReplayCache::fingerprint(&changed));
        }
    }

    #[test]
    fn exact_request_replays_after_completion() {
        let p = peer();
        let req = request(0, 42, 1000);
        let mut cache = SyncReplayCache::new();
        assert_eq!(cache.begin(p, &req).unwrap(), ReplayDecision::New);
        let fp = SyncReplayCache::fingerprint(&req);
        cache.complete(p, req.sync_id.clone(), req.route_id.clone(), 42, 10, fp, SyncReplayCache::shape_fingerprint(&req), b"response".to_vec());
        assert_eq!(cache.begin(p, &req).unwrap(), ReplayDecision::Replay(b"response".to_vec()));
    }

    #[test]
    fn changed_parameters_are_rejected() {
        let p = peer();
        let req = request(0, 42, 1000);
        let mut cache = SyncReplayCache::new();
        cache.begin(p, &req).unwrap();
        assert_eq!(cache.begin(p, &request(0, 42, 2000)), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn exact_continuation_is_allowed_after_completed_page() {
        let p = peer();
        let req = request(0, 42, 1000);
        let mut cache = SyncReplayCache::new();
        cache.begin(p, &req).unwrap();
        let fp = SyncReplayCache::fingerprint(&req);
        cache.complete(p, req.sync_id.clone(), req.route_id.clone(), 42, 10, fp, SyncReplayCache::shape_fingerprint(&req), b"response".to_vec());
        assert_eq!(cache.begin(p, &request(10, 42, 1000)).unwrap(), ReplayDecision::Continue);
    }

    #[test]
    fn same_request_while_in_progress_is_not_replayed_as_empty() {
        let p = peer();
        let req = request(0, 42, 1000);
        let mut cache = SyncReplayCache::new();
        cache.begin(p, &req).unwrap();
        assert_eq!(cache.begin(p, &req).unwrap(), ReplayDecision::InProgress);
    }


    #[test]
    fn ticket_changes_do_not_change_replay_fingerprint() {
        let mut a = request(0, 42, 1000);
        let mut b = a.clone();
        a.admission_ticket = Some(Default::default());
        b.admission_ticket = Some(ocn_proto::v1::GroupAdmissionTicket { claims_bytes: vec![1], signature: vec![2] });
        assert_eq!(SyncReplayCache::fingerprint(&a), SyncReplayCache::fingerprint(&b));
    }

    use ocn_proto::v1::RelayRangeSyncRequest;

    fn range_request(after: u64, high: u64) -> RelayRangeSyncRequest {
        RelayRangeSyncRequest {
            route_id: vec![7; 32],
            window_start_ms: 1_000,
            window_end_ms: 2_000,
            known_message_ids: Vec::new(),
            after_local_sequence: after,
            high_watermark: high,
            max_messages: 100,
            max_bytes: 1_048_576,
            sync_id: vec![9; 16],
            want_summary: false,
        }
    }

    #[test]
    fn range_sync_session_fixes_route_and_high_watermark() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let req = range_request(0, 0);
        assert_eq!(sessions.begin(p, &req, 42).unwrap(), RangeReplayDecision::New);
        // 同参重复：指纹命中且未完成 → InProgress（相同请求重试语义）。
        assert_eq!(sessions.begin(p, &req, 42).unwrap(), RangeReplayDecision::InProgress);
        // 会话 H=42 固定，H=41 的请求是 InvalidCursor。
        let wrong_h = range_request(0, 41);
        assert_eq!(sessions.begin(p, &wrong_h, 41), Err(OcnError::InvalidCursor));
        let mut wrong_route = range_request(0, 42);
        wrong_route.route_id = vec![8; 32];
        assert_eq!(sessions.begin(p, &wrong_route, 42), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn range_sync_snapshot_cannot_be_reset_with_the_same_sync_id() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let req = range_request(0, 0);
        assert_eq!(sessions.begin(p, &req, 42).unwrap(), RangeReplayDecision::New);
        // 同参重复现在是 InProgress（相同请求重试，docs/07 §10 第 2 行）。
        assert_eq!(sessions.begin(p, &req, 42).unwrap(), RangeReplayDecision::InProgress);
        // 真正的重置拒绝是「指纹不同 + H=0」。
        let reset = range_request(5, 0);
        assert_eq!(sessions.begin(p, &reset, 42), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn range_sync_can_resume_with_known_h_after_session_loss() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        // No local session (e.g. responder restart): a caller-supplied H is accepted.
        let resume = range_request(0, 42);
        assert_eq!(sessions.begin(p, &resume, 42).unwrap(), RangeReplayDecision::Proceed);
        // ...but it is fixed from then on.
        let bumped = range_request(0, 43);
        assert_eq!(sessions.begin(p, &bumped, 43), Err(OcnError::InvalidCursor));
        // A different sync_id opens an independent task.
        let mut fresh = range_request(0, 0);
        fresh.sync_id = vec![2; 16];
        assert_eq!(sessions.begin(p, &fresh, 43).unwrap(), RangeReplayDecision::New);
        assert_eq!(sessions.len(), 2);
    }

    #[test]
    fn range_sync_completion_records_scan_progress() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let req = range_request(0, 0);
        sessions.begin(p, &req, 42).unwrap();
        sessions.complete(p, &req.sync_id, 40, range_fingerprint(&req), b"page".to_vec());
        assert_eq!(sessions.last_scan_sequence(p, &req.sync_id), Some(40));
        sessions.abort(p, &req.sync_id);
        assert_eq!(sessions.len(), 0);
        assert_eq!(sessions.replay_bytes(), 0);
    }

    #[test]
    fn exact_retry_replays_cached_response_bytes() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let req = range_request(0, 0);
        assert_eq!(sessions.begin(p, &req, 42).unwrap(), RangeReplayDecision::New);
        let fp = range_fingerprint(&req);
        sessions.complete(p, &req.sync_id, 10, fp, b"page-bytes".to_vec());
        assert_eq!(
            sessions.begin(p, &req, 42).unwrap(),
            RangeReplayDecision::Replay(b"page-bytes".to_vec())
        );
    }

    #[test]
    fn window_shift_is_still_an_exact_retry() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let req = range_request(0, 0);
        sessions.begin(p, &req, 42).unwrap();
        sessions.complete(p, &req.sync_id, 10, range_fingerprint(&req), b"page".to_vec());
        let mut shifted = req.clone();
        shifted.window_start_ms += 500;
        shifted.window_end_ms += 500;
        assert!(matches!(
            sessions.begin(p, &shifted, 42).unwrap(),
            RangeReplayDecision::Replay(_)
        ));
    }

    #[test]
    fn in_progress_retry_is_not_replayed_as_empty() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let req = range_request(0, 0);
        sessions.begin(p, &req, 42).unwrap();
        assert_eq!(sessions.begin(p, &req, 42).unwrap(), RangeReplayDecision::InProgress);
    }

    #[test]
    fn evicted_replay_falls_back_to_rescan_with_original_h() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let req = range_request(0, 0);
        sessions.begin(p, &req, 42).unwrap();
        // 大响应挤掉小响应（LRU 按完成时间，预算 8 MiB）。
        let big = vec![0u8; RANGE_REPLAY_BUDGET_BYTES - 1];
        sessions.complete(p, &req.sync_id, 10, range_fingerprint(&req), b"page".to_vec());
        let mut other = range_request(0, 0);
        other.sync_id = vec![8; 16];
        sessions.begin(p, &other, 43).unwrap();
        sessions.complete(p, &other.sync_id, 10, range_fingerprint(&other), big);
        assert_eq!(sessions.begin(p, &req, 42).unwrap(), RangeReplayDecision::Proceed);
    }

    #[test]
    fn evicted_replay_rescan_uses_original_session_h() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let req = range_request(0, 0);
        sessions.begin(p, &req, 42).unwrap();
        sessions.complete(p, &req.sync_id, 10, range_fingerprint(&req), b"page".to_vec());
        // 字节被预算逐出（新会话 H=99 的大响应挤占）；H=0 精确重试 → Proceed。
        // 节点层 Proceed 钉住的必须是会话原始 H=42（session_high_watermark），
        // 不是 0（complete None 分支的占位）也不是重扫时的当前水位 99——
        // 否则快照漂移会静默复活。
        let mut other = range_request(0, 0);
        other.sync_id = vec![8; 16];
        sessions.begin(p, &other, 99).unwrap();
        sessions.complete(
            p,
            &other.sync_id,
            10,
            range_fingerprint(&other),
            vec![0u8; RANGE_REPLAY_BUDGET_BYTES - 1],
        );
        assert_eq!(sessions.begin(p, &req, 42).unwrap(), RangeReplayDecision::Proceed);
        assert_eq!(sessions.session_high_watermark(p, &req.sync_id), Some(42));
        // 原始 H 绑定仍然生效：H=99 的后续请求被拒，证明会话没有漂移到 99。
        let drifted = range_request(0, 99);
        assert_eq!(sessions.begin(p, &drifted, 99), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn oversize_response_is_never_cached_but_binding_survives() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let req = range_request(0, 0);
        sessions.begin(p, &req, 42).unwrap();
        let oversize = vec![0u8; RANGE_REPLAY_BUDGET_BYTES + 1];
        sessions.complete(p, &req.sync_id, 10, range_fingerprint(&req), oversize);
        assert_eq!(sessions.begin(p, &req, 42).unwrap(), RangeReplayDecision::Proceed);
        // 绑定仍有效：请求带 H=43（≠会话 H 42）被拒。
        let wrong_h = range_request(0, 43);
        assert_eq!(sessions.begin(p, &wrong_h, 43), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn lru_evicts_oldest_bytes_keeps_metadata_under_budget() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        let half = vec![0u8; RANGE_REPLAY_BUDGET_BYTES / 2];
        let mut first = range_request(0, 0);
        first.sync_id = vec![1; 16];
        let mut second = range_request(0, 0);
        second.sync_id = vec![2; 16];
        let mut third = range_request(0, 0);
        third.sync_id = vec![3; 16];
        sessions.begin(p, &first, 42).unwrap();
        sessions.complete(p, &first.sync_id, 1, range_fingerprint(&first), half.clone());
        sessions.begin(p, &second, 43).unwrap();
        sessions.complete(p, &second.sync_id, 1, range_fingerprint(&second), half.clone());
        sessions.begin(p, &third, 44).unwrap();
        sessions.complete(p, &third.sync_id, 1, range_fingerprint(&third), half.clone());
        // 第三个半预算挤出第一个；第二个仍在（LRU 按完成时间）。
        assert_eq!(sessions.begin(p, &first, 42).unwrap(), RangeReplayDecision::Proceed);
        assert!(matches!(sessions.begin(p, &second, 43).unwrap(), RangeReplayDecision::Replay(_)));
        assert!(matches!(sessions.begin(p, &third, 44).unwrap(), RangeReplayDecision::Replay(_)));
        assert!(sessions.replay_bytes() <= RANGE_REPLAY_BUDGET_BYTES);
    }
}
