use std::collections::HashMap;
use std::time::{Duration, Instant};

use libp2p::PeerId;
use ocn_core::OcnError;
use ocn_proto::v1::CacheSyncRequest;
use prost::Message;
use sha2::{Digest, Sha256};

const DOMAIN: &[u8] = b"OCN-SYNC-REQUEST-V1";
const TTL: Duration = Duration::from_secs(600);
const MAX_SESSIONS: usize = 10_000;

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
        self.sessions.insert(
            (peer, sync_id),
            Session {
                route_id,
                high_watermark,
                next_scan_sequence,
                fingerprint,
                shape_fingerprint,
                response_bytes: Some(response_bytes),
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

#[derive(Debug, Clone)]
struct RangeSyncSession {
    route_id: [u8; 32],
    high_watermark: u64,
    last_scan_sequence: u64,
    expires_at: Instant,
}

/// Lightweight in-memory state for `/ocn/range-sync/1.0.0` (M3.5.3).
/// It fixes `(peer, sync_id)` to one Route and one responder-local H.
/// Exact response replay and full resumable task state belong to M3.5.5.
pub struct RangeSyncSessions {
    sessions: HashMap<(PeerId, Vec<u8>), RangeSyncSession>,
}

impl Default for RangeSyncSessions {
    fn default() -> Self {
        Self::new()
    }
}

impl RangeSyncSessions {
    pub fn new() -> Self {
        Self { sessions: HashMap::new() }
    }

    /// `requested_h == 0` opens a new fixed-H snapshot; anything else must match
    /// the snapshot already bound to this `(peer, sync_id)`. A missing session
    /// (responder restart / TTL expiry) may resume from a caller-supplied valid H.
    pub fn begin(
        &mut self,
        peer: PeerId,
        sync_id: &[u8],
        route_id: &[u8; 32],
        requested_h: u64,
        resolved_h: u64,
    ) -> Result<(), OcnError> {
        self.prune();
        let key = (peer, sync_id.to_vec());
        if requested_h == 0 && self.sessions.contains_key(&key) {
            return Err(OcnError::InvalidCursor);
        }
        if let Some(session) = self.sessions.get(&key) {
            if session.route_id != *route_id || session.high_watermark != resolved_h {
                return Err(OcnError::InvalidCursor);
            }
            return Ok(());
        }
        self.reserve(key, route_id, resolved_h)
    }

    pub fn complete(&mut self, peer: PeerId, sync_id: &[u8], next_scan_sequence: u64) {
        if let Some(session) = self.sessions.get_mut(&(peer, sync_id.to_vec())) {
            session.last_scan_sequence = next_scan_sequence;
            session.expires_at = Instant::now() + RANGE_SYNC_TTL;
        }
    }

    pub fn abort(&mut self, peer: PeerId, sync_id: &[u8]) {
        self.sessions.remove(&(peer, sync_id.to_vec()));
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
        route_id: &[u8; 32],
        high_watermark: u64,
    ) -> Result<(), OcnError> {
        if self.sessions.len() >= MAX_RANGE_SYNC_SESSIONS {
            self.prune();
            if self.sessions.len() >= MAX_RANGE_SYNC_SESSIONS {
                if let Some(oldest) = self.sessions.keys().next().cloned() {
                    self.sessions.remove(&oldest);
                }
            }
        }
        self.sessions.insert(
            key,
            RangeSyncSession {
                route_id: *route_id,
                high_watermark,
                last_scan_sequence: 0,
                expires_at: Instant::now() + RANGE_SYNC_TTL,
            },
        );
        Ok(())
    }

    fn prune(&mut self) {
        let now = Instant::now();
        self.sessions.retain(|_, session| session.expires_at > now);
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

    #[test]
    fn range_sync_session_fixes_route_and_high_watermark() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        assert_eq!(sessions.begin(p, b"sync", &[7; 32], 0, 42), Ok(()));
        assert_eq!(sessions.begin(p, b"sync", &[7; 32], 42, 42), Ok(()));
        assert_eq!(sessions.begin(p, b"sync", &[7; 32], 41, 41), Err(OcnError::InvalidCursor));
        assert_eq!(sessions.begin(p, b"sync", &[8; 32], 42, 42), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn range_sync_snapshot_cannot_be_reset_with_the_same_sync_id() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        assert_eq!(sessions.begin(p, b"sync", &[7; 32], 0, 42), Ok(()));
        assert_eq!(sessions.begin(p, b"sync", &[7; 32], 0, 42), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn range_sync_can_resume_with_known_h_after_session_loss() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        // No local session (e.g. responder restart): a caller-supplied H is accepted.
        assert_eq!(sessions.begin(p, b"sync", &[7; 32], 42, 42), Ok(()));
        // ...but it is fixed from then on.
        assert_eq!(sessions.begin(p, b"sync", &[7; 32], 43, 43), Err(OcnError::InvalidCursor));
        // A different sync_id opens an independent task.
        assert_eq!(sessions.begin(p, b"other", &[7; 32], 0, 43), Ok(()));
        assert_eq!(sessions.len(), 2);
    }

    #[test]
    fn range_sync_completion_records_scan_progress() {
        let p = peer();
        let mut sessions = RangeSyncSessions::new();
        sessions.begin(p, b"sync", &[7; 32], 0, 42).unwrap();
        sessions.complete(p, b"sync", 40);
        assert_eq!(sessions.last_scan_sequence(p, b"sync"), Some(40));
        sessions.abort(p, b"sync");
        assert_eq!(sessions.len(), 0);
    }
}
