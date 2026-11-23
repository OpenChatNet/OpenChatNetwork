//! moka-backed verification cache for group admission tickets (docs/03 §7).
//! The ed25519 signature check is the expensive part and its result is
//! cacheable — tickets are self-certifying and carry no revocation — but
//! every non-signature condition (route, epoch, time window) is re-checked
//! on every call so hit-path error codes stay identical to the cold path.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use ocn_core::error::OcnError;
use ocn_core::ticket::{verify_ticket, TICKET_CLOCK_SKEW_MS};
use ocn_proto::v1::{GroupAdmissionTicket, GroupAdmissionTicketClaims};
use sha2::{Digest, Sha256};

#[derive(Clone)]
pub struct TicketCache {
    /// Key = SHA256(claims_bytes ++ signature) (spec §5).
    /// Signature-verified claims only.
    inner: moka::sync::Cache<[u8; 32], GroupAdmissionTicketClaims>,
    hits: Arc<AtomicU64>,
    misses: Arc<AtomicU64>,
}

const MAX_ENTRIES: u64 = 100_000;
const TTL_CAP: std::time::Duration = std::time::Duration::from_secs(600);

impl TicketCache {
    pub fn new() -> Self {
        Self {
            // Static TTL cap (docs/03 §7: 300s~600s). Per-ticket expiry is
            // enforced by the hit-path time check, not by cache eviction —
            // no Expiry trait, no timer-approximation window.
            inner: moka::sync::Cache::builder()
                .max_capacity(MAX_ENTRIES)
                .time_to_live(TTL_CAP)
                .build(),
            hits: Arc::new(AtomicU64::new(0)),
            misses: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub fn misses(&self) -> u64 {
        self.misses.load(Ordering::Relaxed)
    }
}

impl Default for TicketCache {
    fn default() -> Self {
        Self::new()
    }
}

/// Cached verify: hit path re-checks every non-signature condition in the
/// exact order and with the exact error codes of `verify_ticket`.
pub fn verify_with_cache(
    cache: &TicketCache,
    ticket: &GroupAdmissionTicket,
    now_ms: u64,
    route_id: &[u8],
    epoch: u64,
) -> Result<GroupAdmissionTicketClaims, OcnError> {
    let key = ticket_key(ticket);
    if let Some(claims) = cache.inner.get(&key) {
        cache.hits.fetch_add(1, Ordering::Relaxed);
        check_claims(&claims, now_ms, route_id, epoch)?;
        return Ok(claims);
    }
    cache.misses.fetch_add(1, Ordering::Relaxed);
    let claims = verify_ticket(ticket, now_ms, route_id, epoch)?;
    // Only a fully successful verification enters the cache: a signature-
    // valid ticket rejected for route/epoch mismatch must not be cached.
    cache.inner.insert(key, claims.clone());
    Ok(claims)
}

fn ticket_key(ticket: &GroupAdmissionTicket) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(&ticket.claims_bytes);
    hasher.update(&ticket.signature);
    hasher.finalize().into()
}

fn check_claims(
    claims: &GroupAdmissionTicketClaims,
    now_ms: u64,
    route_id: &[u8],
    epoch: u64,
) -> Result<(), OcnError> {
    if claims.route_id != route_id {
        return Err(OcnError::RouteMismatch);
    }
    if now_ms.saturating_add(TICKET_CLOCK_SKEW_MS) < claims.valid_from_ms {
        return Err(OcnError::InvalidTicket);
    }
    if now_ms > claims.expires_at_ms.saturating_add(TICKET_CLOCK_SKEW_MS) {
        return Err(OcnError::TicketExpired);
    }
    if epoch < claims.epoch_min || epoch > claims.epoch_max {
        return Err(OcnError::InvalidEpoch);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_core::error::OcnError;
    use ocn_core::identity::RootIdentity;
    use ocn_core::route::route_id_from_issuer_and_salt;
    use ocn_core::ticket::{issue_ticket, TICKET_CLOCK_SKEW_MS};
    use ocn_proto::v1::{GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole};

    const SALT: [u8; 32] = [7; 32];
    const NOW: u64 = 500_000_000;

    fn admin() -> RootIdentity {
        RootIdentity::from_secret([1; 32])
    }

    fn route() -> [u8; 32] {
        route_id_from_issuer_and_salt(&admin().public_key(), &SALT)
    }

    fn ticket_for(route: &[u8; 32], valid_from: u64, expires_at: u64) -> GroupAdmissionTicket {
        let admin = admin();
        issue_ticket(
            &admin,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: route.to_vec(),
                member_user_id: vec![3; 32],
                member_device_id: vec![4; 32],
                member_peer_id: vec![5; 32],
                member_device_public_key: vec![6; 32],
                role: GroupRole::Member as i32,
                permissions: vec!["submit".into(), "sync".into()],
                valid_from_ms: valid_from,
                expires_at_ms: expires_at,
                epoch_min: 0,
                epoch_max: 10,
                issuer_user_id: Vec::new(),
                issuer_public_key: Vec::new(),
                route_salt: SALT.to_vec(),
            },
        )
    }

    #[test]
    fn second_verification_of_same_ticket_hits_cache() {
        let cache = TicketCache::new();
        let route = route();
        let ticket = ticket_for(&route, NOW - 1_000, NOW + 60_000);
        let first = verify_with_cache(&cache, &ticket, NOW, &route, 1).unwrap();
        let second = verify_with_cache(&cache, &ticket, NOW, &route, 2).unwrap();
        assert_eq!(first.member_user_id, second.member_user_id);
        assert_eq!(cache.misses(), 1);
        assert_eq!(cache.hits(), 1);
    }

    #[test]
    fn tampered_signature_fails_and_does_not_pollute_cache() {
        let cache = TicketCache::new();
        let route = route();
        let mut ticket = ticket_for(&route, NOW - 1_000, NOW + 60_000);
        ticket.signature[0] ^= 0xFF;
        assert!(matches!(
            verify_with_cache(&cache, &ticket, NOW, &route, 1),
            Err(OcnError::InvalidTicket)
        ));
        assert_eq!(cache.misses(), 1);
        assert_eq!(cache.hits(), 0);
        // A later valid verification still succeeds: nothing bogus cached.
        let good = ticket_for(&route, NOW - 1_000, NOW + 60_000);
        assert!(verify_with_cache(&cache, &good, NOW, &route, 1).is_ok());
    }

    #[test]
    fn hit_path_rechecks_route_epoch_and_expiry() {
        let cache = TicketCache::new();
        let route = route();
        let ticket = ticket_for(&route, NOW - 1_000, NOW + 60_000);
        // Prime the cache entry.
        verify_with_cache(&cache, &ticket, NOW, &route, 1).unwrap();
        let other_route = [9u8; 32];
        assert!(matches!(
            verify_with_cache(&cache, &ticket, NOW, &other_route, 1),
            Err(OcnError::RouteMismatch)
        ));
        assert!(matches!(
            verify_with_cache(&cache, &ticket, NOW, &route, 99),
            Err(OcnError::InvalidEpoch)
        ));
        // Past expiry (beyond the skew allowance) the cached entry is dead.
        let late = NOW + 60_000 + TICKET_CLOCK_SKEW_MS + 1;
        assert!(matches!(
            verify_with_cache(&cache, &ticket, late, &route, 1),
            Err(OcnError::TicketExpired)
        ));
        // All three were hits — the re-checks run on the hit path.
        assert_eq!(cache.hits(), 3);
    }
}
