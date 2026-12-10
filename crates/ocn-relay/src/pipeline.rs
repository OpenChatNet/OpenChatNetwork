use libp2p::PeerId;
use ocn_core::envelope::verify_envelope;
use ocn_core::ticket::{PERM_INVITE_SUBMIT, PERM_SUBMIT, PERM_SUBSCRIBE, PERM_SYNC};
use ocn_net::peer_id_from_ed25519;
use ocn_core::OcnError;
use crate::ticket_cache::{verify_with_cache, TicketCache};
use ocn_proto::v1::{CacheSyncRequest, GroupAdmissionTicketClaims, MessageEnvelope, MessageEnvelopeBody, MessageType, NodeRole, RelayRangeSyncRequest, RouteSubscribeRequest};
use ocn_store::StoreError;
use prost::Message;

pub const MAX_ENVELOPE_BYTES: usize = 1_048_576;
pub const MAX_SYNC_MESSAGES: u32 = 100;
pub const MAX_SYNC_BYTES: u32 = 1_048_576;
pub const MAX_WANTED_MESSAGE_IDS: usize = 256;

#[derive(Debug, Clone, PartialEq)]
pub struct ValidatedSyncRequest {
    pub route_id: [u8; 32],
    pub after_local_sequence: u64,
    pub high_watermark: u64,
    pub max_messages: u32,
    pub max_bytes: u32,
    pub sync_id: Vec<u8>,
    pub request: CacheSyncRequest,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ValidatedEnvelope {
    pub message_id: [u8; 32],
    pub route_id: [u8; 32],
    pub body: MessageEnvelopeBody,
    pub expires_at_ms: u64,
    pub encoded: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ingress {
    /// Submitted over `/ocn/message` by the connected client, whose libp2p PeerID is attached.
    Client(PeerId),
    /// Received over GossipSub from another relay; the connection peer is not the sender.
    Relay,
}

pub fn validate_envelope(envelope: &MessageEnvelope, now_ms: u64, ingress: Ingress, cache: &TicketCache) -> Result<ValidatedEnvelope, OcnError> {
    let encoded = envelope.encode_to_vec();
    if encoded.len() > MAX_ENVELOPE_BYTES {
        return Err(OcnError::MessageTooLarge);
    }
    let message_id: [u8; 32] = envelope
        .message_id
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidFormat)?;

    let unverified = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())
        .map_err(|_| OcnError::InvalidFormat)?;
    let route_id: [u8; 32] = unverified
        .route_id
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidFormat)?;

    let ticket = envelope.admission_ticket.as_ref().ok_or(OcnError::InvalidTicket)?;
    let claims = verify_with_cache(cache, ticket, now_ms, &route_id, unverified.epoch)?;

    let body = if is_invite_submit_ticket(&claims) {
        // The invite route carries two things (2026-11-29 §5): a Welcome
        // from someone holding a card with a KeyPackage, and a
        // ContactRequest from someone holding a new-format card. Nothing
        // else under a wildcard ticket.
        if unverified.message_type != MessageType::MlsWelcome as i32
            && unverified.message_type != MessageType::ContactRequest as i32
        {
            return Err(OcnError::UnauthorizedRoute);
        }
        let device_public_key: [u8; 32] = unverified
            .sender_device_id
            .as_slice()
            .try_into()
            .map_err(|_| OcnError::InvalidSignature)?;
        let owner = peer_id_from_ed25519(&device_public_key).ok_or(OcnError::InvalidPeerId)?;
        if unverified.sender_peer_id != owner.to_bytes() {
            return Err(OcnError::InvalidPeerId);
        }
        if let Ingress::Client(peer) = ingress {
            if unverified.sender_peer_id != peer.to_bytes() {
                return Err(OcnError::InvalidPeerId);
            }
        }
        verify_envelope(envelope, &device_public_key)?
    } else {
        if !claims.permissions.iter().any(|p| p == PERM_SUBMIT) {
            return Err(OcnError::UnauthorizedRoute);
        }
        let device_public_key = check_member_binding(&claims, ingress)?;
        let body = verify_envelope(envelope, &device_public_key)?;
        if body.sender_peer_id != claims.member_peer_id {
            return Err(OcnError::InvalidPeerId);
        }
        body
    };

    if body.ttl_seconds == 0 {
        return Err(OcnError::InvalidTtl);
    }
    if body.created_at_ms > i64::MAX as u64 {
        return Err(OcnError::InvalidFormat);
    }
    let expires_at_ms = body
        .created_at_ms
        .checked_add(u64::from(body.ttl_seconds) * 1000)
        .filter(|&v| v <= i64::MAX as u64)
        .ok_or(OcnError::InvalidTtl)?;
    if expires_at_ms <= now_ms {
        return Err(OcnError::MessageExpired);
    }

    Ok(ValidatedEnvelope {
        message_id,
        route_id,
        body,
        expires_at_ms,
        encoded,
    })
}

fn is_invite_submit_ticket(claims: &GroupAdmissionTicketClaims) -> bool {
    claims.permissions.len() == 1
        && claims.permissions[0] == PERM_INVITE_SUBMIT
        && claims.member_device_public_key.is_empty()
        && claims.member_peer_id.is_empty()
}


pub fn validate_sync_request(
    request: &CacheSyncRequest,
    peer: PeerId,
    current_high_watermark: u64,
    now_ms: u64,
    cache: &TicketCache,
) -> Result<ValidatedSyncRequest, OcnError> {
    let route_id: [u8; 32] = request
        .route_id
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidFormat)?;
    if request.max_messages > MAX_SYNC_MESSAGES
        || request.max_bytes == 0
        || request.max_bytes > MAX_SYNC_BYTES
        || request.wanted_message_ids.len() > MAX_WANTED_MESSAGE_IDS
        || request.wanted_message_ids.iter().any(|id| id.len() != 32)
    {
        return Err(OcnError::SyncLimitExceeded);
    }
    let ticket = request.admission_ticket.as_ref().ok_or(OcnError::InvalidTicket)?;
    let ticket_claims = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())
        .map_err(|_| OcnError::InvalidFormat)?;
    let claims = verify_with_cache(cache, ticket, now_ms, &route_id, ticket_claims.epoch_min)?;
    check_member_binding(&claims, Ingress::Client(peer))?;
    if !claims.permissions.iter().any(|permission| permission == "sync") {
        return Err(OcnError::UnauthorizedRoute);
    }
    if request.sync_id.len() > 64 {
        return Err(OcnError::SyncLimitExceeded);
    }

    let high_watermark = if request.high_watermark == 0 {
        current_high_watermark
    } else {
        request.high_watermark
    };
    if high_watermark > current_high_watermark || request.after_local_sequence > high_watermark {
        return Err(OcnError::InvalidCursor);
    }
    Ok(ValidatedSyncRequest {
        route_id,
        after_local_sequence: request.after_local_sequence,
        high_watermark,
        max_messages: request.max_messages.clamp(1, MAX_SYNC_MESSAGES),
        max_bytes: request.max_bytes,
        sync_id: request.sync_id.clone(),
        request: request.clone(),
    })
}

pub fn validate_subscription(request: &RouteSubscribeRequest, now_ms: u64, peer: PeerId, cache: &TicketCache) -> Result<u64, OcnError> {
    let route_id: [u8; 32] = request
        .route_id
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidFormat)?;
    let ticket = request.ticket.as_ref().ok_or(OcnError::InvalidTicket)?;
    let unverified = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())
        .map_err(|_| OcnError::InvalidFormat)?;
    let claims = verify_with_cache(cache, ticket, now_ms, &route_id, unverified.epoch_min)?;
    check_member_binding(&claims, Ingress::Client(peer))?;
    if !claims
        .permissions
        .iter()
        .any(|p| p == PERM_SUBSCRIBE || p == PERM_SYNC)
    {
        return Err(OcnError::UnauthorizedRoute);
    }
    Ok(claims.expires_at_ms)
}

/// Ties the ticket's member PeerID to the device key it names, and (for client ingress) to the
/// authenticated connection peer. Returns the device public key on success.
pub(crate) fn check_member_binding(claims: &GroupAdmissionTicketClaims, ingress: Ingress) -> Result<[u8; 32], OcnError> {
    let device_public_key: [u8; 32] = claims
        .member_device_public_key
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidSignature)?;
    let owner = peer_id_from_ed25519(&device_public_key).ok_or(OcnError::InvalidPeerId)?;
    if claims.member_peer_id != owner.to_bytes() {
        return Err(OcnError::InvalidPeerId);
    }
    if let Ingress::Client(peer) = ingress {
        if claims.member_peer_id != peer.to_bytes() {
            return Err(OcnError::InvalidPeerId);
        }
    }
    Ok(device_public_key)
}

/// Validated `/ocn/range-sync/1.0.0` request (M3.5.3).
/// `high_watermark = 0` is resolved to the responder's own snapshot H here.
#[derive(Debug, Clone, PartialEq)]
pub struct ValidatedRangeSyncRequest {
    pub route_id: [u8; 32],
    pub known_message_ids: Vec<[u8; 32]>,
    pub window_start_ms: u64,
    pub window_end_ms: u64,
    pub after_local_sequence: u64,
    pub high_watermark: u64,
    pub max_messages: u32,
    pub max_bytes: u32,
    pub sync_id: Vec<u8>,
    pub want_summary: bool,
}

/// Shape checks shared by the responder (inbound) and the requester (outbound).
/// These are independent of any Relay's `local_sequence` space, so they must not
/// consult `current_high_watermark` (docs/07 §4.2, §5.2).
pub fn validate_range_sync_request_shape(request: &RelayRangeSyncRequest) -> Result<(), OcnError> {
    if request.route_id.len() != 32 {
        return Err(OcnError::InvalidFormat);
    }
    if request.known_message_ids.len() > MAX_WANTED_MESSAGE_IDS
        || request.known_message_ids.iter().any(|id| id.len() != 32)
        || request.max_messages > MAX_SYNC_MESSAGES
        || request.max_bytes == 0
        || request.max_bytes > MAX_SYNC_BYTES
        || request.sync_id.len() > 64
    {
        return Err(OcnError::SyncLimitExceeded);
    }
    Ok(())
}

/// Protocol-boundary validation for Relay-to-Relay Range Sync (docs/07 §3.2, §4.2).
/// Relay role/capability authorization is separate and happens in the node loop.
pub fn validate_range_sync_request(
    request: &RelayRangeSyncRequest,
    current_high_watermark: u64,
) -> Result<ValidatedRangeSyncRequest, OcnError> {
    validate_range_sync_request_shape(request)?;
    let route_id: [u8; 32] = request
        .route_id
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidFormat)?;
    if request.window_start_ms > request.window_end_ms
        || request.high_watermark > current_high_watermark
        || (request.high_watermark != 0 && request.after_local_sequence > request.high_watermark)
        || (request.high_watermark == 0 && request.after_local_sequence != 0)
    {
        return Err(OcnError::InvalidCursor);
    }
    let known_message_ids = request
        .known_message_ids
        .iter()
        .map(|id| <[u8; 32]>::try_from(id.as_slice()).expect("length validated above"))
        .collect();
    Ok(ValidatedRangeSyncRequest {
        route_id,
        known_message_ids,
        window_start_ms: request.window_start_ms,
        window_end_ms: request.window_end_ms,
        after_local_sequence: request.after_local_sequence,
        high_watermark: if request.high_watermark == 0 {
            current_high_watermark
        } else {
            request.high_watermark
        },
        max_messages: request.max_messages.clamp(1, MAX_SYNC_MESSAGES),
        max_bytes: request.max_bytes,
        sync_id: request.sync_id.clone(),
        want_summary: request.want_summary,
    })
}

/// Store errors must not be collapsed into RelayUnavailable: the requester
/// needs 4004 (cursor) vs 4006 (limit) to decide whether to reset a snapshot.
pub fn map_store_error(error: StoreError) -> OcnError {
    match error {
        StoreError::InvalidCursor => OcnError::InvalidCursor,
        StoreError::SyncLimitExceeded => OcnError::SyncLimitExceeded,
        _ => OcnError::RelayUnavailable,
    }
}

/// Connection-layer authorization (docs/07 §3.1-§3.2): only an authenticated
/// Relay peer that negotiated `ocn.range-sync-v1` may call Range Sync.
pub fn authorize_range_sync_peer(peer_role: Option<i32>, supports_range_sync: bool) -> Result<(), OcnError> {
    match peer_role {
        Some(role) if role == NodeRole::Relay as i32 && supports_range_sync => Ok(()),
        _ => Err(OcnError::UnauthorizedRoute),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_core::envelope::build_envelope;
    use ocn_core::identity::{DeviceIdentity, RootIdentity};
    use ocn_core::route::route_id_from_issuer_and_salt;
    use ocn_core::ticket::issue_ticket;
    use ocn_proto::v1::{GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageType, ProtocolVersion};
    use prost::Message;
    use libp2p::PeerId;
    use ocn_net::peer_id_from_ed25519;

    const NOW: u64 = 1_800_000_000_000;
    const MIN: u64 = 60_000;
    const SALT: [u8; 32] = [0x77; 32];

    fn tc() -> TicketCache {
        TicketCache::new()
    }

    struct Fixture {
        admin: RootIdentity,
        route: [u8; 32],
        member_device: DeviceIdentity,
        member_peer: PeerId,
    }

    fn fixture() -> Fixture {
        let admin = RootIdentity::from_secret([1u8; 32]);
        let route = route_id_from_issuer_and_salt(&admin.public_key(), &SALT);
        let member_device = DeviceIdentity::from_secret([5u8; 32]);
        let member_peer = peer_id_from_ed25519(&member_device.public_key()).unwrap();
        Fixture {
            admin,
            route,
            member_device,
            member_peer,
        }
    }

    fn client(f: &Fixture) -> Ingress {
        Ingress::Client(f.member_peer)
    }

    fn ticket_with_salt(
        f: &Fixture,
        route: &[u8],
        salt: &[u8],
        epoch_min: u64,
        epoch_max: u64,
        expires_at_ms: u64,
        permissions: Vec<String>,
    ) -> GroupAdmissionTicket {
        issue_ticket(
            &f.admin,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: route.to_vec(),
                member_user_id: vec![3; 32],
                member_device_id: vec![4; 32],
                member_peer_id: f.member_peer.to_bytes(),
                member_device_public_key: f.member_device.public_key().to_vec(),
                role: GroupRole::Member as i32,
                valid_from_ms: NOW - MIN,
                expires_at_ms,
                epoch_min,
                epoch_max,
                permissions,
                issuer_user_id: vec![],
                issuer_public_key: vec![],
                route_salt: salt.to_vec(),
            },
        )
    }

    fn ticket(f: &Fixture, route: &[u8], epoch_min: u64, epoch_max: u64, expires_at_ms: u64) -> GroupAdmissionTicket {
        ticket_with_salt(
            f,
            route,
            &SALT,
            epoch_min,
            epoch_max,
            expires_at_ms,
            vec!["submit".into(), "sync".into(), "subscribe".into()],
        )
    }

    fn body(route: &[u8], epoch: u64, created_at_ms: u64, ttl_seconds: u32) -> MessageEnvelopeBody {
        MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: route.to_vec(),
            sender_peer_id: vec![],
            sender_device_id: vec![4; 32],
            epoch,
            message_type: MessageType::MlsApplication as i32,
            created_at_ms,
            ttl_seconds,
            mls_payload: b"ciphertext".to_vec(),
            sender_card: Vec::new(),
        }
    }

    fn envelope(f: &Fixture, body: &MessageEnvelopeBody, ticket: GroupAdmissionTicket) -> MessageEnvelope {
        let mut body = body.clone();
        if body.sender_peer_id.is_empty() {
            body.sender_peer_id = f.member_peer.to_bytes();
        }
        build_envelope(&f.member_device, &body, ticket)
    }

    #[test]
    fn valid_envelope_is_accepted_with_ttl_based_expiry() {
        let f = fixture();
        let env = envelope(&f, &body(&f.route, 3, NOW, 600), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        let v = validate_envelope(&env, NOW, client(&f), &tc()).unwrap();
        assert_eq!(v.route_id, f.route);
        assert_eq!(v.expires_at_ms, NOW + 600_000);
        assert_eq!(v.encoded, env.encode_to_vec());
        assert_eq!(v.message_id.to_vec(), env.message_id);
    }

    #[test]
    fn oversized_envelope_is_rejected() {
        let f = fixture();
        let mut big = body(&f.route, 3, NOW, 600);
        big.mls_payload = vec![0u8; MAX_ENVELOPE_BYTES];
        let env = envelope(&f, &big, ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::MessageTooLarge));
    }

    #[test]
    fn envelope_without_ticket_is_rejected() {
        let f = fixture();
        let mut env = envelope(&f, &body(&f.route, 3, NOW, 600), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        env.admission_ticket = None;
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::InvalidTicket));
    }

    #[test]
    fn ticket_for_other_route_is_route_mismatch() {
        let f = fixture();
        let other_salt = [0x88u8; 32];
        let other_route = route_id_from_issuer_and_salt(&f.admin.public_key(), &other_salt);
        let env = envelope(
            &f,
            &body(&f.route, 3, NOW, 600),
            ticket_with_salt(&f, &other_route, &other_salt, 0, 10, NOW + 60 * MIN, vec!["submit".into()]),
        );
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::RouteMismatch));
    }

    #[test]
    fn epoch_outside_ticket_range_is_rejected() {
        let f = fixture();
        let env = envelope(&f, &body(&f.route, 11, NOW, 600), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::InvalidEpoch));
    }

    #[test]
    fn envelope_signed_by_non_member_device_is_rejected() {
        let f = fixture();
        let outsider = DeviceIdentity::from_secret([9u8; 32]);
        let env = build_envelope(&outsider, &body(&f.route, 3, NOW, 600), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::InvalidSignature));
    }

    #[test]
    fn expired_message_is_rejected() {
        let f = fixture();
        let env = envelope(&f, &body(&f.route, 3, NOW - 700_000, 600), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::MessageExpired));
    }

    #[test]
    fn zero_ttl_is_rejected() {
        let f = fixture();
        let env = envelope(&f, &body(&f.route, 3, NOW, 0), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::InvalidTtl));
    }

    #[test]
    fn overflow_ttl_and_i64_max_created_at_are_rejected() {
        let f = fixture();
        let env = envelope(&f, &body(&f.route, 3, i64::MAX as u64, 600), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::InvalidTtl));
        let env2 = envelope(&f, &body(&f.route, 3, u64::MAX, 1), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert_eq!(validate_envelope(&env2, NOW, client(&f), &tc()), Err(OcnError::InvalidFormat));
    }

    #[test]
    fn sync_only_ticket_cannot_submit_envelope() {
        let f = fixture();
        let t = ticket_with_salt(&f, &f.route, &SALT, 0, 10, NOW + 60 * MIN, vec!["sync".into()]);
        let env = envelope(&f, &body(&f.route, 3, NOW, 600), t);
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::UnauthorizedRoute));
    }

    #[test]
    fn submit_only_ticket_cannot_subscribe() {
        let f = fixture();
        let t = ticket_with_salt(&f, &f.route, &SALT, 0, 10, NOW + 60 * MIN, vec!["submit".into()]);
        let req = RouteSubscribeRequest {
            route_id: f.route.to_vec(),
            ticket: Some(t),
            enable_realtime_push: true,
        };
        assert_eq!(validate_subscription(&req, NOW, f.member_peer, &tc()), Err(OcnError::UnauthorizedRoute));
    }

    #[test]
    fn invite_submit_wildcard_ticket_allows_welcome_and_contact_request_only() {
        let f = fixture();
        let scanner_device = DeviceIdentity::from_secret([77u8; 32]);
        let scanner_peer = peer_id_from_ed25519(&scanner_device.public_key()).unwrap();
        let invite_ticket = issue_ticket(
            &f.admin,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: f.route.to_vec(),
                member_user_id: vec![],
                member_device_id: vec![],
                member_peer_id: vec![],
                member_device_public_key: vec![],
                role: GroupRole::Member as i32,
                valid_from_ms: NOW - MIN,
                expires_at_ms: NOW + 60 * MIN,
                epoch_min: 0,
                epoch_max: u64::MAX,
                permissions: vec![PERM_INVITE_SUBMIT.into()],
                issuer_user_id: vec![],
                issuer_public_key: vec![],
                route_salt: SALT.to_vec(),
            },
        );

        // Welcome from arbitrary scanner succeeds (both Client and Relay ingress).
        let mut welcome_body = body(&f.route, 0, NOW, 600);
        welcome_body.message_type = MessageType::MlsWelcome as i32;
        welcome_body.sender_peer_id = scanner_peer.to_bytes();
        welcome_body.sender_device_id = scanner_device.public_key().to_vec();
        let welcome_env = build_envelope(&scanner_device, &welcome_body, invite_ticket.clone());
        assert!(validate_envelope(&welcome_env, NOW, Ingress::Client(scanner_peer), &tc()).is_ok());
        assert!(validate_envelope(&welcome_env, NOW, Ingress::Relay, &tc()).is_ok());

        // ContactRequest from the same scanner passes both ingress points
        // (spec 2026-11-29 §5): the relay does not look inside.
        let mut request_body = welcome_body.clone();
        request_body.message_type = MessageType::ContactRequest as i32;
        request_body.mls_payload = vec![1, 2, 3];
        request_body.sender_card = vec![4, 5, 6];
        let request_env = build_envelope(&scanner_device, &request_body, invite_ticket.clone());
        assert!(validate_envelope(&request_env, NOW, Ingress::Client(scanner_peer), &tc()).is_ok());
        assert!(validate_envelope(&request_env, NOW, Ingress::Relay, &tc()).is_ok());

        // MlsApplication with invite_submit ticket is rejected.
        let mut app_body = welcome_body.clone();
        app_body.message_type = MessageType::MlsApplication as i32;
        let app_env = build_envelope(&scanner_device, &app_body, invite_ticket.clone());
        assert_eq!(
            validate_envelope(&app_env, NOW, Ingress::Client(scanner_peer), &tc()),
            Err(OcnError::UnauthorizedRoute)
        );

        // Subscribe with invite_submit ticket is rejected.
        let sub_req = RouteSubscribeRequest {
            route_id: f.route.to_vec(),
            ticket: Some(invite_ticket),
            enable_realtime_push: true,
        };
        assert_eq!(
            validate_subscription(&sub_req, NOW, scanner_peer, &tc()),
            Err(OcnError::InvalidSignature)
        );
    }

    #[test]
    fn valid_subscription_returns_ticket_expiry() {
        let f = fixture();
        let t = ticket(&f, &f.route, 0, 10, NOW + 60 * MIN);
        let req = RouteSubscribeRequest {
            route_id: f.route.to_vec(),
            ticket: Some(t),
            enable_realtime_push: true,
        };
        assert_eq!(validate_subscription(&req, NOW, f.member_peer, &tc()), Ok(NOW + 60 * MIN));
    }

    #[test]
    fn subscription_with_expired_ticket_is_rejected() {
        let f = fixture();
        let req = RouteSubscribeRequest {
            route_id: f.route.to_vec(),
            ticket: Some(ticket(&f, &f.route, 0, 10, NOW - 10 * MIN)),
            enable_realtime_push: false,
        };
        assert_eq!(validate_subscription(&req, NOW, f.member_peer, &tc()), Err(OcnError::TicketExpired));
    }

    #[test]
    fn subscription_with_wrong_route_id_is_rejected() {
        let f = fixture();
        let req = RouteSubscribeRequest {
            route_id: vec![0x99; 32],
            ticket: Some(ticket(&f, &f.route, 0, 10, NOW + 60 * MIN)),
            enable_realtime_push: false,
        };
        assert_eq!(validate_subscription(&req, NOW, f.member_peer, &tc()), Err(OcnError::RouteMismatch));
    }

    fn outsider_peer() -> PeerId {
        peer_id_from_ed25519(&DeviceIdentity::from_secret([9u8; 32]).public_key()).unwrap()
    }

    #[test]
    fn client_submitting_from_a_peer_other_than_the_ticket_holder_is_rejected() {
        let f = fixture();
        let env = envelope(&f, &body(&f.route, 3, NOW, 600), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert_eq!(
            validate_envelope(&env, NOW, Ingress::Client(outsider_peer()), &tc()),
            Err(OcnError::InvalidPeerId)
        );
    }

    #[test]
    fn ticket_naming_a_peer_that_does_not_own_the_device_key_is_rejected() {
        let f = fixture();
        let mut t = ticket(&f, &f.route, 0, 10, NOW + 60 * MIN);
        let mut claims = GroupAdmissionTicketClaims::decode(t.claims_bytes.as_slice()).unwrap();
        claims.member_peer_id = outsider_peer().to_bytes();
        t = issue_ticket(&f.admin, claims);
        let env = envelope(&f, &body(&f.route, 3, NOW, 600), t);
        assert_eq!(validate_envelope(&env, NOW, Ingress::Relay, &tc()), Err(OcnError::InvalidPeerId));
    }

    #[test]
    fn sender_peer_id_must_match_the_ticket_holder() {
        let f = fixture();
        let mut b = body(&f.route, 3, NOW, 600);
        b.sender_peer_id = outsider_peer().to_bytes();
        let env = build_envelope(&f.member_device, &b, ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert_eq!(validate_envelope(&env, NOW, client(&f), &tc()), Err(OcnError::InvalidPeerId));
    }

    #[test]
    fn gossip_from_a_relay_is_validated_on_envelope_and_ticket_not_on_connection_peer() {
        let f = fixture();
        let env = envelope(&f, &body(&f.route, 3, NOW, 600), ticket(&f, &f.route, 0, 10, NOW + 60 * MIN));
        assert!(validate_envelope(&env, NOW, Ingress::Relay, &tc()).is_ok());
    }

    #[test]
    fn subscription_from_a_peer_other_than_the_ticket_holder_is_rejected() {
        let f = fixture();
        let req = RouteSubscribeRequest {
            route_id: f.route.to_vec(),
            ticket: Some(ticket(&f, &f.route, 0, 10, NOW + 60 * MIN)),
            enable_realtime_push: true,
        };
        assert_eq!(
            validate_subscription(&req, NOW, outsider_peer(), &tc()),
            Err(OcnError::InvalidPeerId)
        );
    }
}

#[cfg(test)]
mod sync_request_tests {
    use super::*;
    use ocn_core::identity::{DeviceIdentity, RootIdentity};
    use ocn_core::route::route_id_from_issuer_and_salt;
    use ocn_core::ticket::issue_ticket;
    use ocn_net::peer_id_from_ed25519;
    use ocn_proto::v1::{CacheSyncRequest, GroupAdmissionTicketClaims, GroupRole};

    const NOW: u64 = 1_800_000_000_000;
    const SALT: [u8; 32] = [0x77; 32];

    fn tc() -> TicketCache {
        TicketCache::new()
    }

    fn request(admin: &RootIdentity, device: &DeviceIdentity) -> (PeerId, CacheSyncRequest) {
        let peer = peer_id_from_ed25519(&device.public_key()).unwrap();
        let route = route_id_from_issuer_and_salt(&admin.public_key(), &SALT);
        let ticket = issue_ticket(admin, GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route.to_vec(),
            member_user_id: vec![3; 32],
            member_device_id: vec![4; 32],
            member_peer_id: peer.to_bytes(),
            member_device_public_key: device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: NOW - 1000,
            expires_at_ms: NOW + 100000,
            epoch_min: 0,
            epoch_max: 10,
            permissions: vec!["sync".into()],
            issuer_user_id: vec![],
            issuer_public_key: vec![],
            route_salt: SALT.to_vec(),
        });
        (peer, CacheSyncRequest {
            route_id: route.to_vec(),
            after_local_sequence: 0,
            max_messages: 100,
            max_bytes: 1_048_576,
            admission_ticket: Some(ticket),
            high_watermark: 0,
            sync_id: vec![9; 16],
            wanted_message_ids: vec![],
            window_start_ms: 0,
            window_end_ms: 0,
        })
    }

    #[test]
    fn valid_sync_request_establishes_current_high_watermark() {
        let admin = RootIdentity::from_secret([1; 32]);
        let device = DeviceIdentity::from_secret([5; 32]);
        let (peer, request) = request(&admin, &device);
        let validated = validate_sync_request(&request, peer, 42, NOW, &tc()).unwrap();
        assert_eq!(validated.high_watermark, 42);
        assert_eq!(validated.after_local_sequence, 0);
    }

    #[test]
    fn sync_rejects_high_watermark_above_store_watermark() {
        let admin = RootIdentity::from_secret([1; 32]);
        let device = DeviceIdentity::from_secret([5; 32]);
        let (peer, mut request) = request(&admin, &device);
        request.high_watermark = 43;
        assert_eq!(validate_sync_request(&request, peer, 42, NOW, &tc()), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn sync_rejects_cursor_above_high_watermark() {
        let admin = RootIdentity::from_secret([1; 32]);
        let device = DeviceIdentity::from_secret([5; 32]);
        let (peer, mut request) = request(&admin, &device);
        request.high_watermark = 42;
        request.after_local_sequence = 43;
        assert_eq!(validate_sync_request(&request, peer, 42, NOW, &tc()), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn sync_rejects_wrong_peer_ticket_and_limits() {
        let admin = RootIdentity::from_secret([1; 32]);
        let device = DeviceIdentity::from_secret([5; 32]);
        let (peer, mut request) = request(&admin, &device);
        request.max_messages = 101;
        assert_eq!(validate_sync_request(&request, peer, 42, NOW, &tc()), Err(OcnError::SyncLimitExceeded));
        request.max_messages = 100;
        request.wanted_message_ids = vec![vec![1; 32]; 257];
        assert_eq!(validate_sync_request(&request, peer, 42, NOW, &tc()), Err(OcnError::SyncLimitExceeded));
    }


    #[test]
    fn sync_rejects_ticket_without_sync_permission() {
        let admin = RootIdentity::from_secret([1; 32]);
        let device = DeviceIdentity::from_secret([5; 32]);
        let peer = peer_id_from_ed25519(&device.public_key()).unwrap();
        let route = route_id_from_issuer_and_salt(&admin.public_key(), &SALT);
        let ticket = issue_ticket(&admin, GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route.to_vec(),
            member_user_id: vec![3; 32],
            member_device_id: vec![4; 32],
            member_peer_id: peer.to_bytes(),
            member_device_public_key: device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: NOW - 1000,
            expires_at_ms: NOW + 100000,
            epoch_min: 0,
            epoch_max: 10,
            permissions: vec!["submit".into()],
            issuer_user_id: vec![],
            issuer_public_key: vec![],
            route_salt: SALT.to_vec(),
        });
        let request = CacheSyncRequest {
            route_id: route.to_vec(),
            max_messages: 100,
            max_bytes: 1_048_576,
            admission_ticket: Some(ticket),
            sync_id: vec![9; 16],
            ..Default::default()
        };
        assert_eq!(validate_sync_request(&request, peer, 42, NOW, &tc()), Err(OcnError::UnauthorizedRoute));
    }

    fn range_request() -> RelayRangeSyncRequest {
        RelayRangeSyncRequest {
            route_id: SALT.to_vec(),
            window_start_ms: 0,
            window_end_ms: NOW + 10_000,
            known_message_ids: vec![vec![1; 32]],
            after_local_sequence: 0,
            high_watermark: 0,
            max_messages: 100,
            max_bytes: MAX_SYNC_BYTES,
            sync_id: vec![9; 16],
            want_summary: false,
        }
    }

    #[test]
    fn range_sync_request_shape_is_shared_by_requester_and_responder() {
        assert_eq!(validate_range_sync_request_shape(&range_request()), Ok(()));
        let mut bad_route = range_request();
        bad_route.route_id = vec![7; 31];
        assert_eq!(validate_range_sync_request_shape(&bad_route), Err(OcnError::InvalidFormat));
        let mut too_many_ids = range_request();
        too_many_ids.known_message_ids = vec![vec![1; 32]; 257];
        assert_eq!(validate_range_sync_request_shape(&too_many_ids), Err(OcnError::SyncLimitExceeded));
        // Shape validation never depends on a Relay's local sequence space.
        let mut high = range_request();
        high.high_watermark = u64::MAX;
        high.after_local_sequence = u64::MAX;
        assert_eq!(validate_range_sync_request_shape(&high), Ok(()));
    }

    #[test]
    fn range_sync_request_resolves_snapshot_and_validates_ids() {
        let validated = validate_range_sync_request(&range_request(), 42).unwrap();
        assert_eq!(validated.high_watermark, 42);
        assert_eq!(validated.route_id, SALT);
        assert_eq!(validated.known_message_ids, vec![[1; 32]]);
        assert_eq!(validated.max_messages, 100);
        // max_messages = 0 is clamped like the client Sync path.
        let mut zero = range_request();
        zero.max_messages = 0;
        assert_eq!(validate_range_sync_request(&zero, 42).unwrap().max_messages, 1);
    }

    #[test]
    fn range_sync_request_rejects_oversized_limits_with_4006() {
        let mut too_many_ids = range_request();
        too_many_ids.known_message_ids = vec![vec![1; 32]; 257];
        assert_eq!(validate_range_sync_request(&too_many_ids, 42), Err(OcnError::SyncLimitExceeded));

        let mut short_id = range_request();
        short_id.known_message_ids = vec![vec![1; 31]];
        assert_eq!(validate_range_sync_request(&short_id, 42), Err(OcnError::SyncLimitExceeded));

        let mut over_messages = range_request();
        over_messages.max_messages = 101;
        assert_eq!(validate_range_sync_request(&over_messages, 42), Err(OcnError::SyncLimitExceeded));

        let mut over_bytes = range_request();
        over_bytes.max_bytes = MAX_SYNC_BYTES + 1;
        assert_eq!(validate_range_sync_request(&over_bytes, 42), Err(OcnError::SyncLimitExceeded));
    }

    #[test]
    fn range_sync_request_rejects_bad_route_id_with_1002() {
        let mut request = range_request();
        request.route_id = vec![7; 31];
        assert_eq!(validate_range_sync_request(&request, 42), Err(OcnError::InvalidFormat));
    }

    #[test]
    fn range_sync_request_rejects_invalid_cursor_with_4004() {
        let mut ahead = range_request();
        ahead.high_watermark = 43;
        assert_eq!(validate_range_sync_request(&ahead, 42), Err(OcnError::InvalidCursor));

        let mut reversed_window = range_request();
        reversed_window.window_start_ms = 10;
        reversed_window.window_end_ms = 9;
        assert_eq!(validate_range_sync_request(&reversed_window, 42), Err(OcnError::InvalidCursor));

        let mut snapshot_with_cursor = range_request();
        snapshot_with_cursor.after_local_sequence = 1;
        assert_eq!(validate_range_sync_request(&snapshot_with_cursor, 42), Err(OcnError::InvalidCursor));
    }

    #[test]
    fn range_sync_store_errors_map_to_4004_4006_and_3001() {
        assert_eq!(map_store_error(StoreError::InvalidCursor), OcnError::InvalidCursor);
        assert_eq!(map_store_error(StoreError::SyncLimitExceeded), OcnError::SyncLimitExceeded);
        assert_eq!(map_store_error(StoreError::WriterClosed), OcnError::RelayUnavailable);
    }

    #[test]
    fn range_sync_authorization_requires_relay_role_and_capability() {
        assert_eq!(authorize_range_sync_peer(Some(NodeRole::Relay as i32), true), Ok(()));
        assert_eq!(authorize_range_sync_peer(None, true), Err(OcnError::UnauthorizedRoute));
        assert_eq!(authorize_range_sync_peer(Some(NodeRole::Client as i32), true), Err(OcnError::UnauthorizedRoute));
        assert_eq!(authorize_range_sync_peer(Some(NodeRole::Relay as i32), false), Err(OcnError::UnauthorizedRoute));
    }
}
