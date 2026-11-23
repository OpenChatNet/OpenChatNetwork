use ocn_proto::v1::{GroupAdmissionTicket, GroupAdmissionTicketClaims};
use ocn_proto::wire_sign::{verify_wire_bytes, DOMAIN_TICKET};
use prost::Message;

use crate::error::OcnError;
use crate::identity::{user_id_from_public_key, RootIdentity};
use crate::route::route_id_from_issuer_and_salt;

pub const TICKET_CLOCK_SKEW_MS: u64 = 60_000;

pub const PERM_SUBMIT: &str = "submit";
pub const PERM_SYNC: &str = "sync";
pub const PERM_SUBSCRIBE: &str = "subscribe";
pub const PERM_INVITE_SUBMIT: &str = "invite_submit";

pub fn issue_ticket(
    issuer: &RootIdentity,
    mut claims: GroupAdmissionTicketClaims,
) -> GroupAdmissionTicket {
    claims.issuer_user_id = issuer.user_id().to_vec();
    claims.issuer_public_key = issuer.public_key().to_vec();
    if claims.route_id.is_empty() && claims.route_salt.len() == 32 {
        let salt: [u8; 32] = claims.route_salt.as_slice().try_into().unwrap();
        claims.route_id = route_id_from_issuer_and_salt(&issuer.public_key(), &salt).to_vec();
    }
    let claims_bytes = claims.encode_to_vec();
    let signature = issuer.sign(DOMAIN_TICKET, &claims_bytes).to_vec();
    GroupAdmissionTicket {
        claims_bytes,
        signature,
    }
}

/// Cryptographic verification of a ticket independent of wall clock or epoch:
/// checks issuer key/user_id consistency, Ed25519 signature, and the stateless
/// `route_id == SHA256("OCN-ROUTE-V2" || issuer_public_key || route_salt)` anchor.
pub fn verify_ticket_cryptographic(
    ticket: &GroupAdmissionTicket,
) -> Result<GroupAdmissionTicketClaims, OcnError> {
    let claims = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())
        .map_err(|_| OcnError::InvalidFormat)?;

    let issuer_public_key: [u8; 32] = claims
        .issuer_public_key
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidTicket)?;
    if claims.issuer_user_id != user_id_from_public_key(&issuer_public_key) {
        return Err(OcnError::InvalidTicket);
    }

    verify_wire_bytes(
        &issuer_public_key,
        DOMAIN_TICKET,
        &ticket.claims_bytes,
        &ticket.signature,
    )
    .map_err(|_| OcnError::InvalidTicket)?;

    let route_salt: [u8; 32] = claims
        .route_salt
        .as_slice()
        .try_into()
        .map_err(|_| OcnError::InvalidTicket)?;
    let expected_route = route_id_from_issuer_and_salt(&issuer_public_key, &route_salt);
    if expected_route.as_slice() != claims.route_id.as_slice() {
        return Err(OcnError::InvalidTicket);
    }

    Ok(claims)
}

pub fn verify_ticket(
    ticket: &GroupAdmissionTicket,
    now_ms: u64,
    route_id: &[u8],
    epoch: u64,
) -> Result<GroupAdmissionTicketClaims, OcnError> {
    let claims = verify_ticket_cryptographic(ticket)?;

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

    Ok(claims)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_proto::v1::GroupRole;

    const NOW: u64 = 1_800_000_000_000;
    const HOUR: u64 = 3_600_000;
    const SALT: [u8; 32] = [0x77; 32];

    fn route_for(issuer: &RootIdentity) -> [u8; 32] {
        route_id_from_issuer_and_salt(&issuer.public_key(), &SALT)
    }

    fn claims(
        route_id: &[u8],
        route_salt: &[u8],
        valid_from_ms: u64,
        expires_at_ms: u64,
        epoch_min: u64,
        epoch_max: u64,
    ) -> GroupAdmissionTicketClaims {
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route_id.to_vec(),
            member_user_id: vec![3; 32],
            member_device_id: vec![4; 32],
            member_peer_id: b"peer-alice".to_vec(),
            member_device_public_key: vec![5; 32],
            role: GroupRole::Member as i32,
            valid_from_ms,
            expires_at_ms,
            epoch_min,
            epoch_max,
            permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
            issuer_user_id: vec![],
            issuer_public_key: vec![],
            route_salt: route_salt.to_vec(),
        }
    }

    fn valid_ticket(issuer: &RootIdentity) -> GroupAdmissionTicket {
        let route = route_for(issuer);
        issue_ticket(issuer, claims(&route, &SALT, NOW - HOUR, NOW + HOUR, 1, 10))
    }

    #[test]
    fn issued_ticket_verifies_within_window_and_epoch() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route = route_for(&issuer);
        let verified = verify_ticket(&valid_ticket(&issuer), NOW, &route, 5).unwrap();
        assert_eq!(verified.route_id, route.to_vec());
        assert_eq!(verified.issuer_public_key, issuer.public_key().to_vec());
    }

    #[test]
    fn tampered_claims_are_rejected_as_invalid_ticket() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route = route_for(&issuer);
        let mut ticket = valid_ticket(&issuer);
        let mut tampered = GroupAdmissionTicketClaims::default();
        prost::Message::merge(&mut tampered, ticket.claims_bytes.as_slice()).unwrap();
        tampered.epoch_max = 999;
        ticket.claims_bytes = prost::Message::encode_to_vec(&tampered);
        assert_eq!(
            verify_ticket(&ticket, NOW, &route, 5),
            Err(OcnError::InvalidTicket)
        );
    }

    #[test]
    fn expired_ticket_is_rejected() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route = route_for(&issuer);
        let ticket = issue_ticket(
            &issuer,
            claims(&route, &SALT, NOW - 2 * HOUR, NOW - HOUR, 1, 10),
        );
        assert_eq!(
            verify_ticket(&ticket, NOW, &route, 5),
            Err(OcnError::TicketExpired)
        );
    }

    #[test]
    fn ticket_within_clock_skew_after_expiry_is_accepted() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route = route_for(&issuer);
        let ticket = issue_ticket(
            &issuer,
            claims(&route, &SALT, NOW - 2 * HOUR, NOW - 1_000, 1, 10),
        );
        assert!(verify_ticket(&ticket, NOW, &route, 5).is_ok());
    }

    #[test]
    fn not_yet_valid_ticket_is_rejected_as_invalid_ticket() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route = route_for(&issuer);
        let ticket = issue_ticket(
            &issuer,
            claims(&route, &SALT, NOW + HOUR, NOW + 2 * HOUR, 1, 10),
        );
        assert_eq!(
            verify_ticket(&ticket, NOW, &route, 5),
            Err(OcnError::InvalidTicket)
        );
    }

    #[test]
    fn ticket_for_other_route_is_route_mismatch() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        assert_eq!(
            verify_ticket(&valid_ticket(&issuer), NOW, &[0x88; 32], 5),
            Err(OcnError::RouteMismatch)
        );
    }

    #[test]
    fn epoch_outside_range_is_invalid_epoch() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route = route_for(&issuer);
        assert_eq!(
            verify_ticket(&valid_ticket(&issuer), NOW, &route, 11),
            Err(OcnError::InvalidEpoch)
        );
    }

    #[test]
    fn ticket_with_swapped_issuer_key_is_rejected() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let impostor = RootIdentity::from_secret([2u8; 32]);
        let route = route_for(&issuer);
        let mut ticket = valid_ticket(&issuer);
        let mut forged = GroupAdmissionTicketClaims::default();
        prost::Message::merge(&mut forged, ticket.claims_bytes.as_slice()).unwrap();
        forged.issuer_public_key = impostor.public_key().to_vec();
        forged.issuer_user_id = impostor.user_id().to_vec();
        ticket.claims_bytes = prost::Message::encode_to_vec(&forged);
        assert_eq!(
            verify_ticket(&ticket, NOW, &route, 5),
            Err(OcnError::InvalidTicket)
        );
    }

    #[test]
    fn self_signed_impostor_ticket_for_victim_route_is_rejected() {
        let victim = RootIdentity::from_secret([1u8; 32]);
        let attacker = RootIdentity::from_secret([2u8; 32]);
        let victim_route = route_for(&victim);
        // Attacker signs a valid Ed25519 ticket claiming victim's route_id and route_salt.
        let forged = issue_ticket(
            &attacker,
            claims(&victim_route, &SALT, NOW - HOUR, NOW + HOUR, 1, 10),
        );
        assert_eq!(
            verify_ticket(&forged, NOW, &victim_route, 5),
            Err(OcnError::InvalidTicket)
        );
    }

    #[test]
    fn missing_route_salt_is_rejected() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route = route_for(&issuer);
        let ticket = issue_ticket(&issuer, claims(&route, &[], NOW - HOUR, NOW + HOUR, 1, 10));
        assert_eq!(
            verify_ticket(&ticket, NOW, &route, 5),
            Err(OcnError::InvalidTicket)
        );
    }

    #[test]
    fn max_timestamp_does_not_overflow() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route = route_for(&issuer);
        let ticket = issue_ticket(
            &issuer,
            claims(&route, &SALT, 0, u64::MAX, 1, 10),
        );
        assert!(verify_ticket(&ticket, NOW, &route, 5).is_ok());
    }
}
