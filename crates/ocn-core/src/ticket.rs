use ocn_proto::v1::{GroupAdmissionTicket, GroupAdmissionTicketClaims};
use ocn_proto::wire_sign::{verify_and_decode, DOMAIN_TICKET};
use prost::Message;

use crate::error::OcnError;
use crate::identity::{user_id_from_public_key, RootIdentity};

pub const TICKET_CLOCK_SKEW_MS: u64 = 60_000;

pub fn issue_ticket(issuer: &RootIdentity, mut claims: GroupAdmissionTicketClaims) -> GroupAdmissionTicket {
    claims.issuer_user_id = issuer.user_id().to_vec();
    claims.issuer_public_key = issuer.public_key().to_vec();
    let claims_bytes = claims.encode_to_vec();
    let signature = issuer.sign(DOMAIN_TICKET, &claims_bytes).to_vec();
    GroupAdmissionTicket {
        claims_bytes,
        signature,
    }
}

pub fn verify_ticket(
    ticket: &GroupAdmissionTicket,
    now_ms: u64,
    route_id: &[u8],
    epoch: u64,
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

    let verified: GroupAdmissionTicketClaims = verify_and_decode(
        &issuer_public_key,
        DOMAIN_TICKET,
        &ticket.claims_bytes,
        &ticket.signature,
    )
    .map_err(|_| OcnError::InvalidTicket)?;

    if verified.route_id != route_id {
        return Err(OcnError::RouteMismatch);
    }
    if now_ms + TICKET_CLOCK_SKEW_MS < verified.valid_from_ms {
        return Err(OcnError::InvalidTicket);
    }
    if now_ms > verified.expires_at_ms + TICKET_CLOCK_SKEW_MS {
        return Err(OcnError::TicketExpired);
    }
    if epoch < verified.epoch_min || epoch > verified.epoch_max {
        return Err(OcnError::InvalidEpoch);
    }

    Ok(verified)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_proto::v1::GroupRole;

    const NOW: u64 = 1_800_000_000_000;
    const HOUR: u64 = 3_600_000;
    const ROUTE: [u8; 32] = [0x77; 32];

    fn claims(route_id: &[u8], valid_from_ms: u64, expires_at_ms: u64, epoch_min: u64, epoch_max: u64) -> GroupAdmissionTicketClaims {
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
            permissions: vec!["submit".into(), "sync".into()],
            issuer_user_id: vec![],
            issuer_public_key: vec![],
        }
    }

    fn valid_ticket(issuer: &RootIdentity) -> GroupAdmissionTicket {
        issue_ticket(issuer, claims(&ROUTE, NOW - HOUR, NOW + HOUR, 1, 10))
    }

    #[test]
    fn issued_ticket_verifies_within_window_and_epoch() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let verified = verify_ticket(&valid_ticket(&issuer), NOW, &ROUTE, 5).unwrap();
        assert_eq!(verified.route_id, ROUTE.to_vec());
        assert_eq!(verified.issuer_public_key, issuer.public_key().to_vec());
    }

    #[test]
    fn tampered_claims_are_rejected_as_invalid_ticket() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let mut ticket = valid_ticket(&issuer);
        let mut tampered = GroupAdmissionTicketClaims::default();
        prost::Message::merge(&mut tampered, ticket.claims_bytes.as_slice()).unwrap();
        tampered.epoch_max = 999;
        ticket.claims_bytes = prost::Message::encode_to_vec(&tampered);
        assert_eq!(
            verify_ticket(&ticket, NOW, &ROUTE, 5),
            Err(OcnError::InvalidTicket)
        );
    }

    #[test]
    fn expired_ticket_is_rejected() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let ticket = issue_ticket(&issuer, claims(&ROUTE, NOW - 2 * HOUR, NOW - HOUR, 1, 10));
        assert_eq!(
            verify_ticket(&ticket, NOW, &ROUTE, 5),
            Err(OcnError::TicketExpired)
        );
    }

    #[test]
    fn ticket_within_clock_skew_after_expiry_is_accepted() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let ticket = issue_ticket(&issuer, claims(&ROUTE, NOW - 2 * HOUR, NOW - 1_000, 1, 10));
        assert!(verify_ticket(&ticket, NOW, &ROUTE, 5).is_ok());
    }

    #[test]
    fn not_yet_valid_ticket_is_rejected_as_invalid_ticket() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let ticket = issue_ticket(&issuer, claims(&ROUTE, NOW + HOUR, NOW + 2 * HOUR, 1, 10));
        assert_eq!(
            verify_ticket(&ticket, NOW, &ROUTE, 5),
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
        assert_eq!(
            verify_ticket(&valid_ticket(&issuer), NOW, &ROUTE, 11),
            Err(OcnError::InvalidEpoch)
        );
    }

    #[test]
    fn ticket_with_swapped_issuer_key_is_rejected() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let impostor = RootIdentity::from_secret([2u8; 32]);
        let mut ticket = valid_ticket(&issuer);
        let mut forged = GroupAdmissionTicketClaims::default();
        prost::Message::merge(&mut forged, ticket.claims_bytes.as_slice()).unwrap();
        forged.issuer_public_key = impostor.public_key().to_vec();
        forged.issuer_user_id = impostor.user_id().to_vec();
        ticket.claims_bytes = prost::Message::encode_to_vec(&forged);
        assert_eq!(
            verify_ticket(&ticket, NOW, &ROUTE, 5),
            Err(OcnError::InvalidTicket)
        );
    }
}
