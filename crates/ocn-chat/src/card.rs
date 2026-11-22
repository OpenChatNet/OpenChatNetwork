//! QR cards (spec M5.1 §6): signed identity cards and group invite cards.
//! Verify-before-trust — a card is only usable after its Root signature and
//! device certificate chain check out.

use ocn_core::identity::verify_device_certificate;
use ocn_proto::v1::{DeviceCertificate, GroupAdmissionTicket};
use ocn_proto::wire_sign::verify_wire_bytes;
use prost::Message as _;

use crate::identity::ChatIdentity;

pub const DOMAIN_IDENTITY_CARD: &[u8] = b"OCN-IDENTITY-CARD-V1";

#[derive(Clone, PartialEq, prost::Message)]
pub struct IdentityCard {
    #[prost(bytes, tag = "1")]
    pub user_id: Vec<u8>,
    #[prost(bytes, tag = "2")]
    pub root_public_key: Vec<u8>,
    #[prost(message, optional, tag = "3")]
    pub device_cert: Option<DeviceCertificate>,
    /// KeyPackage TLS bytes from prepare_key_package (used to invite this
    /// identity into groups).
    #[prost(bytes, tag = "4")]
    pub initial_key_package: Vec<u8>,
    #[prost(string, repeated, tag = "5")]
    pub preferred_relays: Vec<String>,
    /// Invite route id derived from the holder's root secret (spec M5.2
    /// §2.1) — the route a scanner submits the Welcome envelope to.
    /// Derived public material, not a ticket.
    #[prost(bytes, tag = "7")]
    pub invite_route_id: Vec<u8>,
    /// Root signature over DOMAIN_IDENTITY_CARD + canonical(fields 1..5 + invite_route_id tag 7).
    #[prost(bytes, tag = "6")]
    pub signature: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct GroupInviteCard {
    /// export_group_info_bytes output for the target group.
    #[prost(bytes, tag = "1")]
    pub group_info: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    pub ticket: Option<GroupAdmissionTicket>,
}

impl GroupInviteCard {
    pub fn encode(&self) -> Vec<u8> {
        self.encode_to_vec()
    }
}

impl IdentityCard {
    pub fn encode(&self) -> Vec<u8> {
        self.encode_to_vec()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CardError {
    #[error("card malformed")]
    Malformed,
    #[error("card signature invalid")]
    BadSignature,
    #[error("device certificate invalid")]
    BadCertificate,
}

/// Everything the caller needs from a card that survived verification.
#[derive(Debug, Clone)]
pub struct VerifiedIdentityCard {
    pub user_id: [u8; 32],
    pub device_public_key: [u8; 32],
    pub invite_route_id: [u8; 32],
    /// TLS bytes to hand to invite() later.
    pub key_package: Vec<u8>,
    pub preferred_relays: Vec<String>,
}

/// Canonical byte sequence covered by the card signature: fields in tag
/// order, relays length-prefixed. Verify rebuilds this from the decoded
/// fields so every field is signed.
fn canonical(card: &IdentityCard) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&card.user_id);
    buf.extend_from_slice(&card.root_public_key);
    let cert = card.device_cert.as_ref();
    if let Some(cert) = cert {
        buf.extend_from_slice(&cert.claims_bytes);
        buf.extend_from_slice(&cert.signature);
    }
    buf.extend_from_slice(&card.initial_key_package);
    for relay in &card.preferred_relays {
        buf.extend_from_slice(&(relay.len() as u64).to_be_bytes());
        buf.extend_from_slice(relay.as_bytes());
    }
    buf.extend_from_slice(&card.invite_route_id);
    buf
}

pub fn build_identity_card(
    identity: &ChatIdentity,
    key_package_tls: &[u8],
    relays: &[String],
) -> IdentityCard {
    let mut card = IdentityCard {
        user_id: identity.root.user_id().to_vec(),
        root_public_key: identity.root.public_key().to_vec(),
        device_cert: Some(identity.cert.clone()),
        initial_key_package: key_package_tls.to_vec(),
        preferred_relays: relays.to_vec(),
        invite_route_id: identity.invite_route_id.to_vec(),
        signature: Vec::new(),
    };
    card.signature = identity
        .root
        .sign(DOMAIN_IDENTITY_CARD, &canonical(&card))
        .to_vec();
    card
}

pub fn verify_identity_card(bytes: &[u8], now_ms: u64) -> Result<VerifiedIdentityCard, CardError> {
    let card = IdentityCard::decode(bytes).map_err(|_| CardError::Malformed)?;
    let user_id: [u8; 32] = card.user_id.as_slice().try_into().map_err(|_| CardError::Malformed)?;
    let root_pk: [u8; 32] = card
        .root_public_key
        .as_slice()
        .try_into()
        .map_err(|_| CardError::Malformed)?;
    let cert = card.device_cert.as_ref().ok_or(CardError::Malformed)?;

    // 1. Root signature over the canonical field bytes (verify-before-trust:
    //    every field the card carries is covered).
    verify_wire_bytes(&root_pk, DOMAIN_IDENTITY_CARD, &canonical(&card), &card.signature)
        .map_err(|_| CardError::BadSignature)?;

    // 2. Device certificate chain back to the same root, time-valid at now_ms.
    let claims =
        verify_device_certificate(cert, &user_id, now_ms).map_err(|_| CardError::BadCertificate)?;
    if claims.root_public_key != card.root_public_key {
        return Err(CardError::BadCertificate);
    }
    let device_pk: [u8; 32] = claims
        .device_public_key
        .as_slice()
        .try_into()
        .map_err(|_| CardError::BadCertificate)?;
    let invite_route_id: [u8; 32] = card
        .invite_route_id
        .as_slice()
        .try_into()
        .map_err(|_| CardError::Malformed)?;

    Ok(VerifiedIdentityCard {
        user_id,
        device_public_key: device_pk,
        invite_route_id,
        key_package: card.initial_key_package,
        preferred_relays: card.preferred_relays,
    })
}

pub fn build_group_invite_card(group_info: &[u8], ticket: &GroupAdmissionTicket) -> GroupInviteCard {
    GroupInviteCard {
        group_info: group_info.to_vec(),
        ticket: Some(ticket.clone()),
    }
}

pub fn open_group_invite_card(bytes: &[u8]) -> Result<(Vec<u8>, GroupAdmissionTicket), CardError> {
    let card = GroupInviteCard::decode(bytes).map_err(|_| CardError::Malformed)?;
    let ticket = card.ticket.ok_or(CardError::Malformed)?;
    Ok((card.group_info, ticket))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_core::identity::RootIdentity;
    use ocn_core::ticket::issue_ticket;
    use ocn_proto::v1::{GroupAdmissionTicketClaims, GroupRole};

    const NOW: u64 = 1_800_000_000_000;

    fn test_card() -> IdentityCard {
        let id = crate::identity::identity_from_secret([5u8; 32]);
        // KP TLS bytes: the verify chain never parses KP contents, so any
        // opaque byte vector works for the codec tests. Task 8 exercises
        // the real KeyPackage path.
        build_identity_card(&id, &[7u8; 64], &["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
    }

    fn test_ticket() -> GroupAdmissionTicket {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        issue_ticket(
            &issuer,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: vec![2u8; 32],
                member_user_id: vec![3u8; 32],
                member_device_id: vec![4u8; 32],
                member_peer_id: vec![5u8; 32],
                member_device_public_key: vec![6u8; 32],
                role: GroupRole::Member as i32,
                valid_from_ms: NOW - 1_000,
                expires_at_ms: NOW + 1_000_000,
                epoch_min: 0,
                epoch_max: 100,
                permissions: vec!["submit".into()],
                ..Default::default()
            },
        )
    }

    #[test]
    fn identity_card_roundtrip_and_verify_chain() {
        let card = test_card();
        let v = verify_identity_card(&card.encode(), NOW).expect("verify");
        let id = crate::identity::identity_from_secret([5u8; 32]);
        assert_eq!(v.user_id, id.root.user_id());
        assert_eq!(v.device_public_key, id.device.public_key());
        assert_eq!(v.key_package, vec![7u8; 64]);
        assert_eq!(v.preferred_relays, vec!["/ip4/127.0.0.1/udp/9000/quic-v1".to_string()]);
    }

    #[test]
    fn card_tamper_any_field_breaks_signature() {
        // user_id swap
        let mut card = test_card();
        card.user_id = vec![0u8; 32];
        assert!(verify_identity_card(&card.encode(), NOW).is_err());
        // relay decoy swap
        let mut card = test_card();
        card.preferred_relays = vec!["/ip4/6.6.6.6/udp/1/quic-v1".into()];
        assert!(verify_identity_card(&card.encode(), NOW).is_err());
        // KP swap
        let mut card = test_card();
        card.initial_key_package = vec![9u8; 64];
        assert!(verify_identity_card(&card.encode(), NOW).is_err());
    }

    #[test]
    fn card_roundtrips_invite_route_id() {
        let id = crate::identity::identity_from_secret([5u8; 32]);
        let card = build_identity_card(&id, &[7u8; 64], &["/ip4/127.0.0.1/udp/9000/quic-v1".into()]);
        let v = verify_identity_card(&card.encode(), NOW).expect("verify");
        assert_eq!(v.invite_route_id, id.invite_route_id);
    }

    #[test]
    fn card_without_invite_route_id_is_malformed() {
        // The real legacy shape: a card SIGNED without the field (old-code
        // output) — its signature is valid, so the failure must come from
        // the 32-byte conversion, as Malformed. Tampering a signed card
        // would fail earlier as BadSignature (covered by the swap test).
        let id = crate::identity::identity_from_secret([5u8; 32]);
        let mut card = test_card();
        card.invite_route_id = Vec::new();
        card.signature = id.root.sign(DOMAIN_IDENTITY_CARD, &canonical(&card)).to_vec();
        assert!(matches!(
            verify_identity_card(&card.encode(), NOW),
            Err(CardError::Malformed)
        ));
        let mut card = test_card();
        card.invite_route_id = vec![1u8; 31];
        card.signature = id.root.sign(DOMAIN_IDENTITY_CARD, &canonical(&card)).to_vec();
        assert!(matches!(
            verify_identity_card(&card.encode(), NOW),
            Err(CardError::Malformed)
        ));
    }

    #[test]
    fn invite_route_swap_breaks_signature() {
        let mut card = test_card();
        card.invite_route_id = vec![8u8; 32];
        assert!(verify_identity_card(&card.encode(), NOW).is_err());
    }

    #[test]
    fn garbage_card_bytes_reject() {
        for bad in [&b"\xff"[..], &b""[..], &[0xffu8; 32][..]] {
            assert!(matches!(verify_identity_card(bad, NOW), Err(CardError::Malformed)));
            assert!(matches!(open_group_invite_card(bad), Err(CardError::Malformed)));
        }
    }

    #[test]
    fn group_invite_card_roundtrip() {
        let ticket = test_ticket();
        let card = build_group_invite_card(&[9u8; 32], &ticket);
        let (info, t) = open_group_invite_card(&card.encode()).expect("open");
        assert_eq!(info, vec![9u8; 32]);
        assert_eq!(t, ticket);
    }
}
