//! QR cards (spec M5.1 §6): signed identity cards and group invite cards.
//! Verify-before-trust — a card is only usable after its Root signature and
//! device certificate chain check out.

use ocn_core::identity::verify_device_certificate;
use ocn_core::ticket::{issue_ticket, verify_ticket, PERM_INVITE_SUBMIT};
use ocn_proto::v1::{DeviceCertificate, GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole};
use ocn_proto::wire_sign::verify_wire_bytes;
use prost::Message as _;

use crate::identity::ChatIdentity;
use crate::profile::clean_nickname;

pub const DOMAIN_IDENTITY_CARD: &[u8] = b"OCN-IDENTITY-CARD-V1";
/// Separate domain for the card's nickname hint (V1.1-B spec §10). The
/// hint is signed on its own so the card signature's input is unchanged.
pub const DOMAIN_CARD_NICKNAME: &[u8] = b"OCN-CARD-NICKNAME-V1";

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
    /// Invite route id derived from the holder's root identity & invite salt.
    #[prost(bytes, tag = "7")]
    pub invite_route_id: Vec<u8>,
    /// Holder-signed wildcard `invite_submit` ticket authorizing scanners to
    /// submit `MlsWelcome` envelopes onto `invite_route_id` (and forbidding
    /// `sync` / `subscribe` / non-Welcome messages).
    #[prost(message, optional, tag = "8")]
    pub invite_ticket: Option<GroupAdmissionTicket>,
    /// Display hint for the inviter before a session exists (V1.1-B
    /// spec §10). Cleaned nickname; empty = none. Outside `canonical()`.
    #[prost(string, tag = "9")]
    pub nickname: String,
    /// Root signature over DOMAIN_CARD_NICKNAME ‖ len(user_id) ‖ user_id ‖ len(nickname) ‖ nickname.
    #[prost(bytes, tag = "10")]
    pub nickname_signature: Vec<u8>,
    /// Root signature over DOMAIN_IDENTITY_CARD + canonical(fields 1..5, 7, 8).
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

/// How long a card's invite ticket stays valid (spec 2026-11-29 §3).
pub const SHORT_CARD_MS: u64 = 7 * 86_400_000;
pub const LONG_CARD_MS: u64 = 365 * 86_400_000;

/// The two card tiers. They differ in nothing but the ticket's expiry:
/// the card bytes carry no tier field, so a scanner never needs to know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CardValidity {
    Short,
    Long,
}

impl CardValidity {
    pub const fn ms(self) -> u64 {
        match self {
            CardValidity::Short => SHORT_CARD_MS,
            CardValidity::Long => LONG_CARD_MS,
        }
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
    /// The card's invite ticket ran out (spec 2026-11-29 §3): the holder
    /// must show a new card. Every other ticket fault stays BadCertificate.
    #[error("card invite ticket expired")]
    TicketExpired,
}

/// Everything the caller needs from a card that survived verification.
#[derive(Debug, Clone)]
pub struct VerifiedIdentityCard {
    pub user_id: [u8; 32],
    pub device_public_key: [u8; 32],
    pub invite_route_id: [u8; 32],
    /// Holder-signed `invite_submit` ticket for submitting Welcome to `invite_route_id`.
    pub invite_ticket: GroupAdmissionTicket,
    /// TLS bytes to hand to invite() later.
    pub key_package: Vec<u8>,
    pub preferred_relays: Vec<String>,
    /// The card's nickname hint, only when its signature verified under
    /// the card's root key and it cleaned to something (V1.1-B spec §10.3).
    pub nickname: Option<String>,
}

fn push_len_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) {
    buf.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
    buf.extend_from_slice(bytes);
}

/// Canonical byte sequence covered by the card signature: every variable-length
/// field and repeated count is explicitly length-prefixed so no field boundary
/// can be shifted without breaking the signature.
fn canonical(card: &IdentityCard) -> Vec<u8> {
    let mut buf = Vec::new();
    push_len_prefixed(&mut buf, &card.user_id);
    push_len_prefixed(&mut buf, &card.root_public_key);
    if let Some(cert) = card.device_cert.as_ref() {
        buf.push(1);
        push_len_prefixed(&mut buf, &cert.claims_bytes);
        push_len_prefixed(&mut buf, &cert.signature);
    } else {
        buf.push(0);
    }
    push_len_prefixed(&mut buf, &card.initial_key_package);
    buf.extend_from_slice(&(card.preferred_relays.len() as u64).to_be_bytes());
    for relay in &card.preferred_relays {
        push_len_prefixed(&mut buf, relay.as_bytes());
    }
    push_len_prefixed(&mut buf, &card.invite_route_id);
    if let Some(ticket) = card.invite_ticket.as_ref() {
        buf.push(1);
        push_len_prefixed(&mut buf, &ticket.claims_bytes);
        push_len_prefixed(&mut buf, &ticket.signature);
    } else {
        buf.push(0);
    }
    buf
}

/// Bytes covered by the nickname signature: the holder's user id and the
/// nickname, length-prefixed like `canonical`.
fn nickname_preimage(card: &IdentityCard) -> Vec<u8> {
    let mut buf = Vec::new();
    push_len_prefixed(&mut buf, &card.user_id);
    push_len_prefixed(&mut buf, card.nickname.as_bytes());
    buf
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

/// `validity_ms` is the invite ticket's lifetime (spec 2026-11-29 §3):
/// `SHORT_CARD_MS` or `LONG_CARD_MS`. `key_package_tls` empty builds the
/// new card format — whoever scans it applies back with a ContactRequest
/// instead of being invited (§4).
pub fn build_identity_card(
    identity: &ChatIdentity,
    key_package_tls: &[u8],
    relays: &[String],
    nickname: &str,
    validity_ms: u64,
) -> IdentityCard {
    let now = now_ms();
    let invite_ticket = issue_ticket(
        &identity.root,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: identity.invite_route_id.to_vec(),
            member_user_id: Vec::new(),
            member_device_id: Vec::new(),
            member_peer_id: Vec::new(),
            member_device_public_key: Vec::new(),
            role: GroupRole::Member as i32,
            valid_from_ms: now.saturating_sub(60_000),
            expires_at_ms: now.saturating_add(validity_ms),
            epoch_min: 0,
            epoch_max: u64::MAX,
            permissions: vec![PERM_INVITE_SUBMIT.into()],
            issuer_user_id: Vec::new(),
            issuer_public_key: Vec::new(),
            route_salt: identity.invite_route_salt.to_vec(),
        },
    );
    let mut card = IdentityCard {
        user_id: identity.root.user_id().to_vec(),
        root_public_key: identity.root.public_key().to_vec(),
        device_cert: Some(identity.cert.clone()),
        initial_key_package: key_package_tls.to_vec(),
        preferred_relays: relays.to_vec(),
        invite_route_id: identity.invite_route_id.to_vec(),
        invite_ticket: Some(invite_ticket),
        signature: Vec::new(),
        nickname: String::new(),
        nickname_signature: Vec::new(),
    };
    card.signature = identity
        .root
        .sign(DOMAIN_IDENTITY_CARD, &canonical(&card))
        .to_vec();
    // A nickname that cleans to nothing is not carried at all (spec §10.2).
    let nickname = clean_nickname(nickname);
    if !nickname.is_empty() {
        card.nickname = nickname;
        card.nickname_signature = identity
            .root
            .sign(DOMAIN_CARD_NICKNAME, &nickname_preimage(&card))
            .to_vec();
    }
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
    // Cloned, not moved: the nickname check below still borrows the card.
    let invite_ticket = card.invite_ticket.clone().ok_or(CardError::Malformed)?;
    let ticket_claims = verify_ticket(&invite_ticket, now_ms, &invite_route_id, 0).map_err(|err| match err {
        ocn_core::OcnError::TicketExpired => CardError::TicketExpired,
        _ => CardError::BadCertificate,
    })?;
    if ticket_claims.issuer_public_key.as_slice() != root_pk.as_slice()
        || ticket_claims.permissions != vec![PERM_INVITE_SUBMIT.to_string()]
        || !ticket_claims.member_device_public_key.is_empty()
        || !ticket_claims.member_peer_id.is_empty()
    {
        return Err(CardError::BadCertificate);
    }

    // 3. Nickname hint (V1.1-B spec §10.3): optional and signed separately.
    //    One that does not verify under the card's root key is ignored,
    //    never fatal — a card without a hint is a valid card.
    let nickname = (!card.nickname.is_empty())
        .then(|| {
            verify_wire_bytes(&root_pk, DOMAIN_CARD_NICKNAME, &nickname_preimage(&card), &card.nickname_signature)
                .ok()
                .map(|_| clean_nickname(&card.nickname))
                .filter(|nickname| !nickname.is_empty())
        })
        .flatten();

    Ok(VerifiedIdentityCard {
        user_id,
        device_public_key: device_pk,
        invite_route_id,
        invite_ticket,
        key_package: card.initial_key_package,
        preferred_relays: card.preferred_relays,
        nickname,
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
        build_identity_card(&id, &[7u8; 64], &["/ip4/127.0.0.1/udp/9000/quic-v1".into()], "", LONG_CARD_MS)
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
        let card = build_identity_card(&id, &[7u8; 64], &["/ip4/127.0.0.1/udp/9000/quic-v1".into()], "", LONG_CARD_MS);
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

    /// A card with every field fixed: what the canonical-bytes pin reads.
    fn fixed_card() -> IdentityCard {
        IdentityCard {
            user_id: vec![1u8; 32],
            root_public_key: vec![2u8; 32],
            device_cert: None,
            initial_key_package: vec![7u8; 64],
            preferred_relays: vec!["/ip4/127.0.0.1/udp/9000/quic-v1".into()],
            invite_route_id: vec![3u8; 32],
            invite_ticket: None,
            signature: vec![4u8; 64],
            nickname: "Ada".into(),
            nickname_signature: vec![5u8; 64],
        }
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
    }

    // sha256 of `canonical(&fixed_card())`, captured from the code before
    // tags 9 and 10 existed (spec §12.1: the canonical bytes are pinned).
    const CANONICAL_SHA256: &str = "60c91edb52c45f36506263fe6a41a357be1bc85c5a711bfcbab8bcc05e30708a";

    #[test]
    fn canonical_bytes_ignore_the_nickname_fields() {
        let mut card = fixed_card();
        assert_eq!(sha256_hex(&canonical(&card)), CANONICAL_SHA256);
        card.nickname = "Grace".into();
        card.nickname_signature = vec![9u8; 64];
        assert_eq!(sha256_hex(&canonical(&card)), CANONICAL_SHA256, "a legacy verifier reads the same card");
    }

    #[test]
    fn a_signed_nickname_rides_the_card_and_verifies() {
        let id = crate::identity::identity_from_secret([5u8; 32]);
        let relays = ["/ip4/127.0.0.1/udp/9000/quic-v1".to_string()];

        let card = build_identity_card(&id, &[7u8; 64], &relays, "  Ada\u{202E}  ", LONG_CARD_MS);

        assert_eq!(card.nickname, "Ada", "cleaned before signing");
        assert!(!card.nickname_signature.is_empty());
        let v = verify_identity_card(&card.encode(), NOW).expect("verify");
        assert_eq!(v.nickname.as_deref(), Some("Ada"));
        assert_eq!(v.key_package, vec![7u8; 64]);
    }

    #[test]
    fn a_tampered_or_foreign_nickname_signature_is_ignored_not_fatal() {
        let id = crate::identity::identity_from_secret([5u8; 32]);
        let relays = ["/ip4/127.0.0.1/udp/9000/quic-v1".to_string()];
        // Tampered: the nickname no longer matches its signature.
        let mut card = build_identity_card(&id, &[7u8; 64], &relays, "Ada", LONG_CARD_MS);
        card.nickname = "Grace".into();
        let v = verify_identity_card(&card.encode(), NOW).expect("the card itself still verifies");
        assert_eq!(v.nickname, None);
        // Foreign: signed by another root key.
        let mut card = build_identity_card(&id, &[7u8; 64], &relays, "Ada", LONG_CARD_MS);
        card.nickname_signature = RootIdentity::from_secret([9u8; 32])
            .sign(DOMAIN_CARD_NICKNAME, &nickname_preimage(&card))
            .to_vec();
        let v = verify_identity_card(&card.encode(), NOW).expect("the card itself still verifies");
        assert_eq!(v.nickname, None);
        // Tampering the card's own signed fields is still fatal.
        card.user_id = vec![0u8; 32];
        assert!(matches!(verify_identity_card(&card.encode(), NOW), Err(CardError::BadSignature)));
    }

    #[test]
    fn a_card_without_a_usable_nickname_carries_none() {
        let id = crate::identity::identity_from_secret([5u8; 32]);
        let relays = ["/ip4/127.0.0.1/udp/9000/quic-v1".to_string()];
        // What the previous release produced: no tags 9 and 10 at all.
        let legacy = test_card();
        assert!(legacy.nickname.is_empty());
        assert!(legacy.nickname_signature.is_empty());
        assert_eq!(verify_identity_card(&legacy.encode(), NOW).unwrap().nickname, None);
        // What cleans to nothing is not carried.
        let empty = build_identity_card(&id, &[7u8; 64], &relays, "\u{200B}", LONG_CARD_MS);
        assert!(empty.nickname.is_empty());
        assert!(empty.nickname_signature.is_empty());
        assert_eq!(verify_identity_card(&empty.encode(), NOW).unwrap().nickname, None);
    }

    #[test]
    fn a_short_card_ticket_expires_in_seven_days_and_a_long_one_in_a_year() {
        let id = crate::identity::identity_from_secret([5u8; 32]);
        let short = build_identity_card(&id, &[], &[], "", SHORT_CARD_MS);
        let long = build_identity_card(&id, &[], &[], "", LONG_CARD_MS);
        let day = 86_400_000u64;
        let decode = |card: &IdentityCard| {
            GroupAdmissionTicketClaims::decode(card.invite_ticket.as_ref().expect("ticket").claims_bytes.as_slice())
                .expect("claims")
        };
        let now = now_ms();
        // Boundaries with a day of slack: the wall clock moved a few
        // milliseconds between build and check.
        assert!(decode(&short).expires_at_ms.abs_diff(now + SHORT_CARD_MS) < day);
        assert!(decode(&long).expires_at_ms.abs_diff(now + LONG_CARD_MS) < day);
        // Nothing else differs between the tiers, and neither carries a
        // KeyPackage when built without one (the new format).
        assert!(short.initial_key_package.is_empty() && long.initial_key_package.is_empty());
        assert!(verify_identity_card(&short.encode(), now + 6 * day).is_ok());
        assert!(verify_identity_card(&long.encode(), now + 300 * day).is_ok());
    }

    #[test]
    fn an_expired_card_ticket_is_ticket_expired_not_bad_certificate() {
        let id = crate::identity::identity_from_secret([5u8; 32]);
        let short = build_identity_card(&id, &[7u8; 64], &[], "", SHORT_CARD_MS);
        let now = now_ms();
        // Eight days later the ticket is gone; the certificate (a year) is not.
        assert!(matches!(
            verify_identity_card(&short.encode(), now + 8 * 86_400_000),
            Err(CardError::TicketExpired)
        ));
    }
}
