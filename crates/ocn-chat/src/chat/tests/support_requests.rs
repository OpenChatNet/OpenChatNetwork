//! Fixtures of the chat tests: sealed profiles, renewals and contact requests.
use super::support::*;
use super::*;

/// A profile sealed by `core`'s device for GROUP (the dm_pair group).
pub(super) fn sealed_profile(core: &mut ChatCore, nickname: &str, avatar: &[u8], mime: &str, stamp: u64) -> MessageEnvelope {
    seal_from(core, &ChatPayload::profile(nickname, avatar, mime, stamp).encode())
}

pub(super) fn sealed_request(core: &mut ChatCore, known: u64) -> MessageEnvelope {
    seal_from(core, &ChatPayload::profile_request(known).encode())
}

// ---- The receive side of the renewal (V1.1-C spec §6) ----

pub(super) fn sealed_renewal(core: &mut ChatCore, tickets: Vec<MemberTicketBinding>) -> MessageEnvelope {
    seal_from(core, &ChatPayload::ticket_renewal(tickets).encode())
}

pub(super) fn sealed_renew_request(core: &mut ChatCore) -> MessageEnvelope {
    seal_from(core, &ChatPayload::ticket_renew_request().encode())
}

pub(super) fn binding_for(core: &ChatCore, ticket: GroupAdmissionTicket) -> MemberTicketBinding {
    MemberTicketBinding {
        member_device_id: core.identity.device.public_key().to_vec(),
        ticket,
    }
}

/// The issuer's fresh ticket for `core`'s device: valid from a minute
/// before `now` for 364 days, with `edit` applied.
pub(super) fn fresh_ticket(
    core: &ChatCore,
    now: u64,
    edit: impl FnOnce(&mut GroupAdmissionTicketClaims),
) -> GroupAdmissionTicket {
    ticket_with(&dm_issuer(), &core.identity, &dm_route(), |claims| {
        claims.valid_from_ms = now - 60_000;
        claims.expires_at_ms = now + 364 * DAY;
        edit(claims);
    })
}

/// A member with 10 days left receives the issuer's renewal whose
/// claims `edit` changed: no event, the ticket in effect unchanged.
pub(super) fn assert_renewal_ignored(name: &str, edit: impl FnOnce(&mut GroupAdmissionTicketClaims)) {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 10 * DAY);
    let fresh = fresh_ticket(&b, now, edit);
    let env = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
    let before = b.mls.current_route_ticket(GROUP).unwrap();
    let events = b.receive_envelope(&env).expect("an ignored renewal is not an error");
    assert!(events.is_empty(), "{name}: no event");
    assert_eq!(
        b.mls.current_route_ticket(GROUP).unwrap().encode_to_vec(),
        before.encode_to_vec(),
        "{name}: the ticket in effect is unchanged"
    );
}

/// A Chat sealed by `core`'s device for GROUP, for the receive side.
pub(super) fn sealed_chat_from(core: &mut ChatCore) -> MessageEnvelope {
    seal_from(core, &ChatPayload::chat(b"hi").encode())
}

// ---- The 72-hour invite and the resend tiers (V1.1-C spec §9) ----

pub(super) fn pending_row(group_id: u8, created_at_ms: u64) -> ChatPendingInviteRow {
    ChatPendingInviteRow {
        group_id: [group_id; 32],
        invite_route_id: [9u8; 32],
        peer_user_id: [1u8; 32],
        mls_payload: vec![7u8; 10],
        invite_ticket: Vec::new(),
        created_at_ms,
        sender_card: Vec::new(),
    }
}

pub(super) fn seed_pending(core: &ChatCore, group_id: u8, created_at_ms: u64) {
    core.store()
        .chat_upsert_pending_invite(&pending_row(group_id, created_at_ms))
        .expect("row");
}

/// The first byte of each due invite's group id, in list order.
pub(super) fn due(core: &mut ChatCore, now: u64) -> Vec<u8> {
    core.invites_due_for_resend(now)
        .expect("list")
        .into_iter()
        .map(|r| r.group_id[0])
        .collect()
}

/// b's card the way the desktop shows it (new format, short tier).
pub(super) fn new_card(core: &mut ChatCore) -> crate::card::IdentityCard {
    core.identity_card(&[], CardValidity::Short).expect("card")
}

/// Two product-default cores (Manual policy); a applies to b.
/// `(a, b, the request envelope, the clock the application was built at)`.
/// The wall clock: a card's ticket is minted against it (spec §3).
#[allow(clippy::type_complexity)]
pub(super) fn requested_pair(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore, MessageEnvelope, u64) {
    let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([seed_a; 32]));
    let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([seed_b; 32]));
    let card = new_card(&mut b);
    let now = now_ms();
    let (applied, request, _targets) =
        a.add_contact_from_qr(&card.encode(), now, GROUP, [3u8; 32]).expect("apply");
    assert!(matches!(applied, AppliedContact::Requested { .. }), "a new card applies");
    (a, b, request, now)
}

/// A ContactRequest body the way `apply_contact_from_card` builds it:
/// `from`'s fresh KeyPackage and new-format card, on `to`'s invite
/// route. Hand-built so the validation drops below can corrupt one
/// field at a time. The card is the long tier: the silence test moves
/// `to`'s clock a week, and a short card minted now would be dead by
/// then (the request fixture's card is short and never moves clocks).
pub(super) fn application_body(from: &mut ChatCore, to: &ChatCore) -> MessageEnvelopeBody {
    let signer = OcnSigner::new(&from.identity.device);
    let credential = OcnSigner::credential(&from.identity.root.user_id(), &from.identity.device);
    let prepared = from.mls.prepare_key_package(&signer, &credential).expect("prepare");
    let key_package = prepared.key_package.tls_serialize_detached().expect("kp tls");
    let now = now_ms();
    let sender_card = crate::card::build_identity_card(&from.identity, &[], &[], "", CardValidity::Long.ms());
    MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: to.identity.invite_route_id.to_vec(),
        sender_peer_id: crate::identity::peer_id_bytes(&from.identity.device.public_key()),
        sender_device_id: from.identity.device.public_key().to_vec(),
        epoch: 0,
        message_type: MessageType::ContactRequest as i32,
        created_at_ms: now,
        ttl_seconds: WELCOME_TTL_SECONDS,
        mls_payload: ContactRequestBody { key_package, greeting: String::new() }.encode_to_vec(),
        sender_card: sender_card.encode(),
    }
}

/// `body` sealed by `from`, riding `to`'s card ticket (long tier: the
/// silence test moves `to`'s clock a week).
pub(super) fn request_envelope(from: &ChatCore, to: &ChatCore, body: &MessageEnvelopeBody) -> MessageEnvelope {
    let card = crate::card::build_identity_card(&to.identity, &[], &[], "", CardValidity::Long.ms());
    let verified = verify_identity_card(&card.encode(), now_ms()).expect("to's card");
    build_envelope(&from.identity.device, body, verified.invite_ticket)
}

/// `body` with an unknown protobuf field appended (prost skips it), so
/// `mls_payload + sender_card` is exactly `total` bytes.
pub(super) fn padded_to_total(mut body: MessageEnvelopeBody, total: usize) -> MessageEnvelopeBody {
    let overhead = 4; // field tag (2) + two-byte length varint (2)
    let n = total - body.sender_card.len() - body.mls_payload.len() - overhead;
    let mut tail = vec![0xBA, 0x06, (n as u8 & 0x7F) | 0x80, (n >> 7) as u8];
    tail.extend(std::iter::repeat(0u8).take(n));
    body.mls_payload.extend(tail);
    assert_eq!(body.mls_payload.len() + body.sender_card.len(), total);
    body
}

/// The KeyPackage bytes an application body carries.
pub(super) fn key_package_of(body: &MessageEnvelopeBody) -> Vec<u8> {
    ContactRequestBody::decode(body.mls_payload.as_slice()).expect("body").key_package
}

/// `requested_pair`, with a greeting on the application.
#[allow(clippy::type_complexity)]
pub(super) fn greeted_pair(seed_a: u8, seed_b: u8, greeting: &str) -> (ChatCore, ChatCore, MessageEnvelope) {
    let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([seed_a; 32]));
    let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([seed_b; 32]));
    let card = new_card(&mut b);
    let (applied, request, _targets) =
        a.add_contact_from_card(&card.encode(), now_ms(), GROUP, [3u8; 32], Some(greeting)).expect("apply");
    assert!(matches!(applied, AppliedContact::Requested { .. }));
    (a, b, request)
}

/// a applied to b and b holds the request. `(a, b, a's device key)`.
pub(super) fn landed_application(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore, [u8; 32]) {
    let (a, mut b, request, _) = requested_pair(seed_a, seed_b);
    let sender = a.identity.device.public_key();
    assert!(matches!(b.receive_envelope(&request).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]));
    (a, b, sender)
}

/// Both applied to each other and both accepted: each side queued a
/// Welcome. `(a, b, ua, ub, a's Welcome, b's Welcome)`.
pub(super) fn cross_accepted(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore, [u8; 32], [u8; 32], MessageEnvelope, MessageEnvelope) {
    let (mut a, mut b, request_a, _) = requested_pair(seed_a, seed_b);
    let a_card = new_card(&mut a);
    let (_applied, request_b, _t) =
        b.add_contact_from_qr(&a_card.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b applies too");
    b.receive_envelope(&request_a).unwrap();
    a.receive_envelope(&request_b).unwrap();
    b.accept_invite(a.identity.device.public_key()).expect("b accepts");
    let welcome_b = b.take_pending_envelopes().remove(0);
    a.accept_invite(b.identity.device.public_key()).expect("a accepts");
    let welcome_a = a.take_pending_envelopes().remove(0);
    let (ua, ub) = (a.user_id(), b.user_id());
    (a, b, ua, ub, welcome_a, welcome_b)
}

/// The conversations a core lists (not hidden).
pub(super) fn listed(core: &ChatCore) -> Vec<[u8; 32]> {
    core.store()
        .chat_list_conversations()
        .unwrap()
        .into_iter()
        .filter(|row| !row.hidden)
        .map(|row| row.group_id)
        .collect()
}

/// The last step of every cross-invite test (spec §13): the joiner's
/// accept notice reaches the inviter, whose own pending invite becomes
/// the standing chat. Both then list that one group and nothing else.
pub(super) fn assert_converged(joiner: &mut ChatCore, inviter: &mut ChatCore, group_id: [u8; 32]) {
    let notice = joiner.take_pending_envelopes();
    assert_eq!(notice.len(), 1, "the invite-accepted notice is queued");
    let events = inviter.receive_envelope(&notice[0]).expect("the notice lands");
    assert!(
        events.iter().any(|e| matches!(e, ChatEvent::InviteAccepted { group_id: joined, .. } if *joined == group_id)),
        "{events:?}"
    );
    assert!(inviter.store().chat_list_pending_invites().unwrap().is_empty(), "nothing keeps resending");
    assert_eq!(listed(inviter), vec![group_id], "the inviter lists that group alone");
    assert_eq!(listed(joiner), vec![group_id], "and so does the joiner");
}

/// a applied to b under a card with a minute of life: the application
/// outlives the card, as one scanned from an old QR image does.
pub(super) fn application_under_a_dying_card(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore) {
    let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([seed_a; 32]));
    let b = ChatCore::new(service(), crate::identity::identity_from_secret([seed_b; 32]));
    let brief = crate::card::build_identity_card(&b.identity, &[], &[], "", 60_000);
    let (applied, _request, _t) =
        a.add_contact_from_qr(&brief.encode(), now_ms(), GROUP, [3u8; 32]).expect("apply while the card lives");
    assert!(matches!(applied, AppliedContact::Requested { .. }));
    a.advance_clock(2 * 60_000);
    (a, b)
}
