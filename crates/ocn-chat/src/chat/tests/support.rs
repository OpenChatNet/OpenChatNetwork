//! Fixtures of the chat tests: cores, pairs and groups, and the envelopes they seal.
use super::*;

pub(super) const NOW: u64 = 1_800_000_000_000;

/// A second DM with the same contact (one-conversation-per-contact).
pub(super) const GROUP_B: [u8; 32] = [0x46; 32];

pub(super) const GROUP: [u8; 32] = [7u8; 32];

pub(super) const ROUTE: [u8; 32] = [9u8; 32];

pub(super) fn service() -> MlsService {
    MlsService::open(ClientStore::open_in_memory().expect("store")).expect("service")
}

pub(super) fn ocn_net_peer_id_bytes(pk: &[u8; 32]) -> Vec<u8> {
    ocn_net::peer_id_from_ed25519(pk)
        .expect("32-byte ed25519 key always yields a PeerId")
        .to_bytes()
        .to_vec()
}

/// A creates the group and invites B; both return wrapped in ChatCore.
/// The whole flow uses the ChatIdentity devices (NOT separate Member
/// fixtures): ChatCore signs with identity.device, so the group's leaf
/// credentials must come from the same identities.
pub(super) fn dm_pair() -> (ChatCore, ChatCore, [u8; 32], [u8; 32]) {
    let ia = crate::identity::identity_from_secret([11u8; 32]);
    let ib = crate::identity::identity_from_secret([12u8; 32]);
    let route_ids = ocn_core::route::derive_route(&GROUP, &[3u8; 32], &ia.root.public_key());
    let cred_a = OcnSigner::credential(&ia.root.user_id(), &ia.device);
    let cred_b = OcnSigner::credential(&ib.root.user_id(), &ib.device);
    let mut a = service();
    let mut b = service();
    let sa = OcnSigner::new(&ia.device);
    let sb = OcnSigner::new(&ib.device);
    a.create_group(&sa, &cred_a, GROUP, route_ids.route_id, [3u8; 32]).expect("create");
    let prepared = b.prepare_key_package(&sb, &cred_b).expect("prepare");
    let pack = a
        .invite(&sa, GROUP, &prepared.key_package, &ticket_for(&ia.root, &ib, &route_ids))
        .expect("invite");
    let welcome = welcome_envelope(&ia, &route_ids, pack);
    let handled = b
        .handle_envelope(&welcome, &ia.device.public_key())
        .expect("b joins");
    assert!(matches!(handled, Handled::JoinCompleted { .. }));
    a.set_route_ticket(GROUP, ticket_for(&ia.root, &ia, &route_ids)).expect("own ticket");
    let ua = ia.root.user_id();
    let ub = ib.root.user_id();
    (ChatCore::new(a, ia), ChatCore::new(b, ib), ua, ub)
}

pub(super) fn member(seed: u8) -> ocn_core::mls::OcnMember {
    ocn_core::mls::OcnMember {
        user_id: [seed; 32],
        device_public_key: [seed.wrapping_add(100); 32],
        leaf_index: 0,
    }
}

pub(super) fn ticket_for(
    issuer: &RootIdentity,
    identity: &crate::identity::ChatIdentity,
    route_ids: &ocn_core::route::RouteIds,
) -> GroupAdmissionTicket {
    issue_ticket(
        issuer,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route_ids.route_id.to_vec(),
            member_user_id: identity.root.user_id().to_vec(),
            member_device_id: identity.device.public_key().to_vec(),
            member_peer_id: ocn_net_peer_id_bytes(&identity.device.public_key()),
            member_device_public_key: identity.device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            // A year from the wall clock, never a fixed date: the send
            // gate reads this expiry against the wall clock.
            valid_from_ms: now_ms() - 1_000,
            expires_at_ms: now_ms() + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS,
            epoch_min: 0,
            epoch_max: 100,
            permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
            route_salt: route_ids.route_salt.to_vec(),
            ..Default::default()
        },
    )
}

pub(super) fn welcome_envelope(
    inviter: &crate::identity::ChatIdentity,
    route_ids: &ocn_core::route::RouteIds,
    pack: Vec<u8>,
) -> MessageEnvelope {
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route_ids.route_id.to_vec(),
        sender_peer_id: ocn_net_peer_id_bytes(&inviter.device.public_key()),
        sender_device_id: inviter.device.public_key().to_vec(),
        epoch: 1,
        message_type: MessageType::MlsWelcome as i32,
        created_at_ms: NOW,
        ttl_seconds: 600,
        mls_payload: pack,
        sender_card: Vec::new(),
    };
    build_envelope(&inviter.device, &body, ticket_for(&inviter.root, inviter, route_ids))
}

pub(super) fn ack_envelope_ref(env: &MessageEnvelope) -> MessageEnvelope {
    env.clone()
}

/// Seal an arbitrary chat payload as an MLS application message from
/// `core`'s device (used to craft forged/malformed acks).
pub(super) fn seal_from(core: &mut ChatCore, payload: &[u8]) -> MessageEnvelope {
    let signer = OcnSigner::new(&core.identity.device);
    let mls_payload = core
        .mls
        .send_application(&signer, GROUP, payload, None)
        .expect("seal");
    let full = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: core.route_of_group(GROUP).unwrap().to_vec(),
        sender_peer_id: ocn_net_peer_id_bytes(&core.identity.device.public_key()),
        sender_device_id: core.identity.device.public_key().to_vec(),
        epoch: core.mls.epoch(GROUP).expect("epoch"),
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: NOW,
        ttl_seconds: 600,
        mls_payload,
        sender_card: Vec::new(),
    };
    let t = core.mls.current_route_ticket(GROUP).expect("ticket");
    build_envelope(&core.identity.device, &full, t)
}

pub(super) fn env_message_id(env: &MessageEnvelope) -> [u8; 32] {
    let mut id = [0u8; 32];
    id.copy_from_slice(&env.message_id);
    id
}

pub(super) fn fresh_core(seed: u8) -> ChatCore {
    // Tests feed a Welcome straight into receive_envelope and expect a
    // join (ruling P10): the behaviour before 2026-11-29, opted into
    // here. The product default is Manual; `manual_pair` asks for it.
    let mut core = ChatCore::new(service(), crate::identity::identity_from_secret([seed; 32]));
    core.set_invite_policy(InvitePolicy::Auto);
    core
}

/// A (inviter) and B (scanner, left holding the pending invite) as
/// the QR handshake leaves them. `welcome` is what A must receive to
/// join; it stands in for "the peer joins late".
pub(super) fn pending_pair() -> (ChatCore, ChatCore, [u8; 32], MessageEnvelope) {
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a
        .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
        .expect("card");
    let group_id = [4u8; 32];
    let (_applied, welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), NOW, group_id, [5u8; 32])
        .expect("add contact");
    (a, b, group_id, welcome)
}

/// A (the invitee) under the product default: a Welcome on its invite
/// route is a request, not a join.
pub(super) fn manual_pair() -> (ChatCore, ChatCore, [u8; 32], MessageEnvelope) {
    let (mut a, b, group_id, welcome) = pending_pair();
    a.set_invite_policy(InvitePolicy::Manual);
    (a, b, group_id, welcome)
}

// ---- Delete contact (2026-11-29). A deletion is by person: every DM
// ---- of that peer goes with its history, our pending invites to them
// ---- and their waiting request, and a tombstone drops what they send
// ---- on the old chats until a new invite is accepted on either side.

/// A third group id for the delete-contact tests (no MLS group).
pub(super) const GROUP_C: [u8; 32] = [0x47; 32];

pub(super) fn waiting_request(sender: [u8; 32], inviter: [u8; 32]) -> ChatInviteRequestRow {
    ChatInviteRequestRow {
        sender_device_pk: sender,
        payload_hash: [0x51; 32],
        envelope: Vec::new(),
        inviter_user_id: inviter,
        nickname: None,
        created_at_ms: NOW,
        updated_at_ms: NOW,
        status: CHAT_INVITE_PENDING,
        kind: CHAT_REQUEST_KIND_WELCOME,
        key_package: Vec::new(),
        decided_at_ms: 0,
        greeting: None,
    }
}

/// a invites b through the real add flow with b's card and b joins
/// (fresh_core's Auto policy): the pair is established, so a holds a
/// spent card record for it.
pub(super) fn accepted_invite(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore, crate::card::IdentityCard) {
    let (mut a, mut b, card) = unanswered_invite(seed_a, seed_b);
    // Real time: the record's three days are counted on the wall clock.
    let events = b.receive_envelope(&card.1).expect("b joins");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })), "{events:?}");
    let ia = b.take_pending_envelopes().remove(0);
    let _ = a.receive_envelope(&ia).expect("a gets the acceptance");
    (a, b, card.0)
}

/// a invites b with b's card and the Welcome has not reached b yet:
/// `(a, b, (card, welcome))`.
pub(super) type UnansweredInvite = (ChatCore, ChatCore, (crate::card::IdentityCard, MessageEnvelope));

pub(super) fn unanswered_invite(seed_a: u8, seed_b: u8) -> UnansweredInvite {
    let mut a = fresh_core(seed_a);
    let mut b = fresh_core(seed_b);
    let card = b.legacy_identity_card(&[]).expect("card");
    let (_applied, welcome, _t) =
        a.add_contact_from_qr(&card.encode(), now_ms(), GROUP, [3u8; 32]).expect("first add");
    (a, b, (card, welcome))
}

// ---- Profile sync (V1.1-B spec §3-§6). `seal_from` and the profile
// ---- stamps use the wall clock: a stamp is checked against the
// ---- receiver's "now + 24h", and NOW is days ahead of it.

/// A conversation row as the handshake leaves it, new columns included.
pub(super) fn seed_row(core: &ChatCore, group_id: [u8; 32], kind: &str, pending: bool, peer: Option<[u8; 32]>) {
    seed_row_full(core, group_id, kind, pending, peer, NOW)
}

/// A DM conversation row with `created_at_ms` of its own (ordering
/// matters to the one-off dedupe).
pub(super) fn seed_row_at(core: &ChatCore, group_id: [u8; 32], pending: bool, peer: Option<[u8; 32]>, created_at_ms: u64) {
    seed_row_full(core, group_id, "dm", pending, peer, created_at_ms)
}

pub(super) fn seed_row_full(
    core: &ChatCore,
    group_id: [u8; 32],
    kind: &str,
    pending: bool,
    peer: Option<[u8; 32]>,
    created_at_ms: u64,
) {
    core.store()
        .chat_upsert_conversation(&ChatConversationRow {
            group_id,
            kind: kind.into(),
            display_name: None,
            note: None,
            pending_peer: pending,
            created_at_ms,
            peer_user_id: peer,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })
        .expect("row");
}

/// A joined DM with an established row on both sides and no profile.
pub(super) fn established_pair() -> (ChatCore, ChatCore, [u8; 32], [u8; 32]) {
    let (a, b, ua, ub) = dm_pair();
    seed_row(&a, GROUP, "dm", false, Some(ub));
    seed_row(&b, GROUP, "dm", false, Some(ua));
    (a, b, ua, ub)
}

/// V1.2 tests: one owner with several contacts. Each contact is a DM
/// built the way `dm_pair` builds its one, on its own group id, with
/// an established row on both sides. Returns (owner, contacts, owner
/// user id, contact user ids, the DM group ids in contact order).
#[allow(clippy::type_complexity)] // the five-tuple is the fixture's contract
pub(super) fn owner_with_contacts(
    seeds: &[u8],
) -> (ChatCore, Vec<ChatCore>, [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>) {
    owner_with_contacts_in(seeds, service())
}

/// The same with the owner's MLS service chosen by the caller (a
/// file-backed store for the restart tests).
#[allow(clippy::type_complexity)] // the five-tuple is the fixture's contract
pub(super) fn owner_with_contacts_in(
    seeds: &[u8],
    a: MlsService,
) -> (ChatCore, Vec<ChatCore>, [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>) {
    let owner = crate::identity::identity_from_secret([11u8; 32]);
    let mut a = a;
    let sa = OcnSigner::new(&owner.device);
    let cred_a = OcnSigner::credential(&owner.root.user_id(), &owner.device);
    let mut contacts = Vec::new();
    let mut ids = Vec::new();
    let mut dms = Vec::new();
    for seed in seeds {
        let dm = [*seed; 32];
        let other = crate::identity::identity_from_secret([*seed; 32]);
        let route_ids = ocn_core::route::derive_route(&dm, &[3u8; 32], &owner.root.public_key());
        let cred_b = OcnSigner::credential(&other.root.user_id(), &other.device);
        let mut b = service();
        let sb = OcnSigner::new(&other.device);
        a.create_group(&sa, &cred_a, dm, route_ids.route_id, [3u8; 32]).expect("create dm");
        let prepared = b.prepare_key_package(&sb, &cred_b).expect("prepare");
        let pack = a
            .invite(&sa, dm, &prepared.key_package, &ticket_for(&owner.root, &other, &route_ids))
            .expect("invite");
        let welcome = welcome_envelope(&owner, &route_ids, pack);
        assert!(matches!(
            b.handle_envelope(&welcome, &owner.device.public_key()).expect("joins"),
            Handled::JoinCompleted { .. }
        ));
        a.set_route_ticket(dm, ticket_for(&owner.root, &owner, &route_ids)).expect("own ticket");
        ids.push(other.root.user_id());
        contacts.push(ChatCore::new(b, other));
        dms.push(dm);
    }
    let a = ChatCore::new(a, owner);
    let ua = a.user_id();
    for (dm, id) in dms.iter().zip(ids.iter()) {
        seed_row(&a, *dm, "dm", false, Some(*id));
    }
    (a, contacts, ua, ids, dms)
}

/// The relay in one line: what `sender` queued for the DM `dm` goes to
/// `receiver`; everything else stays queued. Returns the receiver's events.
pub(super) fn deliver_dm(sender: &mut ChatCore, receiver: &mut ChatCore, dm: [u8; 32]) -> Vec<ChatEvent> {
    let route = sender.route_of_group(dm).expect("dm route");
    let mut events = Vec::new();
    for envelope in sender.take_pending_envelopes() {
        let Ok(body) = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice()) else {
            continue;
        };
        if body.route_id == route {
            events.extend(receiver.receive_envelope(&envelope).expect("receive"));
        } else {
            sender.stash_envelope(envelope);
        }
    }
    events
}

/// How many queued envelopes ride `group_id`'s route; the queue is put
/// back untouched.
pub(super) fn queued_for(core: &mut ChatCore, group_id: [u8; 32]) -> usize {
    let route = core.route_of_group(group_id).expect("route");
    let pending = core.take_pending_envelopes();
    let n = pending
        .iter()
        .filter(|e| {
            MessageEnvelopeBody::decode(e.body_bytes.as_slice())
                .map(|b| b.route_id == route)
                .unwrap_or(false)
        })
        .count();
    for e in pending {
        core.stash_envelope(e);
    }
    n
}

/// A finished three-member group: the owner created it, both contacts
/// took their cards, asked to join, and joined through the Welcome.
/// Returns (owner, members, group id, owner id, member ids, dm ids).
#[allow(clippy::type_complexity)] // the six-tuple is the fixture's contract
pub(super) fn trio() -> (ChatCore, Vec<ChatCore>, [u8; 32], [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>) {
    trio_from(owner_with_contacts(&[21, 22]))
}

/// `trio` over an owner fixture the caller built.
#[allow(clippy::type_complexity)] // the six-tuple is the fixture's contract
pub(super) fn trio_from(
    pair: (ChatCore, Vec<ChatCore>, [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>),
) -> (ChatCore, Vec<ChatCore>, [u8; 32], [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>) {
    let (mut a, mut members, ua, ids, dms) = pair;
    let (group_id, events) = a.create_group("Plans", &ids, NOW).expect("create");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::GroupCreated { group_id: g } if *g == group_id)));
    for (m, dm) in members.iter_mut().zip(dms.iter()) {
        let dm = *dm;
        let card = deliver_dm(&mut a, m, dm);
        assert!(card.iter().any(|e| matches!(e, ChatEvent::GroupInviteChanged { dm_group_id, target_group_id } if *dm_group_id == dm && *target_group_id == group_id)));
        let _ = m.respond_group_invite(group_id, true, NOW).expect("request");
        let _ = deliver_dm(m, &mut a, dm);
        let joined = deliver_dm(&mut a, m, dm);
        assert!(joined.iter().any(|e| matches!(e, ChatEvent::GroupJoined { group_id: g } if *g == group_id)));
    }
    // The add commits ride the group route; on the wire every current
    // member takes them from the relay push. Here: hand them over here.
    for envelope in a.take_pending_envelopes() {
        for m in members.iter_mut() {
            let _ = m.receive_envelope(&envelope);
        }
    }
    assert_eq!(a.group_members(group_id).expect("members").len(), ids.len() + 1);
    // The add commits ride the group route and are consumed above; the
    // LAST joiner never sees them (its Welcome already carried the
    // tree), while the first one applies the later add as a commit and
    // writes the member_joined line itself. Drop whatever is left so a
    // test starts from an empty queue.
    let _ = a.take_pending_envelopes();
    (a, members, group_id, ua, ids, dms)
}

/// Everything `sender` queued goes to `receiver`, whatever the route.
pub(super) fn deliver_all(sender: &mut ChatCore, receiver: &mut ChatCore) -> Vec<ChatEvent> {
    let mut events = Vec::new();
    for envelope in sender.take_pending_envelopes() {
        events.extend(receiver.receive_envelope(&envelope).expect("receive"));
    }
    events
}

pub(super) fn message_type_of(envelope: &MessageEnvelope) -> i32 {
    MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())
        .expect("body")
        .message_type
}

/// Owner kicks the member `victim` (by user id) through the composed
/// MLS operation; the commit and the control wait in the owner's queue.
pub(super) fn owner_kicks(a: &mut ChatCore, group_id: [u8; 32], victim: [u8; 32]) {
    let leaf = a
        .group_members(group_id)
        .expect("members")
        .into_iter()
        .find(|m| m.user_id == victim)
        .expect("victim in the roster")
        .leaf_index;
    let signer = OcnSigner::new(&a.identity.device);
    let out = a
        .mls
        .kick_and_rotate(&signer, &a.identity.root, group_id, &[leaf], [0xEE; 32], NOW)
        .expect("kick and rotate");
    if let Some(commit) = out.commit_envelope {
        a.stash_envelope(commit);
    }
    a.stash_envelope(out.control_envelope);
}

/// `(event, actor)` of every system line, in timeline order.
pub(super) fn system_events(core: &ChatCore, group_id: [u8; 32]) -> Vec<(u32, [u8; 32])> {
    core.timeline(group_id)
        .expect("timeline")
        .into_iter()
        .filter(|r| r.kind == CHAT_ROW_KIND_SYSTEM)
        .map(|r| {
            let body = SystemRowBody::decode(r.body.as_slice()).expect("body");
            let actor = <[u8; 32]>::try_from(body.actor_user_id.as_slice()).expect("actor");
            (body.event, actor)
        })
        .collect()
}

/// Whether `wanted` is among `events`. Only the three variants the
/// group tests need (GroupUpdated, RouteRotated, RemovedFromGroup) are
/// matched — extend it before using it for anything else.
pub(super) fn has(events: &[ChatEvent], wanted: &ChatEvent) -> bool {
    events.iter().any(|e| matches!((e, wanted), (ChatEvent::GroupUpdated { group_id: a }, ChatEvent::GroupUpdated { group_id: b }) if a == b)
        || matches!((e, wanted), (ChatEvent::RouteRotated { group_id: a }, ChatEvent::RouteRotated { group_id: b }) if a == b)
        || matches!((e, wanted), (ChatEvent::RemovedFromGroup { group_id: a, dissolved: x }, ChatEvent::RemovedFromGroup { group_id: b, dissolved: y }) if a == b && x == y))
}

/// The relay in one line: everything `sender` queued reaches every
/// receiver. Look at each receiver afterwards.
pub(super) fn broadcast(sender: &mut ChatCore, receivers: &mut [&mut ChatCore]) {
    let pending = sender.take_pending_envelopes();
    for envelope in &pending {
        for receiver in receivers.iter_mut() {
            let _ = receiver.receive_envelope(envelope).expect("receive");
        }
    }
}

/// A and B in one group, each with a profile set, and B holding
/// nothing about A yet — so the group's profile exchange has
/// something to carry both ways; A's queue empty (the DM push A's
/// profile set queued is dropped with it). `(a, b, group_id, ua, ub,
/// dm)`
pub(super) fn joined_pair() -> (ChatCore, ChatCore, [u8; 32], [u8; 32], [u8; 32], [u8; 32]) {
    let (mut a, mut contacts, ua, ids, dms) = owner_with_contacts(&[21]);
    let b = &mut contacts[0];
    let dm = dms[0];
    // Wall-clock stamps: a profile stamp is refused past the future
    // slack (spec §3.2), and the fixture clock NOW is far ahead.
    b.set_own_profile(now_ms(), Some("Bea"), None).expect("profile");
    let (group_id, _events) = a.create_group("Plans", &ids, NOW).expect("create");
    let _ = deliver_dm(&mut a, b, dm);
    let _ = b.respond_group_invite(group_id, true, NOW).expect("request");
    let _ = deliver_dm(b, &mut a, dm);
    let joined = deliver_dm(&mut a, b, dm);
    assert!(joined.iter().any(|e| matches!(e, ChatEvent::GroupJoined { group_id: g } if *g == group_id)));
    // After the last delivery towards B: a profile set here would
    // queue a DM push the tests must not have to answer for.
    a.set_own_profile(now_ms(), Some("Ada"), None).expect("profile");
    let b = contacts.pop().expect("b");
    let _ = a.take_pending_envelopes();
    (a, b, group_id, ua, ids[0], dm)
}

// ---- Ticket renewal and expiry (V1.1-C spec §5-§7). A ticket whose
// ---- expiry matters is armed explicitly, relative to the wall clock;
// ---- the dm_pair fixture itself lives a year from the wall clock.

pub(super) const DAY: u64 = 86_400_000;

/// The root that issues the dm_pair tickets (identity_from_secret([11])).
pub(super) fn dm_issuer() -> RootIdentity {
    RootIdentity::from_secret([11u8; 32])
}

pub(super) fn dm_route() -> ocn_core::route::RouteIds {
    ocn_core::route::derive_route(&GROUP, &[3u8; 32], &dm_issuer().public_key())
}

/// A ticket the DM issuer signs for `identity` on the DM route, valid
/// from a minute ago for a day, epoch 0..MAX, with `edit` applied.
pub(super) fn ticket_with(
    issuer: &RootIdentity,
    identity: &crate::identity::ChatIdentity,
    route_ids: &ocn_core::route::RouteIds,
    edit: impl FnOnce(&mut GroupAdmissionTicketClaims),
) -> GroupAdmissionTicket {
    let mut claims = GroupAdmissionTicketClaims {
        ticket_version: 1,
        route_id: route_ids.route_id.to_vec(),
        member_user_id: identity.root.user_id().to_vec(),
        member_device_id: identity.device.public_key().to_vec(),
        member_peer_id: ocn_net_peer_id_bytes(&identity.device.public_key()),
        member_device_public_key: identity.device.public_key().to_vec(),
        role: GroupRole::Member as i32,
        valid_from_ms: now_ms() - 60_000,
        expires_at_ms: now_ms() + DAY,
        epoch_min: 0,
        epoch_max: u64::MAX,
        permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
        route_salt: route_ids.route_salt.to_vec(),
        ..Default::default()
    };
    edit(&mut claims);
    issue_ticket(issuer, claims)
}

/// Replace GROUP's cached ticket on `core` with the DM issuer's ticket
/// that expires at `expires_at_ms` (wall clock).
pub(super) fn arm(core: &mut ChatCore, expires_at_ms: u64) {
    let ticket = ticket_with(&dm_issuer(), &core.identity, &dm_route(), |claims| {
        claims.expires_at_ms = expires_at_ms
    });
    core.mls.set_route_ticket(GROUP, ticket).expect("ticket armed");
}

pub(super) fn claims_of(ticket: &GroupAdmissionTicket) -> GroupAdmissionTicketClaims {
    GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice()).expect("claims decode")
}
