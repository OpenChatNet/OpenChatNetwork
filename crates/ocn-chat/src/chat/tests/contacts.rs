//! Accepting requests, identity cards, and one chat per contact.
use super::support::*;
use super::*;

#[test]
fn the_oldest_pending_requests_go_past_the_cap() {
    // Spec §4: at most 100 pending requests; the oldest go first. Each
    // sender is a real device signing its own envelope (seeds chosen
    // past a's and b's, so no sender collides with the pair): the
    // interceptor checks the envelope's signature against the claimed
    // sender, so a key nobody owns would be dropped, not stored.
    let (mut a, _b, _group_id, welcome) = manual_pair();
    let body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
    let ticket = welcome.admission_ticket.clone().unwrap();
    let mut senders: Vec<[u8; 32]> = Vec::new();
    for n in 0..=100u8 {
        let sender = crate::identity::identity_from_secret([50 + n; 32]).device;
        let mut body = body.clone();
        body.sender_device_id = sender.public_key().to_vec();
        body.sender_card = Vec::new();
        senders.push(sender.public_key());
        let envelope = build_envelope(&sender, &body, ticket.clone());
        let events = a.receive_envelope(&envelope).unwrap();
        assert_eq!(events.len(), 1, "every sender is a new request");
        a.advance_clock(1_000);
    }

    let listed = a.list_invite_requests().unwrap();
    assert_eq!(listed.len(), 100);
    assert!(!listed.iter().any(|r| r.sender_device_pk == senders[0]), "the oldest went");
    assert!(listed.iter().any(|r| r.sender_device_pk == senders[100]), "the newest stays");
    assert!(listed.iter().all(|r| r.status == CHAT_INVITE_PENDING));
}

#[test]
fn accepting_a_request_joins_establishes_the_inviter_and_leaves_a_notice() {
    // Spec §5: accept does what the automatic join did — the row, the
    // profile push, the "invite accepted" notice — and the inviter's wait
    // ends when the notice lands.
    let (mut a, mut b, group_id, welcome) = manual_pair();
    let sender = b.identity.device.public_key();
    a.receive_envelope(&welcome).unwrap();

    let events = a.accept_invite(sender).unwrap();

    assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { group_id: g }] if *g == group_id));
    let conv = a.store().chat_get_conversation(group_id).unwrap().expect("the joiner lists the conversation");
    assert!(!conv.pending_peer);
    // P12: the list never shows an accepted row; the decided row stays
    // in the store as a dedup record.
    let row = a.store().chat_get_invite_request(sender).unwrap().expect("the accepted row stays in the store");
    assert_eq!(row.status, CHAT_INVITE_ACCEPTED, "the request is decided");
    assert!(row.envelope.is_empty(), "the stored Welcome goes");
    let own = a.timeline(group_id).unwrap();
    assert!(matches!(own.as_slice(), [item] if item.kind == CHAT_ROW_KIND_INVITE_ACCEPTED));

    let queue = a.take_pending_envelopes();
    assert_eq!(queue.len(), 1, "the notice is all that is queued");
    let events = b.receive_envelope(&queue[0]).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::InviteAccepted { .. }]));
    assert!(!b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer, "the inviter's wait is over");
}

#[test]
fn a_request_that_waited_over_a_restart_can_still_be_accepted() {
    // Invite confirmation spec, section 8: a request received before
    // a restart is accepted after it. The KeyPackage's secret is in the
    // store (permanent card spec, section 7.8), so there is no dead end
    // and the old wording needs no change.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a.db");
    let owner = crate::identity::identity_from_secret([21u8; 32]);
    let mut a = ChatCore::new(
        MlsService::open(ClientStore::open(&db).expect("store")).expect("service"),
        owner,
    );
    a.set_invite_policy(InvitePolicy::Manual);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let group_id = [4u8; 32];
    let (_applied, welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), NOW, group_id, [5u8; 32])
        .unwrap();
    let sender = b.identity.device.public_key();
    let events = a.receive_envelope(&welcome).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { .. }]), "a request, not a join");

    // Quit and start again.
    drop(a);
    let mut a = ChatCore::new(
        MlsService::open(ClientStore::open(&db).expect("reopen")).expect("service"),
        crate::identity::identity_from_secret([21u8; 32]),
    );
    a.set_invite_policy(InvitePolicy::Manual);

    let events = a.accept_invite(sender).unwrap();

    assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { group_id: g }] if *g == group_id));
    let row = a.store().chat_get_invite_request(sender).unwrap().expect("the decided row stays in the store");
    assert_eq!(row.status, CHAT_INVITE_ACCEPTED);
    assert!(a.timeline(group_id).unwrap().iter().all(|item| item.kind == CHAT_ROW_KIND_INVITE_ACCEPTED));
}

#[test]
fn accepting_a_request_mls_rejects_keeps_it_pending() {
    // Review Focus #1: garbage in the stored Welcome fails in MLS; the
    // request stays pending (nothing is decided), nothing panics, and
    // a later try answers the same way.
    let (mut a, b, _group_id, welcome) = manual_pair();
    let sender = b.identity.device.public_key();
    let mut body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
    body.mls_payload = vec![0xA5; 64];
    let ticket = welcome.admission_ticket.clone().unwrap();
    let noise = build_envelope(&b.identity.device, &body, ticket);
    a.receive_envelope(&noise).unwrap();

    let err = a.accept_invite(sender).unwrap_err();

    assert!(matches!(err, ChatError::Mls(_)), "got {err:?}");
    assert!(matches!(a.list_invite_requests().unwrap().as_slice(), [row] if row.status == CHAT_INVITE_PENDING));
    assert!(a.take_pending_envelopes().is_empty(), "no notice went out");
    assert!(matches!(a.accept_invite(sender).unwrap_err(), ChatError::Mls(_)));
}

#[test]
fn a_decided_request_cannot_be_decided_twice() {
    let (mut a, b, group_id, welcome) = manual_pair();
    let sender = b.identity.device.public_key();
    a.receive_envelope(&welcome).unwrap();

    a.decline_invite(sender).unwrap();
    assert!(matches!(a.decline_invite(sender).unwrap_err(), ChatError::NotPendingInvite));
    assert!(matches!(a.accept_invite(sender).unwrap_err(), ChatError::NotPendingInvite));
    assert!(matches!(a.delete_invite_request([7u8; 32]).unwrap_err(), ChatError::NotPendingInvite), "unknown sender");

    a.delete_invite_request(sender).unwrap();
    assert!(a.list_invite_requests().unwrap().is_empty(), "a real delete (★2)");
    let events = a.receive_envelope(&welcome).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { .. }]), "the same Welcome asks again once the row is gone");
    assert!(matches!(a.delete_invite_request(sender).unwrap_err(), ChatError::NotPendingInvite), "a pending request is not deletable");

    a.accept_invite(sender).unwrap();
    assert!(matches!(a.decline_invite(sender).unwrap_err(), ChatError::NotPendingInvite));
    assert!(matches!(a.delete_invite_request(sender).unwrap_err(), ChatError::NotPendingInvite));
    assert!(a.store().chat_get_conversation(group_id).unwrap().is_some());
}

#[test]
fn declining_sends_nothing_and_keeps_the_inviter_waiting() {
    let (mut a, b, group_id, welcome) = manual_pair();
    let sender = b.identity.device.public_key();
    a.receive_envelope(&welcome).unwrap();

    a.decline_invite(sender).unwrap();

    assert!(a.take_pending_envelopes().is_empty(), "silent");
    assert!(a.store().chat_get_conversation(group_id).unwrap().is_none());
    assert!(a.mls.epoch(group_id).is_err());
    assert!(b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer);
}

#[test]
fn a_welcome_not_signed_by_its_claimed_sender_is_dropped() {
    // Review Focus #4: the interceptor trusts the body's claimed sender
    // only as far as the envelope's device signature proves it. An
    // envelope sealed by one device while naming another as sender is
    // dropped before it can become a request row.
    let (mut a, b, _group_id, welcome) = manual_pair();
    let mut body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
    body.sender_device_id = [9u8; 32].to_vec();
    body.sender_card = Vec::new();
    let forged =
        build_envelope(&b.identity.device, &body, welcome.admission_ticket.clone().unwrap());

    let events = a.receive_envelope(&forged).unwrap();

    assert!(events.is_empty(), "nothing is announced");
    assert!(a.list_invite_requests().unwrap().is_empty(), "nothing is stored");
}

#[test]
fn the_welcome_carries_the_inviters_card_and_so_does_a_resend() {
    // Spec 2026-11-29 §3: the inviter's card rides the Welcome body,
    // bound to the sender (its device key is the body's sender), and a
    // rebuilt resend carries the same card.
    let (_a, b, group_id, welcome) = pending_pair();
    let body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
    let card = crate::card::verify_identity_card(&body.sender_card, now_ms()).unwrap();
    assert_eq!(card.device_public_key, b.identity.device.public_key());
    assert_eq!(card.invite_route_id, b.identity.invite_route_id);
    let row = b.store().chat_list_pending_invites().unwrap().remove(0);
    assert_eq!(row.sender_card, body.sender_card, "the row keeps what went out");
    let again = b.rebuild_welcome_envelope(&row, NOW + 10_000).unwrap();
    let again_body = MessageEnvelopeBody::decode(again.body_bytes.as_slice()).unwrap();
    assert_eq!(again_body.sender_card, body.sender_card);
    assert_eq!(again_body.mls_payload, body.mls_payload, "the invite itself is unchanged");
    assert_eq!(group_id, row.group_id);
}

#[test]
fn a_peer_who_joins_after_the_invite_was_removed_gets_their_conversation_back() {
    // Spec §5 (ruling B3): the removed invite leaves the group, so the
    // peer can still join; their first message rebuilds the row.
    let (mut a, mut b, group_id, welcome) = pending_pair();
    b.remove_pending_invite(group_id).unwrap();
    a.receive_envelope(&welcome).expect("a joins");
    let (_seq, env, _t) = a.send_message(group_id, b"yo, late").expect("a sends");

    let events = b.receive_envelope(&env).expect("b receives");

    assert!(matches!(
        events.as_slice(),
        [ChatEvent::MessageNew { inbound: true, .. }]
    ));
    let row = b.store().chat_get_conversation(group_id).unwrap().expect("row rebuilt");
    assert_eq!(row.kind, "dm");
    assert!(!row.pending_peer);
    assert_eq!(row.display_name, None);
    assert_eq!(row.peer_user_id, Some(a.user_id()));
    assert_eq!(b.timeline(group_id).unwrap().len(), 1);
    assert_eq!(b.take_pending_envelopes().len(), 2, "acked, then the profile request");
}

#[test]
fn a_restored_row_for_a_three_member_group_is_a_group() {
    // Spec §5: the restored kind follows the member count — two or
    // fewer are a dm (covered above), more are a group, with no
    // display name to guess.
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let mut c = fresh_core(23);
    let route_ids = ocn_core::route::derive_route(&GROUP, &[8u8; 32], &a.identity.root.public_key());
    let sa = OcnSigner::new(&a.identity.device);
    let cred_a = OcnSigner::credential(&a.identity.root.user_id(), &a.identity.device);
    a.mls
        .create_group(&sa, &cred_a, GROUP, route_ids.route_id, [8u8; 32])
        .expect("create");
    let sc = OcnSigner::new(&c.identity.device);
    let cred_c = OcnSigner::credential(&c.identity.root.user_id(), &c.identity.device);
    let prepared = c.mls.prepare_key_package(&sc, &cred_c).expect("prepare");
    let pack = a
        .mls
        .invite(&sa, GROUP, &prepared.key_package, &ticket_for(&a.identity.root, &c.identity, &route_ids))
        .expect("invite");
    let welcome = welcome_envelope(&a.identity, &route_ids, pack);
    let handled = c
        .mls
        .handle_envelope(&welcome, &a.identity.device.public_key())
        .expect("c joins");
    assert!(matches!(handled, Handled::JoinCompleted { .. }));
    let info = a.mls.export_group_info_bytes(&sa, GROUP).expect("export");
    let card = crate::card::build_group_invite_card(&info, &ticket_for(&a.identity.root, &b.identity, &route_ids));
    let (_commit, group_id) = b.join_group_from_qr(&card.encode()).expect("join");
    // Drop the row the join created so the restore path runs for real.
    b.store().chat_discard_pending_invite(group_id).expect("discard");

    b.restore_conversation_row(group_id).expect("restore");

    let row = b.store().chat_get_conversation(group_id).unwrap().expect("row rebuilt");
    assert_eq!(row.kind, "group");
    assert_eq!(row.display_name, None);
    assert!(!row.pending_peer);
}

#[test]
fn add_contact_from_qr_creates_pending_dm_and_welcome_flows_back() {
    // A shows a QR card (with a real pre-generated KeyPackage); B scans.
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a
        .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
        .expect("card");
    let bytes = card.encode();
    let v = crate::card::verify_identity_card(&bytes, NOW).expect("verify chain");
    assert_eq!(v.user_id, a.identity.root.user_id());
    let (applied, welcome, targets) = b
        .add_contact_from_qr(&bytes, NOW, [4u8; 32], [5u8; 32])
        .expect("add contact");
    assert!(matches!(applied, AppliedContact::Invited { group_id } if group_id == [4u8; 32]));
    assert_eq!(
        targets.0,
        vec!["/ip4/127.0.0.1/udp/9000/quic-v1".to_string()]
    );
    // B lands a pending dm row.
    let row = b.mls.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
    assert_eq!(row.kind, "dm");
    assert!(row.pending_peer);
    // The welcome flows back through "the relay" to A: both sides now
    // share the group at the same epoch with the same authenticator.
    a.receive_envelope(&welcome).expect("a joins");
    assert_eq!(
        a.mls.epoch([4u8; 32]).expect("epoch"),
        b.mls.epoch([4u8; 32]).expect("epoch")
    );
    assert_eq!(
        a.mls.epoch_authenticator([4u8; 32]).unwrap(),
        b.mls.epoch_authenticator([4u8; 32]).unwrap()
    );
    // pending_peer clears on the peer's first inbound message.
    let (_seq, env, _t) = a.send_message([4u8; 32], b"yo").expect("a sends");
    let _ = b.receive_envelope(&env).expect("b receives");
    let row = b.mls.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
    assert!(!row.pending_peer, "cleared on first peer activity");
}

#[test]
fn forged_identity_card_is_rejected() {
    let mut a = fresh_core(21);
    let card = a.legacy_identity_card(&[]).expect("card");
    let mut bytes = card.encode();
    // Flip a byte in the trailing signature field: the whole tampered
    // encoding must be rejected.
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    let mut b = fresh_core(22);
    assert!(b.add_contact_from_qr(&bytes, NOW, [4u8; 32], [5u8; 32]).is_err());
    // No group or conversation may land from a forged card.
    assert!(b.mls.store().chat_get_conversation([4u8; 32]).unwrap().is_none());
}

// ---- One conversation per contact (acceptance 2026-11-29): scanning
// ---- the same card twice used to give a second contact and a second
// ---- chat. The gate sits in add_contact_from_qr, before any row.

#[test]
fn adding_own_card_is_refused_and_writes_nothing() {
    let mut a = fresh_core(21);
    let card = a.legacy_identity_card(&[]).expect("card");
    let err = a
        .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
        .expect_err("own card");
    assert!(matches!(err, ChatError::CannotAddSelf));
    assert!(a.store().chat_list_conversations().unwrap().is_empty());
    assert!(a.store().chat_list_pending_invites().unwrap().is_empty());
}

#[test]
fn scanning_a_card_twice_is_still_one_invite() {
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&[]).expect("card");
    let (_applied, _welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
        .expect("first add");
    let err = b
        .add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [7u8; 32])
        .expect_err("the same card again");
    assert!(
        matches!(err, ChatError::InviteAlreadyPending { group_id } if group_id == [4u8; 32]),
        "names the waiting invite: {err:?}"
    );
    assert!(b.store().chat_get_conversation([6u8; 32]).unwrap().is_none(), "no second conversation");
    assert_eq!(b.store().chat_list_pending_invites().unwrap().len(), 1, "one invite");
}

#[test]
fn adding_an_established_contact_again_answers_the_existing_chat() {
    // a is the issuer of GROUP: its ticket never reads as expired, so
    // the chat stands and the second add is refused with its id.
    let (mut a, mut b, _ua, _ub) = established_pair();
    assert!(a.anchors_route(GROUP).unwrap(), "the premise: a issues the tickets");
    let card = b.legacy_identity_card(&[]).expect("card");
    // The chat was taken off the list earlier: the refusal puts it back.
    a.store().chat_set_hidden(GROUP, true).unwrap();
    let err = a
        .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
        .expect_err("already a contact");
    assert!(matches!(err, ChatError::AlreadyContact { group_id } if group_id == GROUP), "{err:?}");
    assert!(!a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "back on the list");
    assert!(a.store().chat_get_conversation([4u8; 32]).unwrap().is_none(), "nothing new");
    assert!(a.store().chat_list_pending_invites().unwrap().is_empty());
}

#[test]
fn an_expired_pending_invite_gives_way_to_the_new_one() {
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&[]).expect("card");
    let (_applied, _welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
        .expect("first add");
    // The first invite is past its 72 hours.
    let row = b.store().chat_list_pending_invites().unwrap().remove(0);
    b.store()
        .chat_upsert_pending_invite(&ChatPendingInviteRow {
            created_at_ms: NOW - INVITE_TTL_MS - 1,
            ..row
        })
        .unwrap();
    let (_applied, _welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [7u8; 32])
        .expect("a fresh invite replaces the expired one");
    let pending = b.store().chat_list_pending_invites().unwrap();
    assert!(matches!(pending.as_slice(), [row] if row.group_id == [6u8; 32]), "only the new invite");
    assert!(
        b.store().chat_get_conversation([4u8; 32]).unwrap().is_none(),
        "the expired conversation went with it"
    );
    assert!(b.store().chat_get_conversation([6u8; 32]).unwrap().unwrap().pending_peer);
}

#[test]
fn an_expired_chat_gives_way_to_a_new_invite_and_leaves_the_list() {
    // b is not the issuer of GROUP and its ticket ran out (V1.1-C):
    // exchanging cards again is the only way back, and the dead chat
    // goes off the list instead of standing next to the new one.
    let (mut a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() - 1);
    assert!(b.ticket_expired(GROUP, b.now()));
    let card = a.legacy_identity_card(&[]).expect("card");
    let (_applied, _welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), NOW, GROUP_B, [7u8; 32])
        .expect("a new invite");
    assert!(
        b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
        "the expired chat is off the list"
    );
    let row = b.store().chat_get_conversation(GROUP_B).unwrap().unwrap();
    assert!(!row.hidden && row.pending_peer && row.peer_user_id == Some(a.user_id()));
}

#[test]
fn joining_a_second_chat_with_the_same_contact_hides_the_first() {
    // The joiner's half of the same rule: the peer whose ticket ran
    // out invites again; accepting lists the new chat and takes the
    // old one off the list.
    let (mut a, mut b, _ua, ub) = established_pair();
    // Load-bearing: without a cached ticket the gate would answer
    // `AlreadyContact` (no ticket never reads as expired) and the
    // second invite would be refused.
    arm(&mut b, now_ms() - 1);
    let card = a.legacy_identity_card(&[]).expect("card");
    let (_applied, welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), now_ms(), GROUP_B, [7u8; 32])
        .expect("a new invite");
    let events = a.receive_envelope(&welcome).expect("a request");
    let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else {
        panic!("a request, not a join: {events:?}");
    };
    assert!(!a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "untouched by the request");
    let events = a.accept_invite(sender_device_pk).expect("a accepts");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { group_id } if *group_id == GROUP_B)));
    assert!(
        a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
        "the first chat is off the list"
    );
    let row = a.store().chat_get_conversation(GROUP_B).unwrap().unwrap();
    assert!(
        !row.hidden && !row.pending_peer && row.kind == "dm" && row.peer_user_id == Some(ub),
        "the new chat is the listed one: {row:?}"
    );
}

#[test]
fn the_peer_accepting_the_new_invite_takes_the_old_chat_off_the_list_again() {
    // Final review: until the peer accepts, the old chat is the only
    // one standing, so a message on it lists it again (spec
    // 2026-11-28 §5.2). The acceptance is the inviter's cue that the
    // new chat is the one — the joiner's half hides the old chat at
    // the same moment.
    let (mut a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() - 1);
    let card = a.legacy_identity_card(&[]).expect("card");
    let (_applied, welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), now_ms(), GROUP_B, [7u8; 32])
        .expect("a new invite");
    assert!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden);
    // The peer writes on the old chat first: it comes back.
    let (_seq, envelope, _ticket) = a.send_message(GROUP, b"still here").expect("a sends");
    b.receive_envelope(&envelope).expect("b receives");
    assert!(
        !b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
        "back with the message"
    );
    // The peer accepts the new invite.
    let events = a.receive_envelope(&welcome).expect("a request");
    let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else {
        panic!("a request, not a join: {events:?}");
    };
    a.accept_invite(sender_device_pk).expect("a accepts");
    for envelope in a.take_pending_envelopes() {
        b.receive_envelope(&envelope).expect("b receives");
    }
    assert!(
        b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
        "the old chat is off the list again"
    );
    let row = b.store().chat_get_conversation(GROUP_B).unwrap().unwrap();
    assert!(!row.hidden && !row.pending_peer, "the new chat is the one: {row:?}");
}

#[test]
fn a_message_on_the_hidden_old_chat_makes_it_the_one_again() {
    // Final review, second round: a hidden DM is never left holding
    // messages nobody sees. The chat the contact writes on is the
    // one: it comes back, and their other DM leaves the list in its
    // place (the "newest wins" guard hid the old chat for good and
    // split two sides that each listed the other's chat).
    let (mut a, mut b, ua, _ub) = established_pair();
    seed_row_at(&b, GROUP_B, false, Some(ua), NOW + 60_000);
    b.store().chat_set_hidden(GROUP, true).unwrap();
    let listed = |core: &ChatCore| -> Vec<[u8; 32]> {
        core.store()
            .chat_list_conversations()
            .unwrap()
            .iter()
            .filter(|row| !row.hidden)
            .map(|row| row.group_id)
            .collect()
    };
    let events = b
        .receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"old chat").encode()))
        .expect("lands");
    assert!(
        matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]),
        "the message lands: {events:?}"
    );
    assert_eq!(listed(&b), vec![GROUP], "the old chat is the one, the newer one is off the list");
    assert_eq!(b.timeline(GROUP).unwrap().len(), 1);
    // Same with an invite of ours to the contact still waiting: the
    // contact is on the old chat, so the invite goes.
    seed_row_at(&b, GROUP_B, true, Some(ua), NOW + 120_000);
    b.store().chat_set_hidden(GROUP, true).unwrap();
    b.receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"still here").encode()))
        .expect("lands");
    assert_eq!(listed(&b), vec![GROUP]);
    assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "the waiting invite went with its row");
}

#[test]
fn accepting_a_welcome_request_while_our_own_invite_stands_discards_the_own_invite() {
    // One chat per contact, joiner side: their Welcome lands as a
    // request first (§7.6 step 3 — no invite of ours stands yet), we
    // then scan their card, and then we accept the request. The side
    // that answers holds one standing chat and one invite of its own
    // to the same contact, which would keep resending: `finish_join`
    // supersedes it — the invite goes, with its row. (A cross invite
    // that arrives while our own invite already stands breaks on the
    // user id instead: an_old_card_cross_invite_converges_the_same_way.)
    let mut a = fresh_core(21);
    a.set_invite_policy(InvitePolicy::Manual);
    let mut b = fresh_core(22);
    let card_a = a.legacy_identity_card(&[]).expect("card");
    let (_applied, welcome, _targets) = b
        .add_contact_from_qr(&card_a.encode(), NOW, [6u8; 32], [7u8; 32])
        .expect("b invites a");
    let [ChatEvent::InviteReceived { sender_device_pk }] = a.receive_envelope(&welcome).expect("a request")[..]
    else {
        panic!("a request, not a join");
    };
    let card_b = b.legacy_identity_card(&[]).expect("card");
    let (_applied, _welcome, _targets) = a
        .add_contact_from_qr(&card_b.encode(), NOW, [4u8; 32], [5u8; 32])
        .expect("a invites b");
    assert_eq!(a.store().chat_list_pending_invites().unwrap().len(), 1, "our own invite stands");
    a.accept_invite(sender_device_pk).expect("a accepts the request");
    assert!(
        a.store().chat_list_pending_invites().unwrap().is_empty(),
        "a's own invite to b is gone"
    );
    assert!(
        a.store().chat_get_conversation([4u8; 32]).unwrap().is_none(),
        "with its conversation row"
    );
    let row = a.store().chat_get_conversation([6u8; 32]).unwrap().unwrap();
    assert!(
        !row.hidden && !row.pending_peer && row.peer_user_id == Some(b.user_id()),
        "the accepted chat is the one: {row:?}"
    );
}

#[test]
fn a_late_accept_of_an_expired_invite_supersedes_the_new_one() {
    // Final review: the invite went past its TTL and was replaced, and
    // the peer then answers the old one anyway (their request sat
    // unanswered). That acceptance stands a chat, so the newer invite
    // to the same contact is refused like a repeat add.
    let mut a = fresh_core(21);
    a.set_invite_policy(InvitePolicy::Manual);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&[]).expect("card");
    let (_applied, old_welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
        .expect("first add");
    let row = b.store().chat_list_pending_invites().unwrap().remove(0);
    b.store()
        .chat_upsert_pending_invite(&ChatPendingInviteRow {
            created_at_ms: NOW - INVITE_TTL_MS - 1,
            ..row
        })
        .unwrap();
    let (_applied, _welcome, _targets) = b
        .add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [7u8; 32])
        .expect("second add");
    let events = a.receive_envelope(&old_welcome).expect("a request");
    let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else {
        panic!("a request, not a join: {events:?}");
    };
    a.accept_invite(sender_device_pk).expect("a accepts the old invite");
    for envelope in a.take_pending_envelopes() {
        b.receive_envelope(&envelope).expect("b receives");
    }
    assert!(
        b.store().chat_list_pending_invites().unwrap().is_empty(),
        "the second invite went with the first being accepted"
    );
    assert!(b.store().chat_get_conversation([6u8; 32]).unwrap().is_none());
    let row = b.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
    assert!(
        !row.hidden && !row.pending_peer && row.peer_user_id == Some(a.user_id()),
        "the accepted chat is back on the list: {row:?}"
    );
}

#[test]
fn dedupe_dms_keeps_one_chat_per_contact() {
    // Stores from before the gate hold two chats for one contact. A
    // standing chat wins over a newer invite (what the gate answers);
    // of two standing chats the newest stands.
    let (mut a, _b, _ua, ub) = established_pair();
    let newer = |pending_peer: bool| ChatConversationRow {
        group_id: GROUP_B,
        kind: "dm".into(),
        display_name: None,
        note: None,
        pending_peer,
        created_at_ms: NOW + 60_000,
        peer_user_id: Some(ub),
        local_avatar: None,
        local_avatar_mime: None,
        local_avatar_updated_at_ms: None,
        hidden: false,
    };
    a.store().chat_upsert_conversation(&newer(true)).expect("the newer invite");
    assert_eq!(a.dedupe_dms().unwrap(), 1, "one row changed");
    assert!(
        a.store().chat_get_conversation(GROUP_B).unwrap().is_none(),
        "the newer invite is refused like a repeat add"
    );
    assert!(!a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden);
    a.store().chat_upsert_conversation(&newer(false)).expect("the newer chat");
    assert_eq!(a.dedupe_dms().unwrap(), 1, "one row changed");
    assert!(
        a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
        "the older chat is off the list"
    );
    assert!(!a.store().chat_get_conversation(GROUP_B).unwrap().unwrap().hidden);
    assert_eq!(a.dedupe_dms().unwrap(), 0, "nothing left to change");
}

#[test]
fn dedupe_dms_lets_a_newer_invite_replace_an_expired_chat() {
    // The pre-gate form of an expired ticket (V1.1-C): the chat was
    // exchanged for a new invite, and both stayed on the list.
    let (_a, mut b, ua, _ub) = established_pair();
    arm(&mut b, now_ms() - 1);
    assert!(b.ticket_expired(GROUP, now_ms()));
    seed_row_at(&b, GROUP_B, true, Some(ua), NOW + 60_000);
    assert_eq!(b.dedupe_dms().unwrap(), 1, "one row changed");
    assert!(
        b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
        "the expired chat is off the list"
    );
    let row = b.store().chat_get_conversation(GROUP_B).unwrap().unwrap();
    assert!(!row.hidden && row.pending_peer, "the newer invite stays: {row:?}");
}

#[test]
fn dedupe_dms_keeps_the_answered_chat_over_an_older_invite() {
    // Two scans before the gate, the peer answered the second, and
    // this side's ticket ran out since: the chat with the conversation
    // stays, the invite the peer never answered goes.
    let (_a, mut b, ua, _ub) = established_pair();
    arm(&mut b, now_ms() - 1);
    seed_row_at(&b, GROUP_B, true, Some(ua), NOW - 60_000);
    assert_eq!(b.dedupe_dms().unwrap(), 1, "one row changed");
    assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "the older invite goes");
    assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "the chat stays");
}

#[test]
fn dedupe_dms_discards_an_invite_past_its_ttl_whatever_else_stands() {
    // The gate discards an invite past its TTL on a repeat add; the
    // one-off reads the same clock (the pending-invite row's) and
    // never keeps such an invite over a chat.
    let (_a, mut b, ua, _ub) = established_pair();
    arm(&mut b, now_ms() - 1);
    seed_row_at(&b, GROUP_B, true, Some(ua), now_ms() + 60_000);
    b.store()
        .chat_upsert_pending_invite(&ChatPendingInviteRow {
            group_id: GROUP_B,
            invite_route_id: [9u8; 32],
            peer_user_id: ua,
            mls_payload: Vec::new(),
            invite_ticket: Vec::new(),
            created_at_ms: now_ms() - INVITE_TTL_MS - 1,
            sender_card: Vec::new(),
        })
        .unwrap();
    assert_eq!(b.dedupe_dms().unwrap(), 1, "one row changed");
    assert!(b.store().chat_list_pending_invites().unwrap().is_empty(), "the stale invite goes");
    assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "with its row");
    assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "the chat stays");
}

#[tokio::test]
async fn open_dedupes_the_chats_of_one_contact() {
    // The one-off runs at open, after the peer backfill it reads.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("store.db");
    let config = ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false };
    let (chat, mnemonic) = ChatService::open(None, config, &db).await.unwrap();
    let phrase = mnemonic.unwrap().to_string();
    let peer = [9u8; 32];
    for (group_id, created_at_ms) in [([4u8; 32], 1_000u64), ([6u8; 32], 2_000u64)] {
        chat.core()
            .store()
            .chat_upsert_conversation(&ChatConversationRow {
                group_id,
                kind: "dm".into(),
                display_name: None,
                note: None,
                pending_peer: false,
                created_at_ms,
                peer_user_id: Some(peer),
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();
    }
    drop(chat);
    let (chat, _mnemonic) = ChatService::open(
        Some(phrase),
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &db,
    ).await.unwrap();
    let listed: Vec<[u8; 32]> = chat
        .core()
        .store()
        .chat_list_conversations()
        .unwrap()
        .iter()
        .filter(|row| !row.hidden)
        .map(|row| row.group_id)
        .collect();
    assert_eq!(listed, vec![[6u8; 32]], "one chat per contact after open");
}
