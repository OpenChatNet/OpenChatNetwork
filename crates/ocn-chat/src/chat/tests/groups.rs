//! Deleted contacts, creating a group, join requests, removal and leaving.
use super::support::*;
use super::*;

#[test]
fn a_non_issuer_with_a_valid_ticket_is_already_a_contact() {
    // The other side of the expiry split: a cached ticket inside its
    // validity keeps the chat standing for a non-issuer too.
    let (mut a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() + 200 * DAY);
    assert!(b.effective_ticket(GROUP).unwrap().is_some());
    assert!(!b.anchors_route(GROUP).unwrap());
    let card = a.legacy_identity_card(&[]).expect("card");
    let err = b
        .add_contact_from_qr(&card.encode(), NOW, GROUP_B, [7u8; 32])
        .expect_err("already a contact");
    assert!(matches!(err, ChatError::AlreadyContact { group_id } if group_id == GROUP), "{err:?}");
    assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "nothing new");
}

#[test]
fn join_group_from_qr_external_join_converges() {
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let mut c = fresh_core(23);
    let route_ids = ocn_core::route::derive_route(&GROUP, &[8u8; 32], &a.identity.root.public_key());
    // A creates the group and invites C first (non-singleton tree),
    // mirroring the mls.rs four_member_group path for the first member.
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
    // A exports GroupInfo + mints B's admission ticket into the card.
    let info = a.mls.export_group_info_bytes(&sa, GROUP).expect("export");
    let card = crate::card::build_group_invite_card(&info, &ticket_for(&a.identity.root, &b.identity, &route_ids));
    let (commit, group_id) = b.join_group_from_qr(&card.encode()).expect("join");
    assert_eq!(group_id, GROUP);
    // The commit envelope flows back to A and C.
    let _ = a.receive_envelope(&commit).expect("a applies");
    let _ = c.receive_envelope(&commit).expect("c applies");
    let row = b.mls.store().chat_get_conversation(group_id).unwrap().unwrap();
    assert_eq!(row.kind, "group");
    assert!(!row.pending_peer);
    // Three-way convergence: same epoch, byte-equal authenticators.
    let ea = a.mls.epoch(group_id).expect("epoch");
    assert_eq!(ea, b.mls.epoch(group_id).expect("epoch"));
    assert_eq!(ea, c.mls.epoch(group_id).expect("epoch"));
    let auth = a.mls.epoch_authenticator(group_id).unwrap();
    assert_eq!(auth, b.mls.epoch_authenticator(group_id).unwrap());
    assert_eq!(auth, c.mls.epoch_authenticator(group_id).unwrap());
}

#[test]
fn deleting_a_contact_removes_every_chat_of_that_person() {
    let (mut a, _b, _ua, ub) = established_pair();
    let uc = [0x44u8; 32];
    // The same person twice more: an older hidden DM, and an invite
    // of ours still waiting; and a second contact that must survive.
    seed_row_at(&a, GROUP_B, false, Some(ub), NOW - 60_000);
    a.store().chat_set_hidden(GROUP_B, true).unwrap();
    seed_row(&a, GROUP_C, "dm", true, Some(ub));
    seed_row(&a, [0x48; 32], "dm", false, Some(uc));
    a.send_message(GROUP, b"hi").expect("send");
    let history = a.store().chat_list_outbound(GROUP).unwrap().len() as u64;
    a.store()
        .chat_put_profile_if_absent(&ChatProfileRow {
            user_id: ub,
            nickname: "Bea".into(),
            avatar: None,
            avatar_mime: None,
            updated_at_ms: NOW,
            received_at_ms: NOW,
        })
        .unwrap();
    a.store().chat_upsert_invite_request(&waiting_request([0x52; 32], ub)).unwrap();
    a.store().chat_upsert_invite_request(&waiting_request([0x50; 32], uc)).unwrap();

    let gone = a.delete_contact(GROUP).expect("delete");
    assert_eq!(gone.conversations, 3, "every chat of that person");
    assert_eq!(gone.messages, history);
    assert!(history >= 1, "the premise: there was a message");
    for group in [GROUP, GROUP_B, GROUP_C] {
        assert!(a.store().chat_get_conversation(group).unwrap().is_none(), "{group:?}");
    }
    assert!(a.store().chat_list_outbound(GROUP).unwrap().is_empty(), "the history went");
    assert!(
        matches!(a.store().chat_get_conversation([0x48; 32]).unwrap(), Some(row) if !row.hidden && row.peer_user_id == Some(uc)),
        "the other contact stays"
    );
    assert!(a.store().chat_get_profile(ub).unwrap().is_none(), "their profile went");
    assert!(a.is_deleted_contact(ub).unwrap());
    assert!(!a.is_deleted_contact(uc).unwrap());
    assert!(
        matches!(a.list_invite_requests().unwrap().as_slice(), [row] if row.inviter_user_id == uc),
        "their waiting request went; the other one stays"
    );
}

#[test]
fn a_deleted_contacts_message_is_dropped_silently() {
    let (mut a, mut b, ua, _ub) = established_pair();
    let (_seq, first, _t) = a.send_message(GROUP, b"hi").expect("send");
    assert!(b.receive_envelope(&first).expect("lands").iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })));
    b.take_pending_envelopes();
    b.delete_contact(GROUP).expect("delete");

    let (_seq, again, _t) = a.send_message(GROUP, b"again").expect("send");
    let events = b.receive_envelope(&again).expect("no error");
    assert!(events.is_empty(), "no event: {events:?}");
    assert!(b.store().chat_get_conversation(GROUP).unwrap().is_none(), "no row comes back");
    assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty(), "nothing stored");
    assert!(b.take_pending_envelopes().is_empty(), "no ack goes back");
    assert!(b.is_deleted_contact(ua).unwrap());
}

#[test]
fn a_late_acceptance_of_the_deleted_invite_is_dropped_too() {
    let (mut a, mut b, _ua, ub) = established_pair();
    a.delete_contact(GROUP).expect("a deletes b");
    // b still holds the Welcome and accepts it after all.
    b.queue_invite_accepted(GROUP).expect("queued");
    let notice = b.take_pending_envelopes().remove(0);
    let events = a.receive_envelope(&notice).expect("no error");
    assert!(events.is_empty(), "{events:?}");
    assert!(a.store().chat_get_conversation(GROUP).unwrap().is_none(), "the contact does not come back");
    assert!(a.is_deleted_contact(ub).unwrap());
}

#[test]
fn adding_their_card_again_rebuilds_the_link() {
    let (mut a, mut b, _ua, ub) = established_pair();
    a.delete_contact(GROUP).expect("delete");
    assert!(a.is_deleted_contact(ub).unwrap());
    let card = b.legacy_identity_card(&[]).expect("card");
    let (_applied, _welcome, _targets) =
        a.add_contact_from_qr(&card.encode(), NOW, GROUP_B, [5u8; 32]).expect("a fresh invite");
    assert!(!a.is_deleted_contact(ub).unwrap(), "the new invite clears the tombstone");
    assert!(matches!(a.store().chat_get_conversation(GROUP_B).unwrap(), Some(row) if row.pending_peer));
}

#[test]
fn accepting_a_new_invite_from_a_deleted_contact_rebuilds_the_link() {
    let (mut a, mut b, _ua, ub) = established_pair();
    // Both sides deleted each other, so b's new invite passes its gate.
    a.delete_contact(GROUP).expect("a deletes b");
    b.delete_contact(GROUP).expect("b deletes a");
    let card_a = a.legacy_identity_card(&[]).expect("card");
    let (_applied, welcome, _targets) =
        b.add_contact_from_qr(&card_a.encode(), NOW, GROUP_B, [5u8; 32]).expect("b invites a again");
    // Manual policy on a (ChatCore::new): the request waits for the user.
    let events = a.receive_envelope(&welcome).expect("a request");
    let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else {
        panic!("a request, not a join: {events:?}");
    };
    assert!(a.is_deleted_contact(ub).unwrap(), "the request alone changes nothing");
    a.accept_invite(sender_device_pk).expect("a accepts");
    assert!(!a.is_deleted_contact(ub).unwrap(), "the acceptance clears the tombstone");

    let (_seq, env, _t) = b.send_message(GROUP_B, b"new chat").expect("send");
    let events = a.receive_envelope(&env).expect("receive");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })), "{events:?}");
}

#[test]
fn a_readded_contact_acceptance_and_message_land_on_the_new_chat() {
    // The desktop side of "delete, then add their fresh card": the
    // acceptance flips the invite to established and the contact's
    // first message lands on the new chat (2026-11-29, real-machine
    // report "the probe writes, the desktop hears nothing").
    let (mut a, mut b, _ua, _ub) = established_pair();
    a.delete_contact(GROUP).expect("a deletes b");
    let card = b.legacy_identity_card(&[]).expect("fresh card");
    let (_applied, welcome, _targets) =
        a.add_contact_from_qr(&card.encode(), NOW, GROUP_B, [5u8; 32]).expect("re-add");
    let events = b.receive_envelope(&welcome).expect("request");
    let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else { panic!("{events:?}") };
    b.accept_invite(sender_device_pk).expect("b accepts");
    let ia = b.take_pending_envelopes().remove(0);
    let events = a.receive_envelope(&ia).expect("ia");
    assert!(matches!(events.as_slice(), [ChatEvent::InviteAccepted { .. }]), "{events:?}");
    let row = a.store().chat_get_conversation(GROUP_B).unwrap().expect("the chat");
    assert!(!row.pending_peer && !row.hidden, "{row:?}");

    let (_seq, env, _t) = b.send_message(GROUP_B, b"probe says").expect("b sends");
    let events = a.receive_envelope(&env).expect("a receives");
    assert!(
        matches!(events.as_slice(), [ChatEvent::MessageNew { group_id, inbound: true, .. }] if *group_id == GROUP_B),
        "{events:?}"
    );
    let history = a.store().chat_list_outbound(GROUP_B).unwrap();
    assert_eq!(
        history.iter().map(|r| (r.kind, r.sender_device_pk.is_some())).collect::<Vec<_>>(),
        vec![(CHAT_ROW_KIND_INVITE_ACCEPTED, true), (CHAT_ROW_KIND_CHAT, true)]
    );
}

#[test]
fn a_card_whose_invite_was_accepted_is_refused_the_second_time() {
    // The real-machine report: delete the contact, scan their old card
    // again, the invite goes out and the probe answers NotActive.
    let (mut a, _b, card) = accepted_invite(31, 32);
    a.delete_contact(GROUP).expect("a deletes b");
    let again = a.add_contact_from_qr(&card.encode(), now_ms(), GROUP_B, [5u8; 32]);
    assert!(matches!(again, Err(ChatError::CardUsed { group_id }) if group_id == GROUP), "{:?}", again.err());
    assert!(a.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "a refusal writes no chat");
    assert!(a.store().chat_list_pending_invites().unwrap().is_empty(), "and sends no invite");
    assert!(!a.store().mls_list_conversations().unwrap().iter().any(|r| r.group_id == GROUP_B), "no group either");
}

#[test]
fn a_card_whose_invite_was_never_answered_can_be_used_again() {
    // Removed before b answered: their side never spent the KeyPackage,
    // so the same card may carry the new invite, and b can still join.
    let (mut a, mut b, card) = unanswered_invite(41, 42);
    a.delete_contact(GROUP).expect("a removes the invite");
    let (_applied, welcome, _t) =
        a.add_contact_from_qr(&card.0.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("the same card again");
    let events = b.receive_envelope(&welcome).expect("b joins on the second welcome");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { group_id } if *group_id == GROUP_B)), "{events:?}");
}

#[test]
fn a_spent_card_is_refused_for_three_days() {
    let marked_after = now_ms();
    let (mut a, _b, card) = accepted_invite(51, 52);
    a.delete_contact(GROUP).expect("a deletes b");
    // The record was marked somewhere after `marked_after`; three days
    // less a millisecond from then is inside the window for sure, a
    // minute past it is outside for sure.
    let again = a.add_contact_from_qr(&card.encode(), marked_after + 3 * DAY - 1, GROUP_B, [5u8; 32]);
    assert!(matches!(again, Err(ChatError::CardUsed { .. })), "still inside the window: {:?}", again.err());
    let (_applied, _welcome, _t) =
        a.add_contact_from_qr(&card.encode(), marked_after + 3 * DAY + 60_000, GROUP_B, [5u8; 32]).expect("aged out");
}

#[test]
fn a_group_chat_with_a_deleted_contact_still_lands() {
    // Three members, the way join_group_from_qr_external_join_converges
    // builds it: a, c, then b through the external join.
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let mut c = fresh_core(23);
    let route_ids = ocn_core::route::derive_route(&GROUP, &[8u8; 32], &a.identity.root.public_key());
    let credential = |core: &ChatCore| OcnSigner::credential(&core.identity.root.user_id(), &core.identity.device);
    let sa = OcnSigner::new(&a.identity.device);
    a.mls.create_group(&sa, &credential(&a), GROUP, route_ids.route_id, [8u8; 32]).expect("create");
    let prepared = c.mls.prepare_key_package(&OcnSigner::new(&c.identity.device), &credential(&c)).expect("prepare");
    let pack = a
        .mls
        .invite(&sa, GROUP, &prepared.key_package, &ticket_for(&a.identity.root, &c.identity, &route_ids))
        .expect("invite");
    let welcome = welcome_envelope(&a.identity, &route_ids, pack);
    assert!(matches!(
        c.mls.handle_envelope(&welcome, &a.identity.device.public_key()).expect("c joins"),
        Handled::JoinCompleted { .. }
    ));
    let info = a.mls.export_group_info_bytes(&sa, GROUP).expect("export");
    let card = crate::card::build_group_invite_card(&info, &ticket_for(&a.identity.root, &b.identity, &route_ids));
    let (commit, _group) = b.join_group_from_qr(&card.encode()).expect("b joins");
    let _ = a.receive_envelope(&commit).expect("a applies");
    let _ = c.receive_envelope(&commit).expect("c applies");
    a.mls
        .set_route_ticket(GROUP, ticket_for(&a.identity.root, &a.identity, &route_ids))
        .expect("own ticket");
    // b deletes a as a contact, over a DM that is theirs alone.
    let ua = a.user_id();
    seed_row(&b, GROUP_B, "dm", false, Some(ua));
    b.delete_contact(GROUP_B).expect("delete");
    assert!(b.is_deleted_contact(ua).unwrap());

    let env = seal_from(&mut a, &ChatPayload::chat(b"in the group").encode());
    let events = b.receive_envelope(&env).expect("receive");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })), "{events:?}");
    assert_eq!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().kind, "group");
}

#[test]
fn deleting_what_is_not_a_contact_is_refused() {
    let (mut a, _b, _ua, _ub) = established_pair();
    assert!(matches!(a.delete_contact([6u8; 32]), Err(ChatError::NotFound)), "no such chat");
    seed_row(&a, GROUP_B, "group", false, None);
    assert!(matches!(a.delete_contact(GROUP_B), Err(ChatError::NotADm)), "a group has no contact to delete");
    assert!(a.store().chat_get_conversation(GROUP_B).unwrap().is_some());
}

#[test]
fn create_group_sends_an_invite_card_over_each_dm() {
    let (mut a, contacts, ua, ids, dms) = owner_with_contacts(&[21, 22]);
    let (group_id, events) = a.create_group("Plans", &ids, NOW).expect("create");
    assert_eq!(events.iter().filter(|e| matches!(e, ChatEvent::MessageNew { inbound: false, .. })).count(), 2, "one outbound card per member");
    for (dm, (card_dm, seq)) in dms.iter().zip(events.iter().filter_map(|e| match e {
        ChatEvent::MessageNew { group_id, local_seq, inbound: false } => Some((*group_id, *local_seq)),
        _ => None,
    })) {
        assert_eq!(card_dm, *dm, "the card sits on the member's DM");
        let own = a.timeline(*dm).expect("timeline").into_iter().find(|r| r.local_seq == seq).expect("own card row");
        assert_eq!(own.kind, CHAT_ROW_KIND_GROUP_INVITE);
        assert!(!own.inbound);
        assert_eq!(own.state, crate::state::STATE_R0, "rides the normal R0-R2 send path");
    }
    assert!(a.store().chat_list_group_invites_by_status(GROUP_INVITE_PENDING).expect("invites").is_empty(), "the owner keeps no invite rows");
    let mut members = contacts;
    for (m, (dm, id)) in members.iter_mut().zip(dms.iter().zip(ids.iter())) {
        let dm = *dm;
        assert_eq!(queued_for(&mut a, dm), 1, "the card is the only envelope on this DM");
        let received_at = m.now();
        let card = deliver_dm(&mut a, m, dm);
        let seq = card.iter().find_map(|e| match e { ChatEvent::MessageNew { local_seq, inbound: true, .. } => Some(*local_seq), _ => None }).expect("the card landed");
        assert!(card.iter().any(|e| matches!(e, ChatEvent::GroupInviteChanged { dm_group_id, target_group_id } if *dm_group_id == dm && *target_group_id == group_id)));
        let row = m.timeline(dm).expect("timeline").into_iter().find(|r| r.local_seq == seq).expect("card row");
        assert_eq!(row.kind, CHAT_ROW_KIND_GROUP_INVITE);
        let body = GroupInviteRowBody::decode(row.body.as_slice()).expect("card body");
        assert_eq!(body.target_group_id, group_id.to_vec());
        assert_eq!(body.group_name, "Plans");
        let invite = m.store().chat_get_group_invite(group_id).expect("invite").expect("row");
        assert_eq!(invite.status, GROUP_INVITE_PENDING);
        assert_eq!(invite.dm_group_id, dm);
        assert_eq!(invite.inviter_user_id, ua, "the inviter is the MLS-authenticated sender");
        assert!(invite.received_at_ms >= received_at, "the arrival is stamped with this side's clock");
        assert_eq!(m.invite_status_for(group_id), GROUP_INVITE_PENDING);
        assert_eq!(queued_for(m, dm), 2, "acked like any DM message, plus the first-contact profile pull");
        assert_eq!(id.len(), 32);
        assert!(m.store().chat_get_conversation(group_id).expect("conv").is_none(), "no group row before the join");
    }
}

#[test]
fn invite_to_group_refuses_non_owners_self_and_strangers() {
    let (mut a, members, _group_id, _ua, ids, _dms) = trio();
    // The Welcome-path add commits trio leaves queued ride the group
    // route; only what the refusals below queue may count here.
    let _ = a.take_pending_envelopes();
    let group_id = a.store().chat_list_conversations().expect("rows").into_iter().find(|r| r.kind == "group").expect("group row").group_id;
    assert!(matches!(a.invite_to_group(group_id, a.user_id(), NOW), Err(ChatError::CannotAddSelf)));
    assert!(matches!(a.invite_to_group(group_id, [9u8; 32], NOW), Err(ChatError::NotFound)), "no DM with this user");
    assert!(matches!(a.invite_to_group(group_id, ids[0], NOW), Err(ChatError::AlreadyGroupMember)));
    let mut b = members.into_iter().next().expect("member");
    assert!(matches!(b.invite_to_group(group_id, ids[1], NOW), Err(ChatError::NotGroupOwner)));
    assert_eq!(queued_for(&mut a, group_id), 0);
}

#[test]
fn a_join_request_carries_a_fresh_key_package_and_reshends_every_minute() {
    let (mut a, contacts, _ua, ids, dms) = owner_with_contacts(&[21]);
    let (group_id, _) = a.create_group("Plans", &ids, NOW).expect("create");
    let mut b = contacts.into_iter().next().expect("contact");
    let _ = deliver_dm(&mut a, &mut b, dms[0]);
    let _ = b.take_pending_envelopes();
    let events = b.request_group_join(group_id, NOW).expect("request");
    assert!(matches!(events.as_slice(), [ChatEvent::GroupInviteChanged { dm_group_id, target_group_id }] if *dm_group_id == dms[0] && *target_group_id == group_id));
    let invite = b.store().chat_get_group_invite(group_id).expect("invite").expect("row");
    assert_eq!(invite.status, GROUP_INVITE_REQUESTED);
    assert_eq!(invite.requested_at_ms, NOW);
    assert!(invite.key_package_hash.is_some() && !invite.key_package.is_empty());
    assert_eq!(queued_for(&mut b, dms[0]), 1, "no timeline row, one envelope");
    assert!(b.timeline(dms[0]).expect("timeline").iter().all(|r| r.kind != CHAT_ROW_KIND_CHAT));
    // 59 s later: nothing; at 60 s: the same package again.
    assert!(b.resend_group_join_requests(NOW + 59_999).expect("resend").is_empty());
    assert_eq!(queued_for(&mut b, dms[0]), 1);
    assert!(b.resend_group_join_requests(NOW + 60_000).expect("resend").is_empty(), "a resend is not an event");
    assert_eq!(queued_for(&mut b, dms[0]), 2);
    // Seven days: "unresponsive", the package withdrawn, no more sends.
    let events = b.resend_group_join_requests(NOW + JOIN_REQUEST_GIVE_UP_MS).expect("resend");
    assert!(matches!(events.as_slice(), [ChatEvent::GroupInviteChanged { dm_group_id, target_group_id }] if *dm_group_id == dms[0] && *target_group_id == group_id));
    assert_eq!(b.store().chat_get_group_invite(group_id).expect("invite").expect("row").status, GROUP_INVITE_UNRESPONSIVE);
    assert!(b.resend_group_join_requests(NOW + JOIN_REQUEST_GIVE_UP_MS + JOIN_REQUEST_RETRY_MS).expect("resend").is_empty());
    assert_eq!(queued_for(&mut b, dms[0]), 2);
    // Asking again after that (R15): a fresh package.
    let first = b.store().chat_get_group_invite(group_id).expect("invite").expect("row").key_package_hash;
    let _ = b.request_group_join(group_id, NOW + JOIN_REQUEST_GIVE_UP_MS + 2 * JOIN_REQUEST_RETRY_MS).expect("again");
    let again = b.store().chat_get_group_invite(group_id).expect("invite").expect("row");
    assert_eq!(again.status, GROUP_INVITE_REQUESTED);
    assert_ne!(again.key_package_hash, first, "a fresh KeyPackage each time");
}

#[test]
fn cancelling_stops_the_resend_and_the_package_is_withdrawn() {
    let (mut a, contacts, _ua, ids, dms) = owner_with_contacts(&[21]);
    let (group_id, _) = a.create_group("Plans", &ids, NOW).expect("create");
    let mut b = contacts.into_iter().next().expect("contact");
    let _ = deliver_dm(&mut a, &mut b, dms[0]);
    // The card's ack and the profile pull are not the request's business.
    let _ = b.take_pending_envelopes();
    let _ = b.request_group_join(group_id, NOW).expect("request");
    let hash = b.store().chat_get_group_invite(group_id).expect("invite").expect("row").key_package_hash.expect("hash");
    let events = b.cancel_group_join(group_id, NOW + 1).expect("cancel");
    assert!(matches!(events.as_slice(), [ChatEvent::GroupInviteChanged { dm_group_id, target_group_id }] if *dm_group_id == dms[0] && *target_group_id == group_id));
    assert_eq!(b.store().chat_get_group_invite(group_id).expect("invite").expect("row").status, GROUP_INVITE_DECLINED);
    assert!(b.mls.discard_key_package(hash).is_err(), "withdrawn at cancel: a late Welcome cannot be opened");
    assert!(b.resend_group_join_requests(NOW + 120_000).expect("resend").is_empty());
    assert_eq!(queued_for(&mut b, dms[0]), 1, "only the first request was ever queued");
    // Declining before asking is the same status.
    assert!(matches!(b.cancel_group_join(group_id, NOW), Err(ChatError::NotFound)), "already declined");
}

#[test]
fn the_owner_answers_a_join_request_with_a_welcome_and_the_add_commit() {
    let (a, members, group_id, ua, ids, _dms) = trio();
    let b = &members[0];
    assert_eq!(a.group_members(group_id).expect("members").len(), 3);
    assert_eq!(a.mls.epoch(group_id).expect("epoch"), 2, "two adds on a fresh group: 0 -> 2");
    let (_, claims) = a.effective_ticket(group_id).expect("ticket").expect("ticket");
    assert_eq!(claims.member_user_id, ua.to_vec(), "the owner sends with its own ticket after inviting");
    assert_eq!(claims.issuer_user_id, ua.to_vec());
    assert_eq!(b.group_owner_user_id(group_id).expect("owner"), ua, "the joiner learned the owner from the pack's ticket");
    let invite = b.store().chat_get_group_invite(group_id).expect("invite").expect("row");
    assert_eq!(invite.status, GROUP_INVITE_JOINED);
    assert!(a.store().chat_get_group_request(invite.key_package_hash.expect("hash")).expect("request").is_some(), "the owner remembers who asked");
    let row = b.store().chat_get_conversation(group_id).expect("conv").expect("row");
    assert_eq!(row.kind, "group");
    assert_eq!(row.display_name.as_deref(), Some("Plans"), "the name came with the Welcome");
    assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(0));
    let line = b.timeline(group_id).expect("timeline");
    assert_eq!(line.len(), 2, "joined, then the add commit that named C");
    let body = SystemRowBody::decode(line[0].body.as_slice()).expect("body");
    assert_eq!(body.event, u32::from(SYSTEM_EVENT_JOINED));
    assert_eq!(body.actor_user_id, ids[0].to_vec());
    // The add commit the Welcome did not cover lands later (R17-era
    // handling): B reads it and writes the member_joined line itself.
    let body = SystemRowBody::decode(line[1].body.as_slice()).expect("body");
    assert_eq!(body.event, u32::from(SYSTEM_EVENT_MEMBER_JOINED));
    assert_eq!(body.actor_user_id, ids[1].to_vec());
    assert!(!b.anchors_route(group_id).expect("anchors"), "a member does not anchor the route");
    assert_eq!(b.group_members(group_id).expect("members").len(), 3, "the joiner sees the whole roster");
}

#[test]
fn a_repeated_join_request_gets_the_welcome_again() {
    let (mut a, members, group_id, _ua, ids, dms) = trio();
    let b = &members[0];
    let invite = b.store().chat_get_group_invite(group_id).expect("invite").expect("row");
    let request = GroupJoinRequest { key_package: invite.key_package.clone(), target_group_id: group_id.to_vec() };
    let before = a.group_members(group_id).expect("members").len();
    let _ = a.take_pending_envelopes();
    a.on_group_join_request(dms[0], ids[0], &request).expect("handled");
    assert_eq!(a.group_members(group_id).expect("members").len(), before, "nobody is added twice");
    assert_eq!(queued_for(&mut a, dms[0]), 1, "R20: the Welcome goes out again, on the DM");
    // Somebody already in the group who never asked: silent.
    let _ = a.take_pending_envelopes();
    a.on_group_join_request(dms[0], ids[0], &GroupJoinRequest { key_package: vec![1, 2, 3], target_group_id: group_id.to_vec() }).expect("handled");
    assert_eq!(queued_for(&mut a, dms[0]), 0);
}

#[test]
fn a_join_request_for_a_group_we_do_not_own_is_ignored() {
    let (_a, members, group_id, _ua, ids, dms) = trio();
    let mut b = members.into_iter().next().expect("member");
    let junk = GroupJoinRequest { key_package: vec![1, 2, 3], target_group_id: group_id.to_vec() };
    let _ = b.take_pending_envelopes();
    b.on_group_join_request(dms[0], ids[1], &junk).expect("no error");
    assert_eq!(queued_for(&mut b, dms[0]), 0, "a member is not the owner: nothing happens");
    b.on_group_join_request(dms[0], ids[1], &GroupJoinRequest { key_package: vec![], target_group_id: vec![] }).expect("no error");
    b.on_group_join_request(dms[0], ids[1], &GroupJoinRequest { key_package: vec![1, 2, 3], target_group_id: [9u8; 32].to_vec() }).expect("no error");
    assert_eq!(queued_for(&mut b, dms[0]), 0);
}

/// V1.2 spec §5.1: the retained member reads a `removed` line naming
/// the remover, installs the rotation, and nothing else moves.
#[test]
fn a_retained_member_reads_the_removal_and_installs_the_rotation() {
    let (mut a, members, group_id, ua, ids, _dms) = trio();
    let mut members = members;
    let b = &mut members[0];
    owner_kicks(&mut a, group_id, ids[1]);
    // The commit and the control ride the OLD route, and the owner
    // already installed the rotation, so `route_of_group` (the new
    // route) cannot count them; the queue itself is what counts.
    assert_eq!(a.pending_envelopes.len(), 2, "the commit and the control");
    let events = deliver_all(&mut a, b);
    assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "the control applied");
    assert_eq!(
        system_events(b, group_id),
        vec![
            (u32::from(SYSTEM_EVENT_JOINED), ids[0]),
            // The add commit the Welcome did not cover: B read it in
            // trio and wrote the member_joined line itself.
            (u32::from(SYSTEM_EVENT_MEMBER_JOINED), ids[1]),
            (u32::from(SYSTEM_EVENT_REMOVED), ua),
        ],
        "the actor of a removed line is the remover"
    );
    assert_eq!(b.group_members(group_id).expect("members").len(), 2);
    assert!(matches!(b.mls.route_phase(group_id, NOW).expect("phase"), ocn_client::mls::RoutePhase::DualTrack { .. }));
}

/// V1.2 spec §5.1: the removed member learns it from the commit, and
/// every group command answers `group_removed` from then on.
#[test]
fn the_removed_member_is_told_and_refuses_commands() {
    let (mut a, members, group_id, _ua, ids, _dms) = trio();
    let mut members = members;
    let c = &mut members[1];
    owner_kicks(&mut a, group_id, ids[1]);
    let events = deliver_all(&mut a, c);
    assert!(has(&events, &ChatEvent::RemovedFromGroup { group_id, dissolved: false }));
    assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED));
    assert_eq!(system_events(c, group_id).len(), 1, "the removed side writes no line about itself");
    assert!(matches!(c.group_members(group_id), Err(ChatError::GroupRemoved)));
    assert!(matches!(c.request_group_join(group_id, NOW), Err(ChatError::NotFound)), "no way back through a request");
    let row = c.store().chat_get_conversation(group_id).expect("conv").expect("row");
    assert_eq!(row.kind, "group", "the row stays for the history");
}

/// Review Focus 1: a control ahead of its commit is buffered, not
/// dropped, and the drain after the commit installs it.
#[test]
fn control_before_commit_is_applied_after_the_commit_lands() {
    let (mut a, members, group_id, _ua, ids, _dms) = trio();
    let mut members = members;
    let b = &mut members[0];
    owner_kicks(&mut a, group_id, ids[1]);
    let pending = a.take_pending_envelopes();
    let control = pending
        .iter()
        .find(|e| message_type_of(e) == MessageType::GroupControl as i32)
        .expect("control")
        .clone();
    let commit = pending
        .iter()
        .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("commit")
        .clone();
    let early = b.receive_envelope(&control).expect("receive");
    assert!(early.is_empty(), "nothing to report yet");
    assert!(matches!(b.mls.route_phase(group_id, NOW).expect("phase"), ocn_client::mls::RoutePhase::OldOnly));
    assert!(!b.mls.has_staged_control(group_id).expect("staged"), "buffered for the next epoch, not staged");
    let events = b.receive_envelope(&commit).expect("receive");
    assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "R17: the drain replayed the control");
    assert!(matches!(b.mls.route_phase(group_id, NOW).expect("phase"), ocn_client::mls::RoutePhase::DualTrack { .. }));
}

/// Review Focus 2 (chat half; the MLS half is Task 5's
/// `rollback_restores_the_active_status`): a rollback puts a removed
/// member back in — the chat row must not keep saying "removed", while
/// a member that is really out keeps the flag.
#[test]
fn a_rolled_back_removal_clears_the_removed_flag() {
    let (mut a, mut members, group_id, _ua, ids, _dms) = trio();
    let (b_slice, c_slice) = members.split_at_mut(1);
    let b = &mut b_slice[0];
    let c = &mut c_slice[0];
    owner_kicks(&mut a, group_id, ids[1]);
    // A copy for the synthesized `RolledBack` arms (the envelope itself
    // is unused there); the owner's queue stays intact so C below still
    // receives the kick that really removes it.
    let pending = a.take_pending_envelopes();
    let kick = pending
        .iter()
        .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("commit")
        .clone();
    for envelope in pending {
        a.stash_envelope(envelope);
    }
    // B is active with a stale flag (what a rollback leaves behind).
    b.store().chat_set_removed(group_id, REMOVED_KICKED).expect("stale flag");
    assert!(matches!(b.group_members(group_id), Err(ChatError::GroupRemoved)));
    let events = b
        .apply_handled(Handled::RolledBack { group_id, epoch: 4 }, &kick, &a.identity.device.public_key())
        .expect("rolled back");
    assert!(matches!(events.as_slice(), [ChatEvent::GroupUpdated { group_id: g }] if *g == group_id));
    assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_NO), "active again: the flag goes");
    assert_eq!(b.group_members(group_id).expect("members").len(), 3, "and the roster answers again");
    // C is really out: the flag stays.
    let _ = deliver_all(&mut a, c);
    assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED));
    let events = c
        .apply_handled(Handled::RolledBack { group_id, epoch: 4 }, &kick, &a.identity.device.public_key())
        .expect("rolled back");
    assert!(events.is_empty());
    assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED), "still inactive: the flag stays");
}

/// N1 / Review Focus 2 with the R27 flag: a rollback rebuilds the
/// pre-image with the LEAVING leaver still in the tree (Active), which
/// is exactly the state the Focus-2 reset used to wipe. The leave must
/// survive it — the `REMOVED_LEAVING` marker stays, the group stays
/// not-live, and `on_rolled_back` queues one fresh proposal at once.
#[test]
fn a_rolled_back_commit_keeps_a_leaver_leaving_and_reproposes() {
    let (mut a, mut members, group_id, _ua, ids, _dms) = trio();
    let (b_slice, c_slice) = members.split_at_mut(1);
    let b = &mut b_slice[0];
    let c = &mut c_slice[0];
    let _ = c.leave_group(group_id, NOW).expect("C leaves");
    let _ = c.take_pending_envelopes();
    // A fresh owner commit races the proposal; the rollback verdict on
    // C lands with the leaver back in the rebuilt tree — Active.
    owner_kicks(&mut a, group_id, ids[0]);
    let pending = a.take_pending_envelopes();
    let kick = pending
        .iter()
        .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("commit")
        .clone();
    for envelope in pending {
        a.stash_envelope(envelope);
    }
    let _ = deliver_all(&mut a, b);
    let events = c
        .apply_handled(Handled::RolledBack { group_id, epoch: 4 }, &kick, &a.identity.device.public_key())
        .expect("rolled back");
    assert!(events.is_empty(), "a leaving group reports nothing on a rollback");
    assert_eq!(
        c.store().chat_removed(group_id).expect("removed"),
        Some(REMOVED_LEAVING),
        "the marker survives the rollback"
    );
    assert!(matches!(c.group_members(group_id), Err(ChatError::GroupRemoved)), "still not live");
    let pending = c.take_pending_envelopes();
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(), 1, "one fresh leave proposal");
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 0, "and no commit");
    assert!(c.leave_last_resend.contains_key(&group_id), "the safety net is armed again");
}

/// V1.2 spec §5.4: the chat reaction to a lost arbitration. On a REAL
/// rollback the pre-commit tree is restored (the MLS half is pinned in
/// mls.rs's `rollback_restores_the_active_status`), the victim is back
/// in the tree, and `repropose_pending` rebuilds the removal — so
/// `on_rolled_back` queues a fresh commit and a rebuilt control. That
/// post-rollback state needs a forked lineage and is out of reach of
/// the public API from this crate, so this pins the degraded half:
/// with the change already standing (the kick merged locally, the
/// victim gone from the tree), the stale action is consumed, nothing
/// is re-proposed, and only the armed rotation remains.
#[test]
fn a_rolled_back_removal_with_the_change_already_standing_reproposes_nothing() {
    let (mut a, _members, group_id, _ua, ids, _dms) = trio();
    owner_kicks(&mut a, group_id, ids[1]);
    let commit = a
        .take_pending_envelopes()
        .into_iter()
        .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("commit");
    let events = a
        .apply_handled(Handled::RolledBack { group_id, epoch: 3 }, &commit, &a.identity.device.public_key())
        .expect("rolled back");
    assert!(events.is_empty(), "nothing to report: the removal already stands");
    assert!(a.take_pending_envelopes().is_empty(), "no re-proposed commit, no rebuilt control");
    assert!(a.mls.pending_route(group_id).expect("pending route").is_some(), "the rotation stays armed");
    assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), ocn_client::mls::RoutePhase::DualTrack { .. }));
}

/// V1.2 spec §5.4: on a REAL rollback the pre-commit tree is restored
/// (mls.rs `rollback_restores_the_active_status`) — the victim is back
/// in the tree and the pending action survives — so `on_rolled_back`
/// re-proposes the removal at the winning epoch and queues a rebuilt
/// control. The competing commit comes from a peer member (no
/// ownership gate at the MLS layer) at the same base epoch, and the
/// arbiter's id ordering is hashed from the wall-clock stamp, so the
/// fixture is rebuilt until A's kick loses it (about half the runs;
/// the pin-ordering technique is mls.rs's
/// `forged_small_id_candidate_leaves_state_untouched`).
#[test]
fn a_rolled_back_removal_is_reproposed_with_a_fresh_control() {
    let mut rolled = false;
    for _attempt in 0..8 {
        let (mut a, mut members, group_id, _ua, ids, _dms) = trio();
        let b = &mut members[0];
        // B proposes an add at the same base epoch (the MLS layer has
        // no ownership gate); its commit id is the candidate id.
        let (_, route_key) = a.stored_route(group_id).expect("stored").expect("row");
        let route_ids =
            ocn_core::route::derive_route(&group_id, &route_key, &a.identity.root.public_key());
        let mut racer = fresh_core(199);
        let sr = OcnSigner::new(&racer.identity.device);
        let cred = OcnSigner::credential(&racer.identity.root.user_id(), &racer.identity.device);
        let prepared = racer.mls.prepare_key_package(&sr, &cred).expect("prepare");
        let sb = OcnSigner::new(&b.identity.device);
        b.mls
            .invite(
                &sb,
                group_id,
                &prepared.key_package,
                &ticket_for(&a.identity.root, &racer.identity, &route_ids),
            )
            .expect("B invites a racer");
        let competing = b.mls.pending_commit(group_id).expect("pending").expect("pinned");
        let _ = a.take_pending_envelopes();
        a.kick_member(group_id, ids[1], NOW).expect("kick");
        // The lost commit never reached a relay (that is why nobody
        // converged on it): drop the stale queue, the re-proposal below
        // replaces it.
        let _ = a.take_pending_envelopes();
        let pin = a
            .mls
            .conversation_row(&group_id)
            .expect("row")
            .expect("exists")
            .applied_commit_id
            .expect("pin");
        // The arbiter (ocn-core §4.1) converges on the SMALLER id: A's
        // kick loses only when its id is the larger one.
        if pin.as_slice() <= competing.message_id.as_slice() {
            continue; // A's kick would win the arbitration: rebuild
        }
        // B's commit wins: A rolls back onto a tree that still has C.
        let events = a.receive_envelope(&competing).expect("rolled back");
        assert!(
            has(&events, &ChatEvent::RouteRotated { group_id }),
            "the re-proposal installed a rebuilt control"
        );
        let pending = a.take_pending_envelopes();
        assert_eq!(
            pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(),
            1,
            "the removal is re-proposed as a fresh commit"
        );
        assert_eq!(
            pending.iter().filter(|e| message_type_of(e) == MessageType::GroupControl as i32).count(),
            1,
            "the control is rebuilt for the winning lineage"
        );
        rolled = true;
        break;
    }
    assert!(rolled, "no run where the peer's commit won the id ordering");
}
