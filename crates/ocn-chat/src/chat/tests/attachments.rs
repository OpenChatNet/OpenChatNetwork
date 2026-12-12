//! Applications answered and withdrawn, old-card cross invites, media and attachments.
use super::support::*;
use super::support_requests::*;
use super::support_media::*;
use super::*;

#[test]
fn an_application_from_someone_we_already_chat_with_lands_in_new_friends() {
    // ★3 withdrawn (user review 2026-11-30): an existing chat is no
    // reason to drop an application — it asks like a stranger's.
    let (mut a, mut b, ua, ub) = established_pair();
    assert_eq!(ua, a.user_id());
    assert_eq!(ub, b.user_id());
    let body = application_body(&mut a, &b);
    let request = request_envelope(&a, &b, &body);
    let events = b.receive_envelope(&request).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { .. }]));
    assert_eq!(b.list_invite_requests().unwrap().len(), 1);
}

#[test]
fn a_declined_application_is_silently_dropped_for_seven_days_and_lands_again_after() {
    let (mut a, mut b, request, _) = requested_pair(110, 111);
    let sender = a.identity.device.public_key();
    assert!(matches!(b.receive_envelope(&request).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]));
    let before_decline = b.now();
    b.decline_invite(sender).unwrap();
    let declined = b.list_invite_requests().unwrap().remove(0);
    assert_eq!(declined.status, CHAT_INVITE_DECLINED);
    assert!(declined.key_package.is_empty(), "nothing is sealed to it from a decided row");
    // Bounded, not exact: the stamp and the assertion read the wall
    // clock at two different instants.
    assert!(
        declined.decided_at_ms >= before_decline && declined.decided_at_ms <= b.now(),
        "the decision is stamped when it happens",
    );
    // Inside the week: neither a resend nor a brand-new application asks.
    b.advance_clock(6 * 86_400_000 + 23 * 3_600_000);
    assert!(b.receive_envelope(&request).unwrap().is_empty());
    let fresh = application_body(&mut a, &b);
    let fresh = request_envelope(&a, &b, &fresh);
    assert!(b.receive_envelope(&fresh).unwrap().is_empty());
    assert_eq!(b.list_invite_requests().unwrap().len(), 1, "the declined row stays, for the list");
    // A week after the decline a new application is news again.
    b.advance_clock(2 * 3_600_000);
    let fresh = application_body(&mut a, &b);
    let fresh = request_envelope(&a, &b, &fresh);
    let before_land = b.now();
    assert!(matches!(b.receive_envelope(&fresh).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]));
    let landed = b.list_invite_requests().unwrap().remove(0);
    assert_eq!(landed.status, CHAT_INVITE_PENDING);
    assert!(landed.created_at_ms >= before_land && landed.created_at_ms <= b.now(),
        "the fresh application is dated when it lands");
}

#[test]
fn deleting_the_declined_request_lifts_the_silence() {
    let (a, mut b, request, _) = requested_pair(112, 113);
    let sender = a.identity.device.public_key();
    b.receive_envelope(&request).unwrap();
    b.decline_invite(sender).unwrap();
    b.delete_invite_request(sender).unwrap();
    assert!(matches!(b.receive_envelope(&request).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]),
        "with the row gone the same payload is news again");
}

#[test]
fn accepting_an_application_creates_the_group_and_queues_a_welcome_to_the_applicants_route() {
    let (a, mut b, sender) = landed_application(121, 122);
    let applicant_kp = b.store().chat_get_invite_request(sender).unwrap().unwrap().key_package.clone();
    let group = match b.accept_invite(sender).unwrap().as_slice() {
        [ChatEvent::ContactInvited { group_id, peer_user_id }] => {
            assert_eq!(*peer_user_id, a.user_id());
            *group_id
        }
        other => panic!("{other:?}"),
    };
    assert_ne!(group, [0u8; 32]);
    // b's side: the pending DM, the request marked accepted, and no
    // used-card record — the KeyPackage came on an application, not a card.
    let pending = b.store().chat_list_pending_invites().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].group_id, group);
    assert_eq!(pending[0].peer_user_id, a.user_id());
    assert!(b.store().chat_get_conversation(group).unwrap().unwrap().pending_peer);
    assert_eq!(b.store().chat_get_invite_request(sender).unwrap().unwrap().status, CHAT_INVITE_ACCEPTED);
    assert!(b.store().chat_used_card_group(Sha256::digest(&applicant_kp).into()).unwrap().is_none());
    // The Welcome rides a's invite route and carries b's new-format card.
    let queued = b.take_pending_envelopes();
    assert_eq!(queued.len(), 1);
    let body = verify_envelope(&queued[0], &b.identity.device.public_key()).unwrap();
    assert_eq!(body.message_type, MessageType::MlsWelcome as i32);
    assert_eq!(body.route_id, a.identity.invite_route_id.to_vec());
    assert!(verify_identity_card(&body.sender_card, now_ms()).unwrap().key_package.is_empty());
    // A second accept of the same request is not pending any more.
    assert!(matches!(b.accept_invite(sender), Err(ChatError::NotPendingInvite)));
}

#[test]
fn accepting_first_cancels_our_own_application_to_them() {
    // D6: both applied. Whoever accepts first withdraws their own.
    let (mut a, mut b, request, _) = requested_pair(123, 124);
    let sender = a.identity.device.public_key();
    let a_card = new_card(&mut a);
    let (applied, _env, _t) =
        b.add_contact_from_qr(&a_card.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b applies too");
    assert!(matches!(applied, AppliedContact::Requested { .. }));
    b.receive_envelope(&request).unwrap();
    assert_eq!(b.store().chat_contact_request_count().unwrap(), 1);
    b.accept_invite(sender).unwrap();
    // b's application row goes; a's still waits. b's KeyPackage stays
    // in the pool on purpose: a's answering Welcome is sealed to it,
    // and the §7.6 tie-break (Task 9) needs it to open.
    assert_eq!(b.store().chat_contact_request_count().unwrap(), 0);
    assert_eq!(b.store().mls_list_key_package_secrets().unwrap().len(), 1, "kept for a's answering Welcome");
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 1);
}

#[test]
fn accepting_it_hides_the_old_chats_and_keeps_their_history() {
    // ★3 withdrawn: the application lands; accepting it hides the
    // contact's other chats like a fresh invite does.
    let (mut a, mut b, ua, ub) = established_pair();
    assert_eq!(ua, a.user_id());
    assert_eq!(ub, b.user_id());
    let body = application_body(&mut a, &b);
    let request = request_envelope(&a, &b, &body);
    b.receive_envelope(&request).unwrap();
    let events = b.accept_invite(a.identity.device.public_key()).unwrap();
    let group = match events.as_slice() {
        [ChatEvent::ContactInvited { group_id, .. }] => *group_id,
        other => panic!("{other:?}"),
    };
    assert_ne!(group, GROUP);
    let old = b.store().chat_get_conversation(GROUP).unwrap().expect("the old chat stays, with its history");
    assert!(old.hidden);
    assert!(b.store().chat_get_conversation(group).unwrap().unwrap().pending_peer);
}

#[test]
fn accepting_after_the_card_expired_answers_card_expired_and_keeps_the_row() {
    // Review Focus #5: the card may run out while the request waits.
    let (_a, mut b, sender) = landed_application(125, 126);
    b.advance_clock(8 * DAY);
    assert!(matches!(b.accept_invite(sender), Err(ChatError::CardExpired)));
    let row = b.store().chat_get_invite_request(sender).unwrap().expect("still there");
    assert_eq!(row.status, CHAT_INVITE_PENDING);
    assert!(b.store().chat_list_pending_invites().unwrap().is_empty(), "no group was made");
    assert!(b.take_pending_envelopes().is_empty());
}

#[test]
fn withdrawing_an_application_discards_its_key_package() {
    let (mut a, _b, _r, _now) = requested_pair(127, 128);
    let target = a.store().chat_list_contact_requests().unwrap().remove(0).target_device_pk;
    a.cancel_contact_request(target).expect("withdraw");
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 0);
    assert!(a.store().mls_list_key_package_secrets().unwrap().is_empty());
    assert!(matches!(a.cancel_contact_request(target), Err(ChatError::NotFound)));
}

#[test]
fn a_withdrawal_deletes_its_row_even_when_the_package_is_already_gone() {
    // §7.7: withdraw = the row goes, the discard is best-effort. The
    // applicant's KeyPackage may already be consumed (their Welcome
    // opened it), and then the D6 cancel inside an accept must not
    // fail the whole accept either.
    let (mut a, _b, _r, _now) = requested_pair(129, 130);
    let row = a.store().chat_list_contact_requests().unwrap().remove(0);
    a.mls.discard_key_package(row.key_package_hash).unwrap();
    a.cancel_contact_request(row.target_device_pk).expect("withdraw despite the MLS answer");
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 0);
    assert!(matches!(
        a.cancel_contact_request(row.target_device_pk),
        Err(ChatError::NotFound)
    ));
}

#[test]
fn the_applicants_welcome_joins_and_establishes_both_sides() {
    let (mut a, mut b, sender) = landed_application(131, 132);
    b.accept_invite(sender).unwrap();
    let welcome = b.take_pending_envelopes().remove(0);
    let events = a.receive_envelope(&welcome).expect("joins");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })));
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 0, "the application is answered");
    assert!(a.store().chat_list_pending_invites().unwrap().is_empty());
    // b hears the accept: its pending invite becomes a standing chat.
    let notice = a.take_pending_envelopes();
    assert_eq!(notice.len(), 1, "the invite-accepted notice is queued");
    let events = b.receive_envelope(&notice[0]).unwrap();
    assert!(events.iter().any(|e| matches!(e, ChatEvent::InviteAccepted { .. })));
    assert!(b.store().chat_list_pending_invites().unwrap().is_empty());
}

#[test]
fn the_applicant_joins_after_a_restart() {
    // Review Focus #3: the Welcome is sealed before the restart, opened after.
    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("a.db");
    let (mut b, request) = {
        let mut a = ChatCore::new(
            MlsService::open(ClientStore::open(&path).unwrap()).unwrap(),
            crate::identity::identity_from_secret([133u8; 32]),
        );
        let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([134u8; 32]));
        let card = new_card(&mut b);
        let (_applied, request, _t) =
            a.add_contact_from_qr(&card.encode(), now_ms(), GROUP, [3u8; 32]).expect("apply");
        (b, request)
    };
    let mut a = ChatCore::new(
        MlsService::open(ClientStore::open(&path).unwrap()).unwrap(),
        crate::identity::identity_from_secret([133u8; 32]),
    );
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 1, "the application survived");
    b.receive_envelope(&request).unwrap();
    b.accept_invite(a.identity.device.public_key()).unwrap();
    let welcome = b.take_pending_envelopes().remove(0);
    let events = a.receive_envelope(&welcome).expect("joins after the restart");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })));
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 0);
}

#[test]
fn both_accepting_at_once_the_lower_user_id_joins_and_the_higher_drops_the_welcome() {
    for (seed_a, seed_b) in [(140u8, 141u8), (141u8, 140u8)] {
        let (mut a, mut b, ua, ub, welcome_a, welcome_b) = cross_accepted(seed_a, seed_b);
        // The lower user id joins the other's Welcome and drops its own
        // invite; the higher ignores the Welcome it gets — its own
        // stands, and the lower's accept notice flips it later.
        let (low, high, welcome_from_high, welcome_from_low) = if ua < ub {
            (&mut a, &mut b, &welcome_b, &welcome_a)
        } else {
            (&mut b, &mut a, &welcome_a, &welcome_b)
        };
        let events = low.receive_envelope(welcome_from_high).unwrap();
        let group_id = match events.as_slice() {
            [ChatEvent::ContactJoined { group_id }] => *group_id,
            other => panic!("{other:?}"),
        };
        assert!(low.store().chat_list_pending_invites().unwrap().is_empty(), "its own invite is dropped");
        assert!(high.receive_envelope(welcome_from_low).unwrap().is_empty(), "the higher drops the Welcome");
        assert_eq!(high.store().chat_list_pending_invites().unwrap().len(), 1, "the higher's own invite stands");
        // The higher's resends of that Welcome stay silent on the lower
        // side: the dropped payload is remembered as declined.
        let own = high.store().chat_list_pending_invites().unwrap().remove(0);
        let resend = high.rebuild_welcome_envelope(&own, now_ms()).unwrap();
        assert!(low.receive_envelope(&resend).unwrap().is_empty());
        assert_eq!(low.store().chat_count_pending_invite_requests().unwrap(), 0);
        assert_converged(low, high, group_id);
    }
}

#[test]
fn an_old_card_cross_invite_converges_the_same_way() {
    // Two old-format cards scanned back to back: the same tie-break,
    // so the old flow's cross invite converges too (user ruling).
    let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([142u8; 32]));
    let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([143u8; 32]));
    let card_a = a.legacy_identity_card(&[]).unwrap();
    let card_b = b.legacy_identity_card(&[]).unwrap();
    let (_i, welcome_to_a, _t) =
        b.add_contact_from_qr(&card_a.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b invites a");
    let (_i, welcome_to_b, _t) =
        a.add_contact_from_qr(&card_b.encode(), now_ms(), GROUP, [3u8; 32]).expect("a invites b");
    let (low, high, to_low, to_high) = if a.user_id() < b.user_id() {
        (&mut a, &mut b, &welcome_to_a, &welcome_to_b)
    } else {
        (&mut b, &mut a, &welcome_to_b, &welcome_to_a)
    };
    let events = low.receive_envelope(to_low).unwrap();
    let group_id = match events.as_slice() {
        [ChatEvent::ContactJoined { group_id }] => *group_id,
        other => panic!("{other:?}"),
    };
    assert!(low.store().chat_list_pending_invites().unwrap().is_empty());
    assert!(high.receive_envelope(to_high).unwrap().is_empty());
    assert_eq!(high.store().chat_list_pending_invites().unwrap().len(), 1);
    assert_converged(low, high, group_id);
}

#[test]
fn a_welcome_from_a_stranger_with_no_pending_row_still_lands_as_a_request() {
    // §7.6 step 2 reaches only a device we invited ourselves: with no
    // pending row to them and no application of ours, a Welcome is a
    // request, whatever the format of the card it carries.
    let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([146u8; 32]));
    let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([147u8; 32]));
    let card_a = a.legacy_identity_card(&[]).unwrap();
    let (_i, welcome, _t) =
        b.add_contact_from_qr(&card_a.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b invites a");
    let body = verify_envelope(&welcome, &b.identity.device.public_key()).unwrap();
    assert!(verify_identity_card(&body.sender_card, now_ms()).unwrap().key_package.is_empty(), "new-format sender card");
    assert!(matches!(a.receive_envelope(&welcome).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]));
    let row = a.list_invite_requests().unwrap().remove(0);
    assert_eq!(row.kind, CHAT_REQUEST_KIND_WELCOME);
    assert_eq!(row.status, CHAT_INVITE_PENDING);
    assert!(a.store().chat_list_conversations().unwrap().is_empty());
}

#[test]
fn an_application_the_answering_welcome_already_satisfied_is_marked_accepted() {
    // Sequential D6 (spec §13): both applied; L accepts H's application
    // first, and H gets L's answering Welcome before it taps accept. H
    // joins (§7.6 step 1), and the application H still holds from L
    // must not stay pending — accepting it would make a second group
    // and hide the one that already stands.
    let (mut l, mut h, request_l, _) = requested_pair(158, 159);
    let l_card = new_card(&mut l);
    let (_applied, request_h, _t) =
        h.add_contact_from_qr(&l_card.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("h applies too");
    h.receive_envelope(&request_l).unwrap();
    l.receive_envelope(&request_h).unwrap();
    let (l_pk, h_pk) = (l.identity.device.public_key(), h.identity.device.public_key());
    let group = match l.accept_invite(h_pk).unwrap().as_slice() {
        [ChatEvent::ContactInvited { group_id, .. }] => *group_id,
        other => panic!("{other:?}"),
    };
    let welcome = l.take_pending_envelopes().remove(0);
    let events = h.receive_envelope(&welcome).expect("h joins");
    assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { group_id }] if *group_id == group), "{events:?}");
    let row = h.store().chat_get_invite_request(l_pk).unwrap().expect("the row stays, for the list");
    assert_eq!(row.kind, CHAT_REQUEST_KIND_CONTACT);
    assert_eq!(row.status, CHAT_INVITE_ACCEPTED, "answered by the join, not pending any more");
    assert!(matches!(h.accept_invite(l_pk), Err(ChatError::NotPendingInvite)));
    // L's pending invite is the same group; one conversation each.
    assert_converged(&mut h, &mut l, group);
}

#[test]
fn a_welcome_via_an_old_card_after_the_friend_restored_lands_in_new_friends() {
    // ★3 withdrawn: no pending invite, no application — a plain request.
    // Product-default cores (Manual) with a listed DM row between them.
    let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([144u8; 32]));
    let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([145u8; 32]));
    seed_row(&a, GROUP, "dm", false, Some(b.user_id()));
    a.delete_contact(GROUP).expect("a deletes b");
    let card = a.legacy_identity_card(&[]).unwrap();
    let (_i, welcome, _t) =
        b.add_contact_from_qr(&card.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b invites a again");
    let events = a.receive_envelope(&welcome).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { .. }]));
}

#[test]
fn an_application_nobody_answered_for_three_days_is_cancelled_on_the_tick() {
    let (mut a, _b, _r, created) = requested_pair(150, 151);
    assert!(a.contact_requests_due_for_resend(created).unwrap().is_empty(), "nothing at once");
    assert!(a.contact_requests_due_for_resend(created + 59_999).unwrap().is_empty());
    let due = a.contact_requests_due_for_resend(created + 60_000).unwrap();
    assert_eq!(due.len(), 1, "a minute old: the first resend");
    // Inside the TTL the application is still there; past it, gone with its KeyPackage.
    assert_eq!(a.contact_requests_due_for_resend(created + CONTACT_REQUEST_TTL_MS - 1).unwrap().len(), 1);
    assert!(a.contact_requests_due_for_resend(created + CONTACT_REQUEST_TTL_MS).unwrap().is_empty());
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 0, "expired with the tick");
    assert!(a.store().mls_list_key_package_secrets().unwrap().is_empty(), "its KeyPackage opens nothing");
    // Expiry at start goes through the same door (spec §8).
    let (mut c, _d, _r2, created2) = requested_pair(156, 157);
    assert_eq!(c.expire_contact_requests(created2 + CONTACT_REQUEST_TTL_MS).unwrap(), 1);
    assert_eq!(c.store().chat_contact_request_count().unwrap(), 0);
}

#[test]
fn a_resend_rebuilds_the_envelope_with_a_fresh_created_at() {
    let (mut a, b, request, _) = requested_pair(152, 153);
    let row = a.store().chat_list_contact_requests().unwrap().remove(0);
    let at = now_ms() + 60_000;
    let rebuilt = a.rebuild_contact_request_envelope(&row, at).unwrap();
    let first = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
    let again = verify_envelope(&rebuilt, &a.identity.device.public_key()).unwrap();
    assert_eq!(again.message_type, MessageType::ContactRequest as i32);
    assert_eq!(again.route_id, b.identity.invite_route_id.to_vec());
    assert_eq!(again.mls_payload, first.mls_payload, "the same KeyPackage, so a resend is recognised");
    assert_eq!(again.created_at_ms, at);
}

#[test]
fn delete_contact_withdraws_our_application_to_them() {
    let (mut a, b, _r, created) = requested_pair(154, 155);
    // A chat row beside the application (the D6 window): deleting the
    // contact withdraws the application too, resend and all.
    seed_row(&a, GROUP, "dm", false, Some(b.user_id()));
    a.delete_contact(GROUP).expect("delete");
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 0);
    assert!(a.store().mls_list_key_package_secrets().unwrap().is_empty());
    assert!(a.contact_requests_due_for_resend(created + 120_000).unwrap().is_empty(), "nothing left to resend");
}

#[test]
fn an_application_whose_card_ran_out_is_cancelled_instead_of_resent() {
    // The card's remaining life at scan time, not its nominal length,
    // must cover the TTL (spec §7.7, ★4). Once it stops verifying no
    // resend can carry it: the tick cancels the row with its
    // KeyPackage instead of skipping it silently for three days —
    // and a fresh scan is not `RequestAlreadyPending` on a dead row.
    let (mut a, _b) = application_under_a_dying_card(160, 161);
    let due = a.contact_requests_due_for_resend(a.now()).unwrap();
    assert!(due.is_empty(), "nothing is resent under a dead card");
    assert_eq!(a.store().chat_contact_request_count().unwrap(), 0, "cancelled, not skipped");
    assert!(a.store().mls_list_key_package_secrets().unwrap().is_empty(), "its KeyPackage opens nothing");
    assert!(a.take_pending_envelopes().is_empty(), "no envelope was built");
}

#[test]
fn scanning_a_fresh_card_over_a_dead_pending_application_applies_again() {
    let (mut a, mut b) = application_under_a_dying_card(162, 163);
    // No tick ran: the dead row still waits, and their fresh card is scanned.
    let fresh = new_card(&mut b);
    let (applied, _request, _t) =
        a.add_contact_from_qr(&fresh.encode(), a.now(), GROUP_B, [5u8; 32]).expect("the dead row gives way");
    assert!(matches!(applied, AppliedContact::Requested { .. }));
    let rows = a.store().chat_list_contact_requests().unwrap();
    assert_eq!(rows.len(), 1, "one application per device");
    assert_eq!(rows[0].card_bytes, fresh.encode(), "the new one, under the new card");
    assert_eq!(a.store().mls_list_key_package_secrets().unwrap().len(), 1, "only the new KeyPackage is left");
    assert_eq!(a.contact_requests_due_for_resend(a.now() + 60_000).unwrap().len(), 1, "and it resends");
}

#[test]
fn accepting_an_application_discards_the_replaced_pending_invite() {
    // The holder still has an unanswered old-flow invite to the
    // applicant. Accepting the application replaces it; hidden alone,
    // that invite kept resending for up to 72h against a hidden row.
    let (mut a, mut b, request, _) = requested_pair(170, 171);
    let card_a = a.legacy_identity_card(&[]).unwrap();
    let (_i, _welcome, _t) =
        b.add_contact_from_qr(&card_a.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b invites a the old way");
    assert_eq!(b.store().chat_list_pending_invites().unwrap().len(), 1);
    b.receive_envelope(&request).unwrap();
    let group = match b.accept_invite(a.identity.device.public_key()).unwrap().as_slice() {
        [ChatEvent::ContactInvited { group_id, .. }] => *group_id,
        other => panic!("{other:?}"),
    };
    assert_ne!(group, GROUP_B);
    let pending = b.store().chat_list_pending_invites().unwrap();
    assert_eq!(pending.len(), 1, "only the new invite is left");
    assert_eq!(pending[0].group_id, group);
    assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "the old invite went with its row");
    let due = b.invites_due_for_resend(now_ms() + 60_000).unwrap();
    assert_eq!(due.len(), 1, "nothing of the old invite is queued for resend");
    assert_eq!(due[0].group_id, group);
}

#[test]
fn send_media_keeps_the_bytes_beside_an_r0_row() {
    let (mut a, _b, _ua, _ub) = dm_pair();
    let media = image_media();
    let (seq, envelope, _ticket) = a.send_media(GROUP, media.clone()).expect("send");
    let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!((row.state, row.kind, row.body.len()), (crate::state::STATE_R0, CHAT_ROW_KIND_CHAT, 0));
    assert_eq!(envelope.message_id.as_slice(), row.message_id);
    assert_eq!(a.store().chat_get_media(seq).unwrap().unwrap().bytes, media.data);
    assert_eq!(row.envelope.as_deref(), Some(envelope.encode_to_vec().as_slice()));
}

#[test]
fn invalid_media_is_refused_before_any_row_exists() {
    let (mut a, _b, _ua, _ub) = dm_pair();
    let mut bad = image_media();
    bad.mime = "image/png".into();
    assert!(matches!(a.send_media(GROUP, bad), Err(ChatError::Media(MediaError::Invalid))));
    let mut big = voice_media();
    big.data.resize(crate::media::VOICE_MAX_BYTES + 1, 0);
    assert!(matches!(a.send_media(GROUP, big), Err(ChatError::Media(MediaError::TooLarge))));
    assert!(a.store().chat_list_outbound(GROUP).unwrap().is_empty());
}

#[test]
fn received_media_lands_with_its_bytes_meta_and_event() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    for media in [image_media(), sticker_media(), voice_media()] {
        let (_seq, envelope, _ticket) = a.send_media(GROUP, media.clone()).expect("send");
        let events = b.receive_envelope(&envelope).expect("receive");
        let inbound_seq = message_new(&events).expect("MessageNew");
        let row = b.store().chat_get_outbound(inbound_seq).unwrap().unwrap();
        assert_eq!((row.state, row.body.len(), row.sender_device_pk.is_some()), (crate::state::STATE_R4, 0, true));
        assert_eq!(b.store().chat_get_media(inbound_seq).unwrap().unwrap().bytes, media.data);
        let item = b.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == inbound_seq).expect("on the timeline");
        let meta = item.media.as_ref().expect("the timeline carries the meta");
        assert_eq!((meta.kind, meta.mime.as_str()), (media.kind, media.mime.as_str()));
        assert_eq!(meta.duration_ms, media.duration_ms);
    }
    assert_eq!(b.timeline(GROUP).unwrap().len(), 3);
}

#[test]
fn an_invalid_media_message_is_dropped_whole() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let mut bad = voice_media();
    bad.duration_ms = Some(60_001);
    let envelope = seal(&mut a, &ChatPayload::media(bad));
    let events = b.receive_envelope(&envelope).expect("a drop is not an error");
    assert!(events.is_empty(), "no event");
    assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty(), "no row, no placeholder");
    assert!(b.take_pending_envelopes().is_empty(), "no auto-ack");
}

#[test]
fn a_received_attachment_lands_remote_on_the_timeline() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
    let events = b.receive_envelope(&envelope).expect("receive");
    let seq = message_new(&events).expect("MessageNew");
    let row = b.store().chat_get_attachment(seq).unwrap().expect("the attachment row");
    assert_eq!((row.transfer_state, row.plain_size, row.file_id.len()), (ATTACHMENT_REMOTE, 300_000, 64));
    let message = b.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!((message.state, message.body.len(), message.sender_device_pk.is_some()), (crate::state::STATE_R4, 0, true));
    assert_eq!(b.store().chat_get_media(seq).unwrap(), None, "not inline media");
    let item = b.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == seq).expect("on the timeline");
    let view = item.attachment.as_ref().expect("the timeline carries it");
    assert_eq!(
        (view.name.as_str(), view.mime.as_str(), view.state, view.expired, view.thumb.as_deref()),
        ("report.pdf", "application/pdf", ATTACHMENT_REMOTE, false, Some(&[0xffu8, 0xd8, 0xff][..]))
    );
}

#[test]
fn a_broken_attachment_is_dropped_whole() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let mut bad = attachment_meta();
    bad.chunk_count += 1;
    let envelope = seal(&mut a, &ChatPayload::attachment(bad));
    let events = b.receive_envelope(&envelope).expect("a drop is not an error");
    assert!(events.is_empty(), "no event");
    assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty(), "no row, no placeholder");
    assert!(b.take_pending_envelopes().is_empty(), "no auto-ack");
}

#[test]
fn an_attachment_with_foreign_locations_is_kept_and_its_text_cleaned() {
    // The gate does not look at the location scheme (docs/15 §5): an
    // address this build cannot fetch still lands.
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let mut meta = attachment_meta();
    meta.locations = vec!["https://example.com/a".to_string()];
    meta.name = "ab\u{7}cd".to_string();
    meta.mime = "text/plain\u{7f}".to_string();
    let envelope = seal(&mut a, &ChatPayload::attachment(meta));
    let events = b.receive_envelope(&envelope).expect("receive");
    let seq = message_new(&events).expect("MessageNew");
    let stored = b.store().chat_get_attachment(seq).unwrap().expect("the attachment row");
    let meta = AttachmentMeta::decode(stored.meta.as_slice()).expect("the cleaned meta is stored");
    assert_eq!((meta.name.as_str(), meta.mime.as_str()), ("abcd", "application/octet-stream"));
    let item = b.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == seq).expect("on the timeline");
    assert_eq!(item.attachment.as_ref().expect("carried").name, "abcd");
}

#[test]
fn an_attachment_past_its_expiry_reads_as_expired() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let mut meta = attachment_meta();
    meta.expires_at_ms = 1;
    let envelope = seal(&mut a, &ChatPayload::attachment(meta));
    let events = b.receive_envelope(&envelope).expect("receive");
    let seq = message_new(&events).expect("MessageNew");
    let item = b.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == seq).expect("on the timeline");
    let view = item.attachment.as_ref().expect("carried");
    assert_eq!((view.state, view.expired), (ATTACHMENT_REMOTE, true), "expired is computed at read time, the state is kept");
}

#[test]
fn a_staged_attachment_lands_uploading_and_sends_once_the_upload_is_done() {
    let dir = tempfile::tempdir().unwrap();
    let file_id = "0a".repeat(32);
    let (mut a, mut b, _ua, _ub) = dm_pair();
    a.set_attachment_dir(Some(dir.path().to_path_buf()));
    std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
    let meta = staged_meta();

    let seq = a.stage_attachment(GROUP, meta.clone(), file_id.clone()).expect("stage");
    let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
    let att = a.store().chat_get_attachment(seq).unwrap().expect("the attachment row");
    assert_eq!((row.state, att.transfer_state, att.file_id.as_str()), (crate::state::STATE_R0, ATTACHMENT_UPLOADING, file_id.as_str()));
    assert!(a.sending_rows().unwrap().is_empty(), "nothing to send while it uploads");
    assert!(!a.retryable(seq).unwrap(), "no retry while it uploads");

    let target = a.attachment_upload_target(seq).unwrap().expect("the upload target");
    assert_eq!((target.local_seq, target.group_id, target.file_id.as_str()), (seq, GROUP, file_id.as_str()));
    assert_eq!(target.kept_path, dir.path().join(&file_id));
    let claims = GroupAdmissionTicketClaims::decode(target.ticket.claims_bytes.as_slice()).unwrap();
    assert_eq!(claims.route_id, target.route_id.to_vec(), "the route the ticket is for");
    assert!(target.meta.locations.is_empty(), "the upload writes them");

    let location = attachment::blob_location(&libp2p::PeerId::random(), &[0x11; 32]);
    let (envelope, _ticket, _ready) = a
        .finish_attachment(seq, vec![location.clone()], NOW + 86_400_000)
        .unwrap()
        .expect("sealed and sent");
    let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!((row.state, row.envelope.is_some()), (crate::state::STATE_R0, true));
    assert_eq!(row.message_id.as_slice(), envelope.message_id.as_slice(), "the placeholder id gave way to the envelope's");
    let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
    assert_eq!((att.transfer_state, att.transferred_bytes), (ATTACHMENT_READY, meta.plain_size));
    assert_eq!(a.sending_rows().unwrap().len(), 1, "now it sends like any other row");
    assert_eq!(a.attachment_kept_path(seq).unwrap(), Some(dir.path().join(&file_id)));

    let events = b.receive_envelope(&envelope).expect("the peer takes it as an attachment");
    let inbound = message_new(&events).expect("MessageNew");
    let got = b.store().chat_get_attachment(inbound).unwrap().unwrap();
    assert_eq!(got.transfer_state, ATTACHMENT_REMOTE);
    let sent = AttachmentMeta::decode(got.meta.as_slice()).unwrap();
    assert_eq!((sent.locations, sent.expires_at_ms), (vec![location], NOW + 86_400_000));
}

#[test]
fn a_finished_upload_emits_the_ready_state_event_like_a_download_does() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, seq) = staged(dir.path());

    let location = attachment::blob_location(&libp2p::PeerId::random(), &[0x22; 32]);
    let (_envelope, _ticket, event) = a
        .finish_attachment(seq, vec![location], NOW + 86_400_000)
        .unwrap()
        .expect("sealed and sent");
    assert!(matches!(
        &event,
        Some(ChatEvent::AttachmentState { local_seq, state, transferred_bytes, fail_code: 0, .. })
            if *local_seq == seq
                && *state == ATTACHMENT_READY
                && *transferred_bytes == 300_000
    ), "the upload must report READY on the live event stream, not only on the next timeline read");
}

#[test]
fn a_failed_upload_reads_as_a_failed_send_and_retries_from_the_kept_file() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, seq) = staged(dir.path());

    let events = a.fail_attachment(seq, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
    assert_eq!(events.len(), 2, "the row and the attachment both report");
    assert!(matches!(&events[0], ChatEvent::MessageStateChanged { state, .. } if *state == crate::state::STATE_R3));
    assert!(matches!(
        &events[1],
        ChatEvent::AttachmentState { local_seq, state, fail_code, .. }
            if *local_seq == seq && *state == ATTACHMENT_FAILED && *fail_code == ATTACHMENT_FAIL_ALL_RELAYS
    ));
    let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
    assert_eq!((att.transfer_state, att.fail_code), (ATTACHMENT_FAILED, ATTACHMENT_FAIL_ALL_RELAYS));
    assert!(a.retryable(seq).unwrap());
    assert_eq!(a.plan_retry(seq).unwrap(), Some(RetryPlan::Upload));
    assert_eq!(a.attachment_kept_path(seq).unwrap(), None, "not ready while failed");

    let target = a.retry_attachment_upload(seq).unwrap().expect("the upload starts again");
    assert_eq!(target.local_seq, seq);
    let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!((row.state, row.envelope.is_some()), (crate::state::STATE_R0, false));
    let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
    assert_eq!((att.transfer_state, att.fail_code), (ATTACHMENT_UPLOADING, 0));
    assert!(matches!(a.retry_attachment_upload(seq), Err(ChatError::Malformed)), "not twice");
}

#[test]
fn a_failed_send_without_an_expiry_does_not_read_as_expired() {
    // A staged send never wrote an expiry (0): there is nothing on
    // the relays to be past its time, so the card must not read as
    // expired, or the failed card would offer no way back.
    let dir = tempfile::tempdir().unwrap();
    let (mut a, seq) = staged(dir.path());

    a.fail_attachment(seq, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
    let item = a.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == seq).expect("on the timeline");
    let view = item.attachment.as_ref().expect("carried");
    assert_eq!(view.state, ATTACHMENT_FAILED);
    assert!(!view.expired, "no expiry was ever written: it cannot be expired");
}

#[test]
fn an_inbound_row_without_an_expiry_fails_as_unfetchable() {
    // A finished upload always seals an expiry into its meta, so an
    // inbound row without one is hostile or half-written: no clock
    // would ever fetch it, and it must not sit REMOTE forever or be
    // handed to the download job — it fails like a row with no
    // address.
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    let mut hostile = attachment_meta();
    hostile.expires_at_ms = 0;
    let envelope = seal(&mut a, &ChatPayload::attachment(hostile));
    let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    assert_eq!(
        b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state,
        ATTACHMENT_REMOTE,
        "the receive gate takes the row; the download queue judges it"
    );

    let (target, events) = b.next_attachment_download().unwrap();
    assert!(target.is_none(), "no download for a meta no clock can fetch");
    assert!(matches!(
        &events[..],
        [ChatEvent::AttachmentState { local_seq, state, transferred_bytes: 0, fail_code, .. }]
            if *local_seq == seq && *state == ATTACHMENT_FAILED && *fail_code == ATTACHMENT_FAIL_NO_LOCATION
    ), "{events:?}");
    assert_eq!(
        b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state,
        ATTACHMENT_FAILED
    );
    assert!(!b.retryable(seq).unwrap(), "no clock to fetch it under, nothing to retry");
}

#[test]
fn an_attachment_whose_file_is_gone_uploads_no_more() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, seq) = staged(dir.path());
    let file_id = a.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
    std::fs::remove_file(dir.path().join(&file_id)).unwrap();
    // Still uploading: the job cannot even start.
    assert!(matches!(a.attachment_upload_target(seq), Err(ChatError::AttachmentFileGone)));

    a.fail_attachment(seq, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
    assert_eq!(a.plan_retry(seq).unwrap(), Some(RetryPlan::FileGone), "nothing was uploaded");
    assert!(a.retryable(seq).unwrap(), "retryable only asks plan_retry, which still answers FileGone");

    // Uploaded once, the message out, the file lost: the relays have
    // it, so the way back is a download (docs/15 §6.3).
    let locations = vec![attachment::blob_location(&libp2p::PeerId::random(), &[0x11; 32])];
    a.finish_attachment(seq, locations, NOW + 86_400_000).unwrap().expect("sent");
    let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!(row.state, crate::state::STATE_R0, "sent, in flight");
    a.store().chat_set_outbound_state(seq, crate::state::STATE_R4, NOW).unwrap();
    assert_eq!(a.plan_retry(seq).unwrap(), Some(RetryPlan::Download));
}

#[test]
fn an_attachment_with_only_foreign_locations_fails_with_9001_and_is_not_retryable() {
    // Review Focus 5: the message landed, but nothing this build can
    // fetch is left to try — the retry button must not come back.
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    let mut meta = attachment_meta();
    meta.locations = vec!["https://example.com/a".to_string()];
    let envelope = seal(&mut a, &ChatPayload::attachment(meta));
    let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    b.store()
        .chat_set_attachment_state(seq, ATTACHMENT_FAILED, 0, ATTACHMENT_FAIL_NO_LOCATION, NOW)
        .unwrap();
    assert_eq!(b.plan_retry(seq).unwrap(), None);
    assert!(!b.retryable(seq).unwrap(), "no address to try again");
}
