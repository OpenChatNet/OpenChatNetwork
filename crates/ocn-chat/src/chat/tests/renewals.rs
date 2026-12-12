//! Profile asks, pictures and nicknames, and ticket renewal.
use super::support::*;
use super::support_requests::*;
use super::*;

#[test]
fn a_removed_conversation_comes_back_on_a_chat_only() {
    let (mut a, mut b, ua, _ub) = established_pair();
    b.delete_conversations(&[GROUP]).unwrap();

    // An Ack of a message this side no longer has: stays removed.
    let device_key = a.identity.device.public_key();
    let ack = seal_from(&mut a, &ChatPayload::ack([42u8; 32], device_key).encode());
    assert!(b.receive_envelope(&ack).unwrap().is_empty());
    assert!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "an Ack does not bring it back");

    // A Profile push: stays removed, still silent.
    let stamp = now_ms();
    assert!(b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "image/jpeg", stamp)).unwrap().is_empty());
    assert!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "nor does a Profile");

    // A Chat: back on the list, and it is the same row (not a rebuilt one).
    let events = b.receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"back").encode())).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]));
    let row = b.store().chat_get_conversation(GROUP).unwrap().unwrap();
    assert!(!row.hidden, "a Chat does");
    assert_eq!(row.peer_user_id, Some(ua));

    // A listed conversation changes nothing on a Chat.
    let events = b.receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"again").encode())).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]));
    assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden);
}

#[test]
fn a_removed_expired_conversation_comes_back_still_expired() {
    // Review Focus 4: expiry follows the ticket, never the flag.
    let (mut a, mut b, _ua, _ub) = established_pair();
    arm(&mut a, now_ms() + 30 * DAY);
    arm(&mut b, now_ms() + 1_000);
    b.advance_clock(2_000);
    assert!(b.ticket_expired(GROUP, b.now()));
    b.delete_conversations(&[GROUP]).unwrap();

    let events = b
        .receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"back").encode()))
        .expect("the Chat lands");
    assert!(matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]));
    assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "back on the list");
    assert!(b.ticket_expired(GROUP, b.now()), "and still expired");
}

#[test]
fn a_late_relay_answer_for_a_cleared_row_is_ignored() {
    // Review Focus 1: `send_message` hands the envelope to the relays
    // while a clear can run in between. The answer that comes back for
    // a row that is gone is not an error any more.
    let (mut a, _b, _ua, _ub) = established_pair();
    let (seq, _env, _t) = a.send_message(GROUP, b"gone soon").expect("send");
    assert_eq!(a.clear_history(&[GROUP]).unwrap().1.messages, 1);

    assert!(matches!(a.on_submit_accepted(seq, true), Ok(None)));
    let events = a.on_submit_round(seq, &[None, None]).expect("a round for a row that is gone is not an error");
    assert!(events.is_empty());
}

#[test]
fn an_ack_for_a_cleared_message_lands_without_error() {
    // Review Focus 2: the ack of a row the clear took neither errors
    // the receive loop nor emits. Its row stays behind, orphaned and
    // bounded (ruling P12).
    let (mut a, mut b, _ua, _ub) = established_pair();
    let (seq, env, _t) = a.send_message(GROUP, b"ack me").expect("send");
    let message_id = a.store().chat_get_outbound(seq).unwrap().unwrap().message_id;
    a.clear_history(&[GROUP]).unwrap();

    b.receive_envelope(&env).expect("b gets it");
    let acks = b.take_pending_envelopes();
    assert_eq!(acks.len(), 2, "auto-ack, then the profile request");
    let events = a.receive_envelope(&acks[0]).expect("a takes the late ack");
    assert!(events.is_empty());
    assert_eq!(a.store().chat_count_acks(message_id).unwrap(), 1, "kept, orphaned, harmless");
}

#[test]
fn a_profile_push_reaches_the_peer_and_stays_silent() {
    let (mut a, mut b, ua, ub) = established_pair();
    // A second DM with the same peer is still pending: not a target.
    seed_row(&a, [6u8; 32], "dm", true, Some(ub));
    let stamp = now_ms();

    let events = a.set_own_profile(stamp, Some("Ada"), None).expect("set");

    assert!(
        matches!(events.as_slice(), [ChatEvent::ConversationUpdated { group_id: GROUP }]),
        "each pushed DM is announced, and only those"
    );
    let queue = a.take_pending_envelopes();
    assert_eq!(queue.len(), 1, "one push per established DM");

    let events = b.receive_envelope(&queue[0]).expect("b receives");

    assert!(matches!(events.as_slice(), [ChatEvent::ConversationUpdated { group_id: GROUP }]));
    assert!(b.timeline(GROUP).expect("timeline").is_empty(), "nothing lands in the timeline");
    let row = b.store().chat_get_profile(ua).expect("profile").expect("stored");
    assert_eq!(row.nickname, "Ada");
    assert_eq!(row.updated_at_ms, stamp);
    assert!(row.avatar.is_none());
    assert!(b.take_pending_envelopes().is_empty(), "a Profile is neither acked nor answered");
}

#[test]
fn clearing_the_picture_is_a_newer_profile() {
    let (mut a, mut b, ua, _) = established_pair();
    let picture = crate::profile::fixtures::jpeg(64, 64);
    let stamp = now_ms();
    a.set_own_profile(stamp, Some("Ada"), Some((&picture, "image/jpeg"))).expect("set with picture");
    a.set_own_profile(stamp, Some("Ada"), None).expect("clear picture");

    let own = a.store().chat_get_profile(ua).unwrap().unwrap();
    assert!(own.avatar.is_none());
    assert_eq!(own.updated_at_ms, stamp + 1, "two changes in one millisecond still move forward");
    let queue = a.take_pending_envelopes();
    assert_eq!(queue.len(), 2);
    b.receive_envelope(&queue[0]).unwrap();
    b.receive_envelope(&queue[1]).unwrap();
    let got = b.store().chat_get_profile(ua).unwrap().unwrap();
    assert!(got.avatar.is_none(), "the clear reaches the peer");
    assert_eq!(got.updated_at_ms, stamp + 1);
}

#[test]
fn the_joiner_pushes_their_profile_when_they_join() {
    // b invited and holds the pending row; a joins on the welcome.
    let (mut a, mut b, group_id, welcome) = pending_pair();
    let ua = a.user_id();
    a.set_own_profile(now_ms(), Some("Ada"), None).expect("set");
    assert!(a.take_pending_envelopes().is_empty(), "a pending DM is not pushed to");

    let events = a.receive_envelope(&welcome).expect("a joins");

    assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]));
    let queue = a.take_pending_envelopes();
    assert_eq!(queue.len(), 2, "joining pushes the joiner's profile, then the invite-accepted notice");
    let events = b.receive_envelope(&queue[0]).expect("b receives");
    assert!(matches!(events.as_slice(), [ChatEvent::ConversationUpdated { .. }]));
    assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada");
    assert!(
        b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer,
        "a Profile alone does not establish the inviter's side"
    );
    let events = b.receive_envelope(&queue[1]).expect("the notice lands");
    assert!(matches!(events.as_slice(), [ChatEvent::InviteAccepted { .. }]));
    assert!(!b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer);
}

#[test]
fn the_inviter_pushes_once_the_peer_speaks_first() {
    let (mut a, mut b, ua, ub) = dm_pair();
    // a stands in for the inviter: a pending row, a profile, no sign of b yet.
    seed_row(&a, GROUP, "dm", true, Some(ub));
    seed_row(&b, GROUP, "dm", false, Some(ua));
    a.set_own_profile(now_ms(), Some("Ada"), None).unwrap();
    assert!(a.take_pending_envelopes().is_empty());
    b.set_own_profile(now_ms(), Some("Grace"), None).unwrap();
    let _ = b.take_pending_envelopes();
    let hello = seal_from(&mut b, &ChatPayload::chat(b"hi").encode());

    let events = a.receive_envelope(&hello).expect("a receives");

    assert!(matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]));
    let queue = a.take_pending_envelopes();
    assert_eq!(queue.len(), 3, "profile push on the flip, ack, profile request");
    b.receive_envelope(&queue[0]).unwrap();
    b.receive_envelope(&queue[1]).unwrap();
    b.receive_envelope(&queue[2]).unwrap();
    assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada", "the flip pushed a's profile");
    let reply = b.take_pending_envelopes();
    assert_eq!(reply.len(), 1, "the ack is swallowed silently; only the request is answered");
    let events = a.receive_envelope(&reply[0]).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::ConversationUpdated { .. }]));
    assert_eq!(a.store().chat_get_profile(ub).unwrap().unwrap().nickname, "Grace");
}

#[test]
fn the_first_chat_from_a_peer_asks_for_their_profile_once_a_run() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let first = seal_from(&mut b, &ChatPayload::chat(b"one").encode());
    let second = seal_from(&mut b, &ChatPayload::chat(b"two").encode());

    a.receive_envelope(&first).unwrap();
    assert_eq!(a.take_pending_envelopes().len(), 2, "ack, then the request");
    a.receive_envelope(&second).unwrap();
    assert_eq!(a.take_pending_envelopes().len(), 1, "the second message only gets its ack");
}

#[test]
fn a_first_chat_in_a_group_asks_too_and_the_ask_is_shared_with_the_dm() {
    // The pull runs on groups like on DMs (V1.2 spec §6.1); the one
    // ask of this run is per peer, whichever chat spent it.
    let (mut a, mut b, _ua, ub) = dm_pair();
    seed_row(&a, GROUP, "group", false, Some(ub));
    let hello = seal_from(&mut b, &ChatPayload::chat(b"hi").encode());

    a.receive_envelope(&hello).unwrap();
    assert_eq!(a.take_pending_envelopes().len(), 1, "the request only: a group is not acked (spec §6.3)");

    // The same peer in a DM: the ask of this run is spent.
    seed_row(&a, GROUP, "dm", false, Some(ub));
    let again = seal_from(&mut b, &ChatPayload::chat(b"hi again").encode());
    a.receive_envelope(&again).unwrap();
    assert_eq!(a.take_pending_envelopes().len(), 1, "the ack only");
}

#[test]
fn an_ack_does_not_trigger_a_profile_request() {
    // b has a profile, so a wrongly queued request would come back as a reply.
    let (mut a, mut b, _ua, _ub) = established_pair();
    // A year on the fixture ticket: outside the renewal window (V1.1-C), no ticket request joins in.
    b.set_own_profile(now_ms(), Some("Grace"), None).unwrap();
    let _ = b.take_pending_envelopes();
    let hello = seal_from(&mut b, &ChatPayload::chat(b"hi").encode());
    a.receive_envelope(&hello).unwrap();
    let ack = a.take_pending_envelopes().remove(0);

    b.receive_envelope(&ack).unwrap();

    assert!(b.take_pending_envelopes().is_empty(), "an ack asks nothing");
    let chat = seal_from(&mut a, &ChatPayload::chat(b"hi back").encode());
    b.receive_envelope(&chat).unwrap();
    assert_eq!(b.take_pending_envelopes().len(), 2, "a Chat does");
}

#[test]
fn a_request_is_answered_only_with_something_newer() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let stamp = now_ms();
    a.set_own_profile(stamp, Some("Ada"), None).unwrap();
    b.set_own_profile(stamp, Some("Grace"), None).unwrap();
    let _ = a.take_pending_envelopes();
    let _ = b.take_pending_envelopes();

    // a holds nothing about b.
    b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();
    assert_eq!(b.take_pending_envelopes().len(), 1, "b has something newer than nothing");
    // a holds b's current stamp.
    b.advance_clock(PROFILE_REPLY_COOLDOWN_MS);
    b.receive_envelope(&sealed_request(&mut a, stamp)).unwrap();
    assert!(b.take_pending_envelopes().is_empty(), "nothing newer than the known stamp");
    // a claims a stamp from the future.
    b.advance_clock(PROFILE_REPLY_COOLDOWN_MS);
    b.receive_envelope(&sealed_request(&mut a, stamp + 5)).unwrap();
    assert!(b.take_pending_envelopes().is_empty());
}

#[test]
fn a_request_to_someone_without_a_profile_gets_no_answer() {
    let (mut a, mut b, _ua, _ub) = established_pair();

    b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();

    assert!(b.take_pending_envelopes().is_empty(), "no profile, nothing to push");
}

#[test]
fn a_replayed_or_stale_profile_changes_nothing() {
    let (mut a, mut b, ua, _) = established_pair();
    let stamp = now_ms();
    a.set_own_profile(stamp, Some("Ada"), None).unwrap();
    b.receive_envelope(&a.take_pending_envelopes().remove(0)).unwrap();
    let first = b.store().chat_get_profile(ua).unwrap().unwrap();

    let again = b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "", stamp)).unwrap();
    let older = b.receive_envelope(&sealed_profile(&mut a, "Old", &[], "", stamp - 1)).unwrap();

    assert!(again.is_empty(), "an equal stamp is not newer: no event");
    assert!(older.is_empty(), "nor is an older one");
    let row = b.store().chat_get_profile(ua).unwrap().unwrap();
    assert_eq!(row.nickname, "Ada");
    assert_eq!(row.received_at_ms, first.received_at_ms, "and nothing was written");
}

#[test]
fn a_local_picture_is_set_and_cleared_only_on_a_dm() {
    let (mut a, _b, _ua, _ub) = established_pair();
    seed_row(&a, [6u8; 32], "group", false, None);
    let picture = crate::profile::fixtures::jpeg(64, 64);
    let png = b"\x89PNG\r\n\x1a\n".to_vec();

    a.set_local_avatar(GROUP, Some((&picture, "image/jpeg")), NOW).unwrap();
    let row = a.store().chat_get_conversation(GROUP).unwrap().unwrap();
    assert_eq!(row.local_avatar.as_deref(), Some(picture.as_slice()));
    assert_eq!(row.local_avatar_mime.as_deref(), Some("image/jpeg"));
    assert_eq!(row.local_avatar_updated_at_ms, Some(NOW));
    a.set_local_avatar(GROUP, None, NOW + 1).unwrap();
    let row = a.store().chat_get_conversation(GROUP).unwrap().unwrap();
    assert!(row.local_avatar.is_none(), "cleared");
    assert!(
        matches!(a.set_local_avatar([6u8; 32], Some((&picture, "image/jpeg")), NOW), Err(ChatError::NotFound)),
        "a group has no local picture"
    );
    assert!(
        matches!(a.set_local_avatar([8u8; 32], None, NOW), Err(ChatError::NotFound)),
        "nor an unknown conversation"
    );
    assert!(matches!(
        a.set_local_avatar(GROUP, Some((&png, "image/png")), NOW),
        Err(ChatError::Picture(PictureError::Invalid))
    ));
    assert!(a.store().chat_get_conversation(GROUP).unwrap().unwrap().local_avatar.is_none(), "the refused call changed nothing");
}

#[test]
fn a_profile_for_a_row_without_a_peer_fills_it_in() {
    // The inviter removed the invite; the joiner's push still lands
    // before any message rebuilds the row on the inviter's side.
    let (mut a, mut b, ua, _ub) = dm_pair();
    seed_row(&b, GROUP, "dm", false, None);

    let events = b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "", now_ms())).unwrap();

    assert!(matches!(events.as_slice(), [ChatEvent::ConversationUpdated { group_id: GROUP }]));
    assert_eq!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().peer_user_id, Some(ua));
    assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada");
}

#[test]
fn startup_backfills_peers_and_clears_default_short_ids() {
    let (mut a, _b, ua, ub) = dm_pair();
    let mut named = ChatConversationRow {
        group_id: GROUP,
        kind: "dm".into(),
        display_name: Some(display_name_for(&ub)),
        note: None,
        pending_peer: false,
        created_at_ms: NOW,
        peer_user_id: None,
        local_avatar: None,
        local_avatar_mime: None,
        local_avatar_updated_at_ms: None,
        hidden: false,
    };
    a.store().chat_upsert_conversation(&named).unwrap();
    // A row whose MLS group is gone on this device.
    named.group_id = [8u8; 32];
    named.display_name = Some("Alice".into());
    a.store().chat_upsert_conversation(&named).unwrap();
    // A remark that happens to look like a short id for an unrelated
    // peer stays: the row already knows its peer.
    let mut remarked = named.clone();
    remarked.group_id = [5u8; 32];
    remarked.display_name = Some("0b0b0b0b".into());
    remarked.peer_user_id = Some(ua);
    a.store().chat_upsert_conversation(&remarked).unwrap();

    a.migrate_conversation_peers().unwrap();

    let row = a.store().chat_get_conversation(GROUP).unwrap().unwrap();
    assert_eq!(row.peer_user_id, Some(ub));
    assert_eq!(row.display_name, None, "the default short id was never a remark");
    let row = a.store().chat_get_conversation([8u8; 32]).unwrap().unwrap();
    assert_eq!(row.peer_user_id, None, "no MLS group to read: left for the next start");
    assert_eq!(row.display_name.as_deref(), Some("Alice"));
    let row = a.store().chat_get_conversation([5u8; 32]).unwrap().unwrap();
    assert_eq!(row.display_name.as_deref(), Some("0b0b0b0b"), "a row that already knows its peer is not revisited");
}

#[test]
fn replies_to_the_same_peer_are_at_least_60_seconds_apart() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    b.set_own_profile(now_ms(), Some("Grace"), None).unwrap();
    let _ = b.take_pending_envelopes();

    b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();
    assert_eq!(b.take_pending_envelopes().len(), 1, "the first ask is answered");
    b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();
    assert!(b.take_pending_envelopes().is_empty(), "the second one is inside the cooldown");
    b.advance_clock(PROFILE_REPLY_COOLDOWN_MS);
    b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();
    assert_eq!(b.take_pending_envelopes().len(), 1, "after the cooldown it is answered again");
}

#[test]
fn stamps_outside_the_window_are_dropped() {
    let (mut a, mut b, ua, _) = established_pair();
    let now = now_ms();

    b.receive_envelope(&sealed_profile(&mut a, "Card", &[], "", 0)).unwrap();
    assert!(b.store().chat_get_profile(ua).unwrap().is_none(), "zero is reserved for the identity-card hint");
    b.receive_envelope(&sealed_profile(&mut a, "Early", &[], "", now + PROFILE_FUTURE_SLACK_MS)).unwrap();
    assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Early", "the bound itself is inside");
    b.receive_envelope(&sealed_profile(&mut a, "Late", &[], "", now + PROFILE_FUTURE_SLACK_MS + 60_000)).unwrap();
    assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Early", "past now + 24h is dropped");
}

#[test]
fn an_invalid_picture_drops_the_whole_profile() {
    let (mut a, mut b, ua, _) = established_pair();
    let png = b"\x89PNG\r\n\x1a\n".to_vec();
    let mut oversized = crate::profile::fixtures::jpeg(64, 64);
    oversized.resize(RECEIVE_AVATAR_MAX_BYTES + 1, 0);
    let cases: [(&str, Vec<u8>, &str); 6] = [
        ("PNG bytes called WebP", png.clone(), "image/webp"),
        ("a MIME outside the whitelist", png, "image/png"),
        ("over 16 KB", oversized, "image/jpeg"),
        ("513 pixels wide", crate::profile::fixtures::jpeg(513, 64), "image/jpeg"),
        ("a header that declares nothing", crate::profile::fixtures::jpeg(64, 64)[..8].to_vec(), "image/jpeg"),
        ("bytes with an empty MIME", crate::profile::fixtures::jpeg(64, 64), ""),
    ];
    let mut stamp = now_ms();

    for (label, bytes, mime) in cases {
        let events = b.receive_envelope(&sealed_profile(&mut a, "Mallory", &bytes, mime, stamp)).unwrap();
        assert!(events.is_empty(), "{label}: dropped without an event");
        assert!(b.store().chat_get_profile(ua).unwrap().is_none(), "{label}: nothing stored");
        stamp += 1;
    }

    let picture = crate::profile::fixtures::jpeg(64, 64);
    let events = b.receive_envelope(&sealed_profile(&mut a, "Ada", &picture, "image/jpeg", stamp)).unwrap();
    assert_eq!(events.len(), 1, "a good one right after is stored");
    assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().avatar.as_deref(), Some(picture.as_slice()));
}

#[test]
fn a_nickname_is_cleaned_on_receive() {
    let (mut a, mut b, ua, _) = established_pair();
    let stamp = now_ms();

    b.receive_envelope(&sealed_profile(&mut a, "  Ada\u{202E}lp\u{200B}  ", &[], "", stamp)).unwrap();
    assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Adalp");
    b.receive_envelope(&sealed_profile(&mut a, "\u{200B}\u{202A}", &[], "", stamp + 1)).unwrap();
    assert_eq!(
        b.store().chat_get_profile(ua).unwrap().unwrap().nickname,
        "",
        "what cleans to nothing is stored as no nickname"
    );
}

#[test]
fn a_picture_between_the_own_and_received_limits() {
    let (mut a, mut b, ua, _) = established_pair();
    let mut bytes = crate::profile::fixtures::jpeg(64, 64);
    bytes.resize(OWN_AVATAR_MAX_BYTES + 512, 0); // 15.5 KB

    let err = a.set_own_profile(now_ms(), Some("Ada"), Some((&bytes, "image/jpeg"))).unwrap_err();

    assert!(matches!(err, ChatError::Picture(PictureError::TooLarge)), "{err:?}");
    assert!(a.store().chat_get_profile(ua).unwrap().is_none(), "a refused set stores nothing");
    assert!(a.take_pending_envelopes().is_empty(), "and pushes nothing");
    b.receive_envelope(&sealed_profile(&mut a, "Ada", &bytes, "image/jpeg", now_ms())).unwrap();
    assert_eq!(
        b.store().chat_get_profile(ua).unwrap().unwrap().avatar.as_ref().unwrap().len(),
        OWN_AVATAR_MAX_BYTES + 512,
        "too big to set, legal to receive"
    );
}

#[test]
fn an_invalid_own_picture_is_refused_and_nothing_is_stored() {
    let (mut a, _b, ua, _) = established_pair();
    let png = b"\x89PNG\r\n\x1a\n".to_vec();

    let err = a.set_own_profile(now_ms(), Some("Ada"), Some((&png, "image/png"))).unwrap_err();

    assert!(matches!(err, ChatError::Picture(PictureError::Invalid)), "{err:?}");
    assert!(a.store().chat_get_profile(ua).unwrap().is_none());
    // A nickname that cleans to nothing is no nickname.
    a.set_own_profile(now_ms(), Some("\u{200B}"), None).unwrap();
    assert_eq!(a.store().chat_get_profile(ua).unwrap().unwrap().nickname, "");
}

#[test]
fn a_profile_on_a_group_is_kept_and_refreshes_it() {
    let (mut a, mut b, ua, _) = dm_pair();
    // A row the user has as a group conversation (V1.2 spec §6.1).
    seed_row(&b, GROUP, "group", false, None);

    let events = b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "", now_ms())).unwrap();

    assert!(
        events.iter().any(|e| matches!(e, ChatEvent::GroupUpdated { group_id: g } if *g == GROUP)),
        "{events:?}"
    );
    assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada");
}

#[test]
fn a_profile_on_a_three_member_group_is_dropped() {
    // Fixture as in a_restored_row_for_a_three_member_group_is_a_group.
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
    assert!(matches!(
        c.mls.handle_envelope(&welcome, &a.identity.device.public_key()).expect("c joins"),
        Handled::JoinCompleted { .. }
    ));
    let info = a.mls.export_group_info_bytes(&sa, GROUP).expect("export");
    let card = crate::card::build_group_invite_card(&info, &ticket_for(&a.identity.root, &b.identity, &route_ids));
    let (_commit, _group_id) = b.join_group_from_qr(&card.encode()).expect("join");
    // b holds no conversation row for the group: only the member count speaks.
    b.store().chat_discard_pending_invite(GROUP).expect("discard");

    let events = b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "", now_ms())).unwrap();

    assert!(events.is_empty());
    assert!(b.store().chat_list_profiles().unwrap().is_empty(), "no user row was written for a group");
}

#[test]
fn a_pending_contact_shows_the_signed_card_nickname() {
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let ua = a.user_id();
    a.set_own_profile(now_ms(), Some("  Ada\u{202E}  "), None).unwrap();
    let card = a
        .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
        .expect("card");

    b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
        .expect("add contact");

    let row = b.store().chat_get_profile(ua).unwrap().expect("hint adopted");
    assert_eq!(row.nickname, "Ada", "cleaned");
    assert_eq!(row.updated_at_ms, 0, "a hint, not a synced profile");

    // A profile already held — from an earlier card or a sync — stays.
    // (The first invite goes first: a second card is otherwise refused
    // as a repeat, see the one-conversation-per-contact tests.)
    b.store().chat_discard_pending_invite([4u8; 32]).expect("discard");
    a.set_own_profile(now_ms(), Some("Ada II"), None).unwrap();
    let card = a
        .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
        .expect("card");
    b.add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [5u8; 32])
        .expect("add contact again");
    assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada");

    // A card without a usable hint adopts nothing.
    let mut c = fresh_core(23);
    let uc = c.user_id();
    let card = c
        .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
        .expect("card");
    b.add_contact_from_qr(&card.encode(), NOW, [7u8; 32], [5u8; 32])
        .expect("add a third");
    assert!(b.store().chat_get_profile(uc).unwrap().is_none());
}

// ---- The renewal tick (V1.1-C spec §5). The tick takes its `now` as a
// ---- parameter and stamps with it, so every assertion below is exact.

#[test]
fn nothing_is_pushed_or_requested_outside_the_window() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut a, now + 200 * DAY);
    arm(&mut b, now + 200 * DAY);
    for core in [&mut a, &mut b] {
        let events = core.maintain_tickets(now).expect("tick");
        assert!(events.is_empty(), "the tick itself is silent");
        assert!(core.pending_envelopes.is_empty(), "200 days left: nothing to do");
    }
    assert!(a.renew_pushed.is_empty());
    assert!(b.renew_requested.is_empty());
}

/// Review Focus "also pinned": a pending invite and a row whose MLS
/// group is gone are skipped; the conversation behind them still asks.
#[test]
fn conversations_without_a_ticket_are_skipped_without_an_error() {
    let (_a, mut b, _ua, ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 10 * DAY);
    seed_row(&b, [6u8; 32], "dm", true, None);
    seed_row(&b, [8u8; 32], "dm", false, Some(ub));
    let events = b.maintain_tickets(now).expect("a row without a group is not an error");
    assert!(events.is_empty());
    assert_eq!(b.pending_envelopes.len(), 1, "only GROUP asked");
    assert_eq!(b.renew_requested, HashMap::from([(GROUP, now)]));
}

#[test]
fn an_issuer_in_the_window_renews_itself_and_pushes_one_ticket_per_roster_device() {
    let (mut a, _b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut a, now + 30 * DAY);
    let events = a.maintain_tickets(now).expect("tick");
    assert!(events.is_empty(), "a push is silent");
    assert_eq!(a.renew_pushed.get(&GROUP), Some(&now));
    assert_eq!(a.pending_envelopes.len(), 1, "one envelope carries the whole roster");
    let claims = claims_of(&a.mls.current_route_ticket(GROUP).unwrap());
    assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
    assert!(!a.self_minted_expired.contains(&GROUP), "nothing was marked");
    // The payload binds every roster device once, ours included.
    let route = dm_route();
    let ChatPayload { kind: Some(Kind::TicketRenewal(renewal)) } =
        a.build_renewal(GROUP, route.route_id, route.route_salt, now).unwrap()
    else {
        panic!("a renewal");
    };
    let roster: Vec<Vec<u8>> = a
        .mls
        .members(GROUP)
        .unwrap()
        .into_iter()
        .map(|m| m.device_public_key.to_vec())
        .collect();
    assert_eq!(roster.len(), 2, "the dm_pair group has two devices");
    assert_eq!(renewal.tickets.len(), roster.len());
    let epoch = a.mls.epoch(GROUP).unwrap();
    for device in &roster {
        let binding = renewal
            .tickets
            .iter()
            .find(|b| &b.member_device_id == device)
            .unwrap_or_else(|| panic!("a binding for {device:?}"));
        let claims = verify_ticket(&binding.ticket, now, &route.route_id, epoch)
            .expect("a ticket valid on the route at the current epoch");
        assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
        assert_eq!(claims.epoch_max, u64::MAX);
    }
}

#[test]
fn the_push_is_throttled_to_once_a_day() {
    let (mut a, _b, _ua, _ub) = established_pair();
    let t0 = now_ms();
    arm(&mut a, t0 + 30 * DAY);
    a.maintain_tickets(t0).expect("tick");
    assert_eq!(a.pending_envelopes.len(), 1);
    a.take_pending_envelopes();
    // In the window again an hour later: the day's push is spent.
    arm(&mut a, t0 + 3_600_000 + 30 * DAY);
    a.maintain_tickets(t0 + 3_600_000).expect("tick");
    assert!(a.pending_envelopes.is_empty(), "not twice inside a day");
    // A day later: due again.
    arm(&mut a, t0 + 86_400_000 + 30 * DAY);
    a.maintain_tickets(t0 + 86_400_000).expect("tick");
    assert_eq!(a.pending_envelopes.len(), 1);
    assert_eq!(a.renew_pushed.get(&GROUP), Some(&(t0 + 86_400_000)));
}

/// Review Focus "also pinned": the mark set by the send-time self-mint
/// is spent by exactly one push.
#[test]
fn an_expired_issuer_that_self_minted_on_send_still_pushes_once() {
    let (mut a, _b, _ua, _ub) = established_pair();
    arm(&mut a, now_ms() + 1_000);
    a.advance_clock(2_000);
    a.send_message(GROUP, b"hi").expect("the issuer self-mints");
    assert!(a.self_minted_expired.contains(&GROUP));
    // A push an hour ago (the throttle would otherwise refuse).
    let hour_ago = a.now() - 3_600_000;
    a.renew_pushed.insert(GROUP, hour_ago);
    let now = a.now();
    a.maintain_tickets(now).expect("tick");
    assert_eq!(a.pending_envelopes.len(), 1, "the roster is told despite the throttle");
    assert!(!a.self_minted_expired.contains(&GROUP), "the mark is spent");
    assert_eq!(a.renew_pushed.get(&GROUP), Some(&now));
    a.take_pending_envelopes();
    a.maintain_tickets(now + 3_600_000).expect("tick");
    assert!(a.pending_envelopes.is_empty(), "not a second time");
}

#[test]
fn a_member_in_the_window_asks_for_a_renewal_once_an_hour() {
    let (_a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 10 * DAY);
    b.maintain_tickets(now).expect("tick");
    assert_eq!(b.pending_envelopes.len(), 1, "one request");
    assert_eq!(b.renew_requested.get(&GROUP), Some(&now));
    assert!(b.renew_pushed.is_empty(), "a member never pushes");
    b.maintain_tickets(now + 3_599_000).expect("tick");
    assert_eq!(b.pending_envelopes.len(), 1, "inside the hour: silent");
    b.maintain_tickets(now + 3_600_000).expect("tick");
    assert_eq!(b.pending_envelopes.len(), 2, "the hour passed: asks again");
    assert_eq!(b.renew_requested.get(&GROUP), Some(&(now + 3_600_000)));
}

/// The real push end to end: the issuer's tick produces the envelope
/// the member installs, with nothing in the timeline.
#[test]
fn a_valid_renewal_installs_and_says_nothing() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut a, now + 30 * DAY);
    arm(&mut b, now + 30 * DAY);
    a.maintain_tickets(now).expect("the issuer's tick");
    let envelopes = a.take_pending_envelopes();
    assert_eq!(envelopes.len(), 1);
    let events = b.receive_envelope(&envelopes[0]).expect("received");
    assert!(events.is_empty(), "silent: no event while the ticket was still valid");
    let claims = claims_of(&b.mls.current_route_ticket(GROUP).unwrap());
    assert_eq!(claims.route_id, dm_route().route_id);
    assert_eq!(claims.member_device_id, b.identity.device.public_key().to_vec());
    assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
    assert_eq!(b.store().chat_list_outbound(GROUP).unwrap().len(), 0, "no timeline row");
}

#[test]
fn a_binding_for_another_device_is_ignored() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 10 * DAY);
    let mut binding = binding_for(&b, fresh_ticket(&b, now, |_| {}));
    binding.member_device_id = vec![0xEE; 32];
    let env = sealed_renewal(&mut a, vec![binding]);
    assert!(b.receive_envelope(&env).expect("received").is_empty());
    assert_eq!(
        claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
        now + 10 * DAY,
        "the ticket in effect is unchanged"
    );
}

/// Review Focus 2: ours is found by device id, not taken first.
#[test]
fn the_binding_for_this_device_is_picked_from_many() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 10 * DAY);
    let route = dm_route();
    let ticket = |core: &ChatCore| {
        ocn_core::ticket::member_ticket(
            &dm_issuer(),
            route.route_id,
            route.route_salt,
            &core.identity.root.user_id(),
            &core.identity.device.public_key(),
            &ocn_net_peer_id_bytes(&core.identity.device.public_key()),
            0,
            u64::MAX,
            now,
        )
    };
    // The issuer's own binding sits first.
    let tickets = vec![binding_for(&a, ticket(&a)), binding_for(&b, ticket(&b))];
    let env = sealed_renewal(&mut a, tickets);
    assert!(b.receive_envelope(&env).expect("received").is_empty());
    let claims = claims_of(&b.mls.current_route_ticket(GROUP).unwrap());
    assert_eq!(claims.member_device_id, b.identity.device.public_key().to_vec());
    assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
}
