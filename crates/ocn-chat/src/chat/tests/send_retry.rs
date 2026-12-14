//! Routes that heal, tickets and rate limits on the send rounds, failed sends, cleared history.
use super::support::*;
use super::support_relays::*;
use super::support_requests::*;
use super::*;

/// V1.2 spec §5.3: the rotation armed but never installed here is
/// rebuilt and installed; inside the window the owner re-sends the
/// control (and an unconfirmed commit) every tick; past the deadline
/// the old route retires and the row's rotation clears.
#[test]
fn maintain_routes_self_heals_resends_and_retires() {
    let (mut a, _members, group_id, _ua, ids, _dms) = trio();
    // The kick landed and the control was built, but the install
    // never ran (a restart in between): OldOnly + armed.
    let leaf = a
        .group_members(group_id)
        .expect("members")
        .into_iter()
        .find(|m| m.user_id == ids[1])
        .expect("victim")
        .leaf_index;
    let signer = OcnSigner::new(&a.identity.device);
    let prepared = a.mls.kick(&signer, &a.identity.root, group_id, &[leaf], [0xEE; 32], NOW).expect("kick");
    let _ = a.mls.group_control_envelope(&signer, &a.identity.root, group_id, NOW).expect("control built, never installed");
    let _ = a.take_pending_envelopes();
    assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::OldOnly), "no window yet");
    assert!(a.mls.pending_route(group_id).expect("pending route").is_some(), "but armed");

    let events = a.maintain_routes(NOW).expect("tick");
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "self-heal");
    let RoutePhase::DualTrack { route_id_old, .. } = a.mls.route_phase(group_id, NOW).expect("phase") else {
        panic!("the window is installed now");
    };
    let pending = a.take_pending_envelopes();
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 1, "the unconfirmed commit rides again");
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::GroupControl as i32).count(), 1, "so does the rebuilt control");

    a.on_envelope_accepted(&prepared.commit_envelope).expect("accepted");
    assert!(a.mls.pending_commit(group_id).expect("pending commit").is_none());
    let events = a.maintain_routes(NOW + 30_000).expect("tick");
    assert!(events.is_empty(), "inside the window nothing is reported");
    let pending = a.take_pending_envelopes();
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 0);
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::GroupControl as i32).count(), 1, "the control still goes every tick");
    assert_eq!(a.old_route_targets(NOW).expect("targets"), vec![(group_id, route_id_old)], "the executor pulls the old route meanwhile");

    let events = a.maintain_routes(NOW + ocn_core::group_control::SWITCH_DEADLINE_MS).expect("tick");
    assert!(
        matches!(events.as_slice(), [ChatEvent::RouteRetired { group_id: g, route_id_old: r }] if *g == group_id && *r == route_id_old)
    );
    assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly));
    assert!(a.mls.pending_route(group_id).expect("pending route").is_none(), "cleared with the retirement");
    assert!(a.old_route_targets(NOW).expect("targets").is_empty());
    assert!(a.maintain_routes(NOW + 90_000).expect("tick").is_empty(), "idempotent afterwards");
}

/// Review round 1 (Important 2): R5 is "until a relay takes it", not
/// "until the window retires" — a commit no relay confirmed within the
/// 60 s window (the owner kicked offline and restarted, dropping the
/// in-memory queue) still goes out on every tick afterwards.
#[test]
fn a_pending_commit_is_resent_past_the_window() {
    let (mut a, _members, group_id, _ua, ids, _dms) = trio();
    owner_kicks(&mut a, group_id, ids[1]);
    let _ = a.take_pending_envelopes();
    assert!(a.mls.pending_commit(group_id).expect("pending").is_some(), "no relay took it");
    let events = a.maintain_routes(NOW + ocn_core::group_control::SWITCH_DEADLINE_MS).expect("deadline tick");
    assert!(matches!(events.as_slice(), [ChatEvent::RouteRetired { .. }]));
    let pending = a.take_pending_envelopes();
    assert_eq!(
        pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(),
        1,
        "the commit goes out together with the retirement"
    );
    let _ = a.take_pending_envelopes();
    let events = a.maintain_routes(NOW + 90_000).expect("tick");
    assert!(events.is_empty(), "nothing left to report");
    let pending = a.take_pending_envelopes();
    assert_eq!(
        pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(),
        1,
        "R5 keeps it going after the window"
    );
}

/// Review round 1 (Important 3): the group has rotated once already, so
/// its row carries the retired-history marker and every later armed
/// rotation reads NewOnly, not OldOnly — the NewOnly arm must heal it
/// all the same.
#[test]
fn self_heal_survives_a_retired_rotation() {
    let (mut a, members, group_id, _ua, ids, _dms) = trio();
    let mut members = members;
    let b = &mut members[0];
    // The first rotation: kicked, delivered, and its window retired.
    let _ = a.kick_member(group_id, ids[1], NOW).expect("kick C");
    let _ = deliver_all(&mut a, b);
    let events = a.maintain_routes(NOW + ocn_core::group_control::SWITCH_DEADLINE_MS).expect("retire tick");
    assert!(matches!(events.as_slice(), [ChatEvent::RouteRetired { .. }]));
    assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly));
    // The second rotation is armed but never installed (a restart in
    // between): the marker makes the phase read NewOnly.
    let leaf_b = a
        .group_members(group_id)
        .expect("members")
        .into_iter()
        .find(|m| m.user_id == ids[0])
        .expect("B")
        .leaf_index;
    let signer = OcnSigner::new(&a.identity.device);
    a.mls.kick(&signer, &a.identity.root, group_id, &[leaf_b], [0x11; 32], NOW).expect("arm the second rotation");
    let _ = a.mls.group_control_envelope(&signer, &a.identity.root, group_id, NOW).expect("control built, never installed");
    let _ = a.take_pending_envelopes();
    assert!(
        matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly),
        "a second rotation reads NewOnly, not OldOnly"
    );
    assert!(a.mls.pending_route(group_id).expect("pending route").is_some(), "but armed");

    let events = a.maintain_routes(NOW).expect("tick");
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "the NewOnly arm heals it");
    assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::DualTrack { .. }));
    let pending = a.take_pending_envelopes();
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 1, "the unconfirmed commit rides again");
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::GroupControl as i32).count(), 1, "so does the rebuilt control");
}

/// R4: the old route's pull uses the old route's ticket (the live
/// ticket is for the new route during a window).
#[tokio::test]
async fn resolve_gap_route_syncs_the_old_route_during_a_window() {
    use libp2p::PeerId;
    let (mut a, _members, group_id, _ua, ids, _dms) = trio();
    owner_kicks(&mut a, group_id, ids[1]);
    let RoutePhase::DualTrack { route_id_old, .. } = a.mls.route_phase(group_id, NOW).expect("phase") else {
        panic!("a window is open");
    };
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("old-route.db");
    let (mut svc, _mnemonic) =
        ChatService::open(None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db)
            .await
            .unwrap();
    svc.core = a;
    // No relay answers: the pass pulls nothing and must still not
    // fail — the ticket is what this pins.
    let relay = RelayInfo { peer_id: PeerId::random(), public_key: [0u8; 32], lan: false };
    let (summary, _events) = svc.resolve_gap_route(group_id, route_id_old, &[relay]).await.expect("old route sync");
    assert!(!summary.gaps_remaining);
    assert!(!svc.core.old_route_targets(NOW).expect("targets").is_empty(), "the window is still open");
}

/// V1.2 spec §6.2: every row names its sender (remark > nickname >
/// short id), the owner's own rows name the owner, and the system
/// lines come decoded. Spec §6.3: nothing in a group is acked.
#[test]
fn a_group_timeline_names_its_senders_and_words_its_lines() {
    let (mut a, mut b, group_id, ua, ub, dm) = joined_pair();
    // A remarks on B's DM; the synced nickname loses to it.
    let mut row = a
        .store()
        .chat_list_conversations()
        .expect("rows")
        .into_iter()
        .find(|r| r.kind == "dm" && r.peer_user_id == Some(ub))
        .expect("the DM");
    row.display_name = Some("Bea R".to_owned());
    a.store().chat_upsert_conversation(&row).expect("remark");
    // B's join push (profile, then the ask) reaches A over the group,
    // and A's answer rides back over it too.
    deliver_all(&mut b, &mut a);
    assert_eq!(a.store().chat_get_profile(ub).expect("profile").expect("synced").nickname, "Bea");
    deliver_dm(&mut a, &mut b, group_id);
    let (own_seq, own_env, _ticket) = a.send_message(group_id, b"hello").expect("send");
    let _ = b.receive_envelope(&own_env).expect("receive");
    let (_their_seq, their_env, _ticket) = b.send_message(group_id, b"hi there").expect("send");
    // A's answer to the ask rides back with nothing else: no ack.
    deliver_all(&mut b, &mut a);
    let _ = a.receive_envelope(&their_env).expect("receive");
    let items = a.timeline(group_id).expect("timeline");
    let own = items.iter().find(|i| i.local_seq == own_seq).expect("own row");
    assert_eq!(own.sender_user_id, Some(ua));
    assert_eq!(own.sender_name.as_deref(), Some("Ada"), "the own profile names the own rows");
    assert!(!own.inbound);
    // By body, not by seq: the two stores count their rows
    // independently, so B's local_seq is not A's row.
    let theirs = items.iter().find(|i| i.body == b"hi there".to_vec()).expect("their row");
    assert_eq!(theirs.sender_user_id, Some(ub), "the MLS-authenticated sender");
    assert_eq!(theirs.sender_name.as_deref(), Some("Bea R"), "a remark beats a synced nickname");
    assert_eq!(theirs.sender_avatar_updated_at_ms, None, "no picture synced");
    assert_eq!(own.acks, 0, "a group message is never acked (spec §6.3)");
    assert_eq!(theirs.acks, 0);
    let system: Vec<&TimelineItem> = items.iter().filter(|i| i.system.is_some()).collect();
    assert_eq!(system.len(), 1, "the created line");
    let line = system[0].system.as_ref().expect("decoded");
    assert_eq!(line.event, u32::from(SYSTEM_EVENT_CREATED));
    assert_eq!(line.actor_user_id, ua);
    assert_eq!(line.actor_name, "Ada");
    assert!(items.iter().all(|i| i.group_invite.is_none()), "the owner keeps no card in the group");
    // B's side: the card on the DM decodes with its status.
    let dm_items = b.timeline(dm).expect("timeline");
    let cards: Vec<&TimelineItem> = dm_items.iter().filter(|i| i.group_invite.is_some()).collect();
    assert_eq!(cards.len(), 1);
    let card = cards[0].group_invite.as_ref().expect("decoded");
    assert_eq!(card.target_group_id, group_id);
    assert_eq!(card.group_name, "Plans");
    assert_eq!(card.status, GROUP_INVITE_JOINED, "read live from the invite row");
    assert_eq!(card.inviter_name, "Ada");
    assert_eq!(cards[0].sender_user_id, Some(ua), "a card row names the inviter too");
}

/// V1.2 spec §6.1: a join pushes the profile and asks for the roster's;
/// a later change is pushed to the group like to a DM; a profile
/// heard in a group refreshes it (`GroupUpdated`).
#[test]
fn a_group_pushes_its_profile_on_join_and_replies_to_asks_in_the_group() {
    let (mut a, mut b, group_id, ua, ub, _dm) = joined_pair();
    let events = deliver_all(&mut b, &mut a);
    assert!(has(&events, &ChatEvent::GroupUpdated { group_id }), "a profile in a group refreshes it");
    assert_eq!(a.store().chat_get_profile(ub).expect("profile").expect("synced").nickname, "Bea");
    let events = deliver_all(&mut a, &mut b);
    assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
    assert_eq!(b.store().chat_get_profile(ua).expect("profile").expect("synced").nickname, "Ada");
    let _ = a.set_own_profile(now_ms() + 1_000, Some("Ada II"), None).expect("profile");
    // Only the group route: A's profile change also queued a DM push,
    // and the two carry the same stamp — first write wins, no event.
    let _ = deliver_dm(&mut a, &mut b, group_id);
    assert_eq!(b.store().chat_get_profile(ua).expect("profile").expect("synced").nickname, "Ada II", "the group hears the change");
    // Nothing goes to a group this side is done with (spec §6.1).
    let _ = a.kick_member(group_id, ub, NOW).expect("kick");
    deliver_all(&mut a, &mut b);
    b.store().chat_delete_profile(ua).expect("forget");
    let _ = b.set_own_profile(now_ms() + 2_000, Some("Bea II"), None).expect("profile");
    // B's DM with A still carries a push (that chat is alive); the
    // group this side is done with takes nothing.
    assert_eq!(queued_for(&mut b, group_id), 0, "a removed member pushes nowhere in the group");
}

/// V1.2 spec §6.5 + R18: deleting a group conversation hides the row
/// and keeps the group; one this side is done with takes its dead MLS
/// state along; `delete_contact` on a group answers `not_a_dm`.
#[test]
fn deleting_a_group_conversation_keeps_the_group_unless_this_side_is_done_with_it() {
    let (mut a, members, group_id, _ua, ids, _dms) = trio();
    let mut members = members;
    let (b, c) = members.split_at_mut(1);
    let b = &mut b[0];
    let c = &mut c[0];
    let (flagged, _stats) = a.delete_conversations(std::slice::from_ref(&group_id)).expect("delete");
    assert_eq!(flagged, 1);
    assert!(a.store().chat_get_conversation(group_id).expect("row").expect("kept").hidden);
    assert!(a.timeline(group_id).expect("timeline").is_empty());
    assert!(a.group_is_live(group_id).expect("live"), "the group itself stays");
    assert!(a.mls.conversation_row(&group_id).expect("row").is_some());
    assert!(matches!(a.delete_contact(group_id), Err(ChatError::NotADm)));
    // A removed member's delete drops the Inactive MLS state (R18).
    owner_kicks(&mut a, group_id, ids[1]);
    let _ = deliver_all(&mut a, c);
    assert!(!c.group_is_live(group_id).expect("done with it"));
    let _ = c.delete_conversations(std::slice::from_ref(&group_id)).expect("delete");
    assert!(c.mls.conversation_row(&group_id).expect("row").is_none(), "the dead MLS state went");
    assert!(c.store().chat_get_conversation(group_id).expect("row").expect("kept").hidden);
    assert!(matches!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED)), "the row is only hidden");
    // A live member's delete leaves MLS alone.
    let _ = b.delete_conversations(std::slice::from_ref(&group_id)).expect("delete");
    assert!(b.mls.conversation_row(&group_id).expect("row").is_some());
}

/// V1.2 spec §6.5: the deleted-contact tombstone holds on the DM and
/// only there — a group the two still share, even one down to the two
/// of them, is not theirs alone.
#[test]
fn a_deleted_contact_is_still_heard_in_a_shared_group() {
    let (mut a, members, group_id, _ua, ids, dms) = trio();
    let mut members = members;
    let (b, c) = members.split_at_mut(1);
    let b = &mut b[0];
    let c = &mut c[0];
    let _ = a.delete_contact(dms[0]).expect("delete contact");
    assert!(a.store().chat_is_deleted_contact(ids[0]).expect("tombstone"));
    assert!(matches!(a.established_dm_of(ids[0]), Err(ChatError::NotFound)), "the DM is gone");
    // Down to A and B: `dm_peer_of` would now say B — the row still
    // says group.
    a.kick_member(group_id, ids[1], NOW).expect("kick");
    broadcast(&mut a, &mut [b, c]);
    assert_eq!(a.group_members(group_id).expect("members").len(), 2);
    let (_seq, env, _ticket) = b.send_message(group_id, b"still here").expect("send");
    let events = a.receive_envelope(&env).expect("receive");
    assert!(
        matches!(events.as_slice(), [ChatEvent::MessageNew { group_id: g, inbound: true, .. }] if *g == group_id),
        "a shared group is not theirs alone"
    );
}

#[test]
fn create_group_names_the_group_and_lists_the_owner() {
    let (mut a, _contacts, ua, ids, dms) = owner_with_contacts(&[21, 22]);
    let (group_id, events) = a.create_group("  Plans  ", &[ids[0], ids[0], ids[1]], NOW).expect("create");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::GroupCreated { group_id: g } if *g == group_id)));
    let row = a.store().chat_get_conversation(group_id).expect("conv").expect("row");
    assert_eq!(row.kind, "group");
    assert_eq!(row.display_name.as_deref(), Some("Plans"), "cleaned");
    assert!(row.peer_user_id.is_none());
    assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(0));
    assert_eq!(a.store().chat_group_meta(group_id).expect("meta"), Some((Some("Plans".into()), NOW)));
    assert_eq!(a.store().chat_get_conversation(dms[0]).expect("dm").expect("row").kind, "dm", "the DM rows are untouched");
    let members = a.group_members(group_id).expect("members");
    assert_eq!(members.len(), 1, "the owner alone until the invites are taken");
    assert!(members[0].is_self);
    assert!(members[0].is_owner);
    assert_eq!(members[0].user_id, ua);
    assert_eq!(members[0].leaf_index, 0);
    assert_eq!(a.group_owner_user_id(group_id).expect("owner"), ua);
    assert!(a.anchors_route(group_id).expect("anchors"));
    let line = a.timeline(group_id).expect("timeline");
    assert_eq!(line.len(), 1, "one system row: created");
    assert_eq!(line[0].kind, CHAT_ROW_KIND_SYSTEM);
    assert!(!line[0].inbound);
    assert_eq!(line[0].state, crate::state::STATE_R4);
    let body = SystemRowBody::decode(line[0].body.as_slice()).expect("body");
    assert_eq!(body.event, u32::from(SYSTEM_EVENT_CREATED));
    assert_eq!(body.actor_user_id, ua.to_vec(), "the actor is always filled, own actions too");
    assert_eq!(a.take_pending_envelopes().len(), 2, "no system row on the wire: one invite card per member");
}

#[test]
fn create_group_rejects_a_bad_name_or_an_unknown_member() {
    let (mut a, _c, _ua, ids, _dms) = owner_with_contacts(&[21]);
    assert!(matches!(a.create_group("   ", &ids, NOW), Err(ChatError::InvalidGroupName)));
    let long = "x".repeat(64);
    assert!(matches!(a.create_group(&long, &ids, NOW), Err(ChatError::InvalidGroupName)));
    assert!(matches!(a.create_group("ok", &[], NOW), Err(ChatError::Malformed)));
    assert!(matches!(a.create_group("ok", &[[9u8; 32]], NOW), Err(ChatError::NotFound)));
    assert!(matches!(a.create_group("ok", &[[21u8; 32], [22u8; 32]], NOW), Err(ChatError::NotFound)), "the second contact does not exist: nothing is created");
    // Nothing half-made survives a refusal.
    assert!(a.store().chat_list_conversations().expect("rows").iter().all(|r| r.kind == "dm"));
}

#[test]
fn deliver_dm_moves_only_the_named_route_and_stashes_the_rest() {
    let (mut a, mut contacts, _ua, _ids, dms) = owner_with_contacts(&[21, 22]);
    // Both contacts chat with the owner: each receive queues an ack and
    // a profile request on its own DM route.
    let (_s0, env0, _t0) = contacts[0].send_message(dms[0], b"hi").expect("send 0");
    let (_s1, env1, _t1) = contacts[1].send_message(dms[1], b"yo").expect("send 1");
    a.receive_envelope(&env0).expect("receive 0");
    a.receive_envelope(&env1).expect("receive 1");
    let events = deliver_dm(&mut a, &mut contacts[0], dms[0]);
    assert!(events.iter().any(|e| matches!(e, ChatEvent::AckCount { acks: 1, .. })));
    assert_eq!(
        a.take_pending_envelopes().len(),
        2,
        "the other DM's ack and profile request stay queued"
    );
}

#[test]
fn a_non_issuer_with_an_expired_ticket_is_refused_and_writes_no_row() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut a, now + 30 * DAY);
    arm(&mut b, now + 1_000);
    let expired = b.mls.current_route_ticket(GROUP).unwrap();
    b.advance_clock(2_000);
    assert!(matches!(b.send_message(GROUP, b"hi"), Err(ChatError::TicketExpired)));
    assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty(), "no row was written");
    assert_eq!(
        b.mls.current_route_ticket(GROUP).unwrap().encode_to_vec(),
        expired.encode_to_vec(),
        "a member never mints"
    );
    assert!(b.ticket_expired(GROUP, b.now()));
}

#[test]
fn an_expired_issuer_self_mints_on_send_and_marks_the_push() {
    let (mut a, _b, _ua, _ub) = established_pair();
    arm(&mut a, now_ms() + 1_000);
    a.advance_clock(2_000);
    let (_seq, _envelope, ticket) = a.send_message(GROUP, b"hi").expect("the issuer self-mints");
    let claims = claims_of(&ticket);
    // The mint stamps with the core's own clock: pin the lifetime, not
    // the expiry against a `now` captured a moment earlier (ruling P12).
    assert_eq!(
        claims.expires_at_ms - claims.valid_from_ms,
        ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS + ocn_core::ticket::MEMBER_TICKET_VALID_FROM_SKEW_MS
    );
    assert_eq!(claims.epoch_max, u64::MAX);
    assert_eq!(a.store().chat_list_outbound(GROUP).unwrap().len(), 1);
    assert!(a.self_minted_expired.contains(&GROUP), "the roster push is pending");
    assert!(!a.ticket_expired(GROUP, a.now()), "an issuer is never shown as expired");
}

#[test]
fn a_ticket_in_the_window_is_returned_as_is() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut a, now + 30 * DAY);
    arm(&mut b, now + 30 * DAY);
    for core in [&mut a, &mut b] {
        let before = core.mls.current_route_ticket(GROUP).unwrap();
        assert_eq!(core.group_route_ticket(GROUP).unwrap().encode_to_vec(), before.encode_to_vec());
        assert_eq!(core.mls.current_route_ticket(GROUP).unwrap().encode_to_vec(), before.encode_to_vec());
        assert!(!core.self_minted_expired.contains(&GROUP), "nothing was marked");
    }
    assert!(!a.ticket_expired(GROUP, now));
    assert!(!b.ticket_expired(GROUP, now));
}

/// Ruling: a table, one row per relay set. `Some(code)` is a relay
/// that answered with that error, `None` a relay that accepted, gave
/// no usable receipt, or did not answer.
#[test]
fn only_a_round_every_relay_refused_fails_the_row() {
    let (invalid, expired) = (invalid_code(), expired_code());
    assert_eq!(classify_round(&[]), SubmitVerdict::Open, "no relay at all");
    assert_eq!(classify_round(&[None]), SubmitVerdict::Open, "one accepted");
    assert_eq!(classify_round(&[Some(expired), None]), SubmitVerdict::Open, "one accepted, listed last");
    assert_eq!(classify_round(&[Some(invalid), Some(1001)]), SubmitVerdict::Refused);
    assert_eq!(classify_round(&[Some(invalid), Some(expired)]), SubmitVerdict::Refused);
    assert!(ticket_answers_only(&[Some(invalid), Some(expired)]));
    assert!(ticket_answers_only(&[Some(expired)]));
    assert!(!ticket_answers_only(&[Some(invalid), Some(1001)]), "another code in the round");
    assert!(!ticket_answers_only(&[Some(invalid), None]), "not every relay refused");
    assert!(!ticket_answers_only(&[]));
}

#[test]
fn a_rate_limited_answer_is_told_apart_from_a_refusal() {
    let answer = |status: SubmitStatus, code: u32| ocn_proto::v1::MessageSubmitResponse {
        status: status as i32,
        error: Some(ocn_proto::v1::Error { code, ..Default::default() }),
        ..Default::default()
    };
    assert!(rate_limited(&answer(SubmitStatus::Rejected, 3006)), "the relay's \"not now\"");
    assert!(!rate_limited(&answer(SubmitStatus::Rejected, 1001)), "a refusal is a refusal");
    let clean = ocn_proto::v1::MessageSubmitResponse {
        status: SubmitStatus::Accepted as i32,
        ..Default::default()
    };
    assert!(!rate_limited(&clean), "an acceptance carries no error");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rate_limited_relay_leaves_a_queued_envelope_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let (_ra, _rb, mut a, mut b, relays) = rate_limited_world(dir.path()).await;
    rate_limited_handshake(&mut a, &mut b, &relays).await;
    // Discovery lists the relays in whatever order it heard them; the
    // tight one is picked by its handle, not by position.
    let tight = relays.iter().find(|r| r.peer_id == _ra.peer_id()).expect("the tight relay").clone();
    // The tight relay's bucket for B is provably dry now.
    drain_peer_bucket(&mut b, tight.peer_id).await;

    // One envelope at the head of the queue; the relay answers 3006.
    let (_seq, envelope, _t) = b.core_mut().send_message(RATE_LIMITED_DM, b"held").expect("send");
    let held_id = envelope.message_id.clone();
    b.core_mut().stash_envelope(envelope);
    let outcome = b.submit_envelope(std::slice::from_ref(&tight)).await;
    assert_eq!(
        outcome.errored,
        vec![tight.peer_id],
        "the rate-limited relay is named for the rest of the round"
    );
    assert!(!outcome.left, "a 3006 is not a verdict: the envelope stays queued");
    let queue = b.core_mut().take_pending_envelopes();
    assert_eq!(queue.len(), 1, "nothing else was queued");
    assert_eq!(queue[0].message_id, held_id, "the same envelope is still at index 0");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rate_limited_relay_does_not_block_another_relay_from_taking_the_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let (_ra, _rb, mut a, mut b, relays) = rate_limited_world(dir.path()).await;
    rate_limited_handshake(&mut a, &mut b, &relays).await;
    let tight = relays.iter().find(|r| r.peer_id == _ra.peer_id()).expect("the tight relay").clone();
    drain_peer_bucket(&mut b, tight.peer_id).await;

    // The dry relay is asked first, the roomy one second: the answer
    // of the first must not cost the envelope its round.
    let (_seq, envelope, _t) = b.core_mut().send_message(RATE_LIMITED_DM, b"carried").expect("send");
    b.core_mut().stash_envelope(envelope);
    let outcome = b.submit_envelope(&[tight.clone(), relays.iter().find(|r| r.peer_id == _rb.peer_id()).expect("the roomy relay").clone()]).await;
    assert!(outcome.left, "the relay with room in its bucket took it");
    assert_eq!(
        outcome.errored,
        vec![tight.peer_id],
        "the rate-limited relay is named even though the envelope left"
    );
    assert!(b.core_mut().take_pending_envelopes().is_empty(), "the queue is empty");
}

#[test]
fn a_refused_send_reads_as_failed_and_keeps_its_envelope() {
    let (_a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() + 30 * DAY);
    let (seq, env, _t) = b.send_message(GROUP, b"hi").expect("send");
    assert_eq!(
        b.store().chat_get_outbound(seq).unwrap().unwrap().envelope.as_deref(),
        Some(env.encode_to_vec().as_slice()),
        "the sealed envelope is kept beside the row"
    );

    // A refusal that is not about the ticket: failed, and the expired
    // line stays away.
    let events = b.on_submit_round(seq, &[Some(1001), Some(1002)]).expect("round");
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(
        matches!(&events[0], ChatEvent::MessageStateChanged { local_seq, state, .. } if *local_seq == seq && *state == crate::state::STATE_R3),
        "{events:?}"
    );
    assert_eq!(b.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R3);
    assert!(!b.ticket_expired(GROUP, b.now()));
    assert!(
        !b.store().chat_list_sending().unwrap().iter().any(|r| r.local_seq == seq),
        "a failed row is not sent again on its own"
    );
}

#[test]
fn an_unanimous_ticket_refusal_shows_the_line_until_a_ticket_arrives() {
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    arm(&mut b, now + 30 * DAY);
    let (seq, _env, _t) = b.send_message(GROUP, b"hi").expect("send");
    let events = b.on_submit_round(seq, &[Some(invalid_code()), Some(expired_code())]).expect("round");
    assert_eq!(events.len(), 2, "the row and the conversation changed: {events:?}");
    assert!(
        events.iter().any(|e| matches!(e, ChatEvent::ConversationUpdated { group_id } if *group_id == GROUP)),
        "{events:?}"
    );
    assert!(b.ticket_expired(GROUP, b.now()), "time-valid, yet the relays agree it is dead");

    // The next refusal of the same conversation is not news.
    let (next, _env, _t) = b.send_message(GROUP, b"again").expect("send");
    let events = b.on_submit_round(next, &[Some(invalid_code())]).expect("round");
    assert_eq!(events.len(), 1, "{events:?}");

    // The issuer's renewal installs a ticket: the line goes.
    let fresh = fresh_ticket(&b, now, |_| {});
    let renewal = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
    let events = b.receive_envelope(&renewal).expect("received");
    assert!(
        events.iter().any(|e| matches!(e, ChatEvent::ConversationUpdated { group_id } if *group_id == GROUP)),
        "the list re-reads: {events:?}"
    );
    assert!(!b.ticket_expired(GROUP, b.now()));
    // ...and the failed row can go again under the ticket in effect.
    b.retry_row(seq, b.now()).expect("retry");
    assert_eq!(b.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R0);
}

#[test]
fn a_legacy_ticket_shows_the_expired_line_at_once() {
    // Conversations created before the route format changed hold a
    // ticket no relay accepts any more: time-valid, dead on arrival.
    let (_a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() + 30 * DAY);
    assert!(!b.ticket_expired(GROUP, b.now()));
    let legacy = ticket_with(&dm_issuer(), &b.identity, &dm_route(), |claims| {
        claims.route_salt = Vec::new()
    });
    b.mls.set_route_ticket(GROUP, legacy).expect("legacy ticket");
    assert!(b.ticket_expired(GROUP, b.now()));
}

#[test]
fn an_issuer_stuck_on_a_legacy_ticket_renews_itself_and_the_roster_on_the_tick() {
    // Neither side can reach the other through a relay with a legacy
    // ticket, so the member cannot even ask: only the issuer's push
    // carries a ticket that verifies.
    let (mut a, mut b, _ua, _ub) = established_pair();
    let now = now_ms();
    let legacy = |who: &ChatCore| {
        ticket_with(&dm_issuer(), &who.identity, &dm_route(), |claims| claims.route_salt = Vec::new())
    };
    a.mls.set_route_ticket(GROUP, legacy(&a)).expect("legacy ticket");
    a.maintain_tickets(now).expect("the tick");
    let own = claims_of(&a.mls.current_route_ticket(GROUP).unwrap());
    assert_eq!(own.route_salt.len(), 32, "the issuer's own ticket is in the format relays verify");
    assert_eq!(a.pending_envelopes.len(), 1, "one renewal for the roster");

    b.mls.set_route_ticket(GROUP, legacy(&b)).expect("legacy ticket");
    assert!(b.ticket_expired(GROUP, now));
    let events = b.receive_envelope(&a.take_pending_envelopes().remove(0)).expect("received");
    assert!(
        events.iter().any(|e| matches!(e, ChatEvent::ConversationUpdated { group_id } if *group_id == GROUP)),
        "{events:?}"
    );
    assert!(!b.ticket_expired(GROUP, now));

    // Nothing left to do on the next tick.
    a.maintain_tickets(now + 1_000).expect("the tick");
    assert!(a.pending_envelopes.is_empty());
}

#[test]
fn a_send_nobody_took_for_five_minutes_fails_on_the_tick() {
    let (_a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() + 30 * DAY);
    // The row is stamped with the real wall clock somewhere after
    // `sent_after`, so judge the sweep from that capture instead of the
    // advanced test clock: one millisecond short of the window is inside
    // for sure, a minute past the window is outside for sure — the old
    // advance-by-the-window steps only passed when they landed in the
    // same millisecond as the send.
    let sent_after = now_ms();
    let (seq, _env, _t) = b.send_message(GROUP, b"hi").expect("send");
    assert!(b.expire_stale_sends(b.now()).unwrap().is_empty(), "just sent");
    assert!(b.expire_stale_sends(sent_after + SEND_RETRY_WINDOW_MS - 1).unwrap().is_empty(), "inside the window");
    let aged_out = sent_after + SEND_RETRY_WINDOW_MS + 60_000;
    let events = b.expire_stale_sends(aged_out).unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert!(
        matches!(&events[0], ChatEvent::MessageStateChanged { local_seq, state, .. } if *local_seq == seq && *state == crate::state::STATE_R3),
        "{events:?}"
    );
    assert!(b.expire_stale_sends(aged_out).unwrap().is_empty(), "once");
}

#[test]
fn a_failed_send_is_sent_again_under_its_own_id_while_the_envelope_is_fresh() {
    let (_a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() + 30 * DAY);
    let (seq, env, _t) = b.send_message(GROUP, b"hi").expect("send");
    b.on_submit_round(seq, &[Some(1001)]).expect("round");
    let (group, again, event) = b.retry_row(seq, b.now()).expect("retry");
    assert_eq!(group, GROUP);
    assert_eq!(again.encode_to_vec(), env.encode_to_vec(), "the same envelope: a relay that took it answers Duplicate");
    assert_eq!(b.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R0);
    assert!(
        matches!(&event, ChatEvent::MessageStateChanged { local_seq, state, .. } if *local_seq == seq && *state == crate::state::STATE_R0),
        "{event:?}"
    );
    // A row in flight, an unknown row: nothing to send again.
    assert!(b.retry_row(seq, b.now()).is_err());
    assert!(b.retry_row(seq + 1, b.now()).is_err());
}

#[test]
fn an_old_failed_send_is_sealed_again_with_the_ticket_in_effect() {
    // The relay drops an envelope nine minutes after it was sealed,
    // and a new ticket may be in effect: the message is sealed afresh.
    let (_a, mut b, _ua, _ub) = established_pair();
    arm(&mut b, now_ms() + 30 * DAY);
    let (seq, env, _t) = b.send_message(GROUP, b"hi").expect("send");
    let created_at = b.store().chat_get_outbound(seq).unwrap().unwrap().created_at_ms;
    b.on_submit_round(seq, &[Some(1001)]).expect("round");
    arm(&mut b, now_ms() + 40 * DAY);
    b.advance_clock(ENVELOPE_FRESH_MS + 1);

    let (_group, again, _event) = b.retry_row(seq, b.now()).expect("retry");
    assert_ne!(again.message_id, env.message_id, "a new wire id");
    assert_eq!(
        again.admission_ticket,
        Some(b.mls.current_route_ticket(GROUP).unwrap()),
        "sealed with the ticket in effect"
    );
    let row = b.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!(Some(row.message_id), envelope_msg_id(&again).ok());
    assert_eq!(row.envelope.as_deref(), Some(again.encode_to_vec().as_slice()));
    assert_eq!((row.state, row.created_at_ms), (crate::state::STATE_R0, created_at), "the message keeps its time");
}

#[test]
fn a_failed_row_from_before_envelopes_were_kept_is_sealed_again_too() {
    let (mut a, _b, _ua, _ub) = established_pair();
    arm(&mut a, now_ms() + 30 * DAY);
    let seq = a
        .store()
        .chat_insert_outbound(GROUP, [77u8; 32], b"stuck since 11-23", crate::state::STATE_R3, now_ms())
        .unwrap();
    let (group, again, _event) = a.retry_row(seq, a.now()).expect("retry");
    assert_eq!(group, GROUP);
    let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!(Some(row.message_id), envelope_msg_id(&again).ok());
    assert_eq!(row.state, crate::state::STATE_R0);
}

#[test]
fn an_ack_for_a_failed_send_still_delivers_it() {
    // "Failed" means no relay proved it took the message, not that
    // the message is gone: the peer's ack is the proof.
    let (mut a, mut b, _ua, _ub) = established_pair();
    let (seq, env, _t) = a.send_message(GROUP, b"m").expect("send");
    a.on_submit_round(seq, &[Some(1001), Some(1001)]).expect("round");
    assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R3);
    b.receive_envelope(&env).expect("b receives");
    for ack in b.take_pending_envelopes() {
        let _ = a.receive_envelope(&ack).expect("ack");
    }
    assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R4);
}

#[test]
fn clear_history_skips_pending_invites_and_unknown_groups() {
    let (_a, mut b, group_id, _welcome) = pending_pair();
    b.store()
        .chat_insert_outbound(group_id, [1u8; 32], b"nothing to see", 4, NOW)
        .unwrap();

    let (conversations, stats) = b.clear_history(&[group_id, [8u8; 32]]).unwrap();
    assert_eq!((conversations, stats.messages), (0, 0));
    assert_eq!(
        b.store().chat_list_outbound(group_id).unwrap().len(),
        1,
        "a pending invite is skipped"
    );

    // Established now: the same call takes the row, the conversation stays listed.
    b.clear_pending_peer(group_id).unwrap();
    let (conversations, stats) = b.clear_history(&[group_id, group_id, [8u8; 32]]).unwrap();
    assert_eq!((conversations, stats.messages, stats.bytes), (1, 1, 14), "the same id twice is one conversation");
    assert!(b.store().chat_list_outbound(group_id).unwrap().is_empty());
    assert!(!b.store().chat_get_conversation(group_id).unwrap().unwrap().hidden, "a clear keeps the conversation listed");
}

#[test]
fn delete_conversations_clears_flags_and_keeps_the_group() {
    let (_a, mut b, _ua, _ub) = established_pair();
    let epoch = b.mls.epoch(GROUP).expect("epoch");
    b.send_message(GROUP, b"bye").expect("send");

    let (conversations, stats) = b.delete_conversations(&[GROUP, [8u8; 32]]).unwrap();

    assert_eq!((conversations, stats.messages, stats.bytes), (1, 1, 3));
    assert!(b.store().chat_get_conversation(GROUP).unwrap().expect("the row stays").hidden);
    assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty());
    assert_eq!(b.timeline(GROUP).unwrap().len(), 0);
    assert_eq!(b.mls.epoch(GROUP).unwrap(), epoch, "the MLS group is untouched");
    // Back by hand: the flag goes, the history does not come back.
    assert!(b.store().chat_set_hidden(GROUP, false).unwrap());
    assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden);
    assert_eq!(b.timeline(GROUP).unwrap().len(), 0);
}
