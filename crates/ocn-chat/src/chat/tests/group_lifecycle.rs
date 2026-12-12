//! Kicking, leaving, dissolving and renaming a group.
use super::support::*;
use super::*;

/// V1.2 spec §5.2: the owner's command rotates, writes the owner-side
/// line, and the owner's own tick has a commit to re-send until a
/// relay takes it.
#[test]
fn kick_member_rotates_the_route_and_writes_the_owner_side_line() {
    let (mut a, members, group_id, ua, ids, _dms) = trio();
    let mut members = members;
    let b = &mut members[0];
    let events = a.kick_member(group_id, ids[1], NOW).expect("kick");
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }));
    assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
    assert_eq!(
        system_events(&a, group_id).last(),
        Some(&(u32::from(SYSTEM_EVENT_REMOVED), ua)),
        "the command side writes its own line, with itself as actor"
    );
    assert_eq!(a.group_members(group_id).expect("members").len(), 2);
    assert!(a.mls.pending_commit(group_id).expect("pending commit").is_some(), "R5: armed until a relay confirms");
    assert!(a.mls.pending_route(group_id).expect("pending route").is_some());
    // The commit and the control ride the OLD route, and the owner
    // already installed the rotation, so `route_of_group` (the new
    // route) cannot count them; the queue itself is what counts.
    assert_eq!(a.pending_envelopes.len(), 2, "commit and control");
    // One relay echo ends the commit's resend loop; both envelopes go
    // back into the queue so B below receives the commit itself.
    let pending = a.take_pending_envelopes();
    let commit = pending
        .iter()
        .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("commit")
        .clone();
    a.on_envelope_accepted(&commit).expect("accepted");
    assert!(a.mls.pending_commit(group_id).expect("pending commit").is_none());
    for envelope in pending {
        a.stash_envelope(envelope);
    }
    // A second kick of the same person: nothing left to remove.
    assert!(matches!(a.kick_member(group_id, ids[1], NOW), Err(ChatError::NotFound)));
    let _ = deliver_all(&mut a, b);
    assert_eq!(b.group_members(group_id).expect("members").len(), 2, "B applied it");
}

/// V1.2 spec §5.2: only the owner kicks, never themselves, never a
/// stranger.
#[test]
fn kick_member_refuses_non_owners_the_owner_and_strangers() {
    let (mut a, members, group_id, ua, _ids, _dms) = trio();
    let mut members = members;
    let b = &mut members[0];
    assert!(matches!(b.kick_member(group_id, ua, NOW), Err(ChatError::NotGroupOwner)));
    assert!(matches!(a.kick_member(group_id, ua, NOW), Err(ChatError::CannotAddSelf)));
    assert!(matches!(a.kick_member(group_id, [0xEE; 32], NOW), Err(ChatError::NotFound)));
    assert!(a.store().chat_get_conversation(group_id).expect("conv").is_some(), "every refusal changed nothing");
}

/// V1.2 spec §5.5 / R26 + R27: a member leaves with a signed Remove
/// proposal (OpenMLS refuses a self-removing commit); the row STAYS
/// Active and keeps following until the owner's covering commit removes
/// it — inbound group traffic is dropped meanwhile — and only the
/// cover takes the row Inactive.
#[test]
fn leaving_tells_the_group_and_the_owner_rotates() {
    let (mut a, members, group_id, _ua, ids, _dms) = trio();
    let mut members = members;
    let (b, c) = members.split_at_mut(1);
    let (b, c) = (&mut b[0], &mut c[0]);
    assert!(matches!(a.leave_group(group_id, NOW), Err(ChatError::OwnerCannotLeave)), "the owner dissolves instead");
    let events = c.leave_group(group_id, NOW).expect("leave");
    assert!(matches!(events.as_slice(), [ChatEvent::GroupLeft { group_id: g }] if *g == group_id));
    assert_eq!(
        c.mls.conversation_row(&group_id).expect("row").expect("kept").status,
        MlsConversationStatus::Active,
        "R27: active until the covering commit lands"
    );
    let row = c.store().chat_get_conversation(group_id).expect("conv").expect("row");
    assert!(row.hidden, "off the list");
    assert_eq!(
        c.store().chat_removed(group_id).expect("removed"),
        Some(REMOVED_LEAVING),
        "leave proposed, waiting for the cover"
    );
    assert!(c.timeline(group_id).expect("timeline").is_empty(), "the history went with it");
    assert!(c.route_is_followed(group_id), "the pump keeps following until the commit");
    let pending = c.take_pending_envelopes();
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(), 1, "one leave proposal");
    assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 0, "a leaver commits nothing");
    assert!(matches!(c.send_message(group_id, b"bye"), Err(ChatError::GroupRemoved)), "nothing left to send");
    assert!(matches!(c.rename_group(group_id, "Mine", NOW), Err(ChatError::GroupRemoved)));
    // And a second leave on a REMOVED_LEAVING group is refused too: the
    // chat layer's live gate, not MLS, is what stops re-entry (R27).
    assert!(matches!(c.leave_group(group_id, NOW), Err(ChatError::GroupRemoved)));
    assert_eq!(
        c.take_pending_envelopes().iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(),
        0,
        "the refused leave queued nothing"
    );
    // Inbound group traffic after leaving lands NO row (the MLS row is
    // still Active, so the chat gate is what drops it).
    let (_seq, envelope, _t) = b.send_message(group_id, b"still there?").expect("B sends");
    let events = c.receive_envelope(&envelope).expect("C receives");
    assert!(!events.iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })), "no MessageNew");
    assert!(c.timeline(group_id).expect("timeline").is_empty(), "no row either");
    // Both retained members queue the proposal; only the owner acts on it.
    let mut events = Vec::new();
    for envelope in &pending {
        events.extend(a.receive_envelope(envelope).expect("A receives"));
        events.extend(b.receive_envelope(envelope).expect("B receives"));
    }
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "the owner rotates when it covers the leave");
    assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
    assert_eq!(system_events(&a, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_LEFT), ids[1])), "the owner reads: C left");
    assert!(
        !system_events(b, group_id).iter().any(|(e, _)| *e == u32::from(SYSTEM_EVENT_LEFT) || *e == u32::from(SYSTEM_EVENT_REMOVED)),
        "B wrote nothing yet"
    );
    assert_eq!(a.group_members(group_id).expect("members").len(), 2);
    // The covering rotation arms its window from the owner's own clock
    // (the proposal arrives at an uncontrolled moment), so the phase is
    // judged against that clock, not the fixture's NOW.
    assert!(matches!(a.mls.route_phase(group_id, a.now()).expect("phase"), RoutePhase::DualTrack { .. }));
    assert!(a.mls.pending_route(group_id).expect("pending route").is_some(), "the rotation is on the row");
    let wire = a.take_pending_envelopes();
    let events: Vec<_> = wire
        .iter()
        .flat_map(|envelope| b.receive_envelope(envelope).expect("B receives"))
        .collect();
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }));
    assert_eq!(system_events(b, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_LEFT), ids[1])), "the retained member reads: C left");
    assert_eq!(b.group_members(group_id).expect("members").len(), 2);
    // The leaver applies the covering commit itself: no events, no
    // rows, and only now does the row go Inactive.
    let events: Vec<_> = wire
        .iter()
        .flat_map(|envelope| c.receive_envelope(envelope).expect("C receives"))
        .collect();
    assert!(events.is_empty(), "the leaver was already gone locally");
    assert!(c.timeline(group_id).expect("timeline").is_empty());
    assert_eq!(
        c.mls.conversation_row(&group_id).expect("row").expect("kept").status,
        MlsConversationStatus::Inactive,
        "inactive only after the cover"
    );
    assert!(!c.route_is_followed(group_id), "now the pump stops");
    assert!(c.take_pending_envelopes().is_empty(), "covered: nothing to re-propose");
}

/// Final-review fix 1, the R27 consequence: when the covering commit
/// lands with post-cover traffic parked behind it, the drain's trailing
/// flush used to write the MLS row back to Active — so the pump followed
/// a dead route for good and the safety net re-proposed the leave every
/// window, for a member that was already out. The row must stay Inactive
/// and the net must stay disarmed.
#[test]
fn a_cover_drained_with_traffic_parked_behind_it_keeps_the_leaver_out() {
    let (mut a, members, group_id, _ua, _ids, _dms) = trio();
    let mut members = members;
    let (b, c) = members.split_at_mut(1);
    let (b, c) = (&mut b[0], &mut c[0]);
    let _ = c.leave_group(group_id, NOW).expect("C leaves");
    let pending = c.take_pending_envelopes();
    for envelope in &pending {
        let _ = a.receive_envelope(envelope).expect("A receives");
        let _ = b.receive_envelope(envelope).expect("B receives");
    }
    let wire = a.take_pending_envelopes();
    assert!(
        wire.iter().any(|e| message_type_of(e) == MessageType::MlsCommit as i32),
        "the owner covered the leave"
    );
    // B applies the commit but not the control yet and talks: its
    // message (new epoch, old route) reaches C ahead of the cover.
    let commit = wire
        .iter()
        .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("commit")
        .clone();
    let _ = b.receive_envelope(&commit).expect("B applies the cover");
    let (_seq, after, _t) = b.send_message(group_id, b"after the cover").expect("B sends");
    assert!(
        !c.receive_envelope(&after).expect("C parks it").iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })),
        "nothing lands for a side that is already gone"
    );
    assert!(
        c.mls.store().mls_list_buffered_decryption(&group_id, 3).expect("buffer").len() == 1,
        "parked for the epoch the cover opens"
    );
    // The cover lands and the drain replays the parked row: no events,
    // no rows, and the MLS row STAYS Inactive.
    for envelope in &wire {
        let events = c.receive_envelope(envelope).expect("C receives");
        assert!(events.is_empty(), "the leaver was already gone locally");
    }
    assert!(c.timeline(group_id).expect("timeline").is_empty());
    assert_eq!(
        c.mls.conversation_row(&group_id).expect("row").expect("kept").status,
        MlsConversationStatus::Inactive,
        "the drain's trailing flush must not revive the row"
    );
    assert!(!c.route_is_followed(group_id), "the pump stops for good");
    assert!(!c.leave_last_resend.contains_key(&group_id), "the safety net is disarmed by the cover");
    let _ = c.maintain_routes(c.now() + JOIN_REQUEST_RETRY_MS).expect("tick");
    assert!(
        c.take_pending_envelopes().iter().all(|e| message_type_of(e) != MessageType::MlsProposal as i32),
        "a covered leaver re-proposes nothing"
    );
}

/// R27: an epoch advance that does NOT cover the leaver (any owner
/// commit racing the proposal) is exactly the case the protocol exists
/// for — the stale-epoch proposal would read `Ignored` on the owner —
/// so the commit itself re-proposes at once. No system rows are written
/// on a leaving group. The tick then re-proposes at most once per retry
/// window; a "restart" (the marker is persisted in the store, the
/// in-memory stamp is gone) goes at once.
#[test]
fn a_waiting_leave_reproposes_on_a_commit_on_the_tick_and_after_a_restart() {
    let (mut a, members, group_id, _ua, ids, _dms) = trio();
    let mut members = members;
    let (b, c) = members.split_at_mut(1);
    let (_b, c) = (&mut b[0], &mut c[0]);
    let _ = c.leave_group(group_id, NOW).expect("C leaves");
    let _ = c.take_pending_envelopes();
    // The owner advances the epoch over C's head (kicks B): the
    // proposal in flight is stale now.
    let _ = a.kick_member(group_id, ids[0], NOW).expect("A kicks B");
    let events = deliver_all(&mut a, c);
    assert!(
        events.iter().all(|e| !matches!(e, ChatEvent::GroupUpdated { .. })),
        "a leaving group writes no membership rows"
    );
    assert!(c.timeline(group_id).expect("timeline").is_empty(), "no rows either");
    let pending = c.take_pending_envelopes();
    assert_eq!(
        pending.iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(),
        1,
        "the commit itself re-proposes at the new epoch"
    );
    assert_eq!(
        pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(),
        0
    );
    // The tick keeps it going, at most once per retry window.
    let events = c.maintain_routes(c.now() + 30_000).expect("early tick");
    assert!(events.is_empty());
    assert!(c.take_pending_envelopes().is_empty(), "inside the window nothing goes");
    let events = c.maintain_routes(c.now() + JOIN_REQUEST_RETRY_MS).expect("window tick");
    assert!(events.is_empty());
    assert_eq!(
        c.take_pending_envelopes().iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(),
        1,
        "one proposal per window"
    );
    // A "restart": the marker is in the store, the stamp is gone — the
    // first tick goes at once.
    assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_LEAVING), "the marker is persisted");
    c.leave_last_resend.clear();
    let events = c.maintain_routes(c.now() + JOIN_REQUEST_RETRY_MS).expect("first tick after restart");
    assert!(events.is_empty());
    let pending = c.take_pending_envelopes();
    assert_eq!(
        pending.iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(),
        1,
        "a restart re-proposes at once"
    );
    // And the re-proposal is coverable: A queues it and covers C for
    // good — the leaving side ends Inactive with no rows, no events.
    let events = a.receive_envelope(&pending[0]).expect("A covers the re-proposal");
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "A covers");
    let wire = a.take_pending_envelopes();
    assert!(wire.iter().any(|e| message_type_of(e) == MessageType::MlsCommit as i32), "the covering commit is on the wire");
    let events: Vec<_> = wire
        .iter()
        .flat_map(|envelope| c.receive_envelope(envelope).expect("C receives the cover"))
        .collect();
    assert!(events.is_empty(), "the group was already gone locally");
    assert!(c.timeline(group_id).expect("timeline").is_empty());
    assert_eq!(
        c.mls.conversation_row(&group_id).expect("row").expect("kept").status,
        MlsConversationStatus::Inactive,
        "the re-proposal got the group covered"
    );
}

/// Review round 1 (Important 1): a group that emptied out — everyone
/// left or was kicked — can still be dissolved: no notice, no removal
/// commit, straight to the local teardown. Fix 3: the last kick's
/// commit is still owed to a relay, so the MLS state waits for it like
/// any pending commit, and goes once a relay took it.
#[test]
fn an_owner_alone_can_still_dissolve() {
    let (mut a, _members, group_id, _ua, ids, _dms) = trio();
    let _ = a.kick_member(group_id, ids[1], NOW).expect("kick C");
    let _ = a.kick_member(group_id, ids[0], NOW).expect("kick B");
    let kick_commit = a
        .take_pending_envelopes()
        .into_iter()
        .rfind(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("the last kick's commit: the one commit R5 keeps pending");
    assert_eq!(a.group_members(group_id).expect("members").len(), 1, "the owner alone");
    let events = a.dissolve_group(group_id, a.now()).expect("dissolve");
    assert!(matches!(events.as_slice(), [ChatEvent::GroupLeft { group_id: g }] if *g == group_id));
    assert!(a.take_pending_envelopes().is_empty(), "nobody to notify, nothing to remove");
    assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED));
    assert!(
        matches!(a.mls.pending_commit(group_id), Ok(Some(ref e)) if e.message_id == kick_commit.message_id),
        "the kick's commit is still owed"
    );
    assert!(a.mls.conversation_row(&group_id).expect("row").is_some(), "the MLS state waits for it");
    assert!(!a.route_is_followed(group_id), "but nothing is followed");
    a.on_envelope_accepted(&kick_commit).expect("a relay takes the kick");
    assert!(a.mls.conversation_row(&group_id).expect("row").is_none(), "the MLS state is gone");
    assert!(!a.store().chat_dissolve_pending(group_id).expect("marker"));
    assert!(a.timeline(group_id).expect("timeline").is_empty(), "the history went with it");
    let row = a.store().chat_get_conversation(group_id).expect("conv").expect("row");
    assert!(row.hidden);
}

/// The amendment's two-leavers rule (Minor 9) under R27: the first
/// proposal is covered as it arrives; the second one still carries the
/// old epoch, so MLS ignores it outright (no second rotation, no
/// second line, no error) — but the shrugged leaver now STAYS Active
/// with the `REMOVED_LEAVING` marker, so its tick re-proposes at the
/// new epoch and the cover lands: the case resolves itself. A proposal
/// replayed for a leaf the roster no longer holds is noise:
/// `Ok(vec![])`, no MLS call, no second line; the LEAF is what is
/// checked (Minor 10).
#[test]
fn two_leavers_together_cover_the_first_and_shrug_the_second() {
    let (mut a, members, group_id, _ua, ids, _dms) = trio();
    let mut members = members;
    let (b, c) = members.split_at_mut(1);
    let (b, c) = (&mut b[0], &mut c[0]);
    let leaf_c = a
        .group_members(group_id)
        .expect("members")
        .into_iter()
        .find(|m| m.user_id == ids[1])
        .expect("C")
        .leaf_index;
    let _ = c.leave_group(group_id, NOW).expect("C leaves");
    let _ = b.leave_group(group_id, NOW).expect("B leaves");
    // C's proposal arrives first: the owner covers it at once; B (a
    // retained member) queues it too — the covering commit references
    // it by hash.
    let c_pending = c.take_pending_envelopes();
    let mut events = Vec::new();
    for envelope in &c_pending {
        events.extend(a.receive_envelope(envelope).expect("A covers C"));
    }
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }));
    for envelope in &c_pending {
        let _ = b.receive_envelope(envelope).expect("B queues C's proposal");
    }
    assert_eq!(a.group_members(group_id).expect("members").len(), 2, "C out, B still in");
    assert_eq!(system_events(&a, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_LEFT), ids[1])));
    // B's proposal still carries the old epoch: ignored.
    let mut events = Vec::new();
    for envelope in b.take_pending_envelopes() {
        events.extend(a.receive_envelope(&envelope).expect("B's stale proposal is ignored"));
    }
    assert!(!has(&events, &ChatEvent::RouteRotated { group_id }), "no second rotation");
    assert_eq!(a.group_members(group_id).expect("members").len(), 2);
    assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_LEAVING), "B still waits");
    assert!(b.route_is_followed(group_id), "and keeps following");
    // A proposal for a leaf the roster no longer holds: noise.
    let lines = system_events(&a, group_id).len();
    let events = a.on_leave_proposal(group_id, ids[1], leaf_c).expect("noise");
    assert!(events.is_empty(), "no rotation, no row");
    assert_eq!(a.group_members(group_id).expect("members").len(), 2, "no MLS call happened");
    assert_eq!(system_events(&a, group_id).len(), lines, "no second line");
    // C's covering commit reaches B (the pump follows it): B is still
    // Active under the LEAVING marker, so the commit re-proposes at
    // once, at the new epoch.
    let wire = a.take_pending_envelopes();
    assert!(wire.iter().any(|e| message_type_of(e) == MessageType::MlsCommit as i32));
    let events: Vec<_> = wire
        .iter()
        .flat_map(|envelope| b.receive_envelope(envelope).expect("B follows the cover of C"))
        .collect();
    assert!(events.iter().all(|e| !matches!(e, ChatEvent::GroupUpdated { .. })), "no rows on a leaving group");
    let proposal = b
        .take_pending_envelopes()
        .into_iter()
        .find(|e| message_type_of(e) == MessageType::MlsProposal as i32)
        .expect("the commit re-proposes at the new epoch");
    // A covers it: the case resolves, B is out for good.
    let events = a.receive_envelope(&proposal).expect("A covers B");
    assert!(has(&events, &ChatEvent::RouteRotated { group_id }));
    assert_eq!(system_events(&a, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_LEFT), ids[0])));
    assert_eq!(a.group_members(group_id).expect("members").len(), 1, "the owner alone");
    let wire = a.take_pending_envelopes();
    let events: Vec<_> = wire
        .iter()
        .flat_map(|envelope| b.receive_envelope(envelope).expect("B receives the cover"))
        .collect();
    assert!(events.is_empty(), "the group was already gone locally");
    assert!(b.timeline(group_id).expect("timeline").is_empty());
    assert_eq!(
        b.mls.conversation_row(&group_id).expect("row").expect("kept").status,
        MlsConversationStatus::Inactive,
        "the shrugged leaver is out for good"
    );
    assert!(!b.route_is_followed(group_id));
}

/// V1.2 spec §5.6 + R16: the notice goes first, so the member reads
/// `dissolved` and the removal commit behind it changes nothing shown.
#[test]
fn dissolving_tells_the_members_first_then_removes_them() {
    let (mut a, members, group_id, ua, _ids, _dms) = trio();
    let mut members = members;
    let b = &mut members[0];
    // The notice is stamped with the sender's own clock: a NOW-stamped
    // stamp would sit ~44 days ahead of every receiver and be dropped
    // by the future gate (spec §5.6).
    let events = a.dissolve_group(group_id, a.now()).expect("dissolve");
    assert!(matches!(events.as_slice(), [ChatEvent::GroupLeft { group_id: g }] if *g == group_id));
    let row = a.store().chat_get_conversation(group_id).expect("conv").expect("row");
    assert!(row.hidden);
    assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED));
    assert!(
        a.mls.conversation_row(&group_id).expect("row").is_some(),
        "the MLS state waits for a relay to take the commit (fix 3)"
    );
    assert!(a.timeline(group_id).expect("timeline").is_empty(), "the history went with it");
    let pending = a.take_pending_envelopes();
    let types: Vec<i32> = pending.iter().map(message_type_of).collect();
    assert_eq!(types.len(), 3, "notice, commit, control");
    assert_eq!(types[0], MessageType::MlsApplication as i32, "the notice leads");
    assert_eq!(types[1], MessageType::MlsCommit as i32);
    assert_eq!(types[2], MessageType::GroupControl as i32);
    for envelope in pending {
        a.stash_envelope(envelope);
    }
    let events = deliver_all(&mut a, b);
    assert!(has(&events, &ChatEvent::RemovedFromGroup { group_id, dissolved: true }));
    assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED), "not downgraded by the commit");
    assert_eq!(
        b.store().chat_group_meta(group_id).expect("meta").and_then(|(n, _)| n).as_deref(),
        Some("Plans"),
        "the notice keeps the name on the member"
    );
    assert_eq!(
        b.mls.conversation_row(&group_id).expect("row").expect("kept").status,
        MlsConversationStatus::Inactive
    );
    let lines = system_events(b, group_id);
    assert_eq!(lines.last(), Some(&(u32::from(SYSTEM_EVENT_DISSOLVED), ua)));
    assert!(!lines.iter().any(|(e, _)| *e == u32::from(SYSTEM_EVENT_REMOVED)), "no removed line on a dissolved group");
    assert!(matches!(b.group_members(group_id), Err(ChatError::GroupRemoved)));
    assert!(matches!(a.rename_group(group_id, "Again", NOW), Err(ChatError::GroupRemoved)), "the owner has nothing left to command");
}

/// Final-review fix 3: the dissolve commit rides the R5 pending-commit
/// path. The owner's MLS row used to be deleted at once — with it the
/// pending-commit column — so a relay failure lost the dissolve on both
/// sides, silently. Now the row waits: the tick re-sends the commit
/// until a relay takes it, and only then is the group forgotten.
#[test]
fn a_dissolve_commit_no_relay_took_is_resent_until_one_does() {
    let (mut a, _members, group_id, _ua, _ids, _dms) = trio();
    let events = a.dissolve_group(group_id, a.now()).expect("dissolve");
    assert!(matches!(events.as_slice(), [ChatEvent::GroupLeft { group_id: g }] if *g == group_id));
    // Off the UI at once: nothing to command, nothing to follow.
    assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED));
    assert!(!a.group_is_live(group_id).expect("live"), "nothing to command");
    assert!(!a.route_is_followed(group_id), "the owner receives nothing more for it");
    assert!(a.store().chat_get_conversation(group_id).expect("conv").expect("row").hidden);
    assert!(a.timeline(group_id).expect("timeline").is_empty());
    // ...but the MLS row and its pending commit stay for the relay.
    let pending = a.take_pending_envelopes();
    let commit = pending
        .iter()
        .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("the removal commit")
        .clone();
    assert!(
        matches!(a.mls.pending_commit(group_id).expect("pending commit"), Some(ref e) if e.message_id == commit.message_id),
        "the commit is on the row"
    );
    assert!(a.mls.conversation_row(&group_id).expect("row").is_some(), "the MLS state waits");
    // The flush reached no relay: the tick sends the same commit again.
    let _ = a.maintain_routes(a.now()).expect("tick");
    let again = a.take_pending_envelopes();
    assert!(matches!(again.as_slice(), [e] if e.message_id == commit.message_id), "the same commit, nothing else: {again:?}");
    // Still untaken on the next window: still resent.
    let _ = a.maintain_routes(a.now() + JOIN_REQUEST_RETRY_MS).expect("tick");
    assert_eq!(a.take_pending_envelopes().len(), 1, "resent while no relay took it");
    assert!(a.mls.conversation_row(&group_id).expect("row").is_some(), "still waiting");
    // A relay takes it: the group is forgotten, once, and the loop ends.
    a.on_envelope_accepted(&commit).expect("accepted");
    assert!(a.mls.conversation_row(&group_id).expect("row").is_none(), "the MLS state is gone");
    assert!(matches!(a.mls.pending_commit(group_id), Ok(None)), "nothing pending on a forgotten group");
    assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED), "the row stays marked");
    assert!(!a.store().chat_dissolve_pending(group_id).expect("marker"), "the marker went with the MLS state");
    let _ = a.maintain_routes(a.now() + 2 * JOIN_REQUEST_RETRY_MS).expect("tick");
    assert!(a.take_pending_envelopes().is_empty(), "nothing left to resend");
    assert!(matches!(a.mls.conversation_row(&group_id), Ok(None)), "forgotten once");
}

/// Fix 3, the restart half (T6 persistence): the marker and the pending
/// commit are in the store, so a core reopened after the dissolve
/// re-arms the resend on its first tick and still tears down on
/// acceptance.
#[test]
fn a_restart_re_arms_a_dissolve_commit_still_pending() {
    let dir = tempfile::tempdir().expect("dir");
    let db = dir.path().join("owner.db");
    let pair = owner_with_contacts_in(
        &[21],
        MlsService::open(ClientStore::open(&db).expect("store")).expect("service"),
    );
    let (mut a, _members, group_id, _ua, _ids, _dms) = trio_from(pair);
    let _ = a.dissolve_group(group_id, a.now()).expect("dissolve");
    let commit = a
        .take_pending_envelopes()
        .into_iter()
        .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("the removal commit");
    let owner = crate::identity::identity_from_secret([11u8; 32]);
    drop(a);
    // "Restart": the queue is gone with the process, the column is not.
    let mut a = ChatCore::new(MlsService::open(ClientStore::open(&db).expect("reopen")).expect("service"), owner);
    assert!(
        matches!(a.mls.pending_commit(group_id), Ok(Some(ref e)) if e.message_id == commit.message_id),
        "the commit outlives the restart"
    );
    assert!(!a.route_is_followed(group_id), "still nothing to follow");
    assert!(!a.group_is_live(group_id).expect("live"));
    let _ = a.maintain_routes(a.now()).expect("first tick");
    let again = a.take_pending_envelopes();
    assert!(matches!(again.as_slice(), [e] if e.message_id == commit.message_id), "the first tick resends it: {again:?}");
    a.on_envelope_accepted(&commit).expect("accepted");
    assert!(a.mls.conversation_row(&group_id).expect("row").is_none(), "torn down on acceptance after the restart");
    assert!(!a.store().chat_dissolve_pending(group_id).expect("marker"));
    let _ = a.maintain_routes(a.now()).expect("tick");
    assert!(a.take_pending_envelopes().is_empty());
}

/// Fix 3: the commit was taken before a crash between the acceptance and
/// the teardown — the marker is still set with nothing pending, so the
/// first tick finishes the teardown instead of resending forever.
#[test]
fn a_dissolve_whose_commit_was_taken_before_a_crash_is_finished_on_the_tick() {
    let (mut a, _members, group_id, _ua, _ids, _dms) = trio();
    let _ = a.dissolve_group(group_id, a.now()).expect("dissolve");
    let commit = a
        .take_pending_envelopes()
        .into_iter()
        .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
        .expect("the removal commit");
    // The relay took it (the column clears) but the process died before
    // the teardown ran.
    a.on_envelope_accepted(&commit).expect("accepted");
    a.store().chat_set_dissolve_pending(group_id, true).expect("marker back");
    assert!(a.mls.conversation_row(&group_id).expect("row").is_none(), "the acceptance tore it down; the marker alone is back");
    let _ = a.maintain_routes(a.now()).expect("tick");
    assert!(!a.store().chat_dissolve_pending(group_id).expect("marker"), "the tick cleared it");
    assert!(a.take_pending_envelopes().is_empty(), "nothing to resend");
}

/// Spec §6.5 / R8: the executor follows a group's route by this
/// predicate. A member who just read the dissolve notice is still
/// followed (MLS Active) so the removal commit lands; from then on
/// the group is done. The owner, its MLS state parked until a relay
/// takes the commit (fix 3), has nothing to receive and is done at once.
#[test]
fn a_dissolved_group_is_followed_until_the_removal_commit_lands() {
    let (mut a, members, group_id, _ua, _ids, dms) = trio();
    let mut members = members;
    let b = &mut members[0];
    assert!(a.route_is_followed(group_id) && b.route_is_followed(group_id));
    assert!(b.route_is_followed(dms[0]), "a DM is always followed");
    assert!(b.route_is_followed([0xAA; 32]), "a missing row is followed, not hidden");
    let _ = a.dissolve_group(group_id, a.now()).expect("dissolve");
    assert!(!a.route_is_followed(group_id), "the owner has nothing to receive (its MLS row only waits for the commit)");
    // The notice alone (it leads the queue): removed is set, MLS is
    // still Active, so the route stays followed.
    let pending = a.take_pending_envelopes();
    let notice = pending
        .iter()
        .find(|e| message_type_of(e) == MessageType::MlsApplication as i32)
        .expect("notice")
        .clone();
    for envelope in pending {
        a.stash_envelope(envelope);
    }
    let _ = b.receive_envelope(&notice).expect("notice lands");
    assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED));
    assert!(b.route_is_followed(group_id), "the commit is still on its way");
    assert!(!b.group_is_live(group_id).expect("done with it"), "but nothing may be sent");
    // The commit lands: MLS goes Inactive, the group is done.
    let _ = deliver_all(&mut a, b);
    assert!(!b.route_is_followed(group_id), "done");
}

/// Spec §6.5 / Review Focus 5: on a group this side was removed from,
/// every group command answers `group_removed` at the chat layer —
/// nothing reaches MLS (which would say `NotActive`), nothing is
/// queued, and the one `removed` line stays the last line.
#[test]
fn commands_on_a_removed_group_answer_group_removed() {
    let (mut a, members, group_id, _ua, ids, _dms) = trio();
    let mut members = members;
    let c = &mut members[1];
    let _ = a.kick_member(group_id, ids[1], NOW).expect("kick");
    let events = deliver_all(&mut a, c);
    assert!(has(&events, &ChatEvent::RemovedFromGroup { group_id, dissolved: false }));
    assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED));
    let rows = c.timeline(group_id).expect("timeline").len();
    // Since V1.2 §6.1 a join queues the joiner's profile ask; c's from
    // the fixture is still here. The refusals themselves add nothing.
    let queued = c.take_pending_envelopes();
    let baseline = queued.len();
    for envelope in queued {
        c.stash_envelope(envelope);
    }
    assert!(matches!(c.send_message(group_id, b"anyone?"), Err(ChatError::GroupRemoved)));
    assert!(matches!(c.invite_to_group(group_id, ids[0], NOW), Err(ChatError::GroupRemoved)));
    assert!(matches!(c.kick_member(group_id, ids[0], NOW), Err(ChatError::GroupRemoved)));
    assert!(matches!(c.rename_group(group_id, "Mine", NOW), Err(ChatError::GroupRemoved)));
    assert!(matches!(c.leave_group(group_id, NOW), Err(ChatError::GroupRemoved)));
    assert!(matches!(c.group_members(group_id), Err(ChatError::GroupRemoved)));
    assert_eq!(c.take_pending_envelopes().len(), baseline, "no refusal queued an envelope");
    assert_eq!(c.timeline(group_id).expect("timeline").len(), rows, "no refusal wrote a row");
    // The removed side writes no line about itself: its last line is
    // still its own join.
    let lines = system_events(c, group_id);
    assert_eq!(lines.last(), Some(&(u32::from(SYSTEM_EVENT_JOINED), ids[1])));
    assert!(!lines.iter().any(|(e, _)| *e == u32::from(SYSTEM_EVENT_REMOVED)));
}

/// V1.2 spec §5.7: the owner's rename lands everywhere with a `renamed`
/// line; a member's, a replayed, or a future-stamped meta is dropped.
#[test]
fn a_rename_reaches_the_members_and_a_forged_or_stale_one_is_dropped() {
    let (mut a, members, group_id, ua, _ids, _dms) = trio();
    let mut members = members;
    let (b, c) = members.split_at_mut(1);
    let (b, c) = (&mut b[0], &mut c[0]);
    assert!(matches!(a.rename_group(group_id, "   ", NOW), Err(ChatError::InvalidGroupName)));
    assert!(matches!(b.rename_group(group_id, "Mine", NOW), Err(ChatError::NotGroupOwner)));
    // The rename is stamped with the sender's own clock: a NOW-stamped
    // stamp would sit ~44 days ahead of every receiver and be dropped
    // by the future gate (spec §5.7).
    let now = a.now();
    let events = a.rename_group(group_id, "  Weekend plans  ", now).expect("rename");
    assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
    assert_eq!(
        a.store().chat_group_meta(group_id).expect("meta"),
        Some((Some("Weekend plans".to_owned()), now))
    );
    let renamed = a
        .timeline(group_id)
        .expect("timeline")
        .into_iter()
        .find(|r| r.kind == CHAT_ROW_KIND_SYSTEM && SystemRowBody::decode(r.body.as_slice()).expect("body").event == u32::from(SYSTEM_EVENT_RENAMED))
        .expect("renamed line");
    let body = SystemRowBody::decode(renamed.body.as_slice()).expect("body");
    assert_eq!(body.from_name, "Plans", "what it was");
    assert_eq!(body.new_name.as_deref(), Some("Weekend plans"), "and what it is now (fix 2)");
    assert_eq!(body.actor_user_id, ua);
    let view = renamed.system.as_ref().expect("the line decodes for the UI");
    assert_eq!((view.from_name.as_str(), view.new_name.as_str()), ("Plans", "Weekend plans"));
    deliver_all(&mut a, b);
    assert_eq!(b.store().chat_group_meta(group_id).expect("meta"), Some((Some("Weekend plans".to_owned()), now)));
    assert_eq!(system_events(b, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_RENAMED), ua)));
    // The member's line carries both names too: the UI never has to
    // read the new one out of the row's bytes.
    let line = b
        .timeline(group_id)
        .expect("timeline")
        .into_iter()
        .find(|r| r.kind == CHAT_ROW_KIND_SYSTEM && SystemRowBody::decode(r.body.as_slice()).expect("body").event == u32::from(SYSTEM_EVENT_RENAMED))
        .expect("the member's renamed line");
    let view = line.system.as_ref().expect("view");
    assert_eq!((view.from_name.as_str(), view.new_name.as_str()), ("Plans", "Weekend plans"));
    // A member is not the owner. The stamp is the owner's own clock
    // plus one: it passes the monotonic and future gates, so only the
    // owner comparison can drop it.
    assert!(c.queue_payload(group_id, &ChatPayload::group_meta("Hijacked", now + 1, false), "test"));
    let events = deliver_all(c, b);
    assert!(!has(&events, &ChatEvent::GroupUpdated { group_id }));
    // The same forgery declaring the group dissolved: dropped by the
    // owner check too, so nothing is torn down.
    assert!(c.queue_payload(group_id, &ChatPayload::group_meta("Hijacked", now + 1, true), "test"));
    let events = deliver_all(c, b);
    assert!(!has(&events, &ChatEvent::RemovedFromGroup { group_id, dissolved: true }));
    assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_NO), "the forged dissolve is dropped");
    assert!(!system_events(b, group_id).iter().any(|(e, _)| *e == u32::from(SYSTEM_EVENT_DISSOLVED)));
    // The owner's own stamp, replayed.
    assert!(a.queue_payload(group_id, &ChatPayload::group_meta("Old news", now, false), "test"));
    let events = deliver_all(&mut a, b);
    assert!(!has(&events, &ChatEvent::GroupUpdated { group_id }));
    // The owner, a day and a millisecond ahead.
    assert!(a.queue_payload(group_id, &ChatPayload::group_meta("Tomorrow", NOW + META_FUTURE_SLACK_MS + 1, false), "test"));
    let events = deliver_all(&mut a, b);
    assert!(!has(&events, &ChatEvent::GroupUpdated { group_id }));
    assert_eq!(
        b.store().chat_group_meta(group_id).expect("meta"),
        Some((Some("Weekend plans".to_owned()), now)),
        "four forgeries, one name"
    );
}
