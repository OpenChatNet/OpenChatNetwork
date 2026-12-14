//! Export, welcome and the invite route, pending invites and pending requests.
use super::support::*;
use super::*;

#[tokio::test]
async fn export_backup_wraps_root_secret_and_store_path() {
    // ChatService-level wrapper is exercised headless via ChatCore-level
    // plumbing: open a service over a temp dir, export, re-import into a
    // second path, reopen. (Uses the real BackupService round-trip.)
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a.db");
    let (svc, mnemonic) = ChatService::open(
        None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db).await.unwrap();
    let phrase = mnemonic.expect("mnemonic from open");
    let out = dir.path().join("a.ocnbk");
    // The live service's connection can pin the WAL; retry once quiet.
    let exported = match svc.export_backup(&out, crate::backup::BackupScope::Full) {
        Ok(exported) => exported,
        Err(_) => {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            svc.export_backup(&out, crate::backup::BackupScope::Full)
                .expect("export after quiet retry")
        }
    };
    assert!(exported.bytes > 0, "plaintext db size reported");
    let target = dir.path().join("b.db");
    crate::backup::import_backup(&phrase.to_string(), &out, &target).unwrap();
    let (_svc2, restored) = ChatService::open(
        Some(phrase.to_string()),
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &target,
    )
    .await
    .unwrap();
    assert!(restored.is_none(), "restore path hands back no fresh mnemonic");
}

#[test]
fn tracked_receive_flags_mls_processing_failure() {
    // Gap recovery must know when MLS processing of an envelope failed:
    // handle_envelope un-burns the dedup id so the envelope stays
    // replayable, and resolve_gap must not advance the cursor past it.
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let (_seq, env, _t) = a.send_message(GROUP, b"m").expect("send");
    let (events, failed) = b.receive_envelope_tracked(&env).expect("tracked");
    assert!(!failed, "good envelope reports no failure");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })));
    // Valid framing, garbage MLS payload: MLS processing fails and the
    // dedup id is un-burned — the failure must be observable.
    let mut body = MessageEnvelopeBody::decode(env.body_bytes.as_slice()).unwrap();
    body.mls_payload = b"\xff\xff\xff".to_vec();
    let ticket = a.mls.current_route_ticket(GROUP).unwrap();
    let bad = build_envelope(&a.identity.device, &body, ticket);
    let (events, failed) = b.receive_envelope_tracked(&bad).expect("tracked");
    assert!(failed, "MLS processing failure is reported");
    assert!(events.is_empty());
    // Un-burned id: a retry reaches MLS again instead of being
    // swallowed as a duplicate (transient failures heal on retry).
    let (_, failed_again) = b.receive_envelope_tracked(&bad).expect("retry");
    assert!(failed_again, "retry still reaches MLS processing");
}

#[test]
fn gap_events_reports_only_gapped_routes() {
    use ocn_client::store::CursorRecord;
    const ROUTE_A: [u8; 32] = [0x61; 32];
    const ROUTE_B: [u8; 32] = [0x62; 32];
    const RELAY: [u8; 32] = [1; 32];

    let mut store = ClientStore::open_in_memory().expect("store");
    store
        .upsert_cursor(&CursorRecord {
            relay_id: RELAY.to_vec(),
            route_id: ROUTE_A.to_vec(),
            sync_id: vec![2; 16],
            high_watermark: 10,
            scan_sequence: 9,
            sync_complete: false,
            cache_gap: true,
            gap_through_sequence: Some(9),
            updated_at_ms: NOW,
        })
        .expect("cursor A");
    store
        .upsert_cursor(&CursorRecord {
            relay_id: RELAY.to_vec(),
            route_id: ROUTE_B.to_vec(),
            sync_id: vec![2; 16],
            high_watermark: 30,
            scan_sequence: 30,
            sync_complete: true,
            cache_gap: false,
            gap_through_sequence: None,
            updated_at_ms: NOW,
        })
        .expect("cursor B");
    let mut mls = MlsService::open(store).expect("service");
    let identity = crate::identity::identity_from_secret([31; 32]);
    let signer = OcnSigner::new(&identity.device);
    let credential = OcnSigner::credential(&identity.root.user_id(), &identity.device);
    mls.create_group(&signer, &credential, GROUP, ROUTE_A, [6; 32])
        .expect("group");
    let core = ChatCore::new(mls, identity);

    let events = core.gap_events(&RELAY, &[ROUTE_A, ROUTE_B]).expect("gap events");
    assert_eq!(events.len(), 1, "only the gapped route reports");
    assert!(matches!(
        events[0],
        ChatEvent::GapDetected { group_id: GROUP, through_sequence: 9 }
    ));
}

#[tokio::test]
async fn resolve_gap_hands_the_replayed_gap_back_as_an_event() {
    use ocn_client::store::CursorRecord;
    use libp2p::PeerId;
    // A relay that purged messages the client never scanned answers the
    // sync with cache_gap. resolve_gap must hand that back as a
    // GapDetected event: the sync tick forwards its events to the UI,
    // which is the only way the gap bar ever appears (spec §3 gap).
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("gap.db");
    let (mut svc, _mnemonic) =
        ChatService::open(None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db)
            .await
            .unwrap();
    let identity = crate::identity::identity_from_secret([11u8; 32]);
    let route_ids = ocn_core::route::derive_route(&GROUP, &[3u8; 32], &identity.root.public_key());
    let mut store = ClientStore::open_in_memory().expect("store");
    store
        .upsert_cursor(&CursorRecord {
            // No relay in the list: the gap re-check keys on the zero id.
            relay_id: [0u8; 32].to_vec(),
            route_id: route_ids.route_id.to_vec(),
            sync_id: vec![2; 16],
            high_watermark: 10,
            scan_sequence: 10,
            sync_complete: true,
            cache_gap: true,
            gap_through_sequence: Some(9),
            updated_at_ms: NOW,
        })
        .expect("cursor");
    let mut mls = MlsService::open(store).expect("service");
    let signer = OcnSigner::new(&identity.device);
    let credential = OcnSigner::credential(&identity.root.user_id(), &identity.device);
    mls.create_group(&signer, &credential, GROUP, route_ids.route_id, [3u8; 32])
        .expect("group");
    mls.set_route_ticket(GROUP, ticket_for(&identity.root, &identity, &route_ids))
        .expect("ticket");
    svc.core = ChatCore::new(mls, identity);

    // The relay is unreachable, so the pass syncs nothing and only the
    // closing re-check sees the seeded cursor.
    let relay = RelayInfo { peer_id: PeerId::random(), public_key: [0u8; 32], lan: false };
    let (summary, events) = svc.resolve_gap(GROUP, &[relay]).await.expect("resolve");

    assert!(summary.gaps_remaining, "the purged range is still missing");
    assert!(
        events.iter().any(|e| matches!(
            e,
            ChatEvent::GapDetected { group_id: GROUP, through_sequence: 9 }
        )),
        "the gap must reach the caller as an event, got {events:?}"
    );
}

#[test]
fn merge_relay_views_dedupes_discovered_and_prefs() {
    use ocn_client::store::RelayPrefRow;
    let discovered = vec![
        RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [1; 32], lan: false },
        RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [2; 32], lan: true },
    ];
    let prefs = vec![
        RelayPrefRow { peer_id: [1; 32], label: Some("home".into()), blocked: true, added_at_ms: 1 },
        RelayPrefRow { peer_id: [3; 32], label: None, blocked: false, added_at_ms: 2 },
    ];
    let views = merge_relay_views(&discovered, &prefs);
    assert_eq!(views.len(), 3, "discovered ∪ prefs, deduped by key");
    let known = views.iter().find(|v| v.peer_id == [1; 32]).expect("merged row");
    assert_eq!(known.label.as_deref(), Some("home"));
    assert!(known.blocked);
    assert!(!known.lan, "a DHT relay is not tagged as LAN");
    assert_eq!(known.rtt_ms, None, "rtt is probed separately, never persisted");
    let fresh = views.iter().find(|v| v.peer_id == [2; 32]).expect("discovered-only row");
    assert_eq!(fresh.label, None);
    assert!(!fresh.blocked);
    assert!(fresh.lan, "docs/13 §9.2: an mDNS relay carries the LAN tag into the panel");
    let saved = views.iter().find(|v| v.peer_id == [3; 32]).expect("pref-only row kept");
    assert!(!saved.lan, "a saved-but-unseen relay is not a LAN relay");
}

#[tokio::test]
async fn lan_discovery_switch_answers_and_toggling_off_is_a_no_op() {
    // Spawned with mDNS off; turning off what is off must not touch the
    // network (docs/13 §9.6: no test but lan_discovery.rs enables mDNS).
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("store.db");
    let (mut service, _mnemonic) =
        ChatService::open(None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db)
            .await
            .unwrap();
    service.set_lan_discovery(false).await.unwrap();
    assert!(service.relay_panel().await.unwrap().is_empty());
}

#[test]
fn add_contact_welcome_rides_invite_route_and_stores_pending() {
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, welcome, _targets) =
        b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
    let body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
    assert_eq!(
        body.route_id,
        a.identity.invite_route_id.to_vec(),
        "welcome must ride the card's invite route, not the group route"
    );
    assert_ne!(body.route_id, vec![3u8; 32]);
    let pending = b.store().chat_list_pending_invites().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].group_id, [4u8; 32]);
    assert_eq!(pending[0].invite_route_id, a.identity.invite_route_id);
    assert_eq!(pending[0].peer_user_id, a.identity.root.user_id());
    assert_eq!(pending[0].mls_payload, body.mls_payload);
    assert!(!pending[0].invite_ticket.is_empty());
}

#[test]
fn rebuilt_welcome_keeps_payload_and_rotates_message_id() {
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, welcome, _t) =
        b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
    let row = b.store().chat_list_pending_invites().unwrap().pop().unwrap();
    // Same inputs -> deterministic id (the original envelope replays).
    let again = b.rebuild_welcome_envelope(&row, NOW).unwrap();
    assert_eq!(again.message_id, welcome.message_id);
    // Fresh timestamp -> new id; sealed pack stays byte-identical.
    let later = b.rebuild_welcome_envelope(&row, NOW + 10_000).unwrap();
    assert_ne!(later.message_id, welcome.message_id);
    let body_orig = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
    assert_eq!(body_orig.ttl_seconds, WELCOME_TTL_SECONDS, "the first Welcome lives three days as well");
    let body_later = MessageEnvelopeBody::decode(later.body_bytes.as_slice()).unwrap();
    assert_eq!(body_orig.mls_payload, body_later.mls_payload);
    assert_eq!(body_later.created_at_ms, NOW + 10_000);
    assert_eq!(body_later.route_id, a.identity.invite_route_id.to_vec());
    assert_eq!(body_later.ttl_seconds, WELCOME_TTL_SECONDS, "three days on the relay (V1.1-C spec §9.1)");
}

#[test]
fn welcome_receive_emits_contact_joined() {
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, welcome, _t) =
        b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
    let events = a.receive_envelope(&welcome).unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        ChatEvent::ContactJoined { group_id } if *group_id == [4u8; 32]
    )));
}

#[test]
fn joining_from_a_welcome_lists_the_dm_on_the_joiner() {
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, welcome, _t) =
        b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
    let events = a.receive_envelope(&welcome).unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        ChatEvent::ContactJoined { group_id } if *group_id == [4u8; 32]
    )));
    let row = a
        .store()
        .chat_get_conversation([4u8; 32])
        .unwrap()
        .expect("the joiner lists the dm");
    assert_eq!(row.kind, "dm");
    assert!(!row.pending_peer);
    assert_eq!(row.display_name, None, "the shown name is resolved from the profile, not stored");
    assert_eq!(row.peer_user_id, Some(b.user_id()));
    // A replayed welcome leaves the listed row alone.
    let _ = a.receive_envelope(&welcome);
    let again = a.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
    assert_eq!(again.created_at_ms, row.created_at_ms);
}

#[test]
fn joining_queues_the_invite_accepted_notice_and_it_establishes_the_inviters_conversation() {
    // 2026-11-29: the joiner (a) sends the notice by itself; the
    // inviter (b) is "waiting for the peer to accept" until it lands.
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, welcome, _t) =
        b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
    assert!(b.store().chat_get_conversation([4u8; 32]).unwrap().unwrap().pending_peer);
    let before = b.timeline([4u8; 32]).unwrap();
    assert!(before.is_empty(), "the inviter has no rows while it waits");

    let events = a.receive_envelope(&welcome).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]), "the join alone is the event");
    // The joiner's own line: kind 1, no body, own, at R0.
    let own = a.timeline([4u8; 32]).unwrap();
    assert!(matches!(
        own.as_slice(),
        [item] if item.kind == CHAT_ROW_KIND_INVITE_ACCEPTED
            && item.body.is_empty()
            && !item.inbound
            && item.state == crate::state::STATE_R0
    ));
    // The joiner set no profile here, so the notice is all it queued.
    let queue = a.take_pending_envelopes();
    assert_eq!(queue.len(), 1);

    let events = b.receive_envelope(&queue[0]).expect("the notice lands");
    assert!(matches!(
        events.as_slice(),
        [ChatEvent::InviteAccepted { group_id, local_seq: 1 }] if *group_id == [4u8; 32]
    ), "not a MessageNew: nothing to count as unread");
    let after = b.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
    assert!(!after.pending_peer, "the notice establishes the conversation");
    let theirs = b.timeline([4u8; 32]).unwrap();
    assert!(matches!(
        theirs.as_slice(),
        [item] if item.kind == CHAT_ROW_KIND_INVITE_ACCEPTED && item.body.is_empty() && item.inbound
    ));
    // The inviter auto-acks it like a message: the joiner's row lands at R4.
    let acks = b.take_pending_envelopes();
    assert_eq!(acks.len(), 2, "the ack, then the profile request");
    let _ = a.receive_envelope(&acks[0]).unwrap();
    assert_eq!(a.timeline([4u8; 32]).unwrap()[0].state, crate::state::STATE_R4);
    // A replay is dropped by the Welcome's spent dedup id on the joiner
    // side; on the inviter side the notice's own id does it.
    assert!(b.receive_envelope(&queue[0]).unwrap().is_empty());
    assert_eq!(b.timeline([4u8; 32]).unwrap().len(), 1);
}

#[test]
fn a_resend_of_the_notice_keeps_its_type() {
    // A resend is sealed afresh from the row once the kept envelope is
    // stale: a kind-1 row must go out as the notice again, not as an
    // empty Chat.
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, welcome, _t) =
        b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
    let _ = a.receive_envelope(&welcome).unwrap();
    a.take_pending_envelopes();
    let row = a.store().chat_get_outbound(1).unwrap().unwrap();
    assert_eq!(row.kind, CHAT_ROW_KIND_INVITE_ACCEPTED);
    let resent = a.resend_envelope(&row, NOW + ENVELOPE_FRESH_MS + 1).expect("re-sealed");
    assert_ne!(resent.message_id, row.message_id.to_vec(), "sealed afresh, under a new id");
    let events = b.receive_envelope(&resent).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::InviteAccepted { .. }]));
}

#[test]
fn a_failed_row_write_at_join_still_reports_the_join_and_the_first_message_rebuilds_it() {
    // The shell follows a group through its conversation row and
    // subscribes to its pushes on ContactJoined. A Welcome whose dedup
    // id is spent cannot be processed twice, so failing here would
    // leave the joiner unfollowed for good: report the join, and let
    // the peer's first message rebuild the row.
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, welcome, _t) =
        b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
    a.store()
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_conversation_row
                 BEFORE INSERT ON chat_conversations
                 BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
            )
            .map_err(Into::into)
        })
        .expect("trigger");

    let events = a
        .receive_envelope(&welcome)
        .expect("a failed row write does not fail the join");
    assert!(matches!(
        events.as_slice(),
        [ChatEvent::ContactJoined { group_id }] if *group_id == [4u8; 32]
    ));
    assert!(a.store().chat_get_conversation([4u8; 32]).unwrap().is_none());

    a.store()
        .with_conn(|conn| {
            conn.execute_batch("DROP TRIGGER fail_conversation_row")
                .map_err(Into::into)
        })
        .expect("drop trigger");
    let (_seq, env, _t) = b.send_message([4u8; 32], b"hi").expect("b sends");
    let events = a.receive_envelope(&env).expect("a receives");
    assert!(matches!(
        events.as_slice(),
        [ChatEvent::MessageNew { inbound: true, .. }]
    ));
    let row = a
        .store()
        .chat_get_conversation([4u8; 32])
        .unwrap()
        .expect("the peer's first message rebuilds the row");
    assert_eq!(row.kind, "dm");
    assert_eq!(row.display_name, None, "the shown name is resolved from the profile, not stored");
    assert_eq!(row.peer_user_id, Some(b.user_id()));
}

#[test]
fn invite_route_ticket_binds_multihash_peer_and_full_epoch_range() {
    let core = fresh_core(23);
    let ticket = core.invite_route_ticket(NOW, &["subscribe", "sync", "submit"]);
    let claims = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice()).unwrap();
    assert_eq!(claims.route_id, core.identity.invite_route_id.to_vec());
    assert_eq!(claims.route_salt, core.identity.invite_route_salt.to_vec());
    let device_pk = core.identity.device.public_key();
    assert_eq!(
        claims.member_peer_id,
        ocn_net_peer_id_bytes(&device_pk),
        "multihash PeerId bytes, never the raw pk (M4 Critical)"
    );
    assert_ne!(claims.member_peer_id, device_pk.to_vec());
    assert_eq!(claims.member_device_public_key, device_pk.to_vec());
    assert_eq!(claims.epoch_min, 0);
    assert_eq!(claims.epoch_max, u64::MAX);
    for perm in ["submit", "subscribe", "sync"] {
        assert!(claims.permissions.contains(&perm.to_string()), "missing {perm}");
    }
}

#[test]
fn route_ticket_binds_salt_and_verifies_against_issuer() {
    let core = fresh_core(23);
    let salt = [77u8; 32];
    let route_id = ocn_core::route::route_id_from_issuer_and_salt(
        &core.identity.root.public_key(),
        &salt,
    );
    let ticket = core.route_ticket(route_id, salt, NOW, &["submit", "sync"]);
    let claims = ocn_core::ticket::verify_ticket(&ticket, NOW, &route_id, 0).unwrap();
    assert_eq!(claims.route_id, route_id.to_vec());
    assert_eq!(claims.route_salt, salt.to_vec());
    assert_eq!(claims.member_user_id, core.identity.root.user_id().to_vec());
    assert_eq!(claims.issuer_public_key, core.identity.root.public_key().to_vec());
}

#[test]
fn garbage_on_invite_route_drops_silently() {
    // Capability = write access (spec Ruling 4): any card holder can
    // submit to the invite route. A garbage welcome-looking envelope
    // must drop without erroring the receive loop.
    let mut a = fresh_core(21);
    let attacker = fresh_core(22);
    let route = a.identity.invite_route_id;
    let ticket = issue_ticket(
        &attacker.identity.root,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route.to_vec(),
            member_user_id: attacker.identity.root.user_id().to_vec(),
            member_device_id: attacker.identity.device.public_key().to_vec(),
            member_peer_id: ocn_net_peer_id_bytes(&attacker.identity.device.public_key()),
            member_device_public_key: attacker.identity.device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: NOW - 1_000,
            expires_at_ms: NOW + 1_000_000,
            epoch_min: 0,
            epoch_max: u64::MAX,
            permissions: vec!["submit".into()],
            ..Default::default()
        },
    );
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route.to_vec(),
        sender_peer_id: ocn_net_peer_id_bytes(&attacker.identity.device.public_key()),
        sender_device_id: attacker.identity.device.public_key().to_vec(),
        epoch: 0,
        message_type: MessageType::MlsWelcome as i32,
        created_at_ms: NOW,
        ttl_seconds: 600,
        mls_payload: vec![0xA5; 64], // garbage: MLS decode fails downstream
        sender_card: Vec::new(),
    };
    let envelope = build_envelope(&attacker.identity.device, &body, ticket);
    assert!(a.receive_envelope(&envelope).unwrap().is_empty());
}

#[test]
fn pending_invite_clears_with_pending_peer() {
    let mut b = fresh_core(22);
    b.store().chat_upsert_pending_invite(&ChatPendingInviteRow {
        group_id: [4u8; 32],
        invite_route_id: [9u8; 32],
        peer_user_id: [1u8; 32],
        mls_payload: vec![7u8; 10],
        invite_ticket: Vec::new(),
        created_at_ms: NOW,
        sender_card: Vec::new(),
    }).unwrap();
    b.store().chat_upsert_conversation(&ChatConversationRow {
        group_id: [4u8; 32],
        kind: "dm".into(),
        display_name: None,
        note: None,
        pending_peer: true,
        created_at_ms: NOW,
        peer_user_id: None,
        local_avatar: None,
        local_avatar_mime: None,
        local_avatar_updated_at_ms: None,
        hidden: false,
    }).unwrap();
    b.clear_pending_peer([4u8; 32]).unwrap();
    assert!(b.store().chat_list_pending_invites().unwrap().is_empty());
}

#[test]
fn remove_pending_invite_drops_both_rows_and_keeps_the_group() {
    let (_a, mut b, group_id, _welcome) = pending_pair();
    let epoch = b.mls.epoch(group_id).expect("epoch");

    b.remove_pending_invite(group_id).unwrap();

    assert!(b.store().chat_list_pending_invites().unwrap().is_empty());
    assert!(b.store().chat_get_conversation(group_id).unwrap().is_none());
    // Ruling B2: the MLS group is untouched.
    assert_eq!(b.mls.epoch(group_id).unwrap(), epoch);
    // Not resent any more: the unexpired row is gone too.
    assert!(pending_invites_due_for_resend(&b, NOW).unwrap().is_empty());
}

#[test]
fn remove_pending_invite_refuses_what_is_not_pending() {
    let (_a, mut b, group_id, _welcome) = pending_pair();
    // The peer answered: this is an established DM now.
    b.clear_pending_peer(group_id).unwrap();
    let row = b.store().chat_get_conversation(group_id).unwrap().unwrap();

    let err = b.remove_pending_invite(group_id).unwrap_err();
    assert!(matches!(err, ChatError::NotPendingInvite));
    assert_eq!(b.store().chat_get_conversation(group_id).unwrap(), Some(row));

    let err = b.remove_pending_invite([8u8; 32]).unwrap_err();
    assert!(matches!(err, ChatError::NotPendingInvite));
}

#[test]
fn a_welcome_on_our_invite_route_becomes_a_request_not_a_join() {
    // Spec 2026-11-29 §4: under the product default the Welcome is
    // stored and announced; MLS never sees it, nothing is joined.
    let (mut a, b, group_id, welcome) = manual_pair();
    let sender = b.identity.device.public_key();

    let events = a.receive_envelope(&welcome).expect("stored");

    assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { sender_device_pk }] if *sender_device_pk == sender));
    let requests = a.list_invite_requests().unwrap();
    assert!(matches!(requests.as_slice(), [row] if row.sender_device_pk == sender && row.status == CHAT_INVITE_PENDING));
    assert_eq!(requests[0].inviter_user_id, b.user_id(), "the card on the Welcome names the inviter");
    assert!(requests[0].nickname.is_none(), "the inviter set no nickname");
    assert!(!requests[0].envelope.is_empty(), "the Welcome is kept for the accept");
    assert!(a.store().chat_get_conversation(group_id).unwrap().is_none(), "nothing joined");
    assert!(a.mls.epoch(group_id).is_err(), "MLS did not process the Welcome");
    assert!(a.take_pending_envelopes().is_empty(), "nothing goes out: the inviter keeps waiting");
    assert!(b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer);
}

#[test]
fn a_resend_of_a_pending_request_replaces_the_envelope_and_stays_quiet() {
    // Review Focus #2: the inviter's resend is a re-wrapped Welcome
    // (new envelope id, same MLS payload). One request, no second
    // event, and the newer envelope is what an accept will feed MLS.
    let (mut a, b, _group_id, welcome) = manual_pair();
    let _sender = b.identity.device.public_key();
    a.receive_envelope(&welcome).unwrap();
    let first = a.list_invite_requests().unwrap().remove(0);
    a.advance_clock(60_000);
    let row = b.store().chat_list_pending_invites().unwrap().remove(0);
    let resend = b.rebuild_welcome_envelope(&row, NOW + 60_000).unwrap();
    assert_ne!(resend.message_id, welcome.message_id);

    let events = a.receive_envelope(&resend).unwrap();

    assert!(events.is_empty(), "not a new request");
    let requests = a.list_invite_requests().unwrap();
    assert!(matches!(requests.as_slice(), [row] if row.status == CHAT_INVITE_PENDING));
    assert_eq!(requests[0].envelope, resend.encode_to_vec());
    assert_ne!(requests[0].envelope, welcome.encode_to_vec());
    assert_eq!(requests[0].created_at_ms, first.created_at_ms, "the arrival time is kept");
    assert!(requests[0].updated_at_ms > requests[0].created_at_ms);
}

#[test]
fn a_resend_without_a_card_keeps_the_inviter_first_seen() {
    // The resend's card is not re-read: if the re-wrapped Welcome
    // carries no card (or one that no longer verifies), the inviter
    // identity and nickname of the first arrival stay on the row.
    let (mut a, b, _group_id, welcome) = manual_pair();
    a.receive_envelope(&welcome).unwrap();
    let first = a.list_invite_requests().unwrap().remove(0);
    a.advance_clock(60_000);
    let row = b.store().chat_list_pending_invites().unwrap().remove(0);
    let ticket = GroupAdmissionTicket::decode(row.invite_ticket.as_slice()).unwrap();
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: row.invite_route_id.to_vec(),
        sender_peer_id: ocn_net_peer_id_bytes(&b.identity.device.public_key()),
        sender_device_id: b.identity.device.public_key().to_vec(),
        epoch: b.mls.epoch(row.group_id).unwrap_or(0),
        message_type: MessageType::MlsWelcome as i32,
        created_at_ms: NOW + 60_000,
        ttl_seconds: WELCOME_TTL_SECONDS,
        mls_payload: row.mls_payload.clone(),
        sender_card: Vec::new(),
    };
    let resend = build_envelope(&b.identity.device, &body, ticket);
    assert_ne!(resend.message_id, welcome.message_id);

    let events = a.receive_envelope(&resend).unwrap();

    assert!(events.is_empty(), "not a new request");
    let requests = a.list_invite_requests().unwrap();
    assert!(matches!(requests.as_slice(), [row] if row.status == CHAT_INVITE_PENDING));
    assert_eq!(requests[0].inviter_user_id, first.inviter_user_id, "the inviter id survives");
    assert_eq!(requests[0].inviter_user_id, b.user_id());
    assert_eq!(requests[0].nickname, first.nickname);
    assert_eq!(requests[0].created_at_ms, first.created_at_ms);
    assert_eq!(requests[0].envelope, resend.encode_to_vec());
}

#[test]
fn a_new_invite_from_the_same_device_is_a_new_request() {
    // The inviter removed the pending invite and invited again: a new
    // group, a new MLS payload, a new request.
    let (mut a, mut b, group_id, welcome) = manual_pair();
    let sender = b.identity.device.public_key();
    a.receive_envelope(&welcome).unwrap();
    let first_hash = a.list_invite_requests().unwrap()[0].payload_hash;
    b.remove_pending_invite(group_id).unwrap();
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, second, _targets) =
        b.add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [5u8; 32]).unwrap();

    let events = a.receive_envelope(&second).unwrap();

    assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { sender_device_pk }] if *sender_device_pk == sender));
    let requests = a.list_invite_requests().unwrap();
    assert!(matches!(requests.as_slice(), [row] if row.sender_device_pk == sender && row.status == CHAT_INVITE_PENDING));
    assert_ne!(requests[0].payload_hash, first_hash);
}

#[test]
fn a_declined_sender_stays_quiet_until_they_send_a_new_invite() {
    // Spec §0.2: the decline is silent and remembered. The same
    // Welcome again (the relay re-pushing it, or a resend) is dropped
    // without a word; a genuinely new invite asks again.
    let (mut a, mut b, group_id, welcome) = manual_pair();
    let sender = b.identity.device.public_key();
    a.receive_envelope(&welcome).unwrap();
    a.decline_invite(sender).unwrap();

    assert!(a.receive_envelope(&welcome).unwrap().is_empty(), "the same Welcome is not news");
    let row = b.store().chat_list_pending_invites().unwrap().remove(0);
    let resend = b.rebuild_welcome_envelope(&row, NOW + 60_000).unwrap();
    assert!(a.receive_envelope(&resend).unwrap().is_empty(), "nor is a resend of it");
    assert!(matches!(a.list_invite_requests().unwrap().as_slice(), [row] if row.status == CHAT_INVITE_DECLINED));

    b.remove_pending_invite(group_id).unwrap();
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, second, _targets) =
        b.add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [5u8; 32]).unwrap();
    let events = a.receive_envelope(&second).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { sender_device_pk }] if *sender_device_pk == sender), "a new invite asks again");
    assert!(matches!(a.list_invite_requests().unwrap().as_slice(), [row] if row.status == CHAT_INVITE_PENDING));
}

#[test]
fn a_card_from_another_device_costs_the_sender_their_name() {
    // Review Focus #4 / spec §3: the card is bound to the envelope's
    // sender. A Welcome whose card names somebody else shows the short
    // id alone — no nickname, no inviter id. The honest one is the control.
    let mut a = fresh_core(21);
    a.set_invite_policy(InvitePolicy::Manual);
    let mut b = fresh_core(22);
    b.set_own_profile(NOW, Some("Ming"), None).unwrap();
    let mut mallory = fresh_core(23);
    let mut c = fresh_core(24);
    c.set_invite_policy(InvitePolicy::Manual);
    let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
    let (_applied, welcome, _targets) =
        b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
    // b's Welcome, with mallory's card in the body, sealed by b — and
    // re-targeted at c's invite route: the relay delivers by the body's
    // route, so this is what would bring the envelope to c at all.
    let mut body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
    body.sender_card = mallory.legacy_identity_card(&[]).unwrap().encode();
    body.route_id = c.identity.invite_route_id.to_vec();
    let ticket = welcome.admission_ticket.clone().unwrap();
    let forged = build_envelope(&b.identity.device, &body, ticket);

    a.receive_envelope(&welcome).unwrap();
    c.receive_envelope(&forged).unwrap();

    let honest = a.list_invite_requests().unwrap().remove(0);
    assert_eq!((honest.inviter_user_id, honest.nickname.as_deref()), (b.user_id(), Some("Ming")));
    let shown = c.list_invite_requests().unwrap().remove(0);
    assert_eq!(shown.sender_device_pk, b.identity.device.public_key(), "the row is still the sender's");
    assert_eq!(shown.inviter_user_id, [0u8; 32]);
    assert_eq!(shown.nickname, None);
}

#[test]
fn a_welcome_for_a_group_we_already_joined_is_dropped() {
    // A Welcome replayed after we accepted (relay re-push, a resend)
    // is neither a request nor a second join.
    let (mut a, b, group_id, welcome) = manual_pair();
    let sender = b.identity.device.public_key();
    a.receive_envelope(&welcome).unwrap();
    let events = a.accept_invite(sender).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]));
    let epoch = a.mls.epoch(group_id).unwrap();
    a.take_pending_envelopes();
    let row = b.store().chat_list_pending_invites().unwrap().remove(0);
    let resend = b.rebuild_welcome_envelope(&row, NOW + 60_000).unwrap();

    assert!(a.receive_envelope(&welcome).unwrap().is_empty());
    assert!(a.receive_envelope(&resend).unwrap().is_empty());
    // P12: the list never shows an accepted row; the decided row stays
    // in the store as a dedup record.
    let decided = a.store().chat_get_invite_request(sender).unwrap().expect("the accepted row stays in the store");
    assert_eq!(decided.status, CHAT_INVITE_ACCEPTED, "the request is decided");
    assert_eq!(a.mls.epoch(group_id).unwrap(), epoch, "joined once");
    assert!(a.take_pending_envelopes().is_empty(), "no second notice");
}
