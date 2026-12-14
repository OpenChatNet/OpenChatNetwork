//! Opening a store, fingerprints, sending and receiving, and acks.
use super::support::*;
use super::*;

#[tokio::test]
async fn open_existing_store_with_wrong_phrase_is_identity_mismatch() {
    // I3: a wrong-but-valid phrase over an existing store must fail
    // typed, leave the store intact, and keep the pinned fingerprint
    // untouched (a retry with the right phrase still works after).
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("store.db");
    let (chat, mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &db,
    )
    .await
    .unwrap();
    let right_phrase = mnemonic.unwrap().to_string();
    drop(chat);
    let wrong_phrase = crate::identity::generate_mnemonic().to_string();
    let err = ChatService::open(
        Some(wrong_phrase),
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &db,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ChatError::IdentityMismatch), "got {err:?}");
    // Store intact and still pinned to the original identity.
    assert!(db.exists());
    // The right phrase still opens after the refused attempt.
    let (chat, fresh) = ChatService::open(
        Some(right_phrase),
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &db,
    )
    .await
    .unwrap();
    assert!(fresh.is_none());
    drop(chat);
}

#[tokio::test]
async fn open_fresh_store_ok_writes_fingerprint_legacy_self_heals() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("store.db");
    let (chat, mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &db,
    )
    .await
    .unwrap();
    let phrase = mnemonic.unwrap().to_string();
    drop(chat);
    // Fresh open pinned the store: the fingerprint file exists.
    let fp = crate::fingerprint::fingerprint_path(&db);
    assert!(fp.exists(), "open persists the identity fingerprint");
    // Legacy store (pre-binding): no fingerprint file -> any valid
    // phrase opens and the store gets bound to that identity.
    let legacy = dir.path().join("legacy.db");
    {
        let (chat, m) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &legacy,
        )
        .await
        .unwrap();
        let legacy_phrase = m.unwrap().to_string();
        drop(chat);
        std::fs::remove_file(crate::fingerprint::fingerprint_path(&legacy)).unwrap();
        let other = crate::identity::generate_mnemonic().to_string();
        ChatService::open(
            Some(other),
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &legacy,
        )
        .await
        .unwrap_or_else(|e| panic!("legacy store must open unbound: {e:?}"));
        // Now bound to `other`: the original phrase no longer opens it.
        let err = ChatService::open(
            Some(legacy_phrase),
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &legacy,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ChatError::IdentityMismatch));
    }
    // Sanity on the happy path used above: same phrase reopens.
    let (_again, fresh) = ChatService::open(
        Some(phrase),
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &db,
    )
    .await
    .unwrap();
    assert!(fresh.is_none(), "restore path hands back no fresh mnemonic");
}

#[tokio::test]
async fn import_backup_pins_target_to_the_backup_identity() {
    // The imported store must open with the backup's phrase and refuse
    // a different one — the fingerprint travels with the import logic.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("store.db");
    let (chat, mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &db,
    )
    .await
    .unwrap();
    let phrase = mnemonic.unwrap().to_string();
    let out = dir.path().join("b.ocnbk");
    chat.export_backup(&out, crate::backup::BackupScope::Full).unwrap();
    drop(chat);
    let target = dir.path().join("imported.db");
    crate::backup::import_backup(&phrase, &out, &target).unwrap();
    let (_ok, fresh) = ChatService::open(
        Some(phrase),
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &target,
    )
    .await
    .unwrap();
    assert!(fresh.is_none());
    let other = crate::identity::generate_mnemonic().to_string();
    let err = ChatService::open(
        Some(other),
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &target,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ChatError::IdentityMismatch));
}

#[test]
fn identity_mismatch_error_carries_no_phrase_or_key_material() {
    // R12: neither Debug nor Display of the new variant may render
    // anything derived from the phrase (it carries no payload at all).
    let err = ChatError::IdentityMismatch;
    let text = format!("{err:?} {err}");
    for word in ["abandon", "mnemonic", "secret", "seed"] {
        assert!(!text.contains(word), "{word} leaked: {text}");
    }
}

#[test]
fn invite_next_due_sixty_on_success_ten_on_failure() {
    let now = std::time::Instant::now();
    // Never subscribed: not due yet, first subscribe is explicit.
    assert!(invite_next_due(None, false) > now);
    // Success tier: due 60s out.
    assert_eq!(
        invite_next_due(Some(now), false).duration_since(now).as_secs(),
        60
    );
    // Failure tier: due 10s out (retry sooner, no per-pick churn).
    assert_eq!(
        invite_next_due(Some(now), true).duration_since(now).as_secs(),
        10
    );
}

#[test]
fn the_timeline_pages_back_from_its_newest_rows() {
    // Ten-thousand-record conversations (2026-12-06): the panel opens
    // on the newest page, the next page starts before the oldest row
    // of the last, and together the pages are the whole timeline.
    let core = fresh_core(31);
    let group = [4u8; 32];
    let mut seqs = Vec::new();
    for i in 0..7u8 {
        // Row 2 carries a picture, from a sender with a synced profile:
        // an older page reads the media and the name like the whole does.
        seqs.push(if i == 2 {
            core.store()
                .chat_insert_outbound_media(
                    group,
                    [i; 32],
                    &ChatMediaRow { kind: 1, mime: "image/webp".into(), width: 300, height: 200, duration_ms: 0, bytes: vec![7; 32] },
                    4,
                    1_002,
                )
                .unwrap()
        } else {
            let body = format!("row {i}");
            core.store().chat_insert_outbound(group, [i; 32], body.as_bytes(), 4, 1_000 + u64::from(i)).unwrap()
        });
    }
    core.store().chat_set_row_sender_user_id(seqs[2], [2; 32]).unwrap();
    core.store()
        .chat_put_profile_if_absent(&ChatProfileRow {
            user_id: [2; 32],
            nickname: "Ada".into(),
            avatar: Some(vec![8; 16]),
            avatar_mime: Some("image/jpeg".into()),
            updated_at_ms: 77,
            received_at_ms: 1,
        })
        .unwrap();
    core.store().chat_insert_outbound([5u8; 32], [9u8; 32], b"another conversation", 4, 1).unwrap();

    let whole = core.timeline(group).unwrap();
    assert_eq!(whole.iter().map(|item| item.local_seq).collect::<Vec<_>>(), seqs);

    // The newest three, oldest first.
    let first = core.timeline_page(group, None, 3).unwrap();
    assert_eq!(first.iter().map(|item| item.local_seq).collect::<Vec<_>>(), seqs[4..]);
    assert_eq!(first[2].body, b"row 6");
    // The page before the first page's oldest row, then the rest.
    let second = core.timeline_page(group, Some(first[0].local_seq), 3).unwrap();
    assert_eq!(second.iter().map(|item| item.local_seq).collect::<Vec<_>>(), seqs[1..4]);
    let third = core.timeline_page(group, Some(second[0].local_seq), 3).unwrap();
    assert_eq!(third.iter().map(|item| item.local_seq).collect::<Vec<_>>(), seqs[..1]);
    // Nothing before the first row; nothing in a conversation without history.
    assert!(core.timeline_page(group, Some(seqs[0]), 3).unwrap().is_empty());
    assert!(core.timeline_page([6u8; 32], None, 50).unwrap().is_empty());

    // A paged item reads like the same row of the whole timeline; the
    // older page's media row carries its picture facts and its sender's
    // name and avatar stamp.
    for (paged, every) in second.iter().zip(&whole[1..]) {
        assert_eq!(paged.body, every.body);
        assert_eq!((paged.state, paged.inbound, paged.acks), (every.state, every.inbound, every.acks));
        assert_eq!((paged.sender_user_id, &paged.sender_name), (every.sender_user_id, &every.sender_name));
        assert_eq!(paged.sender_avatar_updated_at_ms, every.sender_avatar_updated_at_ms);
        assert_eq!(paged.media, every.media);
    }
    let picture = second.iter().find(|item| item.local_seq == seqs[2]).unwrap();
    assert_eq!((picture.media.as_ref().map(|m| m.mime.as_str()), picture.sender_name.as_deref()), (Some("image/webp"), Some("Ada")));
    assert_eq!(picture.sender_avatar_updated_at_ms, Some(77));

    // The list's preview is the last row alone.
    let last = core.timeline_last(group).unwrap().unwrap();
    assert_eq!((last.local_seq, last.body.clone()), (seqs[6], b"row 6".to_vec()));
    assert!(core.timeline_last([6u8; 32]).unwrap().is_none());
}

#[test]
fn resend_skips_expired_pending_invites() {
    // Row older than INVITE_TTL_MS must not be resent; fresh row must.
    let core = fresh_core(31);
    core.store().chat_upsert_pending_invite(&ChatPendingInviteRow {
        group_id: [4u8; 32],
        invite_route_id: [9u8; 32],
        peer_user_id: [1u8; 32],
        mls_payload: vec![7u8; 10],
        invite_ticket: Vec::new(),
        created_at_ms: NOW - INVITE_TTL_MS - 1, // expired
        sender_card: Vec::new(),
    }).unwrap();
    core.store().chat_upsert_pending_invite(&ChatPendingInviteRow {
        group_id: [5u8; 32],
        invite_route_id: [9u8; 32],
        peer_user_id: [1u8; 32],
        mls_payload: vec![8u8; 10],
        invite_ticket: Vec::new(),
        created_at_ms: NOW - 1, // fresh
        sender_card: Vec::new(),
    }).unwrap();
    let due: Vec<[u8; 32]> = pending_invites_due_for_resend(&core, NOW)
        .unwrap().iter().map(|r| r.group_id).collect();
    assert_eq!(due, vec![[5u8; 32]], "expired row skipped, fresh row kept");
}

#[test]
fn timeline_merges_directions_by_sender_presence() {
    // fresh_core opens an in-memory MlsService; write rows directly.
    let core = fresh_core(31);
    let store = core.store();
    let out = store.chat_insert_outbound(
        [4u8; 32], [1u8; 32], b"sent", crate::state::STATE_R0, NOW).unwrap();
    let _inb = store.chat_insert_inbound(
        [4u8; 32], [2u8; 32], b"got", &[99u8; 32], NOW + 1).unwrap();
    // Ack the outbound row twice via the existing ack-writing path
    // (idempotent per member): the timeline must surface the count.
    assert!(store.chat_add_ack([1u8; 32], [7u8; 32]).unwrap());
    assert!(!store.chat_add_ack([1u8; 32], [7u8; 32]).unwrap(), "duplicate ack");
    assert!(store.chat_add_ack([1u8; 32], [8u8; 32]).unwrap());
    let items = core.timeline([4u8; 32]).unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].local_seq, out);
    assert!(!items[0].inbound, "outbound row: sender_device_pk is NULL");
    assert_eq!(items[0].body, b"sent".to_vec());
    assert_eq!(items[0].acks, 2, "outbound row carries its ack count");
    assert!(items[1].inbound, "inbound row: sender_device_pk present");
    assert_eq!(items[1].state, 4, "inbound lands as R4/delivered");
    assert_eq!(items[1].acks, 0, "inbound rows collect no acks");
}

#[test]
fn session_fingerprint_ignores_roster_order_and_repeated_members() {
    let a = member(1);
    let mut b = member(2);
    b.leaf_index = 7;
    assert_eq!(session_fingerprint_of(&[a, b]), session_fingerprint_of(&[b, a]));
    assert_eq!(
        session_fingerprint_of(&[a, b]),
        session_fingerprint_of(&[a, b, a]),
        "a repeated member adds nothing"
    );
}

#[test]
fn session_fingerprint_moves_with_a_new_member_or_a_new_device_key() {
    let (a, b) = (member(1), member(2));
    let dm = session_fingerprint_of(&[a, b]);
    assert_ne!(dm, session_fingerprint_of(&[a, b, member(3)]), "someone else joined");
    let mut rotated = b;
    rotated.device_public_key = [9; 32];
    assert_ne!(dm, session_fingerprint_of(&[a, rotated]), "a device key was replaced");
    let mut other_user = b;
    other_user.user_id = [8; 32];
    assert_ne!(dm, session_fingerprint_of(&[a, other_user]));
}

#[test]
fn session_fingerprint_is_domain_separated() {
    // The same bytes hashed without the session domain must differ:
    // identities and message ids use this hash function too.
    let members = [member(1), member(2)];
    let mut bare = Sha256::new();
    for m in &members {
        bare.update(m.user_id);
        bare.update(m.device_public_key);
    }
    let unseparated: [u8; 32] = bare.finalize().into();
    assert_ne!(session_fingerprint_of(&members), unseparated);
}

#[test]
fn session_fingerprint_agrees_on_both_sides_of_a_dm() {
    let (a, b, _ua, _ub) = dm_pair();
    assert_eq!(
        a.session_fingerprint(GROUP).expect("a's roster"),
        b.session_fingerprint(GROUP).expect("b's roster")
    );
}

#[test]
fn session_fingerprint_names_a_group_this_service_does_not_hold() {
    let a = fresh_core(21);
    assert!(matches!(
        a.session_fingerprint([4u8; 32]),
        Err(ChatError::Mls(ServiceError::UnknownGroup))
    ));
}

#[test]
fn session_fingerprint_matches_once_the_peer_has_joined() {
    // A offers a card, B scans it. B creates the group and invites
    // A's key package, so B's roster already names both devices; A
    // holds no group until the Welcome is processed. Until then there
    // is nobody to compare with, which is why the contact card says
    // "generated once the contact accepts" for a pending invite.
    let mut a = fresh_core(21);
    let mut b = fresh_core(22);
    let card = a.legacy_identity_card(&[]).expect("card").encode();
    let (_applied, welcome, _targets) =
        b.add_contact_from_qr(&card, NOW, [4u8; 32], [5u8; 32]).expect("add contact");
    let before = b.session_fingerprint([4u8; 32]).expect("the inviter's roster");
    assert_ne!(before, session_fingerprint_of(&[]), "the inviter is in it");
    assert!(a.session_fingerprint([4u8; 32]).is_err(), "the joiner holds no group yet");
    a.receive_envelope(&welcome).expect("a joins");
    let established = b.session_fingerprint([4u8; 32]).expect("both joined");
    assert_eq!(
        established,
        a.session_fingerprint([4u8; 32]).expect("the joiner's roster")
    );
    // The inviter's digest did not move: it named A's device from the
    // invite on, so what A compares against is what B had all along.
    assert_eq!(before, established);
}

#[test]
fn send_message_creates_r0_and_envelope() {
    let (mut a, _b, _ua, _ub) = dm_pair();
    let (seq, env, _t) = a.send_message(GROUP, b"hi").expect("send");
    let row = a.store().chat_get_outbound(seq).expect("store").expect("row");
    assert_eq!(row.state, crate::state::STATE_R0);
    assert_eq!(row.body, b"hi");
    assert_eq!(row.group_id, GROUP);
    // mls_payload is MLS ciphertext (decrypted only by group members);
    // payload correctness is asserted end-to-end in the receive test.
    // Envelope identity must match the stored row for ack referencing.
    assert_eq!(env.message_id.as_slice(), &row.message_id);
}

#[test]
fn receive_persists_and_auto_acks_then_r4() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    // A year on the fixture ticket: outside the renewal window, so a
    // Chat queues no ticket request here, only the ack and the profile
    // request.
    let (seq, env, _t) = a.send_message(GROUP, b"hello").expect("send");
    // B receives: chat events, auto-ack queued.
    let events = b.receive_envelope(&env).expect("receive");
    assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })));
    let inbound_seq = events
        .iter()
        .find_map(|e| match e {
            ChatEvent::MessageNew { local_seq, .. } => Some(*local_seq),
            _ => None,
        })
        .expect("MessageNew carries local_seq");
    assert_eq!(
        b.store().chat_get_outbound(inbound_seq).unwrap().unwrap().body,
        b"hello"
    );
    let acks = b.take_pending_envelopes();
    assert_eq!(acks.len(), 2, "auto-ack queued, then the profile request");
    // A receives B's ack: R4.
    let events_a = a.receive_envelope(&acks[0]).expect("a gets ack");
    assert!(events_a
        .iter()
        .any(|e| matches!(e, ChatEvent::AckCount { acks: 1, message_id, .. }
            if *message_id == a.store().chat_get_outbound(seq).unwrap().unwrap().message_id)));
    let row = a.store().chat_get_outbound(seq).expect("store").expect("row");
    assert_eq!(row.state, crate::state::STATE_R4, "first ack reaches R4");
}

#[test]
fn ack_for_unknown_message_persists_without_error() {
    // Review Focus 3: ack arriving before/outliving its message row must
    // not be dropped nor error the receive loop.
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let ack = ChatPayload::ack([42u8; 32], b.identity.device.public_key()).encode();
    let ticket = {
        // Build the ack envelope through B's own send path machinery:
        // simplest is send_message then swap the payload — instead we
        // craft one directly with B's device + the group ticket A knows.
        let signer = OcnSigner::new(&b.identity.device);
        let body = b
            .mls
            .send_application(&signer, GROUP, &ack, None)
            .expect("b seals ack payload");
        let epoch = b.mls.epoch(GROUP).expect("epoch");
        let full = ocn_proto::v1::MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: b.route_of_group(GROUP).unwrap().to_vec(),
            sender_peer_id: ocn_net_peer_id_bytes(&b.identity.device.public_key()),
            sender_device_id: b.identity.device.public_key().to_vec(),
            epoch,
            message_type: MessageType::MlsApplication as i32,
            created_at_ms: NOW,
            ttl_seconds: 600,
            mls_payload: body,
            sender_card: Vec::new(),
        };
        let t = b.mls.current_route_ticket(GROUP).expect("ticket");
        build_envelope(&b.identity.device, &full, t)
    };
    let events = a.receive_envelope(&ack_envelope_ref(&ticket)).expect("ack first");
    // No outbound row for [42;32] on A: ack persists in chat_acks, no
    // events reference it.
    assert_eq!(a.store().chat_count_acks([42u8; 32]).expect("count"), 1);
    assert!(events.is_empty());
    // When A actually learns of the message later the ack is already
    // counted (no loss): insert a matching row and ack again -> dedup.
    let seq = a
        .store()
        .chat_insert_outbound(GROUP, [42u8; 32], b"late-known", crate::state::STATE_R0, NOW)
        .expect("insert late row");
    let _ = a
        .store()
        .chat_add_ack([42u8; 32], b.identity.device.public_key());
    assert_eq!(a.store().chat_count_acks([42u8; 32]).expect("count"), 1, "idempotent");
    let _ = seq;
}

#[test]
fn forged_ack_member_is_attributed_to_authenticated_sender() {
    // Final review Important 4: the payload's ack_member is a claim;
    // the MLS-authenticated sender is the truth. A member forging an
    // ack in another's name must not pollute chat_acks.
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let (seq, _env, _t) = a.send_message(GROUP, b"m").expect("send");
    let message_id: [u8; 32] = a
        .store()
        .chat_get_outbound(seq)
        .unwrap()
        .unwrap()
        .message_id
        .as_slice()
        .try_into()
        .unwrap();
    let forged = ChatPayload {
        kind: Some(Kind::Ack(crate::chat_payload::DeliveryAck {
            ref_message_id: message_id.to_vec(),
            ack_member: vec![9u8; 32],
        })),
    }
    .encode();
    let ack = seal_from(&mut b, &forged);
    a.receive_envelope(&ack).expect("receive must not error");
    let acks = a.store().chat_list_acks(message_id).expect("acks");
    assert_eq!(acks.len(), 1);
    assert_eq!(
        acks[0], b.identity.device.public_key(),
        "ack attributed to the MLS-authenticated sender, not the payload claim"
    );
    assert_ne!(acks[0], [9u8; 32]);
}

#[test]
fn malformed_ack_fields_are_dropped_not_errored() {
    // Final review Important 2: pre-MLS/payload decode garbage must not
    // error the pump. A well-formed envelope whose ack payload carries
    // a non-32B ref_message_id is dropped silently.
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let bad = ChatPayload {
        kind: Some(Kind::Ack(crate::chat_payload::DeliveryAck {
            ref_message_id: vec![0u8; 31],
            ack_member: vec![0u8; 32],
        })),
    }
    .encode();
    let ack = seal_from(&mut b, &bad);
    let events = a.receive_envelope(&ack).expect("must not error the pump");
    assert!(events.is_empty());
}

#[test]
fn garbage_envelope_bytes_are_dropped_not_errored() {        // Final review Important 2: attacker-controlled envelope bytes hit
    // MessageEnvelopeBody::decode first — that must drop, not error.
    let (mut a, _b, _ua, _ub) = dm_pair();
    let env = MessageEnvelope {
        body_bytes: b"\xff\xff\xffgarbage".to_vec(),
        ..Default::default()
    };
    assert!(a.receive_envelope(&env).expect("no error").is_empty());

    // Decodable body with a short sender_device_id: dropped too.
    let short = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: ROUTE.to_vec(),
        sender_peer_id: vec![],
        sender_device_id: vec![7u8; 31],
        epoch: 0,
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: NOW,
        ttl_seconds: 600,
        mls_payload: vec![],
        sender_card: Vec::new(),
    };
    let env2 = MessageEnvelope {
        body_bytes: short.encode_to_vec(),
        ..Default::default()
    };
    assert!(a.receive_envelope(&env2).expect("no error").is_empty());
}

#[test]
fn inbound_rows_carry_sender_outbound_rows_do_not() {
    // Final review Important 1: persisted history must distinguish
    // sent from received across restarts — the row's sender column is
    // the only durable record of direction.
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let (seq, env, _t) = a.send_message(GROUP, b"hi").expect("send");
    let events = b.receive_envelope(&env).expect("receive");
    let inbound_seq = events
        .iter()
        .find_map(|e| match e {
            ChatEvent::MessageNew { local_seq, .. } => Some(*local_seq),
            _ => None,
        })
        .expect("MessageNew carries local_seq");
    let inbound = b.store().chat_get_outbound(inbound_seq).unwrap().unwrap();
    assert_eq!(inbound.state, crate::state::STATE_R4);
    assert_eq!(
        inbound.sender_device_pk.as_deref(),
        Some(a.identity.device.public_key().as_slice()),
        "inbound row records the peer's device key"
    );
    let own = a.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!(own.sender_device_pk, None, "own sends carry no sender");
}

#[test]
fn garbage_application_payload_is_dropped_silently() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let (_seq, env, _t) = a.send_message(GROUP, b"real").expect("send");
    // Rebuild the envelope with garbage MLS payload but valid framing.
    let mut body = MessageEnvelopeBody::decode(env.body_bytes.as_slice()).expect("body");
    body.mls_payload = b"\xff\xff\xff".to_vec();
    let signer = OcnSigner::new(&a.identity.device);
    let t = a.mls.current_route_ticket(GROUP).expect("ticket");
    let bad = build_envelope(&a.identity.device, &body, t);
    let _ = &signer;
    let events = b.receive_envelope(&bad).expect("no error");
    assert!(events.is_empty(), "garbage must not error nor emit events");
    assert!(b.take_pending_envelopes().is_empty());
}

#[test]
fn duplicate_ack_is_idempotent() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let (seq, env, _t) = a.send_message(GROUP, b"m").expect("send");
    let _ = b.receive_envelope(&env).expect("b receives");
    for ack in b.take_pending_envelopes() {
        // Same ack replayed twice (relay dedup failure simulation).
        let _ = a.receive_envelope(&ack.clone()).expect("ack 1");
        let events = a.receive_envelope(&ack).expect("ack 2");
        assert!(!events
            .iter()
            .any(|e| matches!(e, ChatEvent::AckCount { acks, .. } if *acks != 1)));
    }
    assert_eq!(a.store().chat_count_acks(env_message_id(&env)).expect("count"), 1);
    let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!(row.state, crate::state::STATE_R4);
}

#[test]
fn relay_receipts_drive_r1_r2_via_on_submit_accepted() {
    let (mut a, _b, _ma, _mb) = dm_pair();
    let (seq, _env, _t) = a.send_message(GROUP, b"m").expect("send");
    assert!(a.on_submit_accepted(seq, true).expect("first").is_some());
    assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R1);
    // duplicate first receipt must not advance twice
    assert!(a.on_submit_accepted(seq, true).expect("dup").is_none());
    assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R1);
    assert!(a.on_submit_accepted(seq, false).expect("second").is_some());
    assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R2);
}

#[test]
fn message_id_verifies_against_body_hash() {
    // Sanity: envelopes carry domain_sha256(DOMAIN_MSG_ID, body_bytes) —
    // ChatCore relies on it for ack referencing.
    let (mut a, _b, _ma, _mb) = dm_pair();
    let (_seq, env, _t) = a.send_message(GROUP, b"x").expect("send");
    assert_eq!(env.message_id, domain_sha256(DOMAIN_MSG_ID, &env.body_bytes));
}

#[test]
fn send_message_self_mints_when_no_cached_ticket() {
    // Ticket persistence shipped mid-M5.3: rows written before it reload
    // with no cached route ticket, and the first send after restart
    // failed with "no cached route ticket for the commit envelope".
    // The relay gate accepts any self-consistent ticket on the
    // submitted route (see route_ticket_claims_the_target_route_not_
    // our_own), so the sender recovers by minting a fresh one for the
    // group's route instead of failing.
    let identity = crate::identity::identity_from_secret([21u8; 32]);
    let route_ids = ocn_core::route::derive_route(&GROUP, &[3u8; 32], &identity.root.public_key());
    let credential =
        OcnSigner::credential(&identity.root.user_id(), &identity.device);
    let mut mls = service();
    let signer = OcnSigner::new(&identity.device);
    mls.create_group(&signer, &credential, GROUP, route_ids.route_id, [3u8; 32])
        .expect("create");
    // Deliberately NO set_route_ticket: the cache is empty.
    let mut core = ChatCore::new(mls, identity);
    let (seq, _envelope, ticket) =
        core.send_message(GROUP, b"hi").expect("send self-mints a ticket");
    assert_eq!(seq, 1);
    let claims =
        GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice()).unwrap();
    assert_eq!(claims.route_id, route_ids.route_id.to_vec());
    assert_eq!(claims.route_salt, route_ids.route_salt.to_vec());
    // The minted ticket is cached (and persisted) for later sends.
    assert!(core.mls.current_route_ticket(GROUP).is_ok());
    let (_seq2, _env2, ticket2) =
        core.send_message(GROUP, b"again").expect("second send uses cache");
    // Same ticket object comes back: no re-mint churn per message.
    assert_eq!(ticket2.claims_bytes, ticket.claims_bytes);
}

#[tokio::test]
async fn contacts_only_export_through_the_service_restores_without_history() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("a.db");
    let (svc, mnemonic) = ChatService::open(
        None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db).await.unwrap();
    let phrase = mnemonic.expect("mnemonic from open");
    svc.core()
        .store()
        .chat_upsert_conversation(&ocn_client::store::ChatConversationRow {
            group_id: GROUP,
            kind: "dm".into(),
            display_name: Some("ab12".into()),
            note: None,
            pending_peer: false,
            created_at_ms: NOW,
            peer_user_id: None,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })
        .unwrap();
    svc.core()
        .store()
        .chat_insert_outbound(GROUP, [7u8; 32], b"hello", crate::state::STATE_R1, NOW)
        .unwrap();
    let out = dir.path().join("lite.ocnbk");

    // The live service's connection can pin the WAL; retry once quiet.
    let scope = crate::backup::BackupScope::ContactsOnly;
    let exported = match svc.export_backup(&out, scope) {
        Ok(exported) => exported,
        Err(_) => {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            svc.export_backup(&out, scope).expect("export after quiet retry")
        }
    };

    assert_eq!(exported.path, out);
    let target = dir.path().join("b.db");
    crate::backup::import_backup(&phrase.to_string(), &out, &target).unwrap();
    let store = ocn_client::store::ClientStore::open(&target).unwrap();
    assert!(store.chat_get_conversation(GROUP).unwrap().is_some(), "the contact survives");
    assert!(store.chat_list_outbound(GROUP).unwrap().is_empty(), "the history does not");
}
