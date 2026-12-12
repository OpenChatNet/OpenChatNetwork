//! Fixtures of the chat tests: media and attachments, and a store that refuses writes.
use super::support::*;
use super::*;

// --- Inline media (V1.3 spec §7) ---

pub(super) fn image_media() -> ChatMedia {
    ChatMedia {
        kind: media_kind::IMAGE,
        mime: "image/jpeg".into(),
        data: crate::profile::fixtures::jpeg(64, 64),
        width: Some(64),
        height: Some(64),
        duration_ms: None,
    }
}

pub(super) fn sticker_media() -> ChatMedia {
    ChatMedia {
        kind: media_kind::STICKER,
        mime: "image/webp".into(),
        data: crate::profile::fixtures::webp_lossless(64, 64),
        width: Some(64),
        height: Some(64),
        duration_ms: None,
    }
}

pub(super) fn voice_media() -> ChatMedia {
    let mut data = b"\0\0\0\x18ftypM4A \0\0\0\0M4A mp42isom".to_vec();
    data.resize(4096, 0x55);
    ChatMedia {
        kind: media_kind::VOICE,
        mime: "audio/mp4".into(),
        data,
        width: None,
        height: None,
        duration_ms: Some(2_000),
    }
}

/// Seal any payload into this core's group the way a send does,
/// bypassing the send checks: how a buggy or hostile peer's media
/// reaches us.
pub(super) fn seal(core: &mut ChatCore, payload: &ChatPayload) -> MessageEnvelope {
    let ticket = core.group_route_ticket(GROUP).expect("a route ticket");
    let signer = OcnSigner::new(&core.identity.device);
    core.mls
        .send_envelope(&signer, GROUP, &payload.encode(), &ticket, None)
        .expect("seal")
}

pub(super) fn message_new(events: &[ChatEvent]) -> Option<u64> {
    events.iter().find_map(|e| match e {
        ChatEvent::MessageNew { local_seq, .. } => Some(*local_seq),
        _ => None,
    })
}

pub(super) fn attachment_meta() -> AttachmentMeta {
    AttachmentMeta {
        version: ATTACHMENT_VERSION,
        name: "report.pdf".into(),
        mime: "application/pdf".into(),
        plain_size: 300_000,
        cipher_size: attachment::cipher_size_of(300_000),
        cipher_hash: vec![0x11; 32],
        decrypt_key: vec![0x22; 32],
        nonce_salt: vec![0x33; 8],
        chunk_size: ATTACHMENT_CHUNK_BYTES as u32,
        chunk_count: attachment::chunk_count_of(300_000),
        kind: attachment_kind::FILE,
        thumb: Some(vec![0xff, 0xd8, 0xff]),
        thumb_mime: "image/jpeg".into(),
        locations: vec![attachment::blob_location(&libp2p::PeerId::random(), &[0x11; 32])],
        expires_at_ms: NOW + 86_400_000,
    }
}

/// `attachment_meta()` as a staged send starts: nothing is uploaded
/// yet, so there is no location and no expiry.
pub(super) fn staged_meta() -> AttachmentMeta {
    let mut meta = attachment_meta();
    meta.locations.clear();
    meta.expires_at_ms = 0;
    meta
}

/// A core with an attachments directory holding the kept file of one
/// staged attachment. Answers the core and the row's `local_seq`.
/// `dm_pair` alone writes no conversation row; one is seeded so the
/// history-clearing calls find the group (`established_pair`'s way).
pub(super) fn staged(dir: &std::path::Path) -> (ChatCore, u64) {
    let (mut a, _b, _ua, ub) = dm_pair();
    a.set_attachment_dir(Some(dir.to_path_buf()));
    seed_row(&a, GROUP, "dm", false, Some(ub));
    let file_id = "0a".repeat(32);
    std::fs::write(dir.join(&file_id), b"kept").unwrap();
    let seq = a.stage_attachment(GROUP, staged_meta(), file_id).expect("stage");
    (a, seq)
}

/// A core that received one file message, with an attachments
/// directory. Answers the core and the row's `local_seq`. The
/// conversation row is seeded (`dm_pair` alone writes none), so the
/// history-clearing calls find the group.
pub(super) fn received(dir: &std::path::Path) -> (ChatCore, u64) {
    let (mut a, mut b, ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.to_path_buf()));
    seed_row(&b, GROUP, "dm", false, Some(ua));
    let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
    let seq = message_new(&b.receive_envelope(&envelope).expect("receive")).expect("MessageNew");
    (b, seq)
}

/// A service over a fresh store with one group that owns a route
/// ticket and a conversation row — what the attachment calls look up.
pub(super) async fn group_service(dir: &std::path::Path) -> ChatService {
    let (mut svc, _phrase) = ChatService::open_with_attachments(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &dir.join("service.db"),
        Some(dir.join("attachments")),
    )
    .await
    .unwrap();
    let core = svc.core_mut();
    let signer = OcnSigner::new(&core.identity.device);
    let credential = OcnSigner::credential(&core.identity.root.user_id(), &core.identity.device);
    let route_ids =
        ocn_core::route::derive_route(&GROUP, &[3u8; 32], &core.identity.root.public_key());
    core.mls
        .create_group(&signer, &credential, GROUP, route_ids.route_id, [3u8; 32])
        .expect("create");
    let ticket = ticket_for(&core.identity.root, &core.identity, &route_ids);
    core.mls.set_route_ticket(GROUP, ticket).expect("own ticket");
    seed_row(core, GROUP, "dm", false, None);
    svc
}

/// A SQLite trigger that refuses every state write on one attachment
/// row, the way a failing disk would.
pub(super) fn refuse_writes_on(svc: &ChatService, local_seq: u64) {
    svc.core()
        .store()
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "CREATE TRIGGER refuse_the_write BEFORE UPDATE OF transfer_state ON chat_attachments WHEN NEW.local_seq = {local_seq} BEGIN SELECT RAISE(ABORT, 'injected failure'); END;"
            ))
            .map_err(Into::into)
        })
        .unwrap();
}

pub(super) fn drop_refusal(svc: &ChatService) {
    svc.core()
        .store()
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER refuse_the_write;").map_err(Into::into))
        .unwrap();
}

pub(super) fn attachment_state(svc: &ChatService, local_seq: u64) -> i32 {
    svc.core()
        .store()
        .chat_get_attachment(local_seq)
        .unwrap()
        .expect("the attachment row")
        .transfer_state
}
