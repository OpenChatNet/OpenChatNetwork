//! The LAN direct transfer's rules over the rows.
use libp2p::PeerId;

use super::support::*;
use super::support_media::*;
use super::*;
use crate::attachment::ATTACHMENT_MAX_PLAIN_BYTES;
use crate::attachment_direct::{
    direct_only, p2p_location, relay_fetchable, ATTACHMENT_DIRECT_MAX_PLAIN_BYTES, ATTACHMENT_FAIL_NOT_OFFERED,
    ATTACHMENT_FAIL_NO_SPACE, ATTACHMENT_WAIT_NOT_ON_LAN, ATTACHMENT_WAIT_SENDER,
};
use crate::chat::direct_rows::{
    device_key_of, device_peer, over_relay_limit, relay_verdict, DirectHead, RelayVerdict,
    DIRECT_RETRY_INTERVAL_MS,
};
use crate::direct::DirectStop;

/// A file message whose only address is `peer`'s direct one.
fn direct_meta(peer: &PeerId) -> AttachmentMeta {
    let mut meta = attachment_meta();
    meta.locations = vec![p2p_location(peer, &[0x11; 32])];
    meta
}

/// A file too big for the relays, with both kinds of address.
fn huge_meta(peer: &PeerId) -> AttachmentMeta {
    let mut meta = attachment_meta();
    meta.plain_size = 60 * 1024 * 1024;
    meta.cipher_size = attachment::cipher_size_of(meta.plain_size);
    meta.chunk_count = attachment::chunk_count_of(meta.plain_size);
    meta.locations.push(p2p_location(peer, &[0x11; 32]));
    meta
}

/// Land a file message from `a` on `core`; the row's `local_seq`.
fn land(a: &mut ChatCore, core: &mut ChatCore, meta: AttachmentMeta) -> u64 {
    let envelope = seal(a, &ChatPayload::attachment(meta));
    message_new(&core.receive_envelope(&envelope).unwrap()).expect("MessageNew")
}

/// The transport peer of the device `core` sends as.
fn peer_of(core: &ChatCore) -> PeerId {
    device_peer(&core.identity.device.public_key()).expect("Ed25519")
}

/// The stored attachment row.
fn row_of(core: &ChatCore, local_seq: u64) -> ChatAttachmentRow {
    core.store().chat_get_attachment(local_seq).unwrap().expect("the attachment row")
}

fn stored_meta(core: &ChatCore, local_seq: u64) -> AttachmentMeta {
    AttachmentMeta::decode(row_of(core, local_seq).meta.as_slice()).unwrap()
}

#[test]
fn a_location_that_names_another_peer_is_dropped() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let foreign = PeerId::random();
    let events = b.receive_envelope(&seal(&mut a, &ChatPayload::attachment(direct_meta(&foreign)))).unwrap();
    assert!(message_new(&events).is_none(), "a direct address that is not the sender's is nothing to fetch");
    let own = peer_of(&a);
    let events = b.receive_envelope(&seal(&mut a, &ChatPayload::attachment(direct_meta(&own)))).unwrap();
    assert!(message_new(&events).is_some(), "the sender's own address lands");
}

#[test]
fn a_member_of_another_conversation_only_is_not_offered_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, members, _ua, _ids, dms) = owner_with_contacts(&[21, 22]);
    a.set_attachment_dir(Some(dir.path().to_path_buf()));
    let file_id = "0b".repeat(32);
    std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
    let seq = a.stage_attachment(dms[0], attachment_meta(), file_id).unwrap();
    let now = a.now();
    a.store().chat_set_attachment_state(seq, ATTACHMENT_READY, 300_000, 0, now).unwrap();

    let b = peer_of(&members[0]);
    assert!(matches!(a.direct_head(&b, &[0x11; 32]).unwrap(), DirectHead::Offered { local_seq, .. } if local_seq == seq));
    let c = peer_of(&members[1]);
    assert!(a.direct_knows_device(&c), "a device of another conversation is known here");
    assert!(matches!(a.direct_head(&c, &[0x11; 32]).unwrap(), DirectHead::Missing), "but it is not offered this file");
    assert!(matches!(a.direct_head(&b, &[0x12; 32]).unwrap(), DirectHead::Missing), "nor is another file");
    assert!(!a.direct_knows_device(&PeerId::random()));
}

#[test]
fn a_huge_row_with_a_relay_location_never_enters_the_relay_download() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    let mut meta = huge_meta(&peer_of(&a));
    let seq = land(&mut a, &mut b, meta.clone());
    assert!(b.next_direct_download(b.now()).unwrap().is_none(), "the switch is off");

    assert_eq!(relay_verdict(Some(&meta), false), RelayVerdict::ParkNotOnLan);
    assert_eq!(relay_verdict(Some(&meta), true), RelayVerdict::Leave);
    meta.locations.remove(0);
    assert_eq!(relay_verdict(Some(&meta), false), RelayVerdict::ParkNotOnLan);
    assert_eq!(relay_verdict(None, true), RelayVerdict::Take);
    // Within what the relay download may fetch, but never uploaded there:
    // the relays hold no copy of a direct-only file, so it is not theirs.
    meta.plain_size = ATTACHMENT_MAX_PLAIN_BYTES + 1;
    assert!(direct_only(&meta) && relay_fetchable(&meta));
    assert_eq!(relay_verdict(Some(&meta), false), RelayVerdict::ParkNotOnLan);

    assert!(b.next_attachment_download().unwrap().0.is_none());
    let row = row_of(&b, seq);
    assert_eq!((row.transfer_state, row.fail_code), (ATTACHMENT_REMOTE, ATTACHMENT_WAIT_NOT_ON_LAN));

    b.set_lan_direct(true);
    assert!(b.next_attachment_download().unwrap().0.is_none(), "on, it is the pull's row alone");
    assert_eq!(b.next_direct_download(b.now()).unwrap().map(|target| target.local_seq), Some(seq));
}

#[test]
fn a_waiting_row_is_not_tried_again_for_a_minute() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    b.set_lan_direct(true);
    let sender = peer_of(&a);
    let seq = land(&mut a, &mut b, direct_meta(&sender));
    let now = b.now();
    assert_eq!(b.next_direct_download(now).unwrap().map(|target| target.local_seq), Some(seq));

    assert!(b.direct_wait(seq, ATTACHMENT_WAIT_SENDER, now).unwrap().is_some());
    assert!(b.next_direct_download(now + DIRECT_RETRY_INTERVAL_MS - 1).unwrap().is_none());
    assert_eq!(b.next_direct_download(now + DIRECT_RETRY_INTERVAL_MS).unwrap().map(|target| target.local_seq), Some(seq));
}

#[test]
fn a_finished_pull_on_a_deleted_row_leaves_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = row_of(&b, seq).file_id;
    std::fs::write(dir.path().join(format!("{file_id}.part")), b"whole file").unwrap();
    std::fs::write(dir.path().join(format!("{file_id}.bitmap")), b"OCNPBM01").unwrap();
    let event = b.direct_pulled(seq, &file_id, b.now()).unwrap();
    assert!(matches!(event, Some(ChatEvent::AttachmentState { state: ATTACHMENT_READY, transferred_bytes: 300_000, fail_code: 0, .. })));
    assert!(dir.path().join(&file_id).is_file());
    assert!(!dir.path().join(format!("{file_id}.part")).exists());
    assert!(!dir.path().join(format!("{file_id}.bitmap")).exists());

    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = row_of(&b, seq).file_id;
    std::fs::write(dir.path().join(format!("{file_id}.part")), b"half").unwrap();
    std::fs::write(dir.path().join(format!("{file_id}.bitmap")), b"OCNPBM01").unwrap();
    // The row is cleared while the last chunks land: the pull is a poll behind.
    b.clear_history(&[GROUP]).unwrap();
    assert!(b.direct_pulled(seq, &file_id, b.now()).unwrap().is_none());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0, "nothing of the file stays");
}

#[test]
fn a_restart_keeps_the_half_file_of_a_row_that_still_waits() {
    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = row_of(&b, seq).file_id;
    let mut meta = attachment_meta();
    meta.locations = vec![p2p_location(&PeerId::random(), &[0x11; 32])];
    b.store().chat_set_attachment_meta(seq, &meta.encode_to_vec(), b.now()).unwrap();
    for (name, body) in [
        (format!("{file_id}.part"), &b"half"[..]),
        (format!("{file_id}.bitmap"), &b"OCNPBM01"[..]),
        (format!("{file_id}.bitmap.tmp"), &b"x"[..]),
        (format!("{}.part", "ab".repeat(32)), &b"dead"[..]),
        (format!("{}.bitmap", "cd".repeat(32)), &b"dead"[..]),
        ("ab".repeat(32), &b"unkept"[..]),
    ] {
        std::fs::write(dir.path().join(name), body).unwrap();
    }
    b.recover_attachments().unwrap();
    assert!(dir.path().join(format!("{file_id}.part")).is_file(), "the pull resumes from it");
    assert!(dir.path().join(format!("{file_id}.bitmap")).is_file(), "and remembers what landed");
    for gone in [format!("{file_id}.bitmap.tmp"), format!("{}.part", "ab".repeat(32)), format!("{}.bitmap", "cd".repeat(32)), "ab".repeat(32)] {
        assert!(!dir.path().join(gone).exists());
    }
}

#[test]
fn a_row_that_failed_for_want_of_room_keeps_its_half_file() {
    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = row_of(&b, seq).file_id;
    let mut meta = attachment_meta();
    meta.locations = vec![p2p_location(&PeerId::random(), &[0x11; 32])];
    b.store().chat_set_attachment_meta(seq, &meta.encode_to_vec(), b.now()).unwrap();
    for (name, body) in [(format!("{file_id}.part"), &b"half"[..]), (format!("{file_id}.bitmap"), &b"OCNPBM01"[..])] {
        std::fs::write(dir.path().join(name), body).unwrap();
    }
    b.attachment_download_failed(seq, &file_id, ATTACHMENT_FAIL_NO_SPACE).unwrap();
    assert_eq!(row_of(&b, seq).transfer_state, ATTACHMENT_FAILED);
    b.recover_attachments().unwrap();
    assert!(dir.path().join(format!("{file_id}.part")).is_file(), "what landed stays for a retry once room was made");
    assert!(dir.path().join(format!("{file_id}.bitmap")).is_file());

    // Failed for any other reason: nothing of the half file is worth keeping.
    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = row_of(&b, seq).file_id;
    std::fs::write(dir.path().join(format!("{file_id}.part")), b"half").unwrap();
    b.attachment_download_failed(seq, &file_id, ATTACHMENT_FAIL_NOT_OFFERED).unwrap();
    b.recover_attachments().unwrap();
    assert!(!dir.path().join(format!("{file_id}.part")).exists());
}
#[test]
fn the_group_counts_who_received_out_of_who_is_there() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, members, group, _ua, _ids, _dms) = trio();
    a.set_attachment_dir(Some(dir.path().to_path_buf()));
    let file_id = "0c".repeat(32);
    std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
    let mut meta = attachment_meta();
    meta.locations = vec![p2p_location(&peer_of(&a), &[0x11; 32])];
    let seq = a.stage_attachment(group, meta.clone(), file_id).unwrap();
    let card = |a: &ChatCore| {
        a.timeline(group).unwrap().into_iter().find(|item| item.local_seq == seq).unwrap().attachment.unwrap()
    };

    let view = card(&a);
    assert_eq!((view.state, view.fail_code, view.direct_only, view.received_by, view.member_count), (ATTACHMENT_UPLOADING, 0, true, 0, 2));
    a.finish_attachment(seq, meta.locations, 0).unwrap().expect("the message is sealed");
    assert!(a.direct_offered(seq, false, a.now()).unwrap().is_none(), "nothing to change");
    a.direct_offered(seq, true, a.now()).unwrap();
    let view = card(&a);
    assert_eq!((view.state, view.fail_code, view.direct_only, view.received_by, view.member_count), (ATTACHMENT_READY, ATTACHMENT_WAIT_SENDER, true, 0, 2));

    let now = a.now();
    let first = members[0].identity.device.public_key();
    assert!(a.direct_note_received(seq, &first, now).unwrap().is_some());
    assert!(a.direct_note_received(seq, &first, now).unwrap().is_none(), "a device is counted once");
    assert!(a.direct_note_received(seq, &members[1].identity.device.public_key(), now).unwrap().is_some());
    let view = card(&a);
    assert_eq!((view.fail_code, view.received_by, view.member_count), (0, 2, 2));
}

#[test]
fn a_sent_file_counts_what_was_pulled_from_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, _members, group, _ua, _ids, _dms) = trio();
    a.set_attachment_dir(Some(dir.path().to_path_buf()));
    let file_id = "0d".repeat(32);
    std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
    let mut meta = attachment_meta();
    meta.plain_size = ATTACHMENT_MAX_PLAIN_BYTES + 1;
    meta.cipher_size = attachment::cipher_size_of(meta.plain_size);
    meta.chunk_count = attachment::chunk_count_of(meta.plain_size);
    meta.locations = vec![p2p_location(&peer_of(&a), &[0x11; 32])];
    let seq = a.stage_attachment(group, meta.clone(), file_id).unwrap();
    let card = |a: &ChatCore| {
        a.timeline(group).unwrap().into_iter().find(|item| item.local_seq == seq).unwrap().attachment.unwrap()
    };

    a.finish_attachment(seq, meta.locations, 0).unwrap().expect("the message is sealed");
    assert_eq!((card(&a).state, card(&a).transferred_bytes), (ATTACHMENT_READY, 0), "nobody pulled anything yet");

    // What peers pull adds up, and the offer's wait code leaves the count alone.
    let events = a.direct_served(seq, 5_000_000, a.now()).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::DirectState { transferred_bytes: 5_000_000, .. }]));
    a.direct_offered(seq, true, a.now()).unwrap();
    assert_eq!((card(&a).fail_code, card(&a).transferred_bytes), (ATTACHMENT_WAIT_SENDER, 5_000_000));
    a.direct_served(seq, 5_000_000, a.now()).unwrap();
    assert_eq!(card(&a).transferred_bytes, 10_000_000);
}

#[test]
fn a_stopped_pull_hands_a_small_file_to_the_relays() {
    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = row_of(&b, seq).file_id;
    let mut meta = attachment_meta();
    meta.locations.push(p2p_location(&PeerId::random(), &[0x11; 32]));
    b.store().chat_set_attachment_meta(seq, &meta.encode_to_vec(), b.now()).unwrap();

    let (relay, events) = b.direct_stopped(seq, &file_id, DirectStop::NotOnLan, b.now()).unwrap();
    assert!(relay, "the relays still hold a copy");
    assert_eq!(events.len(), 1);
    assert_eq!((row_of(&b, seq).transfer_state, row_of(&b, seq).fail_code), (ATTACHMENT_REMOTE, 0));
    assert_eq!(relay_verdict(Some(&stored_meta(&b, seq)), false), RelayVerdict::Take);

    // Too big for the relays: the row waits for its sender instead.
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    let mut meta = huge_meta(&peer_of(&a));
    meta.locations.remove(0);
    let seq = land(&mut a, &mut b, meta);
    let file_id = row_of(&b, seq).file_id;
    let (relay, events) = b.direct_stopped(seq, &file_id, DirectStop::NotOnLan, b.now()).unwrap();
    assert!(!relay);
    assert_eq!((row_of(&b, seq).transfer_state, row_of(&b, seq).fail_code), (ATTACHMENT_REMOTE, ATTACHMENT_WAIT_SENDER));
    assert!(matches!(events.as_slice(), [ChatEvent::AttachmentState { state: ATTACHMENT_REMOTE, fail_code: ATTACHMENT_WAIT_SENDER, .. }]));

    // "Not offered" is the sender's answer to keep: nothing is rewritten.
    let (relay, events) = b.direct_stopped(seq, &file_id, DirectStop::NotOffered, b.now()).unwrap();
    assert!((!relay && events.len() == 1));
    assert_eq!((row_of(&b, seq).transfer_state, row_of(&b, seq).fail_code), (ATTACHMENT_FAILED, ATTACHMENT_FAIL_NOT_OFFERED));
    assert_eq!(stored_meta(&b, seq).locations.len(), 1);

    // Small enough for the relay download, but never uploaded: the row
    // waits all the same, and its direct address stays.
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    let mut meta = huge_meta(&peer_of(&a));
    meta.locations.remove(0);
    meta.plain_size = ATTACHMENT_MAX_PLAIN_BYTES + 1;
    meta.cipher_size = attachment::cipher_size_of(meta.plain_size);
    meta.chunk_count = attachment::chunk_count_of(meta.plain_size);
    let seq = land(&mut a, &mut b, meta);
    let file_id = row_of(&b, seq).file_id;
    let (relay, events) = b.direct_stopped(seq, &file_id, DirectStop::NotOnLan, b.now()).unwrap();
    assert!(!relay);
    assert_eq!(events.len(), 1);
    assert_eq!((row_of(&b, seq).transfer_state, row_of(&b, seq).fail_code), (ATTACHMENT_REMOTE, ATTACHMENT_WAIT_SENDER));
    assert_eq!(stored_meta(&b, seq).locations.len(), 1, "the direct address is kept");
}

#[test]
fn a_big_staged_row_is_never_uploaded_to_the_relays() {
    assert!(over_relay_limit(&huge_meta(&PeerId::random()).encode_to_vec()));
    assert!(!over_relay_limit(&attachment_meta().encode_to_vec()));
    let dir = tempfile::tempdir().unwrap();
    let (mut a, seq) = staged(dir.path());
    assert!(a.next_attachment_upload().unwrap().0.is_some(), "a small file goes to the relays");
    let mut meta = staged_meta();
    meta.plain_size = ATTACHMENT_DIRECT_MAX_PLAIN_BYTES;
    meta.cipher_size = attachment::cipher_size_of(meta.plain_size);
    meta.chunk_count = attachment::chunk_count_of(meta.plain_size);
    a.store().chat_set_attachment_meta(seq, &meta.encode_to_vec(), a.now()).unwrap();
    assert!(a.next_attachment_upload().unwrap().0.is_none(), "the biggest file only goes direct");
    assert_eq!(a.direct_offers_pending().unwrap(), vec![seq]);
}

#[tokio::test]
async fn a_small_file_gets_the_direct_address_after_the_relay_ones_only_while_direct_is_on() {
    let dir = tempfile::tempdir().unwrap();
    let mut svc = group_service(dir.path()).await;
    let meta = AttachmentMeta { cipher_hash: vec![0x11; 32], ..Default::default() };
    let seq = svc.core_mut().stage_attachment(GROUP, meta, "0d".repeat(32)).unwrap();
    let relay = "ocn-blob://relay/file".to_string();
    assert_eq!(
        svc.with_direct_locations(seq, vec![relay.clone()]).len(),
        1,
        "off: the relays' address alone"
    );
    svc.core_mut().set_lan_direct(true);
    let locations = svc.with_direct_locations(seq, vec![relay.clone()]);
    assert_eq!(locations.len(), 2);
    assert_eq!(locations[0], relay, "the relays' address stays first");
    assert!(
        locations[1].starts_with(crate::attachment_direct::P2P_LOCATION_SCHEME),
        "the direct one comes after the relays'"
    );
    assert!(svc.lan_direct_on());
    let events = svc.set_lan_direct(false).await.unwrap();
    assert!(events.is_empty(), "nothing was running, so nothing was stopped");
    assert!(!svc.lan_direct_on());
}

#[test]
fn a_device_key_round_trips_through_its_peer_id() {
    // A key on the Ed25519 curve: an arbitrary 32 bytes is refused.
    let key = crate::identity::identity_from_secret([7u8; 32]).device.public_key();
    let peer = device_peer(&key).unwrap();
    assert_eq!(device_key_of(&peer), Some(key));
    assert_ne!(peer, device_peer(&crate::identity::identity_from_secret([8u8; 32]).device.public_key()).unwrap());
}
