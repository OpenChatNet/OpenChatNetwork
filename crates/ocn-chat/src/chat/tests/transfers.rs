//! Attachments that are not retried, upload and download recovery, and the media library reads.
use super::support::*;
use super::support_media::*;
use super::*;

#[test]
fn an_expired_attachment_is_not_retried() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    let mut meta = attachment_meta();
    meta.expires_at_ms = 1;
    let envelope = seal(&mut a, &ChatPayload::attachment(meta));
    let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    b.store()
        .chat_set_attachment_state(seq, ATTACHMENT_FAILED, 0, ATTACHMENT_FAIL_ALL_RELAYS, NOW)
        .unwrap();
    assert_eq!(b.plan_retry(seq).unwrap(), None, "the relays are done with it");

    let mut live = attachment_meta();
    live.expires_at_ms = NOW + 3_600_000;
    let envelope = seal(&mut a, &ChatPayload::attachment(live));
    let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    b.store()
        .chat_set_attachment_state(seq, ATTACHMENT_FAILED, 0, ATTACHMENT_FAIL_ALL_RELAYS, NOW)
        .unwrap();
    assert_eq!(b.plan_retry(seq).unwrap(), Some(RetryPlan::Download), "a failed download goes again while it is out there");
}

#[test]
fn a_resent_attachment_row_carries_its_meta() {
    // A fresh seal of a file row must not go out as empty text.
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    a.set_attachment_dir(Some(dir.path().to_path_buf()));
    let file_id = "0a".repeat(32);
    std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
    let seq = a.stage_attachment(GROUP, staged_meta(), file_id).unwrap();
    let location = attachment::blob_location(&libp2p::PeerId::random(), &[0x11; 32]);
    a.finish_attachment(seq, vec![location.clone()], NOW + 86_400_000).unwrap().expect("sent");
    let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
    let resent = a.resend_envelope(&row, NOW + ENVELOPE_FRESH_MS + 1).expect("sealed afresh once stale");
    let events = b.receive_envelope(&resent).expect("receive");
    let inbound = message_new(&events).expect("MessageNew");
    let att = b.store().chat_get_attachment(inbound).unwrap().expect("still an attachment");
    let meta = AttachmentMeta::decode(att.meta.as_slice()).unwrap();
    assert_eq!(meta.locations, vec![location]);
}

#[test]
fn clearing_history_removes_the_attachment_files() {
    let dir = tempfile::tempdir().unwrap();
    let (a, seq) = staged(dir.path());
    let file_id = a.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
    std::fs::write(dir.path().join(format!("{file_id}.part")), b"half").unwrap();

    a.clear_history(&[GROUP]).unwrap();
    assert!(!dir.path().join(&file_id).exists(), "the file went with its row");
    assert!(!dir.path().join(format!("{file_id}.part")).exists(), "and a half download with it");
    assert_eq!(a.store().chat_get_attachment(seq).unwrap(), None);
}

#[test]
fn a_downloaded_file_becomes_ready_and_its_half_file_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;

    let (target, events) = b.next_attachment_download().unwrap();
    let target = target.expect("queued at once");
    assert_eq!((target.local_seq, target.file_id.as_str()), (seq, file_id.as_str()));
    assert_eq!(target.part_path, dir.path().join(format!("{file_id}.part")));
    assert_eq!(target.meta.locations.len(), 1);
    let claims = GroupAdmissionTicketClaims::decode(target.ticket.claims_bytes.as_slice()).unwrap();
    assert_eq!(claims.route_id, target.route_id.to_vec(), "the route the ticket is for");
    assert!(matches!(
        &events[..],
        [ChatEvent::AttachmentState { local_seq, state, transferred_bytes: 0, fail_code: 0, .. }]
            if *local_seq == seq && *state == ATTACHMENT_DOWNLOADING
    ), "{events:?}");
    let att = b.store().chat_get_attachment(seq).unwrap().unwrap();
    assert_eq!((att.transfer_state, att.transferred_bytes), (ATTACHMENT_DOWNLOADING, 0));
    // The core no longer serializes downloads on its own: the service
    // asks for the next one only while none runs, so the row this
    // "job" holds reads as fetchable again, from zero.
    let (again, _events) = b.next_attachment_download().unwrap();
    assert_eq!(again.expect("re-offered behind the same gates").local_seq, seq);
    assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transferred_bytes, 0);

    // The job's byte count lands on the row while it goes.
    assert!(matches!(
        b.set_attachment_progress(seq, 262_144).unwrap(),
        Some(ChatEvent::AttachmentState { transferred_bytes: 262_144, .. })
    ));
    assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transferred_bytes, 262_144);

    // The job wrote the whole file into the half file: the core moves
    // it into place.
    std::fs::write(&target.part_path, vec![7u8; 300_000]).unwrap();
    let event = b.attachment_downloaded(seq, &file_id).unwrap().expect("READY");
    assert!(matches!(
        event,
        ChatEvent::AttachmentState { local_seq, state, transferred_bytes, fail_code: 0, .. }
            if local_seq == seq && state == ATTACHMENT_READY && transferred_bytes == 300_000
    ));
    let att = b.store().chat_get_attachment(seq).unwrap().unwrap();
    assert_eq!((att.transfer_state, att.transferred_bytes), (ATTACHMENT_READY, 300_000));
    assert_eq!(std::fs::read(dir.path().join(&file_id)).unwrap().len(), 300_000);
    assert!(!target.part_path.exists());
    // A count that comes after the state changed is nobody's.
    assert!(b.set_attachment_progress(seq, 1).unwrap().is_none());
}

#[test]
fn a_download_finishing_after_its_rows_were_cleared_removes_the_file() {
    // Review Focus 4: the job's last report lands after the user
    // cleared the chat. No row is left to own the file, so nothing of
    // it stays.
    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
    let (target, _events) = b.next_attachment_download().unwrap();
    let target = target.expect("queued");

    b.clear_history(&[GROUP]).unwrap();
    assert!(!dir.path().join(&file_id).exists() && !target.part_path.exists());

    std::fs::write(&target.part_path, b"late").unwrap();
    assert!(b.attachment_downloaded(seq, &file_id).unwrap().is_none(), "no row, no event");
    assert!(!dir.path().join(&file_id).exists() && !target.part_path.exists(), "what the job left goes with the row");

    std::fs::write(&target.part_path, b"late").unwrap();
    assert!(b.attachment_download_failed(seq, &file_id, ATTACHMENT_FAIL_ALL_RELAYS).unwrap().is_empty());
    assert!(!target.part_path.exists());
}

#[test]
fn the_next_download_skips_what_cannot_be_fetched_and_fails_it_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    let mut foreign = attachment_meta();
    foreign.locations = vec!["https://example.com/f".to_string()];
    let envelope = seal(&mut a, &ChatPayload::attachment(foreign));
    let foreign = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    let mut expired = attachment_meta();
    expired.expires_at_ms = 1;
    let envelope = seal(&mut a, &ChatPayload::attachment(expired));
    let expired = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
    let plain = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");

    let (target, events) = b.next_attachment_download().unwrap();
    assert_eq!(target.expect("the one with an address").local_seq, plain);
    assert_eq!(events.len(), 2, "the addressless one failed on the way: {events:?}");
    assert!(matches!(
        &events[0],
        ChatEvent::AttachmentState { local_seq, state, fail_code, .. }
            if *local_seq == foreign && *state == ATTACHMENT_FAILED && *fail_code == ATTACHMENT_FAIL_NO_LOCATION
    ));
    assert!(!b.retryable(foreign).unwrap(), "no address, nothing to retry");
    assert_eq!(
        b.store().chat_get_attachment(expired).unwrap().unwrap().transfer_state,
        ATTACHMENT_REMOTE,
        "past its expiry: left alone, not queued and not failed"
    );
    let (again, _events) = b.next_attachment_download().unwrap();
    assert_eq!(
        again.expect("a DOWNLOADING row goes again").local_seq,
        plain,
        "the expired one is still left alone; only the live row comes back"
    );
}

#[test]
fn a_download_whose_job_died_is_taken_again_behind_the_same_gates() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    let mut undated = attachment_meta();
    undated.expires_at_ms = 0;
    let envelope = seal(&mut a, &ChatPayload::attachment(undated));
    let undated = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    let mut expired = attachment_meta();
    expired.expires_at_ms = 1;
    let envelope = seal(&mut a, &ChatPayload::attachment(expired));
    let expired = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
    let live = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    // Three rows a dead job could have been holding.
    for seq in [undated, expired, live] {
        b.store()
            .chat_set_attachment_state(seq, ATTACHMENT_DOWNLOADING, 262_144, 0, NOW)
            .unwrap();
    }

    let (target, events) = b.next_attachment_download().unwrap();
    let target = target.expect("the live row is taken again");
    assert_eq!(target.local_seq, live, "the oldest fetchable one");
    assert_eq!(target.part_path, dir.path().join(format!("{}.part", target.file_id)));
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(matches!(
        &events[0],
        ChatEvent::AttachmentState { local_seq, state, fail_code, .. }
            if *local_seq == undated && *state == ATTACHMENT_FAILED
                && *fail_code == ATTACHMENT_FAIL_NO_LOCATION
    ), "{events:?}");
    assert!(matches!(
        &events[1],
        ChatEvent::AttachmentState { local_seq, state, transferred_bytes: 0, fail_code: 0, .. }
            if *local_seq == live && *state == ATTACHMENT_DOWNLOADING
    ), "{events:?}");
    let row = b.store().chat_get_attachment(live).unwrap().unwrap();
    assert_eq!(
        (row.transfer_state, row.transferred_bytes),
        (ATTACHMENT_DOWNLOADING, 0),
        "from zero: the old count is nobody's"
    );
    assert_eq!(
        b.store().chat_get_attachment(expired).unwrap().unwrap().transfer_state,
        ATTACHMENT_DOWNLOADING,
        "past its expiry: left alone, not queued again and not failed (the card reads it as expired)"
    );
}

#[test]
fn startup_recovery_fails_cut_off_uploads_and_queues_what_waited() {
    // Docs/15 §6.6: no job survived the last run.
    let dir = tempfile::tempdir().unwrap();
    let (mut a, mut b, _ua, _ub) = dm_pair();
    a.set_attachment_dir(Some(dir.path().to_path_buf()));
    b.set_attachment_dir(Some(dir.path().to_path_buf()));
    let seq = a.stage_attachment(GROUP, staged_meta(), "0a".repeat(32)).expect("stage");
    let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
    let inbound = message_new(&b.receive_envelope(&envelope).expect("receive")).expect("MessageNew");
    let inbound_file = b.store().chat_get_attachment(inbound).unwrap().unwrap().file_id;
    b.store()
        .chat_set_attachment_state(inbound, ATTACHMENT_DOWNLOADING, 100_000, 0, NOW)
        .unwrap();
    std::fs::write(dir.path().join(format!("{inbound_file}.part")), b"half").unwrap();
    std::fs::write(dir.path().join("be".repeat(32)), b"orphan").unwrap();
    std::fs::write(dir.path().join("cafe".repeat(16)), b"stray").unwrap();
    std::fs::write(dir.path().join("notes.txt"), b"not ours").unwrap();

    let events = b.recover_attachments().unwrap();
    assert!(matches!(
        &events[..],
        [ChatEvent::AttachmentState { local_seq, state, transferred_bytes: 0, fail_code: 0, .. }]
            if *local_seq == inbound && *state == ATTACHMENT_REMOTE
    ), "{events:?}");
    assert_eq!(b.store().chat_get_attachment(inbound).unwrap().unwrap().transfer_state, ATTACHMENT_REMOTE);
    assert!(!dir.path().join(format!("{inbound_file}.part")).exists(), "the half file went with the job");
    assert!(!dir.path().join("be".repeat(32)).exists(), "no row names it");
    assert!(!dir.path().join("cafe".repeat(16)).exists(), "no job is running: every half file is dead");
    assert!(dir.path().join("notes.txt").exists(), "a name that is not a file id is not ours to delete");
    assert_eq!(b.next_attachment_download().unwrap().0.expect("queued again").local_seq, inbound);

    let events = a.recover_attachments().unwrap();
    assert_eq!(events.len(), 2, "the row and its attachment report: {events:?}");
    let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!(row.state, crate::state::STATE_R3, "a send nobody finished reads as failed");
    let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
    assert_eq!((att.transfer_state, att.fail_code), (ATTACHMENT_FAILED, ATTACHMENT_FAIL_ALL_RELAYS));
    assert_eq!(a.plan_retry(seq).unwrap(), Some(RetryPlan::FileGone), "nothing was uploaded and the kept file is gone");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1, "only notes.txt is left");
}

#[test]
fn a_finished_file_that_is_gone_is_fetched_again() {
    // Docs/15 §6.6: a READY row whose file is not on disk — a backup
    // restored without its files — goes back to the relays for it.
    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
    std::fs::write(dir.path().join(&file_id), b"finished").unwrap();
    b.store().chat_set_attachment_state(seq, ATTACHMENT_READY, 300_000, 0, NOW).unwrap();
    assert!(b.recover_attachments().unwrap().is_empty(), "the file is there: nothing to do");
    assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state, ATTACHMENT_READY);

    std::fs::remove_file(dir.path().join(&file_id)).unwrap();
    let events = b.recover_attachments().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state, ATTACHMENT_REMOTE);
    assert_eq!(b.next_attachment_download().unwrap().0.expect("queued").file_id, file_id);

    // An own row whose kept copy is lost goes back for it too (docs/15 §6.4).
    let kept = "0b".repeat(32);
    let (mut a, _b, _ua, _ub) = dm_pair();
    a.set_attachment_dir(Some(dir.path().to_path_buf()));
    let own = a.stage_attachment(GROUP, staged_meta(), kept.clone()).unwrap();
    std::fs::write(dir.path().join(&kept), b"kept").unwrap();
    a.finish_attachment(own, attachment_meta().locations, NOW + 86_400_000).unwrap().expect("sent");
    assert!(a.recover_attachments().unwrap().is_empty(), "the kept file is there");
    std::fs::remove_file(dir.path().join(&kept)).unwrap();
    assert_eq!(a.recover_attachments().unwrap().len(), 1);
    assert_eq!(a.plan_retry(own).unwrap(), Some(RetryPlan::Download));
}

#[test]
fn retrying_a_failed_download_queues_it_again() {
    let dir = tempfile::tempdir().unwrap();
    let (mut b, seq) = received(dir.path());
    let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
    let (target, _events) = b.next_attachment_download().unwrap();
    let target = target.expect("queued");
    std::fs::write(&target.part_path, b"half").unwrap();

    let events = b.attachment_download_failed(seq, &file_id, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
    assert!(matches!(
        &events[..],
        [ChatEvent::AttachmentState { state, fail_code, .. }]
            if *state == ATTACHMENT_FAILED && *fail_code == ATTACHMENT_FAIL_ALL_RELAYS
    ));
    assert!(!target.part_path.exists(), "no half file stays behind a failed attempt");
    assert!(b.next_attachment_download().unwrap().0.is_none(), "not again by itself");
    assert_eq!(b.plan_retry(seq).unwrap(), Some(RetryPlan::Download));

    let target = b.retry_attachment_download(seq).unwrap().expect("queued again");
    assert_eq!((target.local_seq, target.file_id.as_str()), (seq, file_id.as_str()));
    let att = b.store().chat_get_attachment(seq).unwrap().unwrap();
    assert_eq!((att.transfer_state, att.transferred_bytes, att.fail_code), (ATTACHMENT_DOWNLOADING, 0, 0));
    assert!(matches!(b.retry_attachment_download(seq), Err(ChatError::Malformed)), "not while it downloads");

    // Past its expiry the relays are done with it.
    let events = b.attachment_download_failed(seq, &file_id, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
    assert_eq!(events.len(), 1);
    let mut meta = attachment_meta();
    meta.expires_at_ms = 1;
    b.store().chat_set_attachment_meta(seq, &meta.encode_to_vec(), NOW).unwrap();
    assert!(matches!(b.retry_attachment_download(seq), Err(ChatError::Malformed)));
    assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state, ATTACHMENT_FAILED);
}

#[test]
fn the_next_upload_fails_one_whose_file_is_gone_and_takes_the_one_after() {
    let dir = tempfile::tempdir().unwrap();
    let (mut a, seq) = staged(dir.path());
    let gone = a.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
    let kept = "0b".repeat(32);
    std::fs::write(dir.path().join(&kept), b"kept").unwrap();
    let after = a.stage_attachment(GROUP, staged_meta(), kept).unwrap();
    std::fs::remove_file(dir.path().join(&gone)).unwrap();

    let (target, events) = a.next_attachment_upload().unwrap();
    assert_eq!(
        events.len(),
        3,
        "two events for the failed row plus one for the row taken: {events:?}"
    );
    assert_eq!(target.expect("the next one").local_seq, after);
    let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
    assert_eq!((att.transfer_state, att.fail_code), (ATTACHMENT_FAILED, ATTACHMENT_FAIL_ALL_RELAYS));
    assert_eq!(
        a.plan_retry(seq).unwrap(),
        Some(RetryPlan::FileGone),
        "nothing left to upload it from"
    );
    assert_eq!(
        a.next_attachment_upload().unwrap().0.map(|t| t.local_seq),
        Some(after),
        "the taken row stays UPLOADING: one job at a time is the caller's business"
    );
}

#[test]
fn a_core_without_an_attachments_directory_downloads_nothing() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
    let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
    assert!(b.next_attachment_download().unwrap().0.is_none());
    assert!(b.recover_attachments().unwrap().is_empty());
    assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state, ATTACHMENT_REMOTE);
}

#[test]
fn an_upload_that_cannot_be_sealed_leaves_a_failed_send_whose_file_is_out_there() {
    let dir = tempfile::tempdir().unwrap();
    // The conversation row is seeded (`dm_pair` alone writes none), so
    // the history-clearing call finds the group.
    let (mut a, _b, _ua, ub) = dm_pair();
    seed_row(&a, GROUP, "dm", false, Some(ub));
    a.set_attachment_dir(Some(dir.path().to_path_buf()));
    let file_id = attachment::hex_lower(&[9u8; 32]);
    std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
    let seq = a.stage_attachment(GROUP, attachment_meta(), file_id.clone()).unwrap();
    let now = a.now();
    a.store().chat_set_attachment_state(seq, ATTACHMENT_READY, 300_000, 0, now).unwrap();

    let event = a.attachment_send_failed(seq).unwrap().expect("the row is there");
    assert!(
        matches!(event, ChatEvent::MessageStateChanged { local_seq, state, .. } if local_seq == seq && state == crate::state::STATE_R3),
        "{event:?}"
    );
    assert_eq!(
        a.plan_retry(seq).unwrap(),
        Some(RetryPlan::Send),
        "the file is on the relays: only the message goes again"
    );
    assert!(a.next_attachment_upload().unwrap().0.is_none(), "nothing is uploaded twice");

    a.clear_history(&[GROUP]).unwrap();
    assert!(a.attachment_send_failed(seq).unwrap().is_none(), "no row, no event");
}

#[tokio::test]
async fn a_retry_while_an_upload_holds_the_slot_waits_for_the_next_poll() {
    // Review I1: `start_upload` must not take a slot a transfer still
    // holds — two jobs on one row would deliver it twice. The refused
    // retry keeps the dirty mark, so the next poll offers the row.
    let dir = tempfile::tempdir().unwrap();
    let att = dir.path().join("att");
    let (mut svc, _mnemonic) = ChatService::open_with_attachments(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
        &dir.path().join("a.db"),
        Some(att.clone()),
    )
    .await
    .unwrap();
    // A group with a route ticket, the way `dm_pair` builds one.
    let core = svc.core_mut();
    let signer = OcnSigner::new(&core.identity.device);
    let credential =
        OcnSigner::credential(&core.identity.root.user_id(), &core.identity.device);
    let route_ids =
        ocn_core::route::derive_route(&GROUP, &[3u8; 32], &core.identity.root.public_key());
    core.mls
        .create_group(&signer, &credential, GROUP, route_ids.route_id, [3u8; 32])
        .expect("create");
    let ticket = ticket_for(&core.identity.root, &core.identity, &route_ids);
    core.mls.set_route_ticket(GROUP, ticket).expect("own ticket");
    seed_row(core, GROUP, "dm", false, None);

    // Row A's upload starts and ends at once (no relays to hand it
    // to), but its slot stays taken until the reports are polled:
    // `upload_running` is what a retry must respect.
    std::fs::write(att.join("0a".repeat(32)), b"kept").unwrap();
    let a_seq = svc
        .core_mut()
        .stage_attachment(GROUP, staged_meta(), "0a".repeat(32))
        .unwrap();
    let (target, _found) = svc.core_mut().next_attachment_upload().unwrap();
    let target = target.expect("the only upload so far");
    svc.transfers.start_upload(svc.handle().sender(), target, vec![]);
    assert!(svc.transfers.upload_running(), "A takes the slot");

    // Row B failed earlier; its retry goes while A holds the slot.
    std::fs::write(att.join("0b".repeat(32)), b"kept b").unwrap();
    let b_seq = svc
        .core_mut()
        .stage_attachment(GROUP, staged_meta(), "0b".repeat(32))
        .unwrap();
    let now = svc.core().now();
    svc.core_mut()
        .store()
        .chat_set_attachment_state(b_seq, ATTACHMENT_FAILED, 0, ATTACHMENT_FAIL_ALL_RELAYS, now)
        .unwrap();
    let relays = vec![RelayInfo {
        peer_id: libp2p::PeerId::random(),
        public_key: [9u8; 32],
        lan: false,
    }];
    let events = svc.retry_message(b_seq, &relays, now).await.expect("retry");
    assert!(
        matches!(
            &events[..],
            [ChatEvent::AttachmentState {
                local_seq, state, transferred_bytes: 0, fail_code: 0, ..
            }] if *local_seq == b_seq && *state == ATTACHMENT_UPLOADING
        ),
        "{events:?}"
    );
    assert!(svc.transfers.take_dirty(), "the refused row waits for the next poll");
    assert!(svc.transfers.upload_running(), "A keeps the slot");

    // No second job: the only report is A's own failure.
    let mut a_report = None;
    for _ in 0..50 {
        if let Some(report) = svc.transfers.take_report() {
            a_report = Some(report);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        matches!(
            a_report,
            Some(TransferReport::UploadFailed { local_seq, .. }) if local_seq == a_seq
        ),
        "{a_report:?}"
    );
    for _ in 0..10 {
        assert!(
            svc.transfers.take_report().is_none(),
            "B must not run while A holds the slot"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    // The slot lets go, and the failed row is queued for a later poll.
    for _ in 0..20 {
        svc.transfers.settle();
        if !svc.transfers.upload_running() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(!svc.transfers.upload_running());
    assert!(
        svc.core_mut()
            .attachment_upload_target(b_seq)
            .unwrap()
            .is_some(),
        "the row goes again on the next poll"
    );
}

#[tokio::test]
async fn a_progress_report_the_store_refuses_does_not_hide_the_other_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut svc = group_service(dir.path()).await;
    let att = dir.path().join("attachments");
    std::fs::write(att.join("0a".repeat(32)), b"kept a").unwrap();
    std::fs::write(att.join("0b".repeat(32)), b"kept b").unwrap();
    let first = svc
        .core_mut()
        .stage_attachment(GROUP, staged_meta(), "0a".repeat(32))
        .unwrap();
    let second = svc
        .core_mut()
        .stage_attachment(GROUP, staged_meta(), "0b".repeat(32))
        .unwrap();
    // Opening the service marks the rows dirty (the restart recovery's
    // way). Take the mark, so this poll is about the two reports only.
    assert!(svc.transfers.take_dirty());

    // The first row's write fails at the store; the second row's
    // report is queued behind it.
    refuse_writes_on(&svc, first);
    svc.transfers
        .report_for_test(TransferReport::Progress { local_seq: first, transferred_bytes: 100 });
    svc.transfers
        .report_for_test(TransferReport::Progress { local_seq: second, transferred_bytes: 200 });

    // One poll: no error to answer, and the second row's event is in it.
    let events = svc.poll_transfers().await;
    assert!(
        matches!(
            &events[..],
            [ChatEvent::AttachmentState {
                local_seq,
                state: ATTACHMENT_UPLOADING,
                transferred_bytes: 200,
                fail_code: 0,
                ..
            }] if *local_seq == second
        ),
        "{events:?}"
    );
    let second_row = svc.core().store().chat_get_attachment(second).unwrap().unwrap();
    assert_eq!(
        (second_row.transfer_state, second_row.transferred_bytes),
        (ATTACHMENT_UPLOADING, 200),
        "the report behind the refused one landed"
    );
    assert_eq!(attachment_state(&svc, first), ATTACHMENT_UPLOADING, "the refused row stays as it was");

    // The refused report is dropped with its warning: the next poll
    // has nothing more to say about either row.
    assert!(svc.poll_transfers().await.is_empty(), "the refused report is not offered again");
    drop_refusal(&svc);
}

#[tokio::test]
async fn a_download_pick_the_store_refuses_stays_waiting_for_the_next_poll() {
    let dir = tempfile::tempdir().unwrap();
    let mut svc = group_service(dir.path()).await;
    // An inbound row waiting in REMOTE, with a fetchable address.
    let meta = attachment_meta();
    let seq = svc
        .core()
        .store()
        .chat_insert_inbound_attachment(
            GROUP,
            [0x21; 32],
            &"0c".repeat(32),
            &meta.encode_to_vec(),
            meta.plain_size,
            &[0x31; 32],
            svc.core().now(),
        )
        .unwrap();
    assert_eq!(attachment_state(&svc, seq), ATTACHMENT_REMOTE);

    // The pick's write — REMOTE -> DOWNLOADING — fails at the store.
    refuse_writes_on(&svc, seq);
    svc.wake_transfers();
    let events = svc.poll_transfers().await;
    assert!(events.is_empty(), "no event comes out of a refused pick: {events:?}");
    assert!(!svc.transfers.download_running(), "no job was started");
    assert_eq!(
        attachment_state(&svc, seq),
        ATTACHMENT_REMOTE,
        "the row is not read as failed while the store refuses it"
    );
    assert!(
        svc.transfers.take_dirty(),
        "the refused pick keeps the dirty mark: the next poll looks again"
    );

    // Still refused: still waiting, still remembered.
    svc.wake_transfers();
    assert!(
        svc.poll_transfers().await.is_empty(),
        "nothing to report while the store still refuses"
    );
    assert_eq!(
        attachment_state(&svc, seq),
        ATTACHMENT_REMOTE,
        "a refused pick leaves the row waiting"
    );

    // The store takes writes again: the next poll picks the row and
    // starts the download, with nothing reported in between.
    drop_refusal(&svc);
    assert!(svc.transfers.take_dirty(), "the refused poll left the mark");
    svc.wake_transfers();
    let events = svc.poll_transfers().await;
    assert!(
        matches!(
            &events[..],
            [ChatEvent::AttachmentState {
                local_seq,
                state: ATTACHMENT_DOWNLOADING,
                transferred_bytes: 0,
                fail_code: 0,
                ..
            }] if *local_seq == seq
        ),
        "{events:?}"
    );
    assert!(svc.transfers.download_running(), "the download was started");
    assert_eq!(
        attachment_state(&svc, seq),
        ATTACHMENT_DOWNLOADING,
        "the next poll picks the row once the store takes writes again"
    );
}

#[test]
fn a_resealed_media_row_carries_the_same_bytes() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    for media in [image_media(), sticker_media(), voice_media()] {
        let (seq, _envelope, _ticket) = a.send_media(GROUP, media.clone()).expect("send");
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        let resent = a
            .resend_envelope(&row, NOW + ENVELOPE_FRESH_MS + 1)
            .expect("sealed afresh once stale");
        assert_ne!(resent.message_id, row.message_id, "a fresh seal is a new message");
        let events = b.receive_envelope(&resent).expect("receive");
        let inbound_seq = message_new(&events).expect("MessageNew");
        assert_eq!(b.store().chat_get_media(inbound_seq).unwrap().unwrap().bytes, media.data);
    }
}

#[test]
fn stickers_live_in_their_own_library() {
    let (mut a, mut b, _ua, _ub) = dm_pair();
    let bytes = crate::profile::fixtures::jpeg(200, 120);
    let oversized = crate::profile::fixtures::jpeg(257, 10);
    assert!(
        matches!(
            a.sticker_add("image/jpeg", &oversized, 257, 10),
            Err(ChatError::Media(MediaError::Invalid))
        ),
        "a sticker is at most 256 px"
    );
    let (id, added) = a.sticker_add("image/jpeg", &bytes, 200, 120).unwrap();
    assert!(added);
    let (again, added_again) = a.sticker_add("image/jpeg", &bytes, 200, 120).unwrap();
    assert_eq!((again, added_again), (id, false), "deduplicated by digest");
    assert_eq!(a.sticker_list().unwrap().len(), 1);
    assert_eq!(a.sticker_data(id).unwrap(), Some((bytes.clone(), "image/jpeg".into())));

    let (seq, envelope, _ticket) = a.send_sticker(GROUP, id).expect("send");
    assert_eq!(a.store().chat_get_media(seq).unwrap().unwrap().kind, media_kind::STICKER);
    let events = b.receive_envelope(&envelope).unwrap();
    let inbound_seq = message_new(&events).expect("MessageNew");
    assert_eq!(b.store().chat_get_media(inbound_seq).unwrap().unwrap().bytes, bytes);

    assert!(a.sticker_remove(id).unwrap());
    assert!(!a.sticker_remove(id).unwrap());
    assert!(matches!(a.send_sticker(GROUP, id), Err(ChatError::NotFound)));
    assert!(a.media_data(seq).unwrap().is_some(), "the sent sticker message keeps its bytes");
}

#[test]
fn media_data_answers_an_attachment_thumb_and_only_a_ready_original_reads_as_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let (b, seq) = received(dir.path());
    let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
    std::fs::write(dir.path().join(&file_id), b"finished").unwrap();
    b.store()
        .chat_set_attachment_state(seq, ATTACHMENT_READY, 9, 0, NOW)
        .unwrap();
    // docs/15 §7.1 `media_data`: the thumb rides whatever the transfer state.
    assert_eq!(
        b.media_data(seq).unwrap(),
        Some((vec![0xff, 0xd8, 0xff], "image/jpeg".into()))
    );
    assert_eq!(
        b.attachment_original(seq).unwrap(),
        None,
        "a plain file has no original to view"
    );
    assert_eq!(b.media_data(seq + 9).unwrap(), None, "no such row");

    let (mut a, _b, _ua, _ub) = dm_pair();
    let dir = tempfile::tempdir().unwrap();
    a.set_attachment_dir(Some(dir.path().to_path_buf()));
    let mut meta = staged_meta();
    meta.kind = attachment_kind::ORIGINAL;
    let file_id = "0c".repeat(32);
    std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
    let own = a.stage_attachment(GROUP, meta, file_id.clone()).unwrap();
    assert_eq!(a.attachment_original(own).unwrap(), None, "not READY yet");
    a.store()
        .chat_set_attachment_state(own, ATTACHMENT_READY, 4, 0, NOW)
        .unwrap();
    assert_eq!(a.attachment_original(own).unwrap(), Some(b"kept".to_vec()));

    std::fs::remove_file(dir.path().join(&file_id)).unwrap();
    let err = a.attachment_original(own).unwrap_err();
    assert!(
        matches!(err, ChatError::AttachmentFileGone),
        "READY but off the disk: {err:?}"
    );
}
