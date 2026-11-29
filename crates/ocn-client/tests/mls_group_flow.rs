//! In-process group lifecycle integration test (Task 7, spec §3).
//! Envelopes are passed function-to-function — no relay, no spawning.
//! Covers: create -> welcome join -> application traffic -> external join ->
//! cross-restart sender continuity -> future-epoch buffer + drain, and the
//! duplicate-envelope idempotency pin (Review Focus #5).

use ocn_client::mls::{Handled, MlsService};
use ocn_client::store::{BusinessMessageRecord, ClientStore};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::mls::OcnSigner;
use ocn_core::ticket::issue_ticket;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope,
    MessageEnvelopeBody, MessageType, ProtocolVersion,
};

const NOW: u64 = 1_800_000_000_000;

struct Member {
    device: &'static DeviceIdentity,
    user_id: [u8; 32],
    credential: ocn_core::mls::CredentialWithKey,
}

fn member(user: u8, device: u8) -> Member {
    let device: &'static DeviceIdentity =
        Box::leak(Box::new(DeviceIdentity::from_secret([device; 32])));
    let user_id = RootIdentity::from_secret([user; 32]).user_id();
    let credential = OcnSigner::credential(&user_id, device);
    Member {
        device,
        user_id,
        credential,
    }
}

fn service_in_memory() -> MlsService {
    MlsService::open(ClientStore::open_in_memory().expect("store")).expect("service")
}

fn ticket_for(m: &Member, route_id: [u8; 32]) -> GroupAdmissionTicket {
    let issuer = RootIdentity::from_secret([1u8; 32]);
    issue_ticket(
        &issuer,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route_id.to_vec(),
            member_user_id: m.user_id.to_vec(),
            member_device_id: m.device.public_key().to_vec(),
            member_peer_id: m.device.public_key().to_vec(),
            member_device_public_key: m.device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: NOW - 1_000,
            expires_at_ms: NOW + 1_000_000,
            epoch_min: 0,
            epoch_max: 100,
            permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
            issuer_user_id: vec![],
            issuer_public_key: vec![],
            route_salt: ocn_core::route::derive_route_salt(&[7u8; 32], &[3u8; 32]).to_vec(),
        },
    )
}

/// Wrap arbitrary mls_payload bytes into a signed envelope from `sender`.
fn envelope_from(
    sender: &Member,
    route_id: [u8; 32],
    epoch: u64,
    message_type: MessageType,
    mls_payload: Vec<u8>,
    ticket: GroupAdmissionTicket,
) -> MessageEnvelope {
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion {
            major: 1,
            minor: 0,
            patch: 0,
        }),
        route_id: route_id.to_vec(),
        sender_peer_id: sender.device.public_key().to_vec(),
        sender_device_id: sender.device.public_key().to_vec(),
        epoch,
        message_type: message_type as i32,
        created_at_ms: NOW,
        ttl_seconds: 600,
        mls_payload,
        sender_card: Vec::new(),
    };
    build_envelope(sender.device, &body, ticket)
}

fn business(id: u8) -> BusinessMessageRecord {
    BusinessMessageRecord {
        message_id: vec![id; 32],
        route_id: vec![9; 32],
        envelope_bytes: vec![id; 16],
        created_at_ms: NOW,
        stored_at_ms: NOW,
    }
}

#[test]
fn group_lifecycle_end_to_end() {
    let ma = member(1, 1);
    let mb = member(2, 2);
    let mc = member(3, 3);
    let md = member(4, 4);
    let sa = OcnSigner::new(ma.device);
    let sb = OcnSigner::new(mb.device);
    let sc = OcnSigner::new(mc.device);
    let sd = OcnSigner::new(md.device);

    // A runs on a disk-backed store so step 5 is a true process restart.
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("a.db");
    let a = MlsService::open(ClientStore::open(&db_path).expect("A store")).expect("A service");
    let mut a = a;
    let mut b = service_in_memory();
    let mut c = service_in_memory();
    let mut d = service_in_memory();

    let group_id = [7u8; 32];
    let route_key = [3u8; 32];
    let route_id = ocn_core::route::derive_route(&group_id, &route_key, &RootIdentity::from_secret([1u8; 32]).public_key()).route_id;

    // 1. A creates; B pre-generates a KeyPackage; A invites -> sealed pack;
    //    B handles the WELCOME envelope -> JoinCompleted.
    a.create_group(&sa, &ma.credential, group_id, route_id, route_key)
        .expect("A creates");
    let prepared_b = b
        .prepare_key_package(&sb, &mb.credential)
        .expect("B prepares");
    let pack = a
        .invite(&sa, group_id, &prepared_b.key_package, &ticket_for(&mb, route_id))
        .expect("A invites");
    let welcome = envelope_from(
        &ma,
        route_id,
        1,
        MessageType::MlsWelcome,
        pack,
        ticket_for(&ma, route_id),
    );
    let handled = b
        .handle_envelope(&welcome, &ma.device.public_key())
        .expect("B handles welcome");
    assert!(
        matches!(handled, Handled::JoinCompleted { group_id: g, epoch: 1 } if g == group_id),
        "B must complete the welcome join"
    );

    // 2. A sends "hello" -> Delivered at B.
    let ticket = ticket_for(&ma, route_id);
    let hello = a
        .send_envelope(&sa, group_id, b"hello", &ticket, Some(&business(1)))
        .expect("A sends hello");
    let handled = b
        .handle_envelope(&hello, &ma.device.public_key())
        .expect("B handles hello");
    match handled {
        Handled::Delivered { message, .. } => assert_eq!(message.payload, b"hello"),
        other => panic!("expected Delivered, got {other:?}"),
    }

    // 3. C external-joins via A's exported GroupInfo; A and B handle the
    //    commit -> CommitApplied, and all three converge on one epoch.
    let group_info = a
        .export_group_info_bytes(&sa, group_id)
        .expect("A exports GroupInfo");
    let join_commit = c
        .external_join(&sc, &mc.credential, &group_info, &ticket_for(&mc, route_id))
        .expect("C external join");
    for (name, svc) in [("A", &mut a), ("B", &mut b)] {
        let handled = svc
            .handle_envelope(&join_commit, &mc.device.public_key())
            .unwrap_or_else(|e| panic!("{name} handles C's join commit: {e:?}"));
        assert!(
            matches!(handled, Handled::CommitApplied { .. }),
            "{name} must apply C's join commit, got {handled:?}"
        );
    }
    let epoch = a.epoch(group_id).expect("A epoch");
    assert_eq!(b.epoch(group_id).expect("B epoch"), epoch, "B converges");
    assert_eq!(c.epoch(group_id).expect("C epoch"), epoch, "C converges");

    // 4. A sends "welcome c" -> Delivered at B and C, identical payload bytes.
    let wc = a
        .send_envelope(&sa, group_id, b"welcome c", &ticket, None)
        .expect("A sends welcome c");
    for (name, svc) in [("B", &mut b), ("C", &mut c)] {
        let handled = svc
            .handle_envelope(&wc, &ma.device.public_key())
            .unwrap_or_else(|e| panic!("{name} handles \"welcome c\": {e:?}"));
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"welcome c"),
            other => panic!("{name} expected Delivered, got {other:?}"),
        }
    }

    // 5. Restart: A's service drops, the store reopens, MlsService::open
    //    reloads the active conversation; A sends and the disk-restored
    //    ratchet still delivers at B and C.
    drop(a);
    let mut a = MlsService::open(ClientStore::open(&db_path).expect("A store reopened"))
        .expect("A service after restart");
    let after = a
        .send_envelope(&sa, group_id, b"after restart", &ticket, None)
        .expect("A sends after restart");
    for (name, svc) in [("B", &mut b), ("C", &mut c)] {
        let handled = svc
            .handle_envelope(&after, &ma.device.public_key())
            .unwrap_or_else(|e| panic!("{name} handles post-restart message: {e:?}"));
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"after restart"),
            other => panic!("{name} expected Delivered, got {other:?}"),
        }
    }

    // 6. Future-epoch: A invites D; the commit reaches only B first (C skips
    //    it). A's next application message at the new epoch reaches C ->
    //    Buffered; then the commit reaches C -> CommitApplied + drain ->
    //    the buffered payload is delivered.
    let prepared_d = d
        .prepare_key_package(&sd, &md.credential)
        .expect("D prepares");
    a.invite(&sa, group_id, &prepared_d.key_package, &ticket_for(&md, route_id))
        .expect("A invites D");
    let commit_env = envelope_from(
        &ma,
        route_id,
        a.epoch(group_id).expect("A epoch") - 1,
        MessageType::MlsCommit,
        a.last_commit_payload(group_id).expect("D's commit payload"),
        ticket.clone(),
    );
    let applied = b
        .handle_envelope(&commit_env, &ma.device.public_key())
        .expect("B applies D's commit");
    assert!(matches!(applied, Handled::CommitApplied { .. }));

    let late = a
        .send_envelope(&sa, group_id, b"late for c", &ticket, None)
        .expect("A sends at the new epoch");
    let buffered = c
        .handle_envelope(&late, &ma.device.public_key())
        .expect("C buffers");
    assert!(matches!(buffered, Handled::Buffered), "C must buffer, got {buffered:?}");
    let applied = c
        .handle_envelope(&commit_env, &ma.device.public_key())
        .expect("C applies D's commit");
    assert!(matches!(applied, Handled::CommitApplied { .. }));
    let drained = c.drain(group_id).expect("C drains");
    assert_eq!(drained.len(), 1, "exactly the buffered message drains");
    assert_eq!(drained[0].payload, b"late for c");
}

/// Review Focus #5: the same envelope delivered twice is a no-op the second
/// time, and the pipeline stays healthy afterwards.
#[test]
fn duplicate_envelope_is_idempotent() {
    let ma = member(1, 1);
    let mb = member(2, 2);
    let sa = OcnSigner::new(ma.device);
    let sb = OcnSigner::new(mb.device);
    let mut a = service_in_memory();
    let mut b = service_in_memory();

    let group_id = [7u8; 32];
    let route_id = ocn_core::route::derive_route(&group_id, &[3u8; 32], &RootIdentity::from_secret([1u8; 32]).public_key()).route_id;
    a.create_group(&sa, &ma.credential, group_id, route_id, [3u8; 32])
        .expect("A creates");
    let prepared = b
        .prepare_key_package(&sb, &mb.credential)
        .expect("B prepares");
    let pack = a
        .invite(&sa, group_id, &prepared.key_package, &ticket_for(&mb, route_id))
        .expect("A invites");
    let welcome = envelope_from(
        &ma,
        route_id,
        1,
        MessageType::MlsWelcome,
        pack,
        ticket_for(&ma, route_id),
    );
    b.handle_envelope(&welcome, &ma.device.public_key())
        .expect("B joins");

    let ticket = ticket_for(&ma, route_id);
    let hello = a
        .send_envelope(&sa, group_id, b"hello", &ticket, Some(&business(1)))
        .expect("A sends hello");
    let first = b
        .handle_envelope(&hello, &ma.device.public_key())
        .expect("B handles hello");
    match first {
        Handled::Delivered { message, .. } => assert_eq!(message.payload, b"hello"),
        other => panic!("first delivery must be Delivered, got {other:?}"),
    }
    let second = b
        .handle_envelope(&hello, &ma.device.public_key())
        .expect("B handles the replay");
    assert!(
        matches!(second, Handled::Ignored),
        "replay must be Ignored, got {second:?}"
    );
    // The business row the send flushed is recorded exactly once.
    assert_eq!(a.business_row_count(&[1u8; 32]).expect("count"), 1);
    // And the pipeline still works: a fresh message is delivered normally.
    let next = a
        .send_envelope(&sa, group_id, b"hello-2", &ticket, None)
        .expect("A sends again");
    let handled = b
        .handle_envelope(&next, &ma.device.public_key())
        .expect("B handles the fresh message");
    match handled {
        Handled::Delivered { message, .. } => assert_eq!(message.payload, b"hello-2"),
        other => panic!("expected Delivered after replay, got {other:?}"),
    }
}
