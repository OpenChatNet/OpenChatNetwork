//! In-process arbitration integration (Task 7, spec §4.4 in-process form;
//! the 2-relay deployment variant lands with the relay wiring). Envelopes
//! are passed function-to-function — no relay, no spawning.
//!
//! Covers: two-admin concurrent-conflict convergence with full §4.4
//! assertions (epoch, pin, epoch_authenticator byte-equal across all four
//! members, live traffic), and restart-mid-conflict where the arbitration
//! inputs (pinned applied id, buffered rows) survive a service restart.

use ocn_client::mls::{Handled, MlsService};
use ocn_client::store::ClientStore;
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

fn pinned(service: &MlsService, group_id: [u8; 32]) -> Vec<u8> {
    service
        .conversation_row(&group_id)
        .expect("row")
        .expect("exists")
        .applied_commit_id
        .expect("pin set")
}

/// Full §4.4 assertion set: two admins commit concurrently from E1; the
/// min-id lineage wins, the loser rolls back and re-proposes, all four
/// members converge at E3 with identical cryptographic state and live
/// traffic. Adaptive on the hash ordering of the two honest commits.
#[test]
fn two_admin_conflict_converges_and_loser_reproposes() {
    let ma = member(1, 1);
    let mb = member(2, 2);
    let mc = member(3, 3);
    let md = member(4, 4);
    let sa = OcnSigner::new(ma.device);
    let sb = OcnSigner::new(mb.device);
    let sc = OcnSigner::new(mc.device);
    let sd = OcnSigner::new(md.device);
    let mut a = service_in_memory();
    let mut b = service_in_memory();
    let mut c = service_in_memory();
    let mut d = service_in_memory();

    let group_id = [7u8; 32];
    let route_key = [3u8; 32];
    let route_id = ocn_core::route::derive_route(&group_id, &route_key, &RootIdentity::from_secret([1u8; 32]).public_key()).route_id;

    // 1. A creates; B joins via Welcome. Both at E1.
    a.create_group(&sa, &ma.credential, group_id, route_id, route_key)
        .expect("A creates");
    let prepared_b = b
        .prepare_key_package(&sb, &mb.credential)
        .expect("B prepares");
    let pack = a
        .invite(&sa, group_id, &prepared_b.key_package, &ticket_for(&mb, route_id))
        .expect("A invites B");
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

    // 2. Concurrent base-E1 commits, each pinned by its own service.
    let kp_c = c
        .prepare_key_package(&sc, &mc.credential)
        .expect("C prepares")
        .key_package;
    let kp_d = d
        .prepare_key_package(&sd, &md.credential)
        .expect("D prepares")
        .key_package;
    let pack_c = a
        .invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
        .expect("A invites C");
    let pack_d = b
        .invite(&sb, group_id, &kp_d, &ticket_for(&md, route_id))
        .expect("B invites D");
    let m_a = a
        .last_commit_envelope(group_id)
        .expect("env")
        .expect("A's commit");
    let m_b = b
        .last_commit_envelope(group_id)
        .expect("env")
        .expect("B's commit");
    let a_won = m_a.message_id < m_b.message_id;

    // 3. Exchange both commit envelopes. Winner keeps (Ignored); loser
    //    returns RolledBack and re-proposes to E3.
    let m2 = if a_won {
        let verdict = b
            .handle_envelope(&m_a, &ma.device.public_key())
            .expect("loser arbitrates");
        assert!(
            matches!(verdict, Handled::RolledBack { epoch: 2, .. }),
            "got {verdict:?}"
        );
        let m2 = b
            .repropose_pending(&sb, group_id)
            .expect("repropose")
            .expect("action pending");
        let verdict = a
            .handle_envelope(&m_b, &mb.device.public_key())
            .expect("winner arbitrates");
        assert!(matches!(verdict, Handled::Ignored), "got {verdict:?}");
        let verdict = a
            .handle_envelope(&m2, &mb.device.public_key())
            .expect("winner applies re-proposal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch: 3, .. }));
        m2
    } else {
        let verdict = a
            .handle_envelope(&m_b, &mb.device.public_key())
            .expect("loser arbitrates");
        assert!(
            matches!(verdict, Handled::RolledBack { epoch: 2, .. }),
            "got {verdict:?}"
        );
        let m2 = a
            .repropose_pending(&sa, group_id)
            .expect("repropose")
            .expect("action pending");
        let verdict = b
            .handle_envelope(&m_a, &ma.device.public_key())
            .expect("winner arbitrates");
        assert!(matches!(verdict, Handled::Ignored), "got {verdict:?}");
        let verdict = b
            .handle_envelope(&m2, &ma.device.public_key())
            .expect("winner applies re-proposal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch: 3, .. }));
        m2
    };

    // 4. Each invitee joins from ITS admin's winning-lineage pack only.
    if a_won {
        let env = envelope_from(
            &ma,
            route_id,
            2,
            MessageType::MlsWelcome,
            pack_c,
            ticket_for(&ma, route_id),
        );
        c.handle_envelope(&env, &ma.device.public_key())
            .expect("C joins winner lineage");
        c.handle_envelope(&m2, &mb.device.public_key())
            .expect("C applies re-proposal");
        let packs = b.take_pending_welcome_packs(group_id).expect("packs");
        let env = envelope_from(
            &mb,
            route_id,
            3,
            MessageType::MlsWelcome,
            packs[0].clone(),
            ticket_for(&ma, route_id),
        );
        d.handle_envelope(&env, &mb.device.public_key())
            .expect("D joins re-proposal lineage");
    } else {
        let env = envelope_from(
            &mb,
            route_id,
            2,
            MessageType::MlsWelcome,
            pack_d,
            ticket_for(&ma, route_id),
        );
        d.handle_envelope(&env, &mb.device.public_key())
            .expect("D joins winner lineage");
        d.handle_envelope(&m2, &ma.device.public_key())
            .expect("D applies re-proposal");
        let packs = a.take_pending_welcome_packs(group_id).expect("packs");
        let env = envelope_from(
            &ma,
            route_id,
            3,
            MessageType::MlsWelcome,
            packs[0].clone(),
            ticket_for(&ma, route_id),
        );
        c.handle_envelope(&env, &ma.device.public_key())
            .expect("C joins re-proposal lineage");
    }

    // 5. Convergence exactly as spec §4.4: identical epoch, identical pin,
    //    epoch_authenticator byte-equal across ALL FOUR services, and a
    //    fresh application message decrypts everywhere.
    for (name, svc) in [("A", &a), ("B", &b), ("C", &c), ("D", &d)] {
        assert_eq!(svc.epoch(group_id).unwrap_or_else(|e| panic!("{name} epoch: {e:?}")), 3, "{name} at E3");
    }
    // Commit-processing members pinned the same winning id; Welcome-joined
    // invitees carry no pin (they never processed a commit) and converge
    // via epoch + authenticator below.
    assert_eq!(pinned(&a, group_id), pinned(&b, group_id), "admins pinned the same winning id");
    let auth = a.epoch_authenticator(group_id).expect("auth a");
    for (name, svc) in [("B", &b), ("C", &c), ("D", &d)] {
        assert_eq!(
            svc.epoch_authenticator(group_id).unwrap_or_else(|e| panic!("{name} auth: {e:?}")),
            auth,
            "{name} shares the epoch authenticator byte-for-byte"
        );
    }
    let env = a
        .send_envelope(&sa, group_id, b"converged", &ticket_for(&ma, route_id), None)
        .expect("A sends at E3");
    for (name, svc) in [("B", &mut b), ("C", &mut c), ("D", &mut d)] {
        let handled = svc
            .handle_envelope(&env, &ma.device.public_key())
            .unwrap_or_else(|e| panic!("{name} decrypts at E3: {e:?}"));
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"converged"),
            other => panic!("{name} expected Delivered, got {other:?}"),
        }
    }
}

/// Review Focus 5: the arbitration inputs (pinned applied id, buffered
/// rows) persist; a service restart before the conflicting commit arrives
/// arbitrates identically. A runs disk-backed.
///
/// Ruling (ledgered): pending_action and the re-proposal ticket cache are
/// memory-only. If the RESTARTED party loses, it no longer knows it had
/// intent — repropose_pending yields Ok(None) (nothing pending), so the
/// invited member of the dead lineage stays out (spec §4.1 degenerate
/// boundary, deferred). The test drives both hash orders.
#[test]
fn restart_mid_conflict_still_converges() {
    let ma = member(1, 1);
    let mb = member(2, 2);
    let mc = member(3, 3);
    let md = member(4, 4);
    let sa = OcnSigner::new(ma.device);
    let sb = OcnSigner::new(mb.device);
    let sc = OcnSigner::new(mc.device);
    let sd = OcnSigner::new(md.device);
    let mut b = service_in_memory();
    let mut c = service_in_memory();
    let mut d = service_in_memory();

    let group_id = [7u8; 32];
    let route_key = [3u8; 32];
    let route_id = ocn_core::route::derive_route(&group_id, &route_key, &RootIdentity::from_secret([1u8; 32]).public_key()).route_id;

    // A runs on disk from the start so the restart is a true reload.
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("a.db");
    {
        let mut a = MlsService::open(ClientStore::open(&db_path).expect("A store"))
            .expect("A service");
        a.create_group(&sa, &ma.credential, group_id, route_id, route_key)
            .expect("A creates");
        let prepared_b = b
            .prepare_key_package(&sb, &mb.credential)
            .expect("B prepares");
        let pack = a
            .invite(&sa, group_id, &prepared_b.key_package, &ticket_for(&mb, route_id))
            .expect("A invites B");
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
    }

    // Both admins commit concurrently from E1; NO envelopes are delivered.
    let m_a;
    let pack_c;
    let m_b;
    let pack_d;
    {
        let mut a = MlsService::open(ClientStore::open(&db_path).expect("A store reopen"))
            .expect("A service");
        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares")
            .key_package;
        let kp_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("D prepares")
            .key_package;
        pack_c = a
            .invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("A invites C");
        m_a = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("A's commit");
        pack_d = b
            .invite(&sb, group_id, &kp_d, &ticket_for(&md, route_id))
            .expect("B invites D");
        m_b = b
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("B's commit");
    }
    let a_won = m_a.message_id < m_b.message_id;

    // Restart A: the pin must survive via the conversation row.
    let mut a = MlsService::open(ClientStore::open(&db_path).expect("A store restart"))
        .expect("A restarted");
    assert_eq!(
        pinned(&a, group_id),
        m_a.message_id,
        "the applied commit pin survives the restart"
    );

    // Restarted A arbitrates B's commit. The outcome is a pure function of
    // the persisted pin and the candidate id — identical to the in-memory
    // case.
    let verdict = a
        .handle_envelope(&m_b, &mb.device.public_key())
        .expect("restarted A arbitrates");
    if a_won {
        assert!(matches!(verdict, Handled::Ignored), "got {verdict:?}");
        // B rolls back (still in memory, ticket cached) and re-proposes.
        let verdict = b
            .handle_envelope(&m_a, &ma.device.public_key())
            .expect("loser arbitrates");
        assert!(matches!(verdict, Handled::RolledBack { epoch: 2, .. }));
        let m2 = b
            .repropose_pending(&sb, group_id)
            .expect("repropose")
            .expect("action pending");
        let verdict = a
            .handle_envelope(&m2, &mb.device.public_key())
            .expect("restarted winner applies re-proposal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch: 3, .. }));

        // Full convergence at E3 for A and B (C joins A's winning lineage,
        // D joins B's re-proposal lineage).
        let packs = b.take_pending_welcome_packs(group_id).expect("packs");
        let env = envelope_from(
            &ma,
            route_id,
            2,
            MessageType::MlsWelcome,
            pack_c,
            ticket_for(&ma, route_id),
        );
        c.handle_envelope(&env, &ma.device.public_key())
            .expect("C joins winner lineage");
        c.handle_envelope(&m2, &mb.device.public_key())
            .expect("C applies re-proposal");
        let env = envelope_from(
            &mb,
            route_id,
            3,
            MessageType::MlsWelcome,
            packs[0].clone(),
            ticket_for(&ma, route_id),
        );
        d.handle_envelope(&env, &mb.device.public_key())
            .expect("D joins re-proposal lineage");

        assert_eq!(a.epoch(group_id).expect("A epoch"), 3);
        assert_eq!(b.epoch(group_id).expect("B epoch"), 3);
        assert_eq!(pinned(&a, group_id), pinned(&b, group_id));
        assert_eq!(
            a.epoch_authenticator(group_id).expect("auth a"),
            b.epoch_authenticator(group_id).expect("auth b")
        );
        let env = a
            .send_envelope(&sa, group_id, b"post-restart", &ticket_for(&ma, route_id), None)
            .expect("A sends at E3");
        let handled = b
            .handle_envelope(&env, &ma.device.public_key())
            .expect("B decrypts after restart arbitration");
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"post-restart"),
            other => panic!("expected Delivered, got {other:?}"),
        }
    } else {
        // The restarted A lost: rollback succeeds (pure function of the pin),
        // but the pending intent itself was memory-only — after restart
        // there is nothing to re-propose.
        assert!(matches!(verdict, Handled::RolledBack { epoch: 2, .. }));
        assert!(
            a.repropose_pending(&sa, group_id)
                .expect("repropose call")
                .is_none(),
            "restarted loser has no pending intent left to re-propose"
        );
        // B (winner) never sees a conflict: it keeps its own lineage. A and
        // B converge at E2 on B's pin.
        assert_eq!(a.epoch(group_id).expect("A epoch"), 2);
        assert_eq!(b.epoch(group_id).expect("B epoch"), 2);
        assert_eq!(pinned(&a, group_id), m_b.message_id);
        assert_eq!(pinned(&b, group_id), m_b.message_id);
        assert_eq!(
            a.epoch_authenticator(group_id).expect("auth a"),
            b.epoch_authenticator(group_id).expect("auth b")
        );
        let env = b
            .send_envelope(&sb, group_id, b"b-leads", &ticket_for(&mb, route_id), None)
            .expect("B sends at E2");
        let handled = a
            .handle_envelope(&env, &mb.device.public_key())
            .expect("restarted A decrypts B's message");
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"b-leads"),
            other => panic!("expected Delivered, got {other:?}"),
        }
        // D joins B's winning lineage; C's pack named the dead lineage and
        // is never handed out (degenerate boundary, deferred).
        let env = envelope_from(
            &mb,
            route_id,
            2,
            MessageType::MlsWelcome,
            pack_d,
            ticket_for(&ma, route_id),
        );
        d.handle_envelope(&env, &mb.device.public_key())
            .expect("D joins winner lineage");
        assert_eq!(d.epoch(group_id).expect("D epoch"), 2);
    }
}
