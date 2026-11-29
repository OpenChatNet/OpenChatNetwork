//! In-process §5.4 integration (Task 8): kick isolation + route rotation,
//! dual-track deadline retirement, and the §4 arbitration linkage where a
//! kicked group's commit conflicts with a concurrent invite. Envelopes are
//! passed function-to-function — no relay, no spawning.

use ocn_client::mls::{Handled, MlsService, RoutePhase};
use ocn_client::store::ClientStore;
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::mls::OcnSigner;
use ocn_core::ticket::issue_ticket;
use prost::Message as _;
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
    ticket_for_epoch(m, route_id, 0)
}

fn ticket_for_epoch(m: &Member, route_id: [u8; 32], epoch_min: u64) -> GroupAdmissionTicket {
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
            expires_at_ms: NOW + 86_400_000,
            epoch_min,
            epoch_max: epoch_min + 100,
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

fn env_body_route(env: &MessageEnvelope) -> [u8; 32] {
    let body = ocn_proto::v1::MessageEnvelopeBody::decode(env.body_bytes.as_slice())
        .expect("body decodes");
    body.route_id.try_into().expect("32B route id")
}

/// A creates the group and invites B, C, D sequentially; everyone ends at
/// the same base epoch (leaves A=0, B=1, C=2, D=3).
#[allow(clippy::too_many_arguments)]
fn four_member_group(
    a: &mut MlsService,
    sa: &OcnSigner<'_>,
    ma: &Member,
    b: &mut MlsService,
    sb: &OcnSigner<'_>,
    mb: &Member,
    c: &mut MlsService,
    sc: &OcnSigner<'_>,
    mc: &Member,
    d: &mut MlsService,
    sd: &OcnSigner<'_>,
    md: &Member,
) -> ([u8; 32], [u8; 32], [u8; 32]) {
    let group_id = [7u8; 32];
    let route_key = [3u8; 32];
    let route_id = ocn_core::route::derive_route(&group_id, &route_key, &RootIdentity::from_secret([1u8; 32]).public_key()).route_id;
    a.create_group(sa, &ma.credential, group_id, route_id, route_key)
        .expect("A creates");
    let kp_b = b.prepare_key_package(sb, &mb.credential).expect("kp B").key_package;
    let pack_b = a
        .invite(sa, group_id, &kp_b, &ticket_for(mb, route_id))
        .expect("invite B");
    let welcome = envelope_from(ma, route_id, 1, MessageType::MlsWelcome, pack_b, ticket_for(ma, route_id));
    b.handle_envelope(&welcome, &ma.device.public_key()).expect("B joins");
    // A invites C, then D; every earlier member applies each commit so all
    // four converge at the same base epoch (leaves A=0, B=1, C=2, D=3).
    let kp_c = c.prepare_key_package(sc, &mc.credential).expect("kp C").key_package;
    let pack_c = a
        .invite(sa, group_id, &kp_c, &ticket_for(mc, route_id))
        .expect("invite C");
    let m_c = a.last_commit_envelope(group_id).expect("env").expect("C commit");
    b.handle_envelope(&m_c, &ma.device.public_key()).expect("B applies C commit");
    let welcome_c = envelope_from(ma, route_id, 2, MessageType::MlsWelcome, pack_c, ticket_for(ma, route_id));
    c.handle_envelope(&welcome_c, &ma.device.public_key()).expect("C joins");
    let kp_d = d.prepare_key_package(sd, &md.credential).expect("kp D").key_package;
    let pack_d = a
        .invite(sa, group_id, &kp_d, &ticket_for(md, route_id))
        .expect("invite D");
    let m_d = a.last_commit_envelope(group_id).expect("env").expect("D commit");
    b.handle_envelope(&m_d, &ma.device.public_key()).expect("B applies D commit");
    c.handle_envelope(&m_d, &ma.device.public_key()).expect("C applies D commit");
    let welcome_d = envelope_from(ma, route_id, 3, MessageType::MlsWelcome, pack_d, ticket_for(ma, route_id));
    d.handle_envelope(&welcome_d, &ma.device.public_key()).expect("D joins");
    (group_id, route_id, route_key)
}

fn epoch_of(svc: &MlsService, group_id: [u8; 32]) -> u64 {
    svc.epoch(group_id).expect("epoch")
}

/// Review Focus (plan): the victim is isolated on both layers — MLS
/// (cannot decrypt the post-removal epoch) and routing (no ticket for the
/// new route) — while the retained members rotate onto the new route and
/// still harvested the victim's pre-removal traffic exactly once.
#[test]
fn kick_isolates_victim_and_rotates_route() {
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
    let (group_id, route_id, _route_key) = four_member_group(
        &mut a, &sa, &ma, &mut b, &sb, &mb, &mut c, &sc, &mc, &mut d, &sd, &md,
    );
    let e0 = epoch_of(&a, group_id);
    for (name, svc) in [("A", &a), ("B", &b), ("C", &c), ("D", &d)] {
        assert_eq!(epoch_of(svc, group_id), e0, "{name} at the base epoch");
    }

    // D's last OLD-route word BEFORE it merges the removal.
    let last_word = d
        .send_envelope(&sd, group_id, b"last-word", &ticket_for(&md, route_id), None)
        .expect("D sends on the old route");
    for (name, svc) in [("B", &mut b), ("C", &mut c)] {
        let handled = svc
            .handle_envelope(&last_word, &md.device.public_key())
            .unwrap_or_else(|e| panic!("{name} harvests: {e:?}"));
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"last-word"),
            other => panic!("{name} expected Delivered, got {other:?}"),
        }
    }

    // A kicks D (leaf 3) and rotates the route.
    let route_key_new = [8u8; 32];
    let issuer = RootIdentity::from_secret([1u8; 32]);
    let prepared = a
        .kick(&sa, &issuer, group_id, &[3], route_key_new, NOW)
        .expect("kick");
    let commit = prepared.commit_envelope;
    let route_id_new = prepared.route_id_new;
    assert_ne!(route_id_new, route_id);

    // Retained members apply the removal commit (E1 -> E2)...
    for (name, svc) in [("B", &mut b), ("C", &mut c)] {
        let verdict = svc
            .handle_envelope(&commit, &ma.device.public_key())
            .unwrap_or_else(|e| panic!("{name} applies removal: {e:?}"));
        assert!(
            matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 1),
            "{name}: {verdict:?}"
        );
    }
    // ...and the victim merges its own removal and is blinded.
    let verdict = d
        .handle_envelope(&commit, &ma.device.public_key())
        .expect("D merges own removal");
    assert!(
        matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 1),
        "{verdict:?}"
    );
    let err = d
        .send_envelope(&sd, group_id, b"ghost", &ticket_for(&md, route_id), None)
        .expect_err("blinded D cannot send");
    assert!(matches!(err, ocn_client::mls::ServiceError::Mls(_)), "{err:?}");

    // The victim cannot decrypt an E2 application ciphertext.
    let e2_app = a
        .send_envelope(&sa, group_id, b"post-kick", &ticket_for_epoch(&ma, route_id, e0 + 1), None)
        .expect("A sends at the post-kick epoch");
    // D's group is Inactive after its own removal: the routing layer
    // rejects before any decrypt attempt is even possible.
    // Isolation at EITHER layer is a pass: MLS (Mls/NotActive after its
    // own removal) or routing (UnknownGroup — D never installs a
    // transition, so the new route does not resolve).
    match d.handle_envelope(&e2_app, &ma.device.public_key()) {
        Err(_) => {}
        Ok(handled) => panic!("victim decrypted E2: {handled:?}"),
    }

    // Control flows only after every retained delivery step: A builds the
    // GROUP_CONTROL (bound to A, B, C only) and everyone installs.
    let control = a
        .group_control_envelope(&sa, &issuer, group_id, NOW)
        .expect("control envelope");
    for (name, svc, signer_member) in [
        ("B", &mut b, &mb),
        ("C", &mut c, &mc),
    ] {
        let verdict = svc
            .handle_envelope(&control, &ma.device.public_key())
            .unwrap_or_else(|e| panic!("{name} stages control: {e:?}"));
        assert!(
            matches!(verdict, Handled::GroupControl { group_id: g, .. } if g == group_id),
            "{name}: {verdict:?}"
        );
        svc.apply_group_control(group_id, &signer_member.device.public_key())
            .unwrap_or_else(|e| panic!("{name} installs: {e:?}"));
    }
    a.apply_group_control(group_id, &ma.device.public_key())
        .expect("A self-installs");

    for (name, svc) in [("A", &a), ("B", &b), ("C", &c)] {
        assert_eq!(svc.route_phase(group_id, NOW).expect("phase"), RoutePhase::DualTrack {
            route_id_old: route_id,
            route_id_new,
            switch_deadline_ms: prepared.switch_deadline_ms,
        }, "{name} in DualTrack");
    }
    // The victim never installs a transition.
    assert_eq!(d.route_phase(group_id, NOW).expect("phase"), RoutePhase::OldOnly);

    // Retained members send on the NEW route only (R7: one send one route).
    let new_msg = b
        .send_envelope(&sb, group_id, b"new-route", &ticket_for_epoch(&mb, route_id_new, e0 + 1), None)
        .expect("B sends on the new route");
    assert_eq!(env_body_route(&new_msg), route_id_new);
    for (name, svc) in [("A", &mut a), ("C", &mut c)] {
        let handled = svc
            .handle_envelope(&new_msg, &mb.device.public_key())
            .unwrap_or_else(|e| panic!("{name} receives new-route: {e:?}"));
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"new-route"),
            other => panic!("{name} expected Delivered, got {other:?}"),
        }
    }
    // The victim handed the same new-route envelope cannot decrypt it and
    // records nothing.
    match d.handle_envelope(&new_msg, &mb.device.public_key()) {
        Err(_) => {}
        Ok(handled) => panic!("victim decrypted new-route: {handled:?}"),
    }
    // After installing, A's sends ride the NEW route (canonical live-value
    // semantics); C still receives. Old-route RESOLUTION during the window
    // is pinned by the Task 7 lib tests.
    let post_msg = a
        .send_envelope(&sa, group_id, b"after-install", &ticket_for_epoch(&ma, route_id, e0 + 1), None)
        .expect("A sends after install");
    assert_eq!(env_body_route(&post_msg), route_id_new);
    let handled = c
        .handle_envelope(&post_msg, &ma.device.public_key())
        .expect("C receives");
    assert!(matches!(handled, Handled::Delivered { .. }), "{handled:?}");
}

/// After the 60 s window the group is NewOnly: the old route stops
/// resolving and the phase survives a restart (persisted retired marker).
#[test]
fn deadline_passes_group_goes_new_only() {
    let ma = member(1, 1);
    let mb = member(2, 2);
    let sa = OcnSigner::new(ma.device);
    let sb = OcnSigner::new(mb.device);
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("a.db");
    let group_id = [7u8; 32];
    let route_key = [3u8; 32];
    let route_id = ocn_core::route::derive_route(&group_id, &route_key, &RootIdentity::from_secret([1u8; 32]).public_key()).route_id;
    let route_key_new = [8u8; 32];
    let prepared;
    let mut b_mem = service_in_memory();
    {
        let mut a = MlsService::open(ClientStore::open(&db_path).expect("A store"))
            .expect("A service");
        a.create_group(&sa, &ma.credential, group_id, route_id, route_key)
            .expect("A creates");
        let prepared_b = b_mem.prepare_key_package(&sb, &mb.credential).expect("B prepares");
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
        b_mem
            .handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // A kicks B (leaf 1) and installs its own transition.
        let issuer = RootIdentity::from_secret([1u8; 32]);
        prepared = a
            .kick(&sa, &issuer, group_id, &[1], route_key_new, NOW)
            .expect("kick");
        let _control = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope");
        a.apply_group_control(group_id, &ma.device.public_key())
            .expect("A installs");
        assert_eq!(a.route_phase(group_id, NOW).expect("phase"), RoutePhase::DualTrack {
            route_id_old: route_id,
            route_id_new: prepared.route_id_new,
            switch_deadline_ms: prepared.switch_deadline_ms,
        });
        // The victim merges its own removal; D-layer isolation holds.
        let verdict = b_mem
            .handle_envelope(&prepared.commit_envelope, &ma.device.public_key())
            .expect("B merges own removal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch: 2, .. }));
        drop(b_mem);
    }

    // Lazy read: past the deadline the phase reads NewOnly with no retire
    // call; retirement then stops old-route resolution for real.
    let mut a = MlsService::open(ClientStore::open(&db_path).expect("A store reopen"))
        .expect("A restarted");
    assert_eq!(
        a.route_phase(group_id, prepared.switch_deadline_ms + 1).expect("lazy phase"),
        RoutePhase::NewOnly
    );
    assert!(a
        .retire_old_route(group_id, prepared.switch_deadline_ms + 1)
        .expect("retire"));
    assert_eq!(a.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly);

    // A laggard's old-route envelope no longer resolves at all.
    let stale = envelope_from(
        &mb,
        route_id,
        2,
        MessageType::MlsApplication,
        vec![0xEE; 16],
        ticket_for(&mb, route_id),
    );
    let err = a
        .handle_envelope(&stale, &mb.device.public_key())
        .expect_err("old route retired");
    assert!(matches!(err, ocn_client::mls::ServiceError::UnknownGroup));

    // New-route traffic flows.
    let env = a
        .send_envelope(
            &sa,
            group_id,
            b"new-only",
            &ticket_for_epoch(&ma, prepared.route_id_new, 2),
            None,
        )
        .expect("A sends on the new route");
    assert_eq!(env_body_route(&env), prepared.route_id_new);

    // The phase survives a restart (persisted retired-history marker).
    drop(a);
    let a = MlsService::open(ClientStore::open(&db_path).expect("A store reopen 2"))
        .expect("A restarted post-retire");
    assert_eq!(a.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly);
}

/// §5.4 ④ (4.3/4.4 linkage): the kick commit races a concurrent invite
/// commit; arbitration picks a lineage, the loser re-proposes, and the
/// GROUP_CONTROL is built only AFTER every retained member converged.
/// Adaptive on the hash ordering of the two honest commits.
#[test]
fn kick_conflict_reproposes_then_control_flows() {
    let ma = member(1, 1);
    let mb = member(2, 2);
    let mc = member(3, 3);
    let md = member(4, 4);
    let me = member(5, 5);
    let sa = OcnSigner::new(ma.device);
    let sb = OcnSigner::new(mb.device);
    let sc = OcnSigner::new(mc.device);
    let sd = OcnSigner::new(md.device);
    let se = OcnSigner::new(me.device);
    let mut a = service_in_memory();
    let mut b = service_in_memory();
    let mut c = service_in_memory();
    let mut d = service_in_memory();
    let mut e = service_in_memory();
    let (group_id, route_id, _route_key) = four_member_group(
        &mut a, &sa, &ma, &mut b, &sb, &mb, &mut c, &sc, &mc, &mut d, &sd, &md,
    );

    // Both admins commit concurrently from the base epoch: A kicks D,
    // B invites E.
    let e0 = epoch_of(&a, group_id);
    let route_key_new = [8u8; 32];
    let issuer = RootIdentity::from_secret([1u8; 32]);
    let kick = a
        .kick(&sa, &issuer, group_id, &[3], route_key_new, NOW)
        .expect("kick");
    let m_a = kick.commit_envelope;
    let kp_e = e.prepare_key_package(&se, &me.credential).expect("E prepares");
    let _pack_e = b
        .invite(&sb, group_id, &kp_e.key_package, &ticket_for(&me, route_id))
        .expect("B invites E");
    let m_b = b
        .last_commit_envelope(group_id)
        .expect("env")
        .expect("B's commit");
    let a_won = m_a.message_id < m_b.message_id;

    if a_won {
        // ① B rolls back its invite and re-proposes it (E1 -> E2 -> E3).
        let verdict = b
            .handle_envelope(&m_a, &ma.device.public_key())
            .expect("loser arbitrates");
        assert!(
            matches!(verdict, Handled::RolledBack { epoch, .. } if epoch == e0 + 1),
            "{verdict:?}"
        );
        let m2 = b
            .repropose_pending(&sb, group_id)
            .expect("repropose")
            .expect("invite pending");
        // ②③ The removal lands on C and blinds D.
        let verdict = c
            .handle_envelope(&m_a, &ma.device.public_key())
            .expect("C applies removal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 1));
        let verdict = d
            .handle_envelope(&m_a, &ma.device.public_key())
            .expect("D merges own removal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 1));
        // ④ The re-proposal converges everyone retained at E3.
        let verdict = a
            .handle_envelope(&m2, &mb.device.public_key())
            .expect("A applies re-proposal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 2));
        let verdict = c
            .handle_envelope(&m2, &mb.device.public_key())
            .expect("C applies re-proposal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 2));
        // D is already Inactive: the routing layer rejects outright.
        match d.handle_envelope(&m2, &mb.device.public_key()) {
            Err(_) => {}
            Ok(handled) => panic!("blinded D accepted m2: {handled:?}"),
        }
        // ⑤ ONLY NOW: control at A's converged epoch; everyone installs.
        let control = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope after convergence");
        let verdict = b
            .handle_envelope(&control, &ma.device.public_key())
            .expect("B stages control");
        assert!(matches!(verdict, Handled::GroupControl { .. }), "{verdict:?}");
        b.apply_group_control(group_id, &mb.device.public_key())
            .expect("B installs");
        let verdict = c
            .handle_envelope(&control, &ma.device.public_key())
            .expect("C stages control");
        assert!(matches!(verdict, Handled::GroupControl { .. }), "{verdict:?}");
        c.apply_group_control(group_id, &mc.device.public_key())
            .expect("C installs");
        a.apply_group_control(group_id, &ma.device.public_key())
            .expect("A installs");
    } else {
        // ① A rolls back its kick and re-proposes the removal (E1 -> E2 -> E3).
        let verdict = a
            .handle_envelope(&m_b, &mb.device.public_key())
            .expect("loser arbitrates");
        assert!(
            matches!(verdict, Handled::RolledBack { epoch, .. } if epoch == e0 + 1),
            "{verdict:?}"
        );
        let m2 = a
            .repropose_pending(&sa, group_id)
            .expect("repropose")
            .expect("kick pending");
        // ②③ The invite lands on C, and the VICTIM must reach E+1 BEFORE
        // the re-proposed kick so it can be removed at all.
        let verdict = c
            .handle_envelope(&m_b, &mb.device.public_key())
            .expect("C applies invite");
        assert!(matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 1));
        let verdict = d
            .handle_envelope(&m_b, &mb.device.public_key())
            .expect("D applies invite");
        assert!(matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 1));
        assert_eq!(epoch_of(&d, group_id), e0 + 1, "victim at E+1 before the kick");
        // ④⑤⑥ The re-proposed removal converges everyone at E3 and blinds D.
        let verdict = b
            .handle_envelope(&m2, &ma.device.public_key())
            .expect("B applies re-proposed removal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 2));
        let verdict = c
            .handle_envelope(&m2, &ma.device.public_key())
            .expect("C applies re-proposed removal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 2));
        let verdict = d
            .handle_envelope(&m2, &ma.device.public_key())
            .expect("D merges own removal");
        assert!(matches!(verdict, Handled::CommitApplied { epoch, .. } if epoch == e0 + 2), "{verdict:?}");
        // ⑦ ONLY NOW: control at A's converged epoch; everyone installs.
        let control = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope after convergence");
        let verdict = b
            .handle_envelope(&control, &ma.device.public_key())
            .expect("B stages control");
        assert!(matches!(verdict, Handled::GroupControl { .. }), "{verdict:?}");
        b.apply_group_control(group_id, &mb.device.public_key())
            .expect("B installs");
        let verdict = c
            .handle_envelope(&control, &ma.device.public_key())
            .expect("C stages control");
        assert!(matches!(verdict, Handled::GroupControl { .. }), "{verdict:?}");
        c.apply_group_control(group_id, &mc.device.public_key())
            .expect("C installs");
        a.apply_group_control(group_id, &ma.device.public_key())
            .expect("A installs");
    }

    // Convergence: identical epoch + authenticator across all retained
    // members; the victim is blinded and never installs a transition.
    for (name, svc) in [("A", &a), ("B", &b), ("C", &c)] {
        assert_eq!(epoch_of(svc, group_id), e0 + 2, "{name} at the converged epoch");
    }
    let auth = a.epoch_authenticator(group_id).expect("auth a");
    for (name, svc) in [("B", &b), ("C", &c)] {
        assert_eq!(
            svc.epoch_authenticator(group_id).unwrap_or_else(|e| panic!("{name}: {e:?}")),
            auth,
            "{name} shares the epoch authenticator"
        );
    }
    let err = d
        .send_envelope(&sd, group_id, b"ghost", &ticket_for(&md, route_id), None)
        .expect_err("blinded D cannot send");
    assert!(matches!(err, ocn_client::mls::ServiceError::Mls(_)), "{err:?}");
    assert_eq!(d.route_phase(group_id, NOW).expect("phase"), RoutePhase::OldOnly);
    // Live traffic on the new route decrypts for every retained member.
    let env = b
        .send_envelope(
            &sb,
            group_id,
            b"converged",
            &ticket_for_epoch(&mb, kick.route_id_new, 2),
            None,
        )
        .expect("B sends on the new route");
    assert_eq!(env_body_route(&env), kick.route_id_new);
    for (name, svc) in [("A", &mut a), ("C", &mut c)] {
        let handled = svc
            .handle_envelope(&env, &mb.device.public_key())
            .unwrap_or_else(|e| panic!("{name} decrypts: {e:?}"));
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"converged"),
            other => panic!("{name} expected Delivered, got {other:?}"),
        }
    }
}
