//! In-process V1.2 §5 integration: the composed group-admin operations of
//! `MlsService` end to end — kick-and-rotate through route retirement, and
//! the R26/R27 leave: a member signs a Remove proposal on its own leaf and
//! stays Active until the owner's covering commit lands, once directly and
//! once behind a pending add that must still open its Welcome for the
//! invitee. Envelopes are passed function-to-function — no relay, no
//! spawning. Run with `--test-threads=1` like its siblings.

use ocn_client::mls::{Handled, MlsService, RoutePhase};
use ocn_client::store::{ClientStore, MlsConversationStatus};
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
            expires_at_ms: NOW + 86_400_000,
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

/// A creates the group and invites B, C, D sequentially; everyone ends at
/// the same base epoch (leaves A=0, B=1, C=2, D=3). Returns
/// `(group_id, route_id, route_key)`.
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

fn status_of(svc: &MlsService, group_id: [u8; 32]) -> MlsConversationStatus {
    svc.conversation_row(&group_id)
        .expect("row")
        .expect("kept")
        .status
}

/// Stage a control envelope authored by `sender` on `svc` and install it
/// at once.
fn install(
    svc: &mut MlsService,
    sender: &Member,
    member: &Member,
    group_id: [u8; 32],
    control: &MessageEnvelope,
) {
    let verdict = svc
        .handle_envelope(control, &sender.device.public_key())
        .expect("stages control");
    assert!(matches!(verdict, Handled::GroupControl { .. }), "{verdict:?}");
    let transition = svc
        .apply_group_control(group_id, &member.device.public_key())
        .expect("installs");
    assert_eq!(transition.switch_deadline_ms, NOW + ocn_core::group_control::SWITCH_DEADLINE_MS);
}

/// V1.2 spec §5.2: one call, then the commit and the control carry the
/// whole group to the new route; the victim is told and blinded; the
/// owner's commit stays pending until a relay takes it; the deadline
/// closes the window everywhere.
#[test]
fn kick_and_rotate_carries_the_group_to_the_new_route_and_retires_the_old() {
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
    let issuer = RootIdentity::from_secret([1u8; 32]);

    let out = a
        .kick_and_rotate(&sa, &issuer, group_id, &[3], [8u8; 32], NOW)
        .expect("kick and rotate");
    let commit = out.commit_envelope.expect("the removal commit");
    assert_eq!(a.route_phase(group_id, NOW).expect("phase"), RoutePhase::DualTrack {
        route_id_old: route_id,
        route_id_new: ocn_core::route::derive_route(&group_id, &[8u8; 32], &issuer.public_key()).route_id,
        switch_deadline_ms: NOW + ocn_core::group_control::SWITCH_DEADLINE_MS,
    });
    // R5: the commit is pending until a relay confirms it.
    let pending = a.pending_commit(group_id).expect("pending").expect("armed");
    assert_eq!(pending.message_id, commit.message_id);
    a.note_accepted(group_id, &commit.message_id).expect("accepted");
    assert!(a.pending_commit(group_id).expect("pending").is_none());
    assert!(a.pending_route(group_id).expect("pending route").is_some(), "the window outlives the acceptance");

    for (svc, member) in [(&mut b, &mb), (&mut c, &mc)] {
        let verdict = svc
            .handle_envelope(&commit, &ma.device.public_key())
            .expect("retained member applies the removal");
        match &verdict {
            Handled::CommitApplied { epoch, removed, author, .. } => {
                assert_eq!(*epoch, e0 + 1);
                assert_eq!(removed.len(), 1);
                assert_eq!(removed[0].user_id, md.user_id);
                assert_eq!(author.as_ref().expect("signed by A").user_id, ma.user_id);
            }
            other => panic!("expected a commit, got {other:?}"),
        }
        install(svc, &ma, member, group_id, &out.control_envelope);
        assert!(matches!(svc.route_phase(group_id, NOW).expect("phase"), RoutePhase::DualTrack { .. }));
    }

    // The victim merges its own removal: told (the diff names it), then
    // Inactive — and the control has nothing for it.
    let verdict = d
        .handle_envelope(&commit, &ma.device.public_key())
        .expect("victim merges own removal");
    match &verdict {
        Handled::CommitApplied { removed, .. } => assert_eq!(removed[0].user_id, md.user_id),
        other => panic!("expected the removal, got {other:?}"),
    }
    assert_eq!(status_of(&d, group_id), MlsConversationStatus::Inactive);
    assert!(d.apply_group_control(group_id, &md.device.public_key()).is_err(), "no binding for the victim");
    assert!(d.send_envelope(&sd, group_id, b"let me in", &ticket_for(&md, route_id), None).is_err(), "nothing to send");

    // The deadline closes the window on every retained side.
    for svc in [&mut a, &mut b, &mut c] {
        assert!(svc.retire_old_route(group_id, NOW + ocn_core::group_control::SWITCH_DEADLINE_MS).expect("retire"));
        assert_eq!(svc.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly);
        assert!(svc.pending_route(group_id).expect("pending route").is_none(), "cleared with the retirement");
    }
}

/// V1.2 spec §5.5 / R26 + R27: D signs a Remove proposal on its own leaf
/// (`leave_proposal`) and stays Active until covered — no commit, no epoch
/// advance, nothing pinned. A, B, C queue the proposal; the owner's
/// covering commit reads D in `left` on the retained side (the author is
/// the owner) and in `removed` on the leaver's — the row goes Inactive
/// only then. A second, removal-free rotation follows and the leaver is
/// out of the loop for it (fail-closed `Ignored`, never an error).
#[test]
fn a_leave_proposal_is_covered_and_reads_as_left() {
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
    let leaf_d = a
        .members(group_id)
        .expect("roster")
        .into_iter()
        .find(|m| m.user_id == md.user_id)
        .expect("D")
        .leaf_index;

    // R27: the proposal alone leaves the row Active, epoch unchanged,
    // nothing pinned as a pending commit.
    let proposal = d.leave_proposal(&sd, group_id).expect("leave proposal");
    assert_eq!(status_of(&d, group_id), MlsConversationStatus::Active, "R27: active until covered");
    assert_eq!(epoch_of(&d, group_id), e0, "a proposal advances nothing");
    assert!(d.pending_commit(group_id).expect("pending commit").is_none(), "nothing to confirm");

    // The commit references the leaver's proposal by hash, so every
    // retained member must hold the proposal before the commit lands.
    for svc in [&mut a, &mut b, &mut c] {
        let verdict = svc
            .handle_envelope(&proposal, &md.device.public_key())
            .expect("retained member queues the leave");
        match &verdict {
            Handled::ProposalQueued { proposer, removes_self: true, .. } => {
                assert_eq!(proposer.user_id, md.user_id);
            }
            other => panic!("expected a queued proposal, got {other:?}"),
        }
    }

    let issuer = RootIdentity::from_secret([1u8; 32]);
    let out = a
        .kick_and_rotate_covering(&sa, &issuer, group_id, &[leaf_d], [9u8; 32], NOW)
        .expect("A covers the leave");
    let commit = out.commit_envelope.expect("the covering commit");
    for svc in [&mut b, &mut c] {
        let verdict = svc
            .handle_envelope(&commit, &ma.device.public_key())
            .expect("retained member applies the covering commit");
        match &verdict {
            Handled::CommitApplied { epoch, removed, author, left, .. } => {
                assert_eq!(*epoch, e0 + 1);
                assert_eq!(removed.len(), 1);
                assert_eq!(author.as_ref().expect("signed by A").user_id, ma.user_id, "the owner committed");
                assert_eq!(
                    left.iter().map(|m| m.user_id).collect::<Vec<_>>(),
                    vec![md.user_id],
                    "by the leaver's own proposal"
                );
            }
            other => panic!("expected a commit, got {other:?}"),
        }
    }
    assert_eq!(a.members(group_id).expect("roster").len(), 3);

    // R27: the leaver applies the covering commit itself; the identity
    // check reads it in `removed` and the row goes Inactive only then.
    let verdict = d
        .handle_envelope(&commit, &ma.device.public_key())
        .expect("D applies the covering commit");
    match &verdict {
        Handled::CommitApplied { removed, .. } => assert_eq!(removed[0].user_id, md.user_id, "D is the one removed"),
        other => panic!("expected the removal, got {other:?}"),
    }
    assert_eq!(status_of(&d, group_id), MlsConversationStatus::Inactive, "inactive only after the cover");

    // The retained members install the covering rotation, and then a
    // second, removal-free one: no commit, no epoch advance, DualTrack
    // from the covering route to the fresh one.
    install(&mut b, &ma, &mb, group_id, &out.control_envelope);
    install(&mut c, &ma, &mc, group_id, &out.control_envelope);
    let out2 = a
        .rotate_route(&sa, &issuer, group_id, [0x31; 32], NOW)
        .expect("a second, removal-free rotation");
    assert!(out2.commit_envelope.is_none(), "no removal, no commit");
    assert_eq!(epoch_of(&a, group_id), e0 + 1, "a rotation advances nothing");
    assert!(matches!(a.route_phase(group_id, NOW + 1).expect("phase"), RoutePhase::DualTrack { .. }));
    install(&mut b, &ma, &mb, group_id, &out2.control_envelope);
    install(&mut c, &ma, &mc, group_id, &out2.control_envelope);

    // The leaver is out of the loop: the control decrypts nothing for it
    // (fail-closed `Ignored`, never an error on the receive path), nothing
    // stages, and an evicted member cannot speak.
    let verdict = d
        .handle_envelope(&out2.control_envelope, &ma.device.public_key())
        .expect("the control has nothing for the leaver");
    assert!(matches!(verdict, Handled::Ignored), "{verdict:?}");
    assert!(d.apply_group_control(group_id, &md.device.public_key()).is_err(), "no binding installs nothing for the leaver");
    assert!(d.send_envelope(&sd, group_id, b"let me in", &ticket_for(&md, route_id), None).is_err(), "nothing to send");
}

/// V1.2 spec §5.4 + R26/R27: an add and a leave land back to back — A
/// invites E, everyone applies the add, D leaves on top of it at the
/// post-add epoch (a stale-epoch proposal would be `Ignored`), the owner
/// covers the proposal with a rotation, and the Welcome sealed before any
/// of it still opens for the invitee, which follows the covering commit to
/// the converged lineage and speaks on its Welcome ticket inside the
/// DualTrack window.
#[test]
fn a_leave_covered_behind_a_pending_add_still_opens_for_the_invitee() {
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
    let e0 = epoch_of(&a, group_id);

    // A invites E: the add commit lands (A at e0+1) and the Welcome is
    // sealed at once — before anyone leaves.
    let kp_e = e
        .prepare_key_package(&se, &me.credential)
        .expect("E prepares")
        .key_package;
    let pack_e = a
        .invite(&sa, group_id, &kp_e, &ticket_for(&me, route_id))
        .expect("A invites E");
    let m_a = a
        .last_commit_envelope(group_id)
        .expect("env")
        .expect("A's add commit");

    // The add reaches B, C, D; every current view holds five members.
    for svc in [&mut b, &mut c, &mut d] {
        let verdict = svc
            .handle_envelope(&m_a, &ma.device.public_key())
            .expect("applies A's add");
        match &verdict {
            Handled::CommitApplied { epoch, joined, .. } => {
                assert_eq!(*epoch, e0 + 1);
                assert_eq!(joined.len(), 1, "E joined");
            }
            other => panic!("expected the add, got {other:?}"),
        }
    }

    // D leaves on top of the add (R26): the proposal rides the route at
    // the add's epoch, so nobody answers it `Ignored`.
    let proposal = d.leave_proposal(&sd, group_id).expect("leave proposal");
    for svc in [&mut a, &mut b, &mut c] {
        let verdict = svc
            .handle_envelope(&proposal, &md.device.public_key())
            .expect("queues the leave");
        assert!(matches!(verdict, Handled::ProposalQueued { removes_self: true, .. }), "{verdict:?}");
    }

    // The owner covers the leave with a rotation: no own Remove, the
    // leaver's own proposal does the removal.
    let issuer = RootIdentity::from_secret([1u8; 32]);
    let leaf_d = a
        .members(group_id)
        .expect("roster")
        .into_iter()
        .find(|m| m.user_id == md.user_id)
        .expect("D")
        .leaf_index;
    let out = a
        .kick_and_rotate_covering(&sa, &issuer, group_id, &[leaf_d], [9u8; 32], NOW)
        .expect("A covers the leave");
    let m2 = out.commit_envelope.expect("covering commit");
    for svc in [&mut b, &mut c] {
        let verdict = svc
            .handle_envelope(&m2, &ma.device.public_key())
            .expect("applies the covering commit");
        match &verdict {
            Handled::CommitApplied { epoch, left, .. } => {
                assert_eq!(*epoch, e0 + 2);
                assert_eq!(
                    left.iter().map(|m| m.user_id).collect::<Vec<_>>(),
                    vec![md.user_id],
                    "the add kept E, the leave took D"
                );
            }
            other => panic!("expected the covering commit, got {other:?}"),
        }
    }

    // The leaver applies the covering commit and goes Inactive only then.
    let _ = d
        .handle_envelope(&m2, &ma.device.public_key())
        .expect("D applies the covering commit");
    assert_eq!(status_of(&d, group_id), MlsConversationStatus::Inactive);

    // The Welcome sealed before all of it still opens — at the add's
    // epoch — and the covering commit brings the invitee along: it
    // commits the leaver's proposal by hash, so E must hold the proposal
    // first, like every retained member.
    let (joined, epoch) = e.join_from_welcome_pack(&pack_e).expect("E opens the Welcome");
    assert_eq!(joined, group_id);
    assert_eq!(epoch, e0 + 1);
    let verdict = e
        .handle_envelope(&proposal, &md.device.public_key())
        .expect("E queues the leave");
    assert!(matches!(verdict, Handled::ProposalQueued { removes_self: true, .. }), "{verdict:?}");
    let verdict = e
        .handle_envelope(&m2, &ma.device.public_key())
        .expect("E applies the covering commit");
    match &verdict {
        Handled::CommitApplied { epoch, .. } => assert_eq!(*epoch, e0 + 2),
        other => panic!("expected the covering commit, got {other:?}"),
    }

    assert_eq!(epoch_of(&a, group_id), e0 + 2);
    assert_eq!(epoch_of(&b, group_id), e0 + 2);
    assert_eq!(epoch_of(&c, group_id), e0 + 2);
    assert_eq!(a.members(group_id).expect("roster").len(), 4, "A, B, C, E");
    // The invitee speaks on its Welcome ticket inside the DualTrack
    // window the covering rotation opened.
    let ticket = e.current_route_ticket(group_id).expect("ticket from the Welcome");
    e.send_envelope(&se, group_id, b"hello", &ticket, None)
        .expect("E speaks on the group");
}
