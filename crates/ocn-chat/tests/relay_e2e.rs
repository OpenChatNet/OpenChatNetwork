//! Dual-relay DM end-to-end over ChatService: real spawned relays and real
//! clients (harness copied from ocn-client's mls_route_transition_relay.rs).
//! Exercises the full M5.1 loop: QR contact -> welcome -> push delivery ->
//! send_message_r2 (R0->R2 via two receipts) -> auto-ack -> R4, plus the
//! partial-submit hold at R1 and relay RTT measurement.

use std::path::Path;
use std::time::Duration;

use libp2p::{Multiaddr, PeerId};
use ocn_chat::chat::{ChatEvent, ChatService};
use ocn_chat::InvitePolicy;
use ocn_chat::state::{STATE_R1, STATE_R2, STATE_R4};
use ocn_chat::{ChatMedia, media_kind};
use ocn_client::store::{ChatInviteRequestRow, CHAT_INVITE_ACCEPTED, CHAT_INVITE_DECLINED, CHAT_INVITE_PENDING};
use ocn_client::{ClientConfig, ClientHandle, RelayInfo};
use ocn_relay::{spawn as spawn_relay, DeadPeerConfig, RelayConfig, ResourceLimits, SchedulerConfig};

const GROUP: [u8; 32] = [0x42; 32];
const ROUTE: [u8; 32] = [0x43; 32];
const ROUTE_KEY: [u8; 32] = [0x44; 32];
const GROUP2: [u8; 32] = [0x46; 32];

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn loopback() -> Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

fn relay_config(secret: [u8; 32], bootstrap: Vec<Multiaddr>, path: &Path) -> RelayConfig {
    RelayConfig {
        secret,
        listen: vec![loopback()],
        bootstrap,
        limits: ResourceLimits::default(),
        store_path: path.to_path_buf(),
        scheduler: SchedulerConfig::default(),
        route_idle_timeout: Duration::from_secs(300),
        maintenance_tick: Duration::from_secs(30),
        discovery: ocn_relay::DiscoverySettings::default(),
        dead_peer: DeadPeerConfig::default(),
        blob: Default::default(),
    }
}

async fn discover_until(client: &ClientHandle, expected: &[PeerId]) -> Vec<RelayInfo> {
    for _ in 0..60 {
        let found = client.discover_relays().await.unwrap();
        if expected.iter().all(|p| found.iter().any(|r| &r.peer_id == p)) {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("discovery did not find all expected relays");
}

async fn pump_until(
    svc: &mut ChatService,
    mut pred: impl FnMut(&ChatEvent) -> bool,
) -> Vec<ChatEvent> {
    for _ in 0..40 {
        let events = svc.pump_once().await.unwrap();
        if events.iter().any(&mut pred) {
            return events;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("event not observed in time");
}

/// Two relays (b bootstrapped from a) + two chat services with fresh
/// identities, both having completed discovery. The relay handles travel
/// back to the caller — dropping them shuts the relays down.
async fn dm_world(
    dir: &Path,
) -> (
    ocn_relay::RelayHandle,
    ocn_relay::RelayHandle,
    ChatService,
    ChatService,
    Vec<RelayInfo>,
) {
    let relay_a = spawn_relay(relay_config([31; 32], vec![], &dir.join("relay-a.db")))
        .await
        .unwrap();
    let a_addr = relay_a.addresses()[0].clone();
    let relay_b = spawn_relay(relay_config([32; 32], vec![a_addr.clone()], &dir.join("relay-b.db")))
        .await
        .unwrap();
    let (ra, rb) = (relay_a.peer_id(), relay_b.peer_id());

    // The config secret is replaced by the derived device secret inside
    // open(), so the transport peer always matches the chat identity.
    let (mut svc_a, _mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![a_addr.clone()], mdns: false },
        &dir.join("client-a.db"),
    )
    .await
    .unwrap();
    let (mut svc_b, _mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![a_addr], mdns: false },
        &dir.join("client-b.db"),
    )
    .await
    .unwrap();
    let relays = discover_until(svc_a.handle(), &[ra, rb]).await;
    let _ = discover_until(svc_b.handle(), &[ra, rb]).await;
    // These flows expect a Welcome to join on arrival (ruling P10); the
    // Manual flows have their own handshake (Task 5 of the plan).
    svc_a.core_mut().set_invite_policy(InvitePolicy::Auto);
    svc_b.core_mut().set_invite_policy(InvitePolicy::Auto);
    (relay_a, relay_b, svc_a, svc_b, relays)
}

/// Run the QR handshake closed-loop (spec M5.2 §4.1): A pre-subscribes
/// its invite route, B scans and submits the Welcome there, and A joins
/// from the relay PUSH — no out-of-band feed anywhere.
async fn qr_handshake(svc_a: &mut ChatService, svc_b: &mut ChatService, relays: &[RelayInfo]) {
    let card = svc_a
        .core_mut()
        .legacy_identity_card(&["relay-a".into(), "relay-b".into()])
        .unwrap();
    svc_a.subscribe_invite_route(relays).await.unwrap();
    let (_applied, welcome, _targets) = svc_b
        .core_mut()
        .add_contact_from_qr(&card.encode(), now_ms(), GROUP, ROUTE_KEY)
        .unwrap();
    svc_b.subscribe_push(GROUP, relays).await.unwrap();
    for info in relays {
        let response = svc_b.handle().submit(info.peer_id, &welcome).await.unwrap();
        assert_ne!(
            response.status,
            ocn_proto::v1::SubmitStatus::Rejected as i32,
            "welcome submit rejected on {}: {response:?}",
            info.peer_id
        );
    }
    // A receives the Welcome by relay push off the invite route.
    pump_until(svc_a, |e| matches!(e, ChatEvent::ContactJoined { .. })).await;
    svc_a.subscribe_push(GROUP, relays).await.unwrap();
}

/// The QR handshake with A under the product default (spec 2026-11-29
/// §4): the Welcome B submits lands on A as a request, not a join. Same
/// steps as `qr_handshake`; ends with what A lists.
async fn qr_handshake_manual(
    svc_a: &mut ChatService,
    svc_b: &mut ChatService,
    relays: &[RelayInfo],
) -> Vec<ChatInviteRequestRow> {
    svc_a.core_mut().set_invite_policy(InvitePolicy::Manual);
    let card = svc_a
        .core_mut()
        .legacy_identity_card(&["relay-a".into(), "relay-b".into()])
        .unwrap();
    svc_a.subscribe_invite_route(relays).await.unwrap();
    let (_applied, welcome, _targets) = svc_b
        .core_mut()
        .add_contact_from_qr(&card.encode(), now_ms(), GROUP, ROUTE_KEY)
        .unwrap();
    svc_b.subscribe_push(GROUP, relays).await.unwrap();
    for info in relays {
        let response = svc_b.handle().submit(info.peer_id, &welcome).await.unwrap();
        assert_ne!(
            response.status,
            ocn_proto::v1::SubmitStatus::Rejected as i32,
            "welcome submit rejected on {}: {response:?}",
            info.peer_id
        );
    }
    // A receives the Welcome by relay push off the invite route — and it
    // is a request.
    pump_until(svc_a, |e| matches!(e, ChatEvent::InviteReceived { .. })).await;
    svc_a.core().list_invite_requests().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dm_e2e_r0_to_r4_with_auto_ack() {
    let dir = tempfile::tempdir().unwrap();
    // Keep the relay handles alive: dropping them shuts the relays down.
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;

    // A's message: R0 -> R2 via two independent relay receipts.
    let (seq, _events) = svc_a.send_message_r2(GROUP, b"hi", &relays).await.unwrap();
    assert_eq!(
        svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        STATE_R2,
        "both receipts must land before the assert returns"
    );

    // B pumps: inbound message persisted, auto-ack queued and submitted.
    pump_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;

    // A pumps: the ack drives the outbound row to R4 with exactly one ack.
    // (B acked A's invite-accepted notice too: that ack is not this row's.)
    let message_id: [u8; 32] = svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap().message_id;
    pump_until(&mut svc_a, |e| {
        matches!(e, ChatEvent::AckCount { acks: 1, message_id: mid, .. } if *mid == message_id)
    })
    .await;
    let row = svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!(row.state, STATE_R4);
    assert_eq!(svc_a.core().store().chat_count_acks(message_id).unwrap(), 1);
    // B's conversation flag was cleared by A's first inbound activity.
    let conv = svc_b.core().store().chat_get_conversation(GROUP).unwrap().unwrap();
    assert!(!conv.pending_peer);
}

/// 2026-11-29: the joiner sends the "invite accepted" notice by itself on
/// joining; it reaches the inviter by relay push and ends the wait before
/// anyone types. Both timelines carry the line; nothing is unread.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_invite_accepted_notice_ends_the_inviters_wait_before_anyone_types() {
    let dir = tempfile::tempdir().unwrap();
    // Keep the relay handles alive: dropping them shuts the relays down.
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;
    assert!(
        svc_b.core().store().chat_get_conversation(GROUP).unwrap().unwrap().pending_peer,
        "B waits until the peer accepts"
    );

    let events = pump_until(&mut svc_b, |e| matches!(e, ChatEvent::InviteAccepted { .. })).await;
    assert!(
        !events.iter().any(|e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })),
        "the notice is not a message: nothing to count as unread"
    );
    let conv = svc_b.core().store().chat_get_conversation(GROUP).unwrap().unwrap();
    assert!(!conv.pending_peer, "the notice ends B's wait");
    let theirs = svc_b.core().timeline(GROUP).unwrap();
    assert!(matches!(theirs.as_slice(), [item] if item.kind == 1 && item.inbound && item.body.is_empty()));
    let own = svc_a.core().timeline(GROUP).unwrap();
    assert!(matches!(own.as_slice(), [item] if item.kind == 1 && !item.inbound));
    assert!(
        svc_b.core().store().chat_usage().unwrap().is_empty(),
        "the history manager does not count the line as a message"
    );

    // B auto-acked it: A's own line lands at R4.
    let own_seq = own[0].local_seq;
    let own_id: [u8; 32] =
        svc_a.core().store().chat_get_outbound(own_seq).unwrap().unwrap().message_id.as_slice().try_into().unwrap();
    pump_until(&mut svc_a, |e| {
        matches!(e, ChatEvent::AckCount { acks: 1, message_id: mid, .. } if *mid == own_id)
    })
    .await;
    assert_eq!(svc_a.core().store().chat_get_outbound(own_seq).unwrap().unwrap().state, STATE_R4);

    // A plain message still reads as the first message.
    let (seq, _events) = svc_a.send_message_r2(GROUP, b"hi", &relays).await.unwrap();
    pump_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;
    let theirs = svc_b.core().timeline(GROUP).unwrap();
    assert_eq!(theirs.len(), 2);
    assert_eq!(theirs[1].local_seq, seq);
    assert_eq!(theirs[1].kind, 0);
    assert_eq!(svc_b.core().store().chat_usage().unwrap()[0].messages, 1);
}

/// 2026-11-29: under the product default the Welcome lands as a request
/// over the relays; the recipient accepts it and the inviter's wait ends
/// when the notice arrives by push.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_is_accepted_by_its_recipient_and_the_inviter_is_told() {
    let dir = tempfile::tempdir().unwrap();
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    let requests = qr_handshake_manual(&mut svc_a, &mut svc_b, &relays).await;
    assert!(matches!(requests.as_slice(), [row] if row.status == CHAT_INVITE_PENDING));
    assert_eq!(requests[0].inviter_user_id, svc_b.core().user_id(), "the card on the Welcome names the inviter");
    assert!(svc_a.core().store().chat_get_conversation(GROUP).unwrap().is_none(), "nothing joined yet");
    assert!(svc_b.core().store().chat_get_conversation(GROUP).unwrap().unwrap().pending_peer);

    let events = svc_a.core_mut().accept_invite(requests[0].sender_device_pk).unwrap();
    assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]));
    // What the desktop executor does on a join: follow the group's push
    // route, let the queued notice out.
    svc_a.subscribe_push(GROUP, &relays).await.unwrap();
    svc_a.flush_pending_envelopes(&relays).await;

    pump_until(&mut svc_b, |e| matches!(e, ChatEvent::InviteAccepted { .. })).await;
    assert!(!svc_b.core().store().chat_get_conversation(GROUP).unwrap().unwrap().pending_peer, "the inviter's wait is over");
    // The list never shows accepted rows (ruling P12), so read the row
    // directly.
    let row = svc_a
        .core()
        .store()
        .chat_get_invite_request(requests[0].sender_device_pk)
        .unwrap()
        .unwrap();
    assert_eq!(row.status, CHAT_INVITE_ACCEPTED);
    assert!(row.envelope.is_empty(), "a decided row never keeps its Welcome");
}

/// 2026-11-29: a decline is silent. The inviter's resend reaches the
/// recipient through the relays and produces nothing — no join, no event,
/// nothing back — and the row stays declined; a genuinely new invite asks
/// again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_declined_request_stays_silent_through_a_resend() {
    let dir = tempfile::tempdir().unwrap();
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    let requests = qr_handshake_manual(&mut svc_a, &mut svc_b, &relays).await;
    let sender = requests[0].sender_device_pk;
    svc_a.core_mut().decline_invite(sender).unwrap();

    // Drain the recipient's push queue first: the original Welcome was
    // submitted to both relays, and a duplicate push of it would satisfy
    // the `reached` count below without the resend ever arriving.
    let mut drained = 0;
    for _ in 0..5 {
        match tokio::time::timeout(Duration::from_millis(300), svc_a.recv_push()).await {
            Ok(Some(envelope)) => {
                drained += 1;
                svc_a.process_pushed_envelope(envelope).await.unwrap();
            }
            _ => break,
        }
    }
    assert!(drained >= 1, "the original Welcome was queued at least once");

    // The inviter's "resend" button: rebuilt envelopes to every relay.
    assert_eq!(svc_b.resend_pending_invites(&relays).await.unwrap(), 1);
    let mut reached = 0;
    for _ in 0..6 {
        if let Ok(Some(envelope)) = tokio::time::timeout(Duration::from_millis(500), svc_a.recv_push()).await {
            reached += 1;
            let events = svc_a.process_pushed_envelope(envelope).await.unwrap();
            assert!(events.is_empty(), "a resend of a declined invite is quiet");
        }
    }
    assert!(reached >= 1, "the resend did reach the recipient");
    assert!(svc_a.core().store().chat_get_conversation(GROUP).unwrap().is_none(), "still not joined");
    assert!(svc_a.core_mut().take_pending_envelopes().is_empty(), "nothing went back");
    assert!(matches!(svc_a.core().list_invite_requests().unwrap().as_slice(), [row] if row.status == CHAT_INVITE_DECLINED));

    // Positive control: a new invite from the inviter is a new request.
    svc_b.core_mut().remove_pending_invite(GROUP).unwrap();
    let card = svc_a.core_mut().legacy_identity_card(&["relay-a".into(), "relay-b".into()]).unwrap();
    let (_applied, welcome, _targets) =
        svc_b.core_mut().add_contact_from_qr(&card.encode(), now_ms(), GROUP2, ROUTE_KEY).unwrap();
    for info in &relays {
        svc_b.handle().submit(info.peer_id, &welcome).await.unwrap();
    }
    pump_until(&mut svc_a, |e| matches!(e, ChatEvent::InviteReceived { .. })).await;
    let listed = svc_a.core().list_invite_requests().unwrap();
    assert!(matches!(listed.as_slice(), [row] if row.status == CHAT_INVITE_PENDING), "the new invite asks again");
}

/// Two real services and no out-of-band row anywhere: the QR shower (A)
/// joins from the relay push and must list the DM at once. A writing first
/// — the direction the UI could not do — and B's answer both have to land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_joiner_lists_the_dm_and_either_side_can_write_first() {
    let dir = tempfile::tempdir().unwrap();
    // Keep the relay handles alive: dropping them shuts the relays down.
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;

    // A joined from the push and lists a plain DM, not a pending invite.
    let conv = svc_a
        .core()
        .store()
        .chat_get_conversation(GROUP)
        .unwrap()
        .expect("the joiner lists the dm");
    assert_eq!(conv.kind, "dm");
    assert!(!conv.pending_peer);
    assert!(svc_a.core().store().chat_list_pending_invites().unwrap().is_empty());

    // A writes first.
    let (seq, _events) = svc_a.send_message_r2(GROUP, b"hi", &relays).await.unwrap();
    assert_eq!(
        svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        STATE_R2,
        "both receipts must land before the assert returns"
    );
    pump_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;
    let conv = svc_b.core().store().chat_get_conversation(GROUP).unwrap().unwrap();
    assert!(!conv.pending_peer, "A's first message ends B's wait");

    // B answers; A's listed conversation holds it.
    let (seq, _events) = svc_b.send_message_r2(GROUP, b"hello", &relays).await.unwrap();
    assert_eq!(
        svc_b.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        STATE_R2
    );
    pump_until(&mut svc_a, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;
    let last = svc_a.core().timeline(GROUP).unwrap().pop().expect("message stored");
    assert_eq!(last.body, b"hello");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_submit_holds_r1() {
    let dir = tempfile::tempdir().unwrap();
    // Keep the relay handles alive: dropping them shuts the relays down.
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;

    // Relay A answers; relay "B" is a peer that does not exist. The state
    // must hold at R1 — never regress, never falsely reach R2.
    let bogus = RelayInfo { peer_id: PeerId::random(), public_key: [9; 32], lan: false };
    let (seq, _events) = svc_a.send_message_r2(GROUP, b"partial", &[relays[0].clone(), bogus]).await.unwrap();
    assert_eq!(
        svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        STATE_R1,
        "one receipt holds R1; the failed second submit must not roll it back"
    );
}

/// Acceptance 2026-11-28: a row nobody took is sent again by the tick —
/// sealed afresh when it kept no envelope, the same wire otherwise — and
/// one nobody took for the retry window reads as failed, with the user's
/// retry as the way back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_tick_sends_a_stuck_row_again_and_fails_the_one_nobody_took() {
    use ocn_chat::chat::SEND_RETRY_WINDOW_MS;
    use ocn_chat::state::{STATE_R0, STATE_R2, STATE_R3};
    let dir = tempfile::tempdir().unwrap();
    // Keep the relay handles alive: dropping them shuts the relays down.
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;

    // Two rows from before envelopes were kept: one just sent, one older
    // than the retry window.
    let stuck = {
        let store = svc_a.core().store();
        store
            .chat_insert_outbound(GROUP, [0x51; 32], b"stuck", STATE_R0, now_ms())
            .unwrap()
    };
    let lost = {
        let store = svc_a.core().store();
        store
            .chat_insert_outbound(
                GROUP,
                [0x52; 32],
                b"lost",
                STATE_R0,
                now_ms() - SEND_RETRY_WINDOW_MS - 1,
            )
            .unwrap()
    };
    let events = svc_a.retry_sending(&relays, now_ms()).await.unwrap();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, ChatEvent::MessageStateChanged { local_seq, state: STATE_R3, .. } if *local_seq == lost)),
        "{events:?}"
    );
    let lost_row = svc_a.core().store().chat_get_outbound(lost).unwrap().unwrap();
    assert_eq!(lost_row.state, STATE_R3, "nobody took it for the window: failed, not sending for ever");
    let stuck_row = svc_a.core().store().chat_get_outbound(stuck).unwrap().unwrap();
    assert_eq!(stuck_row.state, STATE_R2, "both relays took the resealed envelope");
    assert_ne!(stuck_row.message_id, [0x51; 32], "sealed afresh under a new wire id");
    assert!(stuck_row.envelope.is_some(), "kept for the next resend");
    pump_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;

    // The user's retry: back in flight, taken, delivered.
    let events = svc_a.retry_message(lost, &relays, now_ms()).await.unwrap();
    assert!(
        events
            .iter()
            .any(|e| matches!(e, ChatEvent::MessageStateChanged { local_seq, state: STATE_R0, .. } if *local_seq == lost)),
        "{events:?}"
    );
    assert_eq!(svc_a.core().store().chat_get_outbound(lost).unwrap().unwrap().state, STATE_R2);
    pump_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;
    let last = svc_b.core().timeline(GROUP).unwrap().pop().expect("message stored");
    assert_eq!(last.body, b"lost");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn measure_rtt_returns_positive_millis() {
    let dir = tempfile::tempdir().unwrap();
    let relay = spawn_relay(relay_config([41; 32], vec![], &dir.path().join("relay.db")))
        .await
        .unwrap();
    let addr = relay.addresses()[0].clone();
    let (svc, _mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![addr], mdns: false },
        &dir.path().join("client.db"),
    )
    .await
    .unwrap();
    let relays = discover_until(svc.handle(), &[relay.peer_id()]).await;
    let rtt = svc.measure_rtt(relays[0].peer_id).await.unwrap();
    assert!(rtt > 0 && rtt < 10_000, "rtt {rtt} out of sane range");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_invite_resend_reaches_late_subscriber() {
    let dir = tempfile::tempdir().unwrap();
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    let card = svc_a
        .core_mut()
        .legacy_identity_card(&["relay-a".into(), "relay-b".into()])
        .unwrap();
    // B scans and submits while A is NOT yet subscribed (offline case).
    let (_applied, welcome, _t) = svc_b
        .core_mut()
        .add_contact_from_qr(&card.encode(), now_ms(), GROUP, ROUTE_KEY)
        .unwrap();
    svc_b.subscribe_push(GROUP, &relays).await.unwrap();
    for info in &relays {
        svc_b.handle().submit(info.peer_id, &welcome).await.unwrap();
    }
    // A comes online and subscribes; B re-submits the IDENTICAL bytes:
    // relay answers Duplicate and pushes nothing (spec §2.5 blocking fix).
    svc_a.subscribe_invite_route(&relays).await.unwrap();
    for info in &relays {
        let response = svc_b.handle().submit(info.peer_id, &welcome).await.unwrap();
        assert_eq!(
            response.status,
            ocn_proto::v1::SubmitStatus::Duplicate as i32,
            "identical bytes must dedup, not re-push"
        );
    }
    let events = svc_a.pump_once().await.unwrap();
    assert!(events.is_empty(), "identical bytes must not produce a push");
    // REBUILT envelope (fresh message_id): relay treats it as new, A joins.
    let rows = svc_b.core().store().chat_list_pending_invites().unwrap();
    assert_eq!(rows.len(), 1);
    let resent = svc_b.resend_pending_invites(&relays).await.unwrap();
    assert_eq!(resent, 1);
    pump_until(&mut svc_a, |e| matches!(e, ChatEvent::ContactJoined { .. })).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_invite_still_pulls_and_receives_the_late_peers_first_message() {
    // Spec §5 + ruling B11 end to end: the scanner removes the pending
    // invite BEFORE the inviter has joined; the inviter joins from the
    // welcome anyway, and the scanner hears their first message — pulled
    // by the sync path (what the desktop grace list keeps ticking) and,
    // once the route is subscribed again, by relay push.
    let dir = tempfile::tempdir().unwrap();
    let (_ra, _rb, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    let card = svc_a
        .core_mut()
        .legacy_identity_card(&["relay-a".into(), "relay-b".into()])
        .unwrap();
    svc_a.subscribe_invite_route(&relays).await.unwrap();
    let (_applied, welcome, _t) = svc_b
        .core_mut()
        .add_contact_from_qr(&card.encode(), now_ms(), GROUP, ROUTE_KEY)
        .unwrap();
    for info in &relays {
        svc_b.handle().submit(info.peer_id, &welcome).await.unwrap();
    }
    // Remove BEFORE the inviter joins: both rows are gone, the MLS group
    // and its route ticket stay (ruling B2).
    svc_b.core_mut().remove_pending_invite(GROUP).unwrap();
    assert!(svc_b.core().store().chat_get_conversation(GROUP).unwrap().is_none());
    pump_until(&mut svc_a, |e| matches!(e, ChatEvent::ContactJoined { .. })).await;

    let _seq = svc_a.send_message_r2(GROUP, b"late", &relays).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (_summary, events) = svc_b.resolve_gap(GROUP, &relays).await.unwrap();
    assert!(events.iter().any(|e| matches!(
        e,
        ChatEvent::MessageNew { group_id: g, inbound: true, .. } if *g == GROUP
    )), "the late first message is pulled by the sync path");
    // The row came back as a plain DM (spec §5).
    let conv = svc_b.core().store().chat_get_conversation(GROUP).unwrap().expect("row rebuilt");
    assert!(!conv.pending_peer);
    assert_eq!(conv.kind, "dm");

    // The push path the desktop's grace resubscribe provides: with the
    // group route subscribed again, the next message arrives without a
    // sync pass.
    svc_b.subscribe_push(GROUP, &relays).await.unwrap();
    let _ = svc_a.send_message_r2(GROUP, b"pushed", &relays).await.unwrap();
    let pushed = pump_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;
    assert!(pushed.iter().any(|e| matches!(
        e,
        ChatEvent::MessageNew { group_id: g, .. } if *g == GROUP
    )), "the follow-up arrives over push too");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resolve_gap_pulls_missed_messages_from_backup_relay() {
    let dir = tempfile::tempdir().unwrap();
    let (_ra, _rb, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;
    // A goes quiet (no pumping), B sends; A then resolves the gap.
    let _seq = svc_b.send_message_r2(GROUP, b"while-away", &relays).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Drain nothing on purpose: A's push queue may or may not hold the
    // message; resolve_gap must converge the store either way.
    let (summary, events) = svc_a.resolve_gap(GROUP, &relays).await.unwrap();
    assert!(!summary.gaps_remaining, "gap flag cleared after merge");
    let items = svc_a.core().timeline(GROUP).unwrap();
    assert!(items.iter().any(|i| i.body == b"while-away".to_vec()),
        "missed message landed via sync+merge");
    // Acceptance ③ (2026-11-23): sync-delivered messages must surface as
    // events too — the desktop's periodic sync tick is the only delivery
    // path once a group-route push subscription has died (relay bounce),
    // and dropped events meant a UI that never refreshed.
    assert!(events.iter().any(|e| matches!(
        e,
        ChatEvent::MessageNew { group_id: g, inbound: true, .. } if *g == GROUP
    )), "sync path must report MessageNew for the merged message");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resolve_gap_sees_messages_that_arrive_after_an_earlier_pass() {
    // The desktop syncs every 30 s. The relay pins a replay session to
    // (peer, sync_id) and answers an identical request with the cached
    // response, so a second pass that reuses the first pass's id would
    // never see anything new (observed live on 2026-11-24: the cursor sat
    // at 775 for minutes while the relay held 786..791 for the route).
    let dir = tempfile::tempdir().unwrap();
    let (_ra, _rb, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;

    let _first = svc_b.send_message_r2(GROUP, b"first", &relays).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (summary, _events) = svc_a.resolve_gap(GROUP, &relays).await.unwrap();
    assert!(!summary.gaps_remaining, "first pass converges");

    let _second = svc_b.send_message_r2(GROUP, b"second", &relays).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (_summary, events) = svc_a.resolve_gap(GROUP, &relays).await.unwrap();

    let items = svc_a.core().timeline(GROUP).unwrap();
    assert!(items.iter().any(|i| i.body == b"second".to_vec()),
        "a message that arrived after an earlier sync pass must be pulled by the next one");
    assert!(events.iter().any(|e| matches!(
        e,
        ChatEvent::MessageNew { group_id: g, inbound: true, .. } if *g == GROUP
    )), "and reported as a new message");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resolve_gap_reports_a_purged_relay_whatever_its_position() {
    // Acceptance ④ (2026-11-24): a relay blocked on the desktop went
    // unscanned while the peer sent, then purged those messages by TTL. The
    // next sync pass must report the gap from that relay whether it is
    // first or last in the client's relay order — the re-check used to look
    // at the first relay's cursor only.
    let dir = tempfile::tempdir().unwrap();
    let (relay_a, _rb, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;
    let (_summary, _events) = svc_a.resolve_gap(GROUP, &relays).await.unwrap();
    let _seq = svc_b.send_message_r2(GROUP, b"purged-later", &relays).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    // What the relay's TTL maintenance does once the message expired.
    let mut store = ocn_store::RelayStore::open(&dir.path().join("relay-a.db")).unwrap();
    let purged = store.purge_expired(now_ms() + 3_600_000).unwrap();
    assert!(purged > 0, "the TTL purge must remove the unsynced message");
    drop(store);

    // Relay A last: the gap sits on the relay the re-check would skip.
    let mut order = relays.clone();
    order.sort_by_key(|info| info.peer_id == relay_a.peer_id());
    assert_eq!(order.last().unwrap().peer_id, relay_a.peer_id());

    let (summary, events) = svc_a.resolve_gap(GROUP, &order).await.unwrap();
    assert!(
        events.iter().any(|e| matches!(e, ChatEvent::GapDetected { group_id, .. } if *group_id == GROUP)),
        "a purged relay must report the gap regardless of its position: {events:?}"
    );
    assert!(summary.gaps_remaining);
    // The flag is one-shot: the next pass scans from the purged relay's
    // high watermark and reports the gap gone.
    let (summary, events) = svc_a.resolve_gap(GROUP, &order).await.unwrap();
    assert!(!events.iter().any(|e| matches!(e, ChatEvent::GapDetected { .. })));
    assert!(!summary.gaps_remaining);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resolve_gap_holds_cursor_when_replay_fails() {
    use ocn_client::store::ChatPendingInviteRow;

    let dir = tempfile::tempdir().unwrap();
    let (relay_a, _rb, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;
    let peers: Vec<PeerId> = relays.iter().map(|r| r.peer_id).collect();

    // A third identity (capability = write access) submits a well-framed
    // but MLS-undecodable Welcome-typed envelope on the GROUP route via
    // the public rebuild path — the relay accepts and caches it.
    let (mut svc_c, _) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![relay_a.addresses()[0].clone()], mdns: false },
        &dir.path().join("c.db"),
    )
    .await
    .unwrap();
    let _ = discover_until(svc_c.handle(), &peers).await;
    let group_route = svc_b.core().route_of_group(GROUP).unwrap();
    let b_ticket = svc_b.core_mut().group_route_ticket(GROUP).unwrap();
    let garbage = svc_b
        .core()
        .rebuild_welcome_envelope(
            &ChatPendingInviteRow {
                group_id: GROUP,
                invite_route_id: group_route,
                peer_user_id: [7u8; 32],
                mls_payload: vec![0xA5; 64],
                invite_ticket: prost::Message::encode_to_vec(&b_ticket),
                created_at_ms: now_ms(),
                sender_card: Vec::new(),
            },
            now_ms(),
        )
        .unwrap();
    for info in &relays {
        let response = svc_b.handle().submit(info.peer_id, &garbage).await.unwrap();
        assert_ne!(response.status, ocn_proto::v1::SubmitStatus::Rejected as i32);
    }

    // A goes quiet, B sends past the garbage; A resolves the gap.
    let _seq = svc_b.send_message_r2(GROUP, b"while-away", &relays).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (summary, _events) = svc_a.resolve_gap(GROUP, &relays).await.unwrap();
    // Non-convergence must be reported: the poison envelope holds the
    // cursor, so the caller (30s tick / gap button) sees the gap and
    // keeps retrying instead of a silent gaps_remaining: false.
    assert!(summary.gaps_remaining, "poison envelope must report a remaining gap");
    // The good message still landed via replay...
    let items = svc_a.core().timeline(GROUP).unwrap();
    assert!(items.iter().any(|i| i.body == b"while-away".to_vec()),
        "healthy envelope replayed despite the failed one");
    // ...but the cursor must NOT have advanced past the failed envelope:
    // apply_sync would have burned its dedup id for good (no chat row,
    // never again replayable). An absent cursor proves the skip.
    for relay in &relays {
        assert!(
            svc_a.core().store().get_cursor(&relay.public_key, &ROUTE).unwrap().is_none(),
            "cursor advanced past a failed replay"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resolve_gap_pages_beyond_one_hundred_messages() {
    let dir = tempfile::tempdir().unwrap();
    // One relay with the peer rate limit raised: 101 back-to-back submits
    // from B would be throttled at the default 20 msg/s.
    let mut cfg = relay_config([61; 32], vec![], &dir.path().join("relay.db"));
    cfg.limits.peer_rate_limit_msg_per_sec = 2_000;
    cfg.limits.route_rate_limit_msg_per_sec = 4_000;
    let relay = spawn_relay(cfg).await.unwrap();
    let addr = relay.addresses()[0].clone();
    let peer = relay.peer_id();
    let (mut svc_a, _) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![addr.clone()], mdns: false },
        &dir.path().join("a.db"),
    )
    .await
    .unwrap();
    let (mut svc_b, _) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![addr], mdns: false },
        &dir.path().join("b.db"),
    )
    .await
    .unwrap();
    let relays = discover_until(svc_a.handle(), &[peer]).await;
    let _ = discover_until(svc_b.handle(), &[peer]).await;
    // A takes the Welcome in with the behaviour before 2026-11-29 (ruling
    // P10); the Manual flows have their own handshake (Task 5 of the plan).
    svc_a.core_mut().set_invite_policy(InvitePolicy::Auto);
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;

    // 101 messages = more than one 100-message sync page.
    for i in 0..101u32 {
        let body = format!("bulk-{i:03}");
        svc_b.send_message_r2(GROUP, body.as_bytes(), &relays).await.unwrap();
    }
    let (summary, _events) = svc_a.resolve_gap(GROUP, &relays).await.unwrap();
    assert!(!summary.gaps_remaining, "full chain converged across pages");
    let items = svc_a.core().timeline(GROUP).unwrap();
    for i in 0..101u32 {
        let body = format!("bulk-{i:03}").into_bytes();
        assert!(items.iter().any(|it| it.body == body), "message {i} missing after paging");
    }
}

fn relay_config_fixed_port(secret: [u8; 32], path: &Path, port: u16) -> RelayConfig {
    RelayConfig {
        secret,
        listen: vec![format!("/ip4/127.0.0.1/udp/{port}/quic-v1").parse().unwrap()],
        bootstrap: vec![],
        limits: ResourceLimits::default(),
        store_path: path.to_path_buf(),
        scheduler: SchedulerConfig::default(),
        route_idle_timeout: Duration::from_secs(300),
        maintenance_tick: Duration::from_secs(30),
        discovery: ocn_relay::DiscoverySettings::default(),
        dead_peer: DeadPeerConfig::default(),
        blob: Default::default(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_restart_requires_resubscribe_before_push_returns() {
    let dir = tempfile::tempdir().unwrap();
    const PORT: u16 = 25_011;
    let mut addr: Multiaddr = format!("/ip4/127.0.0.1/udp/{PORT}/quic-v1").parse().unwrap();
    let relay =
        spawn_relay(relay_config_fixed_port([51; 32], &dir.path().join("relay.db"), PORT)).await.unwrap();
    let relay_peer = relay.peer_id();
    // The bootstrap address carries the peer id: an address without
    // `/p2p/` is dialled once at startup and never tracked for a redial,
    // so a relay that dies before a client's Identify exchange leaves
    // that client with no way back (the race this test hit under load).
    addr.push(libp2p::multiaddr::Protocol::P2p(relay_peer));

    let (mut svc_a, _) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![addr.clone()], mdns: false },
        &dir.path().join("a.db"),
    )
    .await
    .unwrap();
    let (mut svc_b, _) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![addr.clone()], mdns: false },
        &dir.path().join("b.db"),
    )
    .await
    .unwrap();
    let relays = discover_until(svc_a.handle(), &[relay_peer]).await;
    // A takes the Welcome in with the behaviour before 2026-11-29 (ruling
    // P10); the Manual flows have their own handshake (Task 5 of the plan).
    svc_a.core_mut().set_invite_policy(InvitePolicy::Auto);

    let card = svc_a.core_mut().legacy_identity_card(&["relay".into()]).unwrap();
    svc_a.subscribe_invite_route(&relays).await.unwrap();
    // The relay dies and comes back with the same key/port: in-memory
    // route state is gone, so push_peers is empty even after reconnect.
    // shutdown().await (not drop) so the UDP port is provably released
    // before the respawn binds it.
    relay.shutdown().await;
    let (_applied, _welcome, _t) = svc_b
        .core_mut()
        .add_contact_from_qr(&card.encode(), now_ms(), GROUP, ROUTE_KEY)
        .unwrap();
    let mut relay = None;
    let mut last_err = None;
    for _ in 0..30 {
        match spawn_relay(relay_config_fixed_port([51; 32], &dir.path().join("relay.db"), PORT)).await {
            Ok(r) => {
                relay = Some(r);
                break;
            }
            Err(e) => {
                // The UDP port release trails shutdown().await on macOS
                // (quinn endpoint teardown) and the db writer may also
                // lag — retry any error briefly rather than matching on
                // the (empty) Display of the boxed io error.
                last_err = Some(e);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    let relay = relay.unwrap_or_else(|| panic!("relay respawn never succeeded: {last_err:?}"));
    assert_eq!(relay.peer_id(), relay_peer);
    // Clients reconnect (discovery redials).
    discover_until(svc_a.handle(), &[relay_peer]).await;
    discover_until(svc_b.handle(), &[relay_peer]).await;

    // Resend WITHOUT re-subscribing: connection is up but the relay has
    // no push_peers for A — nothing arrives. This is the gap the 60s
    // keepalive exists to close.
    let sent = svc_b.resend_pending_invites(&relays).await.unwrap();
    assert_eq!(sent, 1);
    let events = svc_a.pump_once().await.unwrap();
    assert!(events.is_empty(), "no re-subscribe -> no push after relay restart");

    // What keepalive does after 60s (explicit here): re-subscribe, resend
    // (new message_id again), push arrives, A joins.
    svc_a.subscribe_invite_route(&relays).await.unwrap();
    svc_b.resend_pending_invites(&relays).await.unwrap();
    pump_until(&mut svc_a, |e| matches!(e, ChatEvent::ContactJoined { .. })).await;
}

// --- Inline media (V1.3 spec §4, §11) -------------------------------------

/// A minimal baseline JPEG claiming `width` x `height`, padded with zeros
/// after its EOI (the header-only checks never look there) to `total`
/// bytes. The same header `profile::fixtures::jpeg` builds, inlined
/// because that module is `cfg(test)` and not visible from here.
fn jpeg_padded(width: u16, height: u16, total: usize) -> Vec<u8> {
    let mut bytes = vec![
        0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, b'J', b'F', b'I', b'F', 0x00, 0x01, 0x01, 0x00, 0x00,
        0x01, 0x00, 0x01, 0x00, 0x00,
    ];
    // SOF0: length 17, precision 8, height, width, 3 components.
    bytes.extend_from_slice(&[0xFF, 0xC0, 0x00, 0x11, 0x08]);
    bytes.extend_from_slice(&height.to_be_bytes());
    bytes.extend_from_slice(&width.to_be_bytes());
    bytes.extend_from_slice(&[0x03, 0x01, 0x11, 0x00, 0x02, 0x11, 0x01, 0x03, 0x11, 0x01]);
    bytes.extend_from_slice(&[0xFF, 0xD9]);
    bytes.resize(total, 0);
    bytes
}

/// A lossless WebP of `width` x `height` (`profile::fixtures::webp_lossless`, inlined).
fn webp_lossless(width: u32, height: u32) -> Vec<u8> {
    let bits = (width - 1) | ((height - 1) << 14);
    let mut chunk = vec![0x2F];
    chunk.extend_from_slice(&bits.to_le_bytes());
    let mut bytes = b"RIFF".to_vec();
    bytes.extend_from_slice(&((8 + chunk.len()) as u32).to_le_bytes());
    bytes.extend_from_slice(b"WEBP");
    bytes.extend_from_slice(b"VP8L");
    bytes.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&chunk);
    bytes
}

/// An MP4 audio file whose first box is `ftyp`, padded to `total` bytes.
fn voice_of(total: usize, duration_ms: u32) -> ChatMedia {
    let mut data = b"\0\0\0\x18ftypM4A \0\0\0\0M4A mp42isom".to_vec();
    data.resize(total, 0x55);
    ChatMedia {
        kind: media_kind::VOICE,
        mime: "audio/mp4".into(),
        data,
        width: None,
        height: None,
        duration_ms: Some(duration_ms),
    }
}

/// Like `pump_until`, for the media round trip: a half-megabyte envelope
/// is sealed, submitted to two relays and pushed on, which on a loaded
/// machine takes longer than the forty rounds the text flows allow.
async fn pump_media_until(
    svc: &mut ChatService,
    mut pred: impl FnMut(&ChatEvent) -> bool,
) {
    for _ in 0..160 {
        let events = svc.pump_once().await.unwrap();
        if events.iter().any(&mut pred) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("media event not observed in time");
}

/// A 500 KB picture, a sticker and a voice note each travel A -> B through
/// two real relays (V1.3 spec §11): the picture goes R0 -> R4 with the
/// ack; B holds the very same bytes and the shape in its timeline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_picture_a_sticker_and_a_voice_note_travel_between_two_peers() {
    let dir = tempfile::tempdir().unwrap();
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;

    // The picture: 500 KiB, 1600 x 1200, at the size a phone camera
    // produces after the frontend's ladder.
    let picture = jpeg_padded(1600, 1200, 500 * 1024);
    let media = ChatMedia {
        kind: media_kind::IMAGE,
        mime: "image/jpeg".into(),
        data: picture.clone(),
        width: Some(1600),
        height: Some(1200),
        duration_ms: None,
    };
    let (seq, _events) = svc_a.send_media_r2(GROUP, media, &relays).await.unwrap();
    assert_eq!(
        svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        STATE_R2,
        "both relay receipts must land before the assert returns"
    );

    // B pumps: the bytes and the shape arrive. The auto "invite accepted"
    // notice is also an inbound row (kind 1, no media), so pick the row
    // that actually carries the picture.
    pump_media_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;
    let inbound = svc_b
        .core()
        .timeline(GROUP)
        .unwrap()
        .into_iter()
        .find(|item| {
            item.inbound && item.media.as_ref().is_some_and(|meta| meta.kind == media_kind::IMAGE)
        })
        .expect("the picture arrived");
    let meta = inbound.media.as_ref().expect("the inbound row carries its media");
    assert_eq!((meta.kind, meta.mime.as_str()), (media_kind::IMAGE, "image/jpeg"));
    assert_eq!((meta.width, meta.height), (Some(1600), Some(1200)));
    assert_eq!(inbound.body.len(), 0, "the bytes never ride the row's body");
    let (bytes, mime) = svc_b.core().media_data(inbound.local_seq).unwrap().unwrap();
    assert_eq!((bytes, mime.as_str()), (picture, "image/jpeg"));

    // A pumps: B's ack drives the row to R4.
    let message_id: [u8; 32] =
        svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap().message_id;
    pump_media_until(&mut svc_a, |e| {
        matches!(e, ChatEvent::AckCount { acks: 1, message_id: mid, .. } if *mid == message_id)
    })
    .await;
    let row = svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!(row.state, STATE_R4);
    assert_eq!(row.body.len(), 0);

    // A sticker: collected first, then sent from the library.
    let sticker_bytes = webp_lossless(128, 64);
    let (sticker_id, added) =
        svc_a.core_mut().sticker_add("image/webp", &sticker_bytes, 128, 64).unwrap();
    assert!(added, "a fresh library takes it");
    let (seq, _events) = svc_a.send_sticker_r2(GROUP, sticker_id, &relays).await.unwrap();
    let outbound = svc_a.core().timeline(GROUP).unwrap().into_iter().find(|item| item.local_seq == seq).unwrap();
    let meta = outbound.media.as_ref().expect("the sticker row carries its media");
    assert_eq!((meta.kind, meta.mime.as_str()), (media_kind::STICKER, "image/webp"));
    assert_eq!((meta.width, meta.height), (Some(128), Some(64)));
    pump_media_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;
    let sticker_row = svc_b
        .core()
        .timeline(GROUP)
        .unwrap()
        .into_iter()
        .filter(|item| item.inbound)
        .find(|item| item.media.as_ref().is_some_and(|meta| meta.kind == media_kind::STICKER))
        .expect("the sticker arrived");
    let (bytes, _) = svc_b.core().media_data(sticker_row.local_seq).unwrap().unwrap();
    assert_eq!(bytes, sticker_bytes, "the very same bytes, not re-encoded");

    // A voice note: 240 KiB, five seconds.
    let voice = voice_of(240 * 1024, 5_000);
    let (seq, _events) = svc_a.send_media_r2(GROUP, voice, &relays).await.unwrap();
    assert_eq!(
        svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        STATE_R2
    );
    pump_media_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;
    let voice_row = svc_b
        .core()
        .timeline(GROUP)
        .unwrap()
        .into_iter()
        .find(|item| item.media.as_ref().is_some_and(|meta| meta.kind == media_kind::VOICE))
        .expect("the voice note arrived");
    let meta = voice_row.media.as_ref().unwrap();
    assert_eq!((meta.mime.as_str(), meta.duration_ms), ("audio/mp4", Some(5_000)));
    assert_eq!((meta.width, meta.height), (None, None));
    let (bytes, _) = svc_b.core().media_data(voice_row.local_seq).unwrap().unwrap();
    assert_eq!(bytes.len(), 240 * 1024);

    // Nothing of this leaked into the text path: every media row has an empty body.
    for item in svc_b.core().timeline(GROUP).unwrap() {
        if item.media.is_some() {
            assert_eq!(item.body.len(), 0);
        }
    }
}

/// Stability batch spec §7.3 (★7): A knows only relay A and B only relay
/// B, so the picture can reach B over the gossipsub link between the
/// relays alone. The relays keep their anti-entropy far out: what arrives
/// within the wait arrived by push.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_picture_crosses_from_relay_to_relay_by_gossip() {
    let dir = tempfile::tempdir().unwrap();
    let slow = |secret: [u8; 32], bootstrap: Vec<Multiaddr>, path: &Path| {
        let mut config = relay_config(secret, bootstrap, path);
        config.scheduler.anti_entropy_interval_ms = 600_000;
        config
    };
    let relay_a = spawn_relay(slow([41; 32], vec![], &dir.path().join("relay-a.db")))
        .await
        .unwrap();
    let a_addr = relay_a.addresses()[0].clone();
    let relay_b = spawn_relay(slow(
        [42; 32],
        vec![a_addr.clone()],
        &dir.path().join("relay-b.db"),
    ))
    .await
    .unwrap();
    let b_addr = relay_b.addresses()[0].clone();
    let (ra, rb) = (relay_a.peer_id(), relay_b.peer_id());

    // A's client seeds from relay A only; B's from relay B only.
    let (mut svc_a, _) = ChatService::open(
        None,
        ClientConfig {
            secret: [0; 32],
            bootstrap: vec![a_addr],
            mdns: false,
        },
        &dir.path().join("client-a.db"),
    )
    .await
    .unwrap();
    let (mut svc_b, _) = ChatService::open(
        None,
        ClientConfig {
            secret: [0; 32],
            bootstrap: vec![b_addr],
            mdns: false,
        },
        &dir.path().join("client-b.db"),
    )
    .await
    .unwrap();
    // Discovery walks the shared DHT and finds BOTH relays; the topology
    // under test has A talk to relay A and B to relay B, so keep the one
    // each client is allowed to use.
    let relays_a: Vec<RelayInfo> = discover_until(svc_a.handle(), &[ra])
        .await
        .into_iter()
        .filter(|info| info.peer_id == ra)
        .collect();
    let relays_b: Vec<RelayInfo> = discover_until(svc_b.handle(), &[rb])
        .await
        .into_iter()
        .filter(|info| info.peer_id == rb)
        .collect();
    assert_eq!(relays_a[0].peer_id, ra);
    assert_eq!(relays_b[0].peer_id, rb);
    svc_a.core_mut().set_invite_policy(InvitePolicy::Auto);
    svc_b.core_mut().set_invite_policy(InvitePolicy::Auto);

    // The QR handshake over the relay-to-relay link: B submits the
    // Welcome on its relay only, A waits for it on its own.
    let card = svc_a
        .core_mut()
        .legacy_identity_card(&["relay-a".into(), "relay-b".into()])
        .unwrap();
    svc_a.subscribe_invite_route(&relays_a).await.unwrap();
    let (_applied, welcome, _targets) = svc_b
        .core_mut()
        .add_contact_from_qr(&card.encode(), now_ms(), GROUP, ROUTE_KEY)
        .unwrap();
    let response = svc_b.handle().submit(rb, &welcome).await.unwrap();
    assert_ne!(
        response.status,
        ocn_proto::v1::SubmitStatus::Rejected as i32,
        "welcome submit rejected"
    );
    pump_media_until(&mut svc_a, |e| matches!(e, ChatEvent::ContactJoined { .. })).await;
    svc_a.subscribe_push(GROUP, &relays_a).await.unwrap();
    svc_b.subscribe_push(GROUP, &relays_b).await.unwrap();

    // A picture just under the client's 512 KiB limit, sent to relay A.
    let media = ChatMedia {
        kind: media_kind::IMAGE,
        mime: "image/jpeg".into(),
        data: jpeg_padded(640, 480, 500 * 1024),
        width: Some(640),
        height: Some(480),
        duration_ms: None,
    };
    svc_a.send_media_r2(GROUP, media, &relays_a).await.unwrap();
    pump_media_until(&mut svc_b, |e| {
        matches!(e, ChatEvent::MessageNew { group_id, inbound: true, .. } if *group_id == GROUP)
    })
    .await;
    // B's timeline also holds the automatic "invite accepted" notice row
    // (inbound, kind 1, no media), so pick the row carrying the picture.
    let timeline = svc_b.core().timeline(GROUP).unwrap();
    assert_eq!(
        timeline
            .iter()
            .filter(|row| {
                row.inbound
                    && row
                        .media
                        .as_ref()
                        .is_some_and(|meta| meta.kind == media_kind::IMAGE)
            })
            .count(),
        1
    );

    drop((svc_a, svc_b));
    relay_a.shutdown().await;
    relay_b.shutdown().await;
}

/// Stability batch spec §5.2: the desktop's sync round pulls one relay
/// per job unit and finishes the conversation in another. Composed by
/// hand, the units deliver what one `resolve_gap` delivers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pull_unit_at_a_time_delivers_what_one_resolve_gap_delivers() {
    let dir = tempfile::tempdir().unwrap();
    let (_ra, _rb, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;
    let _seq = svc_b
        .send_message_r2(GROUP, b"one-relay-at-a-time", &relays)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let route = svc_a.core().route_of_group(GROUP).unwrap();
    let ticket = svc_a.core_mut().group_route_ticket(GROUP).unwrap();
    let mut merged = 0;
    let mut stalled = false;
    let mut events = Vec::new();
    for info in &relays {
        let pull = svc_a
            .pull_relay(GROUP, route, ticket.clone(), info)
            .await
            .unwrap();
        assert!(!pull.relay_failed, "both relays answer");
        merged += pull.merged;
        stalled |= pull.stalled;
        events.extend(pull.events);
    }
    let (summary, finish_events) = svc_a.finish_pull(route, &relays, merged, stalled).unwrap();
    assert!(!summary.gaps_remaining, "gap flag cleared after the merge");
    assert!(
        events.iter().chain(&finish_events).any(|e| matches!(
            e,
            ChatEvent::MessageNew { group_id: g, inbound: true, .. } if *g == GROUP
        )),
        "the merged message is reported once, by whichever unit replayed it"
    );
    let items = svc_a.core().timeline(GROUP).unwrap();
    assert!(items
        .iter()
        .any(|i| i.body == b"one-relay-at-a-time".to_vec()));
}

/// Spec §5.3 R3: a relay the sync request cannot reach fails its own
/// unit — nothing moved, no cursor — and the caller skips it for the
/// rest of the round. The round itself is not an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pull_unit_on_an_unreachable_relay_fails_without_touching_the_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (_ra, _rb, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;
    let route = svc_a.core().route_of_group(GROUP).unwrap();
    let ticket = svc_a.core_mut().group_route_ticket(GROUP).unwrap();
    // A peer id nobody has an address for: the dial fails at once.
    let dead = RelayInfo {
        peer_id: PeerId::random(),
        public_key: [9; 32],
        lan: false,
    };

    let pull = svc_a.pull_relay(GROUP, route, ticket, &dead).await.unwrap();
    assert!(
        pull.relay_failed,
        "the unit says which relay could not be synced"
    );
    assert_eq!((pull.merged, pull.stalled), (0, false));
    assert!(pull.events.is_empty());
    assert!(
        svc_a
            .core()
            .store()
            .get_cursor(&dead.public_key, &route)
            .unwrap()
            .is_none(),
        "no cursor for a relay that answered nothing"
    );
}

/// Ruling P1: one submit unit takes one envelope; with no relay to send
/// it to the envelope stays queued for a round that has one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_submit_unit_takes_one_envelope_and_takes_none_without_a_relay() {
    let dir = tempfile::tempdir().unwrap();
    let (_ra, _rb, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;
    // The profile push queues one envelope for the conversation.
    svc_a
        .core_mut()
        .set_own_profile(now_ms(), Some("Ada"), None)
        .unwrap();
    assert!(svc_a.has_pending_envelopes(), "the profile push is queued");

    assert!(
        !svc_a.submit_envelope(&[]).await.left,
        "no relay: the envelope is not taken"
    );
    assert!(svc_a.has_pending_envelopes(), "it is still queued");
    assert!(
        svc_a.submit_envelope(&relays).await.left,
        "a relay took it, so it left the queue"
    );
    assert!(!svc_a.has_pending_envelopes());
    assert!(
        !svc_a.submit_envelope(&relays).await.left,
        "nothing left to send"
    );
}

/// R3 for the submit unit: a relay whose submit errors is named in the
/// outcome, so the round asks it nothing more; one that answers is not.
/// Leaving the queue is still ruled P1: with nobody taking it and a
/// submit errored, the envelope stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_whose_submit_errors_is_named_and_one_that_answers_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let (_ra, _rb, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;
    // A peer id nobody has an address for: the dial fails at once.
    let dead = RelayInfo {
        peer_id: PeerId::random(),
        public_key: [9; 32],
        lan: false,
    };
    let live = relays[0].clone();

    // The profile push queues one envelope for the conversation.
    svc_a
        .core_mut()
        .set_own_profile(now_ms(), Some("Ada"), None)
        .unwrap();
    assert!(svc_a.has_pending_envelopes(), "the profile push is queued");

    let outcome = svc_a.submit_envelope(std::slice::from_ref(&dead)).await;
    assert!(
        !outcome.left,
        "nobody took it and a submit errored: the envelope stays queued"
    );
    assert_eq!(
        outcome.errored,
        vec![dead.peer_id],
        "the relay whose submit errored is named"
    );

    let outcome = svc_a.submit_envelope(&[dead.clone(), live.clone()]).await;
    assert!(outcome.left, "a relay took it, so it left the queue");
    assert_eq!(
        outcome.errored,
        vec![dead.peer_id],
        "the relay that answered is not named"
    );
    assert!(!svc_a.has_pending_envelopes());

    // The next push: only the relay that answers is asked.
    svc_a
        .core_mut()
        .set_own_profile(now_ms(), Some("Grace"), None)
        .unwrap();
    let outcome = svc_a.submit_envelope(&[live]).await;
    assert!(outcome.left, "the relay took it");
    assert!(outcome.errored.is_empty(), "an answer is not an error");
}
