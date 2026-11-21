//! Dual-relay DM end-to-end over ChatService: real spawned relays and real
//! clients (harness copied from ocn-client's mls_route_transition_relay.rs).
//! Exercises the full M5.1 loop: QR contact -> welcome -> push delivery ->
//! send_message_r2 (R0->R2 via two receipts) -> auto-ack -> R4, plus the
//! partial-submit hold at R1 and relay RTT measurement.

use std::path::Path;
use std::time::Duration;

use libp2p::{Multiaddr, PeerId};
use ocn_chat::chat::{ChatEvent, ChatService};
use ocn_chat::state::{STATE_R1, STATE_R2, STATE_R4};
use ocn_client::{ClientConfig, ClientHandle, RelayInfo};
use ocn_relay::{spawn as spawn_relay, RelayConfig, ResourceLimits, SchedulerConfig};

const GROUP: [u8; 32] = [0x42; 32];
const ROUTE: [u8; 32] = [0x43; 32];
const ROUTE_KEY: [u8; 32] = [0x44; 32];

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
    let (svc_a, _mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![a_addr.clone()] },
        &dir.join("client-a.db"),
    )
    .await
    .unwrap();
    let (svc_b, _mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![a_addr] },
        &dir.join("client-b.db"),
    )
    .await
    .unwrap();
    let relays = discover_until(svc_a.handle(), &[ra, rb]).await;
    let _ = discover_until(svc_b.handle(), &[ra, rb]).await;
    (relay_a, relay_b, svc_a, svc_b, relays)
}

/// Run the QR handshake: A shows a card naming both relays, B scans,
/// subscribes for push, and the welcome reaches A over the face-to-face
/// channel (A cannot subscribe to a route it only learns from this very
/// welcome). Both sides end subscribed with push enabled.
async fn qr_handshake(svc_a: &mut ChatService, svc_b: &mut ChatService, relays: &[RelayInfo]) {
    let card = svc_a
        .core_mut()
        .identity_card(&["relay-a".into(), "relay-b".into()])
        .unwrap();
    let (_event, welcome, _targets) = svc_b
        .core_mut()
        .add_contact_from_qr(&card.encode(), now_ms(), ROUTE, GROUP, ROUTE_KEY)
        .unwrap();
    svc_b.subscribe_push(GROUP, relays).await.unwrap();
    // The welcome also rides the relays (cached for later sync by anyone
    // holding a ticket for the route) — the relay submit gate must accept
    // it; delivery to A is still out-of-band.
    for info in relays {
        let response = svc_b.handle().submit(info.peer_id, &welcome).await.unwrap();
        assert_ne!(
            response.status,
            ocn_proto::v1::SubmitStatus::Rejected as i32,
            "welcome submit rejected on {}: {response:?}",
            info.peer_id
        );
    }
    svc_a.core_mut().receive_envelope(&welcome).unwrap();
    svc_a.subscribe_push(GROUP, relays).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dm_e2e_r0_to_r4_with_auto_ack() {
    let dir = tempfile::tempdir().unwrap();
    // Keep the relay handles alive: dropping them shuts the relays down.
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;

    // A's message: R0 -> R2 via two independent relay receipts.
    let seq = svc_a.send_message_r2(GROUP, b"hi", &relays).await.unwrap();
    assert_eq!(
        svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        STATE_R2,
        "both receipts must land before the assert returns"
    );

    // B pumps: inbound message persisted, auto-ack queued and submitted.
    pump_until(&mut svc_b, |e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })).await;

    // A pumps: the ack drives the outbound row to R4 with exactly one ack.
    let events = pump_until(&mut svc_a, |e| matches!(e, ChatEvent::AckCount { acks: 1, .. })).await;
    let _ = events;
    let row = svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap();
    assert_eq!(row.state, STATE_R4);
    let message_id: [u8; 32] = row.message_id.as_slice().try_into().unwrap();
    assert_eq!(svc_a.core().store().chat_count_acks(message_id).unwrap(), 1);
    // B's conversation flag cleared by A's first inbound activity.
    let conv = svc_b.core().store().chat_get_conversation(GROUP).unwrap().unwrap();
    assert!(!conv.pending_peer);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partial_submit_holds_r1() {
    let dir = tempfile::tempdir().unwrap();
    // Keep the relay handles alive: dropping them shuts the relays down.
    let (_relay_a, _relay_b, mut svc_a, mut svc_b, relays) = dm_world(dir.path()).await;
    qr_handshake(&mut svc_a, &mut svc_b, &relays).await;

    // Relay A answers; relay "B" is a peer that does not exist. The state
    // must hold at R1 — never regress, never falsely reach R2.
    let bogus = RelayInfo { peer_id: PeerId::random(), public_key: [9; 32] };
    let seq = svc_a.send_message_r2(GROUP, b"partial", &[relays[0].clone(), bogus]).await.unwrap();
    assert_eq!(
        svc_a.core().store().chat_get_outbound(seq).unwrap().unwrap().state,
        STATE_R1,
        "one receipt holds R1; the failed second submit must not roll it back"
    );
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
        ClientConfig { secret: [0; 32], bootstrap: vec![addr] },
        &dir.path().join("client.db"),
    )
    .await
    .unwrap();
    let relays = discover_until(svc.handle(), &[relay.peer_id()]).await;
    let rtt = svc.measure_rtt(relays[0].peer_id).await.unwrap();
    assert!(rtt > 0 && rtt < 10_000, "rtt {rtt} out of sane range");
}
