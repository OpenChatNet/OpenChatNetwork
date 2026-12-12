//! Fixtures of the chat tests: a rate-limited relay world and the codes it answers with.
use super::*;

// ---- A send no relay took (acceptance 2026-11-28) ----

pub(super) fn invalid_code() -> u32 {
    ocn_core::OcnError::InvalidTicket.code()
}

pub(super) fn expired_code() -> u32 {
    ocn_core::OcnError::TicketExpired.code()
}

// ---- The 3006 arm on the wire (stability batch, `submit_one_envelope`) ----
//
// `ClientHandle::submit` is a real RPC with nothing to stub, so the
// stub here is the relay itself: a spawned `ocn-relay` node whose
// per-peer bucket holds one message per second — the same harness
// shape the relay-path integration tests use (relay_e2e's `dm_world`
// and `qr_handshake`, kept small).

pub(super) const RATE_LIMITED_DM: [u8; 32] = [0x42; 32];

pub(super) const RATE_LIMITED_DM_ROUTE_KEY: [u8; 32] = [0x44; 32];

pub(super) fn relay_loopback() -> libp2p::Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

/// One relay with its own per-peer submit rate; the handle is kept by
/// the caller — dropping it shuts the relay down.
pub(super) async fn spawn_limited_relay(
    secret: [u8; 32],
    peer_rate_per_sec: u32,
    bootstrap: Vec<libp2p::Multiaddr>,
    path: &Path,
) -> ocn_relay::RelayHandle {
    ocn_relay::spawn(ocn_relay::RelayConfig {
        secret,
        listen: vec![relay_loopback()],
        bootstrap,
        limits: ocn_relay::ResourceLimits {
            peer_rate_limit_msg_per_sec: peer_rate_per_sec,
            ..Default::default()
        },
        store_path: path.to_path_buf(),
        scheduler: ocn_relay::SchedulerConfig::default(),
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
        discovery: ocn_relay::DiscoverySettings::default(),
        dead_peer: ocn_relay::DeadPeerConfig::default(),
        blob: Default::default(),
    })
    .await
    .expect("relay")
}

/// Two relays (the second bootstrapped from the first) and the two
/// sides of a DM over them, both having completed discovery. The
/// first relay runs the tight peer rate so a submit from either
/// client draws its `3006` once the handshake has spent the token.
pub(super) async fn rate_limited_world(
    dir: &Path,
) -> (
    ocn_relay::RelayHandle,
    ocn_relay::RelayHandle,
    ChatService,
    ChatService,
    Vec<RelayInfo>,
) {
    let relay_a = spawn_limited_relay([31; 32], 1, vec![], &dir.join("relay-a.db")).await;
    let a_addr = relay_a.addresses()[0].clone();
    let relay_b = spawn_limited_relay([32; 32], 20, vec![a_addr.clone()], &dir.join("relay-b.db")).await;
    let (ra, rb) = (relay_a.peer_id(), relay_b.peer_id());
    let (mut svc_a, _mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![a_addr.clone()], mdns: false },
        &dir.join("client-a.db"),
    )
    .await
    .expect("client a");
    let (mut svc_b, _mnemonic) = ChatService::open(
        None,
        ClientConfig { secret: [0; 32], bootstrap: vec![a_addr], mdns: false },
        &dir.join("client-b.db"),
    )
    .await
    .expect("client b");
    let relays = rate_limited_discover(svc_a.handle(), &[ra, rb]).await;
    let _ = rate_limited_discover(svc_b.handle(), &[ra, rb]).await;
    svc_a.core_mut().set_invite_policy(crate::InvitePolicy::Auto);
    svc_b.core_mut().set_invite_policy(crate::InvitePolicy::Auto);
    (relay_a, relay_b, svc_a, svc_b, relays)
}

pub(super) async fn rate_limited_discover(client: &ClientHandle, expected: &[libp2p::PeerId]) -> Vec<RelayInfo> {
    for _ in 0..60 {
        let found = client.discover_relays().await.expect("discovery");
        if expected.iter().all(|p| found.iter().any(|r| &r.peer_id == p)) {
            return found;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    panic!("discovery did not find all expected relays");
}

/// The QR handshake closed-loop, small enough for these two tests: A
/// pre-subscribes its invite route, B scans and submits the Welcome
/// there (which also teaches both relays the DM route), and A joins
/// from the relay push.
pub(super) async fn rate_limited_handshake(svc_a: &mut ChatService, svc_b: &mut ChatService, relays: &[RelayInfo]) {
    let card = svc_a
        .core_mut()
        .legacy_identity_card(&["relay-a".into(), "relay-b".into()])
        .expect("card");
    svc_a.subscribe_invite_route(relays).await.expect("invite route");
    let (_applied, welcome, _targets) = svc_b
        .core_mut()
        .add_contact_from_qr(&card.encode(), now_ms(), RATE_LIMITED_DM, RATE_LIMITED_DM_ROUTE_KEY)
        .expect("contact");
    svc_b.subscribe_push(RATE_LIMITED_DM, relays).await.expect("push");
    for info in relays {
        let response = svc_b.handle().submit(info.peer_id, &welcome).await.expect("submit");
        assert_ne!(
            response.status,
            SubmitStatus::Rejected as i32,
            "welcome submit rejected on {}: {response:?}",
            info.peer_id
        );
    }
    for _ in 0..40 {
        let events = svc_a.pump_once().await.expect("pump");
        if events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    svc_a.subscribe_push(RATE_LIMITED_DM, relays).await.expect("push");
}

/// Spend the relay's per-peer bucket for this client until a submit
/// comes back with the `3006`: the bucket is provably dry, so the
/// submit right after — milliseconds later, while a one-per-second
/// refill cannot have gathered a whole token — is a `3006` too.
/// Fresh bodies keep the relay's dedup out of the way.
pub(super) async fn drain_peer_bucket(svc: &mut ChatService, relay: libp2p::PeerId) {
    for n in 0..20 {
        let (_seq, envelope, _t) = svc
            .core_mut()
            .send_message(RATE_LIMITED_DM, format!("drain the bucket {n}").as_bytes())
            .expect("send");
        let response = svc.handle().submit(relay, &envelope).await.expect("submit");
        if rate_limited(&response) {
            return;
        }
        assert_ne!(
            response.status,
            SubmitStatus::Rejected as i32,
            "unexpected refusal while draining: {response:?}"
        );
    }
    panic!("the relay never said 3006: the bucket never ran dry");
}
