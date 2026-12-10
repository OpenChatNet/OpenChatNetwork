//! Relay-layer victim isolation during a GROUP_CONTROL route transition
//! (Task 9, spec §5.1/§5.2 deployment form). Two relays are spawned with
//! programmatic config (no config.toml) and real clients connect.
//!
//! Frozen relay verification facts under test: subscribe validates the
//! ticket claims against the REQUESTED route (route_id + epoch_min + peer
//! binding), and submit validates the envelope body route_id against the
//! ticket. A victim holding only an OLD-route ticket is therefore rejected
//! at BOTH gates on the NEW route, while a retained member dual-tracks
//! both routes with two independent cursors and no cross-route leakage.

use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use libp2p::{Multiaddr, PeerId};
use ocn_client::{spawn as spawn_client, ClientConfig, ClientHandle, RelayInfo};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::derive_route;
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_proto::v1::{
    CacheSyncItem, CacheSyncRequest, GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole,
    MessageEnvelope, MessageEnvelopeBody, MessageType, ProtocolVersion, RouteSubscribeRequest,
    SubmitStatus,
};
use ocn_relay::{spawn as spawn_relay, DeadPeerConfig, RelayConfig, ResourceLimits, SchedulerConfig};

const HOUR_MS: u64 = 3_600_000;
const GROUP_ID: [u8; 32] = [0x42; 32];

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn loopback() -> Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

fn relay_config(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
) -> RelayConfig {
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

/// Epoch-window tickets bound to ONE route and ONE device peer.
fn ticket_for(
    admin: &RootIdentity,
    route: &ocn_core::route::RouteIds,
    device: &DeviceIdentity,
    epoch_min: u64,
) -> GroupAdmissionTicket {
    issue_ticket(
        admin,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route.route_id.to_vec(),
            member_user_id: vec![3; 32],
            member_device_id: device.public_key().to_vec(),
            member_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
            member_device_public_key: device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: now_ms() - 60_000,
            expires_at_ms: now_ms() + HOUR_MS,
            epoch_min,
            epoch_max: epoch_min + 100,
            permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
            issuer_user_id: Vec::new(),
            issuer_public_key: Vec::new(),
            route_salt: route.route_salt.to_vec(),
        },
    )
}

fn envelope_from(
    device: &DeviceIdentity,
    route_id: [u8; 32],
    payload: &[u8],
    ticket: GroupAdmissionTicket,
) -> MessageEnvelope {
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route_id.to_vec(),
        sender_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
        sender_device_id: device.public_key().to_vec(),
        epoch: 3,
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: now_ms(),
        ttl_seconds: 600,
        mls_payload: payload.to_vec(),
        sender_card: Vec::new(),
    };
    build_envelope(device, &body, ticket)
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

fn subscribe_request(
    route_id: [u8; 32],
    ticket: GroupAdmissionTicket,
) -> RouteSubscribeRequest {
    RouteSubscribeRequest {
        route_id: route_id.to_vec(),
        ticket: Some(ticket),
        enable_realtime_push: false,
    }
}

fn sync_request(
    route_id: [u8; 32],
    after: u64,
    ticket: GroupAdmissionTicket,
) -> CacheSyncRequest {
    // The replay-session key is (peer, sync_id) and the session pins the
    // route — each route needs its own sync_id (independent cursors).
    let mut sync_id = route_id[..16].to_vec();
    sync_id.push(after as u8);
    sync_id.resize(16, 0);
    CacheSyncRequest {
        route_id: route_id.to_vec(),
        after_local_sequence: after,
        max_messages: 100,
        max_bytes: 1 << 20,
        high_watermark: 0,
        sync_id,
        admission_ticket: Some(ticket),
        ..Default::default()
    }
}

fn item_ids(items: &[CacheSyncItem]) -> Vec<Vec<u8>> {
    items
        .iter()
        .map(|item| item.envelope.as_ref().expect("item envelope").message_id.clone())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn victim_is_rejected_at_both_relay_gates() {
    let dir = tempfile::tempdir().unwrap();
    let store = |name: &str| dir.path().join(format!("{name}.db"));

    let relay_a = spawn_relay(relay_config([21; 32], vec![], &store("relay-a")))
        .await
        .unwrap();
    let a_addr = relay_a.addresses()[0].clone();
    let relay_b = spawn_relay(relay_config([22; 32], vec![a_addr.clone()], &store("relay-b")))
        .await
        .unwrap();
    let (a, b) = (relay_a.peer_id(), relay_b.peer_id());

    // A client's libp2p identity is its device key: config secret = device
    // secret, so the ticket's peer binding names the connecting peer.
    let retained = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a_addr.clone()], mdns: false })
        .await
        .unwrap();
    let victim = spawn_client(ClientConfig { secret: [6; 32], bootstrap: vec![a_addr], mdns: false })
        .await
        .unwrap();
    discover_until(&retained, &[a, b]).await;
    discover_until(&victim, &[a, b]).await;

    let admin = RootIdentity::from_secret([1; 32]);
    let route_old = derive_route(&GROUP_ID, &[1u8; 32], &admin.public_key());
    let route_new = derive_route(&GROUP_ID, &[2u8; 32], &admin.public_key());
    let retained_dev = DeviceIdentity::from_secret([5; 32]);
    let victim_dev = DeviceIdentity::from_secret([6; 32]);

    // Post-removal epoch (E+1): retained members get NEW-route tickets,
    // the victim is left holding its pre-removal OLD-route ticket only.
    let retained_new = ticket_for(&admin, &route_new, &retained_dev, 1);
    let retained_old = ticket_for(&admin, &route_old, &retained_dev, 1);
    let victim_old = ticket_for(&admin, &route_old, &victim_dev, 1);

    // --- Gate 1: subscribe. Retained accepts on BOTH relays; the victim's
    // old-route ticket does not satisfy the requested NEW route.
    for relay in [a, b] {
        let response = retained
            .subscribe(relay, subscribe_request(route_new.route_id, retained_new.clone()))
            .await
            .unwrap();
        assert!(response.accepted, "retained subscribe on {relay} must accept");
    }
    for relay in [a, b] {
        let response = victim
            .subscribe(relay, subscribe_request(route_new.route_id, victim_old.clone()))
            .await
            .unwrap();
        assert!(!response.accepted, "victim must be rejected subscribing the NEW route on {relay}");
    }

    // --- Gate 2: submit. Retained's envelope (new route, new ticket) is
    // accepted on both relays (R2 semantics); the victim's envelope names
    // the new route but carries the old ticket — rejected at both gates.
    let new_env = envelope_from(&retained_dev, route_new.route_id, b"new-route", retained_new.clone());
    for relay in [a, b] {
        let outcome = retained.submit(relay, &new_env).await.unwrap();
        assert_ne!(
            outcome.status,
            SubmitStatus::Rejected as i32,
            "retained submit on {relay} rejected: {outcome:?}"
        );
    }
    let forged_env = envelope_from(&victim_dev, route_new.route_id, b"victim", victim_old.clone());
    for relay in [a, b] {
        let outcome = victim.submit(relay, &forged_env).await.unwrap();
        assert_eq!(
            outcome.status,
            SubmitStatus::Rejected as i32,
            "victim submit on {relay} must be rejected: {outcome:?}"
        );
    }

    // --- Dual track: the retained member also subscribes the OLD route
    // (60 s read-only harvest window) and syncs both routes — two
    // independent cursors, no cross-route leakage of the transition.
    for relay in [a, b] {
        let response = retained
            .subscribe(relay, subscribe_request(route_old.route_id, retained_old.clone()))
            .await
            .unwrap();
        assert!(response.accepted, "dual-track old-route subscribe on {relay}");
    }
    let old_env = envelope_from(&retained_dev, route_old.route_id, b"old-route", retained_old.clone());
    for relay in [a, b] {
        let outcome = retained.submit(relay, &old_env).await.unwrap();
        assert_ne!(outcome.status, SubmitStatus::Rejected as i32);
    }

    // Route cursors are independent: each route's sync returns exactly its
    // own message and nothing from the other route.
    let response = retained.sync(a, sync_request(route_new.route_id, 0, retained_new.clone())).await.unwrap();
    assert_eq!(item_ids(&response.items), vec![new_env.message_id.clone()]);
    let response = retained.sync(a, sync_request(route_old.route_id, 0, retained_old.clone())).await.unwrap();
    assert!(response.error.is_none(), "old-route sync error: {:?}", response.error);
    assert_eq!(item_ids(&response.items), vec![old_env.message_id.clone()]);
    // The second relay converges via anti-entropy; both cursors see the
    // same per-route content there.
    let response = retained.sync(b, sync_request(route_new.route_id, 0, retained_new.clone())).await.unwrap();
    assert_eq!(item_ids(&response.items), vec![new_env.message_id.clone()]);
    let response = retained.sync(b, sync_request(route_old.route_id, 0, retained_old.clone())).await.unwrap();
    assert_eq!(item_ids(&response.items), vec![old_env.message_id.clone()]);

    // The victim cannot even READ the new route: its sync on route_new is
    // unauthorized (never subscribed), while the old route stays readable
    // up to the switch deadline.
    let response = victim.sync(a, sync_request(route_new.route_id, 0, victim_old.clone())).await.unwrap();
    assert!(
        response.items.is_empty() || response.error.is_some(),
        "victim must not read the NEW route: {response:?}"
    );

    relay_a.shutdown().await;
    relay_b.shutdown().await;
}
