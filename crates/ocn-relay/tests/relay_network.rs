use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use libp2p::{Multiaddr, PeerId};
use ocn_client::{spawn as spawn_client, ClientConfig, ClientHandle, RelayInfo};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::redact::fingerprint;
use ocn_core::relay::UNKNOWN_SEQUENCE;
use ocn_core::route::{derive_route, RouteIds};
use ocn_core::ticket::issue_ticket;
use prost::Message;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope, MessageEnvelopeBody,
    MessageType, ProtocolVersion, RouteSubscribeRequest, SubmitStatus,
};
use ocn_net::peer_id_from_ed25519;
use ocn_relay::{spawn as spawn_relay, RelayConfig, RelayHandle, SchedulerConfig};

const HOUR_MS: u64 = 3_600_000;

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

fn loopback() -> Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

fn ticket(admin: &RootIdentity, route: &RouteIds, member: &DeviceIdentity) -> GroupAdmissionTicket {
    issue_ticket(
        admin,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route.route_id.to_vec(),
            member_user_id: vec![3; 32],
            member_device_id: vec![4; 32],
            member_peer_id: peer_id_from_ed25519(&member.public_key()).unwrap().to_bytes(),
            member_device_public_key: member.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: now_ms() - 60_000,
            expires_at_ms: now_ms() + HOUR_MS,
            epoch_min: 0,
            epoch_max: 100,
            permissions: vec!["submit".into(), "sync".into()],
            issuer_user_id: Vec::new(),
            issuer_public_key: Vec::new(),
        },
    )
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

fn info_for(relays: &[RelayInfo], peer: PeerId) -> RelayInfo {
    relays.iter().find(|r| r.peer_id == peer).cloned().expect("relay discovered")
}

fn directory_contains(dir: &Path, needle: &[u8]) -> bool {
    std::fs::read_dir(dir).unwrap().any(|entry| {
        let bytes = std::fs::read(entry.unwrap().path()).unwrap();
        bytes.windows(needle.len()).any(|window| window == needle)
    })
}

async fn shutdown_all(relays: Vec<RelayHandle>) {
    for relay in relays {
        relay.shutdown().await;
    }
}

#[derive(Clone, Default)]
struct LogCapture(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for LogCapture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogCapture {
    type Writer = LogCapture;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r2_submission_reaches_bob_through_three_relays() {
    let logs = LogCapture::default();
    // Our crates are audited at TRACE. libp2p stays at WARN: its identify module logs full peer
    // info (including public keys) at TRACE, which is outside this project's logging.
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_ansi(false)
        .with_env_filter(tracing_subscriber::EnvFilter::new(
            "warn,ocn_relay=trace,ocn_client=trace,ocn_store=trace,ocn_net=trace,ocn_core=trace",
        ))
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let dir = tempfile::tempdir().unwrap();
    let store = |name: &str| dir.path().join(format!("{name}.db"));

    let relay_a = spawn_relay(RelayConfig {
        secret: [21; 32],
        listen: vec![loopback()],
        bootstrap: vec![],
        store_path: store("relay-a"),
        scheduler: SchedulerConfig::default(),
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
    })
    .await
    .unwrap();
    let a_addr = relay_a.addresses()[0].clone();

    let relay_b = spawn_relay(RelayConfig {
        secret: [22; 32],
        listen: vec![loopback()],
        bootstrap: vec![a_addr.clone()],
        store_path: store("relay-b"),
        scheduler: SchedulerConfig::default(),
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
    })
    .await
    .unwrap();

    // Relay C has no public listener: it only dials out to A, and listens on loopback for local clients.
    let relay_c = spawn_relay(RelayConfig {
        secret: [23; 32],
        listen: vec![loopback()],
        bootstrap: vec![a_addr.clone()],
        store_path: store("relay-c"),
        scheduler: SchedulerConfig::default(),
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
    })
    .await
    .unwrap();

    let (a, b, c) = (relay_a.peer_id(), relay_b.peer_id(), relay_c.peer_id());

    // A client's libp2p identity is its device key, so the device's PeerID is the connection peer.
    let alice = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a_addr.clone()] })
        .await
        .unwrap();
    let mut bob = spawn_client(ClientConfig { secret: [6; 32], bootstrap: vec![a_addr] })
        .await
        .unwrap();

    let admin = RootIdentity::from_secret([1; 32]);
    let group_id = [0x42; 32];
    let route = derive_route(&group_id, &[0x24; 32]);
    let alice_device = DeviceIdentity::from_secret([5; 32]);
    let bob_device = DeviceIdentity::from_secret([6; 32]);

    let alice_view = discover_until(&alice, &[a, b, c]).await;
    discover_until(&bob, &[a, b, c]).await;
    let relay_a_info = info_for(&alice_view, a);
    let relay_b_info = info_for(&alice_view, b);

    let handshake = alice.handshake(a).await.unwrap();
    assert!(handshake.accepted);
    assert_eq!(handshake.peer_id, a.to_bytes());

    for relay in [a, b] {
        let response = alice
            .subscribe(
                relay,
                RouteSubscribeRequest {
                    route_id: route.route_id.to_vec(),
                    ticket: Some(ticket(&admin, &route, &alice_device)),
                    enable_realtime_push: false,
                },
            )
            .await
            .unwrap();
        assert!(response.accepted);
    }
    let bob_sub = bob
        .subscribe(
            c,
            RouteSubscribeRequest {
                route_id: route.route_id.to_vec(),
                ticket: Some(ticket(&admin, &route, &bob_device)),
                enable_realtime_push: true,
            },
        )
        .await
        .unwrap();
    assert!(bob_sub.accepted);

    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route.route_id.to_vec(),
        sender_peer_id: alice.peer_id().to_bytes(),
        sender_device_id: vec![4; 32],
        epoch: 3,
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: now_ms(),
        ttl_seconds: 600,
        mls_payload: b"mls-ciphertext-only".to_vec(),
    };
    let envelope: MessageEnvelope = build_envelope(&alice_device, &body, ticket(&admin, &route, &alice_device));

    let started = Instant::now();
    let outcome = alice
        .submit_r2(&[relay_a_info.clone(), relay_b_info.clone()], &envelope)
        .await
        .unwrap();
    let r2_elapsed = started.elapsed();
    println!("R2 confirmed in {r2_elapsed:?}");
    assert_eq!(outcome.message_id.to_vec(), envelope.message_id);
    assert_eq!(outcome.relay_ids.len(), 2);
    assert_ne!(outcome.relay_ids[0], outcome.relay_ids[1]);

    let pushed = tokio::time::timeout(Duration::from_secs(30), bob.recv_push())
        .await
        .expect("bob did not receive the message in time")
        .expect("push channel closed");
    assert_eq!(pushed.message_id, envelope.message_id);
    assert_eq!(pushed.body_bytes, envelope.body_bytes);
    assert_eq!(pushed.signature, envelope.signature);

    let duplicate = alice.submit(a, &envelope).await.unwrap();
    assert_eq!(duplicate.status, SubmitStatus::Duplicate as i32);
    let original_seq = duplicate.receipt.as_ref().unwrap().body_bytes.clone();
    let again = alice.submit(a, &envelope).await.unwrap();
    assert_eq!(again.receipt.as_ref().unwrap().body_bytes, original_seq, "duplicates must repeat the original receipt body");
    let body = ocn_proto::v1::RelayReceiptBody::decode(original_seq.as_slice()).unwrap();
    assert_ne!(body.local_sequence, UNKNOWN_SEQUENCE, "duplicate must report the real sequence");

    assert!(!directory_contains(dir.path(), &group_id), "GroupID must never be persisted by a relay");
    assert!(directory_contains(dir.path(), &route.route_id), "sanity: RouteID is what relays index on");

    let captured = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(captured.contains("message persisted"), "sanity: relays log their work");
    assert!(captured.contains(&fingerprint(&route.route_id)), "logs use short fingerprints");
    let sensitive: [(&str, Vec<u8>); 6] = [
        ("GroupID", group_id.to_vec()),
        ("GroupRouteKey", vec![0x24; 32]),
        ("RouteID", route.route_id.to_vec()),
        ("Alice device key", alice_device.public_key().to_vec()),
        ("Alice signature", envelope.signature.clone()),
        ("relay node secret", vec![21; 32]),
    ];
    for (name, bytes) in &sensitive {
        assert!(!captured.contains(&hex::encode(bytes)), "{name} leaked into logs");
    }
    assert!(!captured.contains("mls-ciphertext-only"), "MLS payload leaked into logs");

    shutdown_all(vec![relay_a, relay_b, relay_c]).await;
}
