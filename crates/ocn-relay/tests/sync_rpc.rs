use std::time::{SystemTime, UNIX_EPOCH};

use libp2p::Multiaddr;
use ocn_client::{spawn as spawn_client, ClientConfig};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::derive_route;
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_proto::v1::{
    CacheSyncRequest, GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelopeBody,
    MessageType, ProtocolVersion,
};
use ocn_relay::{spawn as spawn_relay, RelayConfig, SchedulerConfig};
use prost::Message;

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

fn ticket(admin: &RootIdentity, route: &[u8; 32], device: &DeviceIdentity) -> GroupAdmissionTicket {
    let peer = peer_id_from_ed25519(&device.public_key()).unwrap();
    issue_ticket(admin, GroupAdmissionTicketClaims {
        ticket_version: 1,
        route_id: route.to_vec(),
        member_user_id: vec![3; 32],
        member_device_id: vec![4; 32],
        member_peer_id: peer.to_bytes(),
        member_device_public_key: device.public_key().to_vec(),
        role: GroupRole::Member as i32,
        valid_from_ms: now_ms() - 60_000,
        expires_at_ms: now_ms() + 3_600_000,
        epoch_min: 0,
        epoch_max: 10,
        permissions: vec!["submit".into(), "sync".into()],
        issuer_user_id: vec![],
        issuer_public_key: vec![],
    })
}

fn envelope(device: &DeviceIdentity, admin: &RootIdentity, route: &[u8; 32], payload: &[u8]) -> ocn_proto::v1::MessageEnvelope {
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route.to_vec(),
        sender_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
        sender_device_id: vec![4; 32],
        epoch: 1,
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: now_ms(),
        ttl_seconds: 600,
        mls_payload: payload.to_vec(),
    };
    build_envelope(device, &body, ticket(admin, route, device))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sync_rpc_uses_fixed_high_watermark_and_filters_expired_messages() {
    let dir = tempfile::tempdir().unwrap();
    let relay = spawn_relay(RelayConfig {
        secret: [61; 32],
        listen: vec!["/ip4/127.0.0.1/udp/0/quic-v1".parse::<Multiaddr>().unwrap()],
        bootstrap: vec![],
        store_path: dir.path().join("relay.db"),
        scheduler: SchedulerConfig::default(),
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
    }).await.unwrap();
    let addr = relay.addresses()[0].clone();
    let client = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![addr] }).await.unwrap();
    let peer = relay.peer_id();
    let device = DeviceIdentity::from_secret([5; 32]);
    let admin = RootIdentity::from_secret([1; 32]);
    let route = derive_route(&[0x42; 32], &[0x24; 32]);

    let mut handshaken = false;
    for _ in 0..50 {
        if let Ok(response) = client.handshake(peer).await {
            if response.accepted {
                handshaken = true;
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(handshaken);
    let first = envelope(&device, &admin, &route.route_id, b"first");
    assert!(client.submit(peer, &first).await.unwrap().receipt.is_some());

    let first_sync = client.sync(peer, CacheSyncRequest {
        route_id: route.route_id.to_vec(),
        after_local_sequence: 0,
        max_messages: 100,
        max_bytes: 1_048_576,
        admission_ticket: first.admission_ticket.clone(),
        high_watermark: 0,
        sync_id: vec![9; 16],
        wanted_message_ids: vec![],
        window_start_ms: 0,
        window_end_ms: 0,
    }).await.unwrap();
    assert!(first_sync.error.is_none());
    assert_eq!(first_sync.items.len(), 1);
    assert_eq!(first_sync.next_scan_sequence, first_sync.high_watermark);
    assert!(first_sync.sync_complete);

    let replayed = client.sync(peer, CacheSyncRequest {
        route_id: route.route_id.to_vec(),
        after_local_sequence: 0,
        max_messages: 100,
        max_bytes: 1_048_576,
        admission_ticket: first.admission_ticket.clone(),
        high_watermark: 0,
        sync_id: vec![9; 16],
        wanted_message_ids: vec![],
        window_start_ms: 0,
        window_end_ms: 0,
    }).await.unwrap();
    assert_eq!(replayed.encode_to_vec(), first_sync.encode_to_vec());

    let changed = client.sync(peer, CacheSyncRequest {
        route_id: route.route_id.to_vec(),
        after_local_sequence: 0,
        max_messages: 100,
        max_bytes: 512,
        admission_ticket: first.admission_ticket.clone(),
        high_watermark: 0,
        sync_id: vec![9; 16],
        wanted_message_ids: vec![],
        window_start_ms: 0,
        window_end_ms: 0,
    }).await.unwrap();
    assert_eq!(changed.error.unwrap().code, 4004);

    let second = envelope(&device, &admin, &route.route_id, b"second");
    assert!(client.submit(peer, &second).await.unwrap().receipt.is_some());
    let replayed_after_new = client.sync(peer, CacheSyncRequest {
        route_id: route.route_id.to_vec(),
        after_local_sequence: 0,
        max_messages: 100,
        max_bytes: 1_048_576,
        admission_ticket: first.admission_ticket.clone(),
        high_watermark: 0,
        sync_id: vec![9; 16],
        wanted_message_ids: vec![],
        window_start_ms: 0,
        window_end_ms: 0,
    }).await.unwrap();
    assert_eq!(replayed_after_new.encode_to_vec(), first_sync.encode_to_vec());

    let continuation = client.sync(peer, CacheSyncRequest {
        route_id: route.route_id.to_vec(),
        after_local_sequence: first_sync.next_scan_sequence,
        max_messages: 100,
        max_bytes: 1_048_576,
        admission_ticket: second.admission_ticket.clone(),
        high_watermark: first_sync.high_watermark,
        sync_id: vec![9; 16],
        wanted_message_ids: vec![],
        window_start_ms: 0,
        window_end_ms: 0,
    }).await.unwrap();
    assert!(continuation.error.is_none());
    assert!(continuation.items.is_empty());
    assert!(continuation.sync_complete);

    let rollback = client.sync(peer, CacheSyncRequest {
        route_id: route.route_id.to_vec(),
        after_local_sequence: 0,
        max_messages: 100,
        max_bytes: 1_048_576,
        admission_ticket: second.admission_ticket.clone(),
        high_watermark: first_sync.high_watermark,
        sync_id: vec![9; 16],
        wanted_message_ids: vec![],
        window_start_ms: 0,
        window_end_ms: 0,
    }).await.unwrap();
    assert_eq!(rollback.error.unwrap().code, 4004);

    let reset = client.sync(peer, CacheSyncRequest {
        route_id: route.route_id.to_vec(),
        after_local_sequence: 0,
        max_messages: 100,
        max_bytes: 1_048_576,
        admission_ticket: second.admission_ticket.clone(),
        high_watermark: 0,
        sync_id: vec![9; 16],
        wanted_message_ids: vec![],
        window_start_ms: 0,
        window_end_ms: 0,
    }).await.unwrap();
    assert_eq!(reset.error.unwrap().code, 4004);

    let invalid = client.sync(peer, CacheSyncRequest {
        route_id: route.route_id.to_vec(),
        after_local_sequence: 0,
        max_messages: 100,
        max_bytes: 1_048_576,
        admission_ticket: second.admission_ticket,
        high_watermark: first_sync.high_watermark + 100,
        sync_id: vec![8; 16],
        wanted_message_ids: vec![],
        window_start_ms: 0,
        window_end_ms: 0,
    }).await.unwrap();
    assert_eq!(invalid.error.unwrap().code, 4004);

    relay.shutdown().await;
}
