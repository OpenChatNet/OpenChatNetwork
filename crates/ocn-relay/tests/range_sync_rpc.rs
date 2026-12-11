use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use libp2p::PeerId;
use ocn_client::{spawn as spawn_client, ClientConfig, ClientHandle};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::derive_route;
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_net::protocol::RANGE_SYNC_FEATURE;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope, MessageEnvelopeBody,
    MessageType, ProtocolVersion, RelayRangeSyncRequest, RouteSubscribeRequest,
};
#[path = "common/mod.rs"]
mod common;

use common::relay_config;
use ocn_relay::{spawn as spawn_relay, RelayHandle, SchedulerConfig};
use prost::Message;

const HOUR_MS: u64 = 3_600_000;
const ROUTE_SEED: [u8; 32] = [0x42; 32];
const ROUTE_KEY: [u8; 32] = [0x24; 32];

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

fn ticket(admin: &RootIdentity, route: &[u8; 32], device: &DeviceIdentity) -> GroupAdmissionTicket {
    issue_ticket(
        admin,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route.to_vec(),
            member_user_id: vec![3; 32],
            member_device_id: vec![4; 32],
            member_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
            member_device_public_key: device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: now_ms() - 60_000,
            expires_at_ms: now_ms() + HOUR_MS,
            epoch_min: 0,
            epoch_max: 100,
            permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
            issuer_user_id: Vec::new(),
            issuer_public_key: Vec::new(),
            route_salt: ocn_core::route::derive_route_salt(&ROUTE_SEED, &ROUTE_KEY).to_vec(),
        },
    )
}

fn envelope(
    admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &[u8; 32],
    payload: &[u8],
) -> MessageEnvelope {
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
        sender_card: Vec::new(),
    };
    build_envelope(device, &body, ticket(admin, route, device))
}

fn request(route: &[u8; 32], sync_id: &[u8]) -> RelayRangeSyncRequest {
    RelayRangeSyncRequest {
        route_id: route.to_vec(),
        window_start_ms: 0,
        // Deliberately not u64::MAX: rusqlite binds this as an i64.
        window_end_ms: now_ms() + 600_000,
        known_message_ids: Vec::new(),
        after_local_sequence: 0,
        high_watermark: 0,
        max_messages: 100,
        max_bytes: 1_048_576,
        sync_id: sync_id.to_vec(),
        want_summary: false,
    }
}

fn count_messages(path: &Path) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0)).unwrap()
}

async fn wait_for_link(relay: &RelayHandle) {
    for _ in 0..100 {
        if relay.connected_peers() > 0 {
            // Let the connection settle before the first request-response RPC.
            tokio::time::sleep(Duration::from_millis(100)).await;
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("relays never established a connection");
}

async fn handshake_relays(requester: &RelayHandle, responder: PeerId) {
    for _ in 0..100 {
        if let Ok(response) = requester.handshake_peer(responder).await {
            if response.accepted
                && response.common_features.iter().any(|f| f == RANGE_SYNC_FEATURE)
            {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("relay-to-relay handshake with ocn.range-sync-v1 failed");
}

async fn wait_for_client_peer(client: &ClientHandle, peer: PeerId) {
    for _ in 0..100 {
        let discovered = client.discover_relays().await.unwrap_or_default();
        if discovered.iter().any(|relay| relay.peer_id == peer) {
            if let Ok(response) = client.handshake(peer).await {
                if response.accepted {
                    return;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("client could not reach the responder relay");
}

async fn shutdown_all(relays: Vec<RelayHandle>) {
    for relay in relays {
        relay.shutdown().await;
    }
}

/// `/ocn/range-sync/1.0.0` is Relay-only; unauthenticated callers get 2002
/// (responder-side coverage in `pipeline::tests::
/// range_sync_authorization_requires_relay_role_and_capability`), malformed
/// fields get 1002/4006; bad cursors get 4004. Since M3.5.4 the scheduler
/// auto-handshakes connected relay peers, so a connected relay pair is always
/// authenticated by the time an RPC is issued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_sync_rpc_requires_authenticated_relay_and_maps_errors() {
    let dir = tempfile::tempdir().unwrap();
    let a = spawn_relay(relay_config([41; 32], vec![], &dir.path().join("a.db"), SchedulerConfig::default()))
    .await
    .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b = spawn_relay(relay_config([42; 32], vec![a_addr], &dir.path().join("b.db"), SchedulerConfig::default()))
    .await
    .unwrap();
    let b_peer = b.peer_id();
    wait_for_link(&a).await;
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY, &RootIdentity::from_secret([1; 32]).public_key()).route_id;

    // 1. M3.5.4: the anti-entropy scheduler handshakes connected relay peers
    //    automatically (docs/08 trigger source 1), so the M3.5.3 "connected but
    //    un-handshaken -> 2002" window no longer exists at integration level.
    //    The explicit handshake below makes the authorized state deterministic.
    handshake_relays(&a, b_peer).await;
    let authed = a.range_sync(b_peer, request(&route, b"auth")).await.unwrap();
    assert!(authed.error.is_none());
    assert_eq!(authed.sync_id, b"auth");

    // 2. Bad RouteID -> 1002, too many known IDs -> 4006 (requester shape checks).
    let mut bad_route = request(&route, b"1002");
    bad_route.route_id = vec![7; 31];
    let bad = a.range_sync(b_peer, bad_route).await.unwrap();
    assert_eq!(bad.error.as_ref().unwrap().code, 1002);
    assert_eq!(bad.sync_id, b"1002");
    let mut too_many = request(&route, b"4006");
    too_many.known_message_ids = vec![vec![1; 32]; 257];
    let too_many = a.range_sync(b_peer, too_many).await.unwrap();
    assert_eq!(too_many.error.as_ref().unwrap().code, 4006);

    // 3. H above the responder's snapshot -> 4004 (responder cursor check).
    let mut ahead = request(&route, b"cursor");
    ahead.high_watermark = u64::MAX;
    let response = a.range_sync(b_peer, ahead).await.unwrap();
    assert_eq!(response.error.as_ref().unwrap().code, 4004);

    // 4. The first H=0 request opens a fixed snapshot. An exact retry of the
    //    same page replays the cached response bytes (M3.5.5 fingerprint hit
    //    takes precedence over the H=0 reset guard — a byte-identical request
    //    is a retry, not a reset); a *different* H=0 request on the same
    //    sync_id is still a rejected snapshot reset.
    let first = a.range_sync(b_peer, request(&route, b"snapshot")).await.unwrap();
    assert!(first.error.is_none());
    assert_eq!(first.high_watermark, 0);
    assert!(first.sync_complete);
    let replayed = a.range_sync(b_peer, request(&route, b"snapshot")).await.unwrap();
    assert!(replayed.error.is_none());
    assert_eq!(replayed.high_watermark, first.high_watermark);
    let mut reset = request(&route, b"snapshot");
    reset.after_local_sequence = 1;
    let reset = a.range_sync(b_peer, reset).await.unwrap();
    assert_eq!(reset.error.as_ref().unwrap().code, 4004);

    shutdown_all(vec![a, b]).await;
}

/// End-to-end backfill: B owns three messages, A owns none. A pages through
/// B's fixed-H snapshot and persists every Envelope through StoreWriter;
/// repeating the request must be idempotent and must not re-publish anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_sync_rpc_backfills_through_store_writer_without_republishing() {
    // B gives up republishing after about 5 s (ten tries half a second
    // apart) and A joins the topic at 5.5 s. Under load a late retry can
    // land after the join, and A then legitimately holds B's messages by
    // gossip, not by Range Sync: that run proves nothing. Such a run is
    // thrown away and started over on fresh stores; three in a row fails.
    let mut notes = Vec::new();
    for attempt in 1..=3 {
        let dir = tempfile::tempdir().unwrap();
        match backfill_scenario(dir.path()).await {
            Ok(()) => return,
            Err(note) => notes.push(format!("attempt {attempt}: {note}")),
        }
    }
    panic!("B's publishing pre-populated the requester in every run: {}", notes.join(" | "));
}

/// One run of the backfill scenario. `Err(note)` says the run was void —
/// the requester was filled by B's own publishing before the first page
/// — not that an assertion failed.
async fn backfill_scenario(dir: &Path) -> Result<(), String> {
    let a_path = dir.join("a.db");
    let b_path = dir.join("b.db");
    let a = spawn_relay(relay_config([51; 32], vec![], &a_path, SchedulerConfig::default()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b = spawn_relay(relay_config([52; 32], vec![a_addr.clone()], &b_path, SchedulerConfig::default()))
        .await
        .unwrap();
    let b_peer = b.peer_id();
    let mut client = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a_addr], mdns: false })
        .await
        .unwrap();

    let admin = RootIdentity::from_secret([1; 32]);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY, &RootIdentity::from_secret([1; 32]).public_key()).route_id;

    wait_for_client_peer(&client, b_peer).await;
    let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    let messages: Vec<MessageEnvelope> = payloads
        .iter()
        .map(|payload| envelope(&admin, &device, &route, payload))
        .collect();
    for message in &messages {
        let submitted = client.submit(b_peer, message).await.unwrap();
        assert!(submitted.receipt.is_some(), "responder must own the message before backfill");
    }
    assert_eq!(count_messages(&b_path), 3);
    // A never subscribed to this Route's GossipSub topic, so nothing leaked in
    // before Range Sync. This makes the backfill assertion meaningful.
    assert_eq!(count_messages(&a_path), 0, "gossip must not pre-populate the requester");

    // B's publishes initially fail with InsufficientPeers and are retried for
    // ~5s. Let those retries finish before A joins the topic, otherwise a
    // GossipSub delivery (not Range Sync) would pre-populate A and generate a
    // Client Push, making the "no Push from backfill" assertion meaningless.
    tokio::time::sleep(Duration::from_millis(5_500)).await;
    let subscribed = client
        .subscribe(
            a.peer_id(),
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(&admin, &route, &device)),
                enable_realtime_push: true,
            },
        )
        .await
        .unwrap();
    assert!(subscribed.accepted);
    // Cover two GossipSub heartbeats: if B had cached the publishes,
    // IHAVE/IWANT would replay them here.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let early = count_messages(&a_path);
    if early != 0 {
        shutdown_all(vec![a, b]).await;
        return Err(format!("{early} of B's messages reached A right after it joined the topic"));
    }

    handshake_relays(&a, b_peer).await;
    // The handshake took a while under load: look once more, right before
    // the first page is asked for.
    let late = count_messages(&a_path);
    if late != 0 {
        shutdown_all(vec![a, b]).await;
        return Err(format!("{late} of B's messages reached A before the first page"));
    }

    // Page 1: max_messages = 2 over a fixed H.
    let mut page1 = request(&route, b"pages");
    page1.max_messages = 2;
    let first = a.range_sync(b_peer, page1).await.unwrap();
    assert!(first.error.is_none());
    assert!(
        first.missing_envelopes.len() == 2,
        "page 1 must ask for two: missing={} returned={} has_more={} next_scan_sequence={} a_rows={}",
        first.missing_envelopes.len(),
        first.returned_messages,
        first.has_more,
        first.next_scan_sequence,
        count_messages(&a_path)
    );
    assert_eq!(first.returned_messages, 2);
    assert_eq!(
        first.returned_bytes as u64,
        messages[0].encoded_len() as u64 + messages[1].encoded_len() as u64
    );
    assert_eq!(first.high_watermark, 3);
    assert_eq!(first.next_scan_sequence, 2);
    assert!(first.has_more);
    assert!(!first.sync_complete);
    assert_eq!(first.sync_id, b"pages");

    // Page 2 must start with exactly the row that triggered the page limit.
    let mut page2 = request(&route, b"pages");
    page2.max_messages = 2;
    page2.high_watermark = first.high_watermark;
    page2.after_local_sequence = first.next_scan_sequence;
    let second = a.range_sync(b_peer, page2).await.unwrap();
    assert!(second.error.is_none());
    assert_eq!(second.missing_envelopes.len(), 1);
    assert_eq!(second.missing_envelopes[0].message_id, messages[2].message_id);
    assert_eq!(second.next_scan_sequence, 3);
    assert!(second.sync_complete);

    // range_sync() returns only after every StoreWriter insert completed.
    assert_eq!(count_messages(&a_path), 3, "all three envelopes must be durably backfilled");
    assert_eq!(count_messages(&b_path), 3, "backfill must not echo messages back to B");

    // Repeat the same page with a fresh sync_id: every MessageID is a Duplicate.
    let repeated = a.range_sync(b_peer, request(&route, b"repeat")).await.unwrap();
    assert_eq!(repeated.returned_messages, 3);
    assert_eq!(count_messages(&a_path), 3, "duplicates must not create rows");
    assert_eq!(count_messages(&b_path), 3, "duplicates must not be re-gossiped");

    // known_message_ids filtering (including duplicate IDs in the request).
    let mut known = request(&route, b"known");
    known.known_message_ids = vec![messages[0].message_id.clone(), messages[0].message_id.clone()];
    let filtered = a.range_sync(b_peer, known).await.unwrap();
    assert_eq!(filtered.returned_messages, 2);
    assert_eq!(filtered.missing_envelopes[0].message_id, messages[1].message_id);

    // A single message that cannot fit max_bytes is a Store-level 4006, not
    // an empty page that the requester would retry forever.
    let mut tiny = request(&route, b"tiny");
    tiny.max_bytes = 32;
    let too_small = a.range_sync(b_peer, tiny).await.unwrap();
    assert_eq!(too_small.error.as_ref().unwrap().code, 4006);

    // Backfill is local-only: no Client Push was produced on A.
    assert!(
        tokio::time::timeout(Duration::from_millis(250), client.recv_push()).await.is_err(),
        "a Range Sync backfill must not generate Client Push"
    );

    shutdown_all(vec![a, b]).await;
    Ok(())
}

/// M3.5.5: a successful page lands the requester-side breakpoint row in the
/// same SQLite transaction as the page messages (docs/09 §2.2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_sync_page_persists_requester_breakpoint() {
    let dir = tempfile::tempdir().unwrap();
    let a_path = dir.path().join("a.db");
    let b_path = dir.path().join("b.db");
    let a = spawn_relay(relay_config([61; 32], vec![], &a_path.clone(), SchedulerConfig::default()))
    .await
    .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b = spawn_relay(relay_config([62; 32], vec![a_addr.clone()], &b_path.clone(), SchedulerConfig::default()))
    .await
    .unwrap();
    let b_peer = b.peer_id();
    // Client secret must match the envelope device identity, otherwise the
    // responder rejects the submit with OCN_1005 (sender_peer_id mismatch).
    let client = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a_addr], mdns: false })
        .await
        .unwrap();

    let admin = RootIdentity::from_secret([1; 32]);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY, &RootIdentity::from_secret([1; 32]).public_key()).route_id;
    handshake_relays(&a, b_peer).await;
    wait_for_client_peer(&client, b_peer).await;

    // Seed B with 3 messages so that the first page with max_messages=2 has
    // has_more and !sync_complete (on an empty db the first page's
    // sync_complete=true would delete the breakpoint row on the spot).
    for payload in [&b"delta"[..], &b"echo"[..], &b"foxtrot"[..]] {
        let submitted = client.submit(b_peer, &envelope(&admin, &device, &route, payload)).await.unwrap();
        assert!(submitted.receipt.is_some());
    }

    // 16-byte sync_id (docs/09 §2.3): the breakpoint row stores it verbatim.
    let sync_id: &[u8; 16] = b"bpsync-breakpt01";
    let mut page = request(&route, sync_id);
    page.max_messages = 2;
    let first = a.range_sync(b_peer, page).await.unwrap();
    assert!(first.error.is_none() && !first.sync_complete);

    // Requester breakpoint row: peer = b, H/next taken from the response
    // (docs/09 §2.2).
    // (u64::MAX cannot be bound as an i64 by rusqlite, so the current time
    // works — a row just written is necessarily inside the TTL window and will
    // not be filtered.)
    let store = ocn_store::RelayStore::open(&a_path).unwrap();
    let rows = store.load_range_sync_breakpoints(now_ms()).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].peer_id, b_peer.to_bytes());
    assert_eq!(rows[0].route_id, route);
    assert_eq!(rows[0].sync_id.as_slice(), sync_id.as_slice());
    assert_eq!(rows[0].high_watermark, first.high_watermark);
    assert_eq!(rows[0].next_scan_sequence, first.next_scan_sequence);
    shutdown_all(vec![a, b]).await;
}
