//! M3.5.6 shared test harness (docs/10 §3.1): all helpers live in
//! tests/common/; new L2/L3 test files do `mod common; use common::*;`.
//! Existing test files are unchanged.

// Inherent shape of a shared harness: each test binary uses only a subset of
// the helpers, and dead_code reports never-used per binary (the same helper is
// live code in another binary) — targeted exemption.
#![allow(dead_code)]

pub mod stub;

use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use libp2p::{Multiaddr, PeerId};
use ocn_client::{ClientConfig, ClientHandle};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::{derive_route, derive_route_salt, RouteIds};
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope,
    MessageEnvelopeBody, MessageType, ProtocolVersion, RouteSubscribeRequest, SubmitStatus,
};
use ocn_relay::{DeadPeerConfig, RelayConfig, RelayHandle, ResourceLimits, SchedulerConfig, SchedulerMetrics};

pub const HOUR_MS: u64 = 3_600_000;
pub const ADMIN_SEED: [u8; 32] = [1; 32];
pub const ROUTE_SEED: [u8; 32] = [0x42; 32];
pub const ROUTE_KEY: [u8; 32] = [0x24; 32];

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

pub fn loopback() -> Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

/// Loopback address with a fixed port: after a restart the PeerId stays the
/// same but a random port would change, and the client side has no public
/// address-refresh API — tests that need the client to dial the "post-restart
/// relay" directly use a fixed port to keep the old address valid.
pub fn loopback_port(port: u16) -> Multiaddr {
    format!("/ip4/127.0.0.1/udp/{port}/quic-v1").parse().unwrap()
}

/// Relay startup with backlog retry: the previous instance's UDP port may not
/// be fully released yet. `build` rebuilds the config on each attempt
/// (RelayConfig is not Clone).
pub async fn spawn_relay_retry(mut build: impl FnMut() -> RelayConfig) -> RelayHandle {
    for _ in 0..40 {
        match ocn_relay::spawn(build()).await {
            Ok(handle) => return handle,
            Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
    panic!("relay failed to bind after 40 attempts (port conflict?)");
}

pub fn test_route_ids() -> RouteIds {
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    derive_route(&ROUTE_SEED, &ROUTE_KEY, &admin.public_key())
}

pub fn test_route() -> [u8; 32] {
    test_route_ids().route_id
}

pub fn ticket_with_salt(
    admin: &RootIdentity,
    route: &[u8; 32],
    salt: &[u8; 32],
    device: &DeviceIdentity,
) -> GroupAdmissionTicket {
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
            route_salt: salt.to_vec(),
        },
    )
}

pub fn ticket(admin: &RootIdentity, route: &[u8; 32], device: &DeviceIdentity) -> GroupAdmissionTicket {
    let salt = derive_route_salt(&ROUTE_SEED, &ROUTE_KEY);
    ticket_with_salt(admin, route, &salt, device)
}

pub fn envelope(
    admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &[u8; 32],
    payload: &[u8],
) -> MessageEnvelope {
    envelope_with_ticket(admin, device, route, payload, 600, ticket(admin, route, device))
}

/// Ticket-preserving envelope builder (M3.6.3): reuses one ticket across
/// messages (ticket-cache tests) and allows a short TTL (purge tests).
pub fn envelope_with_ticket(
    // Unused: the ticket is passed in pre-issued; kept for signature parity
    // with `envelope` so callers read the same way.
    _admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &[u8; 32],
    payload: &[u8],
    ttl_seconds: u32,
    ticket: GroupAdmissionTicket,
) -> MessageEnvelope {
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route.to_vec(),
        sender_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
        sender_device_id: vec![4; 32],
        epoch: 1,
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: now_ms(),
        ttl_seconds,
        mls_payload: payload.to_vec(),
        sender_card: Vec::new(),
    };
    build_envelope(device, &body, ticket)
}

/// Accelerated clock (docs/10 §3.2): only cadence parameters are shrunk;
/// structural caps and semantic windows (pending 1024/8, active 16/2,
/// sync_window 600s, etc.) all keep the `Default` production values —
/// sync_window is a look-back window (how old a message may still be
/// backfilled); shrinking it silently excludes messages outside the window and
/// is not an accelerable cadence parameter.
pub fn fast_scheduler() -> SchedulerConfig {
    SchedulerConfig {
        anti_entropy_interval_ms: 200,
        fresh_after_success_ms: 1_000,
        backoff_base_ms: 100,
        backoff_cap_ms: 500,
        backoff_giveup: 4,
        subscribe_debounce_ms: 50,
        not_ready_backoff_ms: 100,
        invalid_cursor_cooldown_ms: 500,
        giveup_cooldown_ms: 500,
        unauthorized_cooldown_ms: 500,
        peer_idle_evict_ms: 1_000,
        peer_cleanup_interval_ms: 300,
        ..SchedulerConfig::default()
    }
}

pub fn relay_config(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
    scheduler: SchedulerConfig,
) -> RelayConfig {
    RelayConfig {
        secret,
        listen: vec![loopback()],
        bootstrap,
        limits: ResourceLimits::default(),
        store_path: path.to_path_buf(),
        scheduler,
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
        discovery: ocn_relay::DiscoverySettings::default(),
        dead_peer: DeadPeerConfig::default(),
        blob: Default::default(),
    }
}

/// Override hook for tests that need non-default listen/bootstrap/timeout
/// shapes without hand-copying the struct literal (M3.6.4 spec §5.2: new
/// RelayConfig fields must not break 20+ test sites again).
pub fn relay_config_with(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
    scheduler: SchedulerConfig,
    tune: impl FnOnce(&mut RelayConfig),
) -> RelayConfig {
    let mut config = relay_config(secret, bootstrap, path, scheduler);
    tune(&mut config);
    config
}

/// M3.6.4: the docs/10 matrix tests drive 40-400-message submit bursts that
/// the production 20 msg/s peer rate bucket (OCN_3006) rate-limits. Burst
/// volume is not what those tests measure — lift both rate gates on the
/// burst-receiving relay; everything else stays at production defaults.
/// Rate limiting itself is covered by tests/overload_protection.rs.
pub fn burst_config(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
) -> RelayConfig {
    relay_config_with(secret, bootstrap, path, fast_scheduler(), |config| {
        config.limits.peer_rate_limit_msg_per_sec = u32::MAX / 2;
        config.limits.route_rate_limit_msg_per_sec = u32::MAX / 2;
    })
}

pub fn count_rows(path: &Path, table: &str) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row.get(0)).unwrap()
}

// (Historical note) There used to be a weak `sequence_is_contiguous` check
// (COUNT == MAX-MIN+1); after the Task 3 ruling it was fully replaced by
// `assert_same_messages`: `INSERT OR IGNORE` + AUTOINCREMENT burns sequence
// numbers when a duplicate page is replayed, so a sequence gap does not imply
// a missing message.

/// Message completeness criterion (docs/10 §9 "zero skips, zero duplicates"):
/// the message_id sets of the two databases are exactly equal. local_sequence
/// is a local auto-increment ordinal and burns numbers on duplicate replays;
/// it is not evidence of completeness.
pub fn assert_same_messages(authority: &Path, replica: &Path) {
    let load = |path: &Path| -> Vec<Vec<u8>> {
        let conn = rusqlite::Connection::open(path).unwrap();
        let mut stmt = conn.prepare("SELECT message_id FROM messages").unwrap();
        let mut ids: Vec<Vec<u8>> = stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        ids.sort();
        ids
    };
    let expected = load(authority);
    let actual = load(replica);
    assert_eq!(actual.len(), expected.len(), "message count mismatch (skips or duplicates)");
    for (i, (e, a)) in expected.iter().zip(actual.iter()).enumerate() {
        assert_eq!(e, a, "message_id mismatch at sorted position {i}: skip/duplicate");
    }
}

/// Holds an exclusive write lock on a SQLite database (docs/10 §4 "SQLite
/// write failure" injection). In WAL mode `BEGIN IMMEDIATE` takes the write
/// lock immediately: readers are unaffected, and the StoreWriter writes of the
/// relay under test will block for the full busy_timeout (5000ms) and then
/// fail with SQLITE_BUSY. Rollback on Drop releases it.
pub struct WriteLock {
    _conn: rusqlite::Connection,
}

impl WriteLock {
    pub fn acquire(path: &Path) -> Self {
        // The relay under test's own writes racing the injected lock grab: a
        // BEGIN IMMEDIATE with busy_timeout=0 hitting an in-flight write goes
        // BUSY immediately. Acquire with retry (once taken the semantics are
        // unchanged: hold IMMEDIATE continuously until the Drop rolls back).
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let conn = rusqlite::Connection::open(path).unwrap();
            conn.busy_timeout(Duration::ZERO).unwrap();
            match conn.execute_batch("BEGIN IMMEDIATE;") {
                Ok(()) => return WriteLock { _conn: conn },
                Err(rusqlite::Error::SqliteFailure(e, _))
                    if e.code == rusqlite::ErrorCode::DatabaseBusy =>
                {
                    assert!(Instant::now() < deadline, "WriteLock never acquired");
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(e) => panic!("WriteLock acquire failed: {e}"),
            }
        }
    }
}

pub async fn wait_for(description: &str, timeout: Duration, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("condition not met within {timeout:?}: {description}");
}

/// `anti_entropy_stats` is async — the synchronous predicate `wait_for` cannot
/// reach the result, so metrics polling uses its own async loop.
pub async fn wait_for_metrics<F: FnMut(&SchedulerMetrics) -> bool>(
    relay: &RelayHandle,
    mut predicate: F,
) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if let Ok(metrics) = relay.anti_entropy_stats().await {
            if predicate(&metrics) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("scheduler metrics condition not met within 30s");
}

pub async fn wait_for_client_peer(client: &ClientHandle, peer: PeerId) {
    // deadline 60s: discover_relays does serial RPCs per KAD provider (each
    // dead provider waits out the full 10s request timeout); under high machine
    // load 20s was occasionally not enough (reproduced at load > 20 in
    // practice); the green path is unaffected, only the panic moment is pushed
    // later.
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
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
    panic!("client could not reach relay {peer}");
}

pub async fn shutdown_all(relays: Vec<RelayHandle>) {
    for relay in relays {
        relay.shutdown().await;
    }
}

/// The client submits one message to the relay (submit is direct, not via gossip).
pub async fn submit_to(
    client: &ClientHandle,
    relay: PeerId,
    admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &[u8; 32],
    payload: &[u8],
) {
    let env = envelope(admin, device, route, payload);
    let outcome = client.submit(relay, &env).await.unwrap();
    assert_ne!(outcome.status, SubmitStatus::Rejected as i32);
}

/// The client subscribes to the route on the relay (triggers requester
/// eligibility, M3.5.4 §4). Transport-layer errors (e.g. a QUIC dial
/// DialFailure to a restarted relay under high load) retry with a deadline;
/// once a response arrives, assert accepted immediately (protocol rejections
/// are not retried). After a failed attempt the relay is made reachable
/// again first — discovery lists it and the handshake is accepted — so the
/// next attempt rides a connection that just carried a request. A hardening
/// decided on 2026-12-10, not the fix of a pinned cause.
pub async fn subscribe_on(
    client: &ClientHandle,
    relay: PeerId,
    admin: &RootIdentity,
    route: &[u8; 32],
    device: &DeviceIdentity,
) {
    let request = RouteSubscribeRequest {
        route_id: route.to_vec(),
        ticket: Some(ticket(admin, route, device)),
        enable_realtime_push: false,
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut last: Option<ocn_client::ClientError> = None;
    loop {
        match client.subscribe(relay, request.clone()).await {
            Ok(response) => {
                assert!(response.accepted, "subscription must be accepted");
                return;
            }
            Err(err) if Instant::now() < deadline => {
                last = Some(err);
                wait_for_client_peer(client, relay).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(err) => panic!("subscribe never succeeded: {err} (before that: {last:?})"),
        }
    }
}

pub fn spawn_client_at(secret: [u8; 32], bootstrap: Vec<Multiaddr>) -> ClientConfig {
    ClientConfig { secret, bootstrap, mdns: false }
}
