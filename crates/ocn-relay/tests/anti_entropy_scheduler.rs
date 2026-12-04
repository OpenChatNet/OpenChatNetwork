//! M3.5.4 integration acceptance (docs/08 §13 scenarios A–D, M + end-to-end
//! completion).
//!
//! All scenarios observe only two endpoints: the SQLite row count
//! (`count_messages`) and the `anti_entropy_stats` metrics — the test side
//! no longer calls `range_sync` by hand.

use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use libp2p::PeerId;
use ocn_client::{spawn as spawn_client, ClientConfig, ClientHandle};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::derive_route;
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope,
    MessageEnvelopeBody, MessageType, ProtocolVersion, RouteSubscribeRequest,
};
#[path = "common/mod.rs"]
mod common;

use common::relay_config;
use ocn_relay::{spawn as spawn_relay, RelayHandle, SchedulerConfig, SchedulerMetrics};

const HOUR_MS: u64 = 3_600_000;
const ROUTE_SEED: [u8; 32] = [0x42; 32];
const ROUTE_KEY: [u8; 32] = [0x24; 32];
const ADMIN_SEED: [u8; 32] = [1; 32];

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

fn count_messages(path: &Path) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0)).unwrap()
}

async fn wait_for<F: FnMut() -> bool>(mut predicate: F) {
    for _ in 0..200 {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("condition not met within 20s");
}

/// Polls `anti_entropy_stats` until the predicate holds (200 x 100ms).
async fn wait_for_metrics<F: FnMut(&SchedulerMetrics) -> bool>(relay: &RelayHandle, mut predicate: F) {
    for _ in 0..200 {
        if let Ok(metrics) = relay.anti_entropy_stats().await {
            if predicate(&metrics) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("scheduler metrics condition not met within 20s");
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

fn scheduler_config(interval_ms: u64, fresh_ms: u64) -> SchedulerConfig {
    SchedulerConfig {
        anti_entropy_interval_ms: interval_ms,
        fresh_after_success_ms: fresh_ms,
        ..SchedulerConfig::default()
    }
}

/// A + B (B bootstraps A) + Client (bootstraps A). Returns (a, b, client, dir).
async fn testbed(scheduler: SchedulerConfig) -> (RelayHandle, RelayHandle, ClientHandle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), scheduler.clone()))
        .await
        .unwrap();
    let b = spawn_relay(relay_config(
        [2; 32],
        vec![a.addresses()[0].clone()],
        &dir.path().join("b.db"),
        scheduler,
    ))
    .await
    .unwrap();
    let client = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a.addresses()[0].clone()], mdns: false })
        .await
        .unwrap();
    (a, b, client, dir)
}

/// Scenario A: a new Relay is backfilled automatically after handshake. In the
/// testbed the A–B handshake happens before A's Route activation, so trigger
/// source 1 (handshake) cannot hit it; the backfill is dispatched by the 300ms
/// inspection fallback (docs/08 §3).
///
/// Difference from the brief: the mid-way assertion "row count still 0 within
/// 1.2s after subscribing" is omitted — the 300ms inspection may legitimately
/// have completed the backfill within that window, and the assertion would
/// race the scheduler inherently; instead `last_success_ms` proves the rows
/// came from a scheduler Range Sync task (gossip delivery never writes that
/// metric), and the pre-subscription zero-row assertion stays deterministic.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduler_backfills_after_relay_handshake() {
    let (a, b, client, dir) = testbed(scheduler_config(300, 500)).await;
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY, &admin.public_key()).route_id;
    let a_peer = a.peer_id();
    let b_peer = b.peer_id();
    let a_db = dir.path().join("a.db");

    // 1. B alone holds 3 messages; its GossipSub publish dies after ~5s of retries with no subscribed neighbours.
    wait_for_client_peer(&client, b_peer).await;
    let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }
    assert_eq!(count_messages(&dir.path().join("b.db")), 3);
    tokio::time::sleep(Duration::from_millis(5_500)).await;
    assert_eq!(count_messages(&a_db), 0, "A not in the topic: gossip must not pre-populate A");

    // 2. A subscribes to the Route (activation). Joining the topic does not replay B's old messages (proven in M3.5.3).
    let subscribed = client
        .subscribe(
            a_peer,
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(&admin, &route, &device)),
                enable_realtime_push: false,
            },
        )
        .await
        .unwrap();
    assert!(subscribed.accepted);

    // 3. Wait for the scheduler backfill (trigger source 1 if it lands after activation, or the 300ms inspection fallback).
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 3).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert!(metrics.tasks_succeeded >= 1, "scheduler completed a task");
    assert!(
        metrics.last_success_ms.contains_key(&(b_peer, route)),
        "rows arrived through a scheduler Range Sync task, not gossip"
    );
    shutdown_all(vec![a, b]).await;
}

/// Scenario B: a Subscribed event triggers the backfill. The inspection
/// interval stays at 60s — the whole test runs far shorter than 60s, so a sync
/// task completing successfully within the window can only be driven by the
/// Subscribed event (trigger source 2).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribed_peer_triggers_sync_without_waiting_for_inspect() {
    let started = Instant::now();
    let start_ms = now_ms();
    let dir = tempfile::tempdir().unwrap();
    let scheduler = scheduler_config(60_000, 500);
    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), scheduler.clone()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a_addr.clone()], mdns: false })
        .await
        .unwrap();
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY, &admin.public_key()).route_id;
    let a_peer = a.peer_id();
    let a_db = dir.path().join("a.db");

    // 1. A subscribes to the Route first (alone in the topic, no local messages).
    wait_for_client_peer(&client, a_peer).await;
    let subscribed = client
        .subscribe(
            a_peer,
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(&admin, &route, &device)),
                enable_realtime_push: false,
            },
        )
        .await
        .unwrap();
    assert!(subscribed.accepted);

    // 2. B connects + automatic handshake (trigger source 1): the empty snapshot sync against B succeeds, fresh for 500ms.
    let b = spawn_relay(relay_config([2; 32], vec![a_addr.clone()], &dir.path().join("b.db"), scheduler))
        .await
        .unwrap();
    let b_peer = b.peer_id();
    wait_for_metrics(&a, |m| m.tasks_succeeded >= 1).await;
    let baseline = a.anti_entropy_stats().await.unwrap().tasks_succeeded;

    // 3. A quiet period spanning past the fresh window.
    tokio::time::sleep(Duration::from_secs(1)).await;

    // 4. client submits 3 messages to B -> B ensure_joined(topic) -> B
    //    broadcasts SUBSCRIBE -> A receives Subscribed (already subscribed to
    //    the topic locally) -> trigger source 2 -> task dispatched.
    wait_for_client_peer(&client, b_peer).await;
    let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }

    // 5. The row count is backfilled (Gossip may arrive first), and the
    //    successful-task count grows again above the baseline.
    //    Wait on the metric rather than asserting immediately: a Subscribed-
    //    triggered task may complete later than the Gossip delivery.
    //    The true invariant of deduped_requests is 0: the only SUBSCRIBE
    //    broadcast in this scenario is the one when B joins the topic (a
    //    repeated libp2p subscribe is a no-op and does not replay), and by the
    //    time it arrives the fresh window has already passed — if the debounce
    //    wrongly swallowed that trigger, the count would become 1 and the sync
    //    would not happen.
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 3).await;
    wait_for_metrics(&a, |m| m.tasks_succeeded > baseline).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(
        metrics.deduped_requests, 0,
        "the single Subscribed event arrives outside the fresh window and must not be deduped"
    );
    assert!(metrics.last_success_ms.contains_key(&(b_peer, route)));
    // The 60s inspection cannot come due within this window: dual constraints
    // from the wall clock and the successful-task timestamps.
    assert!(started.elapsed() < Duration::from_secs(60));
    assert!(
        metrics.last_success_ms.get(&(b_peer, route)).is_some_and(|t| *t < start_ms + 60_000),
        "the successful task predates the first possible periodic inspect"
    );
    shutdown_all(vec![a, b]).await;
}

/// Scenario C + M: disconnect cleanup and reconnect recovery.
///
/// Differences from the brief (see the task report for details):
/// 1. B is spawned after A subscribes — trigger source 1 completes one empty
///    sync first, as a baseline;
/// 2. inspection interval 3s (60s in the brief): reconnect -> re-handshake
///    (the scheduler always issues StartHandshake on PeerConnected; sessions
///    exist per connection) -> trigger source 1 resumes dispatching, with the
///    3s inspection as a fallback; no longer necessary to absorb the 2002
///    unauthorized_cooldown overlap (the reconnect race was fixed on the
///    scheduler side: no dispatch until the re-handshake completes);
/// 3. both ends stay resident in the topic; the second wave has no "publish
///    death" wait (gossip real-time delivery and scheduler backfill are both
///    idempotent; assertions only look at row counts and metrics).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_after_shutdown_resyncs_and_disconnect_cleans_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let scheduler = SchedulerConfig {
        anti_entropy_interval_ms: 3_000,
        fresh_after_success_ms: 500,
        ..SchedulerConfig::default()
    };
    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), scheduler.clone()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a_addr.clone()], mdns: false })
        .await
        .unwrap();
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY, &admin.public_key()).route_id;
    let a_peer = a.peer_id();
    let a_db = dir.path().join("a.db");
    let b_db = dir.path().join("b.db");

    // 1. A subscribes to the Route (alone in the topic).
    wait_for_client_peer(&client, a_peer).await;
    let subscribed = client
        .subscribe(
            a_peer,
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(&admin, &route, &device)),
                enable_realtime_push: false,
            },
        )
        .await
        .unwrap();
    assert!(subscribed.accepted);

    // 2. B connects + handshake -> trigger source 1 empty sync completes.
    let b = spawn_relay(relay_config([2; 32], vec![a_addr.clone()], &b_db, scheduler.clone()))
        .await
        .unwrap();
    let b_peer = b.peer_id();
    wait_for_metrics(&a, |m| m.tasks_succeeded >= 1).await;

    // 3. 3 messages enter through B and sync to A (either path: Subscribed trigger or gossip).
    wait_for_client_peer(&client, b_peer).await;
    let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 3).await;

    // 4. M: B shuts down -> the disconnect on A's side cleans all tasks for that Peer.
    b.shutdown().await;
    wait_for_metrics(&a, |m| {
        m.active_tasks == 0 && !m.per_peer_active.contains_key(&b_peer)
    })
    .await;
    let before = a.anti_entropy_stats().await.unwrap();
    let snapshot = before.tasks_succeeded;
    let failed_before = before.tasks_failed;

    // 5. Respawn B with the same secret + same db path (PeerId unchanged); it
    //    resyncs after reconnecting.
    //    Reconnect -> re-handshake (sessions exist per connection) -> trigger
    //    source 1 resumes dispatching; the resync is entirely Duplicate: the
    //    row count stays 3/3, tasks_succeeded grows again without going through
    //    an unauthorized penalty (the only single-increment paths of
    //    tasks_failed are Unauthorized / give-up / cursor-rebuild exhaustion;
    //    none of them should trigger in this scenario).
    let b2 = spawn_relay(relay_config([2; 32], vec![a_addr.clone()], &b_db, scheduler))
        .await
        .unwrap();
    assert_eq!(b2.peer_id(), b_peer, "identity derives from the secret");
    wait_for_metrics(&a, |m| m.tasks_succeeded > snapshot).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.tasks_failed, failed_before, "resync must not fail via Unauthorized");
    assert_eq!(count_messages(&a_db), 3, "resync is duplicate-idempotent");
    assert_eq!(count_messages(&b_db), 3, "duplicates must not create rows");
    shutdown_all(vec![a, b2]).await;
}

/// Scenario D: the periodic inspection discovers a second wave of messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_inspect_picks_up_new_messages() {
    let (a, b, client, dir) = testbed(scheduler_config(300, 400)).await;
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY, &admin.public_key()).route_id;
    let a_peer = a.peer_id();
    let b_peer = b.peer_id();
    let a_db = dir.path().join("a.db");
    let b_db = dir.path().join("b.db");

    // 1. First wave of 3 messages backfilled (same preamble as scenario A).
    wait_for_client_peer(&client, b_peer).await;
    let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }
    assert_eq!(count_messages(&b_db), 3);
    tokio::time::sleep(Duration::from_millis(5_500)).await;
    let subscribed = client
        .subscribe(
            a_peer,
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(&admin, &route, &device)),
                enable_realtime_push: false,
            },
        )
        .await
        .unwrap();
    assert!(subscribed.accepted);
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 3).await;
    wait_for_metrics(&a, |m| m.tasks_succeeded >= 1).await;
    let snapshot = a.anti_entropy_stats().await.unwrap().tasks_succeeded;

    // 2. Second wave of 2 messages (may reach A via Gossip first — no path assertion).
    let payloads: [&[u8]; 2] = [b"delta", b"echo"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }

    // 3. The inspection runs repeatedly and completes successfully (a duplicate sync also counts as success).
    wait_for_metrics(&a, |m| m.tasks_succeeded >= snapshot + 2).await;
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 5).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    // Note: in this configuration deduped_requests is always 0 — the driver
    // Tick 500ms > fresh 400ms, so inspection candidates never fall inside the
    // fresh window (the positive dedup assertion is covered by unit tests).
    assert!(metrics.tasks_succeeded >= 3, "repeated inspects completed successfully");
    assert_eq!(count_messages(&b_db), 5);
    shutdown_all(vec![a, b]).await;
}

/// Stats path (assertions from the former anti_entropy_wiring.rs folded in): an idle Relay reports all-zero metrics.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_exposes_scheduler_stats() {
    let dir = tempfile::tempdir().unwrap();
    let relay = spawn_relay(relay_config([61; 32], vec![], &dir.path().join("a.db"), SchedulerConfig::default()))
        .await
        .unwrap();
    let metrics = relay.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.active_tasks, 0);
    assert_eq!(metrics.pending_tasks, 0);
    assert_eq!(metrics.tasks_succeeded, 0);
    assert_eq!(metrics.tasks_failed, 0);
    assert_eq!(metrics.recovery_completed, 0);
    assert_eq!(metrics.gap_reports, 0);
    assert_eq!(metrics.deduped_requests, 0);
    assert_eq!(metrics.rejected_queue, 0);
    assert_eq!(metrics.dropped_triggers, 0, "trigger channel is never full in normal operation");
    assert_eq!(metrics.cooldown_now, 0);
    assert!(metrics.per_peer_active.is_empty());
    assert!(metrics.last_success_ms.is_empty());
    relay.shutdown().await;
}
