//! M3.6.3 route lifecycle (spec §3): the in-memory ACTIVE/IDLE state
//! machine. Spawn-style test — run with --test-threads=1.

mod common;

use std::time::Duration;

use common::{
    envelope_with_ticket, fast_scheduler, relay_config, spawn_relay_retry, subscribe_on,
    submit_to, test_route, wait_for_client_peer,
};
use ocn_core::identity::RootIdentity;

const IDLE: Duration = Duration::from_millis(500);

fn lifecycle_config(secret: [u8; 32], path: &std::path::Path) -> ocn_relay::RelayConfig {
    let mut config = relay_config(secret, vec![], path, fast_scheduler());
    config.route_idle_timeout = IDLE;
    config.maintenance_tick = Duration::from_millis(100);
    config
}

/// Poll the admin snapshot until `pred(route statuses)` holds or panic.
async fn eventually_statuses<F>(relay: &ocn_relay::RelayHandle, desc: &str, pred: F)
where
    F: Fn(&[String]) -> bool,
{
    for _ in 0..200 {
        let snap = relay.admin_handle().snapshot().await.unwrap();
        let statuses: Vec<String> = snap.routes.iter().map(|r| r.status.to_string()).collect();
        if pred(&statuses) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("condition never held: {desc}");
}

#[tokio::test]
async fn subscribed_route_is_active_then_idle_on_disconnect() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = RootIdentity::from_secret([1; 32]);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);
    let relay = spawn_relay_retry(|| lifecycle_config([2; 32], &dir.path().join("r.db"))).await;
    let addr = relay.addresses()[0].clone();
    let client = ocn_client::spawn(common::spawn_client_at([9; 32], vec![addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, relay.peer_id()).await;
    subscribe_on(&client, relay.peer_id(), &admin, &route, &device).await;

    eventually_statuses(&relay, "active while subscriber connected", |s| {
        s.iter().any(|st| st == "active")
    })
    .await;

    // Dropping the handle ends the client actor and closes the connection;
    // the relay flips the route to idle (300s window, here 500ms).
    drop(client);
    eventually_statuses(&relay, "idle after subscriber disconnect", |s| {
        s.iter().any(|st| st == "idle")
    })
    .await;
    relay.shutdown().await;
}

#[tokio::test]
async fn pull_only_subscriber_keeps_route_active() {
    // common::subscribe_on sends enable_realtime_push: false — the pull-only
    // edge the spec calls out: still a live subscriber, route stays active.
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = RootIdentity::from_secret([1; 32]);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);
    let relay = spawn_relay_retry(|| lifecycle_config([3; 32], &dir.path().join("r.db"))).await;
    let addr = relay.addresses()[0].clone();
    let client = ocn_client::spawn(common::spawn_client_at([9; 32], vec![addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, relay.peer_id()).await;
    subscribe_on(&client, relay.peer_id(), &admin, &route, &device).await;

    eventually_statuses(&relay, "active with pull-only subscriber", |s| {
        s.iter().any(|st| st == "active")
    })
    .await;
    drop(client);
    eventually_statuses(&relay, "idle after pull-only disconnect", |s| {
        s.iter().any(|st| st == "idle")
    })
    .await;
    relay.shutdown().await;
}

#[tokio::test]
async fn submit_first_route_is_idle() {
    // No RouteSubscribe ever: a direct submit creates the route with zero
    // live subscribers — Idle from birth, countdown from the message.
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = RootIdentity::from_secret([1; 32]);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);
    let relay = spawn_relay_retry(|| lifecycle_config([4; 32], &dir.path().join("r.db"))).await;
    let addr = relay.addresses()[0].clone();
    let client = ocn_client::spawn(common::spawn_client_at([9; 32], vec![addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, relay.peer_id()).await;
    submit_to(&client, relay.peer_id(), &admin, &device, &route, b"m0").await;

    eventually_statuses(&relay, "submit-first route is idle", |s| {
        s.iter().any(|st| st == "idle")
    })
    .await;
    relay.shutdown().await;
}

#[tokio::test]
async fn idle_route_message_refreshes_countdown() {
    // Steady trickle traffic on a subscriber-less route keeps refreshing
    // last_activity: no premature expiry while messages keep arriving.
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = RootIdentity::from_secret([1; 32]);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);
    let relay = spawn_relay_retry(|| lifecycle_config([5; 32], &dir.path().join("r.db"))).await;
    let addr = relay.addresses()[0].clone();
    let client = ocn_client::spawn(common::spawn_client_at([9; 32], vec![addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, relay.peer_id()).await;

    let ticket = common::ticket(&admin, &route, &device);
    for i in 0..4 {
        // Same ticket across messages: later this also proves the ticket
        // cache path (Task 5). Spread over 3x the idle window total.
        let env = envelope_with_ticket(
            &admin,
            &device,
            &route,
            format!("m{i}").as_bytes(),
            600,
            ticket.clone(),
        );
        let outcome = client.submit(relay.peer_id(), &env).await.unwrap();
        assert_ne!(outcome.status, ocn_proto::v1::SubmitStatus::Rejected as i32);
        // Sample continuously through the inter-submit gap. If a submit
        // failed to refresh last_activity, the maintenance tick (100ms)
        // would expire the route at ~500ms and the next submit would
        // silently re-create it — a single end-of-loop check cannot see
        // that transient, this poll can. 8 samples keep the total gap
        // (~350ms incl. snapshot latency) inside the 500ms idle window.
        for sample in 0..8 {
            let snap = relay.admin_handle().snapshot().await.unwrap();
            assert!(
                snap.routes.iter().any(|r| r.status == "idle"),
                "route vanished mid-trickle (sample {sample} of gap {i}): {:?}",
                snap.routes
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
    relay.shutdown().await;
}

#[tokio::test]
async fn idle_route_is_reclaimed_after_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = RootIdentity::from_secret([1; 32]);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);
    let relay = spawn_relay_retry(|| lifecycle_config([6; 32], &dir.path().join("r.db"))).await;
    let addr = relay.addresses()[0].clone();
    let client = ocn_client::spawn(common::spawn_client_at([9; 32], vec![addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, relay.peer_id()).await;
    submit_to(&client, relay.peer_id(), &admin, &device, &route, b"m0").await;
    drop(client);

    // Submit-first route goes idle; after the idle window (500ms) plus a
    // tick (100ms) the maintenance loop must remove it entirely.
    eventually_statuses(&relay, "route fully reclaimed", |s| s.is_empty()).await;
    relay.shutdown().await;
}

#[tokio::test]
async fn maintenance_purge_removes_expired_messages() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = RootIdentity::from_secret([1; 32]);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);
    let db = dir.path().join("r.db");
    let relay = spawn_relay_retry(|| lifecycle_config([7; 32], &db)).await;
    let addr = relay.addresses()[0].clone();
    let client = ocn_client::spawn(common::spawn_client_at([9; 32], vec![addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, relay.peer_id()).await;
    // 1s TTL: eligible for purge right after the first 100ms tick round
    // that follows expiry.
    let ticket = common::ticket(&admin, &route, &device);
    let env = envelope_with_ticket(&admin, &device, &route, b"short-lived", 1, ticket);
    let outcome = client.submit(relay.peer_id(), &env).await.unwrap();
    assert_ne!(outcome.status, ocn_proto::v1::SubmitStatus::Rejected as i32);

    for _ in 0..200 {
        if common::count_rows(&db, "messages") == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(common::count_rows(&db, "messages"), 0, "expired message purged");
    relay.shutdown().await;
}

#[tokio::test]
async fn relay_serves_submits_across_purge_rounds() {
    // The purge rides spawn_blocking off the swarm loop — a purge round must
    // never stall message intake (spec §4 non-blocking requirement).
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = RootIdentity::from_secret([1; 32]);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);
    let relay = spawn_relay_retry(|| lifecycle_config([8; 32], &dir.path().join("r.db"))).await;
    let addr = relay.addresses()[0].clone();
    let client = ocn_client::spawn(common::spawn_client_at([9; 32], vec![addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, relay.peer_id()).await;
    let ticket = common::ticket(&admin, &route, &device);
    for i in 0..10 {
        let env = envelope_with_ticket(
            &admin,
            &device,
            &route,
            format!("m{i}").as_bytes(),
            1,
            ticket.clone(),
        );
        let outcome = client.submit(relay.peer_id(), &env).await.unwrap();
        assert_ne!(outcome.status, ocn_proto::v1::SubmitStatus::Rejected as i32);
        tokio::time::sleep(Duration::from_millis(120)).await; // spans several purge rounds
    }
    relay.shutdown().await;
}

#[tokio::test]
async fn duplicate_ticket_verification_hits_cache() {
    // Two different messages carrying the SAME ticket: the second submit's
    // verification must be served from the cache (hits >= 1 in the snapshot).
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = RootIdentity::from_secret([1; 32]);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);
    let relay = spawn_relay_retry(|| lifecycle_config([11; 32], &dir.path().join("r.db"))).await;
    let addr = relay.addresses()[0].clone();
    let client = ocn_client::spawn(common::spawn_client_at([9; 32], vec![addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, relay.peer_id()).await;
    let ticket = common::ticket(&admin, &route, &device);
    for payload in ["a", "b"] {
        let env = envelope_with_ticket(
            &admin,
            &device,
            &route,
            payload.as_bytes(),
            600,
            ticket.clone(),
        );
        let outcome = client.submit(relay.peer_id(), &env).await.unwrap();
        assert_ne!(outcome.status, ocn_proto::v1::SubmitStatus::Rejected as i32);
    }
    let snap = relay.admin_handle().snapshot().await.unwrap();
    assert!(
        snap.ticket_cache_hits >= 1,
        "second submit must hit the cache: {}/{}",
        snap.ticket_cache_hits,
        snap.ticket_cache_misses
    );
    assert!(snap.ticket_cache_misses >= 1);
    relay.shutdown().await;
}

/// Spec §3.3: range-sync/anti-entropy page application is route activity too.
/// A replica-only relay (route went Idle after its subscriber left, no local
/// submits) fed by a trickle of range-sync pages must keep its route — if
/// apply-page never refreshed last_activity, the 500ms idle window would
/// expire it and nothing would ever re-create it (touch never creates).
#[tokio::test]
async fn range_sync_backfill_refreshes_route_activity() {
    use ocn_net::protocol::RANGE_SYNC_FEATURE;
    use ocn_proto::v1::RelayRangeSyncRequest;

    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }

    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = RootIdentity::from_secret([1; 32]);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    // Requester gets the lifecycle config; the responder only serves pages.
    let a = spawn_relay_retry(|| lifecycle_config([7; 32], &dir.path().join("a.db"))).await;
    let a_addr = a.addresses()[0].clone();
    let b = spawn_relay_retry(|| {
        let mut config = common::relay_config(
            [8; 32],
            vec![a_addr.clone()],
            &dir.path().join("b.db"),
            fast_scheduler(),
        );
        config.route_idle_timeout = IDLE;
        config
    })
    .await;
    let b_peer = b.peer_id();
    let client = ocn_client::spawn(common::spawn_client_at([9; 32], vec![a_addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, b_peer).await;

    // Seed the responder with messages for the route.
    submit_to(&client, b_peer, &admin, &device, &route, b"r0").await;
    submit_to(&client, b_peer, &admin, &device, &route, b"r1").await;

    // Let the responder's gossip publish retries finish BEFORE the requester
    // joins the topic, so no GossipSub delivery (which refreshes activity on
    // its own) can mask what this test measures — only Range Sync pages flow.
    tokio::time::sleep(Duration::from_millis(5_500)).await;

    // Relay-to-relay handshake with the range-sync feature.
    for _ in 0..100 {
        if let Ok(response) = a.handshake_peer(b_peer).await {
            if response.accepted
                && response.common_features.iter().any(|f| f == RANGE_SYNC_FEATURE)
            {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Create the route on the requester via a subscriber, then lose it: the
    // route goes Idle and its countdown starts at the disconnect.
    subscribe_on(&client, a.peer_id(), &admin, &route, &device).await;
    eventually_statuses(&a, "active while subscriber connected", |s| {
        s.iter().any(|st| st == "active")
    })
    .await;
    drop(client);
    eventually_statuses(&a, "idle after subscriber disconnect", |s| {
        s.iter().any(|st| st == "idle")
    })
    .await;

    // Trickle range-sync pages, one every 250ms (< the 500ms idle window),
    // across ~3 idle windows total. Every page applies through StoreWriter.
    for i in 0..6 {
        let request = RelayRangeSyncRequest {
            route_id: route.to_vec(),
            window_start_ms: 0,
            window_end_ms: now_ms() + 600_000,
            known_message_ids: Vec::new(),
            after_local_sequence: 0,
            high_watermark: 0,
            max_messages: 2,
            max_bytes: 1_048_576,
            sync_id: format!("trickle-{i}").into_bytes(),
            want_summary: false,
        };
        let response = a.range_sync(b_peer, request).await.unwrap();
        assert!(
            response.error.is_none(),
            "trickle page {i} failed: {:?}",
            response.error
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    // Only a page-driven refresh can have kept the route alive past the
    // first 500ms window: no subscriber, no local submits, no gossip.
    let snap = a.admin_handle().snapshot().await.unwrap();
    assert!(
        snap.routes.iter().any(|r| r.status == "idle"),
        "range-sync pages must refresh route activity (spec 3.3): {:?}",
        snap.routes
    );
    a.shutdown().await;
    b.shutdown().await;
}
