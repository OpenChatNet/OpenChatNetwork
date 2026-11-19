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
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    // 300ms since the last message < 500ms idle window: still present.
    let snap = relay.admin_handle().snapshot().await.unwrap();
    assert!(
        snap.routes.iter().any(|r| r.status == "idle"),
        "route must survive while messages keep arriving: {:?}",
        snap.routes
    );
    relay.shutdown().await;
}
