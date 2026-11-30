//! Matrix #7 (docs/10 §4 "slow Peer"): a slow/hanging peer must not drag down
//! real sync, and reaching the pending global cap rejects rather than
//! crashes. The slow peer is the test-only stub Relay (common/stub.rs, a real
//! libp2p node with no production injection interface).

// The SERIALIZE guard is deliberately held across awaits until the end of the
// test (it serializes the whole test lifecycle; a single lock, no reentrancy,
// no deadlock surface) — targeted exemption from the await_holding_lock lint.
#![allow(clippy::await_holding_lock)]

mod common;

use common::stub::{spawn_stub, RangeSyncMode};
use common::*;
use std::time::{Duration, Instant};
use ocn_core::route::derive_route;
use ocn_relay::spawn as spawn_relay;

/// A real A plus a slow stub (3s delayed empty page, < the 10s request
/// timeout) coexist: R must converge from A and not be dragged down by the
/// stub.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_peer_does_not_block_real_peers() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();

    let stub = spawn_stub([8; 32], RangeSyncMode::DelayMs(3_000)).await;
    let stub_addr = ocn_net::swarm::multiaddr_without_peer(&stub.listen);

    // R bootstraps both the real A and the stub (after handshake the stub is also an eligible candidate).
    let r_db = dir.path().join("r.db");
    let r = spawn_relay(relay_config(
        [2; 32],
        vec![a_addr.clone(), stub_addr],
        &r_db,
        fast_scheduler(),
    ))
    .await
    .unwrap();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 120;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    wait_for_client_peer(&client, r.peer_id()).await;
    subscribe_on(&client, r.peer_id(), &admin, &route, &device).await;

    // With the slow stub present, R must still converge from A in reasonable time (the stub only returns empty pages and supplies no data).
    wait_for("r converges via real peer despite slow stub", Duration::from_secs(60), || {
        count_rows(&r_db, "messages") == TOTAL
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &r_db);

    shutdown_all(vec![a, r]).await;
    stub.kill();
}

/// Hanging stub: the request times out after 10s -> failure backoff -> giveup
/// counts into tasks_failed; real Peers keep working; the hanging task does
/// not occupy an active slot forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hanging_peer_times_out_and_scheduler_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();

    let stub = spawn_stub([8; 32], RangeSyncMode::Hang).await;
    let stub_addr = ocn_net::swarm::multiaddr_without_peer(&stub.listen);

    let r_db = dir.path().join("r.db");
    let r = spawn_relay(relay_config(
        [2; 32],
        vec![a_addr.clone(), stub_addr],
        &r_db,
        fast_scheduler(),
    ))
    .await
    .unwrap();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 120;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    wait_for_client_peer(&client, r.peer_id()).await;
    subscribe_on(&client, r.peer_id(), &admin, &route, &device).await;

    // R still converges from A (the hanging stub does not drag down the real Peer's sync).
    wait_for("r converges via real peer despite hanging stub", Duration::from_secs(60), || {
        count_rows(&r_db, "messages") == TOTAL
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &r_db);

    // 1) The hanging task goes through the 10s timeout -> backoff -> giveup
    //    (4 consecutive failures ~= 4x10s + backoff, ~41s): tasks_failed >= 1.
    //    The 30s wait_for_metrics is not enough; poll independently.
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let metrics = r.anti_entropy_stats().await.unwrap();
        if metrics.tasks_failed >= 1 {
            break;
        }
        assert!(Instant::now() < deadline, "hanging task must give up into tasks_failed");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // 3) The hanging request does not occupy an active slot forever: kill the
    //    stub (the connection drops and the in-flight request fails
    //    immediately); active must then reach zero and the scheduler must stay
    //    alive.
    stub.kill();
    wait_for_metrics(&r, |metrics| metrics.active_tasks == 0).await;

    shutdown_all(vec![a, r]).await;
}

/// pending global cap reached: reject the enqueue (rejected_queue increments)
/// instead of crashing. fast_scheduler but with pending_cap_global=2 (hitting
/// the production default 1024 is covered by unit tests and constant
/// invariants — this test verifies the cap-reaching "behavior"). Within a
/// single tick the scheduler first enqueues for all eligible candidates of a
/// route and only dispatches uniformly at the end of the tick
/// (scheduler.rs:511-528): 3 candidates x hanging-stub placeholders means the
/// cap is necessarily reached at enqueue time. The rejection must be a
/// transient behavior: in later ticks all 3 routes still converge from the
/// real A (no message loss).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_cap_rejects_without_crash() {
    let dir = tempfile::tempdir().unwrap();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let seeds: [[u8; 32]; 3] = [[0x51; 32], [0x52; 32], [0x53; 32]];
    let routes: Vec<ocn_core::route::RouteIds> = seeds
        .iter()
        .map(|seed| derive_route(seed, &ROUTE_KEY, &admin.public_key()))
        .collect();

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();

    let stub1 = spawn_stub([8; 32], RangeSyncMode::Hang).await;
    let stub2 = spawn_stub([7; 32], RangeSyncMode::Hang).await;

    let mut config = fast_scheduler();
    config.pending_cap_global = 2;
    let r_db = dir.path().join("r.db");
    let r = spawn_relay(relay_config(
        [2; 32],
        vec![
            a_addr.clone(),
            ocn_net::swarm::multiaddr_without_peer(&stub1.listen),
            ocn_net::swarm::multiaddr_without_peer(&stub2.listen),
        ],
        &r_db,
        config,
    ))
    .await
    .unwrap();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    // Preload 40 messages into each of the 3 routes; subscribe to all.
    wait_for_client_peer(&client, r.peer_id()).await;
    const PER_ROUTE: i64 = 40;
    for (index, route) in routes.iter().enumerate() {
        let t = ticket_with_salt(&admin, &route.route_id, &route.route_salt, &device);
        for i in 0..PER_ROUTE {
            let env = envelope_with_ticket(
                &admin,
                &device,
                &route.route_id,
                format!("r{index}m{i}").as_bytes(),
                600,
                t.clone(),
            );
            let resp = client.submit(a.peer_id(), &env).await.unwrap();
            assert_ne!(resp.status, ocn_proto::v1::SubmitStatus::Rejected as i32);
        }
    }
    for route in &routes {
        let t = ticket_with_salt(&admin, &route.route_id, &route.route_salt, &device);
        let resp = client
            .subscribe(
                r.peer_id(),
                ocn_proto::v1::RouteSubscribeRequest {
                    route_id: route.route_id.to_vec(),
                    ticket: Some(t),
                    enable_realtime_push: false,
                },
            )
            .await
            .unwrap();
        assert!(resp.accepted);
    }

    // Cap-reaching rejections enter the metrics (they happen within the first inspection tick).
    wait_for_metrics(&r, |metrics| metrics.rejected_queue >= 1).await;

    // Pathological peers exit: kill both hanging stubs — R must converge all
    // routes from the real A (the rejection is a transient scheduling behavior
    // and loses no messages; while the stubs are present they keep grabbing
    // enqueue slots, so the convergence timing is uncertain; after they exit
    // A is the only remaining candidate and convergence is deterministic).
    stub1.kill();
    stub2.kill();
    wait_for("all three routes converge after pathological peers exit", Duration::from_secs(60), || {
        count_rows(&r_db, "messages") == PER_ROUTE * routes.len() as i64
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &r_db);

    // R is alive: metrics still answer.
    let metrics = r.anti_entropy_stats().await.unwrap();
    assert!(metrics.rejected_queue >= 1);

    shutdown_all(vec![a, r]).await;
}
