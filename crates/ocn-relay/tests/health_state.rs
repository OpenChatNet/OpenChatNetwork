//! M3.6.5 spec §7 integration: /health reflects the relay-evaluated state.
//! Snapshot builds re-evaluate, so no maintenance-tick wait is needed.

#[path = "common/mod.rs"]
mod common;

use common::*;
use libp2p::Multiaddr;
use ocn_relay::spawn as spawn_relay;

/// Bootstrap pointing at a port with no listener: configured but
/// unreachable -> DEGRADED at the very first snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreachable_bootstrap_reports_degraded_at_first_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let dead: Multiaddr = "/ip4/127.0.0.1/udp/1/quic-v1".parse().unwrap();
    let relay = spawn_relay(relay_config([3; 32], vec![dead], &dir.path().join("r.db"), fast_scheduler()))
        .await
        .unwrap();
    let snap = relay.admin_snapshot().await.unwrap();
    assert_eq!(snap.health_state, "DEGRADED");
    let health = relay.admin_health().await;
    assert_eq!(health["state"], "DEGRADED");
    shutdown_all(vec![relay]).await;
}

/// Empty bootstrap (standalone relay): zero connections is normal idle,
/// never a downgrade (user ruling 2026-11-19).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_relay_reports_online() {
    let dir = tempfile::tempdir().unwrap();
    let relay = spawn_relay(relay_config([4; 32], vec![], &dir.path().join("s.db"), fast_scheduler()))
        .await
        .unwrap();
    let snap = relay.admin_snapshot().await.unwrap();
    assert_eq!(snap.health_state, "ONLINE");
    shutdown_all(vec![relay]).await;
}

/// SQLite write counters surface through the snapshot with the write
/// counter advanced by a real insert and the cache gauge carrying the
/// inserted payload bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_write_metrics_surface_in_admin_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);
    let route = test_route();
    let relay = spawn_relay(burst_config([5; 32], vec![], &dir.path().join("t.db")))
        .await
        .unwrap();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![relay.addresses()[0].clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, relay.peer_id()).await;
    submit_to(&client, relay.peer_id(), &admin, &device, &route, b"w").await;

    let snap = relay.admin_snapshot().await.unwrap();
    assert!(snap.sqlite_writes_total >= 1, "the insert must be counted");
    assert!(snap.cached_bytes >= 1, "cache size must include the inserted payload");

    shutdown_all(vec![relay]).await;
}
