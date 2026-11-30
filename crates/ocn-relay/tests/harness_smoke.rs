//! M3.5.6 harness smoke: end-to-end backfill of one message under
//! fast_scheduler.
//! This test doubles as a behavioral regression test of the accelerated
//! configuration itself.

mod common;

use common::*;
use ocn_relay::spawn as spawn_relay;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fast_config_backfills_smoke() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b = spawn_relay(relay_config(
        [2; 32],
        vec![a_addr.clone()],
        &dir.path().join("b.db"),
        fast_scheduler(),
    ))
    .await
    .unwrap();

    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;
    submit_to(&client, a.peer_id(), &admin, &device, &route, b"smoke").await;

    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;
    let b_db = dir.path().join("b.db");
    wait_for("b backfills 1 message", std::time::Duration::from_secs(20), || {
        count_rows(&b_db, "messages") == 1
    })
    .await;

    shutdown_all(vec![a, b]).await;
}
