//! Task 3.3: RelayCommand::Snapshot / Shutdown plumbing over the existing
//! command channel. Spawn-style test — run with --test-threads=1.

mod common;

use common::{fast_scheduler, relay_config, spawn_relay_retry};
use ocn_relay::admin::AdminSnapshot;
use tempfile::TempDir;

#[tokio::test]
async fn snapshot_and_shutdown_flow_over_command_channel() {
    let dir = TempDir::new().unwrap();
    let handle = spawn_relay_retry(|| {
        relay_config([7u8; 32], vec![], &dir.path().join("relay.db"), fast_scheduler())
    })
    .await;
    let view = handle.admin_handle();

    // Fresh relay: coherent empty snapshot.
    let snap: AdminSnapshot = view.snapshot().await.expect("snapshot works while running");
    assert_eq!(snap.connected_peers, 0);
    assert!(snap.peers.is_empty());
    assert!(snap.routes.is_empty());
    assert_eq!(snap.intake, Default::default());
    assert!(snap.uptime_secs < 60);

    // Admin-triggered shutdown stops the loop; the handle's own shutdown
    // stays usable and does not hang afterwards (idempotency). The clone-able
    // view reports RelayUnavailable once the loop is gone.
    view.request_shutdown().await;
    handle.shutdown().await;
    assert!(view.snapshot().await.is_err());
}

#[tokio::test]
async fn shutdown_is_idempotent_after_admin_stop() {
    let dir = TempDir::new().unwrap();
    let handle = spawn_relay_retry(|| {
        relay_config([8u8; 32], vec![], &dir.path().join("relay.db"), fast_scheduler())
    })
    .await;
    handle.request_shutdown().await;
    // Second request after the loop exited: must return, not hang.
    handle.request_shutdown().await;
    handle.shutdown().await;
}
