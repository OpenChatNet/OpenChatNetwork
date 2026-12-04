//! docs/13 §9.5 item 1: one listener that cannot bind must not keep the
//! relay from serving on the others; every listener failing still aborts.

use ocn_relay::RelayConfig;

#[path = "common/mod.rs"]
mod common;

use common::{fast_scheduler, loopback, relay_config_with, spawn_relay_retry};

fn config_with_listeners(
    secret: [u8; 32],
    path: &std::path::Path,
    listen: Vec<libp2p::Multiaddr>,
) -> RelayConfig {
    relay_config_with(secret, Vec::new(), path, fast_scheduler(), |config| {
        config.listen = listen;
    })
}

/// Review Focus 1: a host without IPv6 (or a port already taken) starts and
/// names the listener that failed.
#[tokio::test]
async fn one_failed_listener_does_not_stop_the_relay_and_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    // Occupy a TCP port so the second listen address is guaranteed to fail.
    let blocker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = blocker.local_addr().unwrap().port();
    let failed = format!("/ip4/127.0.0.1/tcp/{taken}");
    let relay = spawn_relay_retry(|| {
        config_with_listeners(
            [21; 32],
            &dir.path().join("partial.db"),
            vec![loopback(), failed.parse().unwrap()],
        )
    })
    .await;

    // `listen_failures` is filled before the relay task starts, so the
    // first snapshot already carries it; `addresses()` is the ready set.
    let snapshot = relay.admin_snapshot().await.unwrap();
    assert_eq!(
        relay.addresses().len(),
        1,
        "the QUIC listener still serves: {:?}",
        relay.addresses()
    );
    assert_eq!(
        snapshot.listen_failures.len(),
        1,
        "{:?}",
        snapshot.listen_failures
    );
    assert!(
        snapshot.listen_failures[0].starts_with(&failed),
        "the failed listener is named with its error: {:?}",
        snapshot.listen_failures
    );
    relay.shutdown().await;
}

#[tokio::test]
async fn a_relay_with_no_listener_at_all_does_not_start() {
    let dir = tempfile::tempdir().unwrap();
    let blocker = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = blocker.local_addr().unwrap().port();
    let failed = format!("/ip4/127.0.0.1/tcp/{taken}");
    let config = config_with_listeners(
        [22; 32],
        &dir.path().join("none.db"),
        vec![failed.parse().unwrap()],
    );
    let error = ocn_relay::spawn(config)
        .await
        .err()
        .expect("every listener failed: the relay must not start");
    let error = error.to_string();
    assert!(
        error.contains("could not listen on any of the configured addresses"),
        "{error}"
    );
    assert!(error.contains(&failed), "{error}");
}
