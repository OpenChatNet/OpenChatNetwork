use std::net::UdpSocket;
use std::path::Path;
use std::time::Duration;

#[path = "common/mod.rs"]
mod common;

use common::{relay_config_with, spawn_client_at, wait_for_client_peer};
use libp2p::Multiaddr;
use ocn_relay::{spawn, DeadPeerConfig, RelayHandle, SchedulerConfig};

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Small thresholds, so the loopback sees an eviction inside a minute.
/// The scan rides the 5 s topology tick: every step is judged at that
/// granularity, so an eviction takes three to four ticks.
fn fast_reaper() -> DeadPeerConfig {
    DeadPeerConfig {
        dead_after: Duration::from_secs(3),
        probe_timeout: Duration::from_secs(2),
        probe_interval: Duration::from_secs(1),
        probe_failures: 2,
    }
}

async fn wait_table(relay: &RelayHandle, what: &str, predicate: impl Fn(usize) -> bool) {
    tokio::time::timeout(Duration::from_secs(90), async {
        while !predicate(relay.admin_snapshot().await.unwrap().kad_peers) {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for: {what}"));
}

async fn wait_evicted(relay: &RelayHandle, what: &str, predicate: impl Fn(u64) -> bool) {
    tokio::time::timeout(Duration::from_secs(90), async {
        while !predicate(
            relay
                .admin_snapshot()
                .await
                .unwrap()
                .kad_evicted_peers_total,
        ) {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for: {what}"));
}

/// B again on its own port: the port is free a moment after `shutdown`.
async fn spawn_b(port: u16, bootstrap: Vec<Multiaddr>, path: &Path) -> RelayHandle {
    let listen: Multiaddr = format!("/ip4/127.0.0.1/udp/{port}/quic-v1")
        .parse()
        .unwrap();
    for _ in 0..50 {
        let attempt = spawn(relay_config_with(
            [62; 32],
            bootstrap.clone(),
            path,
            SchedulerConfig::default(),
            |config| {
                config.listen = vec![listen.clone()];
                config.dead_peer = fast_reaper();
            },
        ))
        .await;
        if let Ok(handle) = attempt {
            return handle;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("port never became free for the restarted relay");
}

/// Stability batch spec §4: B stops and A forgets it — after two failed
/// probes, not before; B back on its port is in the table again, and A
/// serves a client the whole time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_relay_forgets_a_peer_that_stayed_away_and_takes_it_back_when_it_returns() {
    let dir = tempfile::tempdir().unwrap();
    let (port_a, port_b) = (free_udp_port(), free_udp_port());
    let a_listen: Multiaddr = format!("/ip4/127.0.0.1/udp/{port_a}/quic-v1")
        .parse()
        .unwrap();
    let a = spawn(relay_config_with(
        [61; 32],
        vec![],
        &dir.path().join("a.db"),
        SchedulerConfig::default(),
        |config| {
            config.listen = vec![a_listen.clone()];
            config.dead_peer = fast_reaper();
        },
    ))
    .await
    .unwrap();
    let a_peer = a.peer_id();
    let a_bootstrap = a_listen.with(libp2p::multiaddr::Protocol::P2p(a_peer));
    let b = spawn_b(port_b, vec![a_bootstrap.clone()], &dir.path().join("b.db")).await;
    let b_peer = b.peer_id();

    wait_table(&a, "A's table holds B", |peers| peers == 1).await;

    // Both alive and idle past the threshold: a connected peer is never touched.
    tokio::time::sleep(
        fast_reaper().dead_after + fast_reaper().probe_timeout + Duration::from_secs(5),
    )
    .await;
    let snap = a.admin_snapshot().await.unwrap();
    assert_eq!(
        snap.kad_evicted_peers_total, 0,
        "a live idle peer is not a dead one"
    );
    assert_eq!(snap.kad_peers, 1);

    b.shutdown().await;
    wait_evicted(&a, "A evicted the stopped B", |total| total == 1).await;
    let snap = a.admin_snapshot().await.unwrap();
    assert_eq!(snap.kad_peers, 0, "the eviction took B out of the table");

    // B back on the same port: its bootstrap dial puts it in A's table again.
    let b2 = spawn_b(port_b, vec![a_bootstrap.clone()], &dir.path().join("b.db")).await;
    assert_eq!(
        b2.peer_id(),
        b_peer,
        "the restarted relay keeps its identity"
    );
    wait_table(&a, "B is back in A's table", |peers| peers == 1).await;

    // A still serves: a client's handshake is accepted.
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_bootstrap]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a_peer).await;

    drop(client);
    b2.shutdown().await;
    a.shutdown().await;
}
