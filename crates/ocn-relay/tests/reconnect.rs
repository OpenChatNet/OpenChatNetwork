use std::net::UdpSocket;
use std::time::{Duration, Instant};

#[path = "common/mod.rs"]
mod common;

use common::relay_config_with;
use libp2p::Multiaddr;
use ocn_relay::{spawn, RelayHandle, SchedulerConfig};

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

async fn wait_for(description: &str, timeout: Duration, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for: {description}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_reconnects_to_bootstrap_after_the_network_drops_and_returns() {
    let dir = tempfile::tempdir().unwrap();
    let port = free_udp_port();
    let a_listen: Multiaddr = format!("/ip4/127.0.0.1/udp/{port}/quic-v1").parse().unwrap();

    let a = spawn(relay_config_with([51; 32], vec![], &dir.path().join("a.db"), SchedulerConfig::default(), |c| c.listen = vec![a_listen.clone()]))
    .await
    .unwrap();
    let a_peer = a.peer_id();
    let a_bootstrap = a_listen.with(libp2p::multiaddr::Protocol::P2p(a_peer));

    let b = spawn(relay_config_with([52; 32], vec![a_bootstrap.clone()], &dir.path().join("b.db"), SchedulerConfig::default(), |c| c.listen = vec!["/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()]))
    .await
    .unwrap();

    let started = Instant::now();
    wait_for("initial connection", Duration::from_secs(20), || b.connected_peers() == 1).await;
    println!("initial connection after {:?}", started.elapsed());

    a.shutdown().await;
    let dropped = Instant::now();
    wait_for("drop detected", Duration::from_secs(20), || b.connected_peers() == 0).await;
    println!("drop detected after {:?}", dropped.elapsed());

    let a2 = spawn_until_port_free(port, dir.path()).await;
    assert_eq!(a2.peer_id(), a_peer, "restarted relay keeps its identity");

    let restarted = Instant::now();
    wait_for("reconnect after restart", Duration::from_secs(60), || b.connected_peers() == 1).await;
    println!("reconnected after {:?}", restarted.elapsed());

    a2.shutdown().await;
    b.shutdown().await;
}

async fn spawn_until_port_free(port: u16, dir: &std::path::Path) -> RelayHandle {
    for _ in 0..50 {
        let attempt = spawn(relay_config_with(
            [51; 32],
            vec![],
            &dir.join("a.db"),
            SchedulerConfig::default(),
            |c| c.listen = vec![format!("/ip4/127.0.0.1/udp/{port}/quic-v1").parse().unwrap()],
        ))
        .await;
        if let Ok(handle) = attempt {
            return handle;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("port never became free for the restarted relay");
}
