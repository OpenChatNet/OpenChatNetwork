//! docs/13 §9.5 item 2: the loopback IPv6 topology end to end. An `auto`
//! relay and its public seed listen on `::1` only — AutoNAT tests a v6
//! candidate, the gate accepts a v6 address, a client bootstraps over v6 and
//! reaches the relay through it. Skips on a host without IPv6 loopback.

use std::path::Path;
use std::time::{Duration, Instant};

use libp2p::{Multiaddr, PeerId};
use ocn_client::{spawn as spawn_client, ClientHandle, RelayInfo};
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_proto::v1::HandshakeResponse;
use ocn_relay::admin::AdminSnapshot;
use ocn_relay::{DiscoverySettings, RelayConfig, RelayHandle, RelayRole};

#[path = "common/mod.rs"]
mod common;

use common::{
    fast_scheduler, relay_config_with, spawn_client_at, spawn_relay_retry, submit_to, test_route,
    ADMIN_SEED,
};

const V6_LOOPBACK: &str = "/ip6/::1/udp/0/quic-v1";

fn v6_config(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
    role: RelayRole,
) -> RelayConfig {
    relay_config_with(secret, bootstrap, path, fast_scheduler(), |config| {
        config.listen = vec![V6_LOOPBACK.parse().unwrap()];
        config.discovery = DiscoverySettings {
            role,
            external_addresses: Vec::new(),
            autonat: true,
            autonat_probe_interval: Duration::from_millis(500),
            mdns: Some(false),
            upnp: false,
        };
    })
}

async fn snapshot_when(
    relay: &RelayHandle,
    what: &str,
    predicate: impl Fn(&AdminSnapshot) -> bool,
) -> AdminSnapshot {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut last = relay.admin_snapshot().await.expect("admin snapshot");
    while Instant::now() < deadline {
        if predicate(&last) {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        last = relay.admin_snapshot().await.expect("admin snapshot");
    }
    panic!(
        "{what} not reached: nat_status {} announcing {} listen_failures {:?}",
        last.nat_status, last.announcing, last.listen_failures
    );
}

async fn handshake_eventually(client: &ClientHandle, relay: &RelayHandle) -> HandshakeResponse {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match client.handshake(relay.peer_id()).await {
            Ok(response) if response.accepted => return response,
            Ok(response) => panic!("handshake rejected by {}: {response:?}", relay.peer_id()),
            Err(_e) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(200)).await
            }
            Err(e) => panic!("handshake never succeeded with {}: {e}", relay.peer_id()),
        }
    }
}

async fn discover_until(client: &ClientHandle, expected: &[PeerId]) -> Vec<RelayInfo> {
    for _ in 0..80 {
        let found = client.discover_relays().await.unwrap();
        if expected
            .iter()
            .all(|p| found.iter().any(|r| &r.peer_id == p))
        {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("discovery did not find all expected relays {expected:?}");
}

#[tokio::test]
async fn auto_relay_is_confirmed_listed_and_served_over_ipv6() {
    if std::net::TcpListener::bind("[::1]:0").is_err() {
        eprintln!("SKIP: this host has no IPv6 loopback");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let seed = spawn_relay_retry(|| {
        v6_config(
            [26; 32],
            vec![],
            &dir.path().join("seed.db"),
            RelayRole::Public,
        )
    })
    .await;
    let auto = spawn_relay_retry(|| {
        v6_config(
            [27; 32],
            vec![seed.addresses()[0].clone()],
            &dir.path().join("auto.db"),
            RelayRole::Auto,
        )
    })
    .await;
    assert!(
        seed.addresses()[0].to_string().starts_with("/ip6/::1/"),
        "v6 only: {:?}",
        seed.addresses()
    );

    // AutoNAT tests the v6 candidate and the gate accepts the v6 address.
    let listed = snapshot_when(&auto, "AutoNAT confirmation over IPv6", |s| {
        s.nat_status == "PUBLIC" && s.announcing
    })
    .await;
    assert_eq!(listed.advertised_addresses.len(), 1);
    assert!(
        listed.advertised_addresses[0].starts_with("/ip6/"),
        "the advertisement carries the v6 address: {:?}",
        listed.advertised_addresses
    );
    assert_eq!(listed.kad_mode, "server");

    // A client that bootstraps over v6 discovers the relay and reaches it
    // through the v6 address alone.
    let client = spawn_client(spawn_client_at([28; 32], vec![seed.addresses()[0].clone()]))
        .await
        .unwrap();
    discover_until(&client, &[seed.peer_id(), auto.peer_id()]).await;
    assert!(handshake_eventually(&client, &auto).await.accepted);
    submit_to(
        &client,
        auto.peer_id(),
        &RootIdentity::from_secret(ADMIN_SEED),
        &DeviceIdentity::from_secret([28; 32]),
        &test_route(),
        b"over ipv6",
    )
    .await;
    for relay in [seed, auto] {
        relay.shutdown().await;
    }
}
