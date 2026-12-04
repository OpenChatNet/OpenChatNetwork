//! docs/13 §7 Phase 1 acceptance: only a relay that may be a public relay
//! shows up in DHT discovery; the others still serve whoever dials them.

use std::path::Path;
use std::time::{Duration, Instant};

use libp2p::{Multiaddr, PeerId};
use ocn_client::{spawn as spawn_client, ClientHandle, RelayInfo};
use ocn_proto::v1::HandshakeResponse;
use ocn_relay::admin::AdminSnapshot;
use ocn_relay::{DiscoverySettings, RelayConfig, RelayHandle, RelayRole};

#[path = "common/mod.rs"]
mod common;

use common::{fast_scheduler, relay_config, relay_config_with, spawn_client_at, spawn_relay_retry};

/// `role` + AutoNAT client on/off, probe cadence shortened for the test.
fn role_config(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
    role: RelayRole,
    autonat: bool,
) -> RelayConfig {
    relay_config_with(secret, bootstrap, path, fast_scheduler(), |config| {
        config.discovery = DiscoverySettings {
            role,
            external_addresses: Vec::new(),
            autonat,
            autonat_probe_interval: Duration::from_millis(500),
            // Fixtures keep mDNS off: unset would follow the `lan` / `auto`
            // role and turn it on, and only tests/lan_discovery.rs may run
            // mDNS (spec §9.6 isolation).
            mdns: Some(false),
            upnp: false,
        };
    })
}

/// Poll the admin snapshot until `predicate` holds; panics with the last
/// snapshot otherwise.
async fn snapshot_when(relay: &RelayHandle, what: &str, predicate: impl Fn(&AdminSnapshot) -> bool) -> AdminSnapshot {
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut last = relay.admin_snapshot().await.expect("admin snapshot");
    while Instant::now() < deadline {
        if predicate(&last) {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        last = relay.admin_snapshot().await.expect("admin snapshot");
    }
    panic!("{what} not reached: nat_status {} announcing {}", last.nat_status, last.announcing);
}

/// The client dials its bootstrap at spawn; the first handshake may race
/// the dial, so transport errors retry until the deadline.
async fn handshake_eventually(client: &ClientHandle, relay: &RelayHandle) -> HandshakeResponse {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match client.handshake(relay.peer_id()).await {
            Ok(response) if response.accepted => return response,
            Ok(response) => panic!("handshake rejected by {}: {response:?}", relay.peer_id()),
            Err(_e) if Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(200)).await,
            Err(e) => panic!("handshake never succeeded with {}: {e}", relay.peer_id()),
        }
    }
}

async fn discover_until(client: &ClientHandle, expected: &[PeerId]) -> Vec<RelayInfo> {
    for _ in 0..80 {
        let found = client.discover_relays().await.unwrap();
        if expected.iter().all(|p| found.iter().any(|r| &r.peer_id == p)) {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("discovery did not find all expected relays {expected:?}");
}

/// docs/13 §2 rule 1: over `rounds` discovery passes the relays in `hidden`
/// must never come back as DHT providers.
async fn assert_never_discovered(client: &ClientHandle, hidden: &[PeerId], rounds: usize) {
    for _ in 0..rounds {
        let found = client.discover_relays().await.expect("discovery query");
        let names: Vec<String> = found.iter().map(|r| r.peer_id.to_string()).collect();
        for relay in hidden {
            assert!(!found.iter().any(|r| &r.peer_id == relay), "{relay} must never be a DHT provider: {names:?}");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn shutdown_all(relays: Vec<RelayHandle>) {
    for relay in relays {
        relay.shutdown().await;
    }
}

/// Review Focus 2: a relay listening on an unroutable address with no
/// `external_addresses` is still listed; only the address list of its
/// advertisement goes empty (clients never read it).
#[tokio::test]
async fn public_relay_is_announced_and_its_advertisement_drops_loopback() {
    let dir = tempfile::tempdir().unwrap();
    let relay = spawn_relay_retry(|| relay_config([1; 32], vec![], &dir.path().join("public.db"), fast_scheduler())).await;
    let snapshot = relay.admin_snapshot().await.unwrap();
    assert!(snapshot.announcing, "role = public announces by declaration");
    assert_eq!(snapshot.nat_status, "UNKNOWN", "DiscoverySettings::default runs no probes");
    assert!(
        snapshot.advertised_addresses.is_empty(),
        "a loopback listen address must not leak into a public advertisement: {:?}",
        snapshot.advertised_addresses
    );
    // The handle still reports the dialable listen address to the operator.
    assert_eq!(relay.addresses().len(), 1);
    assert!(relay.addresses()[0].to_string().starts_with("/ip4/127.0.0.1/"));
    relay.shutdown().await;
}

#[tokio::test]
async fn external_addresses_replace_listen_addresses_in_the_advertisement() {
    let dir = tempfile::tempdir().unwrap();
    let relay = spawn_relay_retry(|| {
        relay_config_with([2; 32], vec![], &dir.path().join("ext.db"), fast_scheduler(), |config| {
            config.discovery.external_addresses = vec!["/dns4/relay.example.com/udp/4001/quic-v1".parse().unwrap()];
        })
    })
    .await;
    let snapshot = relay.admin_snapshot().await.unwrap();
    assert!(snapshot.announcing);
    assert_eq!(snapshot.advertised_addresses, vec!["/dns4/relay.example.com/udp/4001/quic-v1".to_string()]);
    relay.shutdown().await;
}

#[tokio::test]
async fn lan_and_private_relays_never_show_up_in_discovery() {
    let dir = tempfile::tempdir().unwrap();
    let seed = spawn_relay_retry(|| relay_config([3; 32], vec![], &dir.path().join("seed.db"), fast_scheduler())).await;
    let seed_addr = seed.addresses()[0].clone();
    let lan = spawn_relay_retry(|| role_config([4; 32], vec![seed_addr.clone()], &dir.path().join("lan.db"), RelayRole::Lan, true)).await;
    let private =
        spawn_relay_retry(|| role_config([5; 32], vec![seed_addr.clone()], &dir.path().join("private.db"), RelayRole::Private, false)).await;
    snapshot_when(&lan, "lan relay connected to the seed", |s| s.connected_peers >= 1).await;
    snapshot_when(&private, "private relay connected to the seed", |s| s.connected_peers >= 1).await;

    let lan_snapshot = lan.admin_snapshot().await.unwrap();
    assert!(!lan_snapshot.announcing, "role = lan never announces");
    assert_eq!(lan_snapshot.nat_status, "UNKNOWN", "role = lan runs no probes");
    assert!(
        lan_snapshot.advertised_addresses.is_empty(),
        "the LAN advertisement drops the loopback listen address: {:?}",
        lan_snapshot.advertised_addresses
    );
    let private_snapshot = private.admin_snapshot().await.unwrap();
    assert!(!private_snapshot.announcing, "role = private never announces");
    assert!(private_snapshot.advertised_addresses.is_empty(), "private addresses never leave a public-reachability advertisement");

    // A client that only knows the seed lists the seed, never the other two.
    let client = spawn_client(spawn_client_at([6; 32], vec![seed_addr.clone()])).await.unwrap();
    discover_until(&client, &[seed.peer_id()]).await;
    assert!(handshake_eventually(&client, &seed).await.accepted);
    assert_never_discovered(&client, &[lan.peer_id(), private.peer_id()], 8).await;

    // ...yet both serve a client that knows their address.
    let direct = spawn_client(spawn_client_at([7; 32], vec![lan.addresses()[0].clone(), private.addresses()[0].clone()]))
        .await
        .unwrap();
    assert!(handshake_eventually(&direct, &lan).await.accepted);
    assert!(handshake_eventually(&direct, &private).await.accepted);
    shutdown_all(vec![seed, lan, private]).await;
}

/// Review Focus 3 / spec §3 row B: the auto role is listed only after the
/// AutoNAT server (the public seed) dialed its address back.
#[tokio::test]
async fn auto_role_announces_once_autonat_confirms_the_address() {
    let dir = tempfile::tempdir().unwrap();
    let seed = spawn_relay_retry(|| role_config([8; 32], vec![], &dir.path().join("seed.db"), RelayRole::Public, true)).await;
    let auto =
        spawn_relay_retry(|| role_config([9; 32], vec![seed.addresses()[0].clone()], &dir.path().join("auto.db"), RelayRole::Auto, true)).await;

    let listed = snapshot_when(&auto, "AutoNAT confirmation", |s| s.nat_status == "PUBLIC" && s.announcing).await;
    assert_eq!(listed.advertised_addresses.len(), 1, "the confirmed address is the advertised one");

    let client = spawn_client(spawn_client_at([10; 32], vec![seed.addresses()[0].clone()])).await.unwrap();
    discover_until(&client, &[seed.peer_id(), auto.peer_id()]).await;
    assert!(handshake_eventually(&client, &auto).await.accepted);
    shutdown_all(vec![seed, auto]).await;
}

/// Review Focus 3: an auto relay with nothing that can confirm an address
/// stays unlisted — and still serves whoever dials it.
#[tokio::test]
async fn auto_role_without_autonat_stays_unlisted_but_serves() {
    let dir = tempfile::tempdir().unwrap();
    let seed = spawn_relay_retry(|| role_config([11; 32], vec![], &dir.path().join("seed.db"), RelayRole::Public, true)).await;
    let auto = spawn_relay_retry(|| role_config([12; 32], vec![seed.addresses()[0].clone()], &dir.path().join("auto.db"), RelayRole::Auto, false))
        .await;
    snapshot_when(&auto, "auto relay connected to the seed", |s| s.connected_peers >= 1).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let snapshot = auto.admin_snapshot().await.unwrap();
    assert!(!snapshot.announcing, "no probe, no verdict, no announcement");
    assert_eq!(snapshot.nat_status, "UNKNOWN");

    let client = spawn_client(spawn_client_at([13; 32], vec![seed.addresses()[0].clone()])).await.unwrap();
    discover_until(&client, &[seed.peer_id()]).await;
    assert_never_discovered(&client, &[auto.peer_id()], 6).await;

    let direct = spawn_client(spawn_client_at([14; 32], vec![auto.addresses()[0].clone()])).await.unwrap();
    assert!(handshake_eventually(&direct, &auto).await.accepted);
    shutdown_all(vec![seed, auto]).await;
}

/// FR-4: the AutoNAT verdict is a watchdog under `role = public` — once the
/// probes report, the relay keeps announcing and its advertisement still
/// names its addresses (a failed probe cannot withdraw a declared listing).
#[tokio::test]
async fn public_role_keeps_announcing_when_autonat_reports() {
    let dir = tempfile::tempdir().unwrap();
    let seed = spawn_relay_retry(|| role_config([15; 32], vec![], &dir.path().join("seed.db"), RelayRole::Public, true)).await;
    let relay =
        spawn_relay_retry(|| role_config([16; 32], vec![seed.addresses()[0].clone()], &dir.path().join("public.db"), RelayRole::Public, true))
            .await;

    let snapshot = snapshot_when(&relay, "AutoNAT confirmation", |s| s.nat_status == "PUBLIC").await;
    assert!(snapshot.announcing, "role = public keeps announcing whatever the probes said");
    assert!(
        !snapshot.advertised_addresses.is_empty(),
        "the advertisement still lists the relay's addresses: {:?}",
        snapshot.advertised_addresses
    );
    shutdown_all(vec![seed, relay]).await;
}
