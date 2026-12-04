//! docs/13 §9.6 Phase 2-B acceptance: the three gate phases of an `auto`
//! relay, driven by a fake UPnP event source — no gateway is contacted.

use std::path::Path;
use std::time::{Duration, Instant};

use libp2p::{Multiaddr, PeerId};
use ocn_client::{spawn as spawn_client, ClientHandle, RelayInfo};
use ocn_proto::v1::HandshakeResponse;
use ocn_relay::admin::AdminSnapshot;
use ocn_relay::{DiscoverySettings, MappingEvent, RelayConfig, RelayHandle, RelayRole};

#[path = "common/mod.rs"]
mod common;

use common::{fast_scheduler, relay_config_with, spawn_client_at, spawn_relay_retry};

/// AutoNAT on, 500 ms probe cadence, mDNS and UPnP off: mapping events are
/// injected through `RelayHandle::inject_mapping_event`.
fn gate_config(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
    role: RelayRole,
) -> RelayConfig {
    relay_config_with(secret, bootstrap, path, fast_scheduler(), |config| {
        config.discovery = DiscoverySettings {
            role,
            external_addresses: Vec::new(),
            autonat: true,
            autonat_probe_interval: Duration::from_millis(500),
            // Fixtures keep mDNS off (spec §9.6 isolation); UPnP stays off so
            // no real gateway interferes with the injected events.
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
        "{what} not reached: nat_status {} announcing {} upnp_status {}",
        last.nat_status, last.announcing, last.upnp_status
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

/// docs/13 §9.6: mapping + AutoNAT confirmation → announce and switch to
/// Server; expiry → withdraw and back to Client; the same address mapped
/// again → restored. A different address mapped after the withdrawal stays
/// unlisted: AutoNAT v2 tests each candidate once (Review Focus 3 and 4).
#[tokio::test]
async fn upnp_mapping_withdraw_and_remap_follow_the_gate() {
    let dir = tempfile::tempdir().unwrap();
    let seed = spawn_relay_retry(|| {
        gate_config(
            [23; 32],
            vec![],
            &dir.path().join("seed.db"),
            RelayRole::Public,
        )
    })
    .await;
    let auto = spawn_relay_retry(|| {
        gate_config(
            [24; 32],
            vec![seed.addresses()[0].clone()],
            &dir.path().join("auto.db"),
            RelayRole::Auto,
        )
    })
    .await;

    // The fixture runs no UPnP: whatever follows is injected.
    let started = auto.admin_snapshot().await.unwrap();
    assert_eq!(started.upnp_status, "disabled");

    // Phase 1 — AutoNAT confirms the loopback address: announced, a DHT server.
    let listed = snapshot_when(&auto, "AutoNAT confirmation", |s| {
        s.nat_status == "PUBLIC" && s.announcing
    })
    .await;
    assert_eq!(
        listed.kad_mode, "server",
        "docs/13 §9.4: an announcing auto relay is a DHT server"
    );
    assert_eq!(
        listed.advertised_addresses.len(),
        1,
        "the confirmed address is the advertised one"
    );
    let confirmed: Multiaddr = listed.advertised_addresses[0].parse().expect("a multiaddr");

    // Phase 2 — the mapping expires: withdrawn at once, back to a client.
    auto.inject_mapping_event(MappingEvent::Expired(confirmed.clone()));
    let withdrawn = snapshot_when(&auto, "withdrawal after the mapping expired", |s| {
        !s.announcing
    })
    .await;
    assert_eq!(
        withdrawn.nat_status, "UNKNOWN",
        "expired is neither confirmed nor failed"
    );
    assert_eq!(withdrawn.kad_mode, "client");
    assert!(
        withdrawn.advertised_addresses.is_empty(),
        "{:?}",
        withdrawn.advertised_addresses
    );

    // A different address mapped: not a verdict, and AutoNAT never retests.
    auto.inject_mapping_event(MappingEvent::Mapped(
        "/ip4/203.0.113.9/tcp/4002".parse().unwrap(),
    ));
    for _ in 0..10 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let snapshot = auto.admin_snapshot().await.unwrap();
        assert!(
            !snapshot.announcing,
            "a mapping for an address AutoNAT never confirmed must not list the relay"
        );
        assert_eq!(snapshot.kad_mode, "client");
    }
    let mapped = auto.admin_snapshot().await.unwrap();
    assert_eq!(
        mapped.upnp_status, "mapped",
        "the status reports the mapping although it lists nothing"
    );

    // Phase 3 — the same address mapped again: restored without a new probe.
    auto.inject_mapping_event(MappingEvent::Mapped(confirmed.clone()));
    let restored = snapshot_when(
        &auto,
        "restoration after the same address was mapped again",
        |s| s.announcing,
    )
    .await;
    assert_eq!(restored.nat_status, "PUBLIC");
    assert_eq!(restored.kad_mode, "server");
    assert_eq!(restored.advertised_addresses, vec![confirmed.to_string()]);

    // The client side of the contract: a peer that only knows the seed can
    // reach the restored relay.
    let client = spawn_client(spawn_client_at([25; 32], vec![seed.addresses()[0].clone()]))
        .await
        .unwrap();
    discover_until(&client, &[seed.peer_id(), auto.peer_id()]).await;
    assert!(handshake_eventually(&client, &auto).await.accepted);
    for relay in [seed, auto] {
        relay.shutdown().await;
    }
}
