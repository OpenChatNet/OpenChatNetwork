//! Supplementary tests for matrix #5/#6 (docs/10 §5–§6).
//!
//! Existing evidence (conclusions verified, feeding the evidence matrix):
//! - `range_sync_rpc.rs::range_sync_rpc_requires_authenticated_relay_and_maps_errors`
//!   covers authentication and error mapping (including the known_message_ids
//!   257 -> 4006 cap).
//! - `pipeline::tests::range_sync_authorization_requires_relay_role_and_capability`
//!   (L1) covers the responder's rejection of unauthenticated / unnegotiated
//!   caps.
//! - Since M3.5.4 the scheduler auto-handshakes connected Relays, so the
//!   "connected but not handshaked" window does not exist at the integration
//!   level — this file's "not handshaked" leg asserts the "not connected ->
//!   transport rejection" form instead.

mod common;

use common::*;
use ocn_net::protocol::RANGE_SYNC_FEATURE;
use ocn_proto::v1::RelayRangeSyncRequest;
use ocn_relay::spawn as spawn_relay;

fn request(route: &[u8; 32], sync_id: &[u8]) -> RelayRangeSyncRequest {
    RelayRangeSyncRequest {
        route_id: route.to_vec(),
        window_start_ms: 0,
        window_end_ms: now_ms(),
        known_message_ids: vec![],
        after_local_sequence: 0,
        high_watermark: 0,
        max_messages: 100,
        max_bytes: 1_048_576,
        sync_id: sync_id.to_vec(),
        want_summary: false,
    }
}

async fn handshake_until_capped(requester: &ocn_relay::RelayHandle, responder: libp2p::PeerId) {
    for _ in 0..100 {
        if let Ok(response) = requester.handshake_peer(responder).await {
            if response.accepted && response.common_features.iter().any(|f| f == RANGE_SYNC_FEATURE) {
                return;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("relay-to-relay handshake with range-sync capability failed");
}

/// A Range Sync request to an unconnected Peer is rejected at the transport
/// layer (the integration-visible "not handshaked" form: it never even reaches
/// protocol handling) and produces no Store side effects.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_sync_to_unconnected_peer_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let b = spawn_relay(relay_config([2; 32], vec![], &dir.path().join("b.db"), fast_scheduler()))
        .await
        .unwrap();

    // Neither a nor b has a bootstrap: they never connect to each other.
    let outcome = a.range_sync(b.peer_id(), request(&route, b"gap")).await;
    match outcome {
        Ok(response) => {
            assert!(
                response.error.is_some(),
                "unauthenticated range sync must be rejected with an error code"
            );
        }
        Err(_) => {
            // transport-layer rejection (no connection) — equally "never enters sync handling".
        }
    }
    let b_db = dir.path().join("b.db");
    wait_for("b store stays empty", std::time::Duration::from_secs(1), || {
        count_rows(&b_db, "messages") == 0
    })
    .await;

    shutdown_all(vec![a, b]).await;
}

/// A Client-role peer (not a Relay) never enters any sync state machine even
/// with a healthy link: the handshake is accepted (Client<->Relay interaction
/// is legitimate), but the scheduler side has zero tasks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handshake_with_client_role_never_enters_sync_state_machine() {
    let dir = tempfile::tempdir().unwrap();

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    // The client's handshake is accepted, but its role is not Relay: a will not treat it as a sync peer.
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.pending_tasks, 0, "client peer must not enter pending");
    assert_eq!(metrics.active_tasks, 0, "client peer must not enter active");
    // Still true after one full anti-entropy period (not an artifact of not having triggered yet).
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.pending_tasks, 0);
    assert_eq!(metrics.active_tasks, 0);

    shutdown_all(vec![a]).await;
}

/// Matrix #6: a non-empty known_message_ids set (within the <=256 cap) is a
/// legal protocol input; the responder accepts it and ignores it under the
/// current semantics (the scheduler side produces an empty set); behavior is
/// identical to an empty set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_message_ids_nonempty_is_accepted_and_ignored() {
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
    submit_to(&client, a.peer_id(), &admin, &device, &route, b"known-ids").await;

    handshake_until_capped(&b, a.peer_id()).await;
    let mut req = request(&route, b"known");
    req.known_message_ids = vec![vec![0xAB; 32]; 100];
    let response = b.range_sync(a.peer_id(), req).await.expect("range sync succeeds");
    assert!(response.error.is_none(), "non-empty known ids must not error: {:?}", response.error);
    assert_eq!(response.returned_messages, 1, "responder ignores known ids under the cap and serves the page");

    shutdown_all(vec![a, b]).await;
}
