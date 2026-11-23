//! M3.6.4 overload protection (docs/03 §7): peer/route token buckets,
//! admission caps and quota eviction, end-to-end against a live relay.
//! Spawn-style test — run with --test-threads=1.

#[path = "common/mod.rs"]
mod common;

use std::path::Path;
use std::time::Duration;

use common::{
    envelope, fast_scheduler, relay_config_with, spawn_client_at, spawn_relay_retry, test_route,
    envelope_with_ticket, ticket_with_salt, wait_for_client_peer,
};
use libp2p::Multiaddr;
use ocn_relay::admin::AdminSnapshot;
use ocn_client::{spawn as spawn_client, ClientHandle};
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::derive_route;
use ocn_proto::v1::{CacheSyncRequest, RouteSubscribeRequest, SubmitStatus};
use prost::Message;

fn admin() -> RootIdentity {
    RootIdentity::from_secret([1; 32])
}

fn device_of(secret: u8) -> DeviceIdentity {
    DeviceIdentity::from_secret([secret; 32])
}

/// relay_config_with + a limits-only tune closure: every overload test
/// narrows exactly one gate and leaves the rest at production defaults.
fn limited_config(
    secret: [u8; 32],
    path: &Path,
    tune: impl FnOnce(&mut ocn_relay::ResourceLimits),
) -> ocn_relay::RelayConfig {
    relay_config_with(secret, vec![], path, fast_scheduler(), |config| {
        tune(&mut config.limits)
    })
}

async fn client_to(addr: Multiaddr, secret: [u8; 32]) -> ClientHandle {
    let client = spawn_client(spawn_client_at(secret, vec![addr])).await.unwrap();
    client
}

fn expect_rejected_code(response: ocn_proto::v1::MessageSubmitResponse, code: u32, what: &str) {
    assert_eq!(response.status, SubmitStatus::Rejected as i32, "{what}");
    assert_eq!(
        response.error.map(|e| e.code),
        Some(code),
        "{what}: wrong error code"
    );
}

/// Poll the snapshot until `pred` holds or panic with `desc`.
async fn eventually_snapshot<F>(relay: &ocn_relay::RelayHandle, desc: &str, mut pred: F)
where
    F: FnMut(&AdminSnapshot) -> bool,
{
    for _ in 0..200 {
        let snap = relay.admin_handle().snapshot().await.unwrap();
        if pred(&snap) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("snapshot condition never held: {desc}");
}

#[tokio::test]
async fn burst_submits_hit_peer_rate_limit_then_recover() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    // Peer bucket 2 msg/s (capacity 2), route bucket 1000 (never trips).
    // The bucket capacity equals the rate, so the burst must land inside
    // one refill interval (1/rate): at 2 msg/s that is 500 ms, well clear
    // of a few sequential submit round trips on a slow or loaded machine.
    const PEER_RATE: u32 = 2;
    let relay = spawn_relay_retry(|| {
        limited_config([21; 32], &dir.path().join("r.db"), |limits| {
            limits.peer_rate_limit_msg_per_sec = PEER_RATE;
            limits.route_rate_limit_msg_per_sec = 1000;
        })
    })
    .await;
    let addr = relay.addresses()[0].clone();
    let client = client_to(addr, [9; 32]).await;
    wait_for_client_peer(&client, relay.peer_id()).await;
    let (admin, device) = (admin(), device_of(9));

    // PEER_RATE rapid distinct submits exhaust the burst capacity...
    for i in 0..PEER_RATE {
        let env = envelope(&admin, &device, &route, format!("burst-{i}").as_bytes());
        let response = client.submit(relay.peer_id(), &env).await.unwrap();
        assert_ne!(
            response.status,
            SubmitStatus::Rejected as i32,
            "submit {i} must pass the peer bucket"
        );
    }
    // ...the next one inside the burst window is rate limited (3006)...
    let env = envelope(&admin, &device, &route, b"burst-5");
    let response = client.submit(relay.peer_id(), &env).await.unwrap();
    expect_rejected_code(response, 3006, "submit past the burst capacity must be rejected");
    // ...and after ~1.1s (two refill intervals) the bucket lazily
    // refills and passes again.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let env = envelope(&admin, &device, &route, b"burst-6");
    let response = client.submit(relay.peer_id(), &env).await.unwrap();
    assert_ne!(response.status, SubmitStatus::Rejected as i32, "post-refill submit passes");

    let snap = relay.admin_handle().snapshot().await.unwrap();
    assert_eq!(snap.peer_rate_limited_total, 1);
    assert_eq!(snap.route_rate_limited_total, 0);
    relay.shutdown().await;
}

#[tokio::test]
async fn duplicate_submit_does_not_burn_peer_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let relay = spawn_relay_retry(|| {
        limited_config([22; 32], &dir.path().join("r.db"), |limits| {
            limits.peer_rate_limit_msg_per_sec = 2;
            limits.route_rate_limit_msg_per_sec = 1000;
        })
    })
    .await;
    let addr = relay.addresses()[0].clone();
    let client = client_to(addr, [9; 32]).await;
    wait_for_client_peer(&client, relay.peer_id()).await;
    let (admin, device) = (admin(), device_of(9));

    // X burns 1; the duplicate early-returns BEFORE the gate and burns 0;
    // Y burns 2; Z finds the bucket empty and is rejected.
    let x = envelope(&admin, &device, &route, b"x");
    let response = client.submit(relay.peer_id(), &x).await.unwrap();
    assert_ne!(response.status, SubmitStatus::Rejected as i32);

    let duplicate = client.submit(relay.peer_id(), &x).await.unwrap();
    assert_eq!(duplicate.status, SubmitStatus::Duplicate as i32, "resubmit of X is a Duplicate");

    let y = envelope(&admin, &device, &route, b"y");
    let response = client.submit(relay.peer_id(), &y).await.unwrap();
    assert_ne!(response.status, SubmitStatus::Rejected as i32, "Y must pass: the duplicate burned no token");

    let z = envelope(&admin, &device, &route, b"z");
    let response = client.submit(relay.peer_id(), &z).await.unwrap();
    expect_rejected_code(response, 3006, "Z must be rejected with both tokens spent");
    relay.shutdown().await;
}

#[tokio::test]
async fn peer_bucket_is_dropped_on_disconnect() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let relay = spawn_relay_retry(|| {
        limited_config([23; 32], &dir.path().join("r.db"), |limits| {
            limits.peer_rate_limit_msg_per_sec = 1;
            limits.route_rate_limit_msg_per_sec = 1000;
        })
    })
    .await;
    let addr = relay.addresses()[0].clone();
    let client = client_to(addr, [9; 32]).await;
    wait_for_client_peer(&client, relay.peer_id()).await;
    let (admin, device) = (admin(), device_of(9));

    let env = envelope(&admin, &device, &route, b"m0");
    let response = client.submit(relay.peer_id(), &env).await.unwrap();
    assert_ne!(response.status, SubmitStatus::Rejected as i32);

    // Drop the client actor; the relay must observe the disconnect and
    // remove the peer's bucket (ConnectionClosed, num_established == 0).
    drop(client);
    eventually_snapshot(&relay, "connected_peers back to 0 after disconnect", |snap| {
        snap.connected_peers == 0
    })
    .await;

    // A fresh client with the SAME device (same PeerId, same bucket key)
    // submits again: accepted, because the bucket no longer exists.
    let client = client_to(relay.addresses()[0].clone(), [9; 32]).await;
    wait_for_client_peer(&client, relay.peer_id()).await;
    let env = envelope(&admin, &device, &route, b"m1");
    let response = client.submit(relay.peer_id(), &env).await.unwrap();
    assert_ne!(
        response.status,
        SubmitStatus::Rejected as i32,
        "fresh connection must start with a fresh bucket"
    );
    relay.shutdown().await;
}

#[tokio::test]
async fn route_level_limit_trips_independently() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    // Route bucket 2 msg/s shared across all peers; peer buckets 1000
    // (never trip). Three distinct devices submit to the SAME route. The
    // burst must land inside one refill interval (500 ms at 2 msg/s), so
    // the rate is kept low enough for sequential submits on a slow or
    // loaded machine.
    const ROUTE_RATE: u32 = 2;
    let relay = spawn_relay_retry(|| {
        limited_config([24; 32], &dir.path().join("r.db"), |limits| {
            limits.route_rate_limit_msg_per_sec = ROUTE_RATE;
            limits.peer_rate_limit_msg_per_sec = 1000;
        })
    })
    .await;
    let addr = relay.addresses()[0].clone();
    let admin = admin();

    // Connect all peers FIRST: client setup can take seconds, and a
    // mid-loop handshake would hand the last submit a freshly refilled
    // token. The submits themselves then fire back-to-back inside one
    // burst window.
    let mut clients = Vec::new();
    for i in 0..(ROUTE_RATE as u8 + 1) {
        let secret = [10 + i; 32];
        let client = client_to(addr.clone(), secret).await;
        wait_for_client_peer(&client, relay.peer_id()).await;
        clients.push((client, DeviceIdentity::from_secret(secret)));
    }

    for (i, (client, device)) in clients.iter().enumerate() {
        let env = envelope(&admin, device, &route, format!("rl-{i}").as_bytes());
        let response = client.submit(relay.peer_id(), &env).await.unwrap();
        if i < ROUTE_RATE as usize {
            assert_ne!(response.status, SubmitStatus::Rejected as i32, "submit {i} passes both gates");
        } else {
            expect_rejected_code(
                response,
                3006,
                "submit past the route burst capacity trips the ROUTE bucket, not the peer one",
            );
        }
    }

    let snap = relay.admin_handle().snapshot().await.unwrap();
    assert_eq!(snap.route_rate_limited_total, 1, "exactly one route-level rejection");
    assert_eq!(snap.peer_rate_limited_total, 0, "peer buckets were never consumed");
    relay.shutdown().await;
}

#[tokio::test]
async fn throttled_submits_do_not_create_the_route() {
    let dir = tempfile::tempdir().unwrap();
    let (admin, device) = (admin(), device_of(9));
    let route_a = test_route();
    let route_b = derive_route(&[0x43; 32], &[0x24; 32], &admin.public_key());
    // Peer rate 1: after the first submit the bucket is empty, so every
    // submit for unknown route B must be rejected BEFORE ensure_joined.
    let relay = spawn_relay_retry(|| {
        limited_config([25; 32], &dir.path().join("r.db"), |limits| {
            limits.peer_rate_limit_msg_per_sec = 1;
        })
    })
    .await;
    let addr = relay.addresses()[0].clone();
    let client = client_to(addr, [9; 32]).await;
    wait_for_client_peer(&client, relay.peer_id()).await;

    let env = envelope(&admin, &device, &route_a, b"a0");
    let response = client.submit(relay.peer_id(), &env).await.unwrap();
    assert_ne!(response.status, SubmitStatus::Rejected as i32);

    let t_b = ticket_with_salt(&admin, &route_b.route_id, &route_b.route_salt, &device);
    for i in 0..5 {
        let env = envelope_with_ticket(&admin, &device, &route_b.route_id, format!("b{i}").as_bytes(), 600, t_b.clone());
        let response = client.submit(relay.peer_id(), &env).await.unwrap();
        expect_rejected_code(response, 3006, &format!("B-submit {i} is peer-rate limited"));
    }

    eventually_snapshot(&relay, "route table holds A and only A", |snap| {
        snap.routes.len() == 1 && snap.routes[0].route == ocn_core::redact::fingerprint(&route_a)
    })
    .await;
    let snap = relay.admin_handle().snapshot().await.unwrap();
    assert_eq!(snap.peer_rate_limited_total, 5);
    relay.shutdown().await;
}

#[tokio::test]
async fn overloaded_admission_rejects_new_routes_with_3002() {
    let dir = tempfile::tempdir().unwrap();
    let (admin, device) = (admin(), device_of(9));
    let route_a = test_route();
    let route_b = derive_route(&[0x43; 32], &[0x24; 32], &admin.public_key());
    let relay = spawn_relay_retry(|| {
        limited_config([26; 32], &dir.path().join("r.db"), |limits| {
            limits.max_active_routes = 1;
        })
    })
    .await;
    let addr = relay.addresses()[0].clone();
    let client = client_to(addr, [9; 32]).await;
    wait_for_client_peer(&client, relay.peer_id()).await;

    // Route A takes the single slot.
    let env = envelope(&admin, &device, &route_a, b"a0");
    let response = client.submit(relay.peer_id(), &env).await.unwrap();
    assert_ne!(response.status, SubmitStatus::Rejected as i32);

    // Submit path: unknown route B is admission-rejected with 3002.
    let t_b = ticket_with_salt(&admin, &route_b.route_id, &route_b.route_salt, &device);
    let env = envelope_with_ticket(&admin, &device, &route_b.route_id, b"b0", 600, t_b.clone());
    let response = client.submit(relay.peer_id(), &env).await.unwrap();
    expect_rejected_code(response, 3002, "B-submit rejected at the route cap");

    // Group path: RouteSubscribe for B is refused with the same code.
    let request = RouteSubscribeRequest {
        route_id: route_b.route_id.to_vec(),
        ticket: Some(t_b),
        enable_realtime_push: false,
    };
    let response = client.subscribe(relay.peer_id(), request).await.unwrap();
    assert!(!response.accepted, "B subscription must be refused");
    assert_eq!(
        response.error.map(|e| e.code),
        Some(3002),
        "group admission must return OCN_3002"
    );

    // The existing route keeps accepting submits throughout.
    let env = envelope(&admin, &device, &route_a, b"a1");
    let response = client.submit(relay.peer_id(), &env).await.unwrap();
    assert_ne!(response.status, SubmitStatus::Rejected as i32, "route A unaffected by the cap");
    let snap = relay.admin_handle().snapshot().await.unwrap();
    assert_eq!(snap.routes.len(), 1, "routes: {:?}", snap.routes);
    assert_eq!(
        snap.routes_admission_rejected_total, 2,
        "one on_submit + one on_group refusal"
    );
    relay.shutdown().await;
}

#[tokio::test]
async fn quota_eviction_surfaces_as_cache_gap_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let relay = spawn_relay_retry(|| {
        // Cap = exactly two envelopes: three inserts force exactly one
        // eviction, deterministically (each envelope has the same size).
        let probe = {
            let (admin, device) = (admin(), device_of(9));
            envelope(&admin, &device, &route, b"probe")
        };
        let env_len = probe.encode_to_vec().len() as u64;
        limited_config([27; 32], &dir.path().join("r.db"), move |limits| {
            limits.max_route_bytes = 2 * env_len;
        })
    })
    .await;
    let addr = relay.addresses()[0].clone();
    let client = client_to(addr, [9; 32]).await;
    wait_for_client_peer(&client, relay.peer_id()).await;
    let (admin, device) = (admin(), device_of(9));

    let mut first_ticket = None;
    for payload in ["q0", "q1", "q2"] {
        let env = envelope(&admin, &device, &route, payload.as_bytes());
        let response = client.submit(relay.peer_id(), &env).await.unwrap();
        // M3.5 frozen boundary: apply_page EVICTS, never rejects the page.
        assert_ne!(response.status, SubmitStatus::Rejected as i32, "{payload} must be accepted");
        if first_ticket.is_none() {
            first_ticket = env.admission_ticket;
        }
    }

    eventually_snapshot(&relay, "quota eviction counters advance", |snap| {
        snap.quota_evicted_messages_total >= 1
    })
    .await;
    let snap = relay.admin_handle().snapshot().await.unwrap();
    assert_eq!(snap.quota_evicted_messages_total, 1, "exactly the oldest message evicted");
    // payload_size counts the relay's canonical re-encode, which differs
    // from the client's encode by a few proto bytes — take the size from
    // the surviving row (all messages carry the same-size payload).
    let stored_size: i64 = {
        let conn = rusqlite::Connection::open(dir.path().join("r.db")).unwrap();
        conn.query_row("SELECT payload_size FROM messages LIMIT 1", [], |r| r.get(0))
            .unwrap()
    };
    assert_eq!(snap.quota_evicted_bytes_total, stored_size as u64);

    // A client pull starting BEFORE the evicted sequence reports cache_gap.
    let sync = client
        .sync(
            relay.peer_id(),
            CacheSyncRequest {
                route_id: route.to_vec(),
                after_local_sequence: 0,
                max_messages: 100,
                max_bytes: 1_048_576,
                admission_ticket: Some(first_ticket.unwrap()),
                high_watermark: 0,
                sync_id: vec![9; 16],
                wanted_message_ids: vec![],
                window_start_ms: 0,
                window_end_ms: 0,
            },
        )
        .await
        .unwrap();
    assert!(sync.error.is_none(), "sync must not error: {:?}", sync.error);
    assert!(sync.cache_gap, "sync from 0 must surface the eviction as a cache gap");
    assert_eq!(sync.items.len(), 2, "only the two surviving messages come back");
    relay.shutdown().await;
}
