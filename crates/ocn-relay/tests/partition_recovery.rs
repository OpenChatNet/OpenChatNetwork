//! Matrix #1/#2 (docs/10 §5): partition (a peer disappears for a while) and
//! disconnect-reconnect recovery.
//! Two hard acceptance criteria: after recovery no new message is needed as a
//! trigger; convergence has zero skips and zero duplicates.
//!
//! Orchestration point: the requester B needs to be resubscribed by the client
//! after the restart — B uses a fixed port (both PeerId and address are
//! unchanged after restart, so the client's old address stays valid).

// The SERIALIZE guard is deliberately held across awaits until the end of the
// test (it serializes the whole test lifecycle; a single lock, no reentrancy,
// no deadlock surface) — targeted exemption from the await_holding_lock lint.
#![allow(clippy::await_holding_lock)]

mod common;

use common::*;
use ocn_relay::spawn as spawn_relay;
use ocn_relay::RelayHandle;

/// The two tests each spin up a full A/B/client swarm (with the same identity
/// seeds); run in parallel, CPU contention causes occasional QUIC dial
/// DialFailure (same rationale as the SERIALIZE convention in the other
/// integration test files of this repo) — run serially.
static SERIALIZE: std::sync::Mutex<()> = std::sync::Mutex::new(());

const TOTAL_FIRST: i64 = 120;  // spans 2 pages
const TOTAL_SECOND: i64 = 130; // added on A's side during the partition

/// B uses a fixed port (same secret + same db: the address is unchanged after
/// restart, so the client needs no address refresh).
fn b_config(a_addr: &libp2p::Multiaddr, db: &std::path::Path, port: u16) -> ocn_relay::RelayConfig {
    relay_config_with([2; 32], vec![a_addr.clone()], db, fast_scheduler(), |c| {
        c.listen = vec![loopback_port(port)];
    })
}

async fn spawn_b(a_addr: &libp2p::Multiaddr, db: &std::path::Path, port: u16) -> RelayHandle {
    spawn_relay_retry(|| b_config(a_addr, db, port)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_recovery_converges_without_new_messages() {
    let _guard = SERIALIZE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b_db = dir.path().join("b.db");
    let b = spawn_b(&a_addr, &b_db, 25101).await;
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    for i in 0..TOTAL_FIRST {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;
    wait_for("b converges to first batch", std::time::Duration::from_secs(60), || {
        count_rows(&b_db, "messages") == TOTAL_FIRST
    })
    .await;

    // —— Partition: B disappears (shutdown = removed from the network, connection dropped) ——
    b.shutdown().await;

    // During the partition a new batch of messages arrives on A's side (B misses all of them).
    for i in 0..TOTAL_SECOND {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("p{i}").as_bytes()).await;
    }

    // —— Network recovery: B restarts with the same identity, db, and address, and resubscribes ——
    let b2 = spawn_b(&a_addr, &b_db, 25101).await;
    wait_for_client_peer(&client, b2.peer_id()).await;
    subscribe_on(&client, b2.peer_id(), &admin, &route, &device).await;

    // After recovery A produces no new messages at all: convergence can only rely on handshake/subscribe events + tick.
    wait_for("b converges after partition heal", std::time::Duration::from_secs(60), || {
        count_rows(&b_db, "messages") == TOTAL_FIRST + TOTAL_SECOND
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &b_db);

    shutdown_all(vec![a, b2]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn midflight_disconnect_resumes_from_breakpoint_without_new_messages() {
    let _guard = SERIALIZE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b_db = dir.path().join("b.db");
    let b = spawn_b(&a_addr, &b_db, 25102).await;
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 400; // 4 pages, widening the "page committed but not yet converged" observation window (reduced from 600 under time-budget pressure; the multi-page window is kept)
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    // Let A's gossip cache forget the batch (five heartbeats of one
    // second) before B subscribes. Otherwise gossip hands B the newest
    // hundred-odd messages first, and the window below holds two sources
    // mixed; with the cache empty B can only be filled by Range Sync —
    // what this test is about.
    tokio::time::sleep(std::time::Duration::from_secs(8)).await;
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;

    // Disconnect mid-sync: wait specifically for the state "at least one page
    // has committed (the breakpoint row lands in the same transaction as the
    // page) but convergence has not happened" — looking only at
    // 0 < count < TOTAL would catch gossip trickles (at that point no
    // range-sync page has committed, and having no breakpoint is legitimate).
    // Range Sync alone: a page of 100 every few seconds, so about 12 s
    // in name — several times that under the memory pressure of a full
    // run. The message on a timeout carries the last counts seen and
    // when rows first appeared, so the next failure says whether it was
    // slow or something else.
    let started = std::time::Instant::now();
    let mut first_rows_after = None;
    let (mut breakpoints, mut messages);
    loop {
        breakpoints = count_rows(&b_db, "range_sync_breakpoints");
        messages = count_rows(&b_db, "messages");
        if messages > 0 && first_rows_after.is_none() {
            first_rows_after = Some(started.elapsed().as_secs());
        }
        if breakpoints >= 1 && messages > 0 && messages < TOTAL {
            break;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(120),
            "no page-committed partial sync within 120 s: breakpoints={breakpoints} messages={messages} of {TOTAL}, first rows after {:?} s",
            first_rows_after
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    b.shutdown().await;
    let partial = count_rows(&b_db, "messages");
    // A breakpoint row must exist (a partial page committed; the breakpoint is persisted in the same transaction, docs/09 §2.2).
    assert!(
        count_rows(&b_db, "range_sync_breakpoints") >= 1,
        "partial sync must leave a persisted breakpoint (got {partial} messages)"
    );

    // Recovery: restart + resubscribe; zero new messages on A's side.
    let b2 = spawn_b(&a_addr, &b_db, 25102).await;
    wait_for_client_peer(&client, b2.peer_id()).await;
    subscribe_on(&client, b2.peer_id(), &admin, &route, &device).await;
    wait_for("b resumes to full set", std::time::Duration::from_secs(60), || {
        count_rows(&b_db, "messages") == TOTAL
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &b_db);

    shutdown_all(vec![a, b2]).await;
}
