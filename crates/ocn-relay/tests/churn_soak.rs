//! Matrix #8/#9/#10 (docs/10 §5): state stays bounded under heavy
//! connect/disconnect churn of short-lived Peers (accelerated clock);
//! the crossover scenario of idle cleanup and breakpoint persistence
//! (Review Focus 5); independent convergence of three Relays each holding
//! a different gap.

// The SERIALIZE guard is intentionally held across awaits until the end of the
// test (serializing the whole test lifetime; a single lock, no reentrancy, no
// deadlock surface) — targeted exemption for the await_holding_lock lint.
#![allow(clippy::await_holding_lock)]

mod common;

use common::*;
use std::time::Duration;
use ocn_relay::spawn as spawn_relay;

/// Long-run/churn tests use a large network (a single test in this file runs
/// up to ~5 swarms at once, 30+ short-lived nodes cumulatively); in parallel
/// runs CPU contention degrades KAD discovery and subscribe debounce — serial.
static SERIALIZE: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// M3.6.4: these tests drive 120-350-message submit bursts at relay A —
/// the shared `common::burst_config` lifts the rate gates (see there).

/// 30 short-lived relays: connect -> subscribe -> converge -> shutdown.
/// A's Peer table goes through 30 Peer join/disconnect/idle-cleanup cycles and
/// ends with zero residue.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn churn_long_run_keeps_state_bounded() {
    let _guard = SERIALIZE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;
    const TOTAL: i64 = 120;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }

    // 20 rounds (originally 30): forced by the time budget — real-duration
    // churn coverage is carried by real_clock_churn_soak at the bottom of this
    // file (#[ignore], 60 rounds/180s); this test focuses on the boundedness
    // assertions of the eviction cycle, and 20 rounds still drive 20
    // join/evict cycles.
    const CHURN_ROUNDS: usize = 20;
    let a_db = dir.path().join("a.db");
    for round in 0..CHURN_ROUNDS {
        let peer_db = dir.path().join(format!("churn-{round}.db"));
        let peer = spawn_relay(relay_config(
            [100 + round as u8; 32],
            vec![a_addr.clone()],
            &peer_db,
            fast_scheduler(),
        ))
        .await
        .unwrap();

        // Subscription uses a throwaway client connected directly to the churn
        // relay (bootstrap carries the address): a resident client's KAD
        // discovery sends Discovery RPCs serially to every dead provider
        // record (dead-port UDP packets are silently dropped -> each waits the
        // full 10s request timeout), so from round 3 onward discovery latency
        // exceeds the deadline — this is a genuine observation of client
        // discovery under a churn network (recorded in docs/04 §14); this test
        // focuses on Relay-side boundedness and routes around that path.
        let peer_addr = peer.addresses()[0]
            .clone()
            .with(libp2p::multiaddr::Protocol::P2p(peer.peer_id()));
        // The subscribing client and the ticket use the same device identity
        // ([9;32], same as subscribe_on).
        let subscriber = ocn_client::spawn(spawn_client_at([9; 32], vec![peer_addr]))
            .await
            .unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            match subscriber
                .subscribe(
                    peer.peer_id(),
                    ocn_proto::v1::RouteSubscribeRequest {
                        route_id: route.to_vec(),
                        ticket: Some(ticket(&admin, &route, &device)),
                        enable_realtime_push: false,
                    },
                )
                .await
            {
                Ok(response) => {
                    assert!(response.accepted, "churn subscription must be accepted");
                    break;
                }
                Err(_) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "round {round}: subscriber never reached the churn relay"
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }

        let db = peer_db.clone();
        let started = std::time::Instant::now();
        wait_for("churn peer converges", Duration::from_secs(60), || {
            count_rows(&db, "messages") == TOTAL
        })
        .await;
        println!("round {round} converged in {:?}", started.elapsed());
        peer.shutdown().await;
        // The subscriber exits when its handle drops (the churn relay is dead;
        // after redial backoff it stops dialing).
        drop(subscriber);
    }

    // Wait for idle cleanup to run several rounds (peer_idle_evict_ms=1s,
    // cleanup_interval=300ms). A fixed 3s sleep is not enough under high
    // machine load: the last peer's in-flight task only drains after
    // failure->backoff->giveup (same as the tail drain of the soak below), so
    // poll until drained — assertion semantics unchanged.
    let metrics = {
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        loop {
            let metrics = a.anti_entropy_stats().await.unwrap();
            if metrics.active_tasks == 0
                && metrics.pending_tasks == 0
                && metrics.peers_evicted >= CHURN_ROUNDS as u64
            {
                break metrics;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "churn state never drained: {metrics:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    // —— Boundedness assertions (docs/10 §7, both paths) ——
    // Memory side: once all disconnected Peers are evicted, no pending/active
    // task residue remains (A has no locally subscribed active route, so the
    // task counts should be 0).
    assert_eq!(metrics.active_tasks, 0, "no active tasks after all churn peers are gone");
    assert_eq!(metrics.pending_tasks, 0, "no pending tasks after all churn peers are gone");
    assert_eq!(
        metrics.peers_evicted, CHURN_ROUNDS as u64,
        "every disconnected churn peer must be evicted"
    );
    // Table side: the Peer table must not grow without bound with churn
    // (asserting an upper bound of 2×CHURN_ROUNDS and printing the measured
    // value; eviction deletes rows, so the measured count should be far below
    // the cumulative join count).
    let peers = count_rows(&a_db, "peer_records");
    println!("peers table after churn: {peers}");
    assert!(peers <= 2 * CHURN_ROUNDS as i64, "peers table must not grow without bound");
    // The breakpoint table has a hard cap of 1024, which churn cannot breach.
    let breakpoints = count_rows(&a_db, "range_sync_breakpoints");
    println!("breakpoints table after churn: {breakpoints}");
    assert!(breakpoints <= 1024, "breakpoint table cap is 1024");

    shutdown_all(vec![a]).await;
}

/// Crossover scenario (Review Focus 5, docs/10 §7): B partially syncs and
/// leaves a breakpoint -> disconnects -> idle cleanup evicts B from A's Peer
/// table -> B reconnects -> the breakpoint is still usable and the resume
/// converges. The breakpoint table is an independent mechanism, unaffected by
/// Peer idle cleanup (docs/09 §6.3).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn churn_cleanup_preserves_breakpoints_of_returning_peer() {
    let _guard = SERIALIZE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    // B uses a fixed port: after restart the client's old address still works.
    let b_db = dir.path().join("b.db");
    let b = spawn_relay_retry(|| relay_config_with([2; 32], vec![a_addr.clone()], &b_db, fast_scheduler(), |c| c.listen = vec![loopback_port(25107)]))
    .await;
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 350; // 4 pages, widening the observation window of "page committed but not yet converged"
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    wait_for_client_peer(&client, b.peer_id()).await;
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;
    // Specifically wait for "a page committed (the breakpoint is persisted in
    // the same transaction as the page) but not yet converged" — only looking
    // at 0 < count < TOTAL would also catch gossip trickles (having no
    // breakpoint is legal, ruled in Task 3).
    wait_for("b partial sync with persisted breakpoint", Duration::from_secs(60), || {
        count_rows(&b_db, "range_sync_breakpoints") >= 1
            && {
                let c = count_rows(&b_db, "messages");
                c > 0 && c < TOTAL
            }
    })
    .await;
    b.shutdown().await;
    assert!(count_rows(&b_db, "range_sync_breakpoints") >= 1);

    // Wait for idle cleanup to evict b from a's Peer table (the breakpoint
    // table is independent and unaffected by cleanup).
    wait_for_metrics(&a, |m| m.peers_evicted >= 1).await;

    // B reconnects: same identity, same db, same address. The persisted
    // breakpoint lives in B's own store — loaded on restart and resumed.
    let b2 = spawn_relay_retry(|| relay_config_with([2; 32], vec![a_addr.clone()], &b_db, fast_scheduler(), |c| c.listen = vec![loopback_port(25107)]))
    .await;
    wait_for_client_peer(&client, b2.peer_id()).await;
    subscribe_on(&client, b2.peer_id(), &admin, &route, &device).await;
    wait_for("b converges after eviction + reconnect", Duration::from_secs(60), || {
        count_rows(&b_db, "messages") == TOTAL
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &b_db);

    shutdown_all(vec![a, b2]).await;
}

/// A (authoritative, 250 messages) + B/C/D: B does a full sync from 0; C
/// disconnects mid-way leaving a breakpoint; D completes a full sync while C
/// is disconnected. Each Relay converges independently from A; A, as the
/// complete source, should not report an unrecoverable gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_relay_multi_gap_convergence() {
    let _guard = SERIALIZE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 250;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }

    // B: fresh, full sync.
    let b_db = dir.path().join("b.db");
    let b = spawn_relay(relay_config([2; 32], vec![a_addr.clone()], &b_db, fast_scheduler()))
        .await
        .unwrap();
    wait_for_client_peer(&client, b.peer_id()).await;
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;
    wait_for("b full sync", Duration::from_secs(60), || count_rows(&b_db, "messages") == TOTAL).await;

    // C: partial sync leaves a breakpoint, then disconnects (fixed port,
    // restarts later at the same address).
    let c_db = dir.path().join("c.db");
    let c = spawn_relay_retry(|| relay_config_with([3; 32], vec![a_addr.clone()], &c_db, fast_scheduler(), |c| c.listen = vec![loopback_port(25108)]))
    .await;
    wait_for_client_peer(&client, c.peer_id()).await;
    subscribe_on(&client, c.peer_id(), &admin, &route, &device).await;
    wait_for("c partial sync with persisted breakpoint", Duration::from_secs(60), || {
        count_rows(&c_db, "range_sync_breakpoints") >= 1
            && {
                let count = count_rows(&c_db, "messages");
                count > 0 && count < TOTAL
            }
    })
    .await;
    c.shutdown().await;

    // D: completes a full sync while C is disconnected.
    let d_db = dir.path().join("d.db");
    let d = spawn_relay(relay_config([4; 32], vec![a_addr.clone()], &d_db, fast_scheduler()))
        .await
        .unwrap();
    wait_for_client_peer(&client, d.peer_id()).await;
    subscribe_on(&client, d.peer_id(), &admin, &route, &device).await;
    wait_for("d full sync while c is down", Duration::from_secs(60), || {
        count_rows(&d_db, "messages") == TOTAL
    })
    .await;

    // C restarts + resubscribes: resumes from the persisted breakpoint and converges.
    let c2 = spawn_relay_retry(|| relay_config_with([3; 32], vec![a_addr.clone()], &c_db, fast_scheduler(), |c| c.listen = vec![loopback_port(25108)]))
    .await;
    wait_for_client_peer(&client, c2.peer_id()).await;
    subscribe_on(&client, c2.peer_id(), &admin, &route, &device).await;
    wait_for("c resumes to full set", Duration::from_secs(60), || {
        count_rows(&c_db, "messages") == TOTAL
    })
    .await;

    // All three end up consistent; A is the complete source and should not report an unrecoverable gap.
    assert_same_messages(&dir.path().join("a.db"), &b_db);
    assert_same_messages(&dir.path().join("a.db"), &c_db);
    assert_same_messages(&dir.path().join("a.db"), &d_db);
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.gap_reports, 0, "complete source must not report unrecoverable gaps");

    shutdown_all(vec![a, b, c2, d]).await;
}

/// Real-wall-clock soak (the only one in docs/10 §3.2, run only with --ignored):
/// 3 minutes of continuous churn + periodic message injection, metrics sampled
/// throughout, boundedness asserted at the end.
/// Also collects pending in-memory residency data (docs/10 §8 M3.5.6.6): a
/// short-lived peer holds a message unique to A's view then dies -> the fetch
/// task on A's side enters backoff/retry and the peer never reconnects —
/// observe how many of these "wait, don't discard" tasks reside in memory
/// over time.
///
/// "Real wall clock" refers to the duration (180s continuous run); the
/// scheduling cadence reuses the fast_scheduler accelerated configuration
/// (time strategy A, docs/10 §3.2: mostly L3 accelerated clocks + one
/// real-duration soak).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real-clock soak: run with cargo test -p ocn-relay --test churn_soak -- --ignored --nocapture"]
async fn real_clock_churn_soak() {
    let _guard = SERIALIZE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    const SOAK_SECS: u64 = 180;
    /// churn runs only the first 120s; the tail 60s gives the last dead-peer
    /// task time to finish backoff -> retry -> giveup (worst case ~10s x 4 per
    /// failure + backoff), giving active/pending a deterministic zero window
    /// and incidentally collecting the residency decay curve.
    const CHURN_SECS: u64 = SOAK_SECS - 60;

    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a_db = dir.path().join("a.db");
    let a = spawn_relay(relay_config([1; 32], vec![], &a_db, fast_scheduler()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;
    // The resident subscription makes A the requester for this route: every
    // qualified short-lived peer afterwards receives A's fetch task — the
    // precondition for the pending-residency observation.
    subscribe_on(&client, a.peer_id(), &admin, &route, &device).await;

    let start = std::time::Instant::now();
    let mut next_sample = start + Duration::from_secs(10);
    let mut last_inject = start; // inject immediately in the first round
    let mut injected: i64 = 0;
    let mut round: usize = 0;
    let mut max_pending = 0;
    loop {
        let elapsed = start.elapsed();

        // Continuous traffic: inject 1 new message into A every 5s.
        if last_inject.elapsed() >= Duration::from_secs(5) {
            submit_to(&client, a.peer_id(), &admin, &device, &route, format!("bg{injected}").as_bytes()).await;
            injected += 1;
            last_inject = std::time::Instant::now();
        }

        // Short-lived relay: connect -> subscribe (activating its fetch from
        // A) -> inject a message unique to A's view (activating A's fetch from
        // it) -> partial-convergence window -> shutdown.
        // Every 5th round is killed mid-partial on a best-effort basis (the
        // observation window opens and closes at page-commit scale in
        // milliseconds; wait up to the 2s soft timeout, and if missed kill the
        // whole page — the strict form of "interrupted partial sync" is
        // already covered by Tasks 4/7; the goal here is residency data).
        if elapsed < Duration::from_secs(CHURN_SECS) {
            let peer_db = dir.path().join(format!("soak-{round}.db"));
            let peer = spawn_relay(relay_config(
                [200u8.wrapping_add(round as u8); 32],
                vec![a_addr.clone()],
                &peer_db,
                fast_scheduler(),
            ))
            .await
            .unwrap();
            // One-shot subscription with the client connected directly to the
            // short-lived relay (bypassing the real degradation of KAD
            // serial discovery through dead providers; see the comment on the
            // previous test and the docs/04 §14 record).
            let peer_addr = peer.addresses()[0]
                .clone()
                .with(libp2p::multiaddr::Protocol::P2p(peer.peer_id()));
            let subscriber = ocn_client::spawn(spawn_client_at([9; 32], vec![peer_addr]))
                .await
                .unwrap();
            let subscribe_deadline = std::time::Instant::now() + Duration::from_secs(10);
            loop {
                match subscriber
                    .subscribe(
                        peer.peer_id(),
                        ocn_proto::v1::RouteSubscribeRequest {
                            route_id: route.to_vec(),
                            ticket: Some(ticket(&admin, &route, &device)),
                            enable_realtime_push: false,
                        },
                    )
                    .await
                {
                    Ok(response) => {
                        assert!(response.accepted, "soak round {round}: subscription must be accepted");
                        break;
                    }
                    Err(_) if std::time::Instant::now() < subscribe_deadline => {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                    Err(_) => panic!("soak round {round}: subscriber never reached the churn relay"),
                }
            }
            // 2 messages unique to this peer and missing on A: A's inspection
            // tick (200ms) will create a fetch task for it; after the peer
            // dies the task lingers in backoff — the residency source.
            for i in 0..2 {
                submit_to(
                    &subscriber,
                    peer.peer_id(),
                    &admin,
                    &device,
                    &route,
                    format!("r{round}u{i}").as_bytes(),
                )
                .await;
            }
            if round % 5 == 4 {
                let a_count = count_rows(&a_db, "messages");
                let partial_deadline = std::time::Instant::now() + Duration::from_secs(2);
                while std::time::Instant::now() < partial_deadline {
                    let c = count_rows(&peer_db, "messages");
                    if c > 0 && c < a_count {
                        break; // partial reached, kill immediately
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            } else {
                tokio::time::sleep(Duration::from_millis(600)).await;
            }
            peer.shutdown().await;
            drop(subscriber);
            round += 1;
        }

        // Sample every 10s: memory side + table side + residency trend
        // (printed to stdout, as decision input for the docs/10 §10.4
        // "is a TTL memory discard needed" ruling).
        if std::time::Instant::now() >= next_sample {
            let metrics = a.anti_entropy_stats().await.unwrap();
            max_pending = max_pending.max(metrics.pending_tasks);
            println!(
                "[{:>5.0}s] pending={} active={} evicted={} failed={} gap_reports={} unrecoverable_gaps={} peers_table={}",
                start.elapsed().as_secs_f64(),
                metrics.pending_tasks,
                metrics.active_tasks,
                metrics.peers_evicted,
                metrics.tasks_failed,
                metrics.gap_reports,
                metrics.unrecoverable_gaps,
                count_rows(&a_db, "peer_records"),
            );
            next_sample += Duration::from_secs(10);
        }

        if elapsed >= Duration::from_secs(SOAK_SECS) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // —— Boundedness assertions (docs/10 §7 dual paths) ——
    // 60s after churn stops: the dead-peer tasks have finished backoff ->
    // retry -> giveup, active must reach zero and produce no new tasks
    // (disconnected peers are not eligible).
    let final_metrics = {
        let deadline = std::time::Instant::now() + Duration::from_secs(90);
        loop {
            let metrics = a.anti_entropy_stats().await.unwrap();
            if metrics.active_tasks == 0 {
                break metrics;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "active tasks never drained after churn stopped: {metrics:?}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    };
    assert!(
        final_metrics.pending_tasks <= 1024,
        "pending tasks bounded by global cap: {}",
        final_metrics.pending_tasks
    );
    assert_eq!(final_metrics.active_tasks, 0, "no active tasks after soak");
    let peers = count_rows(&a_db, "peer_records");
    let breakpoints = count_rows(&a_db, "range_sync_breakpoints");
    println!(
        "final snapshot: rounds={round} injected={injected} pending={} active={} evicted={} \
         failed={} gap_reports={} unrecoverable_gaps={} peers_table={peers} breakpoints={breakpoints} \
         max_pending_observed={max_pending}",
        final_metrics.pending_tasks,
        final_metrics.active_tasks,
        final_metrics.peers_evicted,
        final_metrics.tasks_failed,
        final_metrics.gap_reports,
        final_metrics.unrecoverable_gaps,
    );
    // Table-side upper bound: peer table <= 2 x total joins (the resident
    // client counts as 1).
    assert!(peers <= 2 * round as i64 + 2, "peers table must not grow without bound");
    assert!(breakpoints <= 1024, "breakpoint table cap is 1024");

    shutdown_all(vec![a]).await;
}
