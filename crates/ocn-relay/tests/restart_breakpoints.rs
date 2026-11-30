//! Matrix #3/#4 (docs/10 §5): real process crashes (SIGKILL, no graceful
//! shutdown) x 3 consecutive cycles, each resuming from the persisted
//! breakpoint, ending with zero skips and zero duplicates and an intact db;
//! the requester is idempotent across restarts.
//! The crash target is the ocn-relay binary (same pattern as startup.rs; the
//! node key is persisted, so the PeerId is unchanged after restart; --listen
//! uses a fixed port, so the address is also unchanged and the client's old
//! address stays valid); the source Relay and the client use in-process spawn
//! (fast scheduler, resident).
//! The binary uses the default SchedulerConfig — SIGKILL verification should
//! not depend on the accelerated clock in the first place.

mod common;

use common::*;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use ocn_relay::spawn as spawn_relay;

struct KilledRelay {
    child: Child,
    peer_id: libp2p::PeerId,
}

impl KilledRelay {
    /// The binary prints `peer_id <id>` to stdout at startup (main.rs:36) —
    /// the test cannot know the node key in advance, so capture it from
    /// stdout. After a SIGKILL the port may be briefly unreleased
    /// (spawn_relay_retry handles the same race): retry if the process exits
    /// before printing.
    fn start(data_dir: &Path, listen_port: u16, bootstrap: &str) -> Self {
        for _ in 0..40 {
            let mut child = Command::new(env!("CARGO_BIN_EXE_ocn-relay"))
                .arg("--data-dir").arg(data_dir)
                .args(["--listen", &format!("/ip4/127.0.0.1/udp/{listen_port}/quic-v1")])
                .args(["--bootstrap", bootstrap])
                .env("RUST_LOG", "warn")
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();

            let (tx, rx) = mpsc::channel();
            let stdout = child.stdout.take().unwrap();
            thread::spawn(move || {
                for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                    if tx.send(line).is_err() {
                        break;
                    }
                }
            });

            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                match rx.recv_timeout(Duration::from_millis(200)) {
                    Ok(line) => {
                        if let Some(id) = line.strip_prefix("peer_id ") {
                            let peer_id: libp2p::PeerId = id.parse().unwrap();
                            return KilledRelay { child, peer_id };
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        if Instant::now() >= deadline {
                            let _ = child.kill();
                            let _ = child.wait();
                            panic!("relay never printed peer_id within 20s");
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => break, // process exited: retry
                }
            }
            let _ = child.kill();
            let _ = child.wait();
            thread::sleep(Duration::from_millis(250));
        }
        panic!("relay binary failed to start (bind failure? port {listen_port})");
    }

    /// SIGKILL: give the process no chance to clean up.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

/// Safety net: the panic path must not leave an orphan process — it would hold
/// the fixed port and poison later test runs.
impl Drop for KilledRelay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn binary_db(data_dir: &Path) -> PathBuf {
    data_dir.join("database").join("relay.db")
}

fn integrity_ok(path: &Path) -> bool {
    let conn = rusqlite::Connection::open(path).unwrap();
    let result: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    result == "ok"
}

/// Each cycle: inject a new batch -> restart the binary R (same data-dir:
/// PeerId/address/breakpoints all carry over) -> client resubscribes (route
/// eligibility is in-memory state, lost on restart) -> observe mid-way
/// progress (or full convergence) -> SIGKILL. Under default scheduling (5s
/// subscription debounce) each cycle takes about 10–15s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_sigkill_cycles_resume_from_persisted_breakpoints() {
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

    const BATCH: i64 = 120;
    const CYCLES: i64 = 3;
    const R_PORT: u16 = 25104;
    let r_dir = dir.path().join("r1");
    let db = binary_db(&r_dir);

    for cycle in 0..CYCLES {
        for i in 0..BATCH {
            submit_to(&client, a.peer_id(), &admin, &device, &route, format!("c{cycle}m{i}").as_bytes()).await;
        }
        // Stock present before this cycle starts: resume-from-restart must
        // produce new progress **beyond the stock** to count (otherwise cycles
        // 2/3 would exit immediately on the previous cycle's leftover data,
        // verifying nothing).
        let baseline = if db.exists() { count_rows(&db, "messages") } else { 0 };

        let relay = KilledRelay::start(&r_dir, R_PORT, &a_addr.to_string());
        wait_for_client_peer(&client, relay.peer_id).await;
        subscribe_on(&client, relay.peer_id, &admin, &route, &device).await;

        // Observation window: wait for "new progress appearing this cycle"
        // (page granularity 100, so a typical mid-way state is a 100/200/...
        // page boundary; gossip trickles in a few extra messages, which does
        // not change the criterion).
        // If progress jumps straight to full, still SIGKILL as usual — the
        // breakpoint/idempotency paths keep being verified in later cycles.
        // The default-scheduling anti_entropy_interval=60s is the event-level
        // fallback trigger after a restart (in practice the restarted cycle's
        // progress appeared at ~57s): the deadline must fit a whole tick plus
        // handshake/discovery overhead.
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            assert!(Instant::now() < deadline, "cycle {cycle}: no new progress within 60s");
            let count = if db.exists() { count_rows(&db, "messages") } else { 0 };
            if count > baseline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        relay.kill();
        // Verify immediately after the SIGKILL: the WAL db must be intact and openable.
        assert!(db.exists(), "cycle {cycle}: database must exist after kill");
        assert!(integrity_ok(&db), "SIGKILL must not corrupt the database (cycle {cycle})");
    }

    // 4th start: no more crashes; wait for final convergence to the full 3x120.
    let relay = KilledRelay::start(&r_dir, R_PORT, &a_addr.to_string());
    wait_for_client_peer(&client, relay.peer_id).await;
    subscribe_on(&client, relay.peer_id, &admin, &route, &device).await;
    wait_for("final convergence after 3 crashes", Duration::from_secs(240), || {
        count_rows(&db, "messages") == CYCLES * BATCH
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &db);
    assert!(integrity_ok(&db));

    relay.kill();
    shutdown_all(vec![a]).await;
}

/// Requester restart: the restored breakpoint carries the original sync_id;
/// the re-sent identical request either hits the replay cache or, on a miss,
/// re-scans from the original cursor — both paths must be exactly idempotent
/// (zero additions, zero duplicates).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_sync_id_after_requester_restart_replays_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b_db = dir.path().join("b.db");
    // The client needs to reach the restarted b directly: fixed port (25104 is taken by the binary test).
    let b_config = |a_addr: &libp2p::Multiaddr| {
        relay_config_with([2; 32], vec![a_addr.clone()], &b_db, fast_scheduler(), |c| {
            c.listen = vec![loopback_port(25105)];
        })
    };
    let b = spawn_relay_retry(|| b_config(&a_addr)).await;
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 150;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;
    wait_for("b fully synced", Duration::from_secs(60), || {
        count_rows(&b_db, "messages") == TOTAL
    })
    .await;

    // Graceful shutdown (what is verified here is restart idempotency, not a
    // crash) -> restart with the same identity, db, and address.
    b.shutdown().await;
    let b2 = spawn_relay_retry(|| b_config(&a_addr)).await;
    wait_for_client_peer(&client, b2.peer_id()).await;
    subscribe_on(&client, b2.peer_id(), &admin, &route, &device).await;

    // Wait for the replayed sync cycle to complete (leaving no room for a
    // false verdict). A fixed 3s sleep is not enough under high machine load
    // (the assertion ran before the replay task finished; reproduced in
    // practice), so poll-wait on tasks_succeeded instead — the assertion
    // semantics are unchanged.
    wait_for_metrics(&b2, |metrics| metrics.tasks_succeeded >= 1).await;
    assert_eq!(count_rows(&b_db, "messages"), TOTAL, "restart replay must not duplicate");
    assert_same_messages(&dir.path().join("a.db"), &b_db);

    shutdown_all(vec![a, b2]).await;
}
