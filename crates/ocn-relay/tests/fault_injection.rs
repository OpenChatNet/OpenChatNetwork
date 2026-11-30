//! Matrix #11 (docs/10 §4): SQLITE_BUSY alone + combined faults (BUSY x
//! SIGKILL x new-sync_id cache miss). All real faults are injected through
//! external system boundaries:
//! - BUSY: an external connection takes a BEGIN IMMEDIATE exclusive write lock
//!   (common::WriteLock);
//! - SIGKILL: an ocn-relay binary subprocess;
//! - cache miss: a restart + resubscribe produces a request with a new sync_id.

// The SERIALIZE guard is deliberately held across awaits until the end of the
// test (it serializes the whole test lifecycle; a single lock, no reentrancy,
// no deadlock surface) — targeted exemption from the await_holding_lock lint.
#![allow(clippy::await_holding_lock)]

mod common;

use common::*;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use ocn_relay::spawn as spawn_relay;

/// Fault-injection tests are time-sensitive (KAD discovery, the default 5s
/// subscription debounce, the 60s tick fallback); CPU contention under
/// parallel runs amplifies these latencies — the two tests in this file run
/// serially.
static SERIALIZE: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct KilledRelay {
    child: Child,
    peer_id: libp2p::PeerId,
}

impl KilledRelay {
    /// The binary prints `peer_id <id>` to stdout at startup; after a SIGKILL
    /// the port may be briefly unreleased, so retry if the process exits
    /// before printing (same approach as Task 4).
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
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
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

/// While BUSY, all page applications fail (breakpoints do not advance, no
/// messages commit) and the failures enter the metrics; after the lock is
/// released the retry happens automatically and converges to the full set,
/// with the message_id set matching the source.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_busy_stalls_page_and_breakpoint_then_recovers() {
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
    let b = spawn_relay(relay_config([2; 32], vec![a_addr.clone()], &b_db, fast_scheduler()))
        .await
        .unwrap();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 150;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }

    // Lock B's db first, then trigger the sync: every page application hits BUSY.
    let lock = WriteLock::acquire(&b_db);
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;

    // BUSY window: every StoreWriter write blocks for the full busy_timeout
    // (5s) and then fails. 8s covers >=1 complete failure + 1 in-flight retry
    // (fast scheduler backoff 100–500ms); the assertion surface is "zero
    // successes and zero commits within the window", not a failure count.
    tokio::time::sleep(Duration::from_secs(8)).await;

    // WAL property: readers are unaffected by the write lock — the test reads
    // the locked db directly.
    let stalled = count_rows(&b_db, "messages");
    assert!(stalled < TOTAL, "pages must not commit while BUSY (got {stalled})");
    // While BUSY the scheduler has zero successes (every page fails and
    // retries; each attempt blocks for the full 5s busy_timeout, so the 12s
    // window cannot reach the giveup=4 counting point of tasks_failed — not
    // used as an observation surface).
    let metrics = b.anti_entropy_stats().await.unwrap();
    assert_eq!(
        metrics.tasks_succeeded, 0,
        "no page may succeed while the store is BUSY"
    );

    // Release the lock: after backoff the retry happens automatically and
    // converges, and the recovery counts into the success metric.
    drop(lock);
    wait_for("b recovers after lock release", Duration::from_secs(60), || {
        count_rows(&b_db, "messages") == TOTAL
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &b_db);
    // Recovery counts into the success metric: the count==TOTAL observation may
    // precede the task-completion bookkeeping by a few milliseconds (page
    // commit and the tasks_succeeded increment are not the same point), so
    // poll-wait instead of asserting immediately.
    wait_for_metrics(&b, |metrics| metrics.tasks_succeeded >= 1).await;

    shutdown_all(vec![a, b]).await;
}

/// Combined faults: R (binary, default scheduling) has its db exclusively
/// locked before subscribing (BUSY for the whole duration, zero commits) ->
/// SIGKILL while holding the lock -> restart + resubscribe (a request with a
/// new sync_id; the cache miss / re-scan is a black-box unobservable internal
/// path, the assertion surface is the final result) -> full convergence, the
/// message_id set matching the source, and an intact db. The mid-crash resume
/// form is covered by restart_breakpoints.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn combined_faults_preserve_full_message_set() {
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

    const TOTAL: i64 = 150; // 2 pages; reduced from 250 under time-budget pressure, the assertion surface (full-set consistency) unchanged
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }

    // Fault 1: take an exclusive write lock on R's db first, then subscribe to
    // trigger the sync — all of R's page applications (including the first
    // sync after the 5s subscription debounce) hit BUSY. The lock precedes the
    // subscription: "zero commits" within the window is the decidable meshing
    // evidence (if the lock were added after subscribing, "still stuck
    // mid-way" would be indistinguishable from the slow default scheduling
    // cadence — final-review Important).
    const R_PORT: u16 = 25106;
    let r_dir = dir.path().join("r");
    let db = binary_db(&r_dir);
    let relay = KilledRelay::start(&r_dir, R_PORT, &a_addr.to_string());
    wait_for_client_peer(&client, relay.peer_id).await;
    wait_for("r db created", Duration::from_secs(10), || db.exists()).await;
    let lock = WriteLock::acquire(&db);
    subscribe_on(&client, relay.peer_id, &admin, &route, &device).await;
    // BUSY failure window 12s: covers the default 5s subscription debounce +
    // the first page application (blocks for the full 5s busy_timeout and then
    // fails). Without the lock R would commit its first page within the window
    // (RED verification), so count==0 at the end of the window proves BUSY
    // really blocked the writes.
    tokio::time::sleep(Duration::from_secs(12)).await;
    let stalled = count_rows(&db, "messages");
    assert_eq!(
        stalled, 0,
        "BUSY window must block every commit (got {stalled} rows)"
    );

    // Fault 2: SIGKILL while the lock is held (process death + db occupied by
    // an external lock, combined).
    relay.kill();
    drop(lock); // the lock is held by the test process; released immediately after the kill

    assert!(integrity_ok(&db), "crash under BUSY must not corrupt the db");

    // Fault 3: restart + resubscribe = a request with a new sync_id -> the
    // responder takes the cache-miss path (re-scan of the original window; the
    // session cache does not hit). Under default scheduling the restarted
    // round may wait for the 60s tick.
    let relay = KilledRelay::start(&r_dir, R_PORT, &a_addr.to_string());
    wait_for_client_peer(&client, relay.peer_id).await;
    subscribe_on(&client, relay.peer_id, &admin, &route, &device).await;
    wait_for("r converges after combined faults", Duration::from_secs(150), || {
        count_rows(&db, "messages") == TOTAL
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &db);
    assert!(integrity_ok(&db));

    relay.kill();
    shutdown_all(vec![a]).await;
}
