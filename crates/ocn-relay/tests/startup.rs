use std::fs::File;
use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

struct RunningRelay {
    child: Child,
    peer_id: String,
    listen: Vec<String>,
}

impl RunningRelay {
    fn start(data_dir: &Path, log: &Path, extra: &[String]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_ocn-relay"))
            .arg("--data-dir")
            .arg(data_dir)
            .args(["--listen", "/ip4/127.0.0.1/udp/0/quic-v1"])
            .args(extra)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(File::create(log).unwrap())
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
        let mut peer_id = None;
        let mut listen = Vec::new();
        while Instant::now() < deadline {
            if let Ok(line) = rx.recv_timeout(Duration::from_millis(100)) {
                if let Some(id) = line.strip_prefix("peer_id ") {
                    peer_id = Some(id.to_string());
                } else if let Some(addr) = line.strip_prefix("listening ") {
                    listen.push(addr.to_string());
                }
                if peer_id.is_some() && !listen.is_empty() {
                    break;
                }
            }
        }
        let peer_id = peer_id.unwrap_or_else(|| panic!("relay did not start; log: {}", read(log)));
        RunningRelay { child, peer_id, listen }
    }

    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    fn is_running(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }
}

impl Drop for RunningRelay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn fresh_nested_data_dir_is_created_with_owner_only_permissions() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("not").join("yet").join("there");
    let log = root.path().join("relay.log");

    let relay = RunningRelay::start(&data_dir, &log, &[]);

    assert_eq!(mode(&data_dir), 0o700);
    assert_eq!(mode(&data_dir.join("identity")), 0o700);
    assert_eq!(mode(&data_dir.join("database")), 0o700);
    assert_eq!(mode(&data_dir.join("identity").join("node.key")), 0o600);
    assert_eq!(mode(&data_dir.join("database").join("relay.db")), 0o600);
    relay.kill();
}

#[test]
fn restart_after_sigkill_keeps_peer_id_and_database_intact() {
    let root = tempfile::tempdir().unwrap();
    let data_dir: PathBuf = root.path().join("relay");
    let log = root.path().join("relay.log");

    let first = RunningRelay::start(&data_dir, &log, &[]);
    let first_id = first.peer_id.clone();
    first.kill();

    let second = RunningRelay::start(&data_dir, &log, &[]);
    assert_eq!(second.peer_id, first_id, "node key must survive an unclean exit");
    second.kill();

    let db = rusqlite::Connection::open(data_dir.join("database").join("relay.db")).unwrap();
    let integrity: String = db
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
}

#[test]
fn two_relays_start_side_by_side_and_one_can_bootstrap_from_the_other() {
    let root = tempfile::tempdir().unwrap();
    let log_a = root.path().join("a.log");
    let log_b = root.path().join("b.log");

    let a = RunningRelay::start(&root.path().join("a"), &log_a, &[]);
    let a_addr = format!("{}", a.listen[0]);
    let mut b = RunningRelay::start(
        &root.path().join("b"),
        &log_b,
        &["--bootstrap".to_string(), format!("{a_addr}/p2p/{}", a.peer_id)],
    );

    assert_ne!(a.peer_id, b.peer_id);
    thread::sleep(Duration::from_secs(2));
    assert!(a.clone_running_check(), "relay a exited: {}", read(&log_a));
    assert!(b.is_running(), "relay b exited: {}", read(&log_b));
}

impl RunningRelay {
    fn clone_running_check(&self) -> bool {
        Command::new("kill")
            .args(["-0", &self.child.id().to_string()])
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }
}

//
// M3.5.5 Task 4：启动断点恢复（进程内 relay）
//

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// 预置一条断点行 → spawn relay → driver 启动恢复必须把它带回 pending
/// （metrics.restored_breakpoints == 1，docs/09 §2.4）。
/// 注：`updated_at_ms` 必须取当前时间——启动加载会过滤超过 TTL（24h）的
/// 行，brief 中的常量 `1` 会被当作已过期而跳过恢复。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn startup_restores_persisted_range_sync_breakpoints() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("relay.db");
    {
        let store = ocn_store::RelayStore::open(&path).unwrap();
        drop(store);
    }
    let peer = libp2p::PeerId::random();
    let mut sync_id = [0u8; 16];
    sync_id[..8].copy_from_slice(&500u64.to_be_bytes());
    let mut store = ocn_store::RelayStore::open(&path).unwrap();
    store
        .upsert_range_sync_breakpoint(&ocn_store::RangeSyncBreakpoint {
            peer_id: peer.to_bytes(),
            route_id: [0x42; 32],
            sync_id,
            high_watermark: 77,
            next_scan_sequence: 33,
            updated_at_ms: unix_now_ms(),
        })
        .unwrap();
    drop(store);

    let relay = ocn_relay::spawn(ocn_relay::RelayConfig {
        secret: [71; 32],
        listen: vec!["/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()],
        bootstrap: vec![],
        store_path: path.clone(),
        scheduler: ocn_relay::SchedulerConfig::default(),
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
    })
    .await
    .unwrap();

    // 先轮询至恢复完成（driver 存活且 restored 计数已置位），再等 >2 个
    // driver tick（500ms/次）后断言 pending 仍为 1——否则轮询会在首个 tick
    // 之前命中快照，观察不到逐出回归。无 bootstrap → 无 Peer → 恢复任务
    // 必须穿过任意次 Tick 存活（docs/09 §2.4）。
    let mut restore_done = false;
    for _ in 0..40 {
        if let Some(metrics) = relay.scheduler.metrics().await {
            if metrics.restored_breakpoints == 1 {
                restore_done = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(restore_done, "driver must load the persisted breakpoint on startup");
    tokio::time::sleep(Duration::from_millis(1_200)).await; // >2 driver ticks pass
    let metrics = relay.scheduler.metrics().await.expect("driver alive");
    assert_eq!(metrics.restored_breakpoints, 1, "persisted breakpoint must be restored as a pending task");
    assert_eq!(metrics.pending_tasks, 1, "restored task must survive the driver's periodic ticks");
    relay.shutdown().await;
}
