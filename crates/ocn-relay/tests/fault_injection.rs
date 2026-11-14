//! 矩阵 #11（docs/10 §4）：SQLITE_BUSY 单项 + 组合故障（BUSY × SIGKILL ×
//! 新 sync_id 缓存 miss）。真实故障全部经外部系统边界注入：
//! - BUSY：外部连接 BEGIN IMMEDIATE 排他写锁（common::WriteLock）；
//! - SIGKILL：ocn-relay 二进制子进程；
//! - 缓存 miss：重启 + 重新订阅产生新 sync_id 的请求。

// SERIALIZE 守卫有意跨 await 持有至测试结束（串行化整条测试生命周期，
// 单锁无重入、无死锁面）——await_holding_lock 告警定向豁免。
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

/// 故障注入测试对时间敏感（KAD 发现、默认 5s 订阅防抖、60s tick 兜底），
/// 并行运行时 CPU 争用会放大这些延迟——本文件两条测试串行执行。
static SERIALIZE: std::sync::Mutex<()> = std::sync::Mutex::new(());

struct KilledRelay {
    child: Child,
    peer_id: libp2p::PeerId,
}

impl KilledRelay {
    /// 二进制启动时在 stdout 打印 `peer_id <id>`；SIGKILL 后端口可能短暂
    /// 未释放，进程在打印前退出即重试（Task 4 同款）。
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

    /// SIGKILL：不给进程任何清理机会。
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

/// 兜底：panic 路径不能留下孤儿进程——它占着固定端口，会毒化后续测试运行。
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

/// BUSY 期间页应用全部失败（断点不推进、消息不落库）、失败进入指标；
/// 锁释放后自动重试并收敛到全量、message_id 集合与源一致。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sqlite_busy_stalls_page_and_breakpoint_then_recovers() {
    let _guard = SERIALIZE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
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

    // 先锁 B 的库，再触发同步：所有页应用都会撞 BUSY。
    let lock = WriteLock::acquire(&b_db);
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;

    // BUSY 窗口：StoreWriter 每次写阻塞满 busy_timeout(5s) 后失败。
    // 8s 覆盖 ≥1 次完整失败 + 1 次在飞重试（fast scheduler 退避 100–500ms）；
    // 断言面是「窗口内零成功、零提交」，不数失败次数。
    tokio::time::sleep(Duration::from_secs(8)).await;

    // WAL 性质：读者不受写锁影响——测试直读被锁库。
    let stalled = count_rows(&b_db, "messages");
    assert!(stalled < TOTAL, "pages must not commit while BUSY (got {stalled})");
    // BUSY 期间调度器零成功（页全部失败重试；每次尝试阻塞满 5s busy_timeout，
    // 12s 窗口内到不了 giveup=4 次的 tasks_failed 计数点——不以其为观测面）。
    let metrics = b.anti_entropy_stats().await.unwrap();
    assert_eq!(
        metrics.tasks_succeeded, 0,
        "no page may succeed while the store is BUSY"
    );

    // 释放锁：退避后自动重试并收敛，且恢复计入成功指标。
    drop(lock);
    wait_for("b recovers after lock release", Duration::from_secs(60), || {
        count_rows(&b_db, "messages") == TOTAL
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &b_db);
    // 恢复计入成功指标：count==TOTAL 的观测可能先于任务完成记账几毫秒
    //（页提交与 tasks_succeeded 递增非同一点），轮询等待而非立即断言。
    wait_for_metrics(&b, |metrics| metrics.tasks_succeeded >= 1).await;

    shutdown_all(vec![a, b]).await;
}

/// 组合故障：R（二进制，默认调度）订阅前库即被排他锁（全程 BUSY、零提交）
/// → 持锁 SIGKILL → 重启 + 重新订阅（新 sync_id 请求；缓存 miss/重扫为
/// 黑盒不可观测的内部路径，断言面是最终结果）→ 全量收敛、message_id
/// 集合与源一致、库完好。半程崩溃续传形态由 restart_breakpoints 覆盖。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn combined_faults_preserve_full_message_set() {
    let _guard = SERIALIZE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 150; // 2 页；时长预算所迫自 250 下调，断言面（全量集合一致）不变
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }

    // 故障 1：先对 R 的库上排他写锁，再订阅触发同步——R 的全部页应用
    // （含订阅防抖 5s 后的首次同步）都撞 BUSY。锁先于订阅：窗口内
    // 「零提交」才是可判定的咬合证据（若锁在订阅后补上，「仍卡在半程」
    // 与默认调度节奏慢无法区分——终审 Important）。
    const R_PORT: u16 = 25106;
    let r_dir = dir.path().join("r");
    let db = binary_db(&r_dir);
    let relay = KilledRelay::start(&r_dir, R_PORT, &a_addr.to_string());
    wait_for_client_peer(&client, relay.peer_id).await;
    wait_for("r db created", Duration::from_secs(10), || db.exists()).await;
    let lock = WriteLock::acquire(&db);
    subscribe_on(&client, relay.peer_id, &admin, &route, &device).await;
    // BUSY 失败窗口 12s：覆盖默认 5s 订阅防抖 + 首次页应用（阻塞满
    // 5s busy_timeout 后失败）。无锁对照下 R 会在窗口内提交首页（RED
    // 验证），因此窗口末 count==0 证明 BUSY 真实拦截了写入。
    tokio::time::sleep(Duration::from_secs(12)).await;
    let stalled = count_rows(&db, "messages");
    assert_eq!(
        stalled, 0,
        "BUSY window must block every commit (got {stalled} rows)"
    );

    // 故障 2：持锁期间 SIGKILL（进程死亡 + 库被外锁占用的组合）。
    relay.kill();
    drop(lock); // 锁由测试进程持有，kill 后立即释放

    assert!(integrity_ok(&db), "crash under BUSY must not corrupt the db");

    // 故障 3：重启 + 重新订阅 = 新 sync_id 的请求 → 响应方走缓存 miss 路径
    // （原始窗口重扫；会话缓存不命中）。默认调度下重启轮可能等 60s tick。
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
