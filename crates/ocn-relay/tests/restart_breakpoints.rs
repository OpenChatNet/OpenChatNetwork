//! 矩阵 #3/#4（docs/10 §5）：真实进程崩溃（SIGKILL，无优雅关闭）× 连续 3 轮，
//! 每轮从持久断点续传，最终零跳过零重复、库完好；请求方跨重启幂等。
//! 崩溃目标用 ocn-relay 二进制（startup.rs 同款模式；节点密钥落盘，重启后
//! PeerId 不变；--listen 固定端口，重启后地址也不变，client 旧地址有效）；
//! 源 Relay 与客户端用进程内 spawn（fast scheduler，常驻）。
//! 二进制用默认 SchedulerConfig——SIGKILL 验证本来就不该依赖加速时钟。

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
    /// 二进制启动时在 stdout 打印 `peer_id <id>`（main.rs:36）——测试无法
    /// 预知节点密钥，从标准输出捕获。SIGKILL 后端口可能短暂未释放
    /// （spawn_relay_retry 处理同一竞争）：进程在打印前退出即重试。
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
                    Err(mpsc::RecvTimeoutError::Disconnected) => break, // 进程退出：重试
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

/// 每轮：注入新一批 → 重启二进制 R（同 data-dir：PeerId/地址/断点都延续）
/// → client 重新订阅（route 资格是内存态，重启即丢）→ 观测到中途进度
/// （或已收敛）→ SIGKILL。默认调度（订阅防抖 5s）下每轮约 10–15s。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repeated_sigkill_cycles_resume_from_persisted_breakpoints() {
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

    const BATCH: i64 = 120;
    const CYCLES: i64 = 3;
    const R_PORT: u16 = 25104;
    let r_dir = dir.path().join("r1");
    let db = binary_db(&r_dir);

    for cycle in 0..CYCLES {
        for i in 0..BATCH {
            submit_to(&client, a.peer_id(), &admin, &device, &route, format!("c{cycle}m{i}").as_bytes()).await;
        }
        // 本轮开始前的存量：重启续传必须产生**超过存量**的新进度才算数
        // （否则 cycle 2/3 会在上一轮遗留数据上立刻退出，什么都没验证）。
        let baseline = if db.exists() { count_rows(&db, "messages") } else { 0 };

        let relay = KilledRelay::start(&r_dir, R_PORT, &a_addr.to_string());
        wait_for_client_peer(&client, relay.peer_id).await;
        subscribe_on(&client, relay.peer_id, &admin, &route, &device).await;

        // 观测窗口：等「本轮出现新进度」（页面粒度 100，典型中途态为
        // 100/200/… 页边界；gossip 涓流给少量额外消息，不改变判据）。
        // 若进度直接跳满也照常 SIGKILL——断点/幂等路径在后续轮次继续验证。
        // 默认调度 anti_entropy_interval=60s 是重启后的事件兜底触发器
        // （实测重启轮进度出现在 ~57s）：deadline 必须容纳整整 1 个 tick
        // 加握手/发现耗时。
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
        // SIGKILL 后立即校验：WAL 库必须完好可开。
        assert!(db.exists(), "cycle {cycle}: database must exist after kill");
        assert!(integrity_ok(&db), "SIGKILL must not corrupt the database (cycle {cycle})");
    }

    // 第 4 次启动：不再崩溃，等最终收敛到全量 3×120。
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

/// 请求方重启：恢复的断点携带原 sync_id；重发的相同请求要么命中重放缓存，
/// 要么 miss 后按原始游标重扫——两条路径都必须精确幂等（零新增、零重复）。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_sync_id_after_requester_restart_replays_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b_db = dir.path().join("b.db");
    // client 需要直连重启后的 b：固定端口（25104 已被二进制测试占用）。
    let b_config = |a_addr: &libp2p::Multiaddr| ocn_relay::RelayConfig {
        secret: [2; 32],
        listen: vec![loopback_port(25105)],
        bootstrap: vec![a_addr.clone()],
        store_path: b_db.clone(),
        scheduler: fast_scheduler(),
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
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

    // 优雅关闭（这里验证的是重启幂等，不是崩溃）→ 同身份同库同地址重启。
    b.shutdown().await;
    let b2 = spawn_relay_retry(|| b_config(&a_addr)).await;
    wait_for_client_peer(&client, b2.peer_id()).await;
    subscribe_on(&client, b2.peer_id(), &admin, &route, &device).await;

    // 等重放的同步周期完成（不给误判留窗口）。固定 3s sleep 在高机器
    // 负载下不够（重放任务未及完成即断言，实测复现），改轮询等待
    // tasks_succeeded —— 断言语义不变。
    wait_for_metrics(&b2, |metrics| metrics.tasks_succeeded >= 1).await;
    assert_eq!(count_rows(&b_db, "messages"), TOTAL, "restart replay must not duplicate");
    assert_same_messages(&dir.path().join("a.db"), &b_db);

    shutdown_all(vec![a, b2]).await;
}
