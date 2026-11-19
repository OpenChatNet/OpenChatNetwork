//! 矩阵 #1/#2（docs/10 §5）：分区（对端消失一段时间）与断线重连恢复。
//! 两条硬性验收：恢复后不需要任何新消息作为触发；收敛零跳过零重复。
//!
//! 编排要点：请求方 B 需要在重启后被 client 重新订阅——B 用固定端口
//! （重启后 PeerId 与地址都不变，client 旧地址仍然有效）。

// SERIALIZE 守卫有意跨 await 持有至测试结束（串行化整条测试生命周期，
// 单锁无重入、无死锁面）——await_holding_lock 告警定向豁免。
#![allow(clippy::await_holding_lock)]

mod common;

use common::*;
use ocn_relay::spawn as spawn_relay;
use ocn_relay::{RelayConfig, RelayHandle};

/// 两条测试各自起 A/B/client 全套 swarm（且身份种子相同），并行时
/// CPU 争用下 QUIC 拨号偶发 DialFailure（与本仓库其它集成测试文件的
/// SERIALIZE 惯例同理）——串行。
static SERIALIZE: std::sync::Mutex<()> = std::sync::Mutex::new(());

const TOTAL_FIRST: i64 = 120;  // 跨 2 页
const TOTAL_SECOND: i64 = 130; // 分区期间 A 侧新增

/// B 用固定端口（同 secret 同库重启后地址不变，client 无需地址刷新）。
fn b_config(a_addr: &libp2p::Multiaddr, db: &std::path::Path, port: u16) -> RelayConfig {
    RelayConfig {
        secret: [2; 32],
        listen: vec![loopback_port(port)],
        bootstrap: vec![a_addr.clone()],
        store_path: db.to_path_buf(),
        scheduler: fast_scheduler(),
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
    }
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

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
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

    // —— 分区：B 消失（shutdown = 从网络移除，连接断开）——
    b.shutdown().await;

    // 分区期间 A 侧新增一批消息（B 全部错过）。
    for i in 0..TOTAL_SECOND {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("p{i}").as_bytes()).await;
    }

    // —— 网络恢复：B 以同身份同库同地址重启，重新订阅 ——
    let b2 = spawn_b(&a_addr, &b_db, 25101).await;
    wait_for_client_peer(&client, b2.peer_id()).await;
    subscribe_on(&client, b2.peer_id(), &admin, &route, &device).await;

    // 恢复后 A 侧不再产生任何新消息：收敛只能靠握手/订阅事件 + tick。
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

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b_db = dir.path().join("b.db");
    let b = spawn_b(&a_addr, &b_db, 25102).await;
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 400; // 4 页，加宽「页已提交但未收敛」的观测窗口（时长预算所迫自 600 下调，多页窗口保留）
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;

    // 同步进行中即断线：专等「至少一页已提交（断点行随页同事务落库）但尚未
    // 收敛」的状态——只看 0 < count < TOTAL 会抓到 gossip 涓流（此时无任何
    // range-sync 页提交，无断点是合法的）。
    wait_for("page-committed partial sync in flight", std::time::Duration::from_secs(60), || {
        let breakpoints = count_rows(&b_db, "range_sync_breakpoints");
        let c = count_rows(&b_db, "messages");
        breakpoints >= 1 && c > 0 && c < TOTAL
    })
    .await;
    b.shutdown().await;
    let partial = count_rows(&b_db, "messages");
    // 断点行必须存在（部分页已提交，断点同事务持久化，docs/09 §2.2）。
    assert!(
        count_rows(&b_db, "range_sync_breakpoints") >= 1,
        "partial sync must leave a persisted breakpoint (got {partial} messages)"
    );

    // 恢复：重启 + 重新订阅；A 侧零新消息。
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
