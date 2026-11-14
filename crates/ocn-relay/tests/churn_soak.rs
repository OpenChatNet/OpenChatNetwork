//! 矩阵 #8/#9/#10（docs/10 §5）：短生命周期 Peer 大量连断（加速时钟）下
//! 状态有界；闲置清理与断点持久化的交叉场景（Review Focus 5）；三 Relay
//! 各持不同缺口的独立收敛。

mod common;

use common::*;
use std::time::Duration;
use ocn_relay::spawn as spawn_relay;

/// 长跑/churn 测试网络规模大（本文件单测试最多同时 ~5 个 swarm、累计 30+
/// 短生命周期节点），并行运行时 CPU 争用拖垮 KAD 发现与订阅防抖——串行。
static SERIALIZE: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// 30 个短生命周期 relay：连上 → 订阅 → 收敛 → shutdown。
/// A 侧 Peer 表经历 30 个 Peer 的接入/断开/闲置清理循环，最终零残留。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn churn_long_run_keeps_state_bounded() {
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
    const TOTAL: i64 = 120;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }

    const CHURN_ROUNDS: usize = 30;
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

        // 订阅用一次性 client 直连 churn relay（bootstrap 带地址）：常驻
        // client 的 KAD 发现会对每个已死 provider 记录串行发 Discovery RPC
        //（死端口 UDP 静默丢包 → 每个等满 10s 请求超时），第 3 轮起发现
        // 延迟即超过 deadline——这是 client 发现在 churn 网络下的真实观察
        //（记入《04》§14），本测试聚焦 Relay 侧有界性，绕开该路径。
        let peer_addr = peer.addresses()[0]
            .clone()
            .with(libp2p::multiaddr::Protocol::P2p(peer.peer_id()));
        // 订阅 client 与 ticket 的 device 身份一致（[9;32]，同 subscribe_on）。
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
        wait_for("churn peer converges", Duration::from_secs(30), || {
            count_rows(&db, "messages") == TOTAL
        })
        .await;
        println!("round {round} converged in {:?}", started.elapsed());
        peer.shutdown().await;
        // subscriber 随 handle drop 退出（churn relay 已死，redial 退避后不再拨）。
        drop(subscriber);
    }

    // 等闲置清理跑过多轮（peer_idle_evict_ms=1s，cleanup_interval=300ms）。
    tokio::time::sleep(Duration::from_secs(3)).await;

    // —— 有界性断言（docs/10 §7 双路径）——
    let metrics = a.anti_entropy_stats().await.unwrap();
    // 内存侧：断连 Peer 全部被逐出后，无 pending/active 残留任务
    //（A 无本地订阅的活跃 route，任务数应为 0）。
    assert_eq!(metrics.active_tasks, 0, "no active tasks after all churn peers are gone");
    assert_eq!(metrics.pending_tasks, 0, "no pending tasks after all churn peers are gone");
    assert_eq!(
        metrics.peers_evicted, CHURN_ROUNDS as u64,
        "every disconnected churn peer must be evicted"
    );
    // 表侧：Peer 表不随 churn 无界增长（断言上界 2×CHURN_ROUNDS 并打印实测值；
    // 逐出会删除行，实测应远小于累计接入数）。
    let peers = count_rows(&a_db, "peer_records");
    println!("peers table after churn: {peers}");
    assert!(peers <= 2 * CHURN_ROUNDS as i64, "peers table must not grow without bound");
    // 断点表有 1024 硬上限且 churn 不可能突破。
    let breakpoints = count_rows(&a_db, "range_sync_breakpoints");
    println!("breakpoints table after churn: {breakpoints}");
    assert!(breakpoints <= 1024, "breakpoint table cap is 1024");

    shutdown_all(vec![a]).await;
}

/// 交叉场景（Review Focus 5，docs/10 §7）：B 部分同步留下断点 → 断线 →
/// 闲置清理把 B 从 A 的 Peer 表逐出 → B 重连 → 断点仍可用、续传收敛。
/// 断点表是独立机制，不受 Peer 闲置清理影响（docs/09 §6.3）。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn churn_cleanup_preserves_breakpoints_of_returning_peer() {
    let _guard = SERIALIZE.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    // B 用固定端口：重启后 client 旧地址仍有效。
    let b_db = dir.path().join("b.db");
    let b = spawn_relay_retry(|| ocn_relay::RelayConfig {
        secret: [2; 32],
        listen: vec![loopback_port(25107)],
        bootstrap: vec![a_addr.clone()],
        store_path: b_db.clone(),
        scheduler: fast_scheduler(),
    })
    .await;
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 350; // 4 页，加宽「页已提交但未收敛」的观测窗口
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    wait_for_client_peer(&client, b.peer_id()).await;
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;
    // 专等「页已提交（断点随页同事务落库）但未收敛」——只看 0 < count < TOTAL
    // 会抓到 gossip 涓流（无断点是合法的，Task 3 裁定）。
    wait_for("b partial sync with persisted breakpoint", Duration::from_secs(30), || {
        count_rows(&b_db, "range_sync_breakpoints") >= 1
            && {
                let c = count_rows(&b_db, "messages");
                c > 0 && c < TOTAL
            }
    })
    .await;
    b.shutdown().await;
    assert!(count_rows(&b_db, "range_sync_breakpoints") >= 1);

    // 等闲置清理把 b 从 a 的 Peer 表逐出（断点表独立，不受清理影响）。
    wait_for_metrics(&a, |m| m.peers_evicted >= 1).await;

    // B 重连：同身份同库同地址。持久断点在 B 自己的库里——重启加载后续传。
    let b2 = spawn_relay_retry(|| ocn_relay::RelayConfig {
        secret: [2; 32],
        listen: vec![loopback_port(25107)],
        bootstrap: vec![a_addr.clone()],
        store_path: b_db.clone(),
        scheduler: fast_scheduler(),
    })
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

/// A（权威，250 条）+ B/C/D：B 从 0 开始全量同步；C 中途断线留断点；
/// D 在 C 断线期间完成全量。各 Relay 独立从 A 补齐收敛，A 作为完整源
/// 不应报告不可恢复缺口。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_relay_multi_gap_convergence() {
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

    const TOTAL: i64 = 250;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }

    // B：fresh，全量同步。
    let b_db = dir.path().join("b.db");
    let b = spawn_relay(relay_config([2; 32], vec![a_addr.clone()], &b_db, fast_scheduler()))
        .await
        .unwrap();
    wait_for_client_peer(&client, b.peer_id()).await;
    subscribe_on(&client, b.peer_id(), &admin, &route, &device).await;
    wait_for("b full sync", Duration::from_secs(30), || count_rows(&b_db, "messages") == TOTAL).await;

    // C：部分同步留断点后断线（固定端口，稍后同地址重启）。
    let c_db = dir.path().join("c.db");
    let c = spawn_relay_retry(|| ocn_relay::RelayConfig {
        secret: [3; 32],
        listen: vec![loopback_port(25108)],
        bootstrap: vec![a_addr.clone()],
        store_path: c_db.clone(),
        scheduler: fast_scheduler(),
    })
    .await;
    wait_for_client_peer(&client, c.peer_id()).await;
    subscribe_on(&client, c.peer_id(), &admin, &route, &device).await;
    wait_for("c partial sync with persisted breakpoint", Duration::from_secs(30), || {
        count_rows(&c_db, "range_sync_breakpoints") >= 1
            && {
                let count = count_rows(&c_db, "messages");
                count > 0 && count < TOTAL
            }
    })
    .await;
    c.shutdown().await;

    // D：在 C 断线期间完成全量。
    let d_db = dir.path().join("d.db");
    let d = spawn_relay(relay_config([4; 32], vec![a_addr.clone()], &d_db, fast_scheduler()))
        .await
        .unwrap();
    wait_for_client_peer(&client, d.peer_id()).await;
    subscribe_on(&client, d.peer_id(), &admin, &route, &device).await;
    wait_for("d full sync while c is down", Duration::from_secs(30), || {
        count_rows(&d_db, "messages") == TOTAL
    })
    .await;

    // C 重启 + 重订阅：从持久断点续传收敛。
    let c2 = spawn_relay_retry(|| ocn_relay::RelayConfig {
        secret: [3; 32],
        listen: vec![loopback_port(25108)],
        bootstrap: vec![a_addr.clone()],
        store_path: c_db.clone(),
        scheduler: fast_scheduler(),
    })
    .await;
    wait_for_client_peer(&client, c2.peer_id()).await;
    subscribe_on(&client, c2.peer_id(), &admin, &route, &device).await;
    wait_for("c resumes to full set", Duration::from_secs(60), || {
        count_rows(&c_db, "messages") == TOTAL
    })
    .await;

    // 三方最终一致；A 是完整源，不应报告不可恢复缺口。
    assert_same_messages(&dir.path().join("a.db"), &b_db);
    assert_same_messages(&dir.path().join("a.db"), &c_db);
    assert_same_messages(&dir.path().join("a.db"), &d_db);
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.gap_reports, 0, "complete source must not report unrecoverable gaps");

    shutdown_all(vec![a, b, c2, d]).await;
}
