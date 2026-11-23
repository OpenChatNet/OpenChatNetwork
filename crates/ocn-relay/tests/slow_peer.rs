//! 矩阵 #7（docs/10 §4「慢速 Peer」）：慢/挂起对端不拖垮真实同步，
//! pending 全局上限达界拒绝而非崩溃。慢速对端用测试专用 stub Relay
//! （common/stub.rs，真实 libp2p 节点，无生产注入接口）。

// SERIALIZE 守卫有意跨 await 持有至测试结束（串行化整条测试生命周期，
// 单锁无重入、无死锁面）——await_holding_lock 告警定向豁免。
#![allow(clippy::await_holding_lock)]

mod common;

use common::stub::{spawn_stub, RangeSyncMode};
use common::*;
use std::time::{Duration, Instant};
use ocn_core::route::derive_route;
use ocn_relay::spawn as spawn_relay;

/// 真实 A + 慢速 stub（3s 延迟空页，< 10s 请求超时）并存：R 必须从 A
/// 收敛，不被 stub 拖死。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_peer_does_not_block_real_peers() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();

    let stub = spawn_stub([8; 32], RangeSyncMode::DelayMs(3_000)).await;
    let stub_addr = ocn_net::swarm::multiaddr_without_peer(&stub.listen);

    // R 同时 bootstrap 真实 A 与 stub（握手后 stub 也是 eligible 候选）。
    let r_db = dir.path().join("r.db");
    let r = spawn_relay(relay_config(
        [2; 32],
        vec![a_addr.clone(), stub_addr],
        &r_db,
        fast_scheduler(),
    ))
    .await
    .unwrap();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 120;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    wait_for_client_peer(&client, r.peer_id()).await;
    subscribe_on(&client, r.peer_id(), &admin, &route, &device).await;

    // 慢速 stub 存在时，R 仍须在合理时间内从 A 收敛（stub 只回空页不供数据）。
    wait_for("r converges via real peer despite slow stub", Duration::from_secs(60), || {
        count_rows(&r_db, "messages") == TOTAL
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &r_db);

    shutdown_all(vec![a, r]).await;
    stub.kill();
}

/// 挂起 stub：请求 10s 超时 → 失败退避 → giveup 计入 tasks_failed；
/// 真实 Peer 照常工作；挂起任务不永久占用 active 槽。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hanging_peer_times_out_and_scheduler_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();

    let stub = spawn_stub([8; 32], RangeSyncMode::Hang).await;
    let stub_addr = ocn_net::swarm::multiaddr_without_peer(&stub.listen);

    let r_db = dir.path().join("r.db");
    let r = spawn_relay(relay_config(
        [2; 32],
        vec![a_addr.clone(), stub_addr],
        &r_db,
        fast_scheduler(),
    ))
    .await
    .unwrap();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    const TOTAL: i64 = 120;
    for i in 0..TOTAL {
        submit_to(&client, a.peer_id(), &admin, &device, &route, format!("m{i}").as_bytes()).await;
    }
    wait_for_client_peer(&client, r.peer_id()).await;
    subscribe_on(&client, r.peer_id(), &admin, &route, &device).await;

    // R 仍从 A 收敛（挂起 stub 不拖垮真实 Peer 的同步）。
    wait_for("r converges via real peer despite hanging stub", Duration::from_secs(60), || {
        count_rows(&r_db, "messages") == TOTAL
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &r_db);

    // 1) 挂起任务走 10s 超时 → 退避 → giveup（连续 4 次失败 ≈ 4×10s+退避，
    //    ~41s）：tasks_failed >= 1。30s 的 wait_for_metrics 不够，独立轮询。
    let deadline = Instant::now() + Duration::from_secs(90);
    loop {
        let metrics = r.anti_entropy_stats().await.unwrap();
        if metrics.tasks_failed >= 1 {
            break;
        }
        assert!(Instant::now() < deadline, "hanging task must give up into tasks_failed");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // 3) 挂起请求不永久占用 active 槽：杀掉 stub（连接断开，在飞请求立即
    //    失败），之后 active 必须归零且调度器存活。
    stub.kill();
    wait_for_metrics(&r, |metrics| metrics.active_tasks == 0).await;

    shutdown_all(vec![a, r]).await;
}

/// pending 全局上限达界：拒绝入队（rejected_queue 递增）而非崩溃。
/// fast_scheduler 但 pending_cap_global=2（生产默认 1024 的达界由单元测试
/// 与常量不变式覆盖——本测验证达界「行为」）。调度器在单个 tick 内先为
/// 路由的全部 eligible 候选入队、tick 末才统一派发（scheduler.rs:511-528）：
/// 3 候选 × 挂起 stub 占位 → 入队瞬间必然达界。拒绝必须是瞬态行为：
/// 后续 tick 里 3 个 route 仍从真实 A 收敛（不丢消息）。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_cap_rejects_without_crash() {
    let dir = tempfile::tempdir().unwrap();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let seeds: [[u8; 32]; 3] = [[0x51; 32], [0x52; 32], [0x53; 32]];
    let routes: Vec<ocn_core::route::RouteIds> = seeds
        .iter()
        .map(|seed| derive_route(seed, &ROUTE_KEY, &admin.public_key()))
        .collect();

    let a = spawn_relay(burst_config([1; 32], vec![], &dir.path().join("a.db")))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();

    let stub1 = spawn_stub([8; 32], RangeSyncMode::Hang).await;
    let stub2 = spawn_stub([7; 32], RangeSyncMode::Hang).await;

    let mut config = fast_scheduler();
    config.pending_cap_global = 2;
    let r_db = dir.path().join("r.db");
    let r = spawn_relay(relay_config(
        [2; 32],
        vec![
            a_addr.clone(),
            ocn_net::swarm::multiaddr_without_peer(&stub1.listen),
            ocn_net::swarm::multiaddr_without_peer(&stub2.listen),
        ],
        &r_db,
        config,
    ))
    .await
    .unwrap();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr.clone()]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    // 3 个 route 各预置 40 条消息，全部订阅。
    wait_for_client_peer(&client, r.peer_id()).await;
    const PER_ROUTE: i64 = 40;
    for (index, route) in routes.iter().enumerate() {
        let t = ticket_with_salt(&admin, &route.route_id, &route.route_salt, &device);
        for i in 0..PER_ROUTE {
            let env = envelope_with_ticket(
                &admin,
                &device,
                &route.route_id,
                format!("r{index}m{i}").as_bytes(),
                600,
                t.clone(),
            );
            let resp = client.submit(a.peer_id(), &env).await.unwrap();
            assert_ne!(resp.status, ocn_proto::v1::SubmitStatus::Rejected as i32);
        }
    }
    for route in &routes {
        let t = ticket_with_salt(&admin, &route.route_id, &route.route_salt, &device);
        let resp = client
            .subscribe(
                r.peer_id(),
                ocn_proto::v1::RouteSubscribeRequest {
                    route_id: route.route_id.to_vec(),
                    ticket: Some(t),
                    enable_realtime_push: false,
                },
            )
            .await
            .unwrap();
        assert!(resp.accepted);
    }

    // 达界拒绝进入指标（首个巡检 tick 内即发生）。
    wait_for_metrics(&r, |metrics| metrics.rejected_queue >= 1).await;

    // 病态对端退场：杀掉两个挂起 stub——R 必须把全部 route 从真实 A 收敛
    // （拒绝是瞬态调度行为，不丢消息；stub 在场时会持续抢占入队名额，
    // 收敛时序不确定，退场后只剩 A 一个候选，收敛是确定性的）。
    stub1.kill();
    stub2.kill();
    wait_for("all three routes converge after pathological peers exit", Duration::from_secs(60), || {
        count_rows(&r_db, "messages") == PER_ROUTE * routes.len() as i64
    })
    .await;
    assert_same_messages(&dir.path().join("a.db"), &r_db);

    // R 存活：指标仍可应答。
    let metrics = r.anti_entropy_stats().await.unwrap();
    assert!(metrics.rejected_queue >= 1);

    shutdown_all(vec![a, r]).await;
}
