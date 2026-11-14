//! 矩阵 #5/#6（docs/10 §5–§6）补测。
//!
//! 既有证据（核对结论，进证据矩阵）：
//! - `range_sync_rpc.rs::range_sync_rpc_requires_authenticated_relay_and_maps_errors`
//!   覆盖认证与错误映射（含 known_message_ids 257 → 4006 的上限）。
//! - `pipeline::tests::range_sync_authorization_requires_relay_role_and_capability`
//!   （L1）覆盖未认证/未协商 caps 的响应方拒绝。
//! - M3.5.4 起调度器对已连接 Relay 自动握手，「已连接但未握手」窗口在集成级
//!   不存在——本文件的「未握手」leg 以「未连接 → transport 拒绝」形态断言。

mod common;

use common::*;
use ocn_net::protocol::RANGE_SYNC_FEATURE;
use ocn_proto::v1::RelayRangeSyncRequest;
use ocn_relay::spawn as spawn_relay;

fn request(route: &[u8; 32], sync_id: &[u8]) -> RelayRangeSyncRequest {
    RelayRangeSyncRequest {
        route_id: route.to_vec(),
        window_start_ms: 0,
        window_end_ms: now_ms(),
        known_message_ids: vec![],
        after_local_sequence: 0,
        high_watermark: 0,
        max_messages: 100,
        max_bytes: 1_048_576,
        sync_id: sync_id.to_vec(),
        want_summary: false,
    }
}

async fn handshake_until_capped(requester: &ocn_relay::RelayHandle, responder: libp2p::PeerId) {
    for _ in 0..100 {
        if let Ok(response) = requester.handshake_peer(responder).await {
            if response.accepted && response.common_features.iter().any(|f| f == RANGE_SYNC_FEATURE) {
                return;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("relay-to-relay handshake with range-sync capability failed");
}

/// 未连接 Peer 的 Range Sync 请求在 transport 层即被拒（集成级可见的
/// 「未握手」形态：根本到不了协议处理），且不产生任何 Store 副作用。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_sync_to_unconnected_peer_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let b = spawn_relay(relay_config([2; 32], vec![], &dir.path().join("b.db"), fast_scheduler()))
        .await
        .unwrap();

    // a、b 均无 bootstrap：互不连接。
    let outcome = a.range_sync(b.peer_id(), request(&route, b"gap")).await;
    match outcome {
        Ok(response) => {
            assert!(
                response.error.is_some(),
                "unauthenticated range sync must be rejected with an error code"
            );
        }
        Err(_) => {
            // transport 层拒绝（无连接）——同样是「进不了同步处理」。
        }
    }
    let b_db = dir.path().join("b.db");
    wait_for("b store stays empty", std::time::Duration::from_secs(1), || {
        count_rows(&b_db, "messages") == 0
    })
    .await;

    shutdown_all(vec![a, b]).await;
}

/// Client 角色（非 Relay）即使链路通畅也不进入任何同步状态机：
/// 握手被接受（Client↔Relay 交互合法），但调度器侧零任务。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handshake_with_client_role_never_enters_sync_state_machine() {
    let dir = tempfile::tempdir().unwrap();

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;

    // client 握手被接受，但其角色不是 Relay：a 不会将其视为同步对端。
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.pending_tasks, 0, "client peer must not enter pending");
    assert_eq!(metrics.active_tasks, 0, "client peer must not enter active");
    // 等一个完整 anti-entropy 周期后仍然如此（不是尚未触发的假象）。
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.pending_tasks, 0);
    assert_eq!(metrics.active_tasks, 0);

    shutdown_all(vec![a]).await;
}

/// 矩阵 #6：known_message_ids 非空集合（≤256 上限内）是合法协议输入，
/// 响应方接受且按当前语义忽略（调度器侧生产空集合）；行为与空集合一致。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_message_ids_nonempty_is_accepted_and_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let route = test_route();
    let admin = ocn_core::identity::RootIdentity::from_secret(ADMIN_SEED);
    let device = ocn_core::identity::DeviceIdentity::from_secret([9; 32]);

    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), fast_scheduler()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let b = spawn_relay(relay_config(
        [2; 32],
        vec![a_addr.clone()],
        &dir.path().join("b.db"),
        fast_scheduler(),
    ))
    .await
    .unwrap();
    let client = ocn_client::spawn(spawn_client_at([9; 32], vec![a_addr]))
        .await
        .unwrap();
    wait_for_client_peer(&client, a.peer_id()).await;
    submit_to(&client, a.peer_id(), &admin, &device, &route, b"known-ids").await;

    handshake_until_capped(&b, a.peer_id()).await;
    let mut req = request(&route, b"known");
    req.known_message_ids = vec![vec![0xAB; 32]; 100];
    let response = b.range_sync(a.peer_id(), req).await.expect("range sync succeeds");
    assert!(response.error.is_none(), "non-empty known ids must not error: {:?}", response.error);
    assert_eq!(response.returned_messages, 1, "responder ignores known ids under the cap and serves the page");

    shutdown_all(vec![a, b]).await;
}
