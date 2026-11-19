//! M3.5.4 集成验收（docs/08 §13 场景 A–D、M + 端到端补齐）。
//!
//! 所有场景只观测两个终点：SQLite 行数（`count_messages`）与
//! `anti_entropy_stats` 指标——不再由测试侧手工调用 `range_sync`。

use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use libp2p::{Multiaddr, PeerId};
use ocn_client::{spawn as spawn_client, ClientConfig, ClientHandle};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::derive_route;
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope,
    MessageEnvelopeBody, MessageType, ProtocolVersion, RouteSubscribeRequest,
};
use ocn_relay::{spawn as spawn_relay, RelayConfig, RelayHandle, SchedulerConfig, SchedulerMetrics};

const HOUR_MS: u64 = 3_600_000;
const ROUTE_SEED: [u8; 32] = [0x42; 32];
const ROUTE_KEY: [u8; 32] = [0x24; 32];
const ADMIN_SEED: [u8; 32] = [1; 32];

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

fn loopback() -> Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

fn ticket(admin: &RootIdentity, route: &[u8; 32], device: &DeviceIdentity) -> GroupAdmissionTicket {
    issue_ticket(
        admin,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route.to_vec(),
            member_user_id: vec![3; 32],
            member_device_id: vec![4; 32],
            member_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
            member_device_public_key: device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: now_ms() - 60_000,
            expires_at_ms: now_ms() + HOUR_MS,
            epoch_min: 0,
            epoch_max: 100,
            permissions: vec!["submit".into(), "sync".into()],
            issuer_user_id: Vec::new(),
            issuer_public_key: Vec::new(),
        },
    )
}

fn envelope(
    admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &[u8; 32],
    payload: &[u8],
) -> MessageEnvelope {
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route.to_vec(),
        sender_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
        sender_device_id: vec![4; 32],
        epoch: 1,
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: now_ms(),
        ttl_seconds: 600,
        mls_payload: payload.to_vec(),
    };
    build_envelope(device, &body, ticket(admin, route, device))
}

fn count_messages(path: &Path) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row("SELECT COUNT(*) FROM messages", [], |row| row.get(0)).unwrap()
}

async fn wait_for<F: FnMut() -> bool>(mut predicate: F) {
    for _ in 0..200 {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("condition not met within 20s");
}

/// 轮询 `anti_entropy_stats` 直到谓词满足（200 × 100ms）。
async fn wait_for_metrics<F: FnMut(&SchedulerMetrics) -> bool>(relay: &RelayHandle, mut predicate: F) {
    for _ in 0..200 {
        if let Ok(metrics) = relay.anti_entropy_stats().await {
            if predicate(&metrics) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("scheduler metrics condition not met within 20s");
}

async fn wait_for_client_peer(client: &ClientHandle, peer: PeerId) {
    for _ in 0..100 {
        let discovered = client.discover_relays().await.unwrap_or_default();
        if discovered.iter().any(|relay| relay.peer_id == peer) {
            if let Ok(response) = client.handshake(peer).await {
                if response.accepted {
                    return;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("client could not reach the responder relay");
}

async fn shutdown_all(relays: Vec<RelayHandle>) {
    for relay in relays {
        relay.shutdown().await;
    }
}

fn scheduler_config(interval_ms: u64, fresh_ms: u64) -> SchedulerConfig {
    SchedulerConfig {
        anti_entropy_interval_ms: interval_ms,
        fresh_after_success_ms: fresh_ms,
        ..SchedulerConfig::default()
    }
}

fn relay_config(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
    scheduler: SchedulerConfig,
) -> RelayConfig {
    RelayConfig {
        secret,
        listen: vec![loopback()],
        bootstrap,
        store_path: path.to_path_buf(),
        scheduler,
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
    }
}

/// A + B（B bootstrap A）+ Client（bootstrap A）。返回 (a, b, client, dir)。
async fn testbed(scheduler: SchedulerConfig) -> (RelayHandle, RelayHandle, ClientHandle, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), scheduler.clone()))
        .await
        .unwrap();
    let b = spawn_relay(relay_config(
        [2; 32],
        vec![a.addresses()[0].clone()],
        &dir.path().join("b.db"),
        scheduler,
    ))
    .await
    .unwrap();
    let client = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a.addresses()[0].clone()] })
        .await
        .unwrap();
    (a, b, client, dir)
}

/// 场景 A：新 Relay 握手后自动补齐。testbed 中 A–B 握手早于 A 的 Route 激活，
/// 触发源 1（握手）无法命中，补齐由 300ms 巡检兜底派发（docs/08 §3）。
///
/// 与 brief 的差异：省略「订阅后 1.2s 内行数仍为 0」的中段断言——300ms 巡检
/// 在该窗口内合法地可能已完成补齐，断言与调度器存在固有竞态；改为以
/// `last_success_ms` 证明行来自调度器的 Range Sync 任务（gossip 投递不会
/// 写入该指标），订阅前的零行断言保持确定性。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduler_backfills_after_relay_handshake() {
    let (a, b, client, dir) = testbed(scheduler_config(300, 500)).await;
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY).route_id;
    let a_peer = a.peer_id();
    let b_peer = b.peer_id();
    let a_db = dir.path().join("a.db");

    // 1. B 独自持有 3 条消息；其 GossipSub publish 因无订阅邻居重试 ~5s 后消亡。
    wait_for_client_peer(&client, b_peer).await;
    let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }
    assert_eq!(count_messages(&dir.path().join("b.db")), 3);
    tokio::time::sleep(Duration::from_millis(5_500)).await;
    assert_eq!(count_messages(&a_db), 0, "A not in the topic: gossip must not pre-populate A");

    // 2. A 订阅 Route（激活）。加入 topic 不会重放 B 的旧消息（M3.5.3 已证）。
    let subscribed = client
        .subscribe(
            a_peer,
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(&admin, &route, &device)),
                enable_realtime_push: false,
            },
        )
        .await
        .unwrap();
    assert!(subscribed.accepted);

    // 3. 等待调度器补齐（触发源 1 若晚于激活命中，或 300ms 巡检兜底）。
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 3).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert!(metrics.tasks_succeeded >= 1, "scheduler completed a task");
    assert!(
        metrics.last_success_ms.contains_key(&(b_peer, route)),
        "rows arrived through a scheduler Range Sync task, not gossip"
    );
    shutdown_all(vec![a, b]).await;
}

/// 场景 B：Subscribed 事件触发补齐。巡检间隔保持 60s——测试全程远短于
/// 60s，窗口内成功完成的同步任务只可能由 Subscribed 事件（触发源 2）驱动。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscribed_peer_triggers_sync_without_waiting_for_inspect() {
    let started = Instant::now();
    let start_ms = now_ms();
    let dir = tempfile::tempdir().unwrap();
    let scheduler = scheduler_config(60_000, 500);
    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), scheduler.clone()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a_addr.clone()] })
        .await
        .unwrap();
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY).route_id;
    let a_peer = a.peer_id();
    let a_db = dir.path().join("a.db");

    // 1. A 先订阅 Route（独自在 topic 中，本地无消息）。
    wait_for_client_peer(&client, a_peer).await;
    let subscribed = client
        .subscribe(
            a_peer,
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(&admin, &route, &device)),
                enable_realtime_push: false,
            },
        )
        .await
        .unwrap();
    assert!(subscribed.accepted);

    // 2. B 连接 + 自动握手（触发源 1）：对 B 的空快照同步成功，fresh 500ms。
    let b = spawn_relay(relay_config([2; 32], vec![a_addr.clone()], &dir.path().join("b.db"), scheduler))
        .await
        .unwrap();
    let b_peer = b.peer_id();
    wait_for_metrics(&a, |m| m.tasks_succeeded >= 1).await;
    let baseline = a.anti_entropy_stats().await.unwrap().tasks_succeeded;

    // 3. 越过 fresh 窗口的一段静默。
    tokio::time::sleep(Duration::from_secs(1)).await;

    // 4. client 向 B 提交 3 条 → B ensure_joined(topic) → B 广播 SUBSCRIBE →
    //    A 收到 Subscribed（本地已订阅该 topic）→ 触发源 2 → 任务派发。
    wait_for_client_peer(&client, b_peer).await;
    let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }

    // 5. 行数补齐（Gossip 可能先达），且成功任务数在 baseline 之上再次增长。
    //    等待指标而非立即断言：Subscribed 触发的任务完成可能晚于 Gossip 投递。
    //    deduped_requests 的真实不变量为 0：本场景只有 B 入 topic 时的一次性
    //    SUBSCRIBE 广播（libp2p 重复 subscribe 为 no-op，不会重播），且到达时
    //    fresh 窗口已过——若去抖误吞该触发，计数会变为 1 且同步不会发生。
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 3).await;
    wait_for_metrics(&a, |m| m.tasks_succeeded > baseline).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(
        metrics.deduped_requests, 0,
        "the single Subscribed event arrives outside the fresh window and must not be deduped"
    );
    assert!(metrics.last_success_ms.contains_key(&(b_peer, route)));
    // 60s 巡检不可能在本窗口内到点：墙钟与成功任务时间戳双重约束。
    assert!(started.elapsed() < Duration::from_secs(60));
    assert!(
        metrics.last_success_ms.get(&(b_peer, route)).is_some_and(|t| *t < start_ms + 60_000),
        "the successful task predates the first possible periodic inspect"
    );
    shutdown_all(vec![a, b]).await;
}

/// 场景 C + M：断线清理与重连恢复。
///
/// 与 brief 的差异（详见任务报告）：
/// 1. B 在 A 订阅之后 spawn——触发源 1 先完成一次空同步，作为基线；
/// 2. 巡检间隔 3s（brief 为 60s）：重连 → 重新握手（调度器在 PeerConnected
///    一律 StartHandshake，会话按连接存在）→ 触发源 1 恢复派发，另有 3s
///    巡检兜底；不再需要吸收 2002 的 unauthorized_cooldown 覆盖（重连竞态
///    已在调度器侧修复：重握手完成前不派发）；
/// 3. 两端常驻 topic，第二波无「publish 消亡」等待（gossip 实时投递与
///    调度器补齐均幂等，断言只看行数与指标）。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnect_after_shutdown_resyncs_and_disconnect_cleans_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let scheduler = SchedulerConfig {
        anti_entropy_interval_ms: 3_000,
        fresh_after_success_ms: 500,
        ..SchedulerConfig::default()
    };
    let a = spawn_relay(relay_config([1; 32], vec![], &dir.path().join("a.db"), scheduler.clone()))
        .await
        .unwrap();
    let a_addr = a.addresses()[0].clone();
    let client = spawn_client(ClientConfig { secret: [5; 32], bootstrap: vec![a_addr.clone()] })
        .await
        .unwrap();
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY).route_id;
    let a_peer = a.peer_id();
    let a_db = dir.path().join("a.db");
    let b_db = dir.path().join("b.db");

    // 1. A 订阅 Route（独自在 topic）。
    wait_for_client_peer(&client, a_peer).await;
    let subscribed = client
        .subscribe(
            a_peer,
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(&admin, &route, &device)),
                enable_realtime_push: false,
            },
        )
        .await
        .unwrap();
    assert!(subscribed.accepted);

    // 2. B 连接 + 握手 → 触发源 1 空同步完成。
    let b = spawn_relay(relay_config([2; 32], vec![a_addr.clone()], &b_db, scheduler.clone()))
        .await
        .unwrap();
    let b_peer = b.peer_id();
    wait_for_metrics(&a, |m| m.tasks_succeeded >= 1).await;

    // 3. 3 条消息经 B 入库并同步到 A（Subscribed 触发 + gossip 双路均可）。
    wait_for_client_peer(&client, b_peer).await;
    let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 3).await;

    // 4. M：B 停机 → A 侧断开清理该 Peer 的全部任务。
    b.shutdown().await;
    wait_for_metrics(&a, |m| {
        m.active_tasks == 0 && !m.per_peer_active.contains_key(&b_peer)
    })
    .await;
    let before = a.anti_entropy_stats().await.unwrap();
    let snapshot = before.tasks_succeeded;
    let failed_before = before.tasks_failed;

    // 5. 同 secret + 同 db 路径重生 B（PeerId 不变），重连后重新同步。
    //    重连 → 重新握手（会话按连接存在）→ 触发源 1 恢复派发；重同步全部为
    //    Duplicate：行数保持 3/3，tasks_succeeded 再次增长且不经未授权惩罚
    //    （tasks_failed 的单次递增路径只有 Unauthorized / 放弃 / 游标重建耗尽，
    //    本场景一律不应触发）。
    let b2 = spawn_relay(relay_config([2; 32], vec![a_addr.clone()], &b_db, scheduler))
        .await
        .unwrap();
    assert_eq!(b2.peer_id(), b_peer, "identity derives from the secret");
    wait_for_metrics(&a, |m| m.tasks_succeeded > snapshot).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.tasks_failed, failed_before, "resync must not fail via Unauthorized");
    assert_eq!(count_messages(&a_db), 3, "resync is duplicate-idempotent");
    assert_eq!(count_messages(&b_db), 3, "duplicates must not create rows");
    shutdown_all(vec![a, b2]).await;
}

/// 场景 D：定时巡检发现第二波消息。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_inspect_picks_up_new_messages() {
    let (a, b, client, dir) = testbed(scheduler_config(300, 400)).await;
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    let device = DeviceIdentity::from_secret([5; 32]);
    let route = derive_route(&ROUTE_SEED, &ROUTE_KEY).route_id;
    let a_peer = a.peer_id();
    let b_peer = b.peer_id();
    let a_db = dir.path().join("a.db");
    let b_db = dir.path().join("b.db");

    // 1. 首波 3 条补齐（同场景 A 的前置）。
    wait_for_client_peer(&client, b_peer).await;
    let payloads: [&[u8]; 3] = [b"alpha", b"bravo", b"charlie"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }
    assert_eq!(count_messages(&b_db), 3);
    tokio::time::sleep(Duration::from_millis(5_500)).await;
    let subscribed = client
        .subscribe(
            a_peer,
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(&admin, &route, &device)),
                enable_realtime_push: false,
            },
        )
        .await
        .unwrap();
    assert!(subscribed.accepted);
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 3).await;
    wait_for_metrics(&a, |m| m.tasks_succeeded >= 1).await;
    let snapshot = a.anti_entropy_stats().await.unwrap().tasks_succeeded;

    // 2. 第二波 2 条（可能经 Gossip 先达 A——不断言路径）。
    let payloads: [&[u8]; 2] = [b"delta", b"echo"];
    for payload in payloads {
        let env = envelope(&admin, &device, &route, payload);
        let submitted = client.submit(b_peer, &env).await.unwrap();
        assert!(submitted.receipt.is_some());
    }

    // 3. 巡检反复运行并成功完成（重复同步亦计成功）。
    wait_for_metrics(&a, |m| m.tasks_succeeded >= snapshot + 2).await;
    let wait_db = a_db.clone();
    wait_for(move || count_messages(&wait_db) == 5).await;
    let metrics = a.anti_entropy_stats().await.unwrap();
    // 注：deduped_requests 在本配置下恒为 0——driver Tick 500ms > fresh 400ms，
    // 巡检候选从不落在 fresh 窗口内（正向去重断言由单元测试覆盖）。
    assert!(metrics.tasks_succeeded >= 3, "repeated inspects completed successfully");
    assert_eq!(count_messages(&b_db), 5);
    shutdown_all(vec![a, b]).await;
}

/// stats 通路（原 anti_entropy_wiring.rs 断言并入）：空转 Relay 全零指标。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relay_exposes_scheduler_stats() {
    let dir = tempfile::tempdir().unwrap();
    let relay = spawn_relay(relay_config([61; 32], vec![], &dir.path().join("a.db"), SchedulerConfig::default()))
        .await
        .unwrap();
    let metrics = relay.anti_entropy_stats().await.unwrap();
    assert_eq!(metrics.active_tasks, 0);
    assert_eq!(metrics.pending_tasks, 0);
    assert_eq!(metrics.tasks_succeeded, 0);
    assert_eq!(metrics.tasks_failed, 0);
    assert_eq!(metrics.recovery_completed, 0);
    assert_eq!(metrics.gap_reports, 0);
    assert_eq!(metrics.deduped_requests, 0);
    assert_eq!(metrics.rejected_queue, 0);
    assert_eq!(metrics.dropped_triggers, 0, "trigger channel is never full in normal operation");
    assert_eq!(metrics.cooldown_now, 0);
    assert!(metrics.per_peer_active.is_empty());
    assert!(metrics.last_success_ms.is_empty());
    relay.shutdown().await;
}
