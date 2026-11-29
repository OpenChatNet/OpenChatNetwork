//! M3.5.6 共享测试 harness（docs/10 §3.1）：全部助手集中在 tests/common/，
//! 新 L2/L3 测试文件 `mod common; use common::*;`。既有测试文件不改。

// 共享 harness 的固有形态：每个测试二进制只用到助手的子集，dead_code
// 按二进制逐个报 never used（同一助手在别的二进制里是活代码）——定向豁免。
#![allow(dead_code)]

pub mod stub;

use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use libp2p::{Multiaddr, PeerId};
use ocn_client::{ClientConfig, ClientHandle};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::{derive_route, derive_route_salt, RouteIds};
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope,
    MessageEnvelopeBody, MessageType, ProtocolVersion, RouteSubscribeRequest, SubmitStatus,
};
use ocn_relay::{RelayConfig, RelayHandle, ResourceLimits, SchedulerConfig, SchedulerMetrics};

pub const HOUR_MS: u64 = 3_600_000;
pub const ADMIN_SEED: [u8; 32] = [1; 32];
pub const ROUTE_SEED: [u8; 32] = [0x42; 32];
pub const ROUTE_KEY: [u8; 32] = [0x24; 32];

pub fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

pub fn loopback() -> Multiaddr {
    "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
}

/// 固定端口的 loopback 地址：重启后 PeerId 不变但随机端口会变，client 侧
/// 没有公开的地址刷新 API——需要 client 直连「重启后 relay」的测试用固定
/// 端口保持旧地址有效。
pub fn loopback_port(port: u16) -> Multiaddr {
    format!("/ip4/127.0.0.1/udp/{port}/quic-v1").parse().unwrap()
}

/// 带 backlog 重试的 relay 启动：前一个实例的 UDP 端口可能尚未完全释放。
/// `build` 每次尝试重建配置（RelayConfig 非 Clone）。
pub async fn spawn_relay_retry(mut build: impl FnMut() -> RelayConfig) -> RelayHandle {
    for _ in 0..40 {
        match ocn_relay::spawn(build()).await {
            Ok(handle) => return handle,
            Err(_) => tokio::time::sleep(Duration::from_millis(250)).await,
        }
    }
    panic!("relay failed to bind after 40 attempts (port conflict?)");
}

pub fn test_route_ids() -> RouteIds {
    let admin = RootIdentity::from_secret(ADMIN_SEED);
    derive_route(&ROUTE_SEED, &ROUTE_KEY, &admin.public_key())
}

pub fn test_route() -> [u8; 32] {
    test_route_ids().route_id
}

pub fn ticket_with_salt(
    admin: &RootIdentity,
    route: &[u8; 32],
    salt: &[u8; 32],
    device: &DeviceIdentity,
) -> GroupAdmissionTicket {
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
            permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
            issuer_user_id: Vec::new(),
            issuer_public_key: Vec::new(),
            route_salt: salt.to_vec(),
        },
    )
}

pub fn ticket(admin: &RootIdentity, route: &[u8; 32], device: &DeviceIdentity) -> GroupAdmissionTicket {
    let salt = derive_route_salt(&ROUTE_SEED, &ROUTE_KEY);
    ticket_with_salt(admin, route, &salt, device)
}

pub fn envelope(
    admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &[u8; 32],
    payload: &[u8],
) -> MessageEnvelope {
    envelope_with_ticket(admin, device, route, payload, 600, ticket(admin, route, device))
}

/// Ticket-preserving envelope builder (M3.6.3): reuses one ticket across
/// messages (ticket-cache tests) and allows a short TTL (purge tests).
pub fn envelope_with_ticket(
    // Unused: the ticket is passed in pre-issued; kept for signature parity
    // with `envelope` so callers read the same way.
    _admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &[u8; 32],
    payload: &[u8],
    ttl_seconds: u32,
    ticket: GroupAdmissionTicket,
) -> MessageEnvelope {
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route.to_vec(),
        sender_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
        sender_device_id: vec![4; 32],
        epoch: 1,
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: now_ms(),
        ttl_seconds,
        mls_payload: payload.to_vec(),
        sender_card: Vec::new(),
    };
    build_envelope(device, &body, ticket)
}

/// 加速时钟（docs/10 §3.2）：只缩节奏类参数；结构性上限与语义窗口
/// （pending 1024/8、active 16/2、sync_window 600s 等）全部保持 `Default`
/// 生产值——sync_window 是回看窗口（决定多老的消息仍会被补齐），缩小它
/// 会静默排除窗口外的消息，不是可加速的节奏参数。
pub fn fast_scheduler() -> SchedulerConfig {
    SchedulerConfig {
        anti_entropy_interval_ms: 200,
        fresh_after_success_ms: 1_000,
        backoff_base_ms: 100,
        backoff_cap_ms: 500,
        backoff_giveup: 4,
        subscribe_debounce_ms: 50,
        not_ready_backoff_ms: 100,
        invalid_cursor_cooldown_ms: 500,
        giveup_cooldown_ms: 500,
        unauthorized_cooldown_ms: 500,
        peer_idle_evict_ms: 1_000,
        peer_cleanup_interval_ms: 300,
        ..SchedulerConfig::default()
    }
}

pub fn relay_config(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
    scheduler: SchedulerConfig,
) -> RelayConfig {
    RelayConfig {
        secret,
        listen: vec![loopback()],
        bootstrap,
        limits: ResourceLimits::default(),
        store_path: path.to_path_buf(),
        scheduler,
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
    }
}

/// Override hook for tests that need non-default listen/bootstrap/timeout
/// shapes without hand-copying the struct literal (M3.6.4 spec §5.2: new
/// RelayConfig fields must not break 20+ test sites again).
pub fn relay_config_with(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
    scheduler: SchedulerConfig,
    tune: impl FnOnce(&mut RelayConfig),
) -> RelayConfig {
    let mut config = relay_config(secret, bootstrap, path, scheduler);
    tune(&mut config);
    config
}

/// M3.6.4: the docs/10 matrix tests drive 40-400-message submit bursts that
/// the production 20 msg/s peer rate bucket (OCN_3006) rate-limits. Burst
/// volume is not what those tests measure — lift both rate gates on the
/// burst-receiving relay; everything else stays at production defaults.
/// Rate limiting itself is covered by tests/overload_protection.rs.
pub fn burst_config(
    secret: [u8; 32],
    bootstrap: Vec<Multiaddr>,
    path: &Path,
) -> RelayConfig {
    relay_config_with(secret, bootstrap, path, fast_scheduler(), |config| {
        config.limits.peer_rate_limit_msg_per_sec = u32::MAX / 2;
        config.limits.route_rate_limit_msg_per_sec = u32::MAX / 2;
    })
}

pub fn count_rows(path: &Path, table: &str) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row.get(0)).unwrap()
}

// （历史注记）曾有 `sequence_is_contiguous` 弱检查（COUNT == MAX-MIN+1），
// Task 3 裁定后全部替换为 `assert_same_messages`：`INSERT OR IGNORE` +
// AUTOINCREMENT 在重复页重放时会烧号，序号空洞不代表消息缺失。

/// 消息完备性判据（docs/10 §9「零跳过零重复」）：两个库的 message_id
/// 集合完全相等。local_sequence 是本地自增序号，重复重放会烧号，不作为
/// 完备性证据。
pub fn assert_same_messages(authority: &Path, replica: &Path) {
    let load = |path: &Path| -> Vec<Vec<u8>> {
        let conn = rusqlite::Connection::open(path).unwrap();
        let mut stmt = conn.prepare("SELECT message_id FROM messages").unwrap();
        let mut ids: Vec<Vec<u8>> = stmt.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
        ids.sort();
        ids
    };
    let expected = load(authority);
    let actual = load(replica);
    assert_eq!(actual.len(), expected.len(), "message count mismatch (skips or duplicates)");
    for (i, (e, a)) in expected.iter().zip(actual.iter()).enumerate() {
        assert_eq!(e, a, "message_id mismatch at sorted position {i}: skip/duplicate");
    }
}

/// 对 SQLite 库持有排他写锁（docs/10 §4「SQLite 写入失败」注入）。
/// WAL 模式下 `BEGIN IMMEDIATE` 立即取得写锁：读者不受影响，
/// 被测 Relay 的 StoreWriter 写入将阻塞满 busy_timeout(5000ms) 后
/// 以 SQLITE_BUSY 失败。Drop 时回滚释放。
pub struct WriteLock {
    _conn: rusqlite::Connection,
}

impl WriteLock {
    pub fn acquire(path: &Path) -> Self {
        // 被测 Relay 自身的写入与注入抢锁是竞态：busy_timeout=0 的
        // BEGIN IMMEDIATE 撞上在飞写入会立即 BUSY。带重试获取
        //（拿到后语义不变：持续持有 IMMEDIATE 直到 Drop 回滚）。
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let conn = rusqlite::Connection::open(path).unwrap();
            conn.busy_timeout(Duration::ZERO).unwrap();
            match conn.execute_batch("BEGIN IMMEDIATE;") {
                Ok(()) => return WriteLock { _conn: conn },
                Err(rusqlite::Error::SqliteFailure(e, _))
                    if e.code == rusqlite::ErrorCode::DatabaseBusy =>
                {
                    assert!(Instant::now() < deadline, "WriteLock never acquired");
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(e) => panic!("WriteLock acquire failed: {e}"),
            }
        }
    }
}

pub async fn wait_for(description: &str, timeout: Duration, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("condition not met within {timeout:?}: {description}");
}

/// `anti_entropy_stats` 是 async——同步谓词 `wait_for` 拿不到结果，
/// metrics 轮询用独立的 async 循环。
pub async fn wait_for_metrics<F: FnMut(&SchedulerMetrics) -> bool>(
    relay: &RelayHandle,
    mut predicate: F,
) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if let Ok(metrics) = relay.anti_entropy_stats().await {
            if predicate(&metrics) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("scheduler metrics condition not met within 30s");
}

pub async fn wait_for_client_peer(client: &ClientHandle, peer: PeerId) {
    // deadline 60s：discover_relays 对每个 KAD provider 串行 RPC（死
    // provider 各等满 10s 请求超时），高机器负载下 20s 偶发不够
    //（实测 load>20 时复现）；绿路径不受影响，只推迟 panic 时刻。
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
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
    panic!("client could not reach relay {peer}");
}

pub async fn shutdown_all(relays: Vec<RelayHandle>) {
    for relay in relays {
        relay.shutdown().await;
    }
}

/// 客户端向 relay 提交一条消息（submit 直连，不经 gossip）。
pub async fn submit_to(
    client: &ClientHandle,
    relay: PeerId,
    admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &[u8; 32],
    payload: &[u8],
) {
    let env = envelope(admin, device, route, payload);
    let outcome = client.submit(relay, &env).await.unwrap();
    assert_ne!(outcome.status, SubmitStatus::Rejected as i32);
}

/// 客户端在 relay 上订阅 route（触发请求方 eligibility，M3.5.4 §4）。
/// 传输层错误（如高负载下对重启 relay 的 QUIC 拨号 DialFailure）带
/// deadline 重试；一旦拿到响应立即断言 accepted（协议性拒绝不重试）。
pub async fn subscribe_on(
    client: &ClientHandle,
    relay: PeerId,
    admin: &RootIdentity,
    route: &[u8; 32],
    device: &DeviceIdentity,
) {
    let request = RouteSubscribeRequest {
        route_id: route.to_vec(),
        ticket: Some(ticket(admin, route, device)),
        enable_realtime_push: false,
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match client.subscribe(relay, request.clone()).await {
            Ok(response) => {
                assert!(response.accepted, "subscription must be accepted");
                return;
            }
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            Err(e) => panic!("subscribe never succeeded: {e}"),
        }
    }
}

pub fn spawn_client_at(secret: [u8; 32], bootstrap: Vec<Multiaddr>) -> ClientConfig {
    ClientConfig { secret, bootstrap }
}
