//! M3.5.6 共享测试 harness（docs/10 §3.1）：全部助手集中在 tests/common/，
//! 新 L2/L3 测试文件 `mod common; use common::*;`。既有测试文件不改。

use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use libp2p::{Multiaddr, PeerId};
use ocn_client::{ClientConfig, ClientHandle};
use ocn_core::envelope::build_envelope;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::derive_route;
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope,
    MessageEnvelopeBody, MessageType, ProtocolVersion, RouteSubscribeRequest, SubmitStatus,
};
use ocn_relay::{RelayConfig, RelayHandle, SchedulerConfig, SchedulerMetrics};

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

pub fn test_route() -> [u8; 32] {
    derive_route(&ROUTE_SEED, &ROUTE_KEY).route_id
}

pub fn ticket(admin: &RootIdentity, route: &[u8; 32], device: &DeviceIdentity) -> GroupAdmissionTicket {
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

pub fn envelope(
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

/// 加速时钟（docs/10 §3.2）：只缩时间类参数；结构性上限
/// （pending 1024/8、active 16/2 等）全部保持 `Default` 生产值。
pub fn fast_scheduler() -> SchedulerConfig {
    SchedulerConfig {
        anti_entropy_interval_ms: 200,
        sync_window_ms: 2_000,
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
        store_path: path.to_path_buf(),
        scheduler,
    }
}

pub fn count_rows(path: &Path, table: &str) -> i64 {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| row.get(0)).unwrap()
}

/// local_sequence 连续无空洞且无重复（COUNT == MAX - MIN + 1）。
/// 消息表跳号 = 跳过；重复入库 = COUNT > MAX - MIN + 1。
pub fn sequence_is_contiguous(path: &Path) -> bool {
    let conn = rusqlite::Connection::open(path).unwrap();
    let (count, max, min): (i64, i64, i64) = conn
        .query_row(
            "SELECT COUNT(*), MAX(local_sequence), MIN(local_sequence) FROM messages",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    count == 0 || count == max - min + 1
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
        let conn = rusqlite::Connection::open(path).unwrap();
        conn.busy_timeout(Duration::ZERO).unwrap();
        conn.execute_batch("BEGIN IMMEDIATE;").unwrap();
        WriteLock { _conn: conn }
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
    let deadline = Instant::now() + Duration::from_secs(20);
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
pub async fn subscribe_on(
    client: &ClientHandle,
    relay: PeerId,
    admin: &RootIdentity,
    route: &[u8; 32],
    device: &DeviceIdentity,
) {
    let response = client
        .subscribe(
            relay,
            RouteSubscribeRequest {
                route_id: route.to_vec(),
                ticket: Some(ticket(admin, route, device)),
                enable_realtime_push: false,
            },
        )
        .await
        .unwrap();
    assert!(response.accepted, "subscription must be accepted");
}

pub fn spawn_client_at(secret: [u8; 32], bootstrap: Vec<Multiaddr>) -> ClientConfig {
    ClientConfig { secret, bootstrap }
}
