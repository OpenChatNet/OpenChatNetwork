//! worker：独立进程内跑真实 ocn_client 节点（docs/12 §1.2——负载全部走
//! 真实 client）。计划由 orchestrator 写成 JSON；事件以 JSONL 打到 stdout
//! 由 orchestrator 收集。所有 ts 字段来自 mono_ns()（CLOCK_MONOTONIC_RAW）
//! ——不是墙钟（docs/12 §1.4 单调时钟纪律）。

use std::time::Duration;

use ocn_client::{ClientConfig, ClientHandle};
use ocn_core::envelope::build_envelope;
use ocn_core::error::OcnError;
use ocn_core::identity::{DeviceIdentity, RootIdentity};
use ocn_core::route::{derive_route, RouteIds};
use ocn_core::ticket::issue_ticket;
use ocn_net::peer_id_from_ed25519;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope,
    MessageEnvelopeBody, MessageType, ProtocolVersion, RouteSubscribeRequest, SubmitStatus,
};

#[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq)]
pub struct WorkerPlan {
    pub data_dir: String,
    pub bootstrap: Vec<String>, // 种子 relay multiaddr
    pub routes: Vec<String>,    // route 种子 hex（32 字节）；route_id = derive_route(seed, KEY)
    pub admin_seed: String,     // hex 32B：RootIdentity::from_secret
    pub device_seed: String,    // hex 32B：DeviceIdentity::from_secret
    pub role: WorkerRole,
    pub send_count: usize,   // sender：发多少条
    pub interval_ms: u64,    // sender：发送间隔
    pub payload_bytes: usize,
    /// 目标 relay PeerId（orchestrator 已知）：从 discovered 列表按 id 匹配。
    /// 缺省回退 discovered[0]（发现顺序不保证 = spawn 顺序）。
    pub relay_peer_id: Option<String>,
    pub duration_cap_ms: u64, // receiver：最长活多久（被 kill 也无妨）
    /// 发现+握手循环 deadline（H3 探针：60s 默认 = M3.6.1 行为；d1 加长检验
    /// 「慢收敛被 deadline 截断」假设，spec §2.2）。
    #[serde(default = "default_discover_deadline_ms")]
    pub discover_deadline_ms: u64,
}

fn default_discover_deadline_ms() -> u64 {
    60_000
}

#[derive(Debug, serde::Deserialize, serde::Serialize, PartialEq, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub enum WorkerRole {
    Send,
    Receive,
}

pub async fn run_worker(plan_path: &str) -> Result<(), String> {
    let raw = std::fs::read_to_string(plan_path)
        .map_err(|e| format!("read plan {plan_path}: {e}"))?;
    let plan: WorkerPlan =
        serde_json::from_str(&raw).map_err(|e| format!("parse plan {plan_path}: {e}"))?;
    run_worker_from(plan).await
}

pub async fn run_worker_from(plan: WorkerPlan) -> Result<(), String> {
    // 节点密钥必须等于 device 密钥：relay 校验 ticket.member_peer_id 与连接
    // PeerId 一致（relay_network.rs 同款配对：spawn secret == device secret）。
    let secret = hex_to_32(&plan.device_seed)?;
    let bootstrap: Vec<libp2p::Multiaddr> = plan
        .bootstrap
        .iter()
        .map(|s| s.parse::<libp2p::Multiaddr>())
        .collect::<Result<_, _>>()
        .map_err(|e| format!("bad bootstrap addr: {e}"))?;
    let mut client = ocn_client::spawn(ClientConfig { secret, bootstrap })
        .await
        .map_err(|e| format!("client spawn: {e}"))?;

    let admin = RootIdentity::from_secret(hex_to_32(&plan.admin_seed)?);
    let device = DeviceIdentity::from_secret(hex_to_32(&plan.device_seed)?);
    let routes: Vec<RouteIds> = plan
        .routes
        .iter()
        .map(|r| derive_route_ids(r, &admin.public_key()))
        .collect::<Result<_, _>>()?;

    let relay = discover_and_handshake(&client, plan.relay_peer_id.as_deref(), plan.discover_deadline_ms).await?;
    let relay_peer: libp2p::PeerId = relay
        .parse()
        .map_err(|_| format!("bad relay peer id: {relay}"))?;

    // 订阅全部 route；receive 角色开实时 push（延迟测量面）。
    for route in &routes {
        let request = RouteSubscribeRequest {
            route_id: route.route_id.to_vec(),
            ticket: Some(ticket(&admin, route, &device)),
            enable_realtime_push: plan.role == WorkerRole::Receive,
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            match client.subscribe(relay_peer, request.clone()).await {
                Ok(response) => {
                    if !response.accepted {
                        return Err(format!("subscription rejected for route {:02x?}", route.route_id));
                    }
                    break;
                }
                Err(_) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(e) => return Err(format!("subscribe never succeeded: {e}")),
            }
        }
        emit(
            "subscribed",
            None,
            Some(relay.clone()),
            Some(hex_encode(&route.route_id)),
        );
    }

    match plan.role {
        WorkerRole::Send => {
            let payload = vec![0u8; plan.payload_bytes];
            let mut sent = 0;
            let mut last_resub = std::time::Instant::now();
            while sent < plan.send_count {
                let route = &routes[sent % routes.len()];
                let env = envelope(&admin, &device, route, &payload);
                let message_id = hex_encode(
                    env.message_id.as_slice(),
                );
                // 传输层错误带 deadline 重试（churn 场景 relay 重启必须可存活）。
                // Rejected 分两类：RelayUnavailable(3001) 是存储层暂时不可用
                // （S5 排他锁注入 → SQLITE_BUSY），语义「稍后重试」，与传输
                // 错误同等重试；其余 Rejected 是策略性拒绝（票据/格式），
                // 立即失败——复刻 harness submit 纪律。
                let deadline = std::time::Instant::now() + Duration::from_secs(30);
                loop {
                    match client.submit(relay_peer, &env).await {
                        Ok(outcome) => {
                            if outcome.status == SubmitStatus::Rejected as i32 {
                                let unavailable = outcome
                                    .error
                                    .as_ref()
                                    .is_some_and(|e| e.code == OcnError::RelayUnavailable.code());
                                assert!(
                                    unavailable,
                                    "submit must not be policy-rejected: {:?}",
                                    outcome.error
                                );
                                if std::time::Instant::now() < deadline {
                                    tokio::time::sleep(Duration::from_millis(200)).await;
                                    continue;
                                }
                                return Err("submit rejected (relay unavailable) past deadline".into());
                            }
                            break;
                        }
                        Err(_) if std::time::Instant::now() < deadline => {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                        Err(e) => return Err(format!("submit never succeeded: {e}")),
                    }
                }
                // 发送事件时间戳：submit 返回后取（应用层口径，Review Focus #3）。
                emit("sent", Some(message_id), Some(relay.clone()), Some(hex_encode(&route.route_id)));
                sent += 1;
                if sent < plan.send_count {
                    // churn 补丁：relay 重启丢失内存态路由订阅（含 gossipsub
                    // topic 成员资格），无人重订阅则该 relay 永久掉出同步
                    // mesh。worker 每 5s best-effort 重订阅（真实 client API；
                    // 重订阅语义本身是 M3.6.1 client churn 待验证问题）。
                    if last_resub.elapsed() >= Duration::from_secs(5) {
                        last_resub = std::time::Instant::now();
                        resubscribe_all(&client, relay_peer, &routes, &admin, &device, false).await;
                    }
                    tokio::time::sleep(Duration::from_millis(plan.interval_ms)).await;
                }
            }
        }
        WorkerRole::Receive => {
            let cap = Duration::from_millis(plan.duration_cap_ms);
            let deadline = std::time::Instant::now() + cap;
            let mut last_resub = std::time::Instant::now();
            while std::time::Instant::now() < deadline {
                if let Ok(Some(env)) =
                    tokio::time::timeout(Duration::from_secs(1), client.recv_push()).await
                {
                    let message_id = hex_encode(env.message_id.as_slice());
                    // 接收事件时间戳：recv_push 返回后取（应用层口径）。
                    emit("received", Some(message_id), None, None);
                }
                if last_resub.elapsed() >= Duration::from_secs(5) {
                    last_resub = std::time::Instant::now();
                    resubscribe_all(&client, relay_peer, &routes, &admin, &device, true).await;
                }
            }
        }
    }
    emit("done", None, None, None);
    Ok(())
}

fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// churn 补丁：best-effort 重订阅全部 route（relay 重启后恢复 topic
/// 成员资格）。每调用带 2s 超时——对死 relay 的 RPC 可能永不返回，
/// 不设超时会冻结 worker 的整个循环，后续重试全部停摆。
async fn resubscribe_all(
    client: &ClientHandle,
    relay_peer: libp2p::PeerId,
    routes: &[RouteIds],
    admin: &RootIdentity,
    device: &DeviceIdentity,
    enable_realtime_push: bool,
) {
    for route in routes {
        let request = RouteSubscribeRequest {
            route_id: route.route_id.to_vec(),
            ticket: Some(ticket(admin, route, device)),
            enable_realtime_push,
        };
        let _ = tokio::time::timeout(Duration::from_secs(2), client.subscribe(relay_peer, request)).await;
    }
}

/// 跨进程单调时钟（docs/12 §1.4 单调时钟纪律）：同一台机器的
/// CLOCK_MONOTONIC_RAW——不受 NTP/手动校时影响，机器级统一基准，
/// 各进程取值可直接相减。单位：纳秒（自系统启动起）。
/// 禁止用进程内 `Instant` 差值或 SystemTime 墙钟做跨进程时间戳。
pub fn mono_ns() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    assert_eq!(unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut ts) }, 0);
    (ts.tv_sec as u64) * 1_000_000_000 + ts.tv_nsec as u64
}

#[derive(Debug, serde::Serialize)]
struct Event<'a> {
    kind: &'a str,
    ts_ns: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    message_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    relay: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    route: Option<String>,
}

fn emit(kind: &str, message_id: Option<String>, relay: Option<String>, route: Option<String>) {
    let event = Event {
        kind,
        ts_ns: mono_ns(),
        message_id,
        relay,
        route,
    };
    println!("{}", serde_json::to_string(&event).unwrap());
    use std::io::Write;
    let _ = std::io::stdout().flush();
}

fn hex_to_32(s: &str) -> Result<[u8; 32], String> {
    let bytes = hex_decode(s)?;
    bytes.try_into().map_err(|_| format!("seed must be 32 bytes: {s}"))
}

fn hex_decode(s: &str) -> Result<Vec<u8>, String> {
    if s.len() % 2 != 0 {
        return Err(format!("odd-length hex: {s}"));
    }
    (0..s.len() / 2)
        .map(|i| {
            u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).map_err(|e| format!("bad hex: {e}"))
        })
        .collect()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

const HOUR_MS: u64 = 3_600_000;

/// 与 M3.5.6 harness 同款的固定 route key（tests/common ROUTE_KEY）。
/// route_id 是派生值——裸 32 字节会被 relay 拒绝订阅。
const ROUTE_KEY: [u8; 32] = [0x24; 32];

fn derive_route_ids(seed_hex: &str, issuer_pk: &[u8; 32]) -> Result<RouteIds, String> {
    let seed = hex_to_32(seed_hex)?;
    Ok(derive_route(&seed, &ROUTE_KEY, issuer_pk))
}

fn ticket(admin: &RootIdentity, route: &RouteIds, device: &DeviceIdentity) -> GroupAdmissionTicket {
    issue_ticket(
        admin,
        GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route.route_id.to_vec(),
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
            route_salt: route.route_salt.to_vec(),
        },
    )
}

fn envelope(
    admin: &RootIdentity,
    device: &DeviceIdentity,
    route: &RouteIds,
    payload: &[u8],
) -> MessageEnvelope {
    let body = MessageEnvelopeBody {
        version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
        route_id: route.route_id.to_vec(),
        sender_peer_id: peer_id_from_ed25519(&device.public_key()).unwrap().to_bytes(),
        sender_device_id: vec![4; 32],
        epoch: 1,
        message_type: MessageType::MlsApplication as i32,
        created_at_ms: now_ms(),
        ttl_seconds: 600,
        mls_payload: payload.to_vec(),
        sender_card: Vec::new(),
    };
    build_envelope(device, &body, ticket(admin, route, device))
}

/// 发现+握手循环的可注入接口（§A2-修复：deadline 绕过缺陷的单测需要
/// stub 源；ClientHandle 实现只做类型适配，行为不变）。
trait RelayDiscovery {
    async fn discover_relays(&self) -> Result<Vec<libp2p::PeerId>, String>;
    /// 返回 handshake 是否 accepted。
    async fn handshake(&self, relay: libp2p::PeerId) -> Result<bool, String>;
}

impl RelayDiscovery for ClientHandle {
    async fn discover_relays(&self) -> Result<Vec<libp2p::PeerId>, String> {
        self.discover_relays()
            .await
            .map(|v| v.into_iter().map(|info| info.peer_id).collect())
            .map_err(|e| e.to_string())
    }

    async fn handshake(&self, relay: libp2p::PeerId) -> Result<bool, String> {
        self.handshake(relay)
            .await
            .map(|r| r.accepted)
            .map_err(|e| e.to_string())
    }
}

async fn discover_and_handshake<D: RelayDiscovery>(
    client: &D,
    relay_peer_id: Option<&str>,
    deadline_ms: u64,
) -> Result<String, String> {
    // 发现循环（沿用 harness wait_for_client_peer 模式）。
    // 目标匹配：优先 PeerId 精确匹配（discovered 顺序 ≠ spawn 顺序）。
    let deadline = std::time::Instant::now() + Duration::from_millis(deadline_ms);
    loop {
        // §A2-修复：deadline 检查必须在循环顶（每次迭代可达）。原底部检查
        // 被 target-not-found 的 `sleep+continue` 绕过——目标 relay 持续不出
        // 现在 discovered（GetAdvertisement 反复失败）时循环无限旋转，60s
        // deadline 永不触发（retest-a2 relay-47 S/R 对：2531/2536 次查询
        // 风暴 706s 无 fatal，SIGKILL 才死）。
        if std::time::Instant::now() > deadline {
            return Err("client could not discover+handshake any relay within deadline".into());
        }
        let discovered = client.discover_relays().await.unwrap_or_default();
        if !discovered.is_empty() {
            emit("discovered", None, Some(discovered.len().to_string()), None);
            // 指定了目标 relay 时必须精确匹配——记录传播有先后，首轮发现
            // 缺目标就回退 discovered[0] 会让 worker 悄悄挂错 relay（S4 里
            // relay-2 因此全程零订阅）。继续循环等目标出现（60s deadline）。
            let info = match relay_peer_id
                .and_then(|id| discovered.iter().find(|info| info.to_string() == id))
            {
                Some(info) => info,
                None if relay_peer_id.is_some() => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                None => &discovered[0],
            };
            if let Ok(true) = client.handshake(*info).await {
                let relay = info.to_string();
                emit("handshaked", None, Some(relay.clone()), None);
                return Ok(relay);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[cfg(test)]
mod clock_tests {
    #[test]
    fn monotonic_clock_is_non_decreasing() {
        let a = super::mono_ns();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let b = super::mono_ns();
        assert!(b > a, "monotonic clock must advance: {a} -> {b}");
    }

    #[test]
    fn worker_plan_discover_deadline_defaults_to_60s() {
        // 旧 plan JSON 不带该字段——serde default 保证 M3.6.1 plan 仍可解析，
        // 默认 60s = 既有行为（probe.sh R1 基线可比性）。
        let raw = r#"{"data_dir":"/tmp","bootstrap":[],"routes":[],"admin_seed":"00",
            "device_seed":"00","role":"send","send_count":0,"interval_ms":0,
            "payload_bytes":8,"relay_peer_id":null,"duration_cap_ms":1}"#;
        let plan: super::WorkerPlan = serde_json::from_str(raw).unwrap();
        assert_eq!(plan.discover_deadline_ms, 60_000);
    }

    /// §A2-修复 RED（M3.6.2 retest-a2 指认）：目标 relay 持续不出现在
    /// discovered（GetAdvertisement 反复失败）时，`sleep+continue` 分支
    /// 绕过循环底部的 deadline 检查——循环无限旋转（retest-a2 relay-47
    /// S/R 对：2531/2536 次查询风暴 706s 无 fatal，SIGKILL 才死）。
    /// deadline 语义：循环必须在 deadline 后带 Err 退出。
    #[tokio::test]
    async fn discover_loop_deadline_fires_when_target_never_discovered() {
        struct StubTargetNeverAppears;
        impl super::RelayDiscovery for StubTargetNeverAppears {
            async fn discover_relays(&self) -> Result<Vec<libp2p::PeerId>, String> {
                Ok(vec![libp2p::PeerId::random()]) // 非空但永不含目标
            }
            async fn handshake(&self, _relay: libp2p::PeerId) -> Result<bool, String> {
                Ok(false)
            }
        }
        let started = std::time::Instant::now();
        let r = super::discover_and_handshake(&StubTargetNeverAppears, Some("not-a-peer-id"), 100).await;
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "loop must exit at deadline (100ms), not spin forever: took {:?}",
            started.elapsed()
        );
        match r {
            Err(e) => assert!(e.contains("deadline"), "expected deadline Err, got Err({e})"),
            Ok(relay) => panic!("expected deadline Err, got Ok({relay})"),
        }
    }
}

#[cfg(test)]
// 测试经 SERIAL 锁强制串行（端口段互斥；锁生命周期=测试全程，
// 单锁无重入、无死锁面）——await_holding_lock 告警定向豁免。
#[allow(clippy::await_holding_lock)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn worker_sends_against_one_relay_and_relay_persists() {
        let _guard = crate::test_lock::SERIAL.lock().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let bin = crate::topology::ensure_relay_bin(&None);
        let mut relay =
            crate::topology::RelayProcess::spawn(&bin, tmp.path(), crate::topology::PORT_BASE, &[])
                .unwrap();
        let plan = WorkerPlan {
            data_dir: tmp.path().join("w0").to_str().unwrap().into(),
            bootstrap: vec![relay.listen_addr.to_string()],
            routes: vec![hex32(0x42)],
            admin_seed: hex32(1),
            device_seed: hex32(5),
            role: WorkerRole::Send,
            send_count: 3,
            interval_ms: 50,
            payload_bytes: 64,
            relay_peer_id: Some(relay.peer_id.to_string()),
            duration_cap_ms: 30_000,
            discover_deadline_ms: 60_000,
        };
        // 计划 JSON 必须能反序列化回 WorkerPlan（serde 往返即被测面）。
        let round: WorkerPlan =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(round, plan);

        run_worker_from(plan).await.expect("worker run");
        let db = tmp.path().join("database/relay.db");
        assert_eq!(crate::consistency::count_messages(&db), 3);
        relay.stop();
    }

    fn hex32(b: u8) -> String {
        [b; 32].iter().map(|x| format!("{x:02x}")).collect()
    }
}
