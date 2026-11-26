use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use libp2p::kad::{self, GetProvidersOk, QueryId, QueryResult, RecordKey};
use libp2p::request_response::{self, OutboundRequestId};
use libp2p::swarm::SwarmEvent;
use libp2p::{identify, Multiaddr, PeerId, Swarm};
use ocn_core::relay::{verify_advertisement, verify_receipt};
use ocn_core::OcnError;
use ocn_net::behaviour::OcnBehaviourEvent;
use ocn_net::protocol::{RELAY_PROVIDER_KEY, SYNC_WATERMARK_FEATURE};
use ocn_net::swarm::{build_swarm, keypair_from_secret, multiaddr_without_peer, peer_id_from_multiaddr};
use ocn_net::{OcnBehaviour, Redialer};
use ocn_proto::v1::{
    CacheSyncRequest, CacheSyncResponse, GetAdvertisementRequest, GetAdvertisementResponse, HandshakeRequest, HandshakeResponse, MessageEnvelope,
    MessagePushAck, MessagePushNotify, MessageSubmitRequest, MessageSubmitResponse, NodeRole, ProtocolVersion,
    RouteSubscribeRequest, RouteSubscribeResponse, SubmitStatus,
};
use prost::Message;
use tokio::sync::{mpsc, oneshot};

/// find_providers 等待 kad 查询完成的上限。与 behaviour 级 request timeout
/// 对齐（10s）；kad 查询 `step.last` 永不到达时由此兜底（M3.6.2 §A2-修复）。
const FIND_PROVIDERS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    #[error("network request failed: {0}")]
    Network(String),
    #[error("malformed response from relay")]
    Malformed,
    #[error(transparent)]
    Protocol(#[from] OcnError),
    #[error("client actor stopped")]
    ActorStopped,
    #[error("need exactly two distinct relays for R2 submission")]
    InvalidRelaySet,
    #[error("only {0} relay(s) returned a valid receipt; R2 requires 2")]
    NotReplicated(usize),
}

pub struct ClientConfig {
    pub secret: [u8; 32],
    pub bootstrap: Vec<Multiaddr>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayInfo {
    pub peer_id: PeerId,
    pub public_key: [u8; 32],
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct R2Outcome {
    pub message_id: [u8; 32],
    pub relay_ids: Vec<PeerId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Handshake,
    Discovery,
    Group,
    Message,
    Sync,
}

type RpcReply = oneshot::Sender<Result<Vec<u8>, ClientError>>;

enum Command {
    FindProviders { reply: oneshot::Sender<Vec<PeerId>> },
    IsConnected { peer: PeerId, reply: oneshot::Sender<bool> },
    Rpc { peer: PeerId, kind: Kind, payload: Vec<u8>, reply: RpcReply },
}

pub struct ClientHandle {
    peer_id: PeerId,
    cmd_tx: mpsc::UnboundedSender<Command>,
    push_rx: mpsc::UnboundedReceiver<MessageEnvelope>,
}

pub async fn spawn(config: ClientConfig) -> Result<ClientHandle, Box<dyn Error + Send + Sync>> {
    let keypair = keypair_from_secret(config.secret);
    let peer_id = PeerId::from(keypair.public());
    let mut swarm = build_swarm(keypair)?;

    let mut redialer = Redialer::new();
    for addr in &config.bootstrap {
        redialer.track(addr);
        if let Some(peer) = peer_id_from_multiaddr(addr) {
            swarm
                .behaviour_mut()
                .kad
                .add_address(&peer, multiaddr_without_peer(addr));
        }
        emit_metrics(dial_line(mono_ns(), &dial_peer_label(addr), "bootstrap"));
        swarm.dial(addr.clone())?;
    }
    let _ = swarm.behaviour_mut().kad.bootstrap();

    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (push_tx, push_rx) = mpsc::unbounded_channel();
    let actor = Client {
        swarm,
        providers: HashMap::new(),
        rpcs: HashMap::new(),
        push_tx,
        redialer,
        connected_at: HashMap::new(),
    };
    tokio::spawn(actor.run(cmd_rx));

    Ok(ClientHandle {
        peer_id,
        cmd_tx,
        push_rx,
    })
}

impl ClientHandle {
    pub fn peer_id(&self) -> PeerId {
        self.peer_id
    }

    /// Whether the swarm holds an established connection to `peer` right
    /// now (the relay panel's status column).
    pub async fn is_connected(&self, peer: PeerId) -> Result<bool, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::IsConnected { peer, reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)
    }

    pub async fn discover_relays(&self) -> Result<Vec<RelayInfo>, ClientError> {
        use futures::stream::{self, StreamExt};
        let providers = self.find_providers().await?;
        let relays = stream::iter(providers)
            .map(|peer| async move {
                let bytes = self
                    .rpc(peer, Kind::Discovery, GetAdvertisementRequest {}.encode_to_vec())
                    .await
                    .ok()?;
                let response = GetAdvertisementResponse::decode(bytes.as_slice()).ok()?;
                let advertisement = response.advertisement?;
                let body = verify_advertisement(&advertisement, &peer.to_bytes(), now_ms()).ok()?;
                let public_key = <[u8; 32]>::try_from(body.public_key.as_slice()).ok()?;
                Some(RelayInfo { peer_id: peer, public_key })
            })
            .buffer_unordered(8)
            .filter_map(|opt| async move { opt })
            .collect()
            .await;
        Ok(relays)
    }

    pub async fn handshake(&self, relay: PeerId) -> Result<HandshakeResponse, ClientError> {
        let request = HandshakeRequest {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            peer_id: self.peer_id.to_bytes(),
            role: NodeRole::Client as i32,
            supported_features: vec!["ocn.r2.v1".into(), SYNC_WATERMARK_FEATURE.into()],
            max_message_size: 1_048_576,
            nonce: now_ms().to_be_bytes().to_vec(),
            timestamp_ms: now_ms(),
        };
        let bytes = self.rpc(relay, Kind::Handshake, request.encode_to_vec()).await?;
        HandshakeResponse::decode(bytes.as_slice()).map_err(|_| ClientError::Malformed)
    }

    pub async fn subscribe(
        &self,
        relay: PeerId,
        request: RouteSubscribeRequest,
    ) -> Result<RouteSubscribeResponse, ClientError> {
        let bytes = self.rpc(relay, Kind::Group, request.encode_to_vec()).await?;
        RouteSubscribeResponse::decode(bytes.as_slice()).map_err(|_| ClientError::Malformed)
    }

    pub async fn sync(
        &self,
        relay: PeerId,
        request: CacheSyncRequest,
    ) -> Result<CacheSyncResponse, ClientError> {
        let bytes = self.rpc(relay, Kind::Sync, request.encode_to_vec()).await?;
        CacheSyncResponse::decode(bytes.as_slice()).map_err(|_| ClientError::Malformed)
    }

    pub async fn submit(
        &self,
        relay: PeerId,
        envelope: &MessageEnvelope,
    ) -> Result<MessageSubmitResponse, ClientError> {
        let request = MessageSubmitRequest {
            envelope: Some(envelope.clone()),
            request_id: 0,
        };
        let bytes = self.rpc(relay, Kind::Message, request.encode_to_vec()).await?;
        MessageSubmitResponse::decode(bytes.as_slice()).map_err(|_| ClientError::Malformed)
    }

    pub async fn submit_r2(
        &self,
        relays: &[RelayInfo],
        envelope: &MessageEnvelope,
    ) -> Result<R2Outcome, ClientError> {
        let [first, second] = relays else {
            return Err(ClientError::InvalidRelaySet);
        };
        if first.peer_id == second.peer_id {
            return Err(ClientError::InvalidRelaySet);
        }
        let (a, b) = futures::future::join(
            self.submit(first.peer_id, envelope),
            self.submit(second.peer_id, envelope),
        )
        .await;

        let message_id: [u8; 32] = envelope
            .message_id
            .as_slice()
            .try_into()
            .map_err(|_| OcnError::InvalidFormat)?;
        let mut relay_ids = Vec::new();
        for (info, result) in relays.iter().zip([a, b]) {
            let Ok(response) = result else { continue };
            let accepted = response.status == SubmitStatus::Accepted as i32
                || response.status == SubmitStatus::Duplicate as i32;
            let Some(receipt) = response.receipt.filter(|_| accepted) else {
                continue;
            };
            let Ok(body) = verify_receipt(&receipt, &info.public_key) else {
                continue;
            };
            if body.message_id == message_id && body.relay_id == info.peer_id.to_bytes() {
                relay_ids.push(info.peer_id);
            }
        }

        if relay_ids.len() < 2 {
            return Err(ClientError::NotReplicated(relay_ids.len()));
        }
        Ok(R2Outcome { message_id, relay_ids })
    }

    pub async fn recv_push(&mut self) -> Option<MessageEnvelope> {
        self.push_rx.recv().await
    }

    async fn find_providers(&self) -> Result<Vec<PeerId>, ClientError> {
        self.find_providers_with(FIND_PROVIDERS_TIMEOUT).await
    }

    async fn find_providers_with(&self, timeout: std::time::Duration) -> Result<Vec<PeerId>, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::FindProviders { reply })
            .map_err(|_| ClientError::ActorStopped)?;
        // §A2-修复（M3.6.2）：kad 查询 step.last 永不到达时，无界 oneshot
        // await 曾把发现循环永久阻塞（A2 战役：每轮 3 对 worker 55k
        // kad_steps 静默卡死，deadline 兜底永不可达）。超时 → Err → 调用方
        // （bench 发现循环 100ms 重试 / 产品侧调用方错误处理）可恢复。
        // 上限与 behaviour 级 request timeout（10s）对齐。
        match tokio::time::timeout(timeout, rx).await {
            Ok(r) => r.map_err(|_| ClientError::ActorStopped),
            Err(_) => Err(ClientError::Network(
                "find_providers: query did not complete in time".into(),
            )),
        }
    }

    async fn rpc(&self, peer: PeerId, kind: Kind, payload: Vec<u8>) -> Result<Vec<u8>, ClientError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::Rpc { peer, kind, payload, reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)?
    }
}

struct Client {
    swarm: Swarm<OcnBehaviour>,
    providers: HashMap<QueryId, (HashSet<PeerId>, oneshot::Sender<Vec<PeerId>>)>,
    rpcs: HashMap<(Kind, OutboundRequestId), RpcReply>,
    push_tx: mpsc::UnboundedSender<MessageEnvelope>,
    redialer: Redialer,
    /// W2 观测状态：peer→ConnectionEstablished 时刻（进程内 Instant），
    /// 仅 identify_done 行的 since_conn_ms 用，不进任何控制流。
    connected_at: HashMap<PeerId, std::time::Instant>,
}

impl Client {
    async fn run(mut self, mut commands: mpsc::UnboundedReceiver<Command>) {
        loop {
            tokio::select! {
                event = self.swarm.select_next_some() => self.on_event(event),
                Some(addr) = self.redialer.next_due() => {
                    emit_metrics(dial_line(mono_ns(), &dial_peer_label(&addr), "redial"));
                    let _ = self.swarm.dial(addr);
                }
                command = commands.recv() => match command {
                    Some(command) => self.on_command(command),
                    None => break,
                },
            }
        }
    }

    fn on_command(&mut self, command: Command) {
        match command {
            Command::IsConnected { peer, reply } => {
                let _ = reply.send(self.swarm.is_connected(&peer));
            }
            Command::FindProviders { reply } => {
                let id = self
                    .swarm
                    .behaviour_mut()
                    .kad
                    .get_providers(RecordKey::new(&RELAY_PROVIDER_KEY));
                self.providers.insert(id, (HashSet::new(), reply));
            }
            Command::Rpc { peer, kind, payload, reply } => {
                let behaviour = self.swarm.behaviour_mut();
                let id = match kind {
                    Kind::Handshake => behaviour.handshake.send_request(&peer, payload),
                    Kind::Discovery => behaviour.discovery.send_request(&peer, payload),
                    Kind::Group => behaviour.group.send_request(&peer, payload),
                    Kind::Message => behaviour.message.send_request(&peer, payload),
                    Kind::Sync => behaviour.sync.send_request(&peer, payload),
                };
                self.rpcs.insert((kind, id), reply);
            }
        }
    }

    fn on_event(&mut self, event: SwarmEvent<OcnBehaviourEvent>) {
        let event = match event {
            SwarmEvent::ConnectionEstablished { peer_id, established_in, endpoint, .. } => {
                emit_metrics(conn_established_line(mono_ns(), &peer_id.to_string(),
                    established_in.as_millis() as u64, endpoint.is_dialer()));
                self.connected_at.insert(peer_id, std::time::Instant::now());
                self.redialer.on_connected(&peer_id);
                return;
            }
            SwarmEvent::ConnectionClosed { peer_id, num_established: 0, .. } => {
                self.connected_at.remove(&peer_id);
                self.redialer.on_disconnected(&peer_id);
                return;
            }
            SwarmEvent::OutgoingConnectionError { peer_id: Some(peer_id), error, .. } => {
                emit_metrics(conn_failed_line(mono_ns(), &peer_id.to_string(), &error.to_string()));
                self.redialer.on_disconnected(&peer_id);
                return;
            }
            SwarmEvent::Behaviour(event) => event,
            _ => return,
        };
        match event {
            OcnBehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. }) => {
                let since = self.connected_at.get(&peer_id)
                    .map(|t| t.elapsed().as_millis() as u64).unwrap_or(0);
                let relay_proto = info.protocols.iter()
                    .any(|p| p.as_ref().starts_with("/ocn"));
                emit_metrics(identify_done_line(mono_ns(), &peer_id.to_string(), since,
                    info.protocols.len(), relay_proto, None));
                for addr in info.listen_addrs {
                    self.swarm.behaviour_mut().kad.add_address(&peer_id, addr);
                }
            }
            OcnBehaviourEvent::Identify(identify::Event::Error { peer_id, error, .. }) => {
                let since = self.connected_at.get(&peer_id)
                    .map(|t| t.elapsed().as_millis() as u64).unwrap_or(0);
                emit_metrics(identify_done_line(mono_ns(), &peer_id.to_string(), since,
                    0, false, Some(&error.to_string())));
            }
            OcnBehaviourEvent::Kad(kad::Event::OutboundQueryProgressed {
                id, result, stats, step,
            }) => {
                // W3：所有查询（含 bootstrap）都记进度行（降级口径，裁决 R1）。
                emit_metrics(kad_step_line(mono_ns(), &id.to_string(), step.count.get(),
                    step.last, stats.num_requests(), stats.num_successes(),
                    stats.num_failures(), stats.num_pending(),
                    stats.duration().map(|d| d.as_millis() as u64).unwrap_or(0)));
                if let QueryResult::GetProviders(result) = result {
                    if let Some((found, _)) = self.providers.get_mut(&id) {
                        if let Ok(GetProvidersOk::FoundProviders { providers, .. }) = result {
                            found.extend(providers);
                        }
                    }
                    if step.last {
                        if let Some((found, reply)) = self.providers.remove(&id) {
                            let _ = reply.send(found.into_iter().collect());
                        }
                    }
                }
            }
            OcnBehaviourEvent::Handshake(e) => self.on_response(Kind::Handshake, e),
            OcnBehaviourEvent::Discovery(e) => self.on_response(Kind::Discovery, e),
            OcnBehaviourEvent::Group(e) => self.on_response(Kind::Group, e),
            OcnBehaviourEvent::Message(e) => self.on_response(Kind::Message, e),
            OcnBehaviourEvent::Sync(e) => self.on_response(Kind::Sync, e),
            OcnBehaviourEvent::Push(request_response::Event::Message {
                message: request_response::Message::Request { request, channel, .. },
                ..
            }) => self.on_push(&request, channel),
            _ => {}
        }
    }

    fn on_response(&mut self, kind: Kind, event: request_response::Event<Vec<u8>, Vec<u8>>) {
        match event {
            request_response::Event::Message {
                message: request_response::Message::Response { request_id, response },
                ..
            } => {
                if let Some(reply) = self.rpcs.remove(&(kind, request_id)) {
                    let _ = reply.send(Ok(response));
                }
            }
            request_response::Event::OutboundFailure { request_id, error, .. } => {
                if let Some(reply) = self.rpcs.remove(&(kind, request_id)) {
                    let _ = reply.send(Err(ClientError::Network(format!("{error:?}"))));
                }
            }
            _ => {}
        }
    }

    fn on_push(&mut self, request: &[u8], channel: request_response::ResponseChannel<Vec<u8>>) {
        let Ok(notify) = MessagePushNotify::decode(request) else {
            return;
        };
        let Some(envelope) = notify.envelope else {
            return;
        };
        let ack = MessagePushAck {
            message_id: envelope.message_id.clone(),
            accepted: true,
        };
        let _ = self.swarm.behaviour_mut().push.send_response(channel, ack.encode_to_vec());
        let _ = self.push_tx.send(envelope);
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is after the unix epoch")
        .as_millis() as u64
}

/// 跨进程单调时钟（docs/12 §1.4）：CLOCK_MONOTONIC_RAW，机器级统一基准，
/// 单位纳秒。与 ocn-bench worker::mono_ns 同实现——插桩行 ts_ns 用它，
/// 保证与 worker events.jsonl 可直接相减。
fn mono_ns() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    assert_eq!(unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_RAW, &mut ts) }, 0);
    (ts.tv_sec as u64) * 1_000_000_000 + ts.tv_nsec as u64
}

/// 字符串值的 JSON 转义（含引号/反斜杠），key 顺序由 format! 定死——
/// serde_json::json! 默认 BTreeMap 按字母序输出，"t" 不在行首会让
/// bench 解析器的 `{"t":` 锚点整体失配。
fn json_str(s: &str) -> String {
    serde_json::to_string(s).unwrap()
}

/// W1：dial 行的 peer 标签——multiaddr 带 /p2p 段取 PeerId，否则回退
/// 地址串（orchestrator 种子地址无 /p2p 段；只读口径，不影响控制流）。
fn dial_peer_label(addr: &libp2p::Multiaddr) -> String {
    peer_id_from_multiaddr(addr)
        .map(|p| p.to_string())
        .unwrap_or_else(|| addr.to_string())
}

/// W1：dial 发起（origin = bootstrap | redial）。
fn dial_line(ts_ns: u64, peer: &str, origin: &str) -> String {
    format!("{{\"t\":\"dial\",\"ts_ns\":{ts_ns},\"peer\":{},\"origin\":\"{origin}\"}}", json_str(peer))
}

/// W1：连接建立——established_in = dial 发起→连接建立（含 QUIC 握手）
/// 的进程内 Duration 差，口径见 api-verification.md 裁决 R2。
fn conn_established_line(ts_ns: u64, peer: &str, established_in_ms: u64, outgoing: bool) -> String {
    format!(
        "{{\"t\":\"conn_established\",\"ts_ns\":{ts_ns},\"peer\":{},\"established_in_ms\":{established_in_ms},\"outgoing\":{outgoing}}}",
        json_str(peer)
    )
}

/// W1：连接失败（error 截断 120 字符防长堆栈撑爆行）。
fn conn_failed_line(ts_ns: u64, peer: &str, error: &str) -> String {
    let error = &error.chars().take(120).collect::<String>();
    format!(
        "{{\"t\":\"conn_failed\",\"ts_ns\":{ts_ns},\"peer\":{},\"error\":{}}}",
        json_str(peer),
        json_str(error)
    )
}

fn emit_metrics(line: String) {
    tracing::info!(target: "ocn_metrics", "{line}");
}

/// W3：kad 查询进度。降级口径（api-verification.md 裁决 R1）：libp2p-kad
/// 0.46.2 QueryStats 无分相耗时，dur_ms 是查询全程；「排队/并发受限」由
/// pend 随 step 的变化间接推断（默认并发 α=3）。
// 9 参 = 行 schema 逐字段（collect.rs:23-47 冻结）；打包结构体会掩盖 schema
// 与 emitted 行的对应关系——这里显式豁免 lint，非实质 warning。
#[allow(clippy::too_many_arguments)]
fn kad_step_line(ts_ns: u64, query: &str, step: usize, last: bool, req: u32, succ: u32, fail: u32, pend: u32, dur_ms: u64) -> String {
    format!(
        "{{\"t\":\"kad_step\",\"ts_ns\":{ts_ns},\"query\":\"{query}\",\"step\":{step},\"last\":{last},\"req\":{req},\"succ\":{succ},\"fail\":{fail},\"pend\":{pend},\"dur_ms\":{dur_ms}}}"
    )
}

/// W2：identify 完成（或失败）。since_conn_ms = ConnectionEstablished→
/// identify 事件的进程内差。协议集摘要 = 协议总数 + 是否含 /ocn 协议
/// （relay 身份信号），不逐条罗列防行膨胀。
fn identify_done_line(ts_ns: u64, peer: &str, since_conn_ms: u64, protocols: usize, relay_proto: bool, error: Option<&str>) -> String {
    match error {
        None => format!(
            "{{\"t\":\"identify_done\",\"ts_ns\":{ts_ns},\"peer\":{},\"since_conn_ms\":{since_conn_ms},\"protocols\":{protocols},\"relay_proto\":{relay_proto}}}",
            json_str(peer)
        ),
        Some(e) => format!(
            "{{\"t\":\"identify_done\",\"ts_ns\":{ts_ns},\"peer\":{},\"since_conn_ms\":{since_conn_ms},\"protocols\":{protocols},\"relay_proto\":{relay_proto},\"error\":{}}}",
            json_str(peer),
            json_str(&e.chars().take(120).collect::<String>())
        ),
    }
}

#[cfg(test)]
mod discovery_metrics_tests {
    use super::*;

    #[tokio::test]
    async fn find_providers_bounded_when_query_never_completes() {
        // §A2-修复 RED（M3.6.2 战役指认）：kad get_providers 查询的 step.last
        // 永不到达时（A2 战役每轮恰 3 对 worker 55k kad_steps 静默卡死），
        // 无界 oneshot await 会把发现循环永久阻塞——deadline 检查永不可达。
        // actor 持有 reply 不发送（模拟查询挂起）→ 超时必须返回 Err 而非挂起。
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();
        let (_ptx, push_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut parked = Vec::new();
            while let Some(cmd) = cmd_rx.recv().await {
                if let Command::FindProviders { reply } = cmd {
                    parked.push(reply); // 持有不发——接收端保持 pending
                }
            }
        });
        let handle = ClientHandle {
            peer_id: PeerId::random(),
            cmd_tx,
            push_rx,
        };
        let started = std::time::Instant::now();
        let r = handle.find_providers_with(std::time::Duration::from_millis(50)).await;
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "超时必须生效：实际耗时 {:?}",
            started.elapsed()
        );
        assert!(
            matches!(r, Err(ClientError::Network(ref m)) if m.contains("find_providers")),
            "超时应返回 Network 错误而非挂起或 ActorStopped：{r:?}"
        );
    }

    #[tokio::test]
    async fn is_connected_is_false_for_a_peer_never_dialed() {
        let handle = spawn(ClientConfig { secret: [9; 32], bootstrap: vec![] })
            .await
            .expect("spawn client");
        assert!(!handle.is_connected(PeerId::random()).await.unwrap());
    }

    #[tokio::test]
    async fn is_connected_reports_a_stopped_actor() {
        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (_ptx, push_rx) = mpsc::unbounded_channel();
        drop(cmd_rx);
        let handle = ClientHandle {
            peer_id: PeerId::random(),
            cmd_tx,
            push_rx,
        };
        assert!(matches!(
            handle.is_connected(PeerId::random()).await,
            Err(ClientError::ActorStopped)
        ));
    }

    #[test]
    fn mono_ns_is_non_decreasing() {
        let a = mono_ns();
        std::thread::sleep(std::time::Duration::from_millis(5));
        assert!(mono_ns() > a);
    }

    #[test]
    fn dial_line_schema() {
        let line = dial_line(123, "12D3KooW", "bootstrap");
        assert_eq!(line, "{\"t\":\"dial\",\"ts_ns\":123,\"peer\":\"12D3KooW\",\"origin\":\"bootstrap\"}");
    }

    #[test]
    fn dial_peer_label_falls_back_to_addr() {
        // 回归（M3.6.1 战役冒烟实测）：orchestrator 的种子地址是裸
        // /ip4/../udp/../quic-v1（无 /p2p 段）——dial 行必须照发，peer
        // 标签回退为地址串，否则段1+2 分布永远 n=0、established 全部
        // 误归 peer_dial。
        let kp = libp2p::identity::ed25519::Keypair::generate();
        let peer = libp2p::PeerId::from(libp2p::identity::PublicKey::from(kp.public()));
        let with_peer: libp2p::Multiaddr =
            format!("/ip4/127.0.0.1/udp/41000/quic-v1/p2p/{peer}").parse().unwrap();
        assert_eq!(dial_peer_label(&with_peer), peer.to_string());
        let bare: libp2p::Multiaddr = "/ip4/127.0.0.1/udp/41000/quic-v1".parse().unwrap();
        assert_eq!(dial_peer_label(&bare), "/ip4/127.0.0.1/udp/41000/quic-v1");
    }

    #[test]
    fn conn_established_line_schema() {
        let line = conn_established_line(456, "12D3KooW", 812, true);
        assert_eq!(line, "{\"t\":\"conn_established\",\"ts_ns\":456,\"peer\":\"12D3KooW\",\"established_in_ms\":812,\"outgoing\":true}");
    }

    #[test]
    fn conn_failed_line_schema() {
        let line = conn_failed_line(789, "12D3KooW", "DialFailure");
        assert_eq!(line, "{\"t\":\"conn_failed\",\"ts_ns\":789,\"peer\":\"12D3KooW\",\"error\":\"DialFailure\"}");
    }

    #[test]
    fn conn_failed_line_escapes_json() {
        // error 串可能含引号——serde_json 拼装必须转义，手工 format! 会产出坏行。
        let line = conn_failed_line(1, "12D3KooW", "oops \"}\" {");
        assert!(serde_json::from_str::<serde_json::Value>(&line).is_ok());
    }

    #[test]
    fn identify_done_line_schema() {
        let line = identify_done_line(1000, "12D3KooW", 45, 7, true, None);
        assert_eq!(line, "{\"t\":\"identify_done\",\"ts_ns\":1000,\"peer\":\"12D3KooW\",\"since_conn_ms\":45,\"protocols\":7,\"relay_proto\":true}");
    }

    #[test]
    fn identify_done_line_with_error() {
        let line = identify_done_line(5, "12D3KooW", 0, 0, false, Some("StreamTimeout"));
        assert_eq!(line, "{\"t\":\"identify_done\",\"ts_ns\":5,\"peer\":\"12D3KooW\",\"since_conn_ms\":0,\"protocols\":0,\"relay_proto\":false,\"error\":\"StreamTimeout\"}");
    }

    #[test]
    fn kad_step_line_schema() {
        let line = kad_step_line(2000, "17", 2, false, 6, 4, 1, 1, 822);
        assert_eq!(line, "{\"t\":\"kad_step\",\"ts_ns\":2000,\"query\":\"17\",\"step\":2,\"last\":false,\"req\":6,\"succ\":4,\"fail\":1,\"pend\":1,\"dur_ms\":822}");
    }
}
