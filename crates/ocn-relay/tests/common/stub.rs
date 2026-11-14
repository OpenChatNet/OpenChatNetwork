//! 测试专用 stub Relay（docs/10 §4「慢速 Peer」）：真实 libp2p 节点，
//! 握手立即正常应答（Relay 角色 + range-sync 能力，使请求方将其视为
//! 合格同步对端）；Range Sync 按模式延迟应答空成功页或持通道永不应答。
//! 只存在于测试代码，不依赖任何生产注入接口。

// 同 common/mod.rs：共享 harness 助手按包含它的测试二进制逐个报 dead_code。
#![allow(dead_code)]

use std::time::Duration;

use futures::StreamExt;
use libp2p::request_response::{self, ProtocolSupport, ResponseChannel};
use libp2p::swarm::NetworkBehaviour;
use libp2p::{identify, Multiaddr, PeerId, StreamProtocol, Swarm};
use ocn_net::codec::FramedCodec;
use ocn_net::keypair_from_secret;
use ocn_net::protocol::{
    HANDSHAKE, IDENTIFY, RANGE_SYNC, RANGE_SYNC_FEATURE, SYNC_WATERMARK_FEATURE,
};
use ocn_proto::v1::{
    HandshakeResponse, NodeRole, ProtocolVersion, RelayRangeSyncRequest, RelayRangeSyncResponse,
};
use prost::Message;

pub enum RangeSyncMode {
    /// 延迟 N 毫秒后返回空成功页（慢但在 10s 请求超时内）。
    DelayMs(u64),
    /// 永不应答（持有通道不 drop——drop 会让请求方立即收到 EOF 失败而非
    /// 真实的 10s 请求超时）：请求方只能靠超时脱身。
    Hang,
}

pub struct StubHandle {
    pub peer_id: PeerId,
    pub listen: Multiaddr,
    shutdown: tokio::sync::oneshot::Sender<()>,
}

impl StubHandle {
    pub fn kill(self) {
        let _ = self.shutdown.send(());
    }
}

#[derive(NetworkBehaviour)]
struct StubBehaviour {
    identify: identify::Behaviour,
    handshake: request_response::Behaviour<FramedCodec>,
    range_sync: request_response::Behaviour<FramedCodec>,
}

/// 事件循环内部命令：延迟应答经 mpsc 回到 swarm 任务执行——
/// `send_response` 需要 behaviour 访问权，不能在 spawn 的任务里直接调用。
enum StubCommand {
    HandshakeReply(ResponseChannel<Vec<u8>>, Vec<u8>),
    RangeSyncReply(ResponseChannel<Vec<u8>>, Vec<u8>),
}

pub async fn spawn_stub(secret: [u8; 32], mode: RangeSyncMode) -> StubHandle {
    let keypair = keypair_from_secret(secret);
    let peer_id = PeerId::from(keypair.public());

    let mut swarm = libp2p::SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_quic()
        .with_behaviour(|key| StubBehaviour {
            identify: identify::Behaviour::new(identify::Config::new(
                IDENTIFY.to_string(),
                key.public(),
            )),
            handshake: request_response::Behaviour::new(
                [(StreamProtocol::new(HANDSHAKE), ProtocolSupport::Full)],
                request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
            ),
            range_sync: request_response::Behaviour::new(
                [(StreamProtocol::new(RANGE_SYNC), ProtocolSupport::Full)],
                request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
            ),
        })
        .unwrap()
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(120)))
        .build();

    swarm.listen_on("/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()).unwrap();
    let listen = loop {
        if let libp2p::swarm::SwarmEvent::NewListenAddr { address, .. } = swarm.select_next_some().await {
            break address;
        }
    };

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        // Hang 模式持有的未应答通道（持有而非 drop，见 RangeSyncMode::Hang）。
        let mut held: Vec<ResponseChannel<Vec<u8>>> = Vec::new();
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                cmd = cmd_rx.recv() => match cmd {
                    Some(StubCommand::HandshakeReply(channel, body)) => {
                        let _ = swarm.behaviour_mut().handshake.send_response(channel, body);
                    }
                    Some(StubCommand::RangeSyncReply(channel, body)) => {
                        let _ = swarm.behaviour_mut().range_sync.send_response(channel, body);
                    }
                    None => {}
                },
                event = swarm.select_next_some() => handle_event(&mut swarm, event, &mode, &cmd_tx, &mut held),
            }
        }
    });

    StubHandle { peer_id, listen, shutdown: shutdown_tx }
}

fn handle_event(
    swarm: &mut Swarm<StubBehaviour>,
    event: libp2p::swarm::SwarmEvent<StubBehaviourEvent>,
    mode: &RangeSyncMode,
    cmd_tx: &tokio::sync::mpsc::UnboundedSender<StubCommand>,
    held: &mut Vec<ResponseChannel<Vec<u8>>>,
) {
    let libp2p::swarm::SwarmEvent::Behaviour(event) = event else { return };
    match event {
        StubBehaviourEvent::Handshake(request_response::Event::Message {
            message: request_response::Message::Request { channel, .. },
            ..
        }) => {
            // 握手：立即应答 Relay 角色 + range-sync 能力（与生产 relay 的
            // common_features 形态一致，node.rs:790），使请求方将 stub 记为
            // 合格同步对端。
            let response = HandshakeResponse {
                accepted: true,
                selected_version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
                peer_id: swarm.local_peer_id().to_bytes(),
                role: NodeRole::Relay as i32,
                common_features: vec![
                    SYNC_WATERMARK_FEATURE.into(),
                    RANGE_SYNC_FEATURE.into(),
                ],
                max_message_size: 1_048_576,
                nonce: Vec::new(),
                error: None,
            };
            let _ = cmd_tx.send(StubCommand::HandshakeReply(channel, response.encode_to_vec()));
        }
        StubBehaviourEvent::RangeSync(request_response::Event::Message {
            message: request_response::Message::Request { request, channel, .. },
            ..
        }) => match mode {
            RangeSyncMode::DelayMs(ms) => {
                let Ok(req) = RelayRangeSyncRequest::decode(request.as_slice()) else { return };
                let body = empty_complete_page(&req).encode_to_vec();
                let cmd_tx = cmd_tx.clone();
                let delay = Duration::from_millis(*ms);
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    let _ = cmd_tx.send(StubCommand::RangeSyncReply(channel, body));
                });
            }
            RangeSyncMode::Hang => held.push(channel),
        },
        _ => {}
    }
}

/// 空成功页：sync_complete、游标原样带回、零消息——「慢但对端活着」，
/// 请求方视 stub 为无数据源（fresh），真实数据仍从合格 Peer 拉取。
fn empty_complete_page(req: &RelayRangeSyncRequest) -> RelayRangeSyncResponse {
    RelayRangeSyncResponse {
        missing_envelopes: vec![],
        has_more: false,
        error: None,
        high_watermark: req.high_watermark,
        next_scan_sequence: req.after_local_sequence,
        gap_through_sequence: 0,
        cache_gap: false,
        sync_complete: true,
        sync_id: req.sync_id.clone(),
        returned_messages: 0,
        returned_bytes: 0,
    }
}
