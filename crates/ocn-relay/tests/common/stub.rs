//! Test-only stub Relay (docs/10 §4 "slow Peer"): a real libp2p node whose
//! handshake answers immediately and normally (Relay role + range-sync
//! capability, so the requester counts it as a qualified sync peer); Range
//! Sync either answers an empty success page after a mode-dependent delay or
//! holds the channel and never answers. Lives only in test code; depends on no
//! production injection interface.

// Same as common/mod.rs: shared harness helpers are reported dead_code per
// test binary that includes them.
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
    /// Returns an empty success page after N milliseconds (slow but within
    /// the 10s request timeout).
    DelayMs(u64),
    /// Never answers (holds the channel without dropping it — a drop would
    /// make the requester fail immediately with EOF instead of a real 10s
    /// request timeout): the requester can only escape via timeout.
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

/// Internal event-loop command: a delayed reply goes back through the mpsc to
/// be executed by the swarm task — `send_response` needs behaviour access and
/// cannot be called directly inside a spawned task.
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
        // Channels held unanswered by Hang mode (held rather than dropped; see RangeSyncMode::Hang).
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
            // Handshake: answer immediately with the Relay role + range-sync
            // capability (matching the production relay's common_features
            // shape, node.rs:790), so the requester records the stub as a
            // qualified sync peer.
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

/// Empty success page: sync_complete, cursors echoed back verbatim, zero
/// messages — "slow but the peer is alive"; the requester treats the stub as a
/// source with no data (fresh) and keeps pulling real data from qualified
/// Peers.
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
