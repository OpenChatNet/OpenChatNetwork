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

    pub async fn discover_relays(&self) -> Result<Vec<RelayInfo>, ClientError> {
        let providers = self.find_providers().await?;
        let mut relays = Vec::new();
        for peer in providers {
            let Ok(bytes) = self
                .rpc(peer, Kind::Discovery, GetAdvertisementRequest {}.encode_to_vec())
                .await
            else {
                continue;
            };
            let Ok(response) = GetAdvertisementResponse::decode(bytes.as_slice()) else {
                continue;
            };
            let Some(advertisement) = response.advertisement else {
                continue;
            };
            let Ok(body) = verify_advertisement(&advertisement, &peer.to_bytes(), now_ms()) else {
                continue;
            };
            let Ok(public_key) = <[u8; 32]>::try_from(body.public_key.as_slice()) else {
                continue;
            };
            relays.push(RelayInfo { peer_id: peer, public_key });
        }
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
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::FindProviders { reply })
            .map_err(|_| ClientError::ActorStopped)?;
        rx.await.map_err(|_| ClientError::ActorStopped)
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
}

impl Client {
    async fn run(mut self, mut commands: mpsc::UnboundedReceiver<Command>) {
        loop {
            tokio::select! {
                event = self.swarm.select_next_some() => self.on_event(event),
                Some(addr) = self.redialer.next_due() => {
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
            SwarmEvent::ConnectionEstablished { peer_id, .. } => {
                self.redialer.on_connected(&peer_id);
                return;
            }
            SwarmEvent::ConnectionClosed { peer_id, num_established: 0, .. } => {
                self.redialer.on_disconnected(&peer_id);
                return;
            }
            SwarmEvent::OutgoingConnectionError { peer_id: Some(peer_id), .. } => {
                self.redialer.on_disconnected(&peer_id);
                return;
            }
            SwarmEvent::Behaviour(event) => event,
            _ => return,
        };
        match event {
            OcnBehaviourEvent::Identify(identify::Event::Received { peer_id, info, .. }) => {
                for addr in info.listen_addrs {
                    self.swarm.behaviour_mut().kad.add_address(&peer_id, addr);
                }
            }
            OcnBehaviourEvent::Kad(kad::Event::OutboundQueryProgressed {
                id,
                result: QueryResult::GetProviders(result),
                step,
                ..
            }) => {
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
