use std::error::Error;
use std::time::Duration;

use libp2p::gossipsub::{self, MessageAuthenticity, ValidationMode};
use libp2p::identity::Keypair;
use libp2p::kad::{self, store::MemoryStore};
use libp2p::request_response::{self, ProtocolSupport};
use libp2p::{identify, swarm::NetworkBehaviour, PeerId, StreamProtocol};
use ocn_proto::v1::MessageEnvelope;
use prost::Message;

use crate::codec::FramedCodec;
use crate::protocol::{DISCOVERY, GROUP, HANDSHAKE, IDENTIFY, KAD, MESSAGE, PUSH, RANGE_SYNC, SYNC};

#[derive(NetworkBehaviour)]
pub struct OcnBehaviour {
    pub identify: identify::Behaviour,
    pub kad: kad::Behaviour<MemoryStore>,
    pub gossipsub: gossipsub::Behaviour,
    pub handshake: request_response::Behaviour<FramedCodec>,
    pub discovery: request_response::Behaviour<FramedCodec>,
    pub group: request_response::Behaviour<FramedCodec>,
    pub message: request_response::Behaviour<FramedCodec>,
    pub push: request_response::Behaviour<FramedCodec>,
    pub sync: request_response::Behaviour<FramedCodec>,
    pub range_sync: request_response::Behaviour<FramedCodec>,
}

impl OcnBehaviour {
    pub fn new(keypair: &Keypair) -> Result<Self, Box<dyn Error + Send + Sync>> {
        let peer_id = PeerId::from(keypair.public());
        Ok(Self {
            identify: identify::Behaviour::new(identify::Config::new(
                IDENTIFY.to_string(),
                keypair.public(),
            )),
            kad: kad::Behaviour::with_config(
                peer_id,
                MemoryStore::new(peer_id),
                kad::Config::new(StreamProtocol::new(KAD)),
            ),
            gossipsub: gossipsub::Behaviour::new(
                MessageAuthenticity::Signed(keypair.clone()),
                gossipsub_config()?,
            )?,
            handshake: rpc(HANDSHAKE),
            discovery: rpc(DISCOVERY),
            group: rpc(GROUP),
            message: rpc(MESSAGE),
            push: rpc(PUSH),
            sync: rpc(SYNC),
            range_sync: rpc(RANGE_SYNC),
        })
    }
}

fn rpc(protocol: &'static str) -> request_response::Behaviour<FramedCodec> {
    request_response::Behaviour::new(
        [(StreamProtocol::new(protocol), ProtocolSupport::Full)],
        request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
    )
}

fn gossipsub_config() -> Result<gossipsub::Config, Box<dyn Error + Send + Sync>> {
    Ok(gossipsub::ConfigBuilder::default()
        .heartbeat_interval(Duration::from_millis(1000))
        .mesh_n(6)
        .mesh_n_low(4)
        .mesh_n_high(12)
        .duplicate_cache_time(Duration::from_secs(120))
        .validation_mode(ValidationMode::Strict)
        .validate_messages()
        .message_id_fn(|message: &gossipsub::Message| {
            match MessageEnvelope::decode(message.data.as_slice()) {
                Ok(env) if env.message_id.len() == 32 => gossipsub::MessageId::from(env.message_id),
                _ => gossipsub::MessageId::from(message.data.clone()),
            }
        })
        .build()?)
}
