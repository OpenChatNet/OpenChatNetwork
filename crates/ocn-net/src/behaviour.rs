use std::error::Error;
use std::time::Duration;

#[cfg(feature = "relay")]
use libp2p::gossipsub::{self, MessageAuthenticity, ValidationMode};
use libp2p::identity::Keypair;
use libp2p::kad::{self, store::MemoryStore};
use libp2p::request_response::{self, ProtocolSupport};
use libp2p::{identify, swarm::NetworkBehaviour, PeerId, StreamProtocol};

use crate::codec::FramedCodec;
use crate::protocol::{DISCOVERY, GROUP, HANDSHAKE, IDENTIFY, KAD, MESSAGE, PUSH, RANGE_SYNC, SYNC};

#[derive(NetworkBehaviour)]
pub struct OcnBehaviour {
    pub identify: identify::Behaviour,
    pub kad: kad::Behaviour<MemoryStore>,
    #[cfg(feature = "relay")]
    pub gossipsub: gossipsub::Behaviour,
    pub handshake: request_response::Behaviour<FramedCodec>,
    pub discovery: request_response::Behaviour<FramedCodec>,
    pub group: request_response::Behaviour<FramedCodec>,
    pub message: request_response::Behaviour<FramedCodec>,
    pub push: request_response::Behaviour<FramedCodec>,
    pub sync: request_response::Behaviour<FramedCodec>,
    pub range_sync: request_response::Behaviour<FramedCodec>,
    /// M3.6.4 (docs/03 §7 `limits.max_connections`): libp2p connection
    /// ceiling. Default = unlimited, so the client's legacy shape is
    /// preserved; the relay passes its configured cap at spawn.
    pub connection_limits: libp2p::connection_limits::Behaviour,
}

impl OcnBehaviour {
    pub fn new(keypair: &Keypair) -> Result<Self, Box<dyn Error + Send + Sync>> {
        Self::with_connection_limits(keypair, libp2p::connection_limits::ConnectionLimits::default())
    }

    /// Same behaviour stack with an explicit connection ceiling.
    pub fn with_connection_limits(
        keypair: &Keypair,
        limits: libp2p::connection_limits::ConnectionLimits,
    ) -> Result<Self, Box<dyn Error + Send + Sync>> {
        let peer_id = PeerId::from(keypair.public());
        Ok(Self {
            identify: identify::Behaviour::new(identify_config(keypair)),
            kad: kad::Behaviour::with_config(
                peer_id,
                MemoryStore::new(peer_id),
                kad::Config::new(StreamProtocol::new(KAD)),
            ),
            #[cfg(feature = "relay")]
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
            connection_limits: libp2p::connection_limits::Behaviour::new(limits),
        })
    }
}

/// identify 配置：周期重识别间隔 1h（默认 5min 是 M3.6.1 attribution #1 指认的
/// 建网期负载来源之一，静态拓扑 addr 不变；新连接的首次 identify 不受此影响）。
fn identify_config(keypair: &Keypair) -> identify::Config {
    identify::Config::new(IDENTIFY.to_string(), keypair.public())
        .with_interval(Duration::from_secs(3600))
}

fn rpc(protocol: &'static str) -> request_response::Behaviour<FramedCodec> {
    request_response::Behaviour::new(
        [(StreamProtocol::new(protocol), ProtocolSupport::Full)],
        request_response::Config::default().with_request_timeout(Duration::from_secs(10)),
    )
}

#[cfg(feature = "relay")]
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
            // Hash the raw wire payload directly: avoids decoding unverified
            // envelopes on every duplicate and prevents poisoning the 120s
            // duplicate_cache with a forged `env.message_id`.
            let digest = ocn_proto::wire_sign::domain_sha256(b"OCN-GOSSIP-ID-V1", &message.data);
            gossipsub::MessageId::from(digest.to_vec())
        })
        .build()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identify_reidentify_interval_is_one_hour() {
        // M3.6.1 attribution #1：libp2p identify 默认每 5min 对每条连接重识别——
        // tier50 全互联 ~6000 连 × 2 轮 ≈ 20 流/s，在 4 核上抢占建网 CPU，且
        // since_conn 口径把周期轮误读成卡死。静态拓扑 addr 不变，间隔放到 1h。
        let kp = libp2p::identity::Keypair::generate_ed25519();
        let cfg = identify_config(&kp);
        assert_eq!(cfg.interval, Duration::from_secs(3600),
            "周期重识别间隔必须是 1h，默认 5min 是建网期负载来源之一");
    }
}
