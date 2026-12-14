use std::error::Error;
use std::time::Duration;

#[cfg(any(feature = "autonat", feature = "mdns", feature = "upnp"))]
use either::Either;
#[cfg(feature = "relay")]
use libp2p::gossipsub::{self, MessageAuthenticity, ValidationMode};
use libp2p::identity::Keypair;
use libp2p::kad::{self, store::MemoryStore};
use libp2p::request_response::{self, ProtocolSupport};
#[cfg(any(feature = "autonat", feature = "mdns", feature = "upnp"))]
use libp2p::swarm::dummy;
use libp2p::{identify, swarm::NetworkBehaviour, PeerId, StreamProtocol};

#[cfg(feature = "autonat")]
use libp2p::autonat::v2::client as autonat_client;
#[cfg(feature = "autonat")]
use libp2p::autonat::v2::server as autonat_server;

#[cfg(feature = "mdns")]
use crate::mdns;

#[cfg(feature = "upnp")]
use crate::throttled::{Throttled, UPNP_POLL_INTERVAL};
#[cfg(feature = "upnp")]
use crate::upnp;

use crate::codec::FramedCodec;
use crate::peer_blob::PeerBlobGuard;
use crate::protocol::{
    BLOB, BLOB_RPC_TIMEOUT, DISCOVERY, GROUP, HANDSHAKE, IDENTIFY, KAD, MESSAGE, PUSH,
    RANGE_SYNC, RPC_TIMEOUT, SYNC,
};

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
    /// The relay's temporary blob store: the one RPC with its own timeout.
    pub blob: request_response::Behaviour<FramedCodec>,
    /// LAN direct file transfer between two clients (spec 2026-12-12 §4).
    /// The live behaviour is installed only by `set_peer_blob(true)`: identify
    /// declares the protocols of the installed behaviours, so a relay — which
    /// never flips the switch — never says `/ocn/peer-blob/1.0.0`. The guard
    /// in between keeps closes of connections the installed instance never
    /// saw from reaching it (it would panic on them).
    pub peer_blob: PeerBlobGuard,
    /// M3.6.4 (docs/03 §7 `limits.max_connections`): libp2p connection
    /// ceiling. Default = unlimited, so the client's legacy shape is
    /// preserved; the relay passes its configured cap at spawn.
    pub connection_limits: libp2p::connection_limits::Behaviour,
    /// docs/13 §4.1 item 2: probes whether our own addresses are reachable
    /// from the internet; `Right(dummy)` when AutoNAT is off. libp2p 0.54 has
    /// no `NetworkBehaviour for Option<T>`, hence `Either`.
    #[cfg(feature = "autonat")]
    pub autonat_client: Either<autonat_client::Behaviour, dummy::Behaviour>,
    /// Answers other nodes' probes; only reachable roles install it.
    #[cfg(feature = "autonat")]
    pub autonat_server: Either<autonat_server::Behaviour, dummy::Behaviour>,
    /// docs/13 §9.2: multicast DNS neighbour discovery on the LAN; `Right(dummy)`
    /// until `set_mdns` installs it (it binds UDP 5353 on every interface, so
    /// it is never on unless the caller asked).
    #[cfg(feature = "mdns")]
    pub mdns: Either<mdns::tokio::Behaviour, dummy::Behaviour>,
    /// docs/13 §9.4: asks the NAT gateway (UPnP/IGD) to forward the ports of
    /// every listener bound to a concrete private IPv4; `Right(dummy)` when
    /// the feature is off or the caller did not ask. `Throttled` bounds the
    /// poll rate: libp2p-upnp 0.3 retries a refused mapping with no backoff.
    /// Its `ExternalAddrConfirmed` is the gateway's claim, not a verdict:
    /// under `role = auto` only AutoNAT lists the relay (see ocn-relay's gate).
    #[cfg(feature = "upnp")]
    pub upnp: Either<Throttled<upnp::tokio::Behaviour>, dummy::Behaviour>,
}

/// docs/13 §4.1 AutoNAT knobs. Plain data so callers compile without the
/// `autonat` feature; the behaviours are installed only when it is on.
#[derive(Debug, Clone, Copy)]
pub struct AutonatOptions {
    /// How often the client looks for an untested address candidate.
    pub probe_interval: Duration,
    /// Also answer other nodes' probes (`role = public` / `private`).
    pub server: bool,
}

impl Default for AutonatOptions {
    fn default() -> Self {
        AutonatOptions {
            probe_interval: Duration::from_secs(5),
            server: false,
        }
    }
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
        Self::with_options(keypair, limits, None, false)
    }

    /// Same stack with an explicit connection ceiling, optional AutoNAT
    /// (docs/13 §4.1) and the UPnP port-mapping behaviour (docs/13 §9.4).
    /// `autonat = None` leaves both AutoNAT behaviours as dummies; `upnp`
    /// is honoured only under the `upnp` feature. Must run inside a tokio
    /// runtime when `upnp` is true (libp2p-upnp spawns its gateway search
    /// from the constructor).
    pub fn with_options(
        keypair: &Keypair,
        limits: libp2p::connection_limits::ConnectionLimits,
        autonat: Option<AutonatOptions>,
        upnp: bool,
    ) -> Result<Self, Box<dyn Error + Send + Sync>> {
        let peer_id = PeerId::from(keypair.public());
        #[cfg(not(feature = "autonat"))]
        let _ = autonat;
        #[cfg(not(feature = "upnp"))]
        let _ = upnp;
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
            blob: rpc_timed(BLOB, BLOB_RPC_TIMEOUT),
            peer_blob: PeerBlobGuard::off(),
            connection_limits: libp2p::connection_limits::Behaviour::new(limits),
            #[cfg(feature = "autonat")]
            autonat_client: match autonat {
                Some(options) => Either::Left(autonat_client::Behaviour::new(
                    rand::rngs::OsRng,
                    autonat_client::Config::default().with_probe_interval(options.probe_interval),
                )),
                None => Either::Right(dummy::Behaviour),
            },
            #[cfg(feature = "autonat")]
            autonat_server: match autonat.filter(|options| options.server) {
                Some(_) => Either::Left(autonat_server::Behaviour::new(rand::rngs::OsRng)),
                None => Either::Right(dummy::Behaviour),
            },
            #[cfg(feature = "mdns")]
            mdns: Either::Right(dummy::Behaviour),
            #[cfg(feature = "upnp")]
            upnp: if upnp {
                Either::Left(Throttled::new(
                    upnp::tokio::Behaviour::default(),
                    UPNP_POLL_INTERVAL,
                ))
            } else {
                Either::Right(dummy::Behaviour)
            },
        })
    }

    /// docs/13 §9.2: install or remove the mDNS behaviour at runtime (the
    /// desktop client turns it on only when asked). Binding the multicast
    /// sockets can fail; the error is returned and the behaviour stays as it
    /// was. Removing it drops every neighbour it knew.
    #[cfg(feature = "mdns")]
    pub fn set_mdns(
        &mut self,
        config: Option<mdns::Config>,
        local_peer_id: &PeerId,
    ) -> std::io::Result<()> {
        self.mdns = match config {
            Some(config) => Either::Left(mdns::tokio::Behaviour::new(config, *local_peer_id)?),
            None => Either::Right(dummy::Behaviour),
        };
        Ok(())
    }

    /// Install or remove the LAN direct transfer behaviour (spec
    /// 2026-12-12 §5). Installing it is what makes identify say
    /// `/ocn/peer-blob/1.0.0`; removing it drops every request in flight.
    pub fn set_peer_blob(&mut self, enabled: bool) {
        self.peer_blob.set(enabled);
    }
}

/// docs/13 §9.2: the mDNS settings every OCN node uses. libp2p-mdns never
/// announces unsolicited: a node answers queries and asks its own, first
/// every 500 ms doubling up, then every `query_interval` after a peer
/// answered. One minute (the library default is five) is what finds a
/// neighbour again after a lost packet; IPv6 multicast is out of scope
/// (docs/13 §9.7), so `enable_ipv6` stays off.
#[cfg(feature = "mdns")]
pub fn lan_mdns_config() -> mdns::Config {
    mdns::Config {
        query_interval: Duration::from_secs(60),
        enable_ipv6: false,
        ..mdns::Config::default()
    }
}

/// identify config: periodic re-identify interval of 1h (the 5min default was
/// named by M3.6.1 attribution #1 as one of the mesh-building-phase load
/// sources; the topology is static and addr does not change; the first
/// identify on a new connection is unaffected by this).
fn identify_config(keypair: &Keypair) -> identify::Config {
    identify::Config::new(IDENTIFY.to_string(), keypair.public())
        .with_interval(Duration::from_secs(3600))
}

fn rpc(protocol: &'static str) -> request_response::Behaviour<FramedCodec> {
    rpc_timed(protocol, RPC_TIMEOUT)
}

pub(crate) fn rpc_timed(
    protocol: &'static str,
    timeout: Duration,
) -> request_response::Behaviour<FramedCodec> {
    request_response::Behaviour::new(
        [(StreamProtocol::new(protocol), ProtocolSupport::Full)],
        request_response::Config::default().with_request_timeout(timeout),
    )
}

/// The largest envelope the relays forward to each other by gossipsub
/// (stability batch spec §7.3): a 512 KiB picture or voice note plus the
/// protocol wrapping. A larger envelope stays inside one relay and reaches
/// the others by anti-entropy.
#[cfg(feature = "relay")]
pub const GOSSIP_MAX_TRANSMIT_BYTES: usize = 600 * 1024;

#[cfg(feature = "relay")]
fn gossipsub_config() -> Result<gossipsub::Config, Box<dyn Error + Send + Sync>> {
    Ok(gossipsub::ConfigBuilder::default()
        .max_transmit_size(GOSSIP_MAX_TRANSMIT_BYTES)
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
        // M3.6.1 attribution #1: libp2p identify re-identifies every connection
        // every 5min by default — tier50 full mesh, ~6000 conns × 2 rounds ≈
        // 20 streams/s, stealing mesh-building CPU on 4 cores, and the
        // since_conn measurement misreads periodic rounds as a stall. The
        // topology is static and addr does not change, so the interval goes to 1h.
        let kp = libp2p::identity::Keypair::generate_ed25519();
        let cfg = identify_config(&kp);
        assert_eq!(cfg.interval, Duration::from_secs(3600),
            "the periodic re-identification interval must be 1h; the 5min default is one of the load sources while the network forms");
    }

    #[cfg(feature = "mdns")]
    #[test]
    fn lan_mdns_config_queries_every_minute_on_ipv4() {
        // libp2p-mdns never announces unsolicited: it queries from 500 ms
        // doubling up, then every `query_interval` once someone answered.
        // A minute (not the 5-minute default) is what recovers a lost join.
        let config = lan_mdns_config();
        assert_eq!(config.query_interval, Duration::from_secs(60));
        assert!(
            !config.enable_ipv6,
            "mDNS over IPv6 is out of scope (docs/13 §9.7)"
        );
    }

    #[cfg(feature = "relay")]
    #[test]
    fn gossipsub_takes_a_whole_512_kib_media_envelope() {
        let config = gossipsub_config().unwrap();
        assert_eq!(config.max_transmit_size(), GOSSIP_MAX_TRANSMIT_BYTES);
        assert_eq!(GOSSIP_MAX_TRANSMIT_BYTES, 600 * 1024);
    }

    #[tokio::test]
    async fn peer_blob_is_declared_only_once_it_is_installed() {
        let keypair = libp2p::identity::Keypair::generate_ed25519();
        let mut swarm = libp2p::SwarmBuilder::with_existing_identity(keypair)
            .with_tokio()
            .with_quic()
            .with_behaviour(|key| {
                OcnBehaviour::with_options(
                    key,
                    libp2p::connection_limits::ConnectionLimits::default(),
                    None,
                    false,
                )
            })
            .expect("behaviour")
            .build();
        let listener = swarm.listen_on("/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()).unwrap();
        let _ = listener;
        assert!(!swarm.behaviour().peer_blob.is_left(), "nothing is declared before the switch");
        swarm.behaviour_mut().set_peer_blob(true);
        assert!(swarm.behaviour().peer_blob.is_left());
        swarm.behaviour_mut().set_peer_blob(false);
        assert!(!swarm.behaviour().peer_blob.is_left());
    }

    #[cfg(feature = "mdns")]
    #[tokio::test]
    async fn set_mdns_installs_and_removes_the_behaviour() {
        let keypair = libp2p::identity::Keypair::generate_ed25519();
        let peer_id = PeerId::from(keypair.public());
        let mut behaviour = OcnBehaviour::new(&keypair).expect("behaviour stack");
        assert!(behaviour.mdns.is_right(), "mDNS is off until asked for");
        behaviour.set_mdns(Some(lan_mdns_config()), &peer_id).expect("install mDNS");
        assert!(behaviour.mdns.is_left());
        behaviour.set_mdns(None, &peer_id).expect("remove mDNS");
        assert!(behaviour.mdns.is_right());
    }
}
