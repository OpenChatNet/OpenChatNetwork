use std::error::Error;
use std::time::Duration;

use libp2p::identity::Keypair;
use libp2p::multiaddr::Protocol;
use libp2p::{noise, tcp, yamux, Multiaddr, PeerId, Swarm, SwarmBuilder};

use crate::behaviour::{AutonatOptions, OcnBehaviour};

pub fn keypair_from_secret(secret: [u8; 32]) -> Keypair {
    Keypair::ed25519_from_bytes(secret).expect("32-byte ed25519 secret is always valid")
}

pub fn build_swarm(keypair: Keypair) -> Result<Swarm<OcnBehaviour>, Box<dyn Error + Send + Sync>> {
    build_swarm_with(keypair, SwarmOptions::default())
}

/// Builder options that the relay needs and the client does not.
#[derive(Debug, Clone, Default)]
pub struct SwarmOptions {
    /// M3.6.4: libp2p connection ceiling (`limits.max_connections`).
    /// `None` keeps the client's legacy shape (unlimited).
    pub max_connections: Option<u32>,
    /// docs/13 §4.1 item 1: the node's own public addresses, registered with
    /// `Swarm::add_external_address` so identify reports them to peers.
    pub external_addresses: Vec<Multiaddr>,
    /// docs/13 §4.1 item 2: `Some` installs the AutoNAT behaviours.
    pub autonat: Option<AutonatOptions>,
    /// docs/13 §9.4: install the UPnP port-mapping behaviour.
    pub upnp: bool,
}

/// Same builder chain as `build_swarm`, parameterized by `SwarmOptions`.
pub fn build_swarm_with(
    keypair: Keypair,
    options: SwarmOptions,
) -> Result<Swarm<OcnBehaviour>, Box<dyn Error + Send + Sync>> {
    // ConnectionLimits is a NetworkBehaviour, not a builder option, so the
    // cap rides into OcnBehaviour::with_options.
    let limits = libp2p::connection_limits::ConnectionLimits::default()
        .with_max_established_incoming(options.max_connections)
        .with_max_established(options.max_connections);
    let mut swarm = SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_quic()
        .with_behaviour(|key| {
            OcnBehaviour::with_options(key, limits, options.autonat, options.upnp)
        })?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(120)))
        .build();
    for addr in options.external_addresses {
        swarm.add_external_address(addr);
    }
    Ok(swarm)
}

pub fn peer_id_from_multiaddr(addr: &Multiaddr) -> Option<PeerId> {
    addr.iter().find_map(|protocol| match protocol {
        Protocol::P2p(peer) => Some(peer),
        _ => None,
    })
}

pub fn peer_id_from_ed25519(public_key: &[u8; 32]) -> Option<PeerId> {
    let key = libp2p::identity::ed25519::PublicKey::try_from_bytes(public_key).ok()?;
    Some(PeerId::from(libp2p::identity::PublicKey::from(key)))
}

pub fn multiaddr_without_peer(addr: &Multiaddr) -> Multiaddr {
    addr.iter()
        .filter(|protocol| !matches!(protocol, Protocol::P2p(_)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::behaviour::OcnBehaviourEvent;
    use crate::protocol::GROUP;
    use futures::StreamExt;
    use libp2p::request_response;
    use libp2p::swarm::SwarmEvent;

    #[test]
    fn peer_id_is_extracted_and_stripped_from_multiaddr() {
        let peer = PeerId::from(keypair_from_secret([13u8; 32]).public());
        let addr: Multiaddr = "/ip4/127.0.0.1/udp/4001/quic-v1".parse().unwrap();
        let with_peer = addr.clone().with(Protocol::P2p(peer));
        assert_eq!(peer_id_from_multiaddr(&with_peer), Some(peer));
        assert_eq!(peer_id_from_multiaddr(&addr), None);
        assert_eq!(multiaddr_without_peer(&with_peer), addr);
    }

    #[test]
    fn device_key_maps_to_the_same_peer_id_as_its_libp2p_keypair() {
        let keypair = keypair_from_secret([14u8; 32]);
        let public = keypair.public().try_into_ed25519().unwrap().to_bytes();
        assert_eq!(peer_id_from_ed25519(&public), Some(PeerId::from(keypair.public())));
    }

    #[tokio::test]
    async fn request_response_round_trips_over_quic() {
        let mut server = build_swarm(keypair_from_secret([11u8; 32])).unwrap();
        let mut client = build_swarm(keypair_from_secret([12u8; 32])).unwrap();
        let server_id = *server.local_peer_id();

        server
            .listen_on("/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap())
            .unwrap();
        let addr: Multiaddr = loop {
            if let SwarmEvent::NewListenAddr { address, .. } = server.select_next_some().await {
                break address;
            }
        };
        client.dial(addr).unwrap();

        let mut sent = false;
        let result = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                tokio::select! {
                    event = server.select_next_some() => {
                        if let SwarmEvent::Behaviour(OcnBehaviourEvent::Group(
                            request_response::Event::Message {
                                message: request_response::Message::Request { request, channel, .. },
                                ..
                            },
                        )) = event
                        {
                            assert_eq!(request, b"ping".to_vec());
                            server.behaviour_mut().group.send_response(channel, b"pong".to_vec()).unwrap();
                        }
                    }
                    event = client.select_next_some() => {
                        match event {
                            SwarmEvent::ConnectionEstablished { peer_id, .. } if !sent && peer_id == server_id => {
                                client.behaviour_mut().group.send_request(&server_id, b"ping".to_vec());
                                sent = true;
                            }
                            SwarmEvent::Behaviour(OcnBehaviourEvent::Group(
                                request_response::Event::Message {
                                    message: request_response::Message::Response { response, .. },
                                    ..
                                },
                            )) => return response,
                            _ => {}
                        }
                    }
                }
            }
        })
        .await
        .expect("round trip timed out");

        assert_eq!(result, b"pong".to_vec());
        assert_eq!(GROUP, "/ocn/group/1.0.0");
    }

    #[test]
    fn external_addresses_are_registered_when_the_swarm_is_built() {
        let external: Multiaddr = "/ip4/1.2.3.4/udp/4001/quic-v1".parse().unwrap();
        let swarm = build_swarm_with(
            keypair_from_secret([15u8; 32]),
            SwarmOptions { external_addresses: vec![external.clone()], ..SwarmOptions::default() },
        )
        .unwrap();
        assert_eq!(swarm.external_addresses().next(), Some(&external));
        // The default shape stays address-free, like the desktop client.
        let plain = build_swarm(keypair_from_secret([16u8; 32])).unwrap();
        assert_eq!(plain.external_addresses().count(), 0);
    }

    #[cfg(feature = "autonat")]
    #[test]
    fn autonat_options_install_the_client_and_the_server() {
        use crate::behaviour::AutonatOptions;

        let probe_interval = Duration::from_millis(250);
        let both = build_swarm_with(
            keypair_from_secret([17u8; 32]),
            SwarmOptions { autonat: Some(AutonatOptions { probe_interval, server: true }), ..SwarmOptions::default() },
        )
        .unwrap();
        assert!(both.behaviour().autonat_client.is_left());
        assert!(both.behaviour().autonat_server.is_left());

        let client_only = build_swarm_with(
            keypair_from_secret([18u8; 32]),
            SwarmOptions { autonat: Some(AutonatOptions { probe_interval, server: false }), ..SwarmOptions::default() },
        )
        .unwrap();
        assert!(client_only.behaviour().autonat_client.is_left());
        assert!(client_only.behaviour().autonat_server.is_right(), "the server is opt-in");

        let off = build_swarm(keypair_from_secret([19u8; 32])).unwrap();
        assert!(off.behaviour().autonat_client.is_right());
        assert!(off.behaviour().autonat_server.is_right());
    }

    #[cfg(feature = "upnp")]
    #[tokio::test]
    async fn upnp_option_installs_the_behaviour_inside_a_runtime() {
        // libp2p-upnp starts its gateway search from `Behaviour::default`,
        // which spawns a task: the swarm has to be built inside a runtime.
        // Nothing listens here, so even a gateway that answers maps nothing.
        let on = build_swarm_with(
            keypair_from_secret([20u8; 32]),
            SwarmOptions {
                upnp: true,
                ..SwarmOptions::default()
            },
        )
        .unwrap();
        assert!(
            on.behaviour().upnp.is_left(),
            "SwarmOptions.upnp installs libp2p-upnp"
        );
        let off = build_swarm(keypair_from_secret([21u8; 32])).unwrap();
        assert!(
            off.behaviour().upnp.is_right(),
            "UPnP is opt-in: the client's shape stays dummy"
        );
    }
}
