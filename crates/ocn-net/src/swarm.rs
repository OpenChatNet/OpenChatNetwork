use std::error::Error;
use std::time::Duration;

use libp2p::identity::Keypair;
use libp2p::multiaddr::Protocol;
use libp2p::{noise, tcp, yamux, Multiaddr, PeerId, Swarm, SwarmBuilder};

use crate::behaviour::OcnBehaviour;

pub fn keypair_from_secret(secret: [u8; 32]) -> Keypair {
    Keypair::ed25519_from_bytes(secret).expect("32-byte ed25519 secret is always valid")
}

pub fn build_swarm(keypair: Keypair) -> Result<Swarm<OcnBehaviour>, Box<dyn Error + Send + Sync>> {
    build_swarm_with_limits(keypair, None)
}

/// M3.6.4: same builder chain as `build_swarm`, optionally capped by
/// libp2p's connection-limits behaviour (docs/03 §7 `limits.max_connections`).
/// `None` keeps the client's exact legacy behavior (unlimited).
pub fn build_swarm_with_limits(
    keypair: Keypair,
    max_connections: Option<u32>,
) -> Result<Swarm<OcnBehaviour>, Box<dyn Error + Send + Sync>> {
    // ConnectionLimits is a NetworkBehaviour, not a builder option, so the
    // cap rides into OcnBehaviour::with_connection_limits.
    let limits = libp2p::connection_limits::ConnectionLimits::default()
        .with_max_established_incoming(max_connections)
        .with_max_established(max_connections);
    let swarm = SwarmBuilder::with_existing_identity(keypair)
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            yamux::Config::default,
        )?
        .with_quic()
        .with_behaviour(|key| OcnBehaviour::with_connection_limits(key, limits))?
        .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(120)))
        .build();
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
}
