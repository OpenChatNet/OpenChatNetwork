//! The LAN boundary of direct file transfer (spec 2026-12-12 §5): what a
//! client with LAN direct transfer on listens on, and which addresses it
//! dials another client at.
use std::net::Ipv4Addr;

use libp2p::multiaddr::Protocol;
use libp2p::{Multiaddr, PeerId};

/// What a client with LAN direct transfer on listens on, random ports.
/// IPv4 only: mDNS runs on IPv4 alone (docs/13 §9.7).
pub const DIRECT_LISTEN_ADDRS: [&str; 2] = ["/ip4/0.0.0.0/tcp/0", "/ip4/0.0.0.0/udp/0/quic-v1"];

/// Whether `addr` is one this client dials another client at: private,
/// carrier-grade NAT, link-local and loopback IPv4 (loopback is for the
/// tests). A public address, another address family, or one that does not
/// start with an IP is never dialed. mDNS does not leave the segment; this
/// is the second lock (spec §5).
pub fn is_lan_addr(addr: &Multiaddr) -> bool {
    match addr.iter().next() {
        Some(Protocol::Ip4(ip)) => is_lan_ipv4(ip),
        _ => false,
    }
}

fn is_lan_ipv4(ip: Ipv4Addr) -> bool {
    let octets = ip.octets();
    let [a, b, _, _] = octets;
    // 10/8, 172.16/12, 192.168/16, 169.254/16, 100.64/10, 127/8.
    a == 10
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 168)
        || (a == 169 && b == 254)
        || (a == 100 && (64..=127).contains(&b))
        || a == 127
}

/// `addr` with the peer appended, the form `Swarm::dial` wants for a bare
/// address a peer was met at.
pub fn with_peer(addr: &Multiaddr, peer: PeerId) -> Multiaddr {
    addr.clone().with(Protocol::P2p(peer))
}

#[cfg(test)]
mod tests {
    use libp2p::identity::Keypair;
    use libp2p::multiaddr::Protocol;
    use libp2p::Multiaddr;

    use super::*;

    fn addr(text: &str) -> Multiaddr {
        text.parse().expect("a valid multiaddr")
    }

    #[test]
    fn the_private_and_link_local_ranges_are_dialable() {
        for text in [
            "/ip4/10.0.0.3/tcp/4001",
            "/ip4/172.16.5.6/udp/4001/quic-v1",
            "/ip4/172.31.255.254/tcp/1",
            "/ip4/192.168.1.5/tcp/4001",
            "/ip4/169.254.9.9/tcp/4001",
            "/ip4/100.64.0.1/tcp/4001",
            "/ip4/100.127.255.254/tcp/4001",
            "/ip4/127.0.0.1/udp/4001/quic-v1",
        ] {
            assert!(is_lan_addr(&addr(text)), "{text}");
        }
    }

    #[test]
    fn public_addresses_and_other_families_are_never_dialed() {
        for text in [
            "/ip4/8.8.8.8/tcp/4001",
            "/ip4/172.32.0.1/tcp/4001",
            "/ip4/172.15.0.1/tcp/4001",
            "/ip4/192.169.0.1/tcp/4001",
            "/ip4/100.63.0.1/tcp/4001",
            "/ip4/100.128.0.1/tcp/4001",
            "/ip6/::1/tcp/4001",
            "/dns4/box.local/tcp/4001",
            "/ip4/0.0.0.0/tcp/4001",
        ] {
            assert!(!is_lan_addr(&addr(text)), "{text}");
        }
    }

    #[test]
    fn a_public_address_stays_undialed_whatever_hangs_on_it() {
        let peer = PeerId::from(Keypair::generate_ed25519().public());
        let dressed = addr("/ip4/203.0.113.9/udp/9/quic-v1").with(Protocol::P2p(peer));
        assert!(!is_lan_addr(&dressed));
        assert_eq!(
            with_peer(&addr("/ip4/192.168.1.5/tcp/4001"), peer),
            addr("/ip4/192.168.1.5/tcp/4001").with(Protocol::P2p(peer))
        );
    }
}
