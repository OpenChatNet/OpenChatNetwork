//! docs/13 Phase 1: public reachability gating. Pure logic — no swarm, no
//! clock — so the announcement rules are unit-testable; `node.rs` feeds it
//! AutoNAT verdicts and reads back what to publish.
//!
//! Ruling 2026-12-03: `public` is an operator declaration and announces at
//! once (AutoNAT only warns); `auto` is the spec's "home host / NAS" row and
//! announces only while a probe confirmed an address. Phase 2-B (docs/13
//! §9.4) adds the UPnP mapping events that withdraw and restore a
//! confirmation, and the Kademlia mode the gate implies.

use std::collections::BTreeSet;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::time::Duration;

use libp2p::kad::Mode;
use libp2p::multiaddr::Protocol;
use libp2p::Multiaddr;
use ocn_proto::v1::Reachability;

/// Which kind of relay this is (`relay.role`, docs/13 §3/§5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelayRole {
    /// Operator-declared public address: announce to the DHT immediately;
    /// AutoNAT is a watchdog that only warns.
    Public,
    /// Home host / NAS: announce only while AutoNAT confirms a public address.
    Auto,
    /// Reachable but unlisted: never announced; clients that know the address use it.
    Private,
    /// LAN-only: never announced, no AutoNAT, advertisement says LAN_ONLY.
    Lan,
}

impl RelayRole {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "public" => Some(RelayRole::Public),
            "auto" => Some(RelayRole::Auto),
            "private" => Some(RelayRole::Private),
            "lan" => Some(RelayRole::Lan),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            RelayRole::Public => "public",
            RelayRole::Auto => "auto",
            RelayRole::Private => "private",
            RelayRole::Lan => "lan",
        }
    }
}

/// Verdict set of the probes seen so far, independent of the role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NatStatus {
    Unknown,
    Public,
    Private,
}

impl NatStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            NatStatus::Unknown => "UNKNOWN",
            NatStatus::Public => "PUBLIC",
            NatStatus::Private => "PRIVATE",
        }
    }
}

/// One AutoNAT verdict for one address, or — docs/13 §9.4 — the gateway
/// reporting that a UPnP mapping exists again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Probe {
    Confirmed(Multiaddr),
    Failed(Multiaddr),
    /// The swarm no longer lists a previously confirmed address
    /// (`SwarmEvent::ExternalAddrExpired`): neither confirmed nor failed.
    Expired(Multiaddr),
    /// UPnP mapped the address (again). Restores a confirmation only for
    /// an address AutoNAT confirmed earlier in this process; any other
    /// address is left alone — a mapping is not a verdict.
    Remapped(Multiaddr),
}

#[derive(Debug, Default)]
pub struct ReachabilityGate {
    confirmed: BTreeSet<Multiaddr>,
    failed: BTreeSet<Multiaddr>,
    /// docs/13 §9.4: addresses AutoNAT confirmed earlier in this process.
    /// The v2 client tests a candidate once, so a UPnP mapping that comes
    /// back for the same address restores the confirmation without a new
    /// probe; a changed public IP is a new address and is tested like any
    /// other candidate.
    previously_confirmed: BTreeSet<Multiaddr>,
}

impl ReachabilityGate {
    /// Record one verdict. Returns true when the verdict set changed, i.e.
    /// when the announcement decision may have to be recomputed.
    pub fn on_probe(&mut self, probe: Probe) -> bool {
        match probe {
            Probe::Confirmed(addr) => {
                self.failed.remove(&addr);
                self.previously_confirmed.insert(addr.clone());
                self.confirmed.insert(addr)
            }
            Probe::Failed(addr) => {
                self.confirmed.remove(&addr);
                self.failed.insert(addr)
            }
            Probe::Expired(addr) => self.confirmed.remove(&addr),
            Probe::Remapped(addr) => {
                if self.confirmed.contains(&addr) {
                    return false;
                }
                if self.previously_confirmed.contains(&addr) {
                    self.failed.remove(&addr);
                    self.confirmed.insert(addr)
                } else {
                    false
                }
            }
        }
    }

    /// `Public` while any address is confirmed, `Private` once any failed
    /// without a confirmation, `Unknown` before the first verdict.
    pub fn status(&self) -> NatStatus {
        if !self.confirmed.is_empty() {
            NatStatus::Public
        } else if !self.failed.is_empty() {
            NatStatus::Private
        } else {
            NatStatus::Unknown
        }
    }

    pub fn confirmed(&self) -> impl Iterator<Item = &Multiaddr> {
        self.confirmed.iter()
    }
}

/// docs/13 §9.4: one libp2p-upnp report, reduced to what the relay acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MappingEvent {
    Mapped(Multiaddr),
    Expired(Multiaddr),
    GatewayNotFound,
    NonRoutableGateway,
}

/// `upnp_status` of the health payload (docs/13 §9.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpnpStatus {
    /// `network.enable_upnp` is off.
    Disabled,
    /// Looking for a gateway, or no mapping is live (libp2p-upnp retries).
    Searching,
    /// At least one listen port is mapped on the gateway.
    Mapped,
    /// The gateway search ended without an IGD (final: it runs once).
    GatewayNotFound,
    /// The gateway's own address is not public (double NAT / CGNAT).
    NonRoutableGateway,
}

impl UpnpStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            UpnpStatus::Disabled => "disabled",
            UpnpStatus::Searching => "searching",
            UpnpStatus::Mapped => "mapped",
            UpnpStatus::GatewayNotFound => "gateway_not_found",
            UpnpStatus::NonRoutableGateway => "non_routable_gateway",
        }
    }
}

/// The set of live UPnP mappings behind `upnp_status`. Pure state: `node.rs`
/// feeds it every mapping event, real or injected by a test.
#[derive(Debug)]
pub struct UpnpTracker {
    status: UpnpStatus,
    mappings: BTreeSet<Multiaddr>,
}

impl UpnpTracker {
    pub fn new(enabled: bool) -> Self {
        UpnpTracker {
            status: if enabled {
                UpnpStatus::Searching
            } else {
                UpnpStatus::Disabled
            },
            mappings: BTreeSet::new(),
        }
    }

    /// Record one report. Returns true when `upnp_status` changed.
    pub fn on_event(&mut self, event: &MappingEvent) -> bool {
        let before = self.status;
        match event {
            MappingEvent::Mapped(addr) => {
                self.mappings.insert(addr.clone());
                self.status = UpnpStatus::Mapped;
            }
            MappingEvent::Expired(addr) => {
                self.mappings.remove(addr);
                if self.mappings.is_empty() && self.status == UpnpStatus::Mapped {
                    self.status = UpnpStatus::Searching;
                }
            }
            MappingEvent::GatewayNotFound => self.status = UpnpStatus::GatewayNotFound,
            MappingEvent::NonRoutableGateway => self.status = UpnpStatus::NonRoutableGateway,
        }
        before != self.status
    }

    pub fn status(&self) -> UpnpStatus {
        self.status
    }
}

/// How long UPnP may stay in `searching` without a word: igd's gateway
/// search gives up after 10 s, a mapping request answers within seconds.
pub const UPNP_SILENCE_WARN_AFTER: Duration = Duration::from_secs(60);

/// docs/13 §9.4: a gateway that stays silent (UPnP half-enabled, an IGD
/// that answers but refuses every mapping) leaves libp2p-upnp in its
/// searching state and emits nothing; say so once. Pure decision — `warned`
/// is the caller's memory.
pub fn upnp_silence_warning_due(status: UpnpStatus, elapsed: Duration, warned: bool) -> bool {
    !warned && status == UpnpStatus::Searching && elapsed >= UPNP_SILENCE_WARN_AFTER
}

/// docs/13 §2 rule 1: only a relay that may be a public relay publishes the
/// provider record. `public` is an operator declaration; `auto` follows the
/// probes; the other two never announce.
pub fn may_announce(role: RelayRole, gate: &ReachabilityGate) -> bool {
    match role {
        RelayRole::Public => true,
        RelayRole::Auto => gate.status() == NatStatus::Public,
        RelayRole::Private | RelayRole::Lan => false,
    }
}

/// What `announce_provider` has to do given the current verdicts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Announcement {
    Start,
    Stop,
    Keep,
}

pub fn announcement_decision(role: RelayRole, gate: &ReachabilityGate, announcing: bool) -> Announcement {
    match (may_announce(role, gate), announcing) {
        (true, false) => Announcement::Start,
        (false, true) => Announcement::Stop,
        _ => Announcement::Keep,
    }
}

/// Reachability field of the signed advertisement.
pub fn advertisement_reachability(role: RelayRole, announcing: bool) -> Reachability {
    match role {
        RelayRole::Public | RelayRole::Private => Reachability::Public,
        RelayRole::Auto => {
            if announcing {
                Reachability::Public
            } else {
                Reachability::Unknown
            }
        }
        RelayRole::Lan => Reachability::LanOnly,
    }
}

/// Address list of the signed advertisement. Public-reachability roles never
/// leak loopback or private addresses (docs/13 §4.1 item 3); the LAN role
/// keeps its private addresses because that is exactly what it serves.
pub fn advertisement_addresses(
    role: RelayRole,
    listen: &[Multiaddr],
    external: &[Multiaddr],
    gate: &ReachabilityGate,
) -> Vec<String> {
    if role == RelayRole::Lan {
        return listen.iter().filter(|a| !is_unroutable_listen(a)).map(|a| a.to_string()).collect();
    }
    let mut chosen: Vec<Multiaddr> = if external.is_empty() {
        let mut addrs = public_only(listen);
        for confirmed in gate.confirmed() {
            if !addrs.contains(confirmed) {
                addrs.push(confirmed.clone());
            }
        }
        addrs
    } else {
        external.to_vec()
    };
    chosen.dedup();
    chosen.iter().map(|a| a.to_string()).collect()
}

/// Addresses the internet can dial: loopback, RFC 1918, link-local, CGNAT,
/// multicast and reserved ranges are dropped (docs/13 §4.1 item 3). Written
/// out by hand because `std::net::IpAddr::is_global` is unstable at the
/// rust 1.80 workspace floor, so the table is spelled out here.
pub fn public_only(addrs: &[Multiaddr]) -> Vec<Multiaddr> {
    addrs.iter().filter(|a| is_publicly_routable(a)).cloned().collect()
}

pub fn is_publicly_routable(addr: &Multiaddr) -> bool {
    for protocol in addr.iter() {
        match protocol {
            Protocol::Ip4(ip) => return is_public_v4(ip),
            Protocol::Ip6(ip) => return is_public_v6(ip),
            // A name resolves wherever the dialer is; trust the operator.
            Protocol::Dns(_) | Protocol::Dns4(_) | Protocol::Dns6(_) => return true,
            _ => {}
        }
    }
    false
}

/// A listen address no peer can dial: loopback or unspecified, either family.
fn is_unroutable_listen(addr: &Multiaddr) -> bool {
    addr.iter().any(|p| {
        matches!(p, Protocol::Ip4(ip) if ip.is_loopback() || ip.is_unspecified())
            || matches!(p, Protocol::Ip6(ip) if ip.is_loopback() || ip.is_unspecified())
    })
}

/// docs/13 §9.4: the IPv4 address of the default-route interface, found
/// without a routing table: a UDP socket "connects" to a public address
/// (UDP `connect` only picks the route, no packet is sent) and reports the
/// local address it picked. `None` when there is no default route.
pub fn default_route_ipv4() -> Option<Ipv4Addr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("1.1.1.1:80").ok()?;
    match socket.local_addr().ok()? {
        std::net::SocketAddr::V4(addr) => Some(*addr.ip()),
        std::net::SocketAddr::V6(_) => None,
    }
}

/// Whether any listen address starts with the IPv4 wildcard.
pub fn contains_wildcard_ipv4(listen: &[Multiaddr]) -> bool {
    listen
        .iter()
        .any(|addr| matches!(addr.iter().next(), Some(Protocol::Ip4(ip)) if ip.is_unspecified()))
}

/// docs/13 §9.4: replace the `0.0.0.0` of every wildcard listener with
/// `interface` so libp2p-upnp sees a concrete private address (it ignores
/// `0.0.0.0` and every IPv6 listener). Everything else passes through
/// unchanged — the `::` listener included: IPv6 needs no mapping. Without
/// a default route the set is returned as written.
pub fn rewrite_wildcard_ipv4(listen: &[Multiaddr], interface: Option<Ipv4Addr>) -> Vec<Multiaddr> {
    let Some(interface) = interface else {
        return listen.to_vec();
    };
    listen
        .iter()
        .map(|addr| match addr.iter().next() {
            Some(Protocol::Ip4(ip)) if ip.is_unspecified() => addr
                .replace(0, |_| Some(Protocol::Ip4(interface)))
                .expect("a non-empty address has a first component"),
            _ => addr.clone(),
        })
        .collect()
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let o = ip.octets();
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
        || o[0] == 0 // "this network"
        || o[0] >= 240 // reserved
        || (o[0] == 100 && o[1] & 0xc0 == 64) // 100.64/10 CGNAT
        || (o[0] == 198 && o[1] & 0xfe == 18)) // 198.18/15 benchmarking
}

fn is_public_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_public_v4(v4);
    }
    let s = ip.segments();
    !(ip.is_unspecified()
        || ip.is_loopback()
        || (s[0] & 0xff00) == 0xff00 // multicast
        || (s[0] & 0xfe00) == 0xfc00 // unique local fc00::/7
        || (s[0] & 0xffc0) == 0xfe80 // link-local
        || (s[0] & 0xffc0) == 0xfec0 // site-local (deprecated)
        || (s[0] == 0x2001 && s[1] == 0x0db8)) // documentation
}

/// docs/13 §4.1 knobs carried by `RelayConfig`. The `Default` is the
/// pre-Phase-1 shape so the 20+ test and bench call sites that build a
/// `RelayConfig` by hand keep announcing without probing; the config-file
/// path turns AutoNAT on through `network.enable_autonat`.
#[derive(Debug, Clone)]
pub struct DiscoverySettings {
    pub role: RelayRole,
    /// `network.external_addresses`: when set, they replace the listen
    /// addresses in the advertisement.
    pub external_addresses: Vec<Multiaddr>,
    /// Run the AutoNAT client (probe our own addresses).
    pub autonat: bool,
    pub autonat_probe_interval: Duration,
    /// `network.enable_mdns` (docs/13 §9.2): `None` follows the role through
    /// `mdns_enabled`. Test and bench configs built by hand stay unset, so
    /// mDNS is on only for the `lan` / `auto` roles among them.
    pub mdns: Option<bool>,
    /// `network.enable_upnp` (docs/13 §9.4): ask the NAT gateway for port
    /// mappings. Only the `auto` role acts on it, see `upnp_enabled`.
    pub upnp: bool,
}

impl Default for DiscoverySettings {
    fn default() -> Self {
        DiscoverySettings {
            role: RelayRole::Public,
            external_addresses: Vec::new(),
            autonat: false,
            autonat_probe_interval: Duration::from_secs(5),
            mdns: None,
            upnp: false,
        }
    }
}

impl DiscoverySettings {
    /// Whether this role answers other nodes' probes. Only a role that is
    /// reachable by declaration does; an `auto` relay has no business
    /// telling others what the internet can dial.
    pub fn autonat_server(&self) -> bool {
        matches!(self.role, RelayRole::Public | RelayRole::Private)
    }

    /// Whether to run the AutoNAT client. The LAN role has no public
    /// address to confirm, so it ignores the switch.
    pub fn autonat_client(&self) -> bool {
        self.autonat && self.role != RelayRole::Lan
    }

    /// Kademlia mode at start. `auto` is gate-driven (docs/13 §9.4): a
    /// Client while unlisted — which is where it starts — and a Server
    /// while it announces (`kad_mode_after`); this way a UPnP
    /// `ExternalAddrConfirmed` cannot turn it into a DHT server ahead of
    /// AutoNAT. The LAN role stays a Client so it never lands in routing
    /// tables.
    pub fn kad_mode(&self) -> Option<Mode> {
        kad_mode_after(self.role, false)
    }

    /// docs/13 §9.2: whether to answer mDNS queries (and ask them). Unset
    /// follows the role: a `lan` relay lives on the multicast group, an
    /// `auto` one (home host, NAS) serves its LAN while AutoNAT decides
    /// about the internet; `public` and `private` stay off it unless the
    /// operator says otherwise.
    pub fn mdns_enabled(&self) -> bool {
        self.mdns
            .unwrap_or(matches!(self.role, RelayRole::Lan | RelayRole::Auto))
    }

    /// docs/13 §9.4: whether to install libp2p-upnp and rewrite the
    /// wildcard listeners. `validate()` already rejects the switch for the
    /// other roles; a `lan` relay must never be exposed, and `public` is a
    /// declaration that needs no mapping.
    pub fn upnp_enabled(&self) -> bool {
        self.upnp && self.role == RelayRole::Auto
    }

    /// External addresses to register with the swarm through
    /// `Swarm::add_external_address`: identify reports them to peers and kad's automatic mode
    /// counts them as confirmed. The auto role keeps its addresses for the advertisement only,
    /// so the kad mode and the announcement stay probe-driven.
    pub fn swarm_external_addresses(&self) -> &[Multiaddr] {
        if self.role == RelayRole::Auto {
            &[]
        } else {
            &self.external_addresses
        }
    }
}

/// docs/13 §9.4: the Kademlia mode the relay applies right now. `auto` is
/// driven by the gate: a Client until it announces, a Server while it does.
pub fn kad_mode_after(role: RelayRole, announcing: bool) -> Option<Mode> {
    match role {
        RelayRole::Public | RelayRole::Private => Some(Mode::Server),
        RelayRole::Auto => Some(if announcing {
            Mode::Server
        } else {
            Mode::Client
        }),
        RelayRole::Lan => Some(Mode::Client),
    }
}

/// The label the health payload reports for a mode. libp2p-kad 0.46 has no
/// getter, so the relay keeps this string next to the mode it last applied.
pub fn kad_mode_label(mode: Option<Mode>) -> &'static str {
    match mode {
        Some(Mode::Server) => "server",
        Some(Mode::Client) => "client",
        None => "auto",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::kad::Mode;

    fn addr(s: &str) -> Multiaddr {
        s.parse().unwrap()
    }

    fn gate_with(probe: Probe) -> ReachabilityGate {
        let mut gate = ReachabilityGate::default();
        gate.on_probe(probe);
        gate
    }

    #[test]
    fn public_filter_strips_unroutable_addresses() {
        let listen = vec![
            addr("/ip4/0.0.0.0/udp/4001/quic-v1"),
            addr("/ip4/127.0.0.1/udp/4001/quic-v1"),
            addr("/ip4/10.1.2.3/tcp/4002"),
            addr("/ip4/172.16.5.6/tcp/4002"),
            addr("/ip4/172.31.255.254/tcp/4002"),
            addr("/ip4/192.168.1.10/udp/4001/quic-v1"),
            addr("/ip4/169.254.7.7/tcp/4002"),
            addr("/ip4/100.64.0.9/udp/4001/quic-v1"),
            addr("/ip4/224.0.0.1/udp/4001/quic-v1"),
            addr("/ip4/255.255.255.255/udp/4001/quic-v1"),
            addr("/ip6/::1/udp/4001/quic-v1"),
            addr("/ip6/fd00::1/udp/4001/quic-v1"),
            addr("/ip6/fe80::1/udp/4001/quic-v1"),
            addr("/ip6/2001:db8::1/udp/4001/quic-v1"),
            addr("/ip6/::ffff:192.168.1.10/udp/4001/quic-v1"),
        ];
        assert!(public_only(&listen).is_empty(), "no unroutable address may survive");
        for a in &listen {
            assert!(!is_publicly_routable(a), "{a} must not count as public");
        }
    }

    #[test]
    fn public_filter_keeps_globally_routable_and_named_addresses() {
        let kept = vec![
            addr("/ip4/1.2.3.4/udp/4001/quic-v1"),
            addr("/ip4/8.8.8.8/tcp/4002"),
            addr("/ip4/100.128.0.1/udp/4001/quic-v1"),
            addr("/ip4/93.184.216.34/udp/4001/quic-v1"),
            addr("/ip6/2606:4700::1111/udp/4001/quic-v1"),
            addr("/ip6/::ffff:1.2.3.4/udp/4001/quic-v1"),
            addr("/dns4/relay.example.com/udp/4001/quic-v1"),
        ];
        assert_eq!(public_only(&kept), kept);
        for a in &kept {
            assert!(is_publicly_routable(a), "{a} must count as public");
        }
    }

    #[test]
    fn gate_promotes_on_first_confirmation_and_demotes_at_once() {
        let mut gate = ReachabilityGate::default();
        assert_eq!(gate.status(), NatStatus::Unknown);
        assert!(gate.on_probe(Probe::Confirmed(addr("/ip4/1.2.3.4/udp/4001/quic-v1"))));
        assert_eq!(gate.status(), NatStatus::Public);
        assert!(gate.on_probe(Probe::Failed(addr("/ip4/1.2.3.4/udp/4001/quic-v1"))));
        assert_eq!(gate.status(), NatStatus::Private);
        assert!(gate.confirmed().next().is_none());
    }

    #[test]
    fn gate_drops_a_confirmed_address_when_it_expires() {
        let mut gate = gate_with(Probe::Confirmed(addr("/ip4/1.2.3.4/udp/4001/quic-v1")));
        assert!(gate.on_probe(Probe::Expired(addr("/ip4/1.2.3.4/udp/4001/quic-v1"))));
        assert_eq!(gate.status(), NatStatus::Unknown);
        // Expiring an unknown address changes nothing.
        assert!(!gate.on_probe(Probe::Expired(addr("/ip4/1.2.3.4/udp/4001/quic-v1"))));
    }

    #[test]
    fn gate_reports_public_while_any_address_is_confirmed() {
        let mut gate = gate_with(Probe::Failed(addr("/ip4/1.1.1.1/udp/4001/quic-v1")));
        assert_eq!(gate.status(), NatStatus::Private);
        gate.on_probe(Probe::Confirmed(addr("/ip4/8.8.4.4/udp/4001/quic-v1")));
        assert_eq!(gate.status(), NatStatus::Public);
        assert_eq!(gate.confirmed().count(), 1);
    }

    #[test]
    fn may_announce_matrix() {
        let unknown = ReachabilityGate::default();
        let public = gate_with(Probe::Confirmed(addr("/ip4/1.2.3.4/udp/4001/quic-v1")));
        let private = gate_with(Probe::Failed(addr("/ip4/1.2.3.4/udp/4001/quic-v1")));
        for role in [RelayRole::Public, RelayRole::Auto, RelayRole::Private, RelayRole::Lan] {
            assert_eq!(may_announce(role, &unknown), role == RelayRole::Public, "{role:?} unknown");
            assert_eq!(may_announce(role, &public), matches!(role, RelayRole::Public | RelayRole::Auto), "{role:?} public");
            assert_eq!(may_announce(role, &private), role == RelayRole::Public, "{role:?} private");
        }
    }

    #[test]
    fn announcement_decision_flips_only_on_change() {
        let unknown = ReachabilityGate::default();
        let public = gate_with(Probe::Confirmed(addr("/ip4/1.2.3.4/udp/4001/quic-v1")));
        let private = gate_with(Probe::Failed(addr("/ip4/1.2.3.4/udp/4001/quic-v1")));
        assert!(matches!(announcement_decision(RelayRole::Auto, &unknown, false), Announcement::Keep));
        assert!(matches!(announcement_decision(RelayRole::Auto, &public, false), Announcement::Start));
        assert!(matches!(announcement_decision(RelayRole::Auto, &public, true), Announcement::Keep));
        // The confirmed address expires: the record must be withdrawn.
        assert!(matches!(announcement_decision(RelayRole::Auto, &private, true), Announcement::Stop));
        // role = public keeps announcing whatever the probes said.
        assert!(matches!(announcement_decision(RelayRole::Public, &private, true), Announcement::Keep));
        assert!(matches!(announcement_decision(RelayRole::Public, &private, false), Announcement::Start));
        assert!(matches!(announcement_decision(RelayRole::Private, &public, false), Announcement::Keep));
    }

    #[test]
    fn advertisement_reachability_follows_the_role() {
        assert_eq!(advertisement_reachability(RelayRole::Public, true), Reachability::Public);
        assert_eq!(advertisement_reachability(RelayRole::Private, false), Reachability::Public);
        assert_eq!(advertisement_reachability(RelayRole::Auto, false), Reachability::Unknown);
        assert_eq!(advertisement_reachability(RelayRole::Auto, true), Reachability::Public);
        assert_eq!(advertisement_reachability(RelayRole::Lan, false), Reachability::LanOnly);
    }

    #[test]
    fn advertisement_addresses_prefer_external_then_confirmed_then_public_listen() {
        let listen = vec![addr("/ip4/0.0.0.0/udp/4001/quic-v1"), addr("/ip4/93.184.216.34/udp/4001/quic-v1")];
        let external = vec![addr("/dns4/relay.example.com/udp/4001/quic-v1")];
        let confirmed = gate_with(Probe::Confirmed(addr("/ip4/1.1.1.1/udp/4001/quic-v1")));
        let strings = |v: &[Multiaddr]| v.iter().map(|a| a.to_string()).collect::<Vec<_>>();

        // external_addresses win outright; listen addresses are not merged in.
        assert_eq!(advertisement_addresses(RelayRole::Public, &listen, &external, &confirmed), strings(&external));
        // no external addresses: the routable listen addresses plus the confirmed ones.
        assert_eq!(
            advertisement_addresses(RelayRole::Auto, &listen, &[], &confirmed),
            strings(&[addr("/ip4/93.184.216.34/udp/4001/quic-v1"), addr("/ip4/1.1.1.1/udp/4001/quic-v1")])
        );
        // a confirmed address that is also a listen address appears once.
        let same = gate_with(Probe::Confirmed(addr("/ip4/93.184.216.34/udp/4001/quic-v1")));
        assert_eq!(
            advertisement_addresses(RelayRole::Auto, &listen, &[], &same),
            vec!["/ip4/93.184.216.34/udp/4001/quic-v1".to_string()]
        );
        // nothing routable at all: an empty list, never 0.0.0.0.
        assert!(advertisement_addresses(RelayRole::Public, &[addr("/ip4/0.0.0.0/udp/4001/quic-v1")], &[], &ReachabilityGate::default()).is_empty());
    }

    #[test]
    fn lan_advertisement_keeps_private_addresses_but_drops_loopback() {
        let listen = vec![
            addr("/ip4/192.168.1.10/udp/4001/quic-v1"),
            addr("/ip4/127.0.0.1/udp/4001/quic-v1"),
            addr("/ip4/0.0.0.0/udp/4050/quic-v1"),
        ];
        assert_eq!(
            advertisement_addresses(RelayRole::Lan, &listen, &[], &ReachabilityGate::default()),
            vec!["/ip4/192.168.1.10/udp/4001/quic-v1".to_string()]
        );
    }

    #[test]
    fn relay_role_parses_the_config_strings() {
        assert_eq!(RelayRole::parse("public"), Some(RelayRole::Public));
        assert_eq!(RelayRole::parse("auto"), Some(RelayRole::Auto));
        assert_eq!(RelayRole::parse("private"), Some(RelayRole::Private));
        assert_eq!(RelayRole::parse("lan"), Some(RelayRole::Lan));
        assert_eq!(RelayRole::parse("Public"), None);
        for role in [RelayRole::Public, RelayRole::Auto, RelayRole::Private, RelayRole::Lan] {
            assert_eq!(RelayRole::parse(role.as_str()), Some(role));
        }
    }

    #[test]
    fn discovery_settings_map_the_role_onto_kad_and_the_autonat_server() {
        let for_role = |role| DiscoverySettings {
            role,
            ..DiscoverySettings::default()
        };
        assert_eq!(for_role(RelayRole::Public).kad_mode(), Some(Mode::Server));
        assert_eq!(for_role(RelayRole::Private).kad_mode(), Some(Mode::Server));
        assert_eq!(
            for_role(RelayRole::Auto).kad_mode(),
            Some(Mode::Client),
            "auto starts unlisted: a Client until the gate confirms an address (docs/13 §9.4)"
        );
        assert_eq!(for_role(RelayRole::Lan).kad_mode(), Some(Mode::Client));
        assert!(for_role(RelayRole::Public).autonat_server());
        assert!(for_role(RelayRole::Private).autonat_server());
        assert!(!for_role(RelayRole::Auto).autonat_server());
        assert!(!for_role(RelayRole::Lan).autonat_server());
    }

    #[test]
    fn lan_role_ignores_the_autonat_switch() {
        let on = |role| DiscoverySettings { role, autonat: true, ..DiscoverySettings::default() };
        assert!(on(RelayRole::Public).autonat_client());
        assert!(on(RelayRole::Auto).autonat_client());
        assert!(!on(RelayRole::Lan).autonat_client(), "role = lan has nothing to confirm");
        assert!(!DiscoverySettings::default().autonat_client(), "off by default");
    }

    #[test]
    fn swarm_external_addresses_stay_advertisement_only_for_auto() {
        let with_addrs = |role| DiscoverySettings {
            role,
            external_addresses: vec![addr("/ip4/1.2.3.4/udp/4001/quic-v1")],
            ..DiscoverySettings::default()
        };
        let addrs = [addr("/ip4/1.2.3.4/udp/4001/quic-v1")];
        assert!(
            with_addrs(RelayRole::Auto).swarm_external_addresses().is_empty(),
            "the auto role must not register its external addresses: kad's mode and the announcement stay probe-driven"
        );
        assert_eq!(with_addrs(RelayRole::Public).swarm_external_addresses(), addrs.as_slice());
        assert_eq!(with_addrs(RelayRole::Private).swarm_external_addresses(), addrs.as_slice());
    }

    #[test]
    fn discovery_settings_default_to_the_pre_phase_1_shape() {
        let settings = DiscoverySettings::default();
        assert_eq!(settings.role, RelayRole::Public);
        assert!(settings.external_addresses.is_empty());
        assert!(!settings.autonat, "tests and ocn-bench keep announcing without probing");
        assert_eq!(settings.autonat_probe_interval, Duration::from_secs(5));
    }

    #[test]
    fn mdns_follows_the_role_unless_set_explicitly() {
        // docs/13 §9.2: a LAN relay lives on the multicast group, an `auto`
        // one serves its LAN while AutoNAT decides about the internet;
        // public and private stay off it unless the operator says so.
        let for_role = |role| DiscoverySettings { role, ..DiscoverySettings::default() };
        assert!(!for_role(RelayRole::Public).mdns_enabled());
        assert!(!for_role(RelayRole::Private).mdns_enabled());
        assert!(for_role(RelayRole::Lan).mdns_enabled());
        assert!(for_role(RelayRole::Auto).mdns_enabled());
        for (role, set, expected) in [
            (RelayRole::Public, Some(true), true),
            (RelayRole::Private, Some(true), true),
            (RelayRole::Lan, Some(false), false),
            (RelayRole::Auto, Some(false), false),
        ] {
            let settings = DiscoverySettings { role, mdns: set, ..DiscoverySettings::default() };
            assert_eq!(settings.mdns_enabled(), expected, "{role:?} with enable_mdns = {set:?}");
        }
        assert_eq!(DiscoverySettings::default().mdns, None);
    }

    #[test]
    fn upnp_follows_the_switch_and_only_the_auto_role() {
        // docs/13 §9.4: `validate()` rejects the switch for other roles;
        // hand-built configs (tests, ocn-bench) get the same answer here.
        let on = |role| DiscoverySettings {
            role,
            upnp: true,
            ..DiscoverySettings::default()
        };
        assert!(on(RelayRole::Auto).upnp_enabled());
        assert!(
            !on(RelayRole::Public).upnp_enabled(),
            "a declared public relay has no use for a mapping"
        );
        assert!(!on(RelayRole::Private).upnp_enabled());
        assert!(
            !on(RelayRole::Lan).upnp_enabled(),
            "a LAN relay must never be exposed to the internet"
        );
        assert!(
            !DiscoverySettings::default().upnp_enabled(),
            "off by default"
        );
        assert!(!DiscoverySettings::default().upnp, "off by default");
    }

    #[test]
    fn wildcard_listeners_are_rewritten_to_the_default_route_interface_only() {
        // docs/13 §9.4: libp2p-upnp ignores `0.0.0.0` and IPv6 listeners,
        // so only the wildcard is replaced; the `::` listener stays.
        let listen = vec![
            addr("/ip4/0.0.0.0/udp/4001/quic-v1"),
            addr("/ip4/0.0.0.0/tcp/4002"),
            addr("/ip4/192.168.1.10/udp/4010/quic-v1"),
            addr("/ip6/::/udp/4001/quic-v1"),
            addr("/ip4/127.0.0.1/udp/0/quic-v1"),
        ];
        let interface = "192.168.1.10".parse().unwrap();
        assert_eq!(
            rewrite_wildcard_ipv4(&listen, Some(interface)),
            vec![
                addr("/ip4/192.168.1.10/udp/4001/quic-v1"),
                addr("/ip4/192.168.1.10/tcp/4002"),
                addr("/ip4/192.168.1.10/udp/4010/quic-v1"),
                addr("/ip6/::/udp/4001/quic-v1"),
                addr("/ip4/127.0.0.1/udp/0/quic-v1"),
            ]
        );
        // No default route: the wildcard listeners stay as written.
        assert_eq!(rewrite_wildcard_ipv4(&listen, None), listen);
        assert!(contains_wildcard_ipv4(&listen));
        assert!(!contains_wildcard_ipv4(&listen[2..]));
    }

    #[test]
    fn default_route_is_a_concrete_ipv4_or_nothing() {
        // Impure by nature (one UDP socket, no packet sent): pin only the
        // contract — never the wildcard.
        if let Some(ip) = default_route_ipv4() {
            assert!(!ip.is_unspecified());
        }
    }

    #[test]
    fn a_mapping_restores_only_an_address_autonat_confirmed_before() {
        // docs/13 §9.4: AutoNAT v2 tests each candidate once, so the gate
        // remembers what it confirmed and UPnP re-reporting the same
        // address restores it. Any other mapping is not a verdict.
        let confirmed = addr("/ip4/203.0.113.9/udp/4001/quic-v1");
        let mut gate = ReachabilityGate::default();
        assert!(!gate.on_probe(Probe::Remapped(confirmed.clone())));
        assert_eq!(
            gate.status(),
            NatStatus::Unknown,
            "a mapping without a verdict lists nothing"
        );
        // Nor does it overrule a failed probe.
        gate.on_probe(Probe::Failed(confirmed.clone()));
        assert!(!gate.on_probe(Probe::Remapped(confirmed.clone())));
        assert_eq!(gate.status(), NatStatus::Private);
        // Confirmed, then the mapping expired: withdrawn ...
        gate.on_probe(Probe::Confirmed(confirmed.clone()));
        assert!(gate.on_probe(Probe::Expired(confirmed.clone())));
        assert_eq!(gate.status(), NatStatus::Unknown);
        // ... and the same address mapped again restores it without a new probe.
        assert!(gate.on_probe(Probe::Remapped(confirmed.clone())));
        assert_eq!(gate.status(), NatStatus::Public);
        assert!(
            !gate.on_probe(Probe::Remapped(confirmed.clone())),
            "already confirmed: nothing changes"
        );
        // A changed public IP is a new address: AutoNAT tests it as a new
        // candidate, the mapping alone keeps the relay unlisted.
        assert!(gate.on_probe(Probe::Expired(confirmed)));
        assert!(!gate.on_probe(Probe::Remapped(addr("/ip4/198.51.100.7/udp/4001/quic-v1"))));
        assert_eq!(gate.status(), NatStatus::Unknown);
    }

    #[test]
    fn upnp_tracker_follows_the_gateway_and_the_mappings() {
        let quic = addr("/ip4/203.0.113.9/udp/4001/quic-v1");
        let tcp = addr("/ip4/203.0.113.9/tcp/4002");
        assert_eq!(UpnpTracker::new(false).status(), UpnpStatus::Disabled);
        let mut tracker = UpnpTracker::new(true);
        assert_eq!(tracker.status(), UpnpStatus::Searching);
        // First mapping: mapped. A second listener's mapping changes nothing.
        assert!(tracker.on_event(&MappingEvent::Mapped(quic.clone())));
        assert_eq!(tracker.status(), UpnpStatus::Mapped);
        assert!(!tracker.on_event(&MappingEvent::Mapped(tcp.clone())));
        // One of two mappings gone: still mapped. The last one gone:
        // searching again (libp2p-upnp retries every poll).
        assert!(!tracker.on_event(&MappingEvent::Expired(quic.clone())));
        assert_eq!(tracker.status(), UpnpStatus::Mapped);
        assert!(tracker.on_event(&MappingEvent::Expired(tcp)));
        assert_eq!(tracker.status(), UpnpStatus::Searching);
        // The gateway outcomes are final: libp2p-upnp searches once.
        assert!(tracker.on_event(&MappingEvent::GatewayNotFound));
        assert_eq!(tracker.status(), UpnpStatus::GatewayNotFound);
        assert!(tracker.on_event(&MappingEvent::NonRoutableGateway));
        assert_eq!(tracker.status(), UpnpStatus::NonRoutableGateway);
        assert_eq!(
            [
                UpnpStatus::Disabled.as_str(),
                UpnpStatus::Searching.as_str(),
                UpnpStatus::Mapped.as_str(),
                UpnpStatus::GatewayNotFound.as_str(),
                UpnpStatus::NonRoutableGateway.as_str(),
            ],
            [
                "disabled",
                "searching",
                "mapped",
                "gateway_not_found",
                "non_routable_gateway"
            ]
        );
    }

    #[test]
    fn upnp_silence_is_reported_once_after_the_grace_period() {
        // Review Focus 2: a gateway that answers but refuses every mapping
        // makes libp2p-upnp emit nothing; `searching` must not stay unexplained.
        let secs = Duration::from_secs;
        assert!(!upnp_silence_warning_due(
            UpnpStatus::Searching,
            secs(59),
            false
        ));
        assert!(upnp_silence_warning_due(
            UpnpStatus::Searching,
            secs(60),
            false
        ));
        assert!(
            !upnp_silence_warning_due(UpnpStatus::Searching, secs(600), true),
            "once is enough"
        );
        assert!(!upnp_silence_warning_due(
            UpnpStatus::Mapped,
            secs(600),
            false
        ));
        assert!(
            !upnp_silence_warning_due(UpnpStatus::GatewayNotFound, secs(600), false),
            "already explained"
        );
        assert!(!upnp_silence_warning_due(
            UpnpStatus::NonRoutableGateway,
            secs(600),
            false
        ));
        assert!(!upnp_silence_warning_due(
            UpnpStatus::Disabled,
            secs(600),
            false
        ));
    }

    #[test]
    fn auto_role_is_a_kad_server_only_while_it_announces() {
        // docs/13 §9.4: the mode follows the gate, so a UPnP
        // ExternalAddrConfirmed cannot promote the node ahead of AutoNAT.
        assert_eq!(kad_mode_after(RelayRole::Auto, false), Some(Mode::Client));
        assert_eq!(kad_mode_after(RelayRole::Auto, true), Some(Mode::Server));
        assert_eq!(kad_mode_after(RelayRole::Public, false), Some(Mode::Server));
        assert_eq!(kad_mode_after(RelayRole::Private, true), Some(Mode::Server));
        assert_eq!(kad_mode_after(RelayRole::Lan, false), Some(Mode::Client));
        assert_eq!(kad_mode_label(Some(Mode::Client)), "client");
        assert_eq!(kad_mode_label(Some(Mode::Server)), "server");
        assert_eq!(kad_mode_label(None), "auto");
        let auto = DiscoverySettings {
            role: RelayRole::Auto,
            ..DiscoverySettings::default()
        };
        assert_eq!(
            auto.kad_mode(),
            Some(Mode::Client),
            "the mode at start is the unlisted one"
        );
    }
}
