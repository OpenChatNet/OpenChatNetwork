//! State of LAN direct file transfer (spec 2026-12-12 §5): the listening
//! switch, the table of the clients seen on this LAN with their addresses,
//! and where an inbound peer-blob request waits until the upper layer
//! answers it. The actor-side handlers live here too: `node.rs` is over
//! the size cap and keeps only one-line call sites.
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use libp2p::identify;
use libp2p::request_response::ResponseChannel;
use libp2p::core::transport::ListenerId;
use libp2p::swarm::Swarm;
use libp2p::{Multiaddr, PeerId};
use ocn_net::behaviour::OcnBehaviour;
use ocn_net::Redialer;
use ocn_proto::v1::PeerBlobRequest;
use prost::Message;

use crate::node::{dial_line, emit_metrics, mono_ns, ClientError};

/// How long a parked inbound request may wait for the upper layer. The
/// behaviour gives up on it after `PEER_BLOB_RPC_TIMEOUT` (30 s); a channel
/// kept past that is a leak, not a request.
const PARKED_TTL: Duration = Duration::from_secs(60);

/// How long `ClientSender::direct_connect` waits for the swarm to bring the
/// LAN connection up, and how often it asks while waiting.
pub(crate) const DIRECT_DIAL_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const DIRECT_DIAL_POLL: Duration = Duration::from_millis(25);

/// An inbound peer-blob request, handed to the upper layer. `id` is what
/// `ClientSender::peer_blob_respond` takes; `peer` comes from the
/// authenticated connection.
#[derive(Debug, Clone)]
pub struct PeerBlobInbound {
    pub id: u64,
    pub peer: PeerId,
    pub request: PeerBlobRequest,
}

/// What the client tells the owner of the inbound stream.
#[derive(Debug)]
pub enum DirectInbound {
    Request(PeerBlobInbound),
    /// The last connection to `peer` closed: what it was allowed on that
    /// connection is gone (spec §4.3).
    Disconnected(PeerId),
}

/// A read of the direct transfer state for the settings panel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectView {
    pub enabled: bool,
    pub listen_addrs: Vec<Multiaddr>,
    /// Bare addresses (no `/p2p`), private ones only.
    pub peers: Vec<(PeerId, Vec<Multiaddr>)>,
}

/// The actor's direct transfer state. Everything here is touched on the
/// actor task alone; `gen` is the one part other tasks read.
pub(crate) struct DirectState {
    pub enabled: bool,
    /// The listeners the switch opened (not the relay-facing ones).
    pub listeners: Vec<ListenerId>,
    pub listen_addrs: Vec<Multiaddr>,
    pub peers: HashMap<PeerId, Vec<Multiaddr>>,
    /// Peers this client dialed for a pull: never dropped by identify.
    pub dialed: HashSet<PeerId>,
    parked: HashMap<u64, (ResponseChannel<Vec<u8>>, Instant)>,
    pub inbound_tx: tokio::sync::mpsc::UnboundedSender<DirectInbound>,
    next_id: u64,
    /// Bumped by every change of the switch or of the peer table.
    pub gen: Arc<AtomicU64>,
}

impl DirectState {
    pub fn new() -> (Self, tokio::sync::mpsc::UnboundedReceiver<DirectInbound>) {
        let (inbound_tx, inbound_rx) = tokio::sync::mpsc::unbounded_channel();
        let state = Self {
            enabled: false,
            listeners: Vec::new(),
            listen_addrs: Vec::new(),
            peers: HashMap::new(),
            dialed: HashSet::new(),
            parked: HashMap::new(),
            inbound_tx,
            next_id: 0,
            gen: Arc::new(AtomicU64::new(0)),
        };
        (state, inbound_rx)
    }

    fn bump(&self) {
        self.gen.fetch_add(1, Ordering::Relaxed);
    }

    /// Park an inbound request and give it the id the answer goes under.
    pub fn park(&mut self, channel: ResponseChannel<Vec<u8>>) -> u64 {
        self.parked.retain(|_, (_, at)| at.elapsed() < PARKED_TTL);
        let id = self.next_id;
        self.next_id += 1;
        self.parked.insert(id, (channel, Instant::now()));
        id
    }

    /// The channel a parked request answers on.
    pub fn take_parked(&mut self, id: u64) -> Option<ResponseChannel<Vec<u8>>> {
        self.parked.remove(&id).map(|(channel, _)| channel)
    }

    /// A client seen on this LAN. Whether the table changed.
    pub fn remember(&mut self, peer: PeerId, addrs: Vec<Multiaddr>) -> bool {
        match self.peers.get(&peer) {
            Some(known) if *known == addrs => false,
            _ => {
                self.peers.insert(peer, addrs);
                self.bump();
                true
            }
        }
    }

    /// One more address of a known client (mDNS saw it again).
    pub fn remember_address(&mut self, peer: PeerId, addr: Multiaddr) {
        if let Some(addrs) = self.peers.get_mut(&peer) {
            if !addrs.contains(&addr) {
                addrs.push(addr);
                self.bump();
            }
        }
    }

    /// An address a known client no longer has. `true` once the client has
    /// no address left and is out of the table.
    pub fn forget_address(&mut self, peer: &PeerId, addr: &Multiaddr) -> bool {
        let Some(addrs) = self.peers.get_mut(peer) else { return false };
        addrs.retain(|known| known != addr);
        if addrs.is_empty() {
            self.peers.remove(peer);
        }
        self.bump();
        true
    }

    /// Drop a client from the table (mDNS went off).
    pub fn forget(&mut self, peer: &PeerId) -> bool {
        let gone = self.peers.remove(peer).is_some();
        if gone {
            self.bump();
        }
        gone
    }

    pub fn view(&self) -> DirectView {
        DirectView {
            enabled: self.enabled,
            listen_addrs: self.listen_addrs.clone(),
            peers: self.peers.iter().map(|(peer, addrs)| (*peer, addrs.clone())).collect(),
        }
    }
}

/// Turn the listening switch on or off (spec §5). On: the behaviour goes in
/// first — identify declares it on every connection the listeners bring —
/// then every listener, and a failed bind rolls the ones already open back.
/// Off: the listeners, the addresses, the peer table and the dial marks go.
pub(crate) fn set_direct_listening(
    swarm: &mut Swarm<OcnBehaviour>,
    state: &mut DirectState,
    enabled: bool,
    listen: &[Multiaddr],
) -> Result<(), ClientError> {
    if !enabled {
        return disable(swarm, state);
    }
    // The behaviour goes in first: identify declares it on every
    // connection the listeners bring.
    swarm.behaviour_mut().set_peer_blob(true);
    let mut opened = Vec::new();
    for addr in listen {
        match swarm.listen_on(addr.clone()) {
            Ok(listener) => opened.push(listener),
            Err(err) => {
                for listener in opened {
                    swarm.remove_listener(listener);
                }
                swarm.behaviour_mut().set_peer_blob(false);
                return Err(ClientError::Direct(format!("cannot listen on {addr}: {err}")));
            }
        }
    }
    state.listeners = opened;
    state.enabled = true;
    state.bump();
    Ok(())
}

/// Everything the switch brought goes; the state reads as off afterwards.
/// Every connection made for the direct transfer goes with it: the ones to
/// the peers of the table and the ones this client dialed for a pull.
fn disable(swarm: &mut Swarm<OcnBehaviour>, state: &mut DirectState) -> Result<(), ClientError> {
    for listener in state.listeners.drain(..) {
        swarm.remove_listener(listener);
    }
    state.listen_addrs.clear();
    swarm.behaviour_mut().set_peer_blob(false);
    let peers = state
        .peers
        .keys()
        .copied()
        .chain(state.dialed.iter().copied())
        .collect::<Vec<_>>();
    for peer in &peers {
        let _ = swarm.disconnect_peer_id(*peer);
    }
    for peer in peers {
        state.forget(&peer);
    }
    state.dialed.clear();
    state.enabled = false;
    state.bump();
    Ok(())
}

/// A client and one of its addresses for the direct peer table: the tests
/// and the chat service inject them; mDNS fills it in production.
pub(crate) fn add_direct_peer(
    state: &mut DirectState,
    peer: PeerId,
    addr: Multiaddr,
) -> Result<(), ClientError> {
    if !ocn_net::direct::is_lan_addr(&addr) {
        return Err(ClientError::Direct(format!("{addr} is not a LAN address")));
    }
    state.remember(peer, vec![addr]);
    Ok(())
}

/// Answer the inbound request `id` on the channel it was parked under.
pub(crate) fn answer_peer_blob(
    swarm: &mut Swarm<OcnBehaviour>,
    state: &mut DirectState,
    id: u64,
    payload: Vec<u8>,
) -> Result<(), ClientError> {
    let Some(channel) = state.take_parked(id) else {
        return Err(ClientError::Direct(format!("inbound request {id} is no longer waiting")));
    };
    let peer_blob = &mut swarm.behaviour_mut().peer_blob;
    if !peer_blob.enabled() {
        return Err(ClientError::DirectDisabled);
    }
    peer_blob
        // The payload comes back if the stream is gone; the answer is then
        // undeliverable and the caller is told.
        .send_response(channel, payload)
        .map(|_| ())
        .map_err(|_| ClientError::Direct("the requester went away before the answer".into()))?;
    Ok(())
}

/// Dial every address the direct peer table keeps for `peer` (spec §5): no
/// DHT, no kad, no redial target. The caller waits for the connection in
/// `ClientSender::direct_connect`; the swarm connects on the actor's own
/// poll.
pub(crate) fn dial_direct(
    swarm: &mut Swarm<OcnBehaviour>,
    state: &mut DirectState,
    peer: PeerId,
) -> Result<(), ClientError> {
    if !state.enabled {
        return Err(ClientError::DirectDisabled);
    }
    let Some(addrs) = state.peers.get(&peer).cloned() else {
        return Err(ClientError::Direct(format!("no LAN address known for {peer}")));
    };
    if !addrs.iter().all(|addr| ocn_net::direct::is_lan_addr(addr)) {
        return Err(ClientError::Direct(format!("{peer} has an address outside the LAN")));
    }
    state.dialed.insert(peer);
    if !swarm.is_connected(&peer) {
        for addr in &addrs {
            emit_metrics(dial_line(mono_ns(), &peer.to_string(), "direct"));
            if let Err(err) = swarm.dial(ocn_net::direct::with_peer(addr, peer)) {
                tracing::debug!(peer = %peer, error = %err, "a LAN address could not be dialed");
            }
        }
    }
    Ok(())
}

/// Whether a peer's identify says it is a client with LAN direct transfer
/// on (spec §5): it declares the peer-blob protocol, which a relay never
/// installs.
pub(crate) fn is_direct_client(info: &identify::Info) -> bool {
    info.protocols.iter().any(|p| p.as_ref() == ocn_net::protocol::PEER_BLOB)
}

/// A client with LAN direct transfer on, identified on a connection of ours
/// (spec §5): its private addresses go into the direct peer table. With our
/// own switch off the connection is closed; with it on the connection
/// stays — an inbound one is the other side's pull (plan deviation D1).
/// The caller also takes it out of the relay candidates
/// (`ceases_to_be_a_candidate`).
pub(crate) fn on_direct_client(state: &mut DirectState, swarm: &mut Swarm<OcnBehaviour>, peer_id: PeerId, info: &identify::Info) {
    let addrs: Vec<Multiaddr> = info
        .listen_addrs
        .iter()
        .filter(|addr| ocn_net::direct::is_lan_addr(addr))
        .cloned()
        .collect();
    if state.enabled && !addrs.is_empty() {
        state.remember(peer_id, addrs);
    }
    if !state.enabled && !state.dialed.contains(&peer_id) {
        let _ = swarm.disconnect_peer_id(peer_id);
    }
}

/// A direct client never becomes a relay candidate and is never redialled
/// (spec §5): it leaves every book that could make this client dial it for
/// a relay's work.
pub(crate) fn ceases_to_be_a_candidate(
    ocn_peers: &mut HashSet<PeerId>,
    lan_peers: &mut HashSet<PeerId>,
    bootstrap_peers: &HashSet<PeerId>,
    redialer: &mut Redialer,
    peer_id: PeerId,
) {
    ocn_peers.remove(&peer_id);
    lan_peers.remove(&peer_id);
    if !bootstrap_peers.contains(&peer_id) {
        redialer.untrack(&peer_id);
    }
}

/// Decode an inbound peer-blob request, park its response channel and hand
/// it to the upper layer. An undecodable request is dropped with a log
/// line: the behaviour times the stream out on its own.
pub(crate) fn on_peer_blob_request(
    state: &mut DirectState,
    peer: PeerId,
    request: Vec<u8>,
    channel: ResponseChannel<Vec<u8>>,
) {
    let Ok(request) = PeerBlobRequest::decode(request.as_slice()) else {
        tracing::warn!(peer = %peer, "an undecodable peer-blob request was dropped");
        return;
    };
    let id = state.park(channel);
    let _ = state.inbound_tx.send(DirectInbound::Request(PeerBlobInbound { id, peer, request }));
}

/// A listen address of one of the switch's own listeners. Other listeners
/// (there are none today) and duplicates are ignored.
pub(crate) fn on_new_listen_addr(state: &mut DirectState, listener: ListenerId, address: &Multiaddr) {
    if state.listeners.contains(&listener) && !state.listen_addrs.contains(address) {
        state.listen_addrs.push(address.clone());
    }
}

/// The last connection to a LAN client closed: the upper layer is told,
/// because what it was allowed on that connection is gone (spec §4.3).
pub(crate) fn on_connection_closed(state: &mut DirectState, peer: PeerId) {
    if state.dialed.remove(&peer) || state.enabled {
        let _ = state.inbound_tx.send(DirectInbound::Disconnected(peer));
    }
}

/// mDNS saw a client that is already in the direct peer table: only its
/// address is kept (private ones). No kad entry, no redial target, no dial
/// here — a pull dials it when there is a file to fetch (spec §5).
pub(crate) fn on_mdns_discovered(state: &mut DirectState, peer: PeerId, addr: Multiaddr) {
    if ocn_net::direct::is_lan_addr(&addr) {
        state.remember_address(peer, addr);
    }
}
