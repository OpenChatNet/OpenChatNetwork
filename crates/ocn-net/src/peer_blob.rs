//! Connection guard in front of the replaceable peer-blob behaviour (LAN
//! direct transfer spec 2026-12-12). The behaviour is installed and removed
//! at runtime, and a freshly installed `request_response::Behaviour` has
//! never seen the connections that already exist (the client's boot-time
//! relay connections above all). libp2p-request-response 0.27 keeps its own
//! per-connection bookkeeping and `expect`s on it in
//! `on_connection_closed` / `on_address_change`; feeding it a close of a
//! connection it never saw panics inside the client's swarm poll and takes
//! the network actor down. This wrapper records every
//! `(PeerId, ConnectionId)` it reports as established to the inner instance
//! of the moment and forwards closes and address changes only for those;
//! anything else died with a previous instance and is dropped here. The
//! record is cleared whenever the inner instance is replaced, because a
//! replacement has by definition seen nothing.

use std::collections::HashSet;
use std::task::{Context, Poll};

use either::Either;
use libp2p::request_response::{OutboundRequestId, ResponseChannel};
use libp2p::swarm::{
    ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour, THandler, THandlerInEvent,
    THandlerOutEvent, ToSwarm,
};
use libp2p::{Multiaddr, PeerId};

use crate::codec::FramedCodec;
use crate::protocol::{PEER_BLOB, PEER_BLOB_RPC_TIMEOUT};

/// What `OcnBehaviour::peer_blob` holds: the live request-response instance
/// on the left, the no-op dummy on the right.
type Inner = Either<libp2p::request_response::Behaviour<FramedCodec>, libp2p::swarm::dummy::Behaviour>;

/// The request-response side of the LAN direct transfer switch, guarded
/// against swarm reports about connections the inner instance never saw.
pub struct PeerBlobGuard {
    inner: Inner,
    /// Connections the current inner instance saw being established.
    seen: HashSet<(PeerId, ConnectionId)>,
}

impl PeerBlobGuard {
    /// The boot shape: the switch is off, nothing is declared to identify.
    pub(crate) fn off() -> Self {
        Self {
            inner: Either::Right(libp2p::swarm::dummy::Behaviour),
            seen: HashSet::new(),
        }
    }

    /// Install or remove the live behaviour. Replacing the inner instance
    /// forgets every connection record: the replacement has seen nothing.
    pub fn set(&mut self, enabled: bool) {
        self.inner = if enabled {
            Either::Left(crate::behaviour::rpc_timed(PEER_BLOB, PEER_BLOB_RPC_TIMEOUT))
        } else {
            Either::Right(libp2p::swarm::dummy::Behaviour)
        };
        self.seen.clear();
    }

    /// Whether the live behaviour is installed (the switch is on).
    pub fn enabled(&self) -> bool {
        self.inner.is_left()
    }

    /// Same shape as the bare `Either` the field used to hold, so callers
    /// keep spelling the check the old way.
    pub fn is_left(&self) -> bool {
        self.inner.is_left()
    }

    pub fn is_right(&self) -> bool {
        self.inner.is_right()
    }

    /// Send a peer-blob request. Only valid while the switch is on: the
    /// caller checks `is_right()` first and refuses the ask by name.
    pub fn send_request(&mut self, peer: &PeerId, request: Vec<u8>) -> OutboundRequestId {
        match &mut self.inner {
            Either::Left(behaviour) => behaviour.send_request(peer, request),
            Either::Right(_) => panic!("peer-blob request while the switch is off"),
        }
    }

    /// Answer a parked inbound request. Only valid while the switch is on;
    /// the caller checks `enabled()` first. The payload comes back when the
    /// requester's stream is already gone, matching request-response 0.27.
    pub fn send_response(
        &mut self,
        channel: ResponseChannel<Vec<u8>>,
        response: Vec<u8>,
    ) -> Result<(), Vec<u8>> {
        match &mut self.inner {
            Either::Left(behaviour) => behaviour.send_response(channel, response),
            Either::Right(_) => panic!("peer-blob response while the switch is off"),
        }
    }
}

impl NetworkBehaviour for PeerBlobGuard {
    type ConnectionHandler = <Inner as NetworkBehaviour>::ConnectionHandler;
    type ToSwarm = <Inner as NetworkBehaviour>::ToSwarm;

    fn handle_pending_inbound_connection(
        &mut self,
        connection_id: ConnectionId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<(), ConnectionDenied> {
        self.inner
            .handle_pending_inbound_connection(connection_id, local_addr, remote_addr)
    }

    fn handle_established_inbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        self.inner.handle_established_inbound_connection(
            connection_id, peer, local_addr, remote_addr,
        )
    }

    fn handle_pending_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        maybe_peer: Option<PeerId>,
        addresses: &[Multiaddr],
        effective_role: libp2p::core::Endpoint,
    ) -> Result<Vec<Multiaddr>, ConnectionDenied> {
        self.inner.handle_pending_outbound_connection(
            connection_id,
            maybe_peer,
            addresses,
            effective_role,
        )
    }

    fn handle_established_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer: PeerId,
        addr: &Multiaddr,
        role_override: libp2p::core::Endpoint,
        port_use: libp2p::core::transport::PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        self.inner.handle_established_outbound_connection(
            connection_id,
            peer,
            addr,
            role_override,
            port_use,
        )
    }

    /// Handler events ride the connection they belong to: a connection the
    /// current inner instance never saw has a handler from a previous
    /// instance, and forwarding its event into the new one would trip the
    /// side mismatch `Either` panics on.
    fn on_connection_handler_event(
        &mut self,
        peer_id: PeerId,
        connection_id: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        if self.seen.contains(&(peer_id, connection_id)) {
            self.inner
                .on_connection_handler_event(peer_id, connection_id, event);
        }
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        match event {
            FromSwarm::ConnectionEstablished(report) => {
                self.seen.insert((report.peer_id, report.connection_id));
                self.inner
                    .on_swarm_event(FromSwarm::ConnectionEstablished(report));
            }
            // Only a connection the inner instance of the moment saw being
            // established may be reported as closing to it.
            FromSwarm::ConnectionClosed(report) => {
                if self.seen.remove(&(report.peer_id, report.connection_id)) {
                    self.inner
                        .on_swarm_event(FromSwarm::ConnectionClosed(report));
                }
            }
            FromSwarm::AddressChange(report) => {
                if self.seen.contains(&(report.peer_id, report.connection_id)) {
                    self.inner.on_swarm_event(FromSwarm::AddressChange(report));
                }
            }
            other => self.inner.on_swarm_event(other),
        }
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        self.inner.poll(cx)
    }
}
