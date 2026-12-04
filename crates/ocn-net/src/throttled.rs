//! docs/13 §9.4: poll throttling for the libp2p-upnp behaviour.
//!
//! libp2p-upnp 0.3 re-requests a mapping with no backoff: when the gateway
//! refuses a mapping (`MapFailure` while the request was `Pending`) the
//! behaviour logs at debug, re-requests on the very same poll, and the
//! gateway result wakes the swarm again — a back-to-back request loop
//! against a router that rejects mappings. `Throttled` bounds only how
//! often the wrapped behaviour is polled: events stay queued inside it and
//! the gateway reply waits in its rendezvous channel, so nothing is lost
//! while the poll is held back.

use std::future::Future;
use std::task::{Context, Poll};
use std::time::Duration;

use libp2p::swarm::derive_prelude::{Endpoint, PortUse};
use libp2p::swarm::{
    ConnectionDenied, ConnectionId, FromSwarm, NetworkBehaviour, THandler, THandlerInEvent,
    THandlerOutEvent, ToSwarm,
};
use libp2p::{Multiaddr, PeerId};

/// How often the wrapped UPnP behaviour is polled at most. libp2p-upnp 0.3
/// retries a refused mapping immediately on the next poll (no backoff); 2 s
/// turns that into a bounded request rate instead of a spin.
pub const UPNP_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Polls the inner behaviour at most once per `interval`. Only an exhausted
/// inner poll (a `Pending` that came from the inner, not from a previous
/// delay) starts the delay, so a burst of queued events still drains back to
/// back; after the burst the next poll waits for the interval.
pub struct Throttled<B> {
    inner: B,
    delay: Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    interval: Duration,
}

impl<B> Throttled<B> {
    pub fn new(inner: B, interval: Duration) -> Self {
        Throttled {
            inner,
            delay: None,
            interval,
        }
    }
}

impl<B: NetworkBehaviour> NetworkBehaviour for Throttled<B> {
    type ConnectionHandler = B::ConnectionHandler;

    type ToSwarm = B::ToSwarm;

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
            connection_id,
            peer,
            local_addr,
            remote_addr,
        )
    }

    fn handle_pending_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        maybe_peer: Option<PeerId>,
        addresses: &[Multiaddr],
        effective_role: Endpoint,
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
        role_override: Endpoint,
        port_use: PortUse,
    ) -> Result<THandler<Self>, ConnectionDenied> {
        self.inner.handle_established_outbound_connection(
            connection_id,
            peer,
            addr,
            role_override,
            port_use,
        )
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        // libp2p-upnp requests its mappings from `NewListenAddr`, so swarm
        // events must reach the inner behaviour even while the poll is held.
        self.inner.on_swarm_event(event)
    }

    fn on_connection_handler_event(
        &mut self,
        peer_id: PeerId,
        connection_id: ConnectionId,
        event: THandlerOutEvent<Self>,
    ) {
        self.inner
            .on_connection_handler_event(peer_id, connection_id, event)
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        if let Some(delay) = &mut self.delay {
            if delay.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.delay = None;
        }
        let poll = self.inner.poll(cx);
        if poll.is_pending() {
            // Only an exhausted inner starts the delay, so queued events drain
            // back to back.
            self.delay = Some(Box::pin(tokio::time::sleep(self.interval)));
        }
        poll
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::swarm::dummy;

    /// A behaviour that counts how often it was polled and never yields an
    /// event. Deliberately not libp2p-upnp: the test must not spin up a
    /// gateway search.
    #[derive(Default)]
    struct Counter {
        polls: u32,
    }

    impl NetworkBehaviour for Counter {
        type ConnectionHandler = dummy::ConnectionHandler;

        type ToSwarm = std::convert::Infallible;

        fn handle_established_inbound_connection(
            &mut self,
            _: ConnectionId,
            _: PeerId,
            _: &Multiaddr,
            _: &Multiaddr,
        ) -> Result<THandler<Self>, ConnectionDenied> {
            Ok(dummy::ConnectionHandler)
        }

        fn handle_established_outbound_connection(
            &mut self,
            _: ConnectionId,
            _: PeerId,
            _: &Multiaddr,
            _: Endpoint,
            _: PortUse,
        ) -> Result<THandler<Self>, ConnectionDenied> {
            Ok(dummy::ConnectionHandler)
        }

        fn on_swarm_event(&mut self, _: FromSwarm) {}

        fn on_connection_handler_event(
            &mut self,
            _: PeerId,
            _: ConnectionId,
            _: THandlerOutEvent<Self>,
        ) {
        }

        fn poll(
            &mut self,
            _: &mut Context<'_>,
        ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
            self.polls += 1;
            Poll::Pending
        }
    }

    #[test]
    fn the_poll_interval_is_two_seconds() {
        // docs/13 §9.4: libp2p-upnp 0.3 retries a refused mapping without
        // backoff; 2 s bounds the request rate.
        assert_eq!(UPNP_POLL_INTERVAL, Duration::from_secs(2));
    }

    #[tokio::test]
    async fn a_pending_poll_starts_the_delay_and_holds_the_next_one() {
        let mut behaviour = Throttled::new(Counter::default(), Duration::from_millis(50));
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);

        // First poll reaches the inner behaviour and arms the delay.
        let _ = behaviour.poll(&mut cx);
        // Second poll is held back by the delay: the inner is not touched.
        let _ = behaviour.poll(&mut cx);
        assert_eq!(
            behaviour.inner.polls, 1,
            "the delay must hold the inner back"
        );

        tokio::time::sleep(Duration::from_millis(200)).await;
        // After the delay expired the inner is polled again.
        let _ = behaviour.poll(&mut cx);
        assert_eq!(behaviour.inner.polls, 2);
    }
}
