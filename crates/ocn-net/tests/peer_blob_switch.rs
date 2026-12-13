//! Regression test for the peer-blob switch (LAN direct transfer spec
//! 2026-12-12): the behaviour is installed and removed at runtime, so a
//! freshly installed instance has never seen the connections that already
//! exist (the client's boot-time relay connections above all). Those
//! connections still close, and feeding their `ConnectionClosed` into an
//! instance that never saw them established panics inside
//! libp2p-request-response 0.27 ("Expected some established connection to
//! peer before closing.") — which kills the client's swarm task.

use std::time::Duration;

use futures::StreamExt;
use libp2p::swarm::SwarmEvent;
use libp2p::Swarm;
use ocn_net::swarm::build_swarm;
use ocn_net::keypair_from_secret;

/// Poll the swarm until it reports one established connection (bounded, so a
/// silent bug fails with a timeout instead of hanging the run).
async fn wait_for_connection(swarm: &mut Swarm<ocn_net::OcnBehaviour>) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(event) = swarm.next().await {
            if matches!(event, SwarmEvent::ConnectionEstablished { .. }) {
                return;
            }
        }
        panic!("swarm stream ended before the connection was established");
    })
    .await
    .expect("the connection never got established");
}

#[tokio::test]
async fn a_close_of_a_connection_the_freshly_installed_behaviour_never_saw_does_not_panic() {
    let mut a = build_swarm(keypair_from_secret([11u8; 32])).unwrap();
    let mut b = build_swarm(keypair_from_secret([12u8; 32])).unwrap();
    a.listen_on("/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap())
        .unwrap();
    let addr = loop {
        if let SwarmEvent::NewListenAddr { address, .. } = a.select_next_some().await {
            break address;
        }
    };
    b.dial(addr).unwrap();
    wait_for_connection(&mut a).await;
    wait_for_connection(&mut b).await;

    // The connection predates every switch flip, so whichever instance the
    // last flip installs has never seen it being established.
    a.behaviour_mut().set_peer_blob(true);
    a.behaviour_mut().set_peer_blob(false);
    a.behaviour_mut().set_peer_blob(true);

    // B goes away (a relay restart, in the field).
    drop(b);

    // A keeps being polled: the close must surface at the swarm level and
    // must not panic inside the replaced peer-blob behaviour.
    tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(event) = a.next().await {
            if matches!(event, SwarmEvent::ConnectionClosed { .. }) {
                return;
            }
        }
        panic!("swarm stream ended before reporting the close");
    })
    .await
    .expect("the connection close never arrived at the swarm level");
}
