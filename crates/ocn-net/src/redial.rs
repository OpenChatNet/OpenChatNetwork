use std::collections::{HashMap, HashSet};
use std::time::Duration;

use libp2p::{Multiaddr, PeerId};
use tokio::sync::mpsc;

use crate::swarm::peer_id_from_multiaddr;

const BACKOFF_SECS: [u64; 6] = [1, 2, 4, 8, 16, 30];

pub fn backoff_delay(attempt: u32) -> Duration {
    Duration::from_secs(BACKOFF_SECS[(attempt as usize).min(BACKOFF_SECS.len() - 1)])
}

pub struct Redialer {
    targets: HashMap<PeerId, Multiaddr>,
    attempts: HashMap<PeerId, u32>,
    in_flight: HashSet<PeerId>,
    due_tx: mpsc::UnboundedSender<(PeerId, Multiaddr)>,
    due_rx: mpsc::UnboundedReceiver<(PeerId, Multiaddr)>,
}

impl Default for Redialer {
    fn default() -> Self {
        Self::new()
    }
}

impl Redialer {
    pub fn new() -> Self {
        let (due_tx, due_rx) = mpsc::unbounded_channel();
        Self {
            targets: HashMap::new(),
            attempts: HashMap::new(),
            in_flight: HashSet::new(),
            due_tx,
            due_rx,
        }
    }

    pub fn track(&mut self, addr: &Multiaddr) {
        if let Some(peer) = peer_id_from_multiaddr(addr) {
            self.targets.insert(peer, addr.clone());
        }
    }

    /// Forget a tracked peer for good: it is not redialled until tracked
    /// again (docs/13 §9.2: an mDNS address that expired, or a neighbour
    /// that turned out not to be OCN). A backoff timer already running for
    /// it is dropped by `next_due`.
    pub fn untrack(&mut self, peer: &PeerId) {
        self.targets.remove(peer);
        self.attempts.remove(peer);
        self.in_flight.remove(peer);
    }

    /// Whether `peer` has a redial target right now (observability for the
    /// mDNS bookkeeping in ocn-client).
    pub fn is_tracked(&self, peer: &PeerId) -> bool {
        self.targets.contains_key(peer)
    }

    pub fn on_connected(&mut self, peer: &PeerId) {
        self.attempts.remove(peer);
        self.in_flight.remove(peer);
    }

    /// Call on connection close (no remaining connections) and on failed outgoing dials.
    /// Deduplicates in-flight timers per peer to prevent redial storms.
    pub fn on_disconnected(&mut self, peer: &PeerId) {
        let Some(addr) = self.targets.get(peer).cloned() else {
            return;
        };
        if !self.in_flight.insert(*peer) {
            return;
        }
        let attempt = self.attempts.entry(*peer).or_insert(0);
        let base = backoff_delay(*attempt);
        *attempt += 1;
        let jitter_ms = rand::random::<u64>() % (base.as_millis() as u64 / 5 + 1);
        let tx = self.due_tx.clone();
        let peer_id = *peer;
        tokio::spawn(async move {
            tokio::time::sleep(base + Duration::from_millis(jitter_ms)).await;
            let _ = tx.send((peer_id, addr));
        });
    }

    pub async fn next_due(&mut self) -> Option<Multiaddr> {
        loop {
            let (peer, addr) = self.due_rx.recv().await?;
            self.in_flight.remove(&peer);
            // The timer carries the address known when it was armed: a peer
            // untracked since, or re-tracked with another address, is skipped.
            if self.targets.get(&peer) == Some(&addr) {
                return Some(addr);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::swarm::keypair_from_secret;
    use libp2p::multiaddr::Protocol;

    fn tracked_addr() -> (PeerId, Multiaddr) {
        let peer = PeerId::from(keypair_from_secret([41u8; 32]).public());
        let addr: Multiaddr = "/ip4/127.0.0.1/udp/4001/quic-v1".parse().unwrap();
        (peer, addr.with(Protocol::P2p(peer)))
    }

    #[test]
    fn backoff_doubles_then_caps_at_thirty_seconds() {
        let secs: Vec<u64> = (0..8).map(|a| backoff_delay(a).as_secs()).collect();
        assert_eq!(secs, vec![1, 2, 4, 8, 16, 30, 30, 30]);
    }

    #[tokio::test]
    async fn tracked_peer_is_redialed_after_backoff() {
        let (peer, addr) = tracked_addr();
        let mut redialer = Redialer::new();
        redialer.track(&addr);
        redialer.on_disconnected(&peer);
        let due = tokio::time::timeout(Duration::from_secs(3), redialer.next_due())
            .await
            .expect("redial should be due within the first backoff window");
        assert_eq!(due, Some(addr));
    }

    #[tokio::test]
    async fn untracked_peer_is_never_redialed() {
        let (_, addr) = tracked_addr();
        let other = PeerId::from(keypair_from_secret([42u8; 32]).public());
        let mut redialer = Redialer::new();
        redialer.track(&addr);
        redialer.on_disconnected(&other);
        assert!(tokio::time::timeout(Duration::from_millis(1500), redialer.next_due())
            .await
            .is_err());
    }

    #[tokio::test]
    async fn untracked_peer_is_not_redialed_even_with_a_timer_already_running() {
        // docs/13 §9.2: an mDNS address that expired, or a neighbour that
        // turned out not to be OCN, must not come back through a backoff
        // timer that was scheduled before it was forgotten.
        let (peer, addr) = tracked_addr();
        let mut redialer = Redialer::new();
        redialer.track(&addr);
        redialer.on_disconnected(&peer);
        redialer.untrack(&peer);
        assert!(!redialer.is_tracked(&peer));
        assert!(
            tokio::time::timeout(Duration::from_secs(3), redialer.next_due())
                .await
                .is_err(),
            "the pending timer must not resurrect an untracked peer"
        );
    }
}
