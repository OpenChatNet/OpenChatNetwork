use std::collections::HashMap;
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
    due_tx: mpsc::UnboundedSender<Multiaddr>,
    due_rx: mpsc::UnboundedReceiver<Multiaddr>,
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
            due_tx,
            due_rx,
        }
    }

    pub fn track(&mut self, addr: &Multiaddr) {
        if let Some(peer) = peer_id_from_multiaddr(addr) {
            self.targets.insert(peer, addr.clone());
        }
    }

    pub fn on_connected(&mut self, peer: &PeerId) {
        self.attempts.remove(peer);
    }

    /// Call on connection close (no remaining connections) and on failed outgoing dials.
    pub fn on_disconnected(&mut self, peer: &PeerId) {
        let Some(addr) = self.targets.get(peer).cloned() else {
            return;
        };
        let attempt = self.attempts.entry(*peer).or_insert(0);
        let base = backoff_delay(*attempt);
        *attempt += 1;
        let jitter_ms = rand::random::<u64>() % (base.as_millis() as u64 / 5 + 1);
        let tx = self.due_tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(base + Duration::from_millis(jitter_ms)).await;
            let _ = tx.send(addr);
        });
    }

    pub async fn next_due(&mut self) -> Option<Multiaddr> {
        self.due_rx.recv().await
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
}
