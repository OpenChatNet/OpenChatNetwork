//! The reaper (stability batch spec §4): a routing-table peer whose
//! connection is gone and stays gone is probed, then removed — together
//! with the provider record the local store keeps for it.
//!
//! Pure state with the clock injected: `node.rs` feeds in the table and
//! executes the actions, so the rules are unit-tested without a network.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use libp2p::PeerId;

/// A peer is looked at once it has been away this long.
pub const KAD_DEAD_AFTER: Duration = Duration::from_secs(600);
/// A probe dial that is not connected by then has failed.
pub const KAD_PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// At least this long between two probes of one peer.
pub const KAD_PROBE_INTERVAL: Duration = Duration::from_secs(60);
/// This many probe failures in a row remove the peer.
pub const KAD_PROBE_FAILURES: u32 = 2;

/// The thresholds: the product uses the constants above, the loopback
/// tests pass small values through `RelayConfig`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeadPeerConfig {
    pub dead_after: Duration,
    pub probe_timeout: Duration,
    pub probe_interval: Duration,
    pub probe_failures: u32,
}

impl Default for DeadPeerConfig {
    fn default() -> Self {
        Self {
            dead_after: KAD_DEAD_AFTER,
            probe_timeout: KAD_PROBE_TIMEOUT,
            probe_interval: KAD_PROBE_INTERVAL,
            probe_failures: KAD_PROBE_FAILURES,
        }
    }
}

/// What one scan asks the node to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Dial the peer by id; the addresses come from its routing-table entry.
    Probe(PeerId),
    /// The probe's deadline passed: abort the pending dial.
    Abort(PeerId),
    /// Remove the peer from the routing table and the local provider records.
    Evict { peer: PeerId, away_for: Duration },
}

#[derive(Debug, Clone, Copy)]
struct Observation {
    disconnected_since: Instant,
    failures: u32,
    probe_started: Option<Instant>,
    last_probe_ended: Option<Instant>,
}

/// Watches the routing table's disconnected peers. Every method takes
/// `now`: the caller's clock, so tests run without sleeping.
#[derive(Debug)]
pub struct DeadPeerReaper {
    config: DeadPeerConfig,
    observed: HashMap<PeerId, Observation>,
    evicted_total: u64,
}

impl DeadPeerReaper {
    pub fn new(config: DeadPeerConfig) -> Self {
        Self {
            config,
            observed: HashMap::new(),
            evicted_total: 0,
        }
    }

    /// Peers removed as dead since the process started.
    pub fn evicted_total(&self) -> u64 {
        self.evicted_total
    }

    /// The probes it takes to remove a peer (for the log line).
    pub fn probe_failures(&self) -> u32 {
        self.config.probe_failures
    }

    /// One scan of the whole table. A connected peer is forgotten; one
    /// that is away past `dead_after` is probed, a probe past its
    /// deadline fails, and `probe_failures` in a row evict. A peer that
    /// left the table on its own is not watched either.
    pub fn scan(
        &mut self,
        now: Instant,
        table: impl IntoIterator<Item = PeerId>,
        connected: impl Fn(&PeerId) -> bool,
    ) -> Vec<Action> {
        let mut actions = Vec::new();
        let mut seen = HashSet::new();
        for peer in table {
            seen.insert(peer);
            if connected(&peer) {
                self.observed.remove(&peer);
                continue;
            }
            let observation = self.observed.entry(peer).or_insert_with(|| Observation {
                disconnected_since: now,
                failures: 0,
                probe_started: None,
                last_probe_ended: None,
            });
            if now.duration_since(observation.disconnected_since) < self.config.dead_after {
                continue;
            }
            match observation.probe_started {
                None => {
                    let rested = match observation.last_probe_ended {
                        None => true,
                        Some(ended) => now.duration_since(ended) >= self.config.probe_interval,
                    };
                    if rested {
                        observation.probe_started = Some(now);
                        actions.push(Action::Probe(peer));
                    }
                }
                Some(started) => {
                    if now.duration_since(started) < self.config.probe_timeout {
                        continue;
                    }
                    actions.push(Action::Abort(peer));
                    self.failed(&peer, now, &mut actions);
                }
            }
        }
        self.observed.retain(|peer, _| seen.contains(peer));
        actions
    }

    /// The probe dial could not even be started (the entry has no address
    /// left): one failure. `Some(away_for)` when that failure evicted.
    pub fn dial_failed(&mut self, peer: &PeerId, now: Instant) -> Option<Duration> {
        let mut actions = Vec::new();
        self.failed(peer, now, &mut actions);
        actions.into_iter().find_map(|action| match action {
            Action::Evict { away_for, .. } => Some(away_for),
            _ => None,
        })
    }

    fn failed(&mut self, peer: &PeerId, now: Instant, actions: &mut Vec<Action>) {
        let Some(observation) = self.observed.get_mut(peer) else {
            return;
        };
        observation.failures += 1;
        observation.probe_started = None;
        observation.last_probe_ended = Some(now);
        if observation.failures >= self.config.probe_failures {
            let away_for = now.duration_since(observation.disconnected_since);
            self.observed.remove(peer);
            self.evicted_total += 1;
            actions.push(Action::Evict {
                peer: *peer,
                away_for,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn a_peer_away_past_the_threshold_is_probed_twice_and_then_evicted() {
        let mut reaper = DeadPeerReaper::new(DeadPeerConfig::default());
        let peer = PeerId::random();
        let start = Instant::now();
        assert!(
            reaper.scan(start, [peer], |_| false).is_empty(),
            "counted, not probed, before ten minutes"
        );
        let now = start + Duration::from_secs(601);
        assert_eq!(
            reaper.scan(now, [peer], |_| false),
            vec![Action::Probe(peer)]
        );
        assert!(
            reaper
                .scan(now + Duration::from_secs(5), [peer], |_| false)
                .is_empty(),
            "the probe has its ten seconds"
        );
        let now = start + Duration::from_secs(611);
        assert_eq!(
            reaper.scan(now, [peer], |_| false),
            vec![Action::Abort(peer)]
        );
        assert!(
            reaper
                .scan(now + Duration::from_secs(30), [peer], |_| false)
                .is_empty(),
            "the second probe waits a minute"
        );
        let now = start + Duration::from_secs(672);
        assert_eq!(
            reaper.scan(now, [peer], |_| false),
            vec![Action::Probe(peer)]
        );
        let now = start + Duration::from_secs(683);
        assert_eq!(
            reaper.scan(now, [peer], |_| false),
            vec![
                Action::Abort(peer),
                Action::Evict {
                    peer,
                    away_for: Duration::from_secs(683)
                }
            ]
        );
        assert_eq!(reaper.evicted_total(), 1);
        assert!(
            reaper.scan(now, [peer], |_| false).is_empty(),
            "an evicted peer starts from scratch if it is still listed"
        );
    }

    #[test]
    fn a_peer_that_returns_mid_probe_is_forgotten_not_evicted() {
        let mut reaper = DeadPeerReaper::new(DeadPeerConfig::default());
        let peer = PeerId::random();
        let start = Instant::now();
        // First sight only starts the away clock (same as the first test).
        assert!(reaper.scan(start, [peer], |_| false).is_empty());
        assert_eq!(
            reaper.scan(start + Duration::from_secs(601), [peer], |_| false),
            vec![Action::Probe(peer)]
        );
        // The dial landed, or the peer came back on its own.
        assert!(reaper
            .scan(start + Duration::from_secs(603), [peer], |_| true)
            .is_empty());
        assert!(
            reaper
                .scan(start + Duration::from_secs(614), [peer], |_| false)
                .is_empty(),
            "away time starts over"
        );
        assert_eq!(reaper.evicted_total(), 0);
    }

    #[test]
    fn a_peer_kad_dropped_on_its_own_is_not_watched_any_more() {
        let mut reaper = DeadPeerReaper::new(DeadPeerConfig::default());
        let peer = PeerId::random();
        let start = Instant::now();
        // First sight only starts the away clock (same as the first test).
        assert!(reaper.scan(start, [peer], |_| false).is_empty());
        assert_eq!(
            reaper.scan(start + Duration::from_secs(601), [peer], |_| false),
            vec![Action::Probe(peer)]
        );
        assert!(reaper
            .scan(start + Duration::from_secs(612), [], |_| false)
            .is_empty());
        // Back in the table later: a fresh observation, no stale probe.
        assert!(reaper
            .scan(start + Duration::from_secs(613), [peer], |_| false)
            .is_empty());
        assert_eq!(
            reaper.scan(start + Duration::from_secs(1214), [peer], |_| false),
            vec![Action::Probe(peer)]
        );
    }

    #[test]
    fn a_dial_that_cannot_start_counts_as_a_failed_probe() {
        let mut reaper = DeadPeerReaper::new(DeadPeerConfig::default());
        let peer = PeerId::random();
        let start = Instant::now();
        // First sight only starts the away clock (same as the first test);
        // the eviction's away_for is measured from it.
        assert!(reaper.scan(start, [peer], |_| false).is_empty());
        let now = start + Duration::from_secs(601);
        assert_eq!(
            reaper.scan(now, [peer], |_| false),
            vec![Action::Probe(peer)]
        );
        assert_eq!(
            reaper.dial_failed(&peer, now),
            None,
            "one failure is not an eviction"
        );
        assert!(
            reaper.scan(now, [peer], |_| false).is_empty(),
            "the second probe waits a minute"
        );
        assert_eq!(
            reaper.scan(start + Duration::from_secs(662), [peer], |_| false),
            vec![Action::Probe(peer)]
        );
        assert_eq!(
            reaper.dial_failed(&peer, start + Duration::from_secs(662)),
            Some(Duration::from_secs(662))
        );
        assert_eq!(reaper.evicted_total(), 1);
    }
}
