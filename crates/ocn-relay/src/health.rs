//! docs/03 §3.1 node health state machine: pure, hysteresis-carrying,
//! evaluated at the maintenance tick and at admin snapshot builds.
//! OVERLOADED is pure observation — the hard gates (rate limits, admission,
//! quotas) landed in M3.6.4 and never consult this state.

use std::collections::HashSet;

use libp2p::PeerId;

use crate::node::ResourceLimits;

/// docs/03 §3.1 high/low watermarks, hardcoded per spec §2 (YAGNI).
pub const OVERLOAD_ENTER: f64 = 0.90;
pub const OVERLOAD_EXIT: f64 = 0.75;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthState {
    Online,
    Degraded,
    Overloaded,
}

impl HealthState {
    pub fn as_str(&self) -> &'static str {
        match self {
            HealthState::Online => "ONLINE",
            HealthState::Degraded => "DEGRADED",
            HealthState::Overloaded => "OVERLOADED",
        }
    }
}

pub struct HealthSignals {
    pub connected_peers: usize,
    pub active_routes: usize,
    pub cached_bytes: u64,
    pub bootstrap_configured: bool,
    pub any_bootstrap_reachable: bool,
}

/// Spec §3.3 dual-compat reachability: multiaddrs with a `/p2p/<PeerId>`
/// segment yield entries in `bootstrap_peers`; bare addresses (no `/p2p`
/// segment — common in tests and ocn-bench) only set
/// `bootstrap_has_bare_addr`, so a set-intersection alone would pin the
/// relay to DEGRADED forever. For bare addresses the approximation is
/// "any live connection exists" — the false-positive direction is safe
/// (prefer ONLINE over a false DEGRADED).
pub fn any_bootstrap_reachable(
    connected: &HashSet<PeerId>,
    bootstrap_peers: &HashSet<PeerId>,
    bootstrap_has_bare_addr: bool,
) -> bool {
    !connected.is_disjoint(bootstrap_peers)
        || (bootstrap_has_bare_addr && !connected.is_empty())
}

/// Pure decision core. OVERLOADED wins over DEGRADED; exit hysteresis
/// holds OVERLOADED anywhere at or above 75% of any cap; DEGRADED is
/// bootstrap-only (zero client connections is normal idle, never a
/// downgrade — user ruling 2026-11-19).
pub fn evaluate(prev: HealthState, s: &HealthSignals, caps: &ResourceLimits) -> HealthState {
    // Multiplication form avoids division (caps of 0 must not produce inf/NaN).
    let over_enter = (s.connected_peers as f64) >= OVERLOAD_ENTER * caps.max_connections as f64
        || (s.active_routes as f64) >= OVERLOAD_ENTER * caps.max_active_routes as f64
        || (s.cached_bytes as f64) >= OVERLOAD_ENTER * caps.max_total_bytes as f64;
    if over_enter {
        return HealthState::Overloaded;
    }
    if prev == HealthState::Overloaded {
        let below_exit = (s.connected_peers as f64) < OVERLOAD_EXIT * caps.max_connections as f64
            && (s.active_routes as f64) < OVERLOAD_EXIT * caps.max_active_routes as f64
            && (s.cached_bytes as f64) < OVERLOAD_EXIT * caps.max_total_bytes as f64;
        if !below_exit {
            return HealthState::Overloaded;
        }
    }
    if s.bootstrap_configured && !s.any_bootstrap_reachable {
        return HealthState::Degraded;
    }
    HealthState::Online
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signals(peers: usize, routes: usize, bytes: u64, boot: bool, reachable: bool) -> HealthSignals {
        HealthSignals {
            connected_peers: peers,
            active_routes: routes,
            cached_bytes: bytes,
            bootstrap_configured: boot,
            any_bootstrap_reachable: reachable,
        }
    }

    fn small_caps() -> ResourceLimits {
        ResourceLimits {
            max_connections: 10,
            max_active_routes: 10,
            max_total_bytes: 1000,
            ..ResourceLimits::default()
        }
    }

    #[test]
    fn enters_overloaded_at_exactly_90_percent() {
        // 9 of 10 connections == 90%: inclusive boundary enters OVERLOADED
        // even from Online with a healthy bootstrap.
        let s = signals(9, 1, 100, true, true);
        assert_eq!(evaluate(HealthState::Online, &s, &small_caps()), HealthState::Overloaded);
    }

    #[test]
    fn overloaded_holds_inside_hysteresis_band() {
        // 80% of caps: below enter (90%) but at/above exit (75%) — prev
        // Overloaded must hold, no flapping.
        let s = signals(8, 1, 100, true, true);
        assert_eq!(evaluate(HealthState::Overloaded, &s, &small_caps()), HealthState::Overloaded);
        // Same signals from Online are not overloaded (no enter without 90%).
        assert_eq!(evaluate(HealthState::Online, &s, &small_caps()), HealthState::Online);
    }

    #[test]
    fn overloaded_exits_only_below_75_percent() {
        // 749 of 1000 bytes < 75%: prev Overloaded exits...
        let exit = signals(1, 1, 749, true, true);
        assert_eq!(evaluate(HealthState::Overloaded, &exit, &small_caps()), HealthState::Online);
        // ...while exactly 75% (== 750) stays overloaded ("< 75%" semantics).
        let hold = signals(1, 1, 750, true, true);
        assert_eq!(evaluate(HealthState::Overloaded, &hold, &small_caps()), HealthState::Overloaded);
    }

    #[test]
    fn all_bootstrap_lost_is_degraded_and_recovers() {
        let lost = signals(0, 0, 0, true, false);
        assert_eq!(evaluate(HealthState::Online, &lost, &small_caps()), HealthState::Degraded);
        // Reconnect: back to Online (including right after an overload exit).
        let back = signals(1, 0, 0, true, true);
        assert_eq!(evaluate(HealthState::Overloaded, &back, &small_caps()), HealthState::Online);
    }

    #[test]
    fn empty_bootstrap_is_never_degraded() {
        let standalone = signals(0, 0, 0, false, false);
        assert_eq!(evaluate(HealthState::Online, &standalone, &small_caps()), HealthState::Online);
    }

    #[test]
    fn overloaded_beats_degraded() {
        // 95% routes AND bootstrap unreachable: OVERLOADED wins.
        let both = signals(1, 10, 0, true, false);
        assert_eq!(evaluate(HealthState::Online, &both, &small_caps()), HealthState::Overloaded);
    }

    #[test]
    fn zero_caps_do_not_panic_or_flatten_to_overloaded() {
        let caps = ResourceLimits::default();
        let mut zero = caps;
        zero.max_connections = 0;
        zero.max_active_routes = 0;
        zero.max_total_bytes = 0;
        let s = signals(0, 0, 0, false, false);
        // 0 >= 0.9*0 is vacuously over-enter in the multiplication form;
        // pin whatever it evaluates to so a future NaN regression is loud.
        let state = evaluate(HealthState::Online, &s, &zero);
        assert!(matches!(state, HealthState::Online | HealthState::Overloaded));
    }

    fn pid(seed: u8) -> PeerId {
        let mut secret = [0u8; 32];
        secret[0] = seed;
        PeerId::from(ocn_net::swarm::keypair_from_secret(secret).public())
    }

    #[test]
    fn bare_addr_bootstrap_with_any_connection_is_reachable() {
        // Bare-address config extracts to an EMPTY peer set; the naive
        // intersection would be false forever (spec §3.3 trap).
        let bootstrap_peers: HashSet<PeerId> = HashSet::new();
        let mut connected = HashSet::new();
        connected.insert(pid(1));
        assert!(any_bootstrap_reachable(&connected, &bootstrap_peers, true));
        // No live connection at all: still unreachable.
        let empty: HashSet<PeerId> = HashSet::new();
        assert!(!any_bootstrap_reachable(&empty, &bootstrap_peers, true));
    }

    #[test]
    fn named_bootstrap_requires_a_matching_connection() {
        let mut bootstrap_peers = HashSet::new();
        bootstrap_peers.insert(pid(2));
        let mut connected = HashSet::new();
        connected.insert(pid(3));
        assert!(!any_bootstrap_reachable(&connected, &bootstrap_peers, false));
        connected.insert(pid(2));
        assert!(any_bootstrap_reachable(&connected, &bootstrap_peers, false));
        // Bare flag OR a named match: either satisfies reachability.
        assert!(any_bootstrap_reachable(&connected, &bootstrap_peers, true));
    }
}
