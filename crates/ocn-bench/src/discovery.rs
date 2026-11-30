//! M3.6.1 discovery path analysis (spec §4/§5): reconstructs the W1-W5
//! instrumentation lines into a seven-stage duration distribution, a four-layer
//! count timeline, and relay-graph connected components.
//! Accounting notes: stages 1+2 merged (api-verification.md ruling R2), stages
//! 4/5 degraded (ruling R1 — no phase split, dur_ms covers the whole query).

#[derive(Debug, Clone, PartialEq)]
pub struct StageStat {
    pub stage: &'static str,
    pub n: usize,
    pub p50_ms: f64,
    pub p99_ms: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FourLayer {
    pub window_ms: (u64, u64),
    pub discovered: usize,
    pub dial_attempts: usize,
    pub established: usize,
    pub components: usize,
}

/// W7a: route prefix hex8 → mesh member count (routes snapshot of one mesh line).
pub type MeshPeers = Vec<(String, usize)>;

/// In-memory view of all discovery path events in a run directory (worker label + event field tuples).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DiscoveryData {
    /// (worker, ts_ns, established_in_ms, outgoing) — duration source for stages 1+2/6.
    pub established: Vec<(String, u64, u64, bool)>,
    /// (worker, ts_ns, since_conn_ms, error) — stage 3 identify.
    pub identify: Vec<(String, u64, u64, Option<String>)>,
    /// (worker, ts_ns, dur_ms, last) — stages 4/5 (only last=true enters the distribution).
    pub kad_steps: Vec<(String, u64, u64, bool)>,
    /// (worker, ts_ns, origin) — origin ∈ bootstrap|redial (production only ever emits these two).
    pub dials: Vec<(String, u64, String)>,
    /// (relay, ts_ns, total) — W4 kad routing table line.
    pub kad_tables: Vec<(String, u64, usize)>,
    /// (relay, ts_ns, peers) — W5 connected peer list (source of topology edges).
    pub conn_peers: Vec<(String, u64, Vec<String>)>,
    /// Relay PeerId set passed in by the orchestrator (relay-N → the Nth).
    pub relay_peer_ids: Vec<String>,
    /// events.jsonl kind=discovered lines (ts, count) — the client-side discovery count
    /// cross-validation axis (against the W4 kad_table total).
    pub discovered: Vec<(u64, usize)>,
    /// W6 (M3.6.2): (relay, ts_ns, peer, is_new, bucket) — kad record write event.
    pub kad_records: Vec<(String, u64, String, bool, u32)>,
    /// W6 (M3.6.2): (relay, ts_ns, peer, kind) — identify|handshake arrival.
    pub relay_hs: Vec<(String, u64, String, String)>,
    /// W7a (M3.6.2): (relay, ts_ns, [(route prefix hex8, mesh member count)]) —
    /// periodic mesh size line.
    pub mesh_rows: Vec<(String, u64, MeshPeers)>,
    /// W7b (M3.6.2): (relay, ts_ns, eight-counter snapshot) — cumulative intake lines
    /// of the four sources (differencing raw material for table 7).
    pub intake_rows: Vec<(String, u64, IntakeSample)>,
}

/// W7b: eight-counter snapshot of one intake line (n=message count / b=bytes).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct IntakeSample {
    pub gossip_n: u64,
    pub msg_n: u64,
    pub rs_n: u64,
    pub ae_n: u64,
    pub gossip_b: u64,
    pub msg_b: u64,
    pub rs_b: u64,
    pub ae_b: u64,
}

/// Read a run directory: worker-*.stderr (W1-W3), relay-*/relay.stderr (W4/W5),
/// events.jsonl (client-side discovered lines). Missing files are skipped silently —
/// the analysis must not fail on missing artifacts (under the size discipline the raw
/// lines may already have been deleted).
pub fn load(run_dir: &std::path::Path, relay_peer_ids: &[String]) -> DiscoveryData {
    use crate::collect::{parse_stderr_file, MetricEvent};

    let mut d = DiscoveryData {
        relay_peer_ids: relay_peer_ids.to_vec(),
        ..Default::default()
    };
    let Ok(entries) = std::fs::read_dir(run_dir) else {
        return d;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else { continue };
        if name.starts_with("worker-") && name.ends_with(".stderr") {
            let label = name.trim_start_matches("worker-").trim_end_matches(".stderr").to_string();
            for ev in parse_stderr_file(&path) {
                match ev {
                    MetricEvent::Dial { ts_ns, peer: _, origin } => {
                        d.dials.push((label.clone(), ts_ns, origin));
                    }
                    MetricEvent::ConnEstablished { ts_ns, peer: _, established_in_ms, outgoing } => {
                        d.established.push((label.clone(), ts_ns, established_in_ms, outgoing));
                    }
                    MetricEvent::ConnFailed { .. } => {}
                    MetricEvent::IdentifyDone { ts_ns, peer: _, since_conn_ms, protocols: _, relay_proto: _, error } => {
                        d.identify.push((label.clone(), ts_ns, since_conn_ms, error));
                    }
                    MetricEvent::KadStep { ts_ns, query: _, step: _, last, req: _, succ: _, fail: _, pend: _, dur_ms } => {
                        d.kad_steps.push((label.clone(), ts_ns, dur_ms, last));
                    }
                    _ => {}
                }
            }
        } else if path.is_dir() && path.join("relay.stderr").exists() {
            // Directory name = relay label (orchestrator's on-disk convention relay-N/relay.stderr).
            let label = name.to_string();
            let path = path.join("relay.stderr");
            for ev in parse_stderr_file(&path) {
                match ev {
                    MetricEvent::KadTable { ts_ns, total, buckets: _ } => {
                        d.kad_tables.push((label.clone(), ts_ns, total));
                    }
                    MetricEvent::ConnPeers { ts_ns, peers } => {
                        d.conn_peers.push((label.clone(), ts_ns, peers));
                    }
                    MetricEvent::KadRecord { ts_ns, peer, is_new, bucket } => {
                        d.kad_records.push((label.clone(), ts_ns, peer, is_new, bucket));
                    }
                    MetricEvent::RelayHs { ts_ns, peer, kind } => {
                        d.relay_hs.push((label.clone(), ts_ns, peer, kind));
                    }
                    MetricEvent::Mesh { ts_ns, routes } => {
                        d.mesh_rows.push((label.clone(), ts_ns,
                            routes.into_iter().map(|m| (m.r, m.peers)).collect()));
                    }
                    MetricEvent::Intake { ts_ns, gossip_n, msg_n, rs_n, ae_n, gossip_b, msg_b, rs_b, ae_b } => {
                        d.intake_rows.push((label.clone(), ts_ns, IntakeSample {
                            gossip_n, msg_n, rs_n, ae_n, gossip_b, msg_b, rs_b, ae_b,
                        }));
                    }
                    _ => {}
                }
            }
        }
    }
    // events.jsonl: client-side discovered count lines (the emit's relay field carries
    // the count string — existing worker.rs convention, not a peer id).
    if let Ok(raw) = std::fs::read_to_string(run_dir.join("events.jsonl")) {
        for line in raw.lines() {
            let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else { continue };
            if v.get("kind").and_then(|k| k.as_str()) == Some("discovered") {
                let ts = v.get("ts_ns").and_then(|t| t.as_u64()).unwrap_or(0);
                let count = v
                    .get("relay")
                    .and_then(|r| r.as_str())
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(0);
                d.discovered.push((ts, count));
            }
        }
    }
    d
}

/// Linear-interpolation percentile, same accounting as report.rs summarize (a private fn
/// cannot be used across modules, so the implementation is duplicated here — the two
/// accountings must stay identical; changes need to be synced).
fn percentile(sorted: &[f64], q: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = q * (sorted.len() - 1) as f64;
    let lo = rank.floor() as usize;
    let hi = rank.ceil() as usize;
    if lo == hi {
        sorted[lo]
    } else {
        sorted[lo] + (sorted[hi] - sorted[lo]) * (rank - lo as f64)
    }
}

/// Stage duration distribution: stages 1+2 merged (dial→established including the QUIC
/// handshake, ruling R2; only bootstrap-origin established_in); stage 3 identify
/// (since_conn_ms); stages 4/5 kad_query (degraded accounting, ruling R1 — the whole
/// query dur_ms of the last step); stage 6 peer_dial (non-bootstrap-origin established_in).
/// Stages 2/5 have no independent data (merged/degraded), so the seven stages map to four
/// rows. Stages with n=0 are still emitted.
pub fn stage_stats(d: &DiscoveryData) -> Vec<StageStat> {
    // dial→established pairing: the nearest dial with ts <= established.ts within the same
    // worker; its origin decides whether that established_in belongs to stage 1+2 or stage 6.
    let origin_of = |worker: &str, ts: u64| -> String {
        d.dials
            .iter()
            .filter(|(w, dts, _)| w == worker && dts <= &ts)
            .max_by_key(|(_, dts, _)| *dts)
            .map(|(_, _, o)| o.clone())
            .unwrap_or_default()
    };
    let mut dial_quic: Vec<f64> = Vec::new();
    let mut peer_dial: Vec<f64> = Vec::new();
    for (w, ts, ms, _) in &d.established {
        if origin_of(w, *ts) == "bootstrap" {
            dial_quic.push(*ms as f64);
        } else {
            peer_dial.push(*ms as f64);
        }
    }
    let identify: Vec<f64> = d.identify.iter().map(|(_, _, ms, _)| *ms as f64).collect();
    let kad: Vec<f64> = d
        .kad_steps
        .iter()
        .filter(|(_, _, _, last)| *last)
        .map(|(_, _, ms, _)| *ms as f64)
        .collect();
    let mk = |stage: &'static str, mut v: Vec<f64>| {
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        StageStat {
            stage,
            n: v.len(),
            p50_ms: percentile(&v, 0.50),
            p99_ms: percentile(&v, 0.99),
        }
    };
    vec![
        mk("dial+quic", dial_quic),
        mk("identify", identify),
        mk("kad_query", kad),
        mk("peer_dial", peer_dial),
    ]
}

/// Relay label → relay_peer_ids index (relay-0 → the 0th).
fn relay_index(label: &str, relay_peer_ids: &[String]) -> Option<usize> {
    let idx: usize = label.strip_prefix("relay-")?.parse().ok()?;
    relay_peer_ids.get(idx).map(|_| idx)
}

/// The relay↔relay edge set at time at_ts: each relay takes its **latest** conn_peers
/// row with ts <= at_ts (snapshot semantics — an old row's edges must be retractable by a
/// later row, otherwise disconnections are invisible and components only ever decrease,
/// see relay_edges_uses_latest_row_per_relay); an edge = (own PeerId, peer) with both
/// endpoints inside relay_peer_ids (client connections excluded), endpoints sorted and deduplicated.
pub fn relay_edges(d: &DiscoveryData, at_ts: u64) -> Vec<(String, String)> {
    // Per relay label, keep the row with the largest ts <= at_ts (on equal ts, take any —
    // W5 periodic lines never have two rows at the same instant).
    let mut latest: std::collections::HashMap<&str, (u64, &Vec<String>)> = std::collections::HashMap::new();
    for (label, ts, peers) in &d.conn_peers {
        if ts > &at_ts {
            continue;
        }
        match latest.get(label.as_str()) {
            Some((max_ts, _)) if *max_ts >= *ts => {}
            _ => {
                latest.insert(label, (*ts, peers));
            }
        }
    }
    let mut edges = std::collections::BTreeSet::new();
    for (label, (_, peers)) in &latest {
        let Some(idx) = relay_index(label, &d.relay_peer_ids) else { continue };
        let self_id = &d.relay_peer_ids[idx];
        for peer in peers.iter() {
            if peer == self_id || !d.relay_peer_ids.contains(peer) {
                continue;
            }
            let (a, b) = if self_id < peer { (self_id.clone(), peer.clone()) } else { (peer.clone(), self_id.clone()) };
            edges.insert((a, b));
        }
    }
    edges.into_iter().collect()
}

/// union-find find (walk to the root; no path compression — node count <= tier, scale is irrelevant).
fn uf_find<'a>(parent: &mut std::collections::HashMap<&'a str, &'a str>, x: &'a str) -> &'a str {
    let mut cur = x;
    while parent[cur] != cur {
        cur = parent[cur];
    }
    cur
}

/// union-find connected component count (including isolated nodes).
pub fn connected_components(nodes: &[String], edges: &[(String, String)]) -> usize {
    let mut parent: std::collections::HashMap<&str, &str> =
        nodes.iter().map(|n| (n.as_str(), n.as_str())).collect();
    for (a, b) in edges {
        let ra = uf_find(&mut parent, a);
        let rb = uf_find(&mut parent, b);
        if ra != rb {
            parent.insert(rb, ra);
        }
    }
    nodes.iter().filter(|n| uf_find(&mut parent, n.as_str()) == n.as_str()).count()
}

/// Four-layer count timeline: within a window [t, t+window) — the discovery layer =
/// the max kad_table total across relays in the window (the presentation axis for
/// discovery ≠ connection); the action layer = dial line count; the connection layer =
/// established line count (outgoing only); the topology layer = relay-graph connected
/// components of the end-of-window snapshot. Empty windows are not emitted.
pub fn four_layer_timeline(d: &DiscoveryData, window_ms: u64) -> Vec<FourLayer> {
    let mut all_ts: Vec<u64> = Vec::new();
    all_ts.extend(d.dials.iter().map(|(_, ts, _)| *ts));
    all_ts.extend(d.established.iter().map(|(_, ts, _, _)| *ts));
    all_ts.extend(d.kad_tables.iter().map(|(_, ts, _)| *ts));
    all_ts.extend(d.conn_peers.iter().map(|(_, ts, _)| *ts));
    let (Some(&min_ts), Some(&max_ts)) = (all_ts.iter().min(), all_ts.iter().max()) else {
        return Vec::new();
    };
    // window_ms is milliseconds and ts_ns is nanoseconds — must multiply by 1e6.
    // Measured consequence of mixing units: 10_000 was treated as a 10µs window and 729s
    // of data was split into 73 million windows (tier50 hung for 3h+; see the
    // four_layer_window_unit_is_milliseconds regression test).
    // ts_ns is CLOCK_MONOTONIC_RAW (~1e14 ns since boot) — the scan must start at the
    // aligned window boundary of the first event; stepping from 0 is ~1e10 iterations
    // (measured hang, see the four_layer_realistic_mono_ts_terminates regression test).
    let window_ns = window_ms.saturating_mul(1_000_000);
    let mut t0 = min_ts - (min_ts % window_ns.max(1));
    let mut out = Vec::new();
    while t0 <= max_ts {
        let t1 = t0.saturating_add(window_ns);
        let in_win = |ts: &u64| *ts >= t0 && *ts < t1;
        let has_data = d.dials.iter().any(|(_, ts, _)| in_win(ts))
            || d.established.iter().any(|(_, ts, _, _)| in_win(ts))
            || d.kad_tables.iter().any(|(_, ts, _)| in_win(ts))
            || d.conn_peers.iter().any(|(_, ts, _)| in_win(ts));
        if has_data {
            let discovered = d
                .kad_tables
                .iter()
                .filter(|(_, ts, _)| in_win(ts))
                .map(|(_, _, total)| *total)
                .max()
                .unwrap_or(0);
            let dial_attempts = d.dials.iter().filter(|(_, ts, _)| in_win(ts)).count();
            let established = d
                .established
                .iter()
                .filter(|(_, ts, _, outgoing)| in_win(ts) && *outgoing)
                .count();
            let edges = relay_edges(d, t1.saturating_sub(1));
            let components = connected_components(&d.relay_peer_ids, &edges);
            out.push(FourLayer { window_ms: (t0, t1), discovered, dial_attempts, established, components });
        }
        t0 = t1;
    }
    out
}

/// Table 5 aggregation (W6, network formation timeline from the relay's perspective):
/// one row per relay, sorted by label —
/// (relay, ts of first kad_record, ts of first is_new=true, cumulative is_new=true count).
/// Relays with only is_new=false records also appear (first_new=0 means no new records).
pub fn relay_kad_first_seen(d: &DiscoveryData) -> Vec<(String, u64, u64, usize)> {
    let mut by_relay: std::collections::BTreeMap<String, (Option<u64>, Option<u64>, usize)> = Default::default();
    for (relay, ts, _, is_new, _) in &d.kad_records {
        let e = by_relay.entry(relay.clone()).or_default();
        e.0 = Some(e.0.map_or(*ts, |m: u64| m.min(*ts)));
        if *is_new {
            e.1 = Some(e.1.map_or(*ts, |m: u64| m.min(*ts)));
            e.2 += 1;
        }
    }
    by_relay
        .into_iter()
        .map(|(relay, (first, first_new, n))| (relay, first.unwrap_or(0), first_new.unwrap_or(0), n))
        .collect()
}

/// Table 5 auxiliary column: per relay's relay_hs kind counts (identify, handshake).
pub fn relay_hs_counts(d: &DiscoveryData) -> std::collections::BTreeMap<String, (usize, usize)> {
    let mut out: std::collections::BTreeMap<String, (usize, usize)> = Default::default();
    for (relay, _, _, kind) in &d.relay_hs {
        let e = out.entry(relay.clone()).or_default();
        if kind == "identify" {
            e.0 += 1;
        } else if kind == "handshake" {
            e.1 += 1;
        }
    }
    out
}

/// Table 6 input (W7a, M3.6.2): mesh size timeline — (ts_ns, [(route prefix, mesh member
/// count)]), ascending by ts (rows from multiple relays at the same ts are kept side by
/// side, stably ordered by relay label).
pub fn mesh_timeline(d: &DiscoveryData) -> Vec<(u64, MeshPeers)> {
    let mut rows: Vec<(u64, String, MeshPeers)> = d.mesh_rows.iter()
        .map(|(relay, ts, routes)| (*ts, relay.clone(), routes.clone()))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    rows.into_iter().map(|(ts, _, routes)| (ts, routes)).collect()
}

/// Table 7 rows (W7b): adjacent differencing of cumulative intake rows — a window = the
/// gap between two sample rows (5s period; the actual window width floats with missing
/// samples, recorded in span_ms). Share = Δae / Δ sum of the four sources.
pub struct IntakeShareRow {
    pub relay: String,
    pub span_ms: u64,
    pub gossip_n: u64,
    pub msg_n: u64,
    pub rs_n: u64,
    pub ae_n: u64,
    pub ae_share_n: f64,
    pub ae_share_b: f64,
}

/// Table 7 aggregation (W7b, M3.6.2): grouped by relay, ascending ts, adjacent cumulative
/// rows differenced.
/// Relays with a single sample (no baseline) are excluded; when the Δ total is 0 the share
/// is recorded as 0 (a no-traffic window).
pub fn intake_share_timeline(d: &DiscoveryData) -> Vec<IntakeShareRow> {
    let mut by_relay: std::collections::BTreeMap<&str, Vec<(u64, &IntakeSample)>> = Default::default();
    for (relay, ts, s) in &d.intake_rows {
        by_relay.entry(relay.as_str()).or_default().push((*ts, s));
    }
    let mut out = Vec::new();
    for (relay, mut rows) in by_relay {
        rows.sort_by_key(|(ts, _)| *ts);
        for pair in rows.windows(2) {
            let (t0, a) = pair[0];
            let (t1, b) = pair[1];
            // Cumulative counters only increase: any counter decreasing = a relay restart
            // under the same label (s4 churn: the process restarts, resets to zero, and
            // writes back into the same relay.stderr); that window is not diffable, skip it.
            let reset = b.gossip_n < a.gossip_n || b.msg_n < a.msg_n
                || b.rs_n < a.rs_n || b.ae_n < a.ae_n
                || b.gossip_b < a.gossip_b || b.msg_b < a.msg_b
                || b.rs_b < a.rs_b || b.ae_b < a.ae_b;
            if reset {
                continue;
            }
            let (g, m, r, ae) =
                (b.gossip_n - a.gossip_n, b.msg_n - a.msg_n, b.rs_n - a.rs_n, b.ae_n - a.ae_n);
            let (gb, mb, rb, aeb) =
                (b.gossip_b - a.gossip_b, b.msg_b - a.msg_b, b.rs_b - a.rs_b, b.ae_b - a.ae_b);
            let total_n = g + m + r + ae;
            let total_b = gb + mb + rb + aeb;
            out.push(IntakeShareRow {
                relay: relay.to_string(),
                span_ms: (t1 - t0) / 1_000_000,
                gossip_n: g,
                msg_n: m,
                rs_n: r,
                ae_n: ae,
                ae_share_n: if total_n == 0 { 0.0 } else { ae as f64 / total_n as f64 },
                ae_share_b: if total_b == 0 { 0.0 } else { aeb as f64 / total_b as f64 },
            });
        }
    }
    out
}

/// Table 6/7 rendering (M3.6.2 Part B pipeline): appended to discovery.md (after table 5).
/// Table 6 = mesh size timeline; table 7 = intake four-source differencing + ae share
/// (hard-metric raw material: input to the steady-state ae_share_n <=5% verdict).
pub fn push_propagation_md(d: &DiscoveryData, md: &mut String) {
    let mesh = mesh_timeline(d);
    if !mesh.is_empty() {
        md.push_str("\n## Table 6 mesh size timeline (W7a, 5s period)\n\n");
        md.push_str("| ts_ns | routes (prefix:member count) |\n|---|---|\n");
        for (ts, routes) in &mesh {
            let joined = routes.iter()
                .map(|(r, p)| format!("{r}:{p}"))
                .collect::<Vec<_>>()
                .join(" ");
            md.push_str(&format!("| {} | {} |\n", ts, joined));
        }
    }
    let shares = intake_share_timeline(d);
    if !shares.is_empty() {
        md.push_str("\n## Table 7 intake four-source ratio timeline (W7b, adjacent sample differencing)\n\n");
        md.push_str("| relay | span_ms | gossip_n | msg_n | rs_n | ae_n | ae_share_n | ae_share_b |\n|---|---|---|---|---|---|---|---|\n");
        for r in &shares {
            md.push_str(&format!(
                "| {} | {} | {} | {} | {} | {} | {:.1}% | {:.1}% |\n",
                r.relay, r.span_ms, r.gossip_n, r.msg_n, r.rs_n, r.ae_n,
                r.ae_share_n * 100.0, r.ae_share_b * 100.0
            ));
        }
        md.push_str("\n(ae_share_n = Δae_n / Δ(gossip+msg+rs+ae)_n; differencing cumulative counters, window = the gap between two sample rows; any counter decreasing = a relay restart boundary, that window is skipped)\n");
    }
}

/// Produce run_dir/discovery.md (spec §5): table 1 seven-stage mapping accounting,
/// table 2 stage distribution, table 3 four-layer count timeline, table 4 relay-graph
/// component timeline, table 5 relay-view network formation timeline (W6, M3.6.2).
/// Returns the written path.
pub fn write_discovery_md(
    run_dir: &std::path::Path,
    relay_peer_ids: &[String],
) -> std::io::Result<std::path::PathBuf> {
    let d = load(run_dir, relay_peer_ids);
    let mut md = String::new();
    md.push_str("# Discovery Analysis (M3.6.1)\n\n");
    md.push_str("## Table 1 seven-stage mapping accounting\n\n");
    md.push_str("| Stage | Name | Data source | Accounting |\n|---|---|---|---|\n");
    md.push_str("| 1+2 | dial+quic | W1 conn_established.established_in_ms (bootstrap origin) | Stages 1+2 merged: dial→established including the QUIC handshake (api-verification.md ruling R2) |\n");
    md.push_str("| 3 | identify | W2 identify_done.since_conn_ms | connection→identify done |\n");
    md.push_str("| 4/5 | kad_query | W3 kad_step.dur_ms (last=true) | Stages 4/5 degraded accounting: no phase split, dur_ms covers the whole query (ruling R1) |\n");
    md.push_str("| 6 | peer_dial | W1 conn_established.established_in_ms (non-bootstrap origin) | |\n");
    md.push_str("| 7 | app_ready | — | Existing M3.6.0 metric, not in this table |\n");

    md.push_str("\n## Table 2 stage duration distribution\n\n");
    md.push_str("| stage | n | p50_ms | p99_ms |\n|---|---|---|---|\n");
    for s in stage_stats(&d) {
        md.push_str(&format!("| {} | {} | {:.1} | {:.1} |\n", s.stage, s.n, s.p50_ms, s.p99_ms));
    }

    md.push_str("\n## Table 3 four-layer count timeline (10s window)\n\n");
    md.push_str("| window_ms | discovered(kad_table peak) | dial_attempts | established(outgoing) |\n|---|---|---|---|\n");
    for w in four_layer_timeline(&d, 10_000) {
        md.push_str(&format!(
            "| {}-{} | {} | {} | {} |\n",
            w.window_ms.0, w.window_ms.1, w.discovered, w.dial_attempts, w.established
        ));
    }

    md.push_str("\n## Table 4 relay-graph connected component timeline (10s window)\n\n");
    md.push_str("| window_ms | components |\n|---|---|\n");
    for w in four_layer_timeline(&d, 10_000) {
        md.push_str(&format!("| {}-{} | {} |\n", w.window_ms.0, w.window_ms.1, w.components));
    }

    // Table 5 (W6, M3.6.2): relay-view network formation — kad_record first arrival /
    // new-record cumulative + relay_hs kind counts. ts is the absolute mono_ns value
    // (relatively comparable within a run).
    let kad_rows = relay_kad_first_seen(&d);
    if !kad_rows.is_empty() {
        let hs = relay_hs_counts(&d);
        md.push_str("\n## Table 5 relay-view network formation timeline (W6)\n\n");
        md.push_str("| relay | first_kad_record_ts | first_new_record_ts | new_records | hs_identify | hs_handshake |\n|---|---|---|---|---|---|\n");
        for (relay, first, first_new, n) in &kad_rows {
            let (idn, hsk) = hs.get(relay).copied().unwrap_or((0, 0));
            md.push_str(&format!(
                "| {} | {} | {} | {} | {} | {} |\n",
                relay, first, first_new, n, idn, hsk
            ));
        }
    }

    if !d.discovered.is_empty() {
        let last = d.discovered.iter().max_by_key(|(ts, _)| *ts);
        if let Some((_, count)) = last {
            md.push_str(&format!(
                "\nclient-side discovered count (events.jsonl cross-validation axis, final value): {}\n",
                count
            ));
        }
    }

    // Table 6/7 (M3.6.2 Part B pipeline): mesh size + intake four-source ratios.
    push_propagation_md(&d, &mut md);

    let path = run_dir.join("discovery.md");
    std::fs::write(&path, md)?;
    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data_fixture() -> DiscoveryData {
        DiscoveryData {
            established: vec![
                ("w1".into(), 1_000, 800, true),   // 800ms (bootstrap dial)
                ("w2".into(), 2_000, 900, true),
                ("w3".into(), 3_000, 50, true),    // peer dial
            ],
            identify: vec![("w1".into(), 1_050, 45, None)],
            kad_steps: vec![
                ("w1".into(), 1_100, 822, false),
                ("w1".into(), 1_500, 1600, true),  // last step → enters the distribution
                ("w2".into(), 2_500, 700, true),
            ],
            dials: vec![
                ("w1".into(), 900, "bootstrap".into()),
                ("w2".into(), 1_900, "bootstrap".into()),
                ("w3".into(), 2_950, "peer".into()),
            ],
            kad_tables: vec![("relay-0".into(), 1_000, 97), ("relay-1".into(), 1_000, 42)],
            conn_peers: vec![
                ("relay-0".into(), 1_000, vec!["r1".into(), "r2".into(), "c0".into()]),
                ("relay-1".into(), 1_000, vec!["r0".into()]),
                ("relay-2".into(), 1_000, vec!["r0".into()]),
            ],
            relay_peer_ids: vec!["r0".into(), "r1".into(), "r2".into()],
            discovered: vec![],
            kad_records: vec![],
            relay_hs: vec![],
            mesh_rows: vec![],
            intake_rows: vec![],
        }
    }

    #[test]
    fn relay_edges_uses_latest_row_per_relay() {
        // Disconnections must be visible at the component layer (final review Issue 1):
        // if all historical rows with ts<=at_ts were aggregated, old edges would never
        // disappear and components would only decrease — the victim phase of the D3 churn
        // axis would be systematically flattened to 1. Take only each relay's latest
        // snapshot row.
        let mut d = data_fixture();
        d.conn_peers = vec![
            ("relay-0".into(), 100, vec!["r1".into()]),
            ("relay-1".into(), 100, vec!["r0".into()]),
            // t=200: neither side's latest row still contains the other (victim downtime)
            ("relay-0".into(), 200, vec![]),
            ("relay-1".into(), 200, vec![]),
            ("relay-2".into(), 100, vec![]),
        ];
        assert_eq!(
            connected_components(&d.relay_peer_ids, &relay_edges(&d, 150)),
            2,
            "t=150 both sides still point at each other (r0-r1 connected, r2 isolated)"
        );
        assert_eq!(
            connected_components(&d.relay_peer_ids, &relay_edges(&d, 250)),
            3,
            "t=250 neither side's latest row contains the other anymore — the edge must vanish and components rise"
        );
    }

    #[test]
    fn components_union_find() {
        let nodes = vec!["a".to_string(), "b".into(), "c".into(), "d".into()];
        assert_eq!(connected_components(&nodes, &[("a".into(), "b".into())]), 3);
        assert_eq!(connected_components(&nodes, &[
            ("a".into(), "b".into()), ("b".into(), "c".into())]), 2);
        assert_eq!(connected_components(&nodes, &[]), 4);
    }

    #[test]
    fn relay_kad_first_seen_per_relay_firsts_and_hs_counts() {
        // Table 5 aggregation (W6): each relay's kad_record first arrival (any/new) and
        // relay_hs kind counts. is_new=false updates do not change first_new.
        let mut d = data_fixture();
        d.kad_records = vec![
            ("relay-0".into(), 500, "p1".into(), false, 3),
            ("relay-0".into(), 700, "p2".into(), true, 4),
            ("relay-1".into(), 900, "p3".into(), true, 2),
            ("relay-1".into(), 1_100, "p4".into(), true, 2),
        ];
        d.relay_hs = vec![
            ("relay-0".into(), 600, "c0".into(), "identify".into()),
            ("relay-0".into(), 800, "c0".into(), "handshake".into()),
            ("relay-0".into(), 850, "c1".into(), "identify".into()),
            ("relay-1".into(), 950, "c2".into(), "handshake".into()),
        ];
        let rows = relay_kad_first_seen(&d);
        assert_eq!(rows.len(), 2, "one row per relay, sorted by label");
        assert_eq!(rows[0], ("relay-0".to_string(), 500, 700, 1));
        assert_eq!(rows[1], ("relay-1".to_string(), 900, 900, 2));
        let hs = relay_hs_counts(&d);
        assert_eq!(hs.get("relay-0").map(|r| (r.0, r.1)), Some((2, 1)), "identify x2, handshake x1");
        assert_eq!(hs.get("relay-1").map(|r| (r.0, r.1)), Some((0, 1)));
    }

    #[test]
    fn propagation_tables_from_fixture() {
        // Table 6/7 (M3.6.2 Part B pipeline): mesh rows → table 6 timeline; adjacent
        // differencing of cumulative intake rows → ae_share. Δae_n=1, Δtotal=4 → 25%.
        let mut d = data_fixture();
        d.mesh_rows = vec![
            ("relay-0".into(), 500, vec![("ab12cd34".to_string(), 3)]),
            ("relay-0".into(), 1_000, vec![("ab12cd34".to_string(), 6), ("9f8e7d6c".to_string(), 0)]),
        ];
        d.intake_rows = vec![
            // Single-row relay-1: no baseline to difference against, must be excluded.
            ("relay-1".into(), 400, IntakeSample { gossip_n: 5, msg_n: 0, rs_n: 0, ae_n: 0, gossip_b: 500, msg_b: 0, rs_b: 0, ae_b: 0 }),
            ("relay-0".into(), 500, IntakeSample { gossip_n: 10, msg_n: 2, rs_n: 1, ae_n: 1, gossip_b: 1_000, msg_b: 200, rs_b: 100, ae_b: 50 }),
            ("relay-0".into(), 1_000, IntakeSample { gossip_n: 13, msg_n: 2, rs_n: 1, ae_n: 2, gossip_b: 1_200, msg_b: 200, rs_b: 100, ae_b: 150 }),
        ];
        let shares = intake_share_timeline(&d);
        assert_eq!(shares.len(), 1, "only relay-0 has a diffable adjacent pair of rows");
        let r = &shares[0];
        assert_eq!(r.relay, "relay-0");
        assert_eq!((r.gossip_n, r.msg_n, r.rs_n, r.ae_n), (3, 0, 0, 1));
        assert!((r.ae_share_n - 0.25).abs() < 1e-9, "Δae_n=1 / Δtotal_n=4 → 25%, got {}", r.ae_share_n);
        // Δae_b=100 / Δb_total=300 ≈ 0.3333
        assert!((r.ae_share_b - 100.0 / 300.0).abs() < 1e-9, "got {}", r.ae_share_b);

        // Rendering: table 6 two rows (one per mesh line), table 7 ratio rows.
        let mut md = String::new();
        push_propagation_md(&d, &mut md);
        assert!(md.contains("Table 6"), "missing Table 6: {md}");
        assert!(md.contains("| 500 |"), "Table 6 must contain the ts=500 row: {md}");
        assert!(md.contains("| 1000 |"), "Table 6 must contain the ts=1000 row: {md}");
        assert!(md.contains("25.0%"), "Table 7 must contain ae_share=25.0%: {md}");
        assert!(md.contains("33.3%"), "Table 7 must contain ae_share_b≈33.3%: {md}");
    }

    #[test]
    fn intake_share_skips_restart_reset_windows() {
        // Regression (measured panic in s4_churn): after a relay restarts, counters reset
        // to zero and are written back into the same relay.stderr — the same-label series
        // is not monotonic. Windows where any counter decreases must be skipped (no share
        // row emitted, no underflow); the complete sample pair after the restart differences
        // normally.
        let mut d = data_fixture();
        d.intake_rows = vec![
            ("relay-0".into(), 500, IntakeSample { gossip_n: 100, msg_n: 10, rs_n: 5, ae_n: 2, gossip_b: 9_000, msg_b: 1_000, rs_b: 500, ae_b: 200 }),
            // Restart: counters reset to zero (gossip_n 100 → 3)
            ("relay-0".into(), 1_000, IntakeSample { gossip_n: 3, msg_n: 0, rs_n: 0, ae_n: 0, gossip_b: 300, msg_b: 0, rs_b: 0, ae_b: 0 }),
            ("relay-0".into(), 1_500, IntakeSample { gossip_n: 5, msg_n: 1, rs_n: 0, ae_n: 1, gossip_b: 500, msg_b: 100, rs_b: 0, ae_b: 100 }),
        ];
        let shares = intake_share_timeline(&d);
        assert_eq!(shares.len(), 1, "the restart-boundary window is skipped; the post-restart sample pair differences normally");
        assert_eq!((shares[0].gossip_n, shares[0].ae_n), (2, 1));
    }

    #[test]
    fn load_parses_intake_row() {
        // W7b (M3.6.2): relay.stderr's cumulative intake snapshot line → intake_rows.
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(tmp.path().join("relay-0")).unwrap();
        std::fs::write(tmp.path().join("relay-0/relay.stderr"),
            "INFO ocn_metrics: {\"t\":\"intake\",\"ts_ns\":9,\"gossip_n\":3,\"msg_n\":5,\"rs_n\":7,\"ae_n\":1,\"gossip_b\":300,\"msg_b\":500,\"rs_b\":700,\"ae_b\":100}\n").unwrap();
        let d = load(tmp.path(), &[]);
        assert_eq!(d.intake_rows.len(), 1);
        let (relay, ts, s) = &d.intake_rows[0];
        assert_eq!(relay, "relay-0");
        assert_eq!(*ts, 9);
        assert_eq!((s.gossip_n, s.ae_n, s.ae_b), (3, 1, 100));
    }

    #[test]
    fn mesh_timeline_from_fixture() {
        // Table 6 aggregation (W7a): mesh rows → (ts, [(route prefix, member count)])
        // timeline, ascending by ts (rows from multiple relays at the same ts stay side by
        // side).
        let mut d = data_fixture();
        d.mesh_rows = vec![
            ("relay-1".into(), 900, vec![("ab12cd34".to_string(), 4)]),
            ("relay-0".into(), 500, vec![("ab12cd34".to_string(), 2), ("9f8e7d6c".to_string(), 0)]),
            ("relay-0".into(), 900, vec![("ab12cd34".to_string(), 3)]),
        ];
        let timeline = mesh_timeline(&d);
        assert_eq!(timeline.len(), 3, "one timeline entry per mesh line, ascending by ts");
        assert_eq!(timeline[0], (500, vec![("ab12cd34".to_string(), 2), ("9f8e7d6c".to_string(), 0)]));
        assert_eq!(timeline[1].0, 900, "relay-0/relay-1 rows at the same ts are adjacent (stably ordered by relay label)");
        assert_eq!(timeline[2].0, 900);
    }

    #[test]
    fn relay_only_edges_ignore_clients() {
        // conn_peers contains client c0 — edge aggregation must keep only relay↔relay.
        let d = data_fixture();
        let edges = relay_edges(&d, 1_000);
        assert_eq!(edges, vec![
            ("r0".to_string(), "r1".to_string()),
            ("r0".to_string(), "r2".to_string()),
        ]);
    }

    #[test]
    fn four_layer_shows_discovery_vs_established_gap() {
        // Review Focus #1: discovery 97 vs established 2 must appear in the same window with different numbers.
        let d = data_fixture();
        let tl = four_layer_timeline(&d, 10_000);
        assert_eq!(tl.len(), 1);
        assert_eq!(tl[0].discovered, 97);      // kad_table total peak
        assert_eq!(tl[0].dial_attempts, 3);
        assert_eq!(tl[0].established, 3);
        assert_eq!(tl[0].components, 1);       // r0-r1, r0-r2 fully connected
    }

    #[test]
    fn stage_stats_cover_seven_segment_mapping() {
        let stats = stage_stats(&data_fixture());
        let names: Vec<_> = stats.iter().map(|s| s.stage).collect();
        assert!(names.contains(&"dial+quic"));   // stages 1+2 merged (ruling R2)
        assert!(names.contains(&"identify"));    // stage 3
        assert!(names.contains(&"kad_query"));   // stages 4/5 (degraded accounting, ruling R1)
        assert!(names.contains(&"peer_dial"));   // stage 6
        let dq = stats.iter().find(|s| s.stage == "dial+quic").unwrap();
        assert_eq!(dq.n, 2);                     // 800/900 enter the distribution
        // Linear interpolation (same accounting as summarize): p50 at n=2 = 800+(900-800)*0.5.
        assert_eq!(dq.p50_ms, 850.0);
    }

    #[test]
    fn four_layer_realistic_mono_ts_terminates() {
        // Regression (measured hang root cause in the T10 e2e): ts_ns is
        // CLOCK_MONOTONIC_RAW — nanoseconds since boot, magnitude ~1e14. The window scan
        // must start at the aligned window boundary of the first event; stepping from 0
        // in 10s increments means ~1e10 iterations (each a linear scan) = hang.
        // The fixture's small ts values (1e3) masked this.
        let base = 100_000_000_000_000u64; // ≈1.16 days since boot
        let mut d = data_fixture();
        d.established = vec![("w1".into(), base + 1_000, 800, true)];
        d.dials = vec![("w1".into(), base + 900, "bootstrap".into())];
        d.kad_tables = vec![("relay-0".into(), base + 1_000, 5)];
        d.conn_peers = vec![("relay-0".into(), base + 1_000, vec!["r1".into()])];
        let tl = four_layer_timeline(&d, 10_000);
        assert_eq!(tl.len(), 1, "single window covering all events");
        assert_eq!(tl[0].dial_attempts, 1);
        assert_eq!(tl[0].discovered, 5);
    }

    #[test]
    fn four_layer_window_unit_is_milliseconds() {
        // Regression (root cause #2 of the tier50 campaign's measured 3h+ hang): the
        // window_ms parameter is in milliseconds while ts_ns is nanoseconds — the function
        // must multiply by 1e6. Bug shape: 10_000 was treated as a 10µs window step, and
        // 729s of data was split into 73 million windows. Two events 15ms apart must share
        // a 10s window (in the bug shape they would be split into ~1500 windows).
        let mut d = data_fixture();
        d.dials = vec![
            ("w1".into(), 100_000_000_000, "bootstrap".into()),
            ("w2".into(), 100_000_015_000, "bootstrap".into()), // +15ms
        ];
        d.established = vec![];
        d.kad_tables = vec![];
        d.conn_peers = vec![];
        let tl = four_layer_timeline(&d, 10_000);
        assert_eq!(tl.len(), 1, "15ms apart must share one 10s window");
    }

    #[test]
    fn load_parses_fixture_dir() {
        // Synthetic run directory: worker-*.stderr + relay-i/relay.stderr + events.jsonl.
        let tmp = tempfile::tempdir().unwrap();
        // Note: `\`-continuation cannot be used inside literals (it eats the newline before
        // \n and joins the two lines into one).
        std::fs::write(tmp.path().join("worker-a.stderr"), concat!(
            "INFO ocn_metrics: {\"t\":\"dial\",\"ts_ns\":1,\"peer\":\"p\",\"origin\":\"bootstrap\"}\n",
            "INFO ocn_metrics: {\"t\":\"conn_established\",\"ts_ns\":2,\"peer\":\"p\",\"established_in_ms\":10,\"outgoing\":true}\n")).unwrap();
        std::fs::create_dir_all(tmp.path().join("relay-0")).unwrap();
        std::fs::write(tmp.path().join("relay-0/relay.stderr"),
            "INFO ocn_metrics: {\"t\":\"kad_table\",\"ts_ns\":3,\"total\":5,\"buckets\":[5]}\n").unwrap();
        std::fs::write(tmp.path().join("events.jsonl"),
            "{\"kind\":\"discovered\",\"ts_ns\":4,\"relay\":\"7\"}\n").unwrap();
        let d = load(tmp.path(), &[]);
        assert_eq!(d.dials.len(), 1);
        assert_eq!(d.established.len(), 1);
        assert_eq!(d.kad_tables.len(), 1);
        assert_eq!(d.discovered, vec![(4, 7)]);
    }
}
