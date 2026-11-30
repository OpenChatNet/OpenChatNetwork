//! Parsing of stderr instrumentation lines (docs/12 §1 collect).
//! Key constraint (Review Focus #1): the relay's tracing fmt prefixes lines
//! (`2026-11-14T.. INFO ocn_metrics: {...}`); parsing starts at the first `{"t":`.

#[derive(Debug, serde::Deserialize, PartialEq)]
#[serde(tag = "t")]
pub enum MetricEvent {
    #[serde(rename = "sched_metrics")]
    SchedMetrics {
        active: usize,
        pending: usize,
        ok: u64,
        fail: u64,
        gaps: u64,
        #[serde(default)]
        recovery: u64,
        rejected: u64,
    },
    #[serde(rename = "batch_write")]
    BatchWrite { batches: u64, msgs: u64, max_ms: u64, total_ms: u64 },
    #[serde(rename = "rs_page")]
    RsPage { ms: u64 },
    // —— M3.6.1 discovery path instrumentation (spec §3.2 W1-W5; the line schema
    //     is fixed here, the production-side emitter aligns verbatim) ——
    /// W1 (client): dial initiated (origin = bootstrap | redial).
    #[serde(rename = "dial")]
    Dial { ts_ns: u64, peer: String, origin: String },
    /// W1 (client): connection established — established_in = dial→established
    /// (including the QUIC handshake), merged accounting (api-verification.md ruling R2).
    #[serde(rename = "conn_established")]
    ConnEstablished { ts_ns: u64, peer: String, established_in_ms: u64, outgoing: bool },
    /// W1 (client): connection failed.
    #[serde(rename = "conn_failed")]
    ConnFailed { ts_ns: u64, peer: String, error: String },
    /// W2 (client): identify done/failed. Protocol set summary = protocol count + the /ocn protocol bit.
    #[serde(rename = "identify_done")]
    IdentifyDone { ts_ns: u64, peer: String, since_conn_ms: u64, protocols: usize, relay_proto: bool, #[serde(default)] error: Option<String> },
    /// W3 (client): kad query progress — degraded accounting (ruling R1): no phase
    /// split, dur_ms covers the whole query; queuing is inferred indirectly from
    /// pend changing across steps.
    #[serde(rename = "kad_step")]
    KadStep { ts_ns: u64, query: String, step: usize, last: bool, req: u32, succ: u32, fail: u32, pend: u32, dur_ms: u64 },
    /// W4 (relay): periodic kad routing table line — per non-empty bucket occupancy + total size.
    #[serde(rename = "kad_table")]
    KadTable { ts_ns: u64, total: usize, buckets: Vec<usize> },
    /// W5 (relay): periodic line of connected peers (source of topology edges).
    #[serde(rename = "conn_peers")]
    ConnPeers { ts_ns: u64, peers: Vec<String> },
    // —— M3.6.2 W6 (network formation events from the relay's perspective, spec §3 Task 5;
    //     the line schema is fixed here) ——
    /// W6 (relay): kad record write (kad::Event::RoutingUpdated) — is_new distinguishes
    /// a new record from an addr refresh; bucket = ilog2 of the distance (k-bucket index).
    #[serde(rename = "kad_record")]
    KadRecord { ts_ns: u64, peer: String, is_new: bool, bucket: u32 },
    /// W6 (relay): application-layer network formation event — kind = identify | handshake (arrival time).
    #[serde(rename = "relay_hs")]
    RelayHs { ts_ns: u64, peer: String, kind: String },
    /// W7a (relay): periodic mesh size line — route prefix (hex8) → mesh member count
    /// (direct observation of churn rebuild cost, table 6).
    #[serde(rename = "mesh")]
    Mesh { ts_ns: u64, routes: Vec<MeshRoute> },
    /// W7b (relay): cumulative snapshot of the four intake sources — n=message count /
    /// b=bytes (rates computed by differencing adjacent lines, table 7).
    #[serde(rename = "intake")]
    Intake {
        ts_ns: u64,
        gossip_n: u64,
        msg_n: u64,
        rs_n: u64,
        ae_n: u64,
        gossip_b: u64,
        msg_b: u64,
        rs_b: u64,
        ae_b: u64,
    },
}

/// Route entry of a W7a mesh line. The line schema is frozen as an array of
/// `{"r","peers"}` objects — serde tuple only parses array shapes, hence the struct
/// carrier; the aggregation side converts it to `(String, usize)`.
#[derive(Debug, serde::Deserialize, PartialEq, Clone)]
pub struct MeshRoute {
    #[serde(rename = "r")]
    pub r: String,
    pub peers: usize,
}

/// Locate the first `{"t":` substring and deserialize from there to end of line;
/// failure or missing substring → None.
/// Deliberately not using deny_unknown_fields: the formatter's field set is a superset
/// (peers_active etc.), and extra fields must be ignored rather than error out.
pub fn parse_metrics_line(line: &str) -> Option<MetricEvent> {
    let start = line.find("{\"t\":")?;
    serde_json::from_str(&line[start..]).ok()
}

/// Read the stderr file line by line and collect all metric events (non-metric lines
/// are ignored; returns empty if the file cannot be opened).
pub fn parse_stderr_file(path: &std::path::Path) -> Vec<MetricEvent> {
    use std::io::BufRead;
    let Ok(file) = std::fs::File::open(path) else { return Vec::new() };
    std::io::BufReader::new(file)
        .lines()
        .map_while(Result::ok)
        .filter_map(|line| parse_metrics_line(&line))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_with_tracing_prefix() {
        let raw = "2026-11-14T10:00:00.123456Z  INFO ocn_metrics: {\"t\":\"sched_metrics\",\"active\":1,\"pending\":2,\"ok\":4,\"fail\":5,\"recovery\":6,\"gaps\":7,\"rejected\":10}";
        assert_eq!(parse_metrics_line(raw),
            Some(MetricEvent::SchedMetrics { active: 1, pending: 2, ok: 4, fail: 5, gaps: 7, recovery: 6, rejected: 10 }));
    }

    #[test]
    fn parses_bare_json_line() {
        assert_eq!(parse_metrics_line("{\"t\":\"rs_page\",\"ms\":250}"),
            Some(MetricEvent::RsPage { ms: 250 }));
    }

    #[test]
    fn ignores_non_metrics_lines() {
        assert_eq!(parse_metrics_line("some ordinary tracing line"), None);
        assert_eq!(parse_metrics_line(""), None);
    }

    #[test]
    fn parses_discovery_client_lines() {
        let dial = "2026-11-15T10:00:00.1Z  INFO ocn_metrics: {\"t\":\"dial\",\"ts_ns\":123,\"peer\":\"12D3KooW\",\"origin\":\"bootstrap\"}";
        assert_eq!(parse_metrics_line(dial),
            Some(MetricEvent::Dial { ts_ns: 123, peer: "12D3KooW".into(), origin: "bootstrap".into() }));
        let est = "{\"t\":\"conn_established\",\"ts_ns\":456,\"peer\":\"12D3KooW\",\"established_in_ms\":812,\"outgoing\":true}";
        assert_eq!(parse_metrics_line(est),
            Some(MetricEvent::ConnEstablished { ts_ns: 456, peer: "12D3KooW".into(), established_in_ms: 812, outgoing: true }));
        let fail = "{\"t\":\"conn_failed\",\"ts_ns\":789,\"peer\":\"12D3KooW\",\"error\":\"DialFailure\"}";
        assert_eq!(parse_metrics_line(fail),
            Some(MetricEvent::ConnFailed { ts_ns: 789, peer: "12D3KooW".into(), error: "DialFailure".into() }));
        let idn = "{\"t\":\"identify_done\",\"ts_ns\":1000,\"peer\":\"12D3KooW\",\"since_conn_ms\":45,\"protocols\":7,\"relay_proto\":true}";
        assert_eq!(parse_metrics_line(idn),
            Some(MetricEvent::IdentifyDone { ts_ns: 1000, peer: "12D3KooW".into(), since_conn_ms: 45, protocols: 7, relay_proto: true, error: None }));
        let kad = "{\"t\":\"kad_step\",\"ts_ns\":2000,\"query\":\"17\",\"step\":2,\"last\":false,\"req\":6,\"succ\":4,\"fail\":1,\"pend\":1,\"dur_ms\":822}";
        assert_eq!(parse_metrics_line(kad),
            Some(MetricEvent::KadStep { ts_ns: 2000, query: "17".into(), step: 2, last: false, req: 6, succ: 4, fail: 1, pend: 1, dur_ms: 822 }));
    }

    #[test]
    fn parses_discovery_relay_lines() {
        let table = "{\"t\":\"kad_table\",\"ts_ns\":3000,\"total\":84,\"buckets\":[3,7,20]}";
        assert_eq!(parse_metrics_line(table),
            Some(MetricEvent::KadTable { ts_ns: 3000, total: 84, buckets: vec![3, 7, 20] }));
        let peers = "{\"t\":\"conn_peers\",\"ts_ns\":4000,\"peers\":[\"12D3A\",\"12D3B\"]}";
        assert_eq!(parse_metrics_line(peers),
            Some(MetricEvent::ConnPeers { ts_ns: 4000, peers: vec!["12D3A".into(), "12D3B".into()] }));
    }

    #[test]
    fn kad_record_parses() {
        // W6 (M3.6.2): relay-side kad record event line (RoutingUpdated).
        let e = parse_metrics_line("{\"t\":\"kad_record\",\"ts_ns\":7,\"peer\":\"12D3A\",\"is_new\":true,\"bucket\":2}").unwrap();
        assert!(matches!(e, MetricEvent::KadRecord { ts_ns: 7, ref peer, is_new: true, bucket: 2 } if peer == "12D3A"));
    }

    #[test]
    fn intake_parses_all_eight_counters() {
        // W7b (M3.6.2): cumulative snapshot line of the four intake sources (n=message count / b=bytes).
        let line = "{\"t\":\"intake\",\"ts_ns\":12,\"gossip_n\":3,\"msg_n\":5,\"rs_n\":7,\"ae_n\":1,\"gossip_b\":300,\"msg_b\":500,\"rs_b\":700,\"ae_b\":100}";
        let e = parse_metrics_line(line).unwrap();
        assert!(matches!(e, MetricEvent::Intake { ts_ns: 12, gossip_n: 3, msg_n: 5, rs_n: 7, ae_n: 1, gossip_b: 300, msg_b: 500, rs_b: 700, ae_b: 100 }));
    }

    #[test]
    fn mesh_parses_route_objects() {
        // W7a (M3.6.2): periodic mesh size line — route prefix hex8 → mesh member count.
        let e = parse_metrics_line(
            "{\"t\":\"mesh\",\"ts_ns\":10,\"routes\":[{\"r\":\"ab12cd34\",\"peers\":3},{\"r\":\"9f8e7d6c\",\"peers\":0}]}",
        ).unwrap();
        assert!(matches!(e, MetricEvent::Mesh { ts_ns: 10, ref routes }
            if routes.len() == 2 && routes[0].r == "ab12cd34" && routes[0].peers == 3
               && routes[1].peers == 0));
        let empty = parse_metrics_line("{\"t\":\"mesh\",\"ts_ns\":11,\"routes\":[]}").unwrap();
        assert!(matches!(empty, MetricEvent::Mesh { ts_ns: 11, ref routes } if routes.is_empty()));
    }

    #[test]
    fn relay_hs_parses_both_kinds() {
        let idn = parse_metrics_line("{\"t\":\"relay_hs\",\"ts_ns\":8,\"peer\":\"12D3B\",\"kind\":\"identify\"}").unwrap();
        assert!(matches!(idn, MetricEvent::RelayHs { ts_ns: 8, ref peer, ref kind } if peer == "12D3B" && kind == "identify"));
        let hs = parse_metrics_line("{\"t\":\"relay_hs\",\"ts_ns\":9,\"peer\":\"12D3B\",\"kind\":\"handshake\"}").unwrap();
        assert!(matches!(hs, MetricEvent::RelayHs { ref kind, .. } if kind == "handshake"));
    }

    #[test]
    fn conn_peers_tolerates_unknown_fields_and_big_lines() {
        // Review Focus #4: formatter/future fields are a superset; tier100 lines are long (~100 ids).
        let ids: Vec<String> = (0..100).map(|i| format!("12D3KooW{i}")).collect();
        let line = format!("INFO ocn_metrics: {{\"t\":\"conn_peers\",\"ts_ns\":9,\"extra\":true,\"peers\":[{}]}}",
            ids.iter().map(|p| format!("\"{p}\"")).collect::<Vec<_>>().join(","));
        assert!(matches!(parse_metrics_line(&line), Some(MetricEvent::ConnPeers { peers, .. }) if peers.len() == 100));
    }

    #[test]
    fn identify_done_error_variant() {
        let line = "{\"t\":\"identify_done\",\"ts_ns\":5,\"peer\":\"12D3KooW\",\"since_conn_ms\":0,\"protocols\":0,\"relay_proto\":false,\"error\":\"StreamTimeout\"}";
        assert!(matches!(parse_metrics_line(line),
            Some(MetricEvent::IdentifyDone { error: Some(e), .. }) if e == "StreamTimeout"));
    }

    #[test]
    fn round_trips_scheduler_formatter_output() {
        // Cross-check against the Task 6 ocn-relay formatter: a hand-crafted minimal
        // sched_metrics line must be accepted by this parser (schema drift fails here).
        let line = "{\"t\":\"sched_metrics\",\"active\":0,\"pending\":0,\"ok\":0,\"fail\":0,\"gaps\":0,\"rejected\":0}";
        assert!(matches!(parse_metrics_line(line), Some(MetricEvent::SchedMetrics { .. })));
    }
}
