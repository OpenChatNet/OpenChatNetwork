//! M3.6.1 发现路径分析（spec §4/§5）：把 W1-W5 插桩行还原为
//! 七段耗时分布、四层计数时间线与 relay 图连通分量。
//! 口径注明：段1+2 合并（api-verification.md 裁决 R2）、段4/5 降级
//! （裁决 R1——无分相，dur_ms 为查询全程）。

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

/// W7a：route 前缀 hex8 → mesh 成员数（一条 mesh 行的 routes 快照）。
pub type MeshPeers = Vec<(String, usize)>;

/// run 目录内全部发现路径事件的内存视图（worker 标签 + 事件字段元组）。
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DiscoveryData {
    /// (worker, ts_ns, established_in_ms, outgoing)——段1+2/段6 的耗时来源。
    pub established: Vec<(String, u64, u64, bool)>,
    /// (worker, ts_ns, since_conn_ms, error)——段3 identify。
    pub identify: Vec<(String, u64, u64, Option<String>)>,
    /// (worker, ts_ns, dur_ms, last)——段4/5（last=true 才计入分布）。
    pub kad_steps: Vec<(String, u64, u64, bool)>,
    /// (worker, ts_ns, origin)——origin ∈ bootstrap|redial（生产侧仅此二者）。
    pub dials: Vec<(String, u64, String)>,
    /// (relay, ts_ns, total)——W4 kad 路由表行。
    pub kad_tables: Vec<(String, u64, usize)>,
    /// (relay, ts_ns, peers)——W5 已连 peer 列表（拓扑边来源）。
    pub conn_peers: Vec<(String, u64, Vec<String>)>,
    /// orchestrator 传入的 relay PeerId 集（relay-N → 第 N 个）。
    pub relay_peer_ids: Vec<String>,
    /// events.jsonl kind=discovered 行（ts, count）——client 侧发现数
    /// 交叉验证轴（对 W4 kad_table total）。
    pub discovered: Vec<(u64, usize)>,
    /// W6（M3.6.2）：(relay, ts_ns, peer, is_new, bucket)——kad 记录写入事件。
    pub kad_records: Vec<(String, u64, String, bool, u32)>,
    /// W6（M3.6.2）：(relay, ts_ns, peer, kind)——identify|handshake 到达。
    pub relay_hs: Vec<(String, u64, String, String)>,
    /// W7a（M3.6.2）：(relay, ts_ns, [(route 前缀 hex8, mesh 成员数)])——
    /// mesh 规模周期行。
    pub mesh_rows: Vec<(String, u64, MeshPeers)>,
    /// W7b（M3.6.2）：(relay, ts_ns, 八计数快照)——intake 四源累计行
    /// （表7 的差分原料）。
    pub intake_rows: Vec<(String, u64, IntakeSample)>,
}

/// W7b：一条 intake 行的八计数快照（n=条数 / b=字节）。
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

/// 读入 run 目录：worker-*.stderr（W1-W3）、relay-*/relay.stderr（W4/W5）、
/// events.jsonl（client 侧 discovered 行）。缺失文件静默跳过——分析不因
/// 产物缺失而失败（体积纪律下原始行可能已删）。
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
            // 目录名 = relay 标签（orchestrator 落盘约定 relay-N/relay.stderr）。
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
    // events.jsonl：client 侧 discovered 计数行（emit 的 relay 字段承载
    // 计数字符串——worker.rs 既有约定，非 peer id）。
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

/// 与 report.rs summarize 同口径的线性插值分位数（私有 fn 不能跨模块用，
/// 此处复制实现——两处口径必须一致，改动需同步）。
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

/// 段耗时分布：段1+2 合并（dial→established 含 QUIC 握手，裁决 R2；
/// 仅 bootstrap origin 的 established_in）；段3 identify（since_conn_ms）；
/// 段4/5 kad_query（降级口径，裁决 R1——last step 的全程 dur_ms）；
/// 段6 peer_dial（非 bootstrap origin 的 established_in）。
/// 段2/5 无独立数据（合并/降级），七段映射为四行。n=0 段也输出。
pub fn stage_stats(d: &DiscoveryData) -> Vec<StageStat> {
    // dial→established 配对：同 worker 内 ts ≤ established.ts 的最近 dial，
    // 其 origin 决定该 established_in 归段1+2 还是段6。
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

/// relay 标签 → relay_peer_ids 下标（relay-0 → 第 0 个）。
fn relay_index(label: &str, relay_peer_ids: &[String]) -> Option<usize> {
    let idx: usize = label.strip_prefix("relay-")?.parse().ok()?;
    relay_peer_ids.get(idx).map(|_| idx)
}

/// at_ts 时刻的 relay↔relay 边集：各 relay 取 ts ≤ at_ts 的**最新** conn_peers
/// 行（快照语义——旧行的边必须能被后续行撤销，否则断连不可见、分量只降不升，
/// 见 relay_edges_uses_latest_row_per_relay），边 = (自身 PeerId, peer) 且两端
/// 都在 relay_peer_ids 内（client 连接不计入），端点排序后去重。
pub fn relay_edges(d: &DiscoveryData, at_ts: u64) -> Vec<(String, String)> {
    // 每 relay 标签保留 ts ≤ at_ts 的最大 ts 行（同 ts 取任一——W5 周期行无同刻双行）。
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

/// union-find find（路径追踪到根；无路径压缩——节点数 ≤ tier，量级无关）。
fn uf_find<'a>(parent: &mut std::collections::HashMap<&'a str, &'a str>, x: &'a str) -> &'a str {
    let mut cur = x;
    while parent[cur] != cur {
        cur = parent[cur];
    }
    cur
}

/// union-find 连通分量计数（含孤立节点）。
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

/// 四层计数时间线：窗口 [t, t+window) 内——发现层 = 窗内各 relay
/// kad_table total 的最大值（发现≠建连的呈现轴）；行动层 = dial 行数；
/// 连接层 = established 行数（仅 outgoing）；拓扑层 = 窗末快照的
/// relay 图连通分量。空窗不输出。
pub fn four_layer_timeline(d: &DiscoveryData, window_ms: u64) -> Vec<FourLayer> {
    let mut all_ts: Vec<u64> = Vec::new();
    all_ts.extend(d.dials.iter().map(|(_, ts, _)| *ts));
    all_ts.extend(d.established.iter().map(|(_, ts, _, _)| *ts));
    all_ts.extend(d.kad_tables.iter().map(|(_, ts, _)| *ts));
    all_ts.extend(d.conn_peers.iter().map(|(_, ts, _)| *ts));
    let (Some(&min_ts), Some(&max_ts)) = (all_ts.iter().min(), all_ts.iter().max()) else {
        return Vec::new();
    };
    // window_ms 是毫秒、ts_ns 是纳秒——必须 ×1e6。单位混用实测后果：
    // 10_000 被当 10µs 窗，729s 数据切成 7300 万窗（tier50 挂死 3h+，
    // 见 four_layer_window_unit_is_milliseconds 回归测试）。
    // ts_ns 是 CLOCK_MONOTONIC_RAW（开机起 ~1e14 ns）——扫描必须从首个
    // 事件的对齐窗界开始；从 0 步进是 ~1e10 次迭代（实测挂死，见
    // four_layer_realistic_mono_ts_terminates 回归测试）。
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

/// 表5 聚合（W6，relay 视角建网时间线）：每 relay 一行，按标签排序——
/// (relay, 首条 kad_record ts, 首条 is_new=true ts, is_new=true 累计数)。
/// 只有 is_new=false 记录的 relay 也出现（first_new=0 表示无新记录）。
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

/// 表5 附列：每 relay 的 relay_hs kind 计数 (identify, handshake)。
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

/// 表6 输入（W7a，M3.6.2）：mesh 规模时间线——(ts_ns, [(route 前缀, mesh
/// 成员数)])，按 ts 升序（同 ts 跨 relay 多行并列，按 relay 标签稳定序）。
pub fn mesh_timeline(d: &DiscoveryData) -> Vec<(u64, MeshPeers)> {
    let mut rows: Vec<(u64, String, MeshPeers)> = d.mesh_rows.iter()
        .map(|(relay, ts, routes)| (*ts, relay.clone(), routes.clone()))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
    rows.into_iter().map(|(ts, _, routes)| (ts, routes)).collect()
}

/// 表7 行（W7b）：intake 累计行相邻差分——窗口 = 两采样行之间（5s 周期，
/// 实际窗口宽随采样缺失浮动，span_ms 记录）。份额 = Δae / Δ四源总和。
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

/// 表7 聚合（W7b，M3.6.2）：按 relay 分组、ts 升序，相邻累计行差分。
/// 单采样 relay（无基线）排除；Δ总数为 0 时份额记 0（无流量窗口）。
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
            // 累计计数器只能增：任一计数下降 = 同标签跨 relay 重启（s4 churn：
            // 进程重启归零后写回同一 relay.stderr），该窗口不可差分，跳过。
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

/// 表6/表7 渲染（M3.6.2 Part B 管线）：追加到 discovery.md（表5 之后）。
/// 表6 = mesh 规模时间线；表7 = intake 四源差分 + ae 份额（硬指标原料：
/// 稳态 ae_share_n ≤5% 判定输入）。
pub fn push_propagation_md(d: &DiscoveryData, md: &mut String) {
    let mesh = mesh_timeline(d);
    if !mesh.is_empty() {
        md.push_str("\n## 表6 mesh 规模时间线（W7a，5s 周期）\n\n");
        md.push_str("| ts_ns | routes（前缀:成员数） |\n|---|---|\n");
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
        md.push_str("\n## 表7 intake 四源比率时间线（W7b，相邻采样差分）\n\n");
        md.push_str("| relay | span_ms | gossip_n | msg_n | rs_n | ae_n | ae_share_n | ae_share_b |\n|---|---|---|---|---|---|---|---|\n");
        for r in &shares {
            md.push_str(&format!(
                "| {} | {} | {} | {} | {} | {} | {:.1}% | {:.1}% |\n",
                r.relay, r.span_ms, r.gossip_n, r.msg_n, r.rs_n, r.ae_n,
                r.ae_share_n * 100.0, r.ae_share_b * 100.0
            ));
        }
        md.push_str("\n（ae_share_n = Δae_n / Δ(gossip+msg+rs+ae)_n；累计计数器差分，窗口 = 两采样行之间；任一计数下降 = relay 重启边界，该窗口跳过不计）\n");
    }
}

/// 产出 run_dir/discovery.md（spec §5）：表1 七段映射口径、表2 段分布、
/// 表3 四层计数时间线、表4 relay 图分量时间线、表5 relay 视角建网时间线
/// （W6，M3.6.2）。返回写出路径。
pub fn write_discovery_md(
    run_dir: &std::path::Path,
    relay_peer_ids: &[String],
) -> std::io::Result<std::path::PathBuf> {
    let d = load(run_dir, relay_peer_ids);
    let mut md = String::new();
    md.push_str("# Discovery Analysis (M3.6.1)\n\n");
    md.push_str("## 表1 七段映射口径\n\n");
    md.push_str("| 段 | 名称 | 数据来源 | 口径 |\n|---|---|---|---|\n");
    md.push_str("| 1+2 | dial+quic | W1 conn_established.established_in_ms（bootstrap origin） | 段1+2 合并：dial→建立含 QUIC 握手（api-verification.md 裁决 R2） |\n");
    md.push_str("| 3 | identify | W2 identify_done.since_conn_ms | 连接→identify 完成 |\n");
    md.push_str("| 4/5 | kad_query | W3 kad_step.dur_ms（last=true） | 段4/5 降级口径：无分相，dur_ms 为查询全程（裁决 R1） |\n");
    md.push_str("| 6 | peer_dial | W1 conn_established.established_in_ms（非 bootstrap origin） | |\n");
    md.push_str("| 7 | app_ready | — | M3.6.0 既有指标，不在本表 |\n");

    md.push_str("\n## 表2 段耗时分布\n\n");
    md.push_str("| stage | n | p50_ms | p99_ms |\n|---|---|---|---|\n");
    for s in stage_stats(&d) {
        md.push_str(&format!("| {} | {} | {:.1} | {:.1} |\n", s.stage, s.n, s.p50_ms, s.p99_ms));
    }

    md.push_str("\n## 表3 四层计数时间线（10s 窗）\n\n");
    md.push_str("| window_ms | discovered(kad_table峰值) | dial_attempts | established(outgoing) |\n|---|---|---|---|\n");
    for w in four_layer_timeline(&d, 10_000) {
        md.push_str(&format!(
            "| {}-{} | {} | {} | {} |\n",
            w.window_ms.0, w.window_ms.1, w.discovered, w.dial_attempts, w.established
        ));
    }

    md.push_str("\n## 表4 relay 图连通分量时间线（10s 窗）\n\n");
    md.push_str("| window_ms | components |\n|---|---|\n");
    for w in four_layer_timeline(&d, 10_000) {
        md.push_str(&format!("| {}-{} | {} |\n", w.window_ms.0, w.window_ms.1, w.components));
    }

    // 表5（W6，M3.6.2）：relay 视角建网——kad_record 首达/新增累计 +
    // relay_hs kind 计数。ts 为 mono_ns 绝对值（同轮内相对可比）。
    let kad_rows = relay_kad_first_seen(&d);
    if !kad_rows.is_empty() {
        let hs = relay_hs_counts(&d);
        md.push_str("\n## 表5 relay 视角建网时间线（W6）\n\n");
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
                "\nclient 侧 discovered 计数（events.jsonl 交叉验证轴，末值）：{}\n",
                count
            ));
        }
    }

    // 表6/表7（M3.6.2 Part B 管线）：mesh 规模 + intake 四源比率。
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
                ("w1".into(), 1_000, 800, true),   // 800ms（bootstrap dial）
                ("w2".into(), 2_000, 900, true),
                ("w3".into(), 3_000, 50, true),    // peer dial
            ],
            identify: vec![("w1".into(), 1_050, 45, None)],
            kad_steps: vec![
                ("w1".into(), 1_100, 822, false),
                ("w1".into(), 1_500, 1600, true),  // last step → 计入分布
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
        // 断连必须在分量层可见（final review Issue 1）：若聚合 ts≤at_ts 的全部
        // 历史行，旧边永不消失、components 只降不升——D3 churn 轴的受害期
        // 分量被系统性压成 1。每 relay 只取最新快照行。
        let mut d = data_fixture();
        d.conn_peers = vec![
            ("relay-0".into(), 100, vec!["r1".into()]),
            ("relay-1".into(), 100, vec!["r0".into()]),
            // t=200：双方最新行都不再含对端（victim 停机期）
            ("relay-0".into(), 200, vec![]),
            ("relay-1".into(), 200, vec![]),
            ("relay-2".into(), 100, vec![]),
        ];
        assert_eq!(
            connected_components(&d.relay_peer_ids, &relay_edges(&d, 150)),
            2,
            "t=150 双方仍互指（r0-r1 连通，r2 孤立）"
        );
        assert_eq!(
            connected_components(&d.relay_peer_ids, &relay_edges(&d, 250)),
            3,
            "t=250 双方最新行已无对端——边必须消失、分量上升"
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
        // 表5 聚合（W6）：每 relay 的 kad_record 首达（任意/新增）与 relay_hs
        // kind 计数。is_new=false 的更新不改 first_new。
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
        assert_eq!(rows.len(), 2, "每 relay 一行，按标签排序");
        assert_eq!(rows[0], ("relay-0".to_string(), 500, 700, 1));
        assert_eq!(rows[1], ("relay-1".to_string(), 900, 900, 2));
        let hs = relay_hs_counts(&d);
        assert_eq!(hs.get("relay-0").map(|r| (r.0, r.1)), Some((2, 1)), "identify x2, handshake x1");
        assert_eq!(hs.get("relay-1").map(|r| (r.0, r.1)), Some((0, 1)));
    }

    #[test]
    fn propagation_tables_from_fixture() {
        // 表6/表7（M3.6.2 Part B 管线）：mesh 行 → 表6 时间线；intake 累计行
        // 相邻差分 → ae_share。Δae_n=1、Δ总=4 → 25%。
        let mut d = data_fixture();
        d.mesh_rows = vec![
            ("relay-0".into(), 500, vec![("ab12cd34".to_string(), 3)]),
            ("relay-0".into(), 1_000, vec![("ab12cd34".to_string(), 6), ("9f8e7d6c".to_string(), 0)]),
        ];
        d.intake_rows = vec![
            // 单行 relay-1：无基线可差分，必须被排除。
            ("relay-1".into(), 400, IntakeSample { gossip_n: 5, msg_n: 0, rs_n: 0, ae_n: 0, gossip_b: 500, msg_b: 0, rs_b: 0, ae_b: 0 }),
            ("relay-0".into(), 500, IntakeSample { gossip_n: 10, msg_n: 2, rs_n: 1, ae_n: 1, gossip_b: 1_000, msg_b: 200, rs_b: 100, ae_b: 50 }),
            ("relay-0".into(), 1_000, IntakeSample { gossip_n: 13, msg_n: 2, rs_n: 1, ae_n: 2, gossip_b: 1_200, msg_b: 200, rs_b: 100, ae_b: 150 }),
        ];
        let shares = intake_share_timeline(&d);
        assert_eq!(shares.len(), 1, "只有 relay-0 有可差分的相邻行");
        let r = &shares[0];
        assert_eq!(r.relay, "relay-0");
        assert_eq!((r.gossip_n, r.msg_n, r.rs_n, r.ae_n), (3, 0, 0, 1));
        assert!((r.ae_share_n - 0.25).abs() < 1e-9, "Δae_n=1 / Δtotal_n=4 → 25%，got {}", r.ae_share_n);
        // Δae_b=100 / Δb_total=300 ≈ 0.3333
        assert!((r.ae_share_b - 100.0 / 300.0).abs() < 1e-9, "got {}", r.ae_share_b);

        // 渲染：表6 两行（每 mesh 行一条）、表7 比率行。
        let mut md = String::new();
        push_propagation_md(&d, &mut md);
        assert!(md.contains("表6"), "missing 表6: {md}");
        assert!(md.contains("| 500 |"), "表6 需含 ts=500 行: {md}");
        assert!(md.contains("| 1000 |"), "表6 需含 ts=1000 行: {md}");
        assert!(md.contains("25.0%"), "表7 需含 ae_share=25.0%: {md}");
        assert!(md.contains("33.3%"), "表7 需含 ae_share_b≈33.3%: {md}");
    }

    #[test]
    fn intake_share_skips_restart_reset_windows() {
        // 回归（s4_churn 实测 panic）：relay 重启后计数器归零写回同一
        // relay.stderr——同标签序列非单调。任一计数下降的窗口必须跳过
        // （不产份额行、不下溢），重启后的完整样本对正常差分。
        let mut d = data_fixture();
        d.intake_rows = vec![
            ("relay-0".into(), 500, IntakeSample { gossip_n: 100, msg_n: 10, rs_n: 5, ae_n: 2, gossip_b: 9_000, msg_b: 1_000, rs_b: 500, ae_b: 200 }),
            // 重启：计数器归零（gossip_n 100 → 3）
            ("relay-0".into(), 1_000, IntakeSample { gossip_n: 3, msg_n: 0, rs_n: 0, ae_n: 0, gossip_b: 300, msg_b: 0, rs_b: 0, ae_b: 0 }),
            ("relay-0".into(), 1_500, IntakeSample { gossip_n: 5, msg_n: 1, rs_n: 0, ae_n: 1, gossip_b: 500, msg_b: 100, rs_b: 0, ae_b: 100 }),
        ];
        let shares = intake_share_timeline(&d);
        assert_eq!(shares.len(), 1, "重启边界窗口跳过，重启后样本对正常差分");
        assert_eq!((shares[0].gossip_n, shares[0].ae_n), (2, 1));
    }

    #[test]
    fn load_parses_intake_row() {
        // W7b（M3.6.2）：relay.stderr 的 intake 累计快照行 → intake_rows。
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
        // 表6 聚合（W7a）：mesh 行 → (ts, [(route 前缀, 成员数)]) 时间线，
        // 按 ts 升序（同 ts 跨 relay 多行并列）。
        let mut d = data_fixture();
        d.mesh_rows = vec![
            ("relay-1".into(), 900, vec![("ab12cd34".to_string(), 4)]),
            ("relay-0".into(), 500, vec![("ab12cd34".to_string(), 2), ("9f8e7d6c".to_string(), 0)]),
            ("relay-0".into(), 900, vec![("ab12cd34".to_string(), 3)]),
        ];
        let timeline = mesh_timeline(&d);
        assert_eq!(timeline.len(), 3, "每 mesh 行一条时间线，按 ts 升序");
        assert_eq!(timeline[0], (500, vec![("ab12cd34".to_string(), 2), ("9f8e7d6c".to_string(), 0)]));
        assert_eq!(timeline[1].0, 900, "同 ts 的 relay-0/relay-1 行并列（按 relay 标签稳定序）");
        assert_eq!(timeline[2].0, 900);
    }

    #[test]
    fn relay_only_edges_ignore_clients() {
        // conn_peers 含 client c0——边聚合必须只留 relay↔relay。
        let d = data_fixture();
        let edges = relay_edges(&d, 1_000);
        assert_eq!(edges, vec![
            ("r0".to_string(), "r1".to_string()),
            ("r0".to_string(), "r2".to_string()),
        ]);
    }

    #[test]
    fn four_layer_shows_discovery_vs_established_gap() {
        // Review Focus #1：发现 97 vs 建连 2 必须同窗呈现、数字不同。
        let d = data_fixture();
        let tl = four_layer_timeline(&d, 10_000);
        assert_eq!(tl.len(), 1);
        assert_eq!(tl[0].discovered, 97);      // kad_table total 峰值
        assert_eq!(tl[0].dial_attempts, 3);
        assert_eq!(tl[0].established, 3);
        assert_eq!(tl[0].components, 1);       // r0-r1, r0-r2 全连通
    }

    #[test]
    fn stage_stats_cover_seven_segment_mapping() {
        let stats = stage_stats(&data_fixture());
        let names: Vec<_> = stats.iter().map(|s| s.stage).collect();
        assert!(names.contains(&"dial+quic"));   // 段1+2 合并（裁决 R2）
        assert!(names.contains(&"identify"));    // 段3
        assert!(names.contains(&"kad_query"));   // 段4/5（降级口径，裁决 R1）
        assert!(names.contains(&"peer_dial"));   // 段6
        let dq = stats.iter().find(|s| s.stage == "dial+quic").unwrap();
        assert_eq!(dq.n, 2);                     // 800/900 进分布
        // 线性插值（与 summarize 口径一致）：n=2 的 p50 = 800+(900-800)*0.5。
        assert_eq!(dq.p50_ms, 850.0);
    }

    #[test]
    fn four_layer_realistic_mono_ts_terminates() {
        // 回归（T10 e2e 实测挂死根因）：ts_ns 是 CLOCK_MONOTONIC_RAW——
        // 开机起纳秒数，量级 ~1e14。窗口扫描必须从首个事件的对齐窗界
        // 开始；从 0 按 10s 步进要迭代 ~1e10 次（每次线性扫描）= 挂死。
        // fixture 的小 ts（1e3）掩盖了这一点。
        let base = 100_000_000_000_000u64; // ≈1.16 天开机时长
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
        // 回归（tier50 战役实测挂死 3h+ 根因#2）：window_ms 参数语义是
        // 毫秒，ts_ns 是纳秒——函数内必须 ×1e6。bug 形态：10_000 被当
        // 10µs 窗步进，729s 数据切成 7300 万窗。15ms 间隔的两个事件在
        // 10s 窗内必须同窗（bug 形态下会切成 ~1500 窗）。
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
        // 合成 run 目录：worker-*.stderr + relay-i/relay.stderr + events.jsonl。
        let tmp = tempfile::tempdir().unwrap();
        // 注意：字面量里不能用 `\`-续行（会吞掉 \n 前的换行把两行拼成一行）。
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
