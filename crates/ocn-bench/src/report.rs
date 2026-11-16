//! 报告产物：机器记录头（docs/12 §4.5）+ 每轮运行的目录布局。

use std::path::{Path, PathBuf};

#[derive(Debug, Clone, serde::Serialize)]
pub struct MachineInfo {
    pub model: String,
    pub cpu: String,
    pub cpu_cores: u32,
    pub memory_bytes: u64,
    pub os_version: String,
    pub disk_type: String, // best-effort；不可得记 "unknown"
    pub rustc: String,
    pub commit: String,
}

impl MachineInfo {
    pub fn capture() -> Self {
        MachineInfo {
            model: sysctl("hw.model"),
            cpu: sysctl("machdep.cpu.brand_string"),
            cpu_cores: sysctl("hw.ncpu").trim().parse().unwrap_or(0),
            memory_bytes: sysctl("hw.memsize").trim().parse().unwrap_or(0),
            os_version: sw_vers(),
            disk_type: disk_type(),
            rustc: output_of(&["rustc", "-V"]).trim().to_string(),
            commit: git_short_sha(),
        }
    }
    /// 报告头：无此头的报告不算基线产物（docs/12 §4.5）。
    pub fn to_header_md(&self) -> String {
        format!(
            "| 机型 | CPU | 内存 | macOS | 磁盘 | Rust | commit |\n\
             | :--- | :--- | :--- | :--- | :--- | :--- | :--- |\n\
             | {} | {} ({} 核) | {} | {} | {} | {} | {} |\n",
            self.model,
            self.cpu,
            self.cpu_cores,
            self.memory_bytes,
            self.os_version,
            self.disk_type,
            self.rustc,
            self.commit,
        )
    }
}

fn sysctl(name: &str) -> String {
    output_of(&["sysctl", "-n", name]).trim().to_string()
}

fn sw_vers() -> String {
    output_of(&["sw_vers", "-productVersion"]).trim().to_string()
}

fn disk_type() -> String {
    // best-effort：diskutil 的 Protocol 行（SSD/NVMe/Apple Fabric 等）。
    let raw = output_of(&["diskutil", "info", "/"]);
    for line in raw.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix("Protocol:") {
            return rest.trim().to_string();
        }
    }
    "unknown".to_string()
}

fn git_short_sha() -> String {
    let sha = output_of(&["git", "rev-parse", "--short", "HEAD"]).trim().to_string();
    if sha.len() == 7 {
        sha
    } else {
        "unknown".into()
    }
}

fn output_of(cmd: &[&str]) -> String {
    std::process::Command::new(cmd[0])
        .args(&cmd[1..])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
        .unwrap_or_default()
}

pub struct RunPaths {
    pub dir: PathBuf,
    pub samples_path: PathBuf,
    pub events_path: PathBuf,
    pub report_md_path: PathBuf,
}

/// 一轮 run 的汇总指标（docs/12 §4.6 --repeat 方差判定输入）。
#[derive(Debug, Clone)]
pub struct RunSummary {
    pub sent: usize,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub mean_rss_kb: f64,
    pub mean_cpu_pct: f64,
    pub peak_rss_kb: u64,
}

/// 从 run 目录的 events/samples JSONL 提取汇总：延迟 = received.ts -
/// sent.ts 按 message_id 配对（两 ts 同为 CLOCK_MONOTONIC_RAW 基准，
/// 直接相减，docs/12 §1.4）；每条 received 都计样（重复投递诚实记录）；
/// 分位数线性插值。资源只取 relay 本体样本（精确 `relay-<数字>`——
/// worker 以 `relay-{i}-sender-{k}` 子标签登记，前缀匹配会混入 worker）。
pub fn extract_summary(run_dir: &Path) -> RunSummary {
    #[derive(serde::Deserialize)]
    struct EventLine {
        kind: String,
        ts_ns: u64,
        message_id: Option<String>,
    }
    #[derive(serde::Deserialize)]
    struct SampleLine {
        label: String,
        rss_kb: u64,
        cpu_pct: f64,
    }

    let mut sent_ts: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    let mut sent_count = 0usize;
    let mut latencies_ms: Vec<f64> = Vec::new();
    if let Ok(raw) = std::fs::read_to_string(run_dir.join("events.jsonl")) {
        for line in raw.lines() {
            let Ok(event) = serde_json::from_str::<EventLine>(line) else { continue };
            match event.kind.as_str() {
                "sent" => {
                    sent_count += 1;
                    if let Some(id) = &event.message_id {
                        // 首个 sent ts 配对（重发由 worker 内重试吸收，事件只发一次）。
                        sent_ts.entry(id.clone()).or_insert(event.ts_ns);
                    }
                }
                "received" => {
                    if let Some(id) = &event.message_id {
                        if let Some(&t0) = sent_ts.get(id) {
                            latencies_ms.push((event.ts_ns - t0) as f64 / 1_000_000.0);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    latencies_ms.sort_by(|a, b| a.total_cmp(b));

    let mut rss: Vec<u64> = Vec::new();
    let mut cpu: Vec<f64> = Vec::new();
    if let Ok(raw) = std::fs::read_to_string(run_dir.join("samples.jsonl")) {
        for line in raw.lines() {
            let Ok(sample) = serde_json::from_str::<SampleLine>(line) else { continue };
            if is_relay_label(&sample.label) {
                rss.push(sample.rss_kb);
                cpu.push(sample.cpu_pct);
            }
        }
    }
    let mean = |v: &[f64]| v.iter().sum::<f64>() / v.len().max(1) as f64;

    RunSummary {
        sent: sent_count,
        p50_ms: percentile(&latencies_ms, 0.50),
        p99_ms: percentile(&latencies_ms, 0.99),
        mean_rss_kb: mean(&rss.iter().map(|&k| k as f64).collect::<Vec<_>>()),
        mean_cpu_pct: mean(&cpu),
        peak_rss_kb: rss.iter().copied().max().unwrap_or(0),
    }
}

/// 线性插值分位数；空样本返回 0.0（指标缺失记 0，方差判定里表现为
/// 与非零 run 的相对差异 100%——比 panic 或 NaN 更诚实）。
/// relay 本体标签 = `relay-` + 纯数字（worker 是 `relay-{i}-sender-{k}`
/// 等子标签，须排除）。
fn is_relay_label(label: &str) -> bool {
    label
        .strip_prefix("relay-")
        .is_some_and(|rest| !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
}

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

/// 逐指标相对差异判定（Review Focus #4）：p50/p99/mean_rss/mean_cpu
/// 四指标取各 run 间的极值算 |a-b|/max，>20% 记一行；`sent` 不等直接
/// 记不一致行。任一行存在 → false。
pub fn variance_verdict(runs: &[RunSummary]) -> (Vec<String>, bool) {
    let mut lines = Vec::new();
    if runs.len() < 2 {
        return (lines, true);
    }
    let sent_set: std::collections::HashSet<usize> = runs.iter().map(|r| r.sent).collect();
    if sent_set.len() > 1 {
        lines.push(format!("sent 不一致：{:?}", runs.iter().map(|r| r.sent).collect::<Vec<_>>()));
    }
    type MetricFn = fn(&RunSummary) -> f64;
    let metrics: [(&str, MetricFn); 4] = [
        ("p50", |r: &RunSummary| r.p50_ms),
        ("p99", |r: &RunSummary| r.p99_ms),
        ("rss", |r: &RunSummary| r.mean_rss_kb),
        ("cpu", |r: &RunSummary| r.mean_cpu_pct),
    ];
    for (name, get) in metrics {
        let values: Vec<f64> = runs.iter().map(get).collect();
        let max = values.iter().copied().fold(0.0f64, f64::max);
        let min = values.iter().copied().fold(f64::INFINITY, f64::min);
        if max > 0.0 && (max - min) / max > 0.20 {
            lines.push(format!("{name} 相对差异 {:.1}% 超过 20%", (max - min) / max * 100.0));
        }
    }
    let ok = lines.is_empty();
    (lines, ok)
}

impl RunPaths {
    pub fn create(output_dir: &str, scenario: &str, tier: usize, run_idx: usize, seeds: usize) -> std::io::Result<Self> {
        // seeds>1 时必须进名字：D2 与 D1 同 scenario 同 tier，仅 seeds 不同
        // （见 run_paths_name_includes_seeds_when_fanout）。
        let suffix = if seeds > 1 { format!("-seeds{seeds}") } else { String::new() };
        let dir = Path::new(output_dir).join(format!("{scenario}-tier{tier}{suffix}-run{run_idx}"));
        std::fs::create_dir_all(&dir)?;
        Ok(RunPaths {
            samples_path: dir.join("samples.jsonl"),
            events_path: dir.join("events.jsonl"),
            report_md_path: dir.join("report.md"),
            dir,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn variance_within_bounds_passes() {
        let a = RunSummary { sent: 100, p50_ms: 10.0, p99_ms: 50.0, mean_rss_kb: 50_000.0, mean_cpu_pct: 20.0, peak_rss_kb: 60_000 };
        let b = RunSummary { sent: 100, p50_ms: 11.0, p99_ms: 55.0, mean_rss_kb: 52_000.0, mean_cpu_pct: 22.0, peak_rss_kb: 63_000 };
        let (lines, ok) = variance_verdict(&[a, b]);
        assert!(ok, "{lines:?}");
    }

    #[test]
    fn variance_over_threshold_fails() {
        let a = RunSummary { sent: 100, p50_ms: 10.0, p99_ms: 50.0, mean_rss_kb: 50_000.0, mean_cpu_pct: 20.0, peak_rss_kb: 60_000 };
        let b = RunSummary { sent: 100, p50_ms: 10.0, p99_ms: 50.0, mean_rss_kb: 50_000.0, mean_cpu_pct: 41.0, peak_rss_kb: 60_000 }; // CPU +105%
        let (lines, ok) = variance_verdict(&[a, b]);
        assert!(!ok);
        assert!(lines.iter().any(|l| l.contains("cpu")));
    }

    #[test]
    fn extract_summary_from_synthetic_run() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        std::fs::write(dir.join("events.jsonl"), concat!(
            "{\"kind\":\"sent\",\"ts_ns\":1000000000,\"message_id\":\"aa\"}\n",
            "{\"kind\":\"received\",\"ts_ns\":1100000000,\"message_id\":\"aa\"}\n",
            "{\"kind\":\"received\",\"ts_ns\":1300000000,\"message_id\":\"aa\"}\n", // 重复投递也计入样本（诚实记录）
        )).unwrap();
        std::fs::write(dir.join("samples.jsonl"), concat!(
            "{\"t\":\"proc\",\"ts_ns\":0,\"label\":\"relay-0\",\"rss_kb\":1000,\"cpu_pct\":10.0}\n",
            "{\"t\":\"proc\",\"ts_ns\":1000000000,\"label\":\"relay-0\",\"rss_kb\":3000,\"cpu_pct\":30.0}\n",
            "{\"t\":\"proc\",\"ts_ns\":0,\"label\":\"worker-0\",\"rss_kb\":500,\"cpu_pct\":5.0}\n",
        )).unwrap();
        let s = extract_summary(dir);
        assert_eq!(s.sent, 1);
        assert!((s.p50_ms - 200.0).abs() < 1e-9); // ((1100-1000)+(1300-1000))/2 ns→ms
        assert!((s.mean_rss_kb - 2000.0).abs() < 1e-9); // relay-0 均值，不含 worker
        assert_eq!(s.peak_rss_kb, 3000);
    }

    #[test]
    fn extract_summary_excludes_worker_sublabels() {
        // orchestrator 把 worker 以 `relay-{i}-sender-{k}` 子标签登记进
        // samples.jsonl（orchestrator.rs spawn 处）——「relay-」前缀匹配会把
        // worker 混进 relay 资源口径。资源指标必须只取 relay 本体。
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        std::fs::write(dir.join("events.jsonl"), "").unwrap();
        std::fs::write(dir.join("samples.jsonl"), concat!(
            "{\"ts_ns\":0,\"label\":\"relay-0\",\"rss_kb\":2000,\"cpu_pct\":2.0}\n",
            "{\"ts_ns\":0,\"label\":\"relay-0-sender-0\",\"rss_kb\":5000,\"cpu_pct\":9.0}\n",
            "{\"ts_ns\":0,\"label\":\"relay-0-receiver-0\",\"rss_kb\":9000,\"cpu_pct\":9.0}\n",
            "{\"ts_ns\":0,\"label\":\"orchestrator\",\"rss_kb\":3000,\"cpu_pct\":5.0}\n",
        )).unwrap();
        let s = extract_summary(dir);
        assert!((s.mean_rss_kb - 2000.0).abs() < 1e-9, "mean must be relay-only, got {}", s.mean_rss_kb);
        assert!((s.mean_cpu_pct - 2.0).abs() < 1e-9, "cpu must be relay-only, got {}", s.mean_cpu_pct);
        assert_eq!(s.peak_rss_kb, 2000);
    }

    #[test]
    fn header_contains_required_fields() {
        let info = MachineInfo {
            model: "Mac".into(),
            cpu: "M1".into(),
            cpu_cores: 8,
            memory_bytes: 16_000_000_000,
            os_version: "12.6".into(),
            disk_type: "SSD".into(),
            rustc: "1.80".into(),
            commit: "eef5922".into(),
        };
        let md = info.to_header_md();
        for needle in ["机型", "CPU", "内存", "macOS", "磁盘", "Rust", "commit"] {
            assert!(md.contains(needle), "header missing {needle}");
        }
    }

    #[test]
    fn capture_fills_machine_info() {
        let info = MachineInfo::capture();
        assert!(info.cpu_cores > 0);
        assert!(info.memory_bytes > 0);
        assert!(!info.os_version.is_empty());
        assert_eq!(info.commit.len(), 7); // git short SHA
    }

    #[test]
    fn run_paths_creates_files_on_write() {
        let tmp = tempfile::tempdir().unwrap();
        let paths = RunPaths::create(tmp.path().to_str().unwrap(), "s1", 10, 1, 1).unwrap();
        assert!(paths.dir.ends_with("s1-tier10-run1"));
        std::fs::write(&paths.samples_path, "").unwrap();
        std::fs::write(&paths.events_path, "").unwrap();
        assert!(paths.samples_path.exists() && paths.events_path.exists());
    }

    #[test]
    fn run_paths_name_includes_seeds_when_fanout() {
        // D2 复用 scenario d1 tier 50，仅 seeds 不同——名字不含 seeds 时
        // 三次运行写进同一目录互相覆盖（实测 d2-seeds5 覆掉 D1 tier50）。
        let tmp = tempfile::tempdir().unwrap();
        let one = RunPaths::create(tmp.path().to_str().unwrap(), "d1", 50, 1, 1).unwrap();
        assert!(one.dir.ends_with("d1-tier50-run1"), "{} 不带后缀", one.dir.display());
        let five = RunPaths::create(tmp.path().to_str().unwrap(), "d1", 50, 1, 5).unwrap();
        assert!(five.dir.ends_with("d1-tier50-seeds5-run1"), "{} 带 -seeds5", five.dir.display());
    }
}
