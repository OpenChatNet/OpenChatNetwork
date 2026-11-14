//! 进程资源采样（docs/12 §1.3）：ps 轮询 RSS/CPU + data-dir 磁盘用量。

use std::io::Write;
use std::path::Path;

#[derive(Debug, Clone, serde::Serialize)]
pub struct ProcSample {
    /// mono_ns()（CLOCK_MONOTONIC_RAW）——与 events 同基准。
    pub ts_ns: u64,
    pub pid: u32,
    pub label: String, // relay-0 / worker-3 / orchestrator
    pub rss_kb: u64,
    pub cpu_pct: f64,
}

pub fn sample_process(pid: u32) -> Option<ProcSample> {
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=,pcpu=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let line = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if line.is_empty() {
        return None;
    }
    let mut fields = line.split_whitespace();
    let rss_kb: u64 = fields.next()?.trim().parse().ok()?;
    let cpu_pct: f64 = fields.next()?.trim().parse().ok()?;
    Some(ProcSample {
        ts_ns: 0, // 由 Sampler::tick 填充真实时钟
        pid,
        label: String::new(),
        rss_kb,
        cpu_pct,
    })
}

pub fn dir_size_bytes(path: &Path) -> u64 {
    // 文件字节数之和（非块占用）——报告口径见 docs/12 §1.3 降级标注。
    let mut total = 0;
    let Ok(entries) = std::fs::read_dir(path) else { return 0 };
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else { continue };
        if meta.is_dir() {
            total += dir_size_bytes(&entry.path());
        } else {
            total += meta.len();
        }
    }
    total
}

/// 周期采样器：每 tick 对每个 PID 一次 `ps`，结果追加一行 JSONL。
/// 含 orchestrator 自身（label `orchestrator`）——区分被测系统饱和与
/// 测量环境饱和（计划 Review Focus #5）。
pub struct Sampler {
    targets: Vec<(u32, String)>,
    out: std::io::BufWriter<std::fs::File>,
}

impl Sampler {
    pub fn new(samples_path: &Path) -> Self {
        Sampler {
            targets: Vec::new(),
            out: std::io::BufWriter::new(
                std::fs::File::create(samples_path).expect("create samples.jsonl"),
            ),
        }
    }

    pub fn add(&mut self, pid: u32, label: &str) {
        self.targets.push((pid, label.to_string()));
    }

    pub fn tick(&mut self, now_ns: u64) {
        let mut line = String::new();
        for (pid, label) in &self.targets {
            let Some(sample) = sample_process(*pid) else { continue };
            let sample = ProcSample {
                ts_ns: now_ns,
                pid: *pid,
                label: label.clone(),
                ..sample
            };
            line.push_str(&serde_json::to_string(&sample).unwrap());
            line.push('\n');
        }
        let _ = self.out.write_all(line.as_bytes());
    }

    pub fn flush(&mut self) {
        let _ = self.out.flush();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_own_process() {
        let s = sample_process(std::process::id()).expect("ps must see own pid");
        assert!(s.rss_kb > 0);
        assert!(s.cpu_pct >= 0.0);
    }

    #[test]
    fn missing_pid_returns_none() {
        // PID 上限附近取值：非存在进程必须返回 None 而非 panic。
        assert!(sample_process(u32::MAX - 1).is_none());
    }

    #[test]
    fn dir_size_counts_files() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a.bin"), vec![0u8; 4096]).unwrap();
        assert_eq!(dir_size_bytes(tmp.path()), 4096);
    }
}
