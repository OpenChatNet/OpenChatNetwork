//! Process resource sampling (docs/12 §1.3): ps polling of RSS/CPU + data-dir disk usage.

use std::io::Write;
use std::path::Path;

#[derive(Debug, Clone, serde::Serialize)]
pub struct ProcSample {
    /// mono_ns() (CLOCK_MONOTONIC_RAW) — same basis as events.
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
        ts_ns: 0, // real clock filled in by Sampler::tick
        pid,
        label: String::new(),
        rss_kb,
        cpu_pct,
    })
}

pub fn dir_size_bytes(path: &Path) -> u64 {
    // Sum of file byte sizes (not block usage) — see docs/12 §1.3 degraded annotation for the report accounting.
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

/// Periodic sampler: one `ps` per PID per tick, results appended as JSONL lines.
/// Includes the orchestrator itself (label `orchestrator`) — to distinguish
/// system-under-test saturation from measurement-environment saturation
/// (plan Review Focus #5).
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
        // Value near the PID upper bound: a non-existent process must return None, not panic.
        assert!(sample_process(u32::MAX - 1).is_none());
    }

    #[test]
    fn dir_size_counts_files() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("a.bin"), vec![0u8; 4096]).unwrap();
        assert_eq!(dir_size_bytes(tmp.path()), 4096);
    }
}
