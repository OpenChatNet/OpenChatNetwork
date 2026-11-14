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

impl RunPaths {
    pub fn create(output_dir: &str, scenario: &str, tier: usize, run_idx: usize) -> std::io::Result<Self> {
        let dir = Path::new(output_dir).join(format!("{scenario}-tier{tier}-run{run_idx}"));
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
        let paths = RunPaths::create(tmp.path().to_str().unwrap(), "s1", 10, 1).unwrap();
        assert!(paths.dir.ends_with("s1-tier10-run1"));
        std::fs::write(&paths.samples_path, "").unwrap();
        std::fs::write(&paths.events_path, "").unwrap();
        assert!(paths.samples_path.exists() && paths.events_path.exists());
    }
}
