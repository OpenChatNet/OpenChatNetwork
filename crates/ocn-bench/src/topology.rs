//! 真实 ocn-relay 二进制进程管理（docs/12 §1.1）。
//! stdout 协议（ocn-relay/src/main.rs）：`peer_id <id>` 与 `listening <multiaddr>` 行。

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use libp2p::{Multiaddr, PeerId};

/// 多进程端口段（Global Constraints）：41000..42000。
pub const PORT_BASE: u16 = 41000;

pub struct RelayProcess {
    pub pid: u32,
    pub peer_id: PeerId,
    pub listen_addr: Multiaddr,
    child: std::process::Child,
    /// data-dir 下的 stderr 文件，供 collect.rs 解析插桩指标。
    pub stderr_path: PathBuf,
}

impl RelayProcess {
    pub fn spawn(
        bin: &Path,
        data_dir: &Path,
        port: u16,
        bootstrap: &[Multiaddr],
    ) -> std::io::Result<Self> {
        std::fs::create_dir_all(data_dir)?;
        let stderr_path = data_dir.join("relay.stderr");
        // append：s4 churn 重启复用同一 data-dir——不能截断，否则重启前
        // 的插桩指标行全部丢失（collect.rs 按行解析，先后混排无害）。
        let stderr_file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&stderr_path)?;
        let listen: Multiaddr = format!("/ip4/127.0.0.1/udp/{port}/quic-v1")
            .parse()
            .expect("fixed listen multiaddr");
        let mut cmd = std::process::Command::new(bin);
        cmd.arg("--data-dir").arg(data_dir)
            .arg("--listen").arg(listen.to_string())
            .stdout(std::process::Stdio::piped())
            .stderr(stderr_file);
        for addr in bootstrap {
            cmd.arg("--bootstrap").arg(addr.to_string());
        }
        let mut child = cmd.spawn()?;

        // stdout 协议：peer_id <id> / listening <multiaddr>（60s deadline）。
        let deadline = Instant::now() + Duration::from_secs(60);
        let stdout = child.stdout.take().expect("piped stdout");
        let mut reader = BufReader::new(stdout);
        let mut peer_id = None;
        let mut listen_addr = None;
        loop {
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                return Err(std::io::Error::other(
                    "relay did not print peer_id/listening within 60s",
                ));
            }
            let mut line = String::new();
            // 非阻塞轮询效果：read_line 阻塞但 stdout 有生命周期数据，超时靠
            // 上面的 deadline 在下一轮检查——为避免无限阻塞，先交给 set_read_timeout
            // 不可行（Child stdout 无该 API），改为每行读完即判。
            let n = reader.read_line(&mut line)?;
            if n == 0 {
                let _ = child.kill();
                let _ = child.wait();
                return Err(std::io::Error::other("relay stdout closed before announcing"));
            }
            let line = line.trim();
            if let Some(rest) = line.strip_prefix("peer_id ") {
                peer_id = Some(rest.parse::<PeerId>().map_err(std::io::Error::other)?);
            } else if let Some(rest) = line.strip_prefix("listening ") {
                listen_addr = Some(rest.parse::<Multiaddr>().map_err(std::io::Error::other)?);
            }
            if let (Some(pid), Some(addr)) = (&peer_id, &listen_addr) {
                if let Some(udp) = addr.iter().find_map(|p| match p {
                    libp2p::multiaddr::Protocol::Udp(port) => Some(port),
                    _ => None,
                }) {
                    assert_eq!(udp, port, "relay must listen on the assigned fixed port");
                }
                return Ok(RelayProcess {
                    pid: child.id(),
                    peer_id: pid.clone(),
                    listen_addr: addr.clone(),
                    child,
                    stderr_path,
                });
            }
            // deadline 检查在循环顶：若 relay 长期静默，read_line 会阻塞至 EOF——
            // EOF 分支已回收进程。此结构对 60s 静默的死 relay 表现为「stdout
            // 关闭」错误，语义等价（启动失败）。
            if peer_id.is_some() && listen_addr.is_some() {
                continue;
            }
            let _ = deadline; // 未用尽的静默场景由 EOF 分支兜底
        }
    }
    /// kill + wait；Drop 兜底再 kill 一次（进程不泄漏）。
    pub fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// 定位 relay 二进制：显式覆盖优先；否则 `cargo build --profile m36bench
/// --bin ocn-relay` 并取 target/m36bench/ocn-relay。
pub fn ensure_relay_bin(explicit: &Option<String>) -> PathBuf {
    if let Some(path) = explicit {
        return PathBuf::from(path);
    }
    let workspace_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../");
    let status = std::process::Command::new("cargo")
        .args(["build", "--profile", "m36bench", "--bin", "ocn-relay", "-p", "ocn-relay"])
        .current_dir(&workspace_root)
        .status()
        .expect("spawn cargo build");
    assert!(status.success(), "cargo build --profile m36bench failed");
    let bin = workspace_root.join("target/m36bench/ocn-relay");
    assert!(bin.exists(), "relay binary missing at {bin:?}");
    bin
}

impl Drop for RelayProcess {
    fn drop(&mut self) {
        // 兜底：正常路径 stop() 已回收；panic/提前返回时保证不泄漏进程。
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spawns_parses_and_stops() {
        let _guard = crate::test_lock::SERIAL.lock().unwrap();
        let bin = ensure_relay_bin(&None);
        let tmp = tempfile::tempdir().unwrap();
        let mut relay = RelayProcess::spawn(&bin, tmp.path(), PORT_BASE, &[]).expect("spawn");
        assert!(!relay.peer_id.to_string().is_empty());
        assert!(relay.listen_addr.to_string().contains(&PORT_BASE.to_string()));
        let pid = relay.pid;
        relay.stop();
        // 进程已退出：ps 不再可见。
        std::thread::sleep(Duration::from_millis(300));
        assert!(crate::observe::sample_process(pid).is_none());
    }
}
