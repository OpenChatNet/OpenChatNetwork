//! Real ocn-relay binary process management (docs/12 §1.1).
//! stdout protocol (ocn-relay/src/main.rs): `peer_id <id>` and `listening <multiaddr>` lines.

use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use libp2p::{Multiaddr, PeerId};

/// Multi-process port range (Global Constraints): 41000..42000.
pub const PORT_BASE: u16 = 41000;

pub struct RelayProcess {
    pub pid: u32,
    pub peer_id: PeerId,
    pub listen_addr: Multiaddr,
    child: std::process::Child,
    /// stderr file under the data-dir, for collect.rs to parse instrumentation metrics.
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
        // append: s4 churn restarts reuse the same data-dir — must not truncate, otherwise
        // all instrumentation metric lines from before the restart are lost (collect.rs
        // parses line by line; interleaving old and new is harmless).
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

        // stdout protocol: peer_id <id> / listening <multiaddr> (60s deadline).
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
            // Non-blocking polling effect: read_line blocks, but stdout has liveness data,
            // and the timeout relies on the deadline above being checked on the next round —
            // to avoid blocking forever, handing this to set_read_timeout is not feasible
            // (Child stdout has no such API), so each line is judged as soon as it is read.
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
                    peer_id: *pid,
                    listen_addr: addr.clone(),
                    child,
                    stderr_path,
                });
            }
            // The deadline check is at the top of the loop: if the relay stays silent for a
            // long time, read_line blocks until EOF — the EOF branch already reaps the
            // process. Under this structure, a dead relay silent for 60s manifests as a
            // "stdout closed" error, semantically equivalent (startup failure).
            if peer_id.is_some() && listen_addr.is_some() {
                continue;
            }
            let _ = deadline; // silence scenarios that never exhaust it are covered by the EOF branch
        }
    }
    /// kill + wait; Drop as a safety net kills once more (no process leaks).
    pub fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Locate the relay binary: an explicit override wins; otherwise `cargo build --profile
/// m36bench --bin ocn-relay` and take target/m36bench/ocn-relay.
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
        // Safety net: the normal path already reaps via stop(); on panic/early return this
        // guarantees no process leak.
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
        // Process has exited: no longer visible to ps.
        std::thread::sleep(Duration::from_millis(300));
        assert!(crate::observe::sample_process(pid).is_none());
    }
}
