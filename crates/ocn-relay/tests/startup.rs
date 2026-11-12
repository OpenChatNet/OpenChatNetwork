use std::fs::File;
use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

struct RunningRelay {
    child: Child,
    peer_id: String,
    listen: Vec<String>,
}

impl RunningRelay {
    fn start(data_dir: &Path, log: &Path, extra: &[String]) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_ocn-relay"))
            .arg("--data-dir")
            .arg(data_dir)
            .args(["--listen", "/ip4/127.0.0.1/udp/0/quic-v1"])
            .args(extra)
            .env("RUST_LOG", "info")
            .stdout(Stdio::piped())
            .stderr(File::create(log).unwrap())
            .spawn()
            .unwrap();

        let (tx, rx) = mpsc::channel();
        let stdout = child.stdout.take().unwrap();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });

        let deadline = Instant::now() + Duration::from_secs(20);
        let mut peer_id = None;
        let mut listen = Vec::new();
        while Instant::now() < deadline {
            if let Ok(line) = rx.recv_timeout(Duration::from_millis(100)) {
                if let Some(id) = line.strip_prefix("peer_id ") {
                    peer_id = Some(id.to_string());
                } else if let Some(addr) = line.strip_prefix("listening ") {
                    listen.push(addr.to_string());
                }
                if peer_id.is_some() && !listen.is_empty() {
                    break;
                }
            }
        }
        let peer_id = peer_id.unwrap_or_else(|| panic!("relay did not start; log: {}", read(log)));
        RunningRelay { child, peer_id, listen }
    }

    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }

    fn is_running(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }
}

impl Drop for RunningRelay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_default()
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

#[test]
fn fresh_nested_data_dir_is_created_with_owner_only_permissions() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("not").join("yet").join("there");
    let log = root.path().join("relay.log");

    let relay = RunningRelay::start(&data_dir, &log, &[]);

    assert_eq!(mode(&data_dir), 0o700);
    assert_eq!(mode(&data_dir.join("identity")), 0o700);
    assert_eq!(mode(&data_dir.join("database")), 0o700);
    assert_eq!(mode(&data_dir.join("identity").join("node.key")), 0o600);
    assert_eq!(mode(&data_dir.join("database").join("relay.db")), 0o600);
    relay.kill();
}

#[test]
fn restart_after_sigkill_keeps_peer_id_and_database_intact() {
    let root = tempfile::tempdir().unwrap();
    let data_dir: PathBuf = root.path().join("relay");
    let log = root.path().join("relay.log");

    let first = RunningRelay::start(&data_dir, &log, &[]);
    let first_id = first.peer_id.clone();
    first.kill();

    let second = RunningRelay::start(&data_dir, &log, &[]);
    assert_eq!(second.peer_id, first_id, "node key must survive an unclean exit");
    second.kill();

    let db = rusqlite::Connection::open(data_dir.join("database").join("relay.db")).unwrap();
    let integrity: String = db
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
}

#[test]
fn two_relays_start_side_by_side_and_one_can_bootstrap_from_the_other() {
    let root = tempfile::tempdir().unwrap();
    let log_a = root.path().join("a.log");
    let log_b = root.path().join("b.log");

    let a = RunningRelay::start(&root.path().join("a"), &log_a, &[]);
    let a_addr = format!("{}", a.listen[0]);
    let mut b = RunningRelay::start(
        &root.path().join("b"),
        &log_b,
        &["--bootstrap".to_string(), format!("{a_addr}/p2p/{}", a.peer_id)],
    );

    assert_ne!(a.peer_id, b.peer_id);
    thread::sleep(Duration::from_secs(2));
    assert!(a.clone_running_check(), "relay a exited: {}", read(&log_a));
    assert!(b.is_running(), "relay b exited: {}", read(&log_b));
}

impl RunningRelay {
    fn clone_running_check(&self) -> bool {
        Command::new("kill")
            .args(["-0", &self.child.id().to_string()])
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
    }
}
