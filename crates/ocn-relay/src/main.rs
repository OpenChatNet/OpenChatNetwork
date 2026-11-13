use std::error::Error;
use std::io::Write;
use std::path::{Path, PathBuf};

use libp2p::Multiaddr;
use ocn_relay::{spawn, RelayConfig, SchedulerConfig};
use tracing_subscriber::EnvFilter;

const USAGE: &str = "usage: ocn-relay --data-dir <dir> [--listen <multiaddr>]... [--bootstrap <multiaddr>]...";

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with_writer(std::io::stderr)
        .init();

    let args = parse_args(std::env::args().skip(1))?;
    let identity_dir = args.data_dir.join("identity");
    let database_dir = args.data_dir.join("database");
    create_private_dir(&args.data_dir)?;
    create_private_dir(&identity_dir)?;
    create_private_dir(&database_dir)?;

    let secret = load_or_create_node_key(&identity_dir.join("node.key"))?;
    let handle = spawn(RelayConfig {
        secret,
        listen: args.listen,
        bootstrap: args.bootstrap,
        store_path: database_dir.join("relay.db"),
        scheduler: SchedulerConfig::default(),
    })
    .await?;

    let mut out = std::io::stdout();
    writeln!(out, "peer_id {}", handle.peer_id())?;
    for addr in handle.addresses() {
        writeln!(out, "listening {addr}")?;
    }
    out.flush()?;

    tokio::signal::ctrl_c().await?;
    handle.shutdown().await;
    Ok(())
}

struct Args {
    data_dir: PathBuf,
    listen: Vec<Multiaddr>,
    bootstrap: Vec<Multiaddr>,
}

fn parse_args(mut args: impl Iterator<Item = String>) -> Result<Args, String> {
    let mut data_dir = None;
    let mut listen = Vec::new();
    let mut bootstrap = Vec::new();
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| format!("missing value for {flag}\n{USAGE}"))?;
        match flag.as_str() {
            "--data-dir" => data_dir = Some(PathBuf::from(value)),
            "--listen" => listen.push(value.parse().map_err(|e| format!("bad --listen: {e}"))?),
            "--bootstrap" => bootstrap.push(value.parse().map_err(|e| format!("bad --bootstrap: {e}"))?),
            other => return Err(format!("unknown flag {other}\n{USAGE}")),
        }
    }
    Ok(Args {
        data_dir: data_dir.ok_or_else(|| format!("--data-dir is required\n{USAGE}"))?,
        listen,
        bootstrap,
    })
}

fn load_or_create_node_key(path: &Path) -> Result<[u8; 32], Box<dyn Error + Send + Sync>> {
    if path.exists() {
        let bytes = std::fs::read(path)?;
        return Ok(bytes.as_slice().try_into().map_err(|_| "node.key must be 32 bytes")?);
    }
    let secret: [u8; 32] = rand::random();
    write_owner_only(path, &secret)?;
    Ok(secret)
}

#[cfg(unix)]
fn create_private_dir(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    std::fs::DirBuilder::new().recursive(true).mode(0o700).create(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn create_private_dir(path: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(path)
}

#[cfg(unix)]
fn write_owner_only(path: &Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(data)
}

#[cfg(not(unix))]
fn write_owner_only(path: &Path, data: &[u8]) -> std::io::Result<()> {
    std::fs::write(path, data)
}
