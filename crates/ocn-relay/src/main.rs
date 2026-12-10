//! Thin CLI entry: parse the subcommand, dispatch. All daemon/config/admin
//! assembly lives in the library; this file only wires stdio + exit codes.

use std::error::Error;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use libp2p::{Multiaddr, PeerId};
use ocn_net::swarm::keypair_from_secret;
use ocn_relay::admin::spawn_admin;
use ocn_relay::cli::{self, Command};
use ocn_relay::config::FileConfig;
use ocn_relay::http::{admin_get, QueryError};
use ocn_relay::reachability::{DiscoverySettings, RelayRole};
use ocn_relay::{spawn, DeadPeerConfig, RelayConfig, SchedulerConfig};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")))
        .with_writer(std::io::stderr)
        .init();

    let command = cli::parse(&std::env::args().skip(1).collect::<Vec<_>>())?;
    match command {
        Command::ConfigInit { data_dir } => config_init(data_dir.map(PathBuf::from)),
        Command::IdentityShow { data_dir } => identity_show(data_dir.map(PathBuf::from)),
        Command::Run { config, data_dir, listen, bootstrap } => {
            run_daemon(config.map(PathBuf::from), data_dir.map(PathBuf::from), listen, bootstrap).await
        }
        Command::Status { config } => query(config.as_deref(), "status", "/admin/v1/health").await,
        Command::Peers { config } => query(config.as_deref(), "peers", "/admin/v1/peers").await,
        Command::Routes { config } => query(config.as_deref(), "routes", "/admin/v1/routes").await,
        Command::Doctor { config } => doctor(config.as_deref()).await,
    }
}

/// Effective admin bind: only when a config file is given AND admin.enabled.
/// Legacy flag-only mode (ocn-bench) never binds admin.
fn resolve_admin(config_path: Option<&Path>) -> Result<Option<SocketAddr>, String> {
    match config_path {
        Some(path) => {
            let file = FileConfig::load(path)?;
            Ok(if file.admin.enabled { Some(file.admin.bind.parse().unwrap()) } else { None })
        }
        None => Ok(None),
    }
}

/// The admin API has no authentication: binding it anywhere but loopback
/// exposes an unauthenticated /shutdown and /peers. Loopback is the default
/// and the only silently-accepted bind.
fn admin_exposure_warning(bind: SocketAddr) -> Option<&'static str> {
    if bind.ip().is_loopback() {
        None
    } else {
        Some("admin API bound on a non-loopback address: /shutdown and /peers are unauthenticated and reachable from the network")
    }
}

/// docs/13 Phase 1: the discovery settings the daemon runs with. Only a
/// config file carries them; flag-only mode (ocn-bench, startup tests) keeps
/// the pre-Phase-1 shape: public, always announced, no probing.
fn discovery_from(file: Option<&FileConfig>) -> DiscoverySettings {
    file.map(FileConfig::discovery_settings).unwrap_or_default()
}

/// docs/15 §3.7: the daemon's blob settings — the file's `[blob]` section
/// read into a `BlobConfig`, or the defaults without a config. The
/// directory is always `<data_dir>/blobs`, next to the message database.
fn blob_from(file: Option<&FileConfig>, data_root: &Path) -> ocn_relay::blob::BlobConfig {
    ocn_relay::blob::BlobConfig {
        dir: data_root.join("blobs"),
        ..file.map(FileConfig::blob_config).unwrap_or_default()
    }
}

/// Startup warnings for a discovery configuration that starts fine but will
/// not do what the operator probably meant.
fn discovery_warnings(settings: &DiscoverySettings, has_bootstrap: bool) -> Vec<&'static str> {
    let mut warnings = Vec::new();
    if settings.role == RelayRole::Auto && !settings.autonat {
        warnings.push(
            "relay.role = auto with network.enable_autonat = false: nothing can confirm a public address, so the relay never announces itself",
        );
    }
    if settings.role == RelayRole::Auto && !has_bootstrap {
        warnings.push(
            "relay.role = auto with no discovery.bootstrap_nodes: there is no AutoNAT server to ask, so the relay never announces itself",
        );
    }
    if settings.mdns == Some(true) && !matches!(settings.role, RelayRole::Lan | RelayRole::Auto) {
        warnings.push(
            "network.enable_mdns = true on a relay whose role is public or private: this is the line `config init` wrote before 2026-12-04, and it now means the relay answers mDNS on every interface; delete the line (or set it to false) unless it should also serve its LAN",
        );
    }
    warnings
}

async fn run_daemon(
    config: Option<PathBuf>,
    data_dir_flag: Option<PathBuf>,
    listen_flags: Vec<String>,
    bootstrap_flags: Vec<String>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let file = match &config {
        Some(path) => Some(FileConfig::load(path)?),
        None => None,
    };
    if let Some(file) = &file {
        for field in file.unwired_fields() {
            tracing::warn!("config field accepted but not wired: {field}");
        }
    }
    let data_root = data_dir_flag
        .or_else(|| file.as_ref().map(|f| PathBuf::from(&f.relay.data_dir)))
        .ok_or_else(|| "no --data-dir and no config with relay.data_dir".to_string())?;
    // Equivalent-to-legacy guarantee: no config, no flags -> no listeners,
    // exactly like the pre-3.3 binary. Flag values replace config values.
    let listen: Vec<Multiaddr> = if listen_flags.is_empty() {
        file.as_ref()
            .map(|f| f.network.listen_addresses.iter().map(|a| a.parse().expect("validated")).collect())
            .unwrap_or_default()
    } else {
        listen_flags.iter().map(|a| a.parse().map_err(|e| format!("bad --listen: {e}"))).collect::<Result<_, _>>()?
    };
    let mut bootstrap: Vec<Multiaddr> = file
        .as_ref()
        .map(|f| f.discovery.bootstrap_nodes.iter().map(|a| a.parse().expect("validated")).collect())
        .unwrap_or_default();
    for addr in &bootstrap_flags {
        bootstrap.push(addr.parse().map_err(|e| format!("bad --bootstrap: {e}"))?);
    }

    let discovery = discovery_from(file.as_ref());
    tracing::info!(
        role = discovery.role.as_str(),
        autonat = discovery.autonat,
        upnp = discovery.upnp_enabled(),
        external_addresses = discovery.external_addresses.len(),
        "relay discovery settings"
    );
    for warning in discovery_warnings(&discovery, !bootstrap.is_empty()) {
        tracing::warn!("{warning}");
    }

    let blob = blob_from(file.as_ref(), &data_root);
    let identity_dir = data_root.join("identity");
    let database_dir = data_root.join("database");
    create_private_dir(&data_root)?;
    create_private_dir(&identity_dir)?;
    create_private_dir(&database_dir)?;
    let secret = load_or_create_node_key(&identity_dir.join("node.key"))?;
    let limits = file.as_ref().map(|f| f.limits_config()).unwrap_or_default();
    let handle = spawn(RelayConfig {
        secret,
        listen,
        bootstrap,
        discovery,
        limits,
        store_path: database_dir.join("relay.db"),
        scheduler: SchedulerConfig::default(),
        route_idle_timeout: std::time::Duration::from_secs(300),
        maintenance_tick: std::time::Duration::from_secs(30),
        dead_peer: DeadPeerConfig::default(),
        blob,
    })
    .await?;

    let mut out = std::io::stdout();
    writeln!(out, "peer_id {}", handle.peer_id())?;
    for addr in handle.addresses() {
        writeln!(out, "listening {addr}")?;
    }
    out.flush()?;

    let admin_stopped = match resolve_admin(config.as_deref()) {
        Ok(Some(bind)) => {
            if let Some(warning) = admin_exposure_warning(bind) {
                tracing::warn!("{warning}");
            }
            let listener = tokio::net::TcpListener::bind(bind)
                .await
                .map_err(|e| format!("admin bind {bind} failed: {e}"))?;
            let (addr, stopped) = spawn_admin(listener, handle.admin_handle(), env!("CARGO_PKG_VERSION"));
            writeln!(out, "admin {addr}")?;
            out.flush()?;
            Some(stopped)
        }
        Ok(None) => None,
        Err(e) => return Err(e.into()),
    };

    // Stop on ctrl_c or on an admin-triggered shutdown (whichever fires
    // first). `handle.shutdown()` is idempotent in both cases: after an
    // admin stop the loop already exited, the oneshot send fails silently,
    // and the JoinHandle await returns immediately.
    if let Some(mut stopped) = admin_stopped {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = &mut stopped => {}
        }
    } else {
        tokio::signal::ctrl_c().await?;
    }
    handle.shutdown().await;
    Ok(())
}

fn config_init(data_dir: Option<PathBuf>) -> Result<(), Box<dyn Error + Send + Sync>> {
    let root = data_dir.unwrap_or_else(|| PathBuf::from("./ocn-relay-data"));
    let config_path = root.join("config.toml");
    if config_path.exists() {
        return Err(format!("refusing to overwrite existing {}", config_path.display()).into());
    }
    create_private_dir(&root)?;
    create_private_dir(&root.join("identity"))?;
    create_private_dir(&root.join("database"))?;
    // The generated config must point at the skeleton it just created, or a
    // later `run --config` would silently use a different data directory.
    let mut file = FileConfig::default();
    file.relay.data_dir = root.display().to_string();
    std::fs::write(&config_path, file.to_toml_string())?;
    println!("wrote {}", config_path.display());
    Ok(())
}

fn identity_show(data_dir: Option<PathBuf>) -> Result<(), Box<dyn Error + Send + Sync>> {
    let root = data_dir.unwrap_or_else(|| PathBuf::from("./ocn-relay-data"));
    let key_path = root.join("identity").join("node.key");
    if !key_path.exists() {
        return Err(format!("no identity at {}; run `ocn-relay run` first", key_path.display()).into());
    }
    let secret: [u8; 32] = std::fs::read(&key_path)?[..].try_into().map_err(|_| "node.key must be 32 bytes")?;
    let keypair = keypair_from_secret(secret);
    println!("peer_id {}", PeerId::from(keypair.public()));
    // keypair_from_secret is always ed25519; to_bytes() is the raw 32-byte key.
    let public = keypair
        .public()
        .try_into_ed25519()
        .expect("keypair_from_secret is always ed25519");
    println!("public_key {}", hex::encode(public.to_bytes()));
    Ok(())
}

async fn query(config: Option<&str>, name: &str, path: &str) -> Result<(), Box<dyn Error + Send + Sync>> {
    let bind = resolve_admin(config.map(Path::new))?
        .unwrap_or_else(|| "127.0.0.1:9090".parse().unwrap());
    match admin_get(bind, path).await {
        Ok(body) => {
            println!("{body}");
            Ok(())
        }
        Err(QueryError::Refused) => {
            Err(format!("cannot reach admin API at {bind}: node not running or admin disabled").into())
        }
        Err(e) => Err(format!("{name} query failed: {e:?}").into()),
    }
}

/// Local self-checks (docs/03 §11.1): config parse, directory permissions,
/// SQLite openability, bootstrap reachability. UDP probes are reported as
/// skipped — a QUIC probe needs a full stack and is out of scope.
async fn doctor(config: Option<&str>) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut failures = 0usize;
    let file = match config {
        Some(path) => match FileConfig::load(Path::new(path)) {

            Ok(file) => {
                println!("ok: config {path} parses and validates");
                Some(file)
            }
            Err(e) => {
                println!("FAIL: {e}");
                failures += 1;
                None
            }
        },
        None => {
            println!("skip: no --config given");
            None
        }
    };
    let data_root = PathBuf::from(file.as_ref().map(|f| f.relay.data_dir.clone()).unwrap_or_else(|| "./ocn-relay-data".into()));
    let mut dirs = vec!["", "identity", "database"];
    // docs/15 §3.7: a relay with blob off never creates the directory.
    if file.as_ref().map(|f| f.blob.enabled).unwrap_or(true) {
        dirs.push("blobs");
    }
    for dir in dirs {
        let path = if dir.is_empty() { data_root.clone() } else { data_root.join(dir) };
        match probe_writable_dir(&path) {
            Ok(()) => println!("ok: {} writable", path.display()),
            Err(e) => {
                println!("FAIL: {}: {e}", path.display());
                failures += 1;
            }
        }
    }
    let db = data_root.join("database").join("relay.db");
    if db.exists() {
        match std::fs::OpenOptions::new().read(true).write(true).open(&db) {
            Ok(_) => println!("ok: {} openable read/write", db.display()),
            Err(e) => {
                println!("FAIL: {}: {e}", db.display());
                failures += 1;
            }
        }
    } else {
        println!("skip: {} does not exist yet", db.display());
    }
    if let Some(file) = &file {
        for addr in &file.discovery.bootstrap_nodes {
            let multi: Multiaddr = addr.parse().expect("validated");
            match probe_tcp(&multi).await {
                ProbeResult::Reachable => println!("ok: bootstrap {addr} reachable"),
                ProbeResult::Unreachable => {
                    println!("FAIL: bootstrap {addr} not reachable");
                    failures += 1;
                }
                ProbeResult::Skipped => println!("skip: bootstrap {addr} (udp probe unsupported)"),
            }
        }
    }
    if failures == 0 {
        println!("doctor: all checks passed");
        Ok(())
    } else {
        Err(format!("doctor: {failures} check(s) failed").into())
    }
}

enum ProbeResult { Reachable, Unreachable, Skipped }

/// Walk the multiaddr; probe the first tcp component (with the preceding
/// ip component) via a 2s TCP connect. Anything else is skipped.
async fn probe_tcp(addr: &Multiaddr) -> ProbeResult {
    use libp2p::multiaddr::Protocol;
    let mut ip: Option<String> = None;
    for component in addr.iter() {
        match component {
            Protocol::Ip4(v4) => ip = Some(v4.to_string()),
            Protocol::Ip6(v6) => ip = Some(v6.to_string()),
            Protocol::Tcp(port) => {
                let Some(host) = ip else { return ProbeResult::Skipped };
                let target = format!("{host}:{port}");
                return match tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    tokio::net::TcpStream::connect(&target),
                )
                .await
                {
                    Ok(Ok(_)) => ProbeResult::Reachable,
                    _ => ProbeResult::Unreachable,
                };
            }
            _ => {}
        }
    }
    ProbeResult::Skipped
}

/// Directory is writable: create it (0700 on unix) if missing, then write
/// and remove a probe file.
fn probe_writable_dir(path: &Path) -> std::io::Result<()> {
    if !path.exists() {
        create_private_dir(path)?;
    }
    let probe = path.join(".doctor-probe");
    std::fs::write(&probe, b"")?;
    std::fs::remove_file(&probe)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_config_file_is_a_clear_error() {
        let err = resolve_admin(Some(Path::new("/nonexistent/config.toml"))).unwrap_err();
        assert!(err.contains("/nonexistent/config.toml"), "error names the file: {err}");
    }

    #[test]
    fn legacy_flags_do_not_start_admin() {
        // No --config -> admin stays off regardless of any default.
        assert_eq!(resolve_admin(None).unwrap(), None);
    }

    #[test]
    fn config_with_admin_disabled_stays_off() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = FileConfig::default();
        file.admin.enabled = false;
        std::fs::write(&path, file.to_toml_string()).unwrap();
        assert_eq!(resolve_admin(Some(&path)).unwrap(), None);
    }

    #[test]
    fn config_init_points_data_dir_at_the_chosen_root() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("relay");
        config_init(Some(root.clone())).unwrap();
        let file = FileConfig::load(&root.join("config.toml")).unwrap();
        assert_eq!(PathBuf::from(&file.relay.data_dir), root);
    }

    #[test]
    fn non_loopback_admin_bind_gets_a_warning() {
        let loopback: SocketAddr = "127.0.0.1:9090".parse().unwrap();
        assert!(admin_exposure_warning(loopback).is_none());
        let exposed: SocketAddr = "0.0.0.0:9090".parse().unwrap();
        let warning = admin_exposure_warning(exposed).expect("non-loopback bind warns");
        assert!(warning.contains("unauthenticated"), "warning: {warning}");
    }

    #[test]
    fn flag_only_mode_is_a_public_role_without_probing() {
        let settings = discovery_from(None);
        assert_eq!(settings.role, RelayRole::Public);
        assert!(!settings.autonat);
        assert!(discovery_warnings(&settings, false).is_empty());
    }

    #[test]
    fn auto_role_without_autonat_or_bootstrap_warns() {
        let mut file = FileConfig::default();
        file.relay.role = "auto".into();
        let settings = discovery_from(Some(&file));
        assert_eq!(settings.role, RelayRole::Auto);
        assert!(discovery_warnings(&settings, true).is_empty(), "autonat on + bootstrap present must not warn");
        let warnings = discovery_warnings(&settings, false);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("no AutoNAT server"), "{warnings:?}");
        file.network.enable_autonat = false;
        let settings = discovery_from(Some(&file));
        let warnings = discovery_warnings(&settings, true);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("enable_autonat = false"), "{warnings:?}");
        assert_eq!(discovery_warnings(&settings, false).len(), 2);
    }

    #[test]
    fn public_role_never_warns_about_discovery() {
        let mut file = FileConfig::default();
        file.network.enable_autonat = false;
        assert!(discovery_warnings(&discovery_from(Some(&file)), false).is_empty());
    }

    #[test]
    fn explicit_mdns_on_a_non_lan_role_is_pointed_out() {
        // `config init` wrote `enable_mdns = true` into every config before
        // 2026-12-04; on a public relay that now means "answer mDNS on every
        // interface", which is worth a line in the startup log.
        let mut file = FileConfig::default();
        file.network.enable_mdns = Some(true);
        let warnings = discovery_warnings(&discovery_from(Some(&file)), false);
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("enable_mdns = true"), "{warnings:?}");
        file.relay.role = "auto".into();
        assert!(discovery_warnings(&discovery_from(Some(&file)), true).is_empty());
        file.relay.role = "lan".into();
        assert!(discovery_warnings(&discovery_from(Some(&file)), false).is_empty());
    }

    #[test]
    fn the_blob_directory_sits_next_to_the_message_database() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut file = FileConfig::default();
        file.blob.enabled = false;
        std::fs::write(&path, file.to_toml_string()).unwrap();
        let file = FileConfig::load(&path).unwrap();
        let root = dir.path().join("relay");
        let blob = blob_from(Some(&file), &root);
        assert!(!blob.enabled);
        assert_eq!(blob.dir, root.join("blobs"));
        assert_eq!(blob.limits().max_file_bytes, 50 * 1024 * 1024);
        let flags_only = blob_from(None, &root);
        assert!(flags_only.enabled, "no config file: the defaults, blob on");
    }
}
