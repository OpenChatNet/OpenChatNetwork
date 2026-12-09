//! Full docs/03 §10 config.toml schema. The whole schema parses (unknown
//! fields are hard errors via `deny_unknown_fields`), but only the fields
//! absent from `unwired_fields()` take effect today; that list feeds the
//! "accepted but not wired" startup warning in `run`.

use std::path::Path;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileConfig {
    pub relay: RelaySection,
    pub network: NetworkSection,
    pub discovery: DiscoverySection,
    pub gossipsub: GossipsubSection,
    pub cache: CacheSection,
    pub limits: LimitsSection,
    pub admin: AdminSection,
    #[serde(default)]
    pub blob: BlobSection,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelaySection {
    pub name: String,
    pub role: String, // "public" | "auto" | "private" | "lan"
    pub operator_id: String,
    pub region: String,
    pub data_dir: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkSection {
    pub listen_addresses: Vec<String>,
    /// docs/13 §4.1 item 1: public multiaddrs to announce when the NIC only
    /// shows an internal one (cloud host, Docker, manual port forward).
    /// Empty = advertise the routable listen addresses.
    #[serde(default)]
    pub external_addresses: Vec<String>,
    pub enable_quic: bool,
    pub enable_tcp: bool,
    /// docs/13 §9.2: answer mDNS so LAN clients find this relay without an
    /// address. Unset follows `relay.role`: on for `lan` and `auto`, off for
    /// `public` and `private`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_mdns: Option<bool>,
    /// docs/13 §9.4: ask the NAT gateway (UPnP/IGD) to forward the listen
    /// ports. Only meaningful for `relay.role = auto` — `validate()`
    /// rejects it for every other role. Off by default: it opens ports on
    /// the operator's router, which has to be an explicit decision.
    #[serde(default)]
    pub enable_upnp: bool,
    /// docs/13 §4.1 item 2: run AutoNAT — probe our own addresses as a
    /// client; reachable roles also answer other nodes' probes. A watchdog
    /// for `role = public`, the gate for `role = auto`.
    #[serde(default = "default_true")]
    pub enable_autonat: bool,
    pub enable_circuit_relay_server: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiscoverySection {
    pub enabled: bool,
    pub bootstrap_nodes: Vec<String>,
    pub advertisement_ttl_seconds: u64,
    pub refresh_interval_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GossipsubSection {
    pub mesh_n: u64,
    pub mesh_n_low: u64,
    pub mesh_n_high: u64,
    pub heartbeat_interval_ms: u64,
    pub duplicate_cache_seconds: u64,
    pub anti_entropy_interval_seconds: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheSection {
    pub max_total_size_mb: u64,
    pub max_route_size_mb: u64,
    pub default_message_ttl_seconds: u64,
    pub dedup_ttl_seconds: u64,
    pub cleanup_interval_seconds: u64,
    pub max_sync_messages: u64,
    pub max_sync_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitsSection {
    pub max_connections: u64,
    pub max_active_routes: u64,
    pub max_message_size_bytes: u64,
    pub peer_rate_limit_msg_per_sec: u64,
    pub route_rate_limit_msg_per_sec: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdminSection {
    pub enabled: bool,
    pub bind: String, // SocketAddr string; loopback only by default
}

/// docs/15 §3.7: the temporary blob store. The whole section may be absent
/// from a config file; it then takes `BlobSection::default()`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BlobSection {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_blob_file_mb")]
    pub max_file_size_mb: u64,
    #[serde(default = "default_blob_total_mb")]
    pub max_total_size_mb: u64,
    #[serde(default = "default_blob_route_mb")]
    pub max_route_size_mb: u64,
    #[serde(default = "default_blob_ttl")]
    pub ttl_seconds: u64,
}

fn default_blob_file_mb() -> u64 {
    50
}

fn default_blob_total_mb() -> u64 {
    2048
}

fn default_blob_route_mb() -> u64 {
    200
}

fn default_blob_ttl() -> u64 {
    86_400
}

impl Default for BlobSection {
    fn default() -> Self {
        BlobSection {
            enabled: true,
            max_file_size_mb: default_blob_file_mb(),
            max_total_size_mb: default_blob_total_mb(),
            max_route_size_mb: default_blob_route_mb(),
            ttl_seconds: default_blob_ttl(),
        }
    }
}

impl Default for FileConfig {
    fn default() -> Self {
        FileConfig {
            relay: RelaySection {
                name: "ocn-relay".into(),
                role: "public".into(),
                operator_id: String::new(),
                region: String::new(),
                data_dir: "./ocn-relay-data".into(),
            },
            network: NetworkSection {
                listen_addresses: vec![
                    "/ip4/0.0.0.0/udp/4001/quic-v1".into(),
                    "/ip4/0.0.0.0/tcp/4002".into(),
                    "/ip6/::/udp/4001/quic-v1".into(),
                ],
                external_addresses: Vec::new(),
                enable_quic: true,
                enable_tcp: true,
                enable_mdns: None,
                enable_upnp: false,
                enable_autonat: true,
                enable_circuit_relay_server: false,
            },
            discovery: DiscoverySection {
                enabled: true,
                bootstrap_nodes: Vec::new(),
                advertisement_ttl_seconds: 1800,
                refresh_interval_seconds: 600,
            },
            gossipsub: GossipsubSection {
                mesh_n: 6,
                mesh_n_low: 4,
                mesh_n_high: 12,
                heartbeat_interval_ms: 1000,
                duplicate_cache_seconds: 120,
                anti_entropy_interval_seconds: 60,
            },
            cache: CacheSection {
                max_total_size_mb: 512,
                max_route_size_mb: 32,
                default_message_ttl_seconds: 600,
                dedup_ttl_seconds: 120,
                cleanup_interval_seconds: 30,
                max_sync_messages: 100,
                max_sync_bytes: 1_048_576,
            },
            limits: LimitsSection {
                max_connections: 500,
                max_active_routes: 2000,
                max_message_size_bytes: 1_048_576,
                peer_rate_limit_msg_per_sec: 20,
                route_rate_limit_msg_per_sec: 100,
            },
            admin: AdminSection { enabled: true, bind: "127.0.0.1:9090".into() },
            blob: BlobSection::default(),
        }
    }
}

impl FileConfig {
    /// Load and validate a config file. The error string always contains the
    /// file path so `run`/`doctor` failures are self-explaining.
    pub fn load(path: &Path) -> Result<FileConfig, String> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("cannot read config {}: {e}", path.display()))?;
        let cfg: FileConfig = toml::from_str(&text)
            .map_err(|e| format!("invalid config {}: {e}", path.display()))?;
        cfg.validate().map_err(|e| format!("invalid config {}: {e}", path.display()))?;
        Ok(cfg)
    }

    /// Cross-field checks that serde cannot express.
    pub fn validate(&self) -> Result<(), String> {
        let role = crate::reachability::RelayRole::parse(&self.relay.role)
            .ok_or_else(|| format!("relay.role must be public|auto|private|lan, got {}", self.relay.role))?;
        for addr in self.network.listen_addresses.iter().chain(&self.discovery.bootstrap_nodes) {
            addr.parse::<libp2p::Multiaddr>()
                .map_err(|e| format!("bad multiaddr {addr}: {e}"))?;
        }
        // docs/13 §4.1: an external address is what clients on the internet
        // dial — reject the two ways of getting it wrong at startup instead
        // of leaving every dial to time out.
        for text in &self.network.external_addresses {
            let addr = text
                .parse::<libp2p::Multiaddr>()
                .map_err(|e| format!("bad multiaddr {text}: {e}"))?;
            if ocn_net::swarm::multiaddr_without_peer(&addr) != addr {
                return Err(format!(
                    "network.external_addresses entry {text} must not carry a /p2p segment: identify appends this relay's own PeerId"
                ));
            }
            if !crate::reachability::is_publicly_routable(&addr) {
                return Err(format!(
                    "network.external_addresses entry {text} is not publicly routable (loopback, private, link-local or reserved)"
                ));
            }
        }
        if self.network.enable_circuit_relay_server
            && role != crate::reachability::RelayRole::Public
        {
            return Err(
                "network.enable_circuit_relay_server requires relay.role = public".to_string(),
            );
        }
        if self.network.enable_upnp && role != crate::reachability::RelayRole::Auto {
            return Err("network.enable_upnp requires relay.role = auto".to_string());
        }
        let admin_addr = self
            .admin
            .bind
            .parse::<std::net::SocketAddr>()
            .map_err(|e| format!("bad admin.bind {}: {e}", self.admin.bind))?;
        if !admin_addr.ip().is_loopback() {
            return Err(format!(
                "admin.bind must be a loopback address (got {}); refusing to expose admin API externally",
                self.admin.bind
            ));
        }
        let (ttl_min, ttl_max) = crate::blob::BLOB_TTL_RANGE_SECONDS;
        if !(ttl_min..=ttl_max).contains(&self.blob.ttl_seconds) {
            return Err(format!("blob.ttl_seconds must be in {ttl_min}..={ttl_max}, got {}", self.blob.ttl_seconds));
        }
        let file_mb_limit = crate::blob::BLOB_MAX_FILE_SIZE_MB_LIMIT;
        if self.blob.max_file_size_mb == 0 || self.blob.max_file_size_mb > file_mb_limit {
            return Err(format!(
                "blob.max_file_size_mb must be in 1..={file_mb_limit}, got {}",
                self.blob.max_file_size_mb
            ));
        }
        if self.blob.max_route_size_mb > self.blob.max_total_size_mb {
            return Err(format!(
                "blob.max_route_size_mb ({}) must not exceed blob.max_total_size_mb ({})",
                self.blob.max_route_size_mb, self.blob.max_total_size_mb
            ));
        }
        Ok(())
    }

    /// Serialize for `config init` output.
    pub fn to_toml_string(&self) -> String {
        toml::to_string_pretty(self).expect("FileConfig is fully serializable")
    }

    /// M3.6.4: map the docs/03 schema onto the runtime `ResourceLimits`.
    /// Cache quotas are stored in MB and converted to bytes; rate limits and
    /// ceilings pass through with type adjustments.
    pub fn limits_config(&self) -> crate::node::ResourceLimits {
        crate::node::ResourceLimits {
            peer_rate_limit_msg_per_sec: self.limits.peer_rate_limit_msg_per_sec as u32,
            route_rate_limit_msg_per_sec: self.limits.route_rate_limit_msg_per_sec as u32,
            max_route_bytes: self.cache.max_route_size_mb * 1024 * 1024,
            max_total_bytes: self.cache.max_total_size_mb * 1024 * 1024,
            max_active_routes: self.limits.max_active_routes as usize,
            max_connections: self.limits.max_connections as u32,
        }
    }

    /// docs/13 Phase 1: map the schema onto the runtime discovery settings.
    /// Call only after `validate` (the role and every address parse).
    pub fn discovery_settings(&self) -> crate::reachability::DiscoverySettings {
        crate::reachability::DiscoverySettings {
            role: crate::reachability::RelayRole::parse(&self.relay.role).expect("validated"),
            external_addresses: self
                .network
                .external_addresses
                .iter()
                .map(|a| a.parse().expect("validated"))
                .collect(),
            autonat: self.network.enable_autonat,
            mdns: self.network.enable_mdns,
            upnp: self.network.enable_upnp,
            ..crate::reachability::DiscoverySettings::default()
        }
    }

    /// docs/15 §3.7: map the section onto the runtime settings. The
    /// directory is left empty on purpose: `run` points it at
    /// `<data_dir>/blobs`.
    pub fn blob_config(&self) -> crate::blob::BlobConfig {
        crate::blob::BlobConfig {
            enabled: self.blob.enabled,
            dir: Path::new("").to_path_buf(),
            max_file_size_mb: self.blob.max_file_size_mb,
            max_total_size_mb: self.blob.max_total_size_mb,
            max_route_size_mb: self.blob.max_route_size_mb,
            ttl_seconds: self.blob.ttl_seconds,
        }
    }

    /// Known schema fields that parse but have no effect yet. `run` logs one
    /// warning per entry at startup. Extend/shorten as wiring lands.
    pub fn unwired_fields(&self) -> Vec<&'static str> {
        vec![
            "relay.operator_id",
            "relay.region",
            "network.enable_quic",
            "network.enable_tcp",
            "network.enable_circuit_relay_server",
            "discovery.enabled",
            "discovery.advertisement_ttl_seconds",
            "discovery.refresh_interval_seconds",
            "gossipsub.*",
            "cache.default_message_ttl_seconds",
            "cache.dedup_ttl_seconds",
            "cache.cleanup_interval_seconds",
            "cache.max_sync_messages",
            "cache.max_sync_bytes",
            "limits.max_message_size_bytes",
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reachability::RelayRole;
    use std::path::PathBuf;

    const SAMPLE: &str = r#"
[relay]
name = "ocn-public-relay-01"
role = "public"
operator_id = "org.example.op1"
region = "ap-east"
data_dir = "./ocn-relay-data"

[network]
listen_addresses = [
    "/ip4/0.0.0.0/udp/4001/quic-v1",
    "/ip4/0.0.0.0/tcp/4002",
    "/ip6/::/udp/4001/quic-v1"
]
external_addresses = []
enable_autonat = true
enable_quic = true
enable_tcp = true
enable_mdns = true
enable_circuit_relay_server = false

[discovery]
enabled = true
bootstrap_nodes = []
advertisement_ttl_seconds = 1800
refresh_interval_seconds = 600

[gossipsub]
mesh_n = 6
mesh_n_low = 4
mesh_n_high = 12
heartbeat_interval_ms = 1000
duplicate_cache_seconds = 120
anti_entropy_interval_seconds = 60

[cache]
max_total_size_mb = 512
max_route_size_mb = 32
default_message_ttl_seconds = 600
dedup_ttl_seconds = 120
cleanup_interval_seconds = 30
max_sync_messages = 100
max_sync_bytes = 1048576

[limits]
max_connections = 500
max_active_routes = 2000
max_message_size_bytes = 1048576
peer_rate_limit_msg_per_sec = 20
route_rate_limit_msg_per_sec = 100

[admin]
enabled = true
bind = "127.0.0.1:9090"
"#;

    #[test]
    fn full_spec_sample_parses() {
        let cfg: FileConfig = toml::from_str(SAMPLE).expect("sample must parse");
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.relay.name, "ocn-public-relay-01");
        assert_eq!(cfg.network.listen_addresses.len(), 3);
        assert_eq!(cfg.admin.bind, "127.0.0.1:9090");
    }

    #[test]
    fn unknown_field_is_rejected() {
        let bad = SAMPLE.replace("[admin]", "[admin]\nnonsense = 1");
        let err = toml::from_str::<FileConfig>(&bad).unwrap_err().to_string();
        assert!(err.contains("nonsense"), "error must name the field: {err}");
    }

    #[test]
    fn defaults_match_docs_03() {
        let cfg = FileConfig::default();
        assert_eq!(cfg.cache.max_total_size_mb, 512);
        assert_eq!(cfg.limits.max_connections, 500);
        assert_eq!(cfg.gossipsub.mesh_n, 6);
        assert_eq!(cfg.discovery.advertisement_ttl_seconds, 1800);
        assert_eq!(cfg.admin.bind, "127.0.0.1:9090");
        assert!(cfg.admin.enabled);
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn round_trip_through_toml_string() {
        let cfg = FileConfig::default();
        let text = cfg.to_toml_string();
        let back: FileConfig = toml::from_str(&text).expect("generated config must parse");
        assert!(back.validate().is_ok());
    }

    #[test]
    fn config_written_before_phase_1_still_parses() {
        // The seed relay's config.toml predates the two Phase 1 keys.
        let old = SAMPLE.replace("external_addresses = []\n", "").replace("enable_autonat = true\n", "");
        assert!(!old.contains("external_addresses") && !old.contains("enable_autonat"));
        let cfg: FileConfig = toml::from_str(&old).expect("pre-Phase-1 config must parse");
        assert!(cfg.validate().is_ok());
        let settings = cfg.discovery_settings();
        assert_eq!(settings.role, RelayRole::Public);
        assert!(settings.external_addresses.is_empty());
        assert!(settings.autonat, "AutoNAT is on by default as a watchdog for role = public");
    }

    #[test]
    fn a_config_written_before_the_blob_section_parses_with_the_blob_defaults() {
        assert!(!SAMPLE.contains("[blob]"));
        let cfg: FileConfig = toml::from_str(SAMPLE).expect("sample must parse");
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.blob, BlobSection::default());
    }

    #[test]
    fn blob_defaults_match_docs_15() {
        let blob = BlobSection::default();
        assert!(blob.enabled);
        assert_eq!(
            (blob.max_file_size_mb, blob.max_total_size_mb, blob.max_route_size_mb, blob.ttl_seconds),
            (50, 2048, 200, 86_400)
        );
    }

    #[test]
    fn the_blob_section_parses_and_maps_onto_the_runtime_config() {
        let text = SAMPLE.replace(
            "[admin]",
            "[blob]\nenabled = false\nmax_file_size_mb = 20\nmax_total_size_mb = 1024\nmax_route_size_mb = 100\nttl_seconds = 3600\n\n[admin]",
        );
        let cfg: FileConfig = toml::from_str(&text).expect("blob section must parse");
        assert!(cfg.validate().is_ok());
        let blob = cfg.blob_config();
        assert!(!blob.enabled);
        assert_eq!(
            (blob.max_file_size_mb, blob.max_total_size_mb, blob.max_route_size_mb, blob.ttl_seconds),
            (20, 1024, 100, 3600)
        );
        assert_eq!(blob.dir, PathBuf::new(), "`run` fills in the data directory");
        assert_eq!(blob.limits().ttl_ms, 3_600_000);
    }

    #[test]
    fn blob_values_out_of_range_are_rejected_with_the_field_named() {
        for (line, needle) in [
            ("ttl_seconds = 3599", "blob.ttl_seconds"),
            ("ttl_seconds = 604801", "blob.ttl_seconds"),
            ("max_file_size_mb = 0", "blob.max_file_size_mb"),
            ("max_file_size_mb = 1025", "blob.max_file_size_mb"),
            ("max_route_size_mb = 4096", "blob.max_route_size_mb"),
        ] {
            let text = format!("{SAMPLE}\n[blob]\n{line}\n");
            let err = toml::from_str::<FileConfig>(&text).unwrap().validate().unwrap_err();
            assert!(err.contains(needle), "{line}: {err}");
        }
    }

    #[test]
    fn a_key_the_blob_section_does_not_have_is_refused() {
        // This is how a binary from before the section meets the whole of
        // it: the order to upgrade in is the binary first, the config after.
        let text = format!("{SAMPLE}\n[blob]\nmax_file_mb = 20\n");
        let err = toml::from_str::<FileConfig>(&text).unwrap_err().to_string();
        assert!(err.contains("unknown field") && err.contains("max_file_mb"), "the error must name the field: {err}");
    }

    #[test]
    fn auto_role_is_accepted_and_mapped() {
        let text = SAMPLE.replace("role = \"public\"", "role = \"auto\"");
        let cfg: FileConfig = toml::from_str(&text).expect("auto role must parse");
        assert!(cfg.validate().is_ok());
        assert_eq!(cfg.discovery_settings().role, RelayRole::Auto);
        let text = SAMPLE.replace("role = \"public\"", "role = \"Public\"");
        let err = toml::from_str::<FileConfig>(&text).unwrap().validate().unwrap_err();
        assert!(err.contains("relay.role must be public|auto|private|lan"), "{err}");
    }

    #[test]
    fn external_addresses_map_to_multiaddrs() {
        let text = SAMPLE.replace(
            "external_addresses = []",
            "external_addresses = [\"/dns4/relay.example.com/udp/4001/quic-v1\", \"/ip4/1.2.3.4/udp/4001/quic-v1\"]",
        );
        let cfg: FileConfig = toml::from_str(&text).unwrap();
        assert!(cfg.validate().is_ok());
        let settings = cfg.discovery_settings();
        assert_eq!(settings.external_addresses.len(), 2);
        assert_eq!(settings.external_addresses[0].to_string(), "/dns4/relay.example.com/udp/4001/quic-v1");
    }

    #[test]
    fn external_addresses_reject_unroutable_addresses_and_p2p_segments() {
        for (bad, needle) in [
            ("/ip4/192.168.1.10/udp/4001/quic-v1", "not publicly routable"),
            ("/ip4/127.0.0.1/udp/4001/quic-v1", "not publicly routable"),
            ("/ip4/0.0.0.0/udp/4001/quic-v1", "not publicly routable"),
            ("/ip6/::/udp/4001/quic-v1", "not publicly routable"),
            (
                "/ip4/1.2.3.4/udp/4001/quic-v1/p2p/12D3KooWAqws1yPKLKUaezVGLjtW7X152158xUJzvgc1GWrySDQt",
                "/p2p segment",
            ),
            ("nonsense", "bad multiaddr"),
        ] {
            let text = SAMPLE.replace("external_addresses = []", &format!("external_addresses = [\"{bad}\"]"));
            let cfg: FileConfig = toml::from_str(&text).unwrap();
            let err = cfg.validate().unwrap_err();
            assert!(err.contains(needle), "{bad}: {err}");
        }
    }

    #[test]
    fn circuit_relay_server_requires_public_role() {
        let text = SAMPLE.replace("enable_circuit_relay_server = false", "enable_circuit_relay_server = true");
        assert!(toml::from_str::<FileConfig>(&text).unwrap().validate().is_ok());
        let text = text.replace("role = \"public\"", "role = \"auto\"");
        let err = toml::from_str::<FileConfig>(&text).unwrap().validate().unwrap_err();
        assert!(err.contains("requires relay.role = public"), "{err}");
    }

    #[test]
    fn enable_upnp_is_off_by_default_and_only_for_auto() {
        // docs/13 §9.4: UPnP opens ports on the operator's router — never
        // by default, and only a role that is not a declaration needs it.
        let default: FileConfig = toml::from_str(SAMPLE).expect("sample must parse");
        assert!(!default.network.enable_upnp, "off unless asked for");
        let on = SAMPLE.replace(
            "enable_autonat = true",
            "enable_autonat = true\nenable_upnp = true",
        );
        for role in ["public", "private", "lan"] {
            let text = on.replace("role = \"public\"", &format!("role = \"{role}\""));
            let rejected: FileConfig = toml::from_str(&text).expect("sample must parse");
            let error = rejected
                .validate()
                .expect_err("only the auto role may ask for a mapping");
            assert!(
                error.contains("network.enable_upnp requires relay.role = auto"),
                "{role}: {error}"
            );
        }
        let auto: FileConfig = toml::from_str(&on.replace("role = \"public\"", "role = \"auto\""))
            .expect("sample must parse");
        assert!(auto.validate().is_ok());
        assert!(auto.discovery_settings().upnp);
        assert!(
            !default.discovery_settings().upnp,
            "the default flows through"
        );
    }

    #[test]
    fn generated_config_shows_the_upnp_switch_off() {
        // The switch is visible in `config init` output so turning it on is
        // an explicit edit, not a documented incantation.
        let text = FileConfig::default().to_toml_string();
        assert!(text.contains("enable_upnp = false"), "{text}");
    }

    #[test]
    fn relay_role_is_wired_now() {
        let unwired = FileConfig::default().unwired_fields();
        assert!(!unwired.contains(&"relay.role"));
        // Phase 2-A: `network.enable_mdns` starts the mDNS behaviour.
        assert!(!unwired.contains(&"network.enable_mdns"), "{unwired:?}");
        // Phase 2-B: `network.enable_upnp` installs libp2p-upnp and rewrites the listeners.
        assert!(!unwired.contains(&"network.enable_upnp"), "{unwired:?}");
        assert!(unwired.contains(&"network.enable_circuit_relay_server"));
    }

    #[test]
    fn generated_config_carries_the_phase_1_keys() {
        let text = FileConfig::default().to_toml_string();
        assert!(text.contains("external_addresses = []"), "{text}");
        assert!(text.contains("enable_autonat = true"), "{text}");
    }

    #[test]
    fn enable_mdns_follows_the_role_unless_written() {
        // SAMPLE carries the value `config init` wrote before 2026-12-04.
        let unset = SAMPLE.replace("enable_mdns = true\n", "");
        let cfg: FileConfig = toml::from_str(&unset).expect("config without the key must parse");
        assert_eq!(cfg.network.enable_mdns, None);
        let mut lan = cfg.clone();
        lan.relay.role = "lan".into();
        assert!(lan.discovery_settings().mdns_enabled());
        assert!(!cfg.discovery_settings().mdns_enabled(), "public stays off the multicast group");
        // Written explicitly, the operator's word stands, whichever way.
        let written: FileConfig = toml::from_str(SAMPLE).expect("sample must parse");
        assert_eq!(written.network.enable_mdns, Some(true));
        assert!(written.discovery_settings().mdns_enabled());
        let off = SAMPLE.replace("enable_mdns = true", "enable_mdns = false");
        let off: FileConfig = toml::from_str(&off).expect("explicit false must parse");
        assert_eq!(off.network.enable_mdns, Some(false));
    }

    #[test]
    fn generated_config_leaves_enable_mdns_to_the_role() {
        let text = FileConfig::default().to_toml_string();
        assert!(!text.contains("enable_mdns"), "unset follows the role: {text}");
    }

    #[test]
    fn validate_rejects_bad_role_and_bad_multiaddr() {
        let mut cfg = FileConfig::default();
        cfg.relay.role = "super".into();
        assert!(cfg.validate().is_err());
        let mut cfg = FileConfig::default();
        cfg.network.listen_addresses = vec!["not-a-multiaddr".into()];
        assert!(cfg.validate().is_err());
        let mut cfg = FileConfig::default();
        cfg.admin.bind = "not-an-addr".into();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn load_reports_missing_file_path() {
        let err = FileConfig::load(std::path::Path::new("/nonexistent/config.toml")).unwrap_err();
        assert!(err.contains("/nonexistent/config.toml"), "error names the file: {err}");
    }

    #[test]
    fn limits_config_maps_mb_to_bytes_and_keeps_rates() {
        let mut file = FileConfig::default();
        file.cache.max_route_size_mb = 2;
        file.cache.max_total_size_mb = 7;
        file.limits.peer_rate_limit_msg_per_sec = 33;
        file.limits.route_rate_limit_msg_per_sec = 44;
        file.limits.max_active_routes = 12;
        file.limits.max_connections = 61;
        let limits = file.limits_config();
        assert_eq!(limits.max_route_bytes, 2 * 1024 * 1024);
        assert_eq!(limits.max_total_bytes, 7 * 1024 * 1024);
        assert_eq!(limits.peer_rate_limit_msg_per_sec, 33);
        assert_eq!(limits.route_rate_limit_msg_per_sec, 44);
        assert_eq!(limits.max_active_routes, 12);
        assert_eq!(limits.max_connections, 61);
    }

    #[test]
    fn defaults_match_docs_03_limits() {
        let limits = crate::node::ResourceLimits::default();
        assert_eq!(limits.peer_rate_limit_msg_per_sec, 20);
        assert_eq!(limits.route_rate_limit_msg_per_sec, 100);
        assert_eq!(limits.max_route_bytes, 32 * 1024 * 1024);
        assert_eq!(limits.max_total_bytes, 512 * 1024 * 1024);
        assert_eq!(limits.max_active_routes, 2000);
        assert_eq!(limits.max_connections, 500);
    }
}
