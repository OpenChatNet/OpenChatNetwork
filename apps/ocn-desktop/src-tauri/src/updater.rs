//! Desktop updater (secure auto-update V1 spec §4-§5): signed-manifest
//! checks, streamed installer downloads, and the one local package the
//! shell agrees to open. Nothing here takes a path from the frontend.

use std::{
    io::{self, Read},
    sync::Arc,
    time::Duration,
};

use serde::Serialize;

/// `seq` of the manifest that announced the version this build ships.
/// Bumped with every release commit; a manifest must be newer than it.
pub const BUILD_UPDATE_SEQ: u64 = 1;
/// The startup check waits this long, behind the first screen and the relay sync.
pub const STARTUP_DELAY: Duration = Duration::from_secs(30);
/// The release's own manifest (spec §0 J: one address).
pub const MANIFEST_URLS: &[&str] =
    &["https://github.com/OpenChatNet/OpenChatNetwork/releases/latest/download/latest.json"];
/// Every state change is emitted under this name.
pub const EVENT: &str = "app://update";

pub const ERR_NETWORK: &str = "update.network";
pub const ERR_EXPIRED: &str = "update.expired";
pub const ERR_MANIFEST: &str = "update.manifest";
pub const ERR_DOWNLOAD: &str = "update.download";
pub const ERR_BUSY: &str = "update.busy";
pub const ERR_NOTHING: &str = "update.nothing";
pub const ERR_OPEN: &str = "update.open";

/// A fixed string: no version, architecture, language or other identifier.
const USER_AGENT: &str = "OCN-Updater/1";
/// Baseline 3. GitHub's asset redirect needs one hop.
const MAX_REDIRECTS: u32 = 5;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// A connection that goes silent longer than this is treated as cut.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const MANIFEST_TIMEOUT: Duration = Duration::from_secs(20);
const INSTALLER_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// The version the updater compares a manifest against (spec §5.3).
pub fn app_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// The updater's answer to a command and the payload of `EVENT` (spec §5.2).
/// No variant carries a path: the package is opened, never named, by the page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum UpdateDto {
    Idle,
    Checking,
    #[serde(rename = "none")]
    None_,
    Available {
        version: String,
        size: u64,
        notes_zh: String,
        notes_en: String,
    },
    Downloading {
        version: String,
        size: u64,
        received: u64,
    },
    Ready {
        version: String,
        size: u64,
    },
    Failed {
        error: &'static str,
        can_download: bool,
    },
}

/// What a request is for, which decides its overall time budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Budget {
    Manifest,
    Installer,
}

impl Budget {
    fn timeout(self) -> Duration {
        match self {
            Budget::Manifest => MANIFEST_TIMEOUT,
            Budget::Installer => INSTALLER_TIMEOUT,
        }
    }
}

/// The network, as the state machine sees it: one address, one body. The
/// production implementation is ureq; tests answer from memory, so no
/// state-machine test touches the network.
pub trait Transport: Send + Sync + 'static {
    fn open(&self, url: &str, budget: Budget) -> io::Result<Box<dyn Read + Send>>;
}

/// Spec §4.1: one constructor for the manifest request and the installer
/// download. https only, at most five redirects, a fixed user agent.
pub fn agent_config() -> ureq::config::Config {
    ureq::Agent::config_builder()
        .https_only(true)
        .max_redirects(MAX_REDIRECTS)
        .user_agent(USER_AGENT)
        .timeout_connect(Some(CONNECT_TIMEOUT))
        .timeout_per_read(Some(READ_TIMEOUT))
        .tls_config(tls_config())
        .build()
}

/// rustls with ring as the crypto provider and the built-in webpki roots.
/// With `rustls-no-provider` ureq brings no provider of its own, so it
/// has to be injected here or it panics at the first handshake.
fn tls_config() -> ureq::tls::TlsConfig {
    ureq::tls::TlsConfig::builder()
        .unversioned_rustls_crypto_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .build()
}

/// The production transport.
pub struct UreqTransport {
    agent: ureq::Agent,
}

impl UreqTransport {
    pub fn new() -> Self {
        Self { agent: agent_config().new_agent() }
    }
}

impl Default for UreqTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl Transport for UreqTransport {
    fn open(&self, url: &str, budget: Budget) -> io::Result<Box<dyn Read + Send>> {
        // A non-2xx status is an error here (`call` returns it as `ureq::Error`).
        let response = self
            .agent
            .get(url)
            .config()
            .timeout_global(Some(budget.timeout()))
            .build()
            .call()
            .map_err(io::Error::other)?;
        Ok(Box::new(response.into_body().into_reader()))
    }
}

#[cfg(test)]
mod transport_tests {
    use super::*;

    /// Baseline 3: both the request and every redirect stay on https, and
    /// a redirect chain ends after five hops.
    #[test]
    fn every_request_is_https_only_and_follows_at_most_five_redirects() {
        let config = agent_config();
        assert!(config.https_only(), "a redirect down to http:// must be refused");
        assert_eq!(config.max_redirects(), MAX_REDIRECTS);
    }

    #[test]
    fn an_http_address_is_refused_before_any_connection() {
        // Nothing listens there: the refusal comes from the scheme, not the port.
        let transport = UreqTransport::new();
        assert!(transport.open("http://127.0.0.1:9/latest.json", Budget::Manifest).is_err());
    }

    /// Real network, by hand only: `cargo test -p ocn-desktop live_tls -- --ignored`.
    /// Proves rustls + ring + webpki-roots shake hands on this machine.
    #[test]
    #[ignore = "needs the network"]
    fn live_tls_handshake_with_ring_and_webpki_roots() {
        let transport = UreqTransport::new();
        let mut reader = transport.open("https://github.com/", Budget::Manifest).expect("handshake");
        let mut head = [0u8; 64];
        assert!(reader.read(&mut head).expect("body") > 0);
    }
}
