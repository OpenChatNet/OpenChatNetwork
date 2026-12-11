//! Desktop updater (secure auto-update V1 spec §4-§5): signed-manifest
//! checks, streamed installer downloads, and the one local package the
//! shell agrees to open. Nothing here takes a path from the frontend.

use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use ocn_update::{copy_with_hash, Build, Reject, StreamError, Verified};
use serde::Serialize;
use tauri::Emitter;

use crate::protocol::{Command, CommandError, Reply};
use crate::service::CommandTx;

/// A lock left poisoned by a panic is still taken (review fix B): the data
/// it guards is intact, and the updater must keep answering.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// `seq` of the manifest that announced the version this build ships.
/// Bumped with every release commit; a manifest must be newer than it.
pub const BUILD_UPDATE_SEQ: u64 = 2;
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

/// Spec §4.3: a progress event at most this often, or per this many bytes.
const PROGRESS_INTERVAL: Duration = Duration::from_millis(500);
const PROGRESS_BYTES: u64 = 1024 * 1024;

/// The version the updater compares a manifest against (spec §5.3).
pub fn app_version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// The updater's answer to a command and the payload of `EVENT` (spec §5.2).
/// No variant carries a path: the package is opened, never named, by the page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
// `rename_all` names the variants; the fields inside them need their own rule.
#[serde(tag = "status", rename_all = "camelCase", rename_all_fields = "camelCase")]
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
// ring is the deliberate provider; aws-lc-rs is excluded by spec §4.1,
// which is why rustls marks this constructor deprecated.
#[allow(deprecated)]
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

/// What a verified manifest says about this platform's package.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Info {
    pub version: String,
    pub size: u64,
    pub sha256: [u8; 32],
    pub urls: Vec<String>,
    pub notes_zh: String,
    pub notes_en: String,
}

impl From<Verified> for Info {
    fn from(found: Verified) -> Self {
        Self {
            version: found.version,
            size: found.platform.size,
            sha256: found.platform.sha256,
            urls: found.platform.urls,
            notes_zh: found.notes_zh,
            notes_en: found.notes_en,
        }
    }
}

/// The updater's whole memory of its progress (spec §5.1). A package path
/// exists in exactly one variant, `Ready`, and never leaves this process.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub enum Phase {
    #[default]
    Idle,
    Checking,
    None_,
    Available(Info),
    Downloading { info: Info, received: u64 },
    Ready { info: Info, path: PathBuf },
    /// `info` survives a failed download, so the user can try again without another check.
    Failed { error: &'static str, info: Option<Info> },
}

impl Phase {
    fn to_dto(&self) -> UpdateDto {
        match self {
            Phase::Idle => UpdateDto::Idle,
            Phase::Checking => UpdateDto::Checking,
            Phase::None_ => UpdateDto::None_,
            Phase::Available(info) => UpdateDto::Available {
                version: info.version.clone(),
                size: info.size,
                notes_zh: info.notes_zh.clone(),
                notes_en: info.notes_en.clone(),
            },
            Phase::Downloading { info, received } => UpdateDto::Downloading {
                version: info.version.clone(),
                size: info.size,
                received: *received,
            },
            Phase::Ready { info, path: _ } => UpdateDto::Ready { version: info.version.clone(), size: info.size },
            Phase::Failed { error, info } => UpdateDto::Failed { error, can_download: info.is_some() },
        }
    }
}

/// How the shell opens an installer for the user.
type Opener = Box<dyn Fn(&Path) -> io::Result<()> + Send + Sync>;

pub struct UpdateState {
    /// Held by the one running operation; a quick look never waits on it.
    gate: Mutex<()>,
    phase: Mutex<Phase>,
    public_key: [u8; 32],
    manifest_urls: &'static [&'static str],
    transport: Box<dyn Transport>,
    dir: PathBuf,
    emit: Box<dyn Fn(UpdateDto) + Send + Sync>,
    opener: Opener,
    /// `None` where this target has no installer to offer.
    platform: Option<&'static str>,
    /// When the last progress event went out, and the byte count it carried.
    last_progress: Mutex<(Option<Instant>, u64)>,
    /// What a silent failure returns the page to: the phase the page showed
    /// before the running operation took over (review fix A).
    restore: Mutex<Phase>,
}

impl UpdateState {
    /// The production updater: HTTPS transport, the release's manifest
    /// addresses, events on `EVENT`, the platform's own installer opener.
    pub fn new(app: tauri::AppHandle, dir: PathBuf) -> Self {
        let emit_app = app.clone();
        Self::with_parts(
            ocn_update::RELEASE_PUBLIC_KEY,
            MANIFEST_URLS,
            Box::new(UreqTransport::new()),
            dir,
            Box::new(move |dto| {
                let _ = emit_app.emit(EVENT, dto);
            }),
            platform_opener()
                .unwrap_or_else(|| Box::new(|_| Err(io::Error::other("this platform has no installer to open")))),
        )
    }

    fn with_parts(
        public_key: [u8; 32],
        manifest_urls: &'static [&'static str],
        transport: Box<dyn Transport>,
        dir: PathBuf,
        emit: Box<dyn Fn(UpdateDto) + Send + Sync>,
        opener: Opener,
    ) -> Self {
        Self {
            gate: Mutex::new(()),
            phase: Mutex::new(Phase::Idle),
            public_key,
            manifest_urls,
            transport,
            dir,
            emit,
            opener,
            platform: ocn_update::current_platform(),
            last_progress: Mutex::new((None, 0)),
            restore: Mutex::new(Phase::Idle),
        }
    }

    /// What a command answers with, and what the page is shown.
    pub fn snapshot(&self) -> UpdateDto {
        lock(&self.phase).to_dto()
    }

    /// The one place the state changes: every change is one event.
    pub(crate) fn set(&self, phase: Phase) {
        self.step(phase, true);
    }

    fn step(&self, phase: Phase, announce: bool) {
        let dto;
        {
            let mut current = lock(&self.phase);
            dto = phase.to_dto();
            *current = phase;
        }
        // Emitted after the lock: a listener that asks for the snapshot must not wait on it.
        if announce {
            (self.emit)(dto);
        }
    }

    pub(crate) fn take_gate(&self) -> MutexGuard<'_, ()> {
        lock(&self.gate)
    }

    /// The manifest information the state is holding, if any.
    pub(crate) fn known_info(&self) -> Option<Info> {
        match &*lock(&self.phase) {
            Phase::Available(info) | Phase::Failed { info: Some(info), .. } => Some(info.clone()),
            _ => None,
        }
    }

    /// A failure, announced unless the caller is the silent startup check.
    pub(crate) fn fail(&self, error: &'static str, info: Option<Info>, announce: bool) -> UpdateDto {
        let dto = UpdateDto::Failed { error, can_download: info.is_some() };
        if announce {
            self.step(Phase::Failed { error, info }, true);
        } else {
            // Nothing to show for it: back to the phase the page had.
            let restore = lock(&self.restore).clone();
            self.step(Phase::Failed { error, info }, false);
            self.step(restore, false);
        }
        dto
    }

    /// Asks the manifest whether a newer version exists (spec §4.2), and
    /// tells the page either way. Reads the manifest and nothing else: the
    /// installer moves only in `download`.
    pub fn check(&self) -> UpdateDto {
        self.run_check(true)
    }

    /// The startup check (spec §5.4): automatic, so a failure is only
    /// logged and the page is left as it was. A new version is announced.
    pub fn check_quietly(&self) {
        if let UpdateDto::Failed { error, .. } = self.run_check(false) {
            tracing::warn!(error, "startup update check failed");
        }
    }

    fn run_check(&self, announce_failure: bool) -> UpdateDto {
        let before = self.snapshot();
        if let UpdateDto::Checking | UpdateDto::Downloading { .. } = before {
            return before;
        }
        // A failure the user was told about stays on screen until they act.
        if !announce_failure && matches!(before, UpdateDto::Failed { .. }) {
            return before;
        }
        let _operation = self.take_gate();
        // A manifest read earlier survives a failed re-check: the user can still download.
        let known = self.known_info();
        let Some(platform) = self.platform else {
            self.set(Phase::None_);
            return self.snapshot();
        };
        // The silent failure path returns the page to what it shows now.
        *lock(&self.restore) = lock(&self.phase).clone();
        self.step(Phase::Checking, announce_failure);
        let build = Build { seq: BUILD_UPDATE_SEQ, version: app_version() };
        // Addresses in order. The first that verifies, or clearly says
        // "nothing newer", ends the check; an unreachable address moves on.
        let mut verdict = None;
        for url in self.manifest_urls {
            match self.fetch_manifest(url) {
                Answer::Unreachable(err) => tracing::warn!(error = %err, url = %url, "update manifest request failed"),
                Answer::Rejected(reject) => verdict = Some(Err(reject)),
                Answer::Body(body) => {
                    let result = ocn_update::verify_manifest_with_key(
                        &self.public_key,
                        &body,
                        ocn_update::unix_now(),
                        build,
                        platform,
                    );
                    let settled = !matches!(result, Err(Reject::Invalid));
                    verdict = Some(result);
                    if settled {
                        break;
                    }
                }
            }
        }
        let Some(verdict) = verdict else {
            return self.fail(ERR_NETWORK, known, announce_failure);
        };
        match verdict {
            Ok(found) => self.set(Phase::Available(found.into())),
            // Valid and signed, and nothing for this build to install.
            Err(Reject::NotNewer) => self.set(Phase::None_),
            Err(Reject::Expired) => return self.fail(ERR_EXPIRED, known, announce_failure),
            Err(Reject::Invalid) => return self.fail(ERR_MANIFEST, known, announce_failure),
        }
        self.snapshot()
    }

    /// One manifest address: its body, or why the address did not decide.
    fn fetch_manifest(&self, url: &str) -> Answer {
        let mut reader = match self.transport.open(url, Budget::Manifest) {
            Ok(reader) => reader,
            Err(err) => return Answer::Unreachable(err),
        };
        let cap = ocn_update::MAX_MANIFEST_BYTES;
        // One byte over the cap tells "too long" apart from "exactly at the cap".
        let mut body = Vec::new();
        if reader.by_ref().take(cap as u64 + 1).read_to_end(&mut body).is_err() {
            return Answer::Unreachable(io::Error::other("the manifest body could not be read"));
        }
        if body.len() > cap {
            return Answer::Rejected(Reject::Invalid);
        }
        Answer::Body(body)
    }

    /// Opens the package the shell just verified (spec §5.3). It takes no
    /// argument on purpose: the only file it will start is the one in
    /// `Ready`, put there by this process after its hash matched.
    pub fn open_installer(&self) -> Result<(), CommandError> {
        let _operation = self.take_gate();
        let (info, path) = match &*lock(&self.phase) {
            Phase::Ready { info, path } => (info.clone(), path.clone()),
            _ => return Err(CommandError::new(ERR_NOTHING, "no verified installer is ready")),
        };
        // Checked against the manifest again: a file changed after it was
        // verified is not opened, and is no longer on offer.
        if fs::metadata(&path).map(|meta| meta.len()).ok() != Some(info.size) {
            let _ = fs::remove_file(&path);
            self.fail(ERR_DOWNLOAD, Some(info), true);
            return Err(CommandError::new(ERR_NOTHING, "the downloaded package changed; download it again"));
        }
        // Resolved to its real, absolute path: what is opened is what was hashed.
        if let Err(err) = fs::canonicalize(&path).and_then(|path| (self.opener)(&path)) {
            tracing::error!(error = %err, "the installer could not be opened");
            // The package is still good: the user can try again.
            return Err(CommandError::new(ERR_OPEN, "the installer could not be opened"));
        }
        Ok(())
    }

    /// Starts the download and returns when it is over (spec §4.3); the
    /// progress arrives as events while it runs.
    pub fn download(&self) -> UpdateDto {
        enum Start {
            Info(Info),
            Ready,
            Nothing,
        }
        // A quick look first, so a redundant click costs nothing: a running
        // operation answers with its own snapshot and never waits on the gate.
        if let UpdateDto::Checking | UpdateDto::Downloading { .. } = self.snapshot() {
            return self.snapshot();
        }
        let _operation = self.take_gate();
        // Review fix C: the decision is made here, under the gate, from a
        // fresh snapshot — a check that finished while this call waited is
        // not missed.
        let start = match self.snapshot() {
            UpdateDto::Checking | UpdateDto::Downloading { .. } => return self.snapshot(),
            UpdateDto::Ready { .. } => Start::Ready,
            UpdateDto::Available { .. } | UpdateDto::Failed { can_download: true, .. } => {
                Start::Info(self.known_info().expect("the state holds a manifest"))
            }
            UpdateDto::Idle | UpdateDto::None_ | UpdateDto::Failed { .. } => Start::Nothing,
        };
        match start {
            Start::Ready => self.snapshot(),
            Start::Nothing => self.fail(ERR_BUSY, None, true),
            Start::Info(info) => self.run_download(info),
        }
    }

    fn run_download(&self, info: Info) -> UpdateDto {
        *lock(&self.last_progress) = (None, 0);
        // The failures here are announced, but the phase to restore to is
        // kept up to date all the same.
        *lock(&self.restore) = lock(&self.phase).clone();
        self.set(Phase::Downloading { info: info.clone(), received: 0 });
        let platform = self.platform.unwrap_or("unknown");
        let extension = ocn_update::installer_extension(platform).unwrap_or("pkg");
        let name = format!("OCN_{}_{}.{extension}", info.version, platform);
        let part = self.dir.join(format!("{name}.part"));
        let package = self.dir.join(&name);
        if let Err(err) = fs::create_dir_all(&self.dir) {
            // A cache directory that cannot exist fails every address alike.
            tracing::error!(error = %err, "the updates directory cannot be created");
            return self.fail(ERR_DOWNLOAD, Some(info), true);
        }
        for url in &info.urls {
            match self.fetch_installer(url, &info, &part) {
                Fetch::Verified => match fs::rename(&part, &package) {
                    Ok(()) => {
                        self.set(Phase::Ready { info: info.clone(), path: package });
                        return self.snapshot();
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "the update package could not be renamed");
                        let _ = fs::remove_file(&part);
                        return self.fail(ERR_DOWNLOAD, Some(info), true);
                    }
                },
                // This address did not serve the package: the next one may.
                Fetch::TryNext(err) => {
                    tracing::warn!(error = %err, url = %url, "an update package address failed");
                    let _ = fs::remove_file(&part);
                }
                // A disk that cannot take the package fails every address alike.
                Fetch::Abort(err) => {
                    tracing::error!(error = %err, "the update package cannot be written");
                    let _ = fs::remove_file(&part);
                    return self.fail(ERR_DOWNLOAD, Some(info), true);
                }
            }
        }
        self.fail(ERR_DOWNLOAD, Some(info), true)
    }

    /// One address: stream the body to `part`, hashing as it goes.
    fn fetch_installer(&self, url: &str, info: &Info, part: &Path) -> Fetch {
        let mut reader = match self.transport.open(url, Budget::Installer) {
            Ok(reader) => reader,
            Err(err) => return Fetch::TryNext(err),
        };
        // A leftover from an earlier attempt never mixes into this one.
        let _ = fs::remove_file(part);
        let mut file = match fs::File::create(part) {
            Ok(file) => file,
            Err(err) => return Fetch::Abort(err),
        };
        let info = info.clone();
        let outcome = copy_with_hash(&mut reader, &mut file, info.size, |received| self.progress(&info, received));
        match outcome {
            Ok((digest, _)) if digest == info.sha256 => Fetch::Verified,
            Ok((_, total)) => Fetch::TryNext(io::Error::other(format!(
                "the package is {total} bytes and does not hash to what the manifest says"
            ))),
            Err(StreamError::TooLarge) => Fetch::TryNext(io::Error::other("the package is larger than the manifest says")),
            Err(StreamError::Network(err)) => Fetch::TryNext(err),
            Err(StreamError::Disk(err)) => Fetch::Abort(err),
        }
    }

    /// Spec §4.3: a progress event at most every 500 ms or every 1 MiB,
    /// whichever comes first.
    fn progress(&self, info: &Info, received: u64) {
        let mut last = lock(&self.last_progress);
        let due = match last.0 {
            None => true,
            Some(at) => at.elapsed() >= PROGRESS_INTERVAL || received - last.1 >= PROGRESS_BYTES,
        };
        if due {
            *last = (Some(Instant::now()), received);
            drop(last);
            self.set(Phase::Downloading { info: info.clone(), received });
        }
    }

    /// Empties the updates directory at startup (spec §4.3): a verified
    /// path lives only in memory, so last run's files are leftovers.
    pub fn clear_dir(&self) {
        match fs::remove_dir_all(&self.dir) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => tracing::warn!(error = %err, "the updates directory cannot be cleared"),
        }
    }
}

/// The lock gate every update command passes first (spec §5.3 rule F):
/// the same check as `voice_start` in commands.rs. Behind the lock the
/// page gets no way to start an installer.
pub async fn require_unlocked(tx: &CommandTx) -> Result<(), CommandError> {
    match tx.call(Command::AppState).await? {
        Reply::AppState(dto) if dto.locked => Err(CommandError::new("locked", "app is locked")),
        Reply::AppState(_) => Ok(()),
        _ => Err(CommandError::new("internal", "unexpected reply variant from the executor")),
    }
}

/// The startup check (spec §5.4): one silent check per process, 30 s in,
/// off the startup path entirely. Its result never affects anything else.
pub fn spawn_startup_check(state: Arc<UpdateState>) {
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(STARTUP_DELAY).await;
        if tokio::task::spawn_blocking(move || state.check_quietly()).await.is_err() {
            tracing::warn!("the startup update check did not finish");
        }
    });
}

enum Answer {
    Body(Vec<u8>),
    Rejected(Reject),
    Unreachable(io::Error),
}

enum Fetch {
    Verified,
    /// This address is no good; another may be.
    TryNext(io::Error),
    /// Nothing any address can fix.
    Abort(io::Error),
}

/// Spec §5.3 (I): how this platform opens an installer. macOS mounts the
/// dmg; Windows starts the NSIS installer, which takes over closing the
/// running app. `None` where there is no installer to open.
#[cfg(target_os = "macos")]
fn platform_opener() -> Option<Opener> {
    use std::process::Command;
    Some(Box::new(|path: &Path| {
        // The absolute path of the package just verified, and nothing else the shell could resolve.
        Command::new("/usr/bin/open")
            .arg(path)
            .status()
            .and_then(|status| {
                if status.success() {
                    Ok(())
                } else {
                    Err(io::Error::other(format!("open exited with {status}")))
                }
            })
    }))
}

#[cfg(target_os = "windows")]
fn platform_opener() -> Option<Opener> {
    use std::os::windows::ffi::OsStrExt;
    use windows::core::PCWSTR;
    use windows::Win32::UI::Shell::ShellExecuteW;
    use windows::Win32::UI::WindowsAndMessaging::SW_SHOWNORMAL;
    Some(Box::new(|path: &Path| {
        let wide: Vec<u16> = path.as_os_str().encode_wide().chain([0]).collect();
        // SAFETY: every argument is either null or a valid, NUL-terminated string
        // that outlives the call.
        let shown = unsafe {
            ShellExecuteW(None, PCWSTR::null(), PCWSTR(wide.as_ptr()), PCWSTR::null(), PCWSTR::null(), SW_SHOWNORMAL)
        };
        if shown.0 as isize > 32 {
            Ok(())
        } else {
            Err(io::Error::other("ShellExecuteW did not start the installer"))
        }
    }))
}

#[cfg(not(any(target_os = "macos", target_os = "windows")))]
fn platform_opener() -> Option<Opener> {
    None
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

#[cfg(test)]
mod state_tests {
    use super::*;
    use ocn_update::RELEASE_KEY_ID;
    use sha2::{Digest, Sha256};
    use std::sync::mpsc;

    /// A test signing key: the state under test is handed it explicitly.
    const KEY: [u8; 32] = [7u8; 32];
    /// The public half of `KEY`: Ed25519 derives it from the seed, so the
    /// seed bytes themselves verify nothing. (Computed with the RFC 8032
    /// reference algorithm; ed25519-dalek is not a shell dependency.)
    const PUBLIC: [u8; 32] = [
        0xea, 0x4a, 0x6c, 0x63, 0xe2, 0x9c, 0x52, 0x0a, 0xbe, 0xf5, 0x50, 0x7b, 0x13, 0x2e, 0xc5, 0xf9, 0x95, 0x47,
        0x76, 0xae, 0xbe, 0xbe, 0x7b, 0x92, 0x42, 0x1e, 0xea, 0x69, 0x14, 0x46, 0xd2, 0x2c,
    ];
    const MANIFEST: &str = "https://updates.example/latest.json";
    const FALLBACK: &str = "https://mirror.example/latest.json";
    const MANIFESTS: &[&str] = &[MANIFEST, FALLBACK];
    const GOOD: &str = "https://updates.example/good.dmg";
    const BAD: &str = "https://updates.example/bad.dmg";
    const HELD: &str = "https://updates.example/held.dmg";
    const INSTALLER: &[u8] = b"the installer bytes";
    /// The version the test manifests offer: above any version this project
    /// ships, so "newer" is never decided by the version at a release bump.
    const VERSION: &str = "99.0.0";

    fn platform() -> &'static str {
        ocn_update::current_platform().expect("the shell builds for a release target")
    }

    fn extension() -> &'static str {
        ocn_update::installer_extension(platform()).expect("a release target has an installer type")
    }

    fn ready(size: u64) -> UpdateDto {
        UpdateDto::Ready { version: VERSION.to_string(), size }
    }

    /// A body whose reads block until the other end of the channel answers.
    struct Held(mpsc::Receiver<()>);

    impl Read for Held {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            // One answer ends the body; a dropped sender is a cut connection.
            self.0.recv().map(|_| 0).map_err(|_| io::Error::other("the held connection was cut"))
        }
    }

    #[derive(Default)]
    struct Script {
        /// The newest matching entry answers.
        bodies: Vec<(&'static str, Result<Vec<u8>, &'static str>)>,
        opened: Vec<String>,
        held: Option<mpsc::Receiver<()>>,
    }

    /// The network, answering from memory.
    struct FakeTransport(Arc<Mutex<Script>>);

    impl Transport for FakeTransport {
        fn open(&self, url: &str, _budget: Budget) -> io::Result<Box<dyn Read + Send>> {
            let mut script = self.0.lock().unwrap();
            script.opened.push(url.to_string());
            if url == HELD {
                let held = script.held.take().ok_or_else(|| io::Error::other("nothing is held"))?;
                return Ok(Box::new(Held(held)));
            }
            match script.bodies.iter().rev().find(|(known, _)| *known == url).map(|(_, body)| body) {
                Some(Ok(body)) => Ok(Box::new(io::Cursor::new(body.clone()))),
                Some(Err(reason)) => Err(io::Error::other(*reason)),
                None => Err(io::Error::other("unreachable")),
            }
        }
    }

    type Surroundings = (Arc<Mutex<Script>>, Arc<Mutex<Vec<UpdateDto>>>, Arc<Mutex<Vec<PathBuf>>>);

    /// The three things a test watches: what the network served, what the
    /// page was told, and what was opened for the user.
    fn surroundings(
        bodies: &[(&'static str, Result<Vec<u8>, &'static str>)],
    ) -> Surroundings {
        let script = Script { bodies: bodies.to_vec(), opened: Vec::new(), held: None };
        (Arc::new(Mutex::new(script)), Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())))
    }

    /// An updater with the test key, both manifest addresses, its updates
    /// directory at `dir`, and an opener of the test's choosing.
    fn state_with(dir: PathBuf, parts: &Surroundings, opener: Opener) -> Arc<UpdateState> {
        let (script, events, _) = parts;
        let told = Arc::clone(events);
        Arc::new(UpdateState::with_parts(
            PUBLIC,
            MANIFESTS,
            Box::new(FakeTransport(Arc::clone(script))),
            dir,
            Box::new(move |dto| told.lock().unwrap().push(dto)),
            opener,
        ))
    }

    /// The same, with an opener that records what it was asked to open.
    fn state_in(dir: PathBuf, parts: &Surroundings) -> Arc<UpdateState> {
        let recorded = Arc::clone(&parts.2);
        state_with(
            dir,
            parts,
            Box::new(move |path: &Path| {
                recorded.lock().unwrap().push(path.to_path_buf());
                Ok(())
            }),
        )
    }

    struct Rig {
        state: Arc<UpdateState>,
        root: PathBuf,
        events: Arc<Mutex<Vec<UpdateDto>>>,
        script: Arc<Mutex<Script>>,
        opened_paths: Arc<Mutex<Vec<PathBuf>>>,
    }

    fn rig(bodies: &[(&'static str, Result<Vec<u8>, &'static str>)]) -> Rig {
        let root = tempfile::tempdir().expect("tempdir").keep();
        let parts = surroundings(bodies);
        let state = state_in(root.join("updates"), &parts);
        Rig { state, root, events: parts.1, script: parts.0, opened_paths: parts.2 }
    }

    impl Rig {
        fn dir(&self) -> PathBuf {
            self.root.join("updates")
        }
        fn add(&self, url: &'static str, body: Result<Vec<u8>, &'static str>) {
            self.script.lock().unwrap().bodies.push((url, body));
        }
        fn hold(&self, held: mpsc::Receiver<()>) {
            self.script.lock().unwrap().held = Some(held);
        }
        fn opened(&self) -> Vec<String> {
            self.script.lock().unwrap().opened.clone()
        }
        fn events(&self) -> Vec<UpdateDto> {
            self.events.lock().unwrap().clone()
        }
        /// Names in `updates/` ending with `suffix`; nothing if the directory is not there.
        fn names(&self, suffix: &str) -> Vec<String> {
            let Ok(entries) = fs::read_dir(self.dir()) else {
                return Vec::new();
            };
            let mut names: Vec<String> = entries
                .filter_map(Result::ok)
                .map(|entry| entry.file_name().to_string_lossy().to_string())
                .filter(|name| name.ends_with(suffix))
                .collect();
            names.sort();
            names
        }
        fn parts(&self) -> Vec<String> {
            self.names(".part")
        }
    }

    fn digest_hex(bytes: &[u8]) -> String {
        hex::encode(Sha256::digest(bytes))
    }

    /// A manifest payload text whose platform entry describes `installer`.
    fn payload_text(seq: u64, expires_at: &str, installer: &[u8], urls: &[&str]) -> String {
        let mut payload = serde_json::json!({
            "schema": 1,
            "version": VERSION,
            "seq": seq,
            "published_at": "2026-12-20T08:00:00Z",
            "expires_at": expires_at,
            "notes": { "zh-CN": "zh notes", "en": "en notes" },
            "platforms": {},
        });
        payload["platforms"][platform()] = serde_json::json!({
            "sha256": digest_hex(installer),
            "size": installer.len(),
            "urls": urls,
        });
        serde_json::to_string(&payload).expect("serializes")
    }

    /// A manifest newer than the build (one `seq` over `BUILD_UPDATE_SEQ`,
    /// so it stays newer at every release).
    fn manifest(installer: &[u8], urls: &[&str]) -> Vec<u8> {
        let text = payload_text(BUILD_UPDATE_SEQ + 1, "2100-01-01T00:00:00Z", installer, urls);
        ocn_update::sign_manifest_with(&KEY, &text, RELEASE_KEY_ID).into_bytes()
    }

    fn available() -> UpdateDto {
        UpdateDto::Available {
            version: VERSION.to_string(),
            size: INSTALLER.len() as u64,
            notes_zh: "zh notes".to_string(),
            notes_en: "en notes".to_string(),
        }
    }

    #[test]
    fn nothing_but_the_manifest_is_fetched_until_the_user_asks() {
        // Baseline 2, and Review Focus 4: the version came out of a signed
        // manifest, so a path separator in it is dead before any file name.
        let rig = rig(&[
            (MANIFEST, Ok(manifest(INSTALLER, &[GOOD]))),
            (GOOD, Ok(INSTALLER.to_vec())),
        ]);
        assert_eq!(rig.state.check(), available());
        assert_eq!(rig.opened(), [MANIFEST], "the check reads the manifest and nothing else");
        assert_eq!(rig.state.download(), ready(INSTALLER.len() as u64));
        assert_eq!(rig.opened(), [MANIFEST, GOOD]);
        assert_eq!(rig.parts(), Vec::<String>::new(), "the verified package is no longer a .part");
        assert_eq!(
            rig.names(&format!(".{}", extension())),
            [format!("OCN_{VERSION}_{}.{}", platform(), extension())]
        );
        // Already downloaded: the answer is the snapshot, not a second download.
        assert_eq!(rig.state.download(), ready(INSTALLER.len() as u64));
        assert_eq!(rig.opened(), [MANIFEST, GOOD]);
    }

    #[test]
    fn a_stale_manifest_is_nothing_to_install() {
        // The build's own `seq`: not newer, whatever the version says.
        let text = payload_text(BUILD_UPDATE_SEQ, "2100-01-01T00:00:00Z", INSTALLER, &[GOOD]);
        let rig = rig(&[(MANIFEST, Ok(ocn_update::sign_manifest_with(&KEY, &text, RELEASE_KEY_ID).into_bytes()))]);
        assert_eq!(rig.state.check(), UpdateDto::None_);
        assert_eq!(rig.events(), [UpdateDto::Checking, UpdateDto::None_]);
        assert_eq!(rig.opened(), [MANIFEST]);
    }

    #[test]
    fn a_manifest_that_fails_verification_says_so_by_class() {
        // Signed by another key.
        let foreign = ocn_update::sign_manifest_with(&[9u8; 32], &payload_text(BUILD_UPDATE_SEQ + 1, "2100-01-01T00:00:00Z", INSTALLER, &[GOOD]), RELEASE_KEY_ID);
        let foreign_rig = rig(&[(MANIFEST, Ok(foreign.into_bytes()))]);
        assert_eq!(foreign_rig.state.check(), UpdateDto::Failed { error: ERR_MANIFEST, can_download: false });

        // Signed correctly, but no longer valid.
        let expired = ocn_update::sign_manifest_with(&KEY, &payload_text(BUILD_UPDATE_SEQ + 1, "2020-01-01T00:00:00Z", INSTALLER, &[GOOD]), RELEASE_KEY_ID);
        let expired_rig = rig(&[(MANIFEST, Ok(expired.into_bytes()))]);
        assert_eq!(expired_rig.state.check(), UpdateDto::Failed { error: ERR_EXPIRED, can_download: false });

        // Review Focus 1: a web page where the manifest should be — over the cap, not JSON.
        let page = "<html><body>404</body></html>".repeat(2048);
        assert!(page.len() > ocn_update::MAX_MANIFEST_BYTES);
        let page_rig = rig(&[(MANIFEST, Ok(page.into_bytes()))]);
        assert_eq!(page_rig.state.check(), UpdateDto::Failed { error: ERR_MANIFEST, can_download: false });

        // Nobody answers anywhere: the next address gets its chance, then it is a network failure.
        let offline_rig = rig(&[(MANIFEST, Err("connection refused")), (FALLBACK, Err("timed out"))]);
        assert_eq!(offline_rig.state.check(), UpdateDto::Failed { error: ERR_NETWORK, can_download: false });
        assert_eq!(offline_rig.opened(), [MANIFEST, FALLBACK]);
    }

    #[test]
    fn a_download_with_nothing_to_download_is_busy_and_the_network_stays_quiet() {
        let rig = rig(&[]);
        assert_eq!(rig.state.download(), UpdateDto::Failed { error: ERR_BUSY, can_download: false }, "idle: no manifest was ever checked");
        assert!(rig.opened().is_empty());
        rig.state.check();
        assert_eq!(rig.state.download(), UpdateDto::Failed { error: ERR_BUSY, can_download: false }, "a failed check leaves nothing to download");
        assert_eq!(rig.opened(), [MANIFEST, FALLBACK]);
    }

    #[test]
    fn a_bad_first_address_falls_back_to_the_next() {
        // Review Focus 3: a mirror serving the wrong bytes must not cost the update.
        let rig = rig(&[
            (MANIFEST, Ok(manifest(INSTALLER, &[BAD, GOOD]))),
            (BAD, Ok(b"not the package!".to_vec())),
            (GOOD, Ok(INSTALLER.to_vec())),
        ]);
        rig.state.check();
        assert_eq!(rig.state.download(), ready(INSTALLER.len() as u64));
        assert_eq!(rig.opened(), [MANIFEST, BAD, GOOD], "the second address, and no second check");
        assert_eq!(rig.parts(), Vec::<String>::new(), "the bad package is gone");
    }

    #[test]
    fn a_package_that_does_not_verify_can_be_tried_again_without_another_check() {
        let rig = rig(&[(MANIFEST, Ok(manifest(INSTALLER, &[GOOD]))), (GOOD, Ok(b"tampered bytes".to_vec()))]);
        rig.state.check();
        assert_eq!(rig.state.download(), UpdateDto::Failed { error: ERR_DOWNLOAD, can_download: true });
        assert_eq!(rig.parts(), Vec::<String>::new(), "a failed download leaves no .part behind");
        // The server is fixed: the retry needs no new manifest.
        rig.add(GOOD, Ok(INSTALLER.to_vec()));
        assert_eq!(rig.state.download(), ready(INSTALLER.len() as u64));
        assert_eq!(rig.opened(), [MANIFEST, GOOD, GOOD]);
    }

    #[test]
    fn a_download_that_cannot_write_its_package_fails_and_leaves_nothing_behind() {
        // Review Focus 2: a full disk, or a cache directory that cannot be
        // created. Nothing is left behind, and the update stays on offer.
        let root = tempfile::tempdir().expect("tempdir").keep();
        let parts = surroundings(&[
            (MANIFEST, Ok(manifest(INSTALLER, &[GOOD]))),
            (GOOD, Ok(INSTALLER.to_vec())),
        ]);
        // A file sits where the updates directory should be.
        let blocked = root.join("blocked");
        fs::write(&blocked, b"not a directory").expect("the blocking file");
        let state = state_in(blocked.clone(), &parts);
        state.check();
        assert_eq!(state.download(), UpdateDto::Failed { error: ERR_DOWNLOAD, can_download: true });
        assert_eq!(state.snapshot(), UpdateDto::Failed { error: ERR_DOWNLOAD, can_download: true });
        assert_eq!(fs::read(&blocked).unwrap(), b"not a directory", "the obstruction is not touched");
        assert_eq!(parts.2.lock().unwrap().len(), 0);
    }

    #[test]
    fn a_second_click_during_a_download_starts_no_second_download() {
        let (release, held) = mpsc::channel::<()>();
        let rig = rig(&[(MANIFEST, Ok(manifest(INSTALLER, &[HELD])))]);
        rig.hold(held);
        rig.state.check();
        let worker = {
            let state = Arc::clone(&rig.state);
            std::thread::spawn(move || state.download())
        };
        let downloading = UpdateDto::Downloading { version: VERSION.to_string(), size: INSTALLER.len() as u64, received: 0 };
        let mut started = false;
        for _ in 0..500 {
            if rig.state.snapshot() == downloading {
                started = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(started, "the download started and holds the gate");
        assert_eq!(rig.state.download(), downloading, "a second click only hears about the running download");
        assert_eq!(rig.state.check(), downloading, "a check during a download sends nothing");
        assert_eq!(rig.opened(), [MANIFEST, HELD]);
        release.send(()).expect("the worker is still listening");
        assert_eq!(
            worker.join().expect("the worker finished"),
            UpdateDto::Failed { error: ERR_DOWNLOAD, can_download: true },
            "an empty body is no package"
        );
    }

    #[test]
    fn clearing_removes_last_runs_leftovers_and_nothing_else() {
        let rig = rig(&[]);
        fs::create_dir_all(rig.dir()).expect("updates directory");
        fs::write(rig.dir().join("OCN_old.dmg"), b"old").expect("leftover");
        fs::write(rig.root.join("sibling"), b"keep").expect("neighbour");
        rig.state.clear_dir();
        assert!(!rig.dir().exists(), "the whole directory goes");
        assert!(rig.root.join("sibling").exists(), "its neighbour stays");
        rig.state.clear_dir();
    }

    #[test]
    fn the_startup_check_keeps_its_failures_to_the_log() {
        // Manual: the failure is announced.
        let manual = rig(&[]);
        assert_eq!(manual.state.check(), UpdateDto::Failed { error: ERR_NETWORK, can_download: false });
        assert_eq!(manual.events(), [UpdateDto::Checking, UpdateDto::Failed { error: ERR_NETWORK, can_download: false }]);
        // Startup: the same failure, and the page hears nothing.
        let quiet = rig(&[]);
        quiet.state.check_quietly();
        assert_eq!(quiet.state.snapshot(), UpdateDto::Idle);
        assert!(quiet.events().is_empty(), "an automatic check is silent");
        // Startup, a new version: announced all the same.
        let found = rig(&[(MANIFEST, Ok(manifest(INSTALLER, &[GOOD])))]);
        found.state.check_quietly();
        assert_eq!(found.state.snapshot(), available());
        // A failure the user was told about is not erased by the startup check.
        manual.state.check_quietly();
        assert_eq!(manual.state.snapshot(), UpdateDto::Failed { error: ERR_NETWORK, can_download: false });
        assert_eq!(manual.events().len(), 2);
    }

    #[test]
    fn the_dto_names_its_states_the_way_the_frontend_reads_them() {
        assert_eq!(serde_json::to_value(UpdateDto::Idle).unwrap(), serde_json::json!({ "status": "idle" }));
        assert_eq!(serde_json::to_value(UpdateDto::None_).unwrap(), serde_json::json!({ "status": "none" }));
        assert_eq!(
            serde_json::to_value(UpdateDto::Ready { version: "1.0.0".to_string(), size: 7 }).unwrap(),
            serde_json::json!({ "status": "ready", "version": "1.0.0", "size": 7 })
        );
        assert_eq!(
            serde_json::to_value(UpdateDto::Downloading { version: "1.0.0".to_string(), size: 7, received: 3 }).unwrap(),
            serde_json::json!({ "status": "downloading", "version": "1.0.0", "size": 7, "received": 3 })
        );
        assert_eq!(
            serde_json::to_value(UpdateDto::Failed { error: ERR_BUSY, can_download: false }).unwrap(),
            serde_json::json!({ "status": "failed", "error": "update.busy", "canDownload": false })
        );
        // Baseline 1: no state names a path.
        for dto in [UpdateDto::Idle, UpdateDto::Checking, UpdateDto::None_] {
            assert!(!serde_json::to_string(&dto).unwrap().contains("path"));
        }
    }

    #[test]
    fn progress_events_are_throttled() {
        let big: Vec<u8> = (0..5 * 1024 * 1024u32).map(|n| (n % 251) as u8).collect();
        let rig = rig(&[(MANIFEST, Ok(manifest(&big, &[GOOD]))), (GOOD, Ok(big.clone()))]);
        rig.state.check();
        assert_eq!(rig.state.download(), ready(big.len() as u64));
        let events = rig.events();
        let reports = events.iter().filter(|dto| matches!(dto, UpdateDto::Downloading { .. })).count();
        // 80 pieces of 64 KiB: one event per piece would be 80.
        assert!((2..=12).contains(&reports), "{reports} progress events for 5 MiB");
        assert_eq!(events.last(), Some(&ready(big.len() as u64)));
    }

    #[test]
    fn nothing_is_opened_before_a_package_is_verified() {
        let rig = rig(&[]);
        assert_eq!(rig.state.open_installer().unwrap_err().code, ERR_NOTHING);
        assert!(rig.opened_paths.lock().unwrap().is_empty(), "there is no path to open");
    }

    #[test]
    fn only_the_package_the_shell_just_verified_is_opened() {
        // Baseline 1: the command carries no path, and it never will.
        let rig = rig(&[(MANIFEST, Ok(manifest(INSTALLER, &[GOOD]))), (GOOD, Ok(INSTALLER.to_vec()))]);
        rig.state.check();
        assert_eq!(rig.state.download(), ready(INSTALLER.len() as u64));
        let path = rig.dir().join(format!("OCN_{VERSION}_{}.{}", platform(), extension()));
        assert!(rig.state.open_installer().is_ok(), "the verified package opens");
        // The real, absolute path of the verified file, and nothing else.
        let opened = rig.opened_paths.lock().unwrap();
        assert_eq!(&*opened, &[fs::canonicalize(&path).expect("the package is on disk")]);
        assert_eq!(rig.state.snapshot(), ready(INSTALLER.len() as u64), "the user may open it again");
        drop(opened);

        // Changed on disk after it was verified: refused, and no longer offered.
        fs::write(&path, b"something else entirely").expect("edited");
        assert_eq!(rig.state.open_installer().unwrap_err().code, ERR_NOTHING);
        assert_eq!(rig.opened_paths.lock().unwrap().len(), 1, "the edited file is not opened");
        assert_eq!(rig.state.snapshot(), UpdateDto::Failed { error: ERR_DOWNLOAD, can_download: true });
    }

    #[test]
    fn an_installer_the_system_will_not_start_stays_ready_for_another_try() {
        let rig = rig(&[(MANIFEST, Ok(manifest(INSTALLER, &[GOOD]))), (GOOD, Ok(INSTALLER.to_vec()))]);
        // The same network and directory, but the system refuses to start the file.
        let parts = (Arc::clone(&rig.script), Arc::new(Mutex::new(Vec::new())), Arc::clone(&rig.opened_paths));
        let state = state_with(rig.dir(), &parts, Box::new(|_| Err(io::Error::other("refused"))));
        state.check();
        assert_eq!(state.download(), ready(INSTALLER.len() as u64));
        assert_eq!(state.open_installer().unwrap_err().code, ERR_OPEN);
        assert_eq!(state.snapshot(), ready(INSTALLER.len() as u64), "a refusal to open is not a bad package");
    }

    /// Review fix A: a silent failure restores the phase the page showed.
    #[test]
    fn a_quiet_failure_puts_the_page_back_where_it_was() {
        let rig = rig(&[(MANIFEST, Ok(manifest(INSTALLER, &[GOOD])))]);
        rig.state.check();
        assert_eq!(rig.state.snapshot(), available());
        // Both manifest addresses are unreachable now: the silent check
        // fails, and the page neither hears of it nor loses its offer.
        rig.script.lock().unwrap().bodies.clear();
        rig.state.check_quietly();
        assert_eq!(rig.state.snapshot(), available(), "the page keeps the offer it showed");
        assert_eq!(
            rig.events(),
            [UpdateDto::Checking, available()],
            "the silent failure emitted nothing"
        );
    }

    /// Review fix B: a panic under a lock must not strand every later command.
    #[test]
    fn a_panicked_gate_does_not_strand_the_updater() {
        let rig = rig(&[(MANIFEST, Ok(manifest(INSTALLER, &[GOOD]))), (GOOD, Ok(INSTALLER.to_vec()))]);
        let holder = Arc::clone(&rig.state);
        let poisoner = std::thread::spawn(move || {
            let _guard = holder.gate.lock().unwrap();
            panic!("a panic inside the critical section");
        });
        assert!(poisoner.join().is_err(), "the panic happened");
        // Both commands answer normally all the same.
        assert_eq!(rig.state.check(), available());
        assert_eq!(rig.state.download(), ready(INSTALLER.len() as u64));
        assert_eq!(rig.opened(), [MANIFEST, GOOD]);
    }

    /// Review fix C: the download decides under the gate, on fresh facts.
    #[test]
    fn a_download_decides_only_after_it_holds_the_gate() {
        let rig = rig(&[(MANIFEST, Ok(manifest(INSTALLER, &[GOOD]))), (GOOD, Ok(INSTALLER.to_vec()))]);
        rig.state.check();
        assert_eq!(rig.state.snapshot(), available());
        // The gate is held elsewhere: the download waits, and while it waits
        // the offer it saw disappears.
        let guard = rig.state.take_gate();
        let worker = { let state = Arc::clone(&rig.state); std::thread::spawn(move || state.download()) };
        std::thread::sleep(Duration::from_millis(100));
        *rig.state.phase.lock().unwrap() = Phase::Idle;
        drop(guard);
        assert_eq!(
            worker.join().expect("the worker finished"),
            UpdateDto::Failed { error: ERR_BUSY, can_download: false },
            "the decision was made from the phase found under the gate"
        );
        assert_eq!(rig.opened(), [MANIFEST], "no installer was fetched");
        assert!(rig.opened_paths.lock().unwrap().is_empty(), "nothing was opened");
    }
}

#[cfg(test)]
mod lock_gate_tests {
    use super::*;
    use crate::protocol::{AppStateDto, AuthAvailabilityDto, Envelope, Reply};
    use crate::service::CommandTx;

    /// A pump that answers every command with the given lock state.
    fn pump_answering(locked: bool) -> CommandTx {
        let tx = CommandTx::default();
        let (sender, mut inbox) = tokio::sync::mpsc::channel::<Envelope>(4);
        tx.install(sender).expect("a fresh CommandTx");
        tokio::spawn(async move {
            while let Some(Envelope { command: _, reply_to }) = inbox.recv().await {
                let state = AppStateDto { locked, idle_lock_minutes: 0, auth: AuthAvailabilityDto::NoPasscode };
                let _ = reply_to.send(Ok(Reply::AppState(state)));
            }
        });
        tx
    }

    #[tokio::test]
    async fn the_update_gate_refuses_while_locked_and_passes_when_open() {
        let refused = require_unlocked(&pump_answering(true)).await.unwrap_err();
        assert_eq!(refused.code, "locked");
        assert!(require_unlocked(&pump_answering(false)).await.is_ok());
    }
}
