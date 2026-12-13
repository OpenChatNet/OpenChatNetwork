//! The pump thread: `spawn_service_task` gives the loop in `pump.rs` a
//! dedicated thread, a current-thread runtime, and a `LocalSet` (the
//! session owns a rusqlite connection, so the loop is `!Send`), installs
//! the command channel, and turns any loop death into `service://fatal`.
//! The loop itself — sequential by design, commands and ticks checked
//! before each pump — is lock-gated and tested over there.
//!
//! Also home of the startup lifecycle (spec §2): the state machine that
//! decides onboarding vs open vs keychain-lost, and the `Lifecycle`
//! operations that persist the mnemonic to the OS keychain. Identity
//! lifecycle runs at the main.rs layer — before the pump task exists —
//! and never through the mpsc command channel.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use ocn_chat::chat::ChatService;
use serde::Serialize;
use tauri::Emitter;
use tokio::sync::mpsc;

use crate::executor::{client_config, command_error};
use crate::keychain::{Keychain, KeychainError};
use crate::lock::{Clock, SystemClock};
use crate::protocol::{Command, CommandError, Envelope, Reply};
use crate::pump::PumpDeps;
use crate::settings::Settings;

/// Periodic cache sync (resolve_gap over all conversations/routes).
pub const SYNC_TICK: Duration = Duration::from_secs(30);
/// Periodic invite resend (rebuilt welcomes inside INVITE_TTL_MS).
pub const RESEND_TICK: Duration = Duration::from_secs(60);
/// Command channel capacity: bursts of panel clicks must not block the UI.
const COMMAND_CHANNEL_CAPACITY: usize = 64;

/// Canonical store file name under the platform app-data directory
/// (spec §2: store.db exists → main UI, otherwise onboarding).
pub const STORE_FILE: &str = "store.db";

/// Managed handle the #[tauri::command] shims send through. The sender
/// slot is filled only when the pump task is spawned — during onboarding
/// and keychain-lost recovery it is empty and every call answers
/// `service_down` instead of parking in a channel nobody drains.
#[derive(Clone, Default)]
pub struct CommandTx(Arc<OnceLock<mpsc::Sender<Envelope>>>);

impl CommandTx {
    /// Hand the freshly spawned pump task's sender to the shell. Fails
    /// (internal) on a second spawn: one live service per process.
    pub fn install(&self, tx: mpsc::Sender<Envelope>) -> Result<(), CommandError> {
        self.0
            .set(tx)
            .map_err(|_| CommandError::new("internal", "service task already spawned"))
    }

    pub async fn call(&self, command: Command) -> Result<Reply, CommandError> {
        let tx = self.0.get().ok_or_else(|| {
            CommandError::new("service_down", "no identity is open on this device yet")
        })?;
        let (reply_to, rx) = tokio::sync::oneshot::channel();
        tx.send(Envelope { command, reply_to })
            .await
            .map_err(|_| CommandError::new("service_down", "service task is not running"))?;
        rx.await
            .map_err(|_| CommandError::new("service_down", "service task dropped the command"))?
    }

    /// Whether a pump task has installed its sender. Any pump-task
    /// termination while this is true is runtime-irrecoverable (§3).
    fn service_installed(&self) -> bool {
        self.0.get().is_some()
    }
}

// --- Startup lifecycle (spec §2, §4 first-run flow) -----------------------

/// Outcome of the pre-pump startup probe. `KeychainLost` renders the same
/// full-screen recovery UI as a runtime `service://fatal`, with the
/// 24-word restore and OCNBK001 import entry points; `retryable` marks
/// the locked-keychain case that may recover after the user unlocks the
/// credential store.
pub enum StartupState {
    Onboarding,
    Open,
    KeychainLost { retryable: bool },
}

/// `startup_state()` wire payload for the frontend (camelCase; tagged
/// with the snake_case state name). Carries no key material.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum StartupStateDto {
    Onboarding,
    Open,
    KeychainLost { retryable: bool },
}

impl From<StartupState> for StartupStateDto {
    fn from(state: StartupState) -> Self {
        match state {
            StartupState::Onboarding => StartupStateDto::Onboarding,
            StartupState::Open => StartupStateDto::Open,
            StartupState::KeychainLost { retryable } => StartupStateDto::KeychainLost { retryable },
        }
    }
}

/// Decide the launch mode from the keychain and the store file, BEFORE
/// any service exists:
///
/// - phrase present → `Open` (open(Some) + spawn the pump);
/// - no phrase AND no store → `Onboarding`;
/// - no phrase but a store exists → `KeychainLost` — never auto-create a
///   new identity over an existing store;
/// - locked credential store → `KeychainLost { retryable: true }` (the
///   phrase may still be there after unlock).
pub fn decide_startup(kc: &dyn Keychain, store: &Path) -> StartupState {
    let lost = StartupState::KeychainLost { retryable: false };
    match kc.load() {
        Ok(Some(_)) => StartupState::Open,
        Ok(None) => {
            if store.exists() {
                lost
            } else {
                StartupState::Onboarding
            }
        }
        // A locked store may still hold the phrase: same recovery screen,
        // flagged retryable so the UI can offer "unlock and try again".
        Err(KeychainError::Locked) => StartupState::KeychainLost { retryable: true },
        Err(_) => {
            if store.exists() {
                lost
            } else {
                StartupState::Onboarding
            }
        }
    }
}

/// Fresh 24-word phrase handed to the UI exactly once (spec §4). No
/// `Debug` derive: the phrase must never render into a log line (R12).
#[derive(Clone, Serialize)]
pub struct MnemonicDto {
    pub phrase: String,
    /// Whether window content protection is on while the words show.
    pub protected: bool,
}

/// Where a store displaced by an OCNBK001 recovery lands: the same name
/// plus `.orphaned` — kept on disk, never deleted.
fn orphan_path(store: &Path) -> PathBuf {
    let mut name = std::ffi::OsString::from(store.file_name().unwrap_or_default());
    name.push(".orphaned");
    store.with_file_name(name)
}

/// SQLite keeps a database's write-ahead log and shared-memory index in
/// sibling files named `<store>-wal` / `<store>-shm`.
fn sqlite_sibling(store: &Path, suffix: &str) -> PathBuf {
    let mut name = std::ffi::OsString::from(store.file_name().unwrap_or_default());
    name.push(suffix);
    store.with_file_name(name)
}

/// Undo a partial `set aside` in reverse order (newest move first).
fn put_back(displaced: &[(PathBuf, PathBuf)]) {
    for (original, aside) in displaced.iter().rev() {
        let _ = std::fs::rename(aside, original);
    }
}

fn validate_mnemonic(phrase: &str) -> Result<(), CommandError> {
    // Typed rejection that never echoes the phrase back (R12).
    if phrase.split_whitespace().count() != 24 {
        return Err(CommandError::new(
            "bad_mnemonic",
            "the recovery phrase must be exactly 24 words",
        ));
    }
    ocn_chat::identity::root_secret_from_mnemonic(phrase)
        .map_err(|_| CommandError::new("bad_mnemonic", "the recovery phrase is not valid"))?;
    Ok(())
}

/// The 24 words single-spaced, whatever whitespace the phrase came with
/// (pasted line breaks, doubled spaces, padding). Everything the UI splits
/// on single spaces, and everything written to the keychain, is canonical.
pub(crate) fn normalize_phrase(phrase: &str) -> String {
    phrase.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(crate) fn keychain_error(err: KeychainError) -> CommandError {
    let code = match err {
        // The UI can offer retry-after-unlock for a locked store.
        KeychainError::Locked => "keychain_locked",
        _ => "keychain_unavailable",
    };
    CommandError::new(code, err.to_string())
}

/// Rollback helper: remove a store AND the identity-fingerprint sidecar
/// ocn-chat pins next to it. A leftover sidecar would false-positive as
/// `identity_mismatch` on the next create over the same path (I3).
fn remove_store_and_fingerprint(store: &Path) {
    let _ = std::fs::remove_file(ocn_chat::fingerprint::fingerprint_path(store));
    let _ = std::fs::remove_file(store);
}

/// Pre-pump identity lifecycle: create / restore / import, each ending
/// with the phrase persisted in the OS keychain and a store on disk.
/// Services opened here are dropped — the running session is (re)opened
/// from the keychain via `open_persisted` when the pump task spawns.
pub struct Lifecycle {
    pub keychain: Arc<dyn Keychain + Send + Sync>,
    pub store_path: PathBuf,
    /// App config dir injected from main.rs (never resolved via Tauri
    /// APIs down here): where `bootstrap_relays` looks for relays.txt.
    pub config_dir: PathBuf,
    /// `settings.json` beside the store (V1.1-A §8).
    pub settings_path: PathBuf,
}

impl Lifecycle {
    pub fn new<K: Keychain + Send + Sync + 'static>(
        keychain: K,
        store_path: PathBuf,
        config_dir: PathBuf,
        settings_path: PathBuf,
    ) -> Self {
        Self {
            keychain: Arc::new(keychain),
            store_path,
            config_dir,
            settings_path,
        }
    }

    /// Where attachment files live (docs/15 §6.2): a directory of their
    /// own beside the store — never one a clear or a delete walks.
    pub fn attachments_dir(&self) -> PathBuf {
        self.store_path.with_file_name("attachments")
    }

    /// §7.3: restore and import both require the phrase, so the backup is
    /// confirmed from the start. Written before the pump starts; a failed
    /// write only costs the red dot and is logged.
    pub fn mark_backup_confirmed(&self, user_id_hex: &str) {
        let mut settings = Settings::load(&self.settings_path);
        settings.mark_backup_confirmed(user_id_hex);
        if let Err(err) = settings.save(&self.settings_path) {
            tracing::warn!(error = %err, "could not record the backup confirmation");
        }
    }

    /// An identity is already running when both the store and a persisted
    /// phrase exist — lifecycle mutations must refuse then (double-click
    /// create, restore over a live identity).
    fn already_running(&self) -> bool {
        self.store_path.exists() && matches!(self.keychain.load(), Ok(Some(_)))
    }

    /// Fresh identity. The phrase is persisted to the keychain BEFORE it
    /// is returned — a phrase never persisted would lock the user out of
    /// their own store on the next launch. Fails `already_initialized`
    /// whenever a store exists (never create over one).
    pub async fn create(&self) -> Result<MnemonicDto, CommandError> {
        if self.store_path.exists() {
            return Err(CommandError::new(
                "already_initialized",
                "an identity already exists on this device",
            ));
        }
        let (chat, fresh) = ChatService::open_with_attachments(
            None,
            client_config(&self.config_dir),
            &self.store_path,
            Some(self.attachments_dir()),
        )
        .await
        .map_err(command_error)?;
        let phrase = fresh
            .ok_or_else(|| CommandError::new("internal", "fresh open returned no mnemonic"))?
            .to_string();
        drop(chat);
        if let Err(err) = self.keychain.store(&phrase) {
            // Roll the just-created store back so a failed persist returns
            // the app to Onboarding, not a permanent KeychainLost.
            remove_store_and_fingerprint(&self.store_path);
            return Err(keychain_error(err));
        }
        // §4.7: a new identity starts from default device settings.
        if let Err(err) = Settings::DEFAULT.save(&self.settings_path) {
            tracing::warn!(error = %err, "could not reset settings; defaults apply in memory");
        }
        Ok(MnemonicDto { phrase, protected: false })
    }

    /// Restore from a 24-word phrase (onboarding or KeychainLost
    /// recovery). The phrase is validated, the store is opened with it,
    /// and only then is the keychain written; a failed keychain write
    /// rolls a store created BY THIS CALL back (a pre-existing store —
    /// the KeychainLost case — is never removed).
    pub async fn restore(&self, phrase: &str) -> Result<(), CommandError> {
        if self.already_running() {
            return Err(CommandError::new(
                "already_initialized",
                "an identity already exists on this device",
            ));
        }
        // Stored canonical: the UI shows the phrase split on single spaces.
        let phrase = normalize_phrase(phrase);
        validate_mnemonic(&phrase)?;
        let store_preexisted = self.store_path.exists();
        let (chat, _) = ChatService::open_with_attachments(
            Some(phrase.clone()),
            client_config(&self.config_dir),
            &self.store_path,
            Some(self.attachments_dir()),
        )
        .await
        .map_err(command_error)?;
        drop(chat);
        if let Err(err) = self.keychain.store(&phrase) {
            if !store_preexisted {
                remove_store_and_fingerprint(&self.store_path);
            }
            return Err(keychain_error(err));
        }
        Ok(())
    }

    /// OCNBK001 import (onboarding or KeychainLost recovery). The target
    /// store must not exist (backup.rs contract): when recovering over a
    /// locked-out store it is moved aside to `<store>.orphaned` — kept,
    /// never deleted — before the backup is written.
    pub async fn import_backup(&self, backup_path: &str, phrase: &str) -> Result<(), CommandError> {
        if self.already_running() {
            return Err(CommandError::new(
                "already_initialized",
                "an identity already exists on this device",
            ));
        }
        // Stored canonical, same as restore().
        let phrase = normalize_phrase(phrase);
        validate_mnemonic(&phrase)?;
        // Each displaced file as (original path, path while set aside).
        let mut displaced: Vec<(PathBuf, PathBuf)> = Vec::new();
        let wal = sqlite_sibling(&self.store_path, "-wal");
        if self.store_path.exists() || wal.exists() {
            let orphan = orphan_path(&self.store_path);
            let orphan_wal = sqlite_sibling(&orphan, "-wal");
            if orphan.exists() || orphan_wal.exists() {
                return Err(CommandError::new(
                    "already_initialized",
                    "a previous orphaned store occupies the recovery slot; \
                     remove it before importing again",
                ));
            }
            // The store's WAL and shm travel with it: SQLite replays any
            // valid WAL found beside a WAL-mode database, so leaving them
            // next to the imported file would splice the old store's
            // uncheckpointed pages into the backup.
            let orphan_shm = sqlite_sibling(&orphan, "-shm");
            let slots = [
                (self.store_path.clone(), orphan),
                (wal, orphan_wal),
                (sqlite_sibling(&self.store_path, "-shm"), orphan_shm),
            ];
            for (original, aside) in slots {
                if !original.exists() {
                    continue;
                }
                if let Err(e) = std::fs::rename(&original, &aside) {
                    put_back(&displaced);
                    return Err(CommandError::new(
                        "store",
                        format!("could not set the old store aside: {e}"),
                    ));
                }
                displaced.push((original, aside));
            }
        }
        let imported = ocn_chat::backup::import_backup(
            &phrase,
            &crate::executor::expand_home(backup_path),
            &self.store_path,
        );
        if let Err(err) = imported {
            put_back(&displaced);
            return Err(CommandError::new("backup_import_failed", err.to_string()));
        }
        if let Err(err) = self.keychain.store(&phrase) {
            // Mirror create(): a failed persist must not strand a store
            // with no phrase. Put the displaced store back if there was one.
            remove_store_and_fingerprint(&self.store_path);
            put_back(&displaced);
            return Err(keychain_error(err));
        }
        Ok(())
    }

    /// The restart path: open the persisted identity from the keychain
    /// alone and hand the service to the pump task.
    pub async fn open_persisted(&self) -> Result<ChatService, CommandError> {
        let phrase = self
            .keychain
            .load()
            .map_err(keychain_error)?
            .ok_or_else(|| {
                CommandError::new(
                    "internal",
                    "no stored phrase: run onboarding or recovery first",
                )
            })?;
        let (chat, _) = ChatService::open_with_attachments(
            Some(phrase),
            client_config(&self.config_dir),
            &self.store_path,
            Some(self.attachments_dir()),
        )
        .await
        .map_err(command_error)?;
        Ok(chat)
    }
}

// --- Fatal-event decision (spec §3: pump death → service://fatal) ---------

/// `service://fatal` payload: a code-like reason string only — never an
/// inner error Debug dump, never dynamic content that could carry
/// secrets (spec §4).
#[derive(Debug, Clone, Serialize)]
pub struct FatalDto {
    pub reason: String,
}

/// How the pump body ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PumpTermination {
    /// The loop ran to its exit (channel disconnected) or the loop task
    /// died silently — with the shell still holding the installed sender
    /// this can only be abnormal: the managed `CommandTx` outlives the UI.
    LoopExit,
    /// A panic unwound through the pump thread body.
    Panicked,
}

/// The fatal reason for a terminated pump task, or `None` when no service
/// was ever installed (onboarding/recovery screen — a missing pump is the
/// expected state there, nothing to be fatal about). Pure so the emit
/// path around the real `AppHandle` stays untested glue.
pub fn fatal_reason(
    termination: PumpTermination,
    service_installed: bool,
) -> Option<&'static str> {
    if !service_installed {
        return None;
    }
    Some(match termination {
        PumpTermination::LoopExit => "service_task_stopped",
        PumpTermination::Panicked => "service_task_panicked",
    })
}

/// Managed shell state: the lifecycle plus the command channel slot.
/// `op_lock` serializes the three lifecycle commands so a double-clicked
/// create deterministically sees the second call fail `already_initialized`.
pub struct ShellState {
    pub lifecycle: Lifecycle,
    /// Handed to the pump when a session starts (V1.1-A).
    pub pump_deps: PumpDeps,
    /// System authentication for the shell commands (V1.1-A §3).
    pub auth: crate::presence::AuthPorts,
    pub cmd_tx: CommandTx,
    pub op_lock: tokio::sync::Mutex<()>,
}


/// Spawn the pump task over an already-opened service and install its
/// sender into the shared `CommandTx` slot.
///
/// ChatService holds a rusqlite `Connection` (`!Sync`), so the sequential
/// pump loop is `!Send`: it runs on a dedicated thread under a `LocalSet`
/// (a single-threaded tokio runtime). That also pins the SQLite store to
/// one thread, which the sequential design wants anyway. Commands cross
/// via the mpsc channel; replies via oneshot — both `Send`.
pub fn spawn_service_task(
    chat: ChatService,
    app: tauri::AppHandle,
    cmd_tx: &CommandTx,
    deps: crate::pump::PumpDeps,
) {
    let (tx, rx) = mpsc::channel(COMMAND_CHANNEL_CAPACITY);
    cmd_tx
        .install(tx)
        .expect("one service task per process");
    let cmd_tx = cmd_tx.clone();
    let fatal_app = app.clone();
    std::thread::Builder::new()
        .name("ocn-pump".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("pump runtime");
            let local = tokio::task::LocalSet::new();
            local.spawn_local(async move {
                // The loop lives in pump.rs, lock-gated and testable.
                let session = crate::pump::open_session(chat, &deps, SystemClock.now());
                crate::pump::run_pump(
                    session,
                    rx,
                    &crate::pump::TauriSink(app),
                    &SystemClock,
                    crate::pump::PRODUCTION_TIMING,
                )
                .await;
            });
            // Spec §3: a dead pump task is runtime-irrecoverable — emit
            // service://fatal. Every exit path lands here: the loop task
            // ending (its panic is swallowed by tokio, the LocalSet just
            // completes) or a panic unwinding through the thread body
            // itself (caught below). There is no deliberate shutdown
            // path — the managed CommandTx outlives the UI — so ANY
            // termination with the service still installed is fatal.
            let termination = match std::panic::catch_unwind(
                std::panic::AssertUnwindSafe(|| rt.block_on(local)),
            ) {
                Ok(()) => PumpTermination::LoopExit,
                Err(_) => PumpTermination::Panicked,
            };
            if let Some(reason) = fatal_reason(termination, cmd_tx.service_installed()) {
                let _ = fatal_app.emit(
                    "service://fatal",
                    FatalDto {
                        reason: reason.to_string(),
                    },
                );
            }
        })
        .expect("spawn pump thread");
}

#[cfg(test)]
mod lifecycle_tests {
    use super::*;
    use crate::executor::client_config;
    use crate::keychain::InMemKeychain;

    /// Keychain whose platform store is locked (retry-after-unlock case).
    struct DeniedKeychain;
    impl Keychain for DeniedKeychain {
        fn store(&self, _: &str) -> Result<(), KeychainError> {
            Err(KeychainError::Locked)
        }
        fn load(&self) -> Result<Option<String>, KeychainError> {
            Err(KeychainError::Locked)
        }
    }

    /// docs/15 §6.2 (P10): attachment files live in a directory of their
    /// own beside the store, never inside one a clear or a delete walks.
    #[test]
    fn attachments_live_beside_the_store() {
        let l = Lifecycle::new(
            InMemKeychain::default(),
            std::path::Path::new("/data/ocn/chat.db").to_path_buf(),
            std::path::Path::new("/data/ocn").to_path_buf(),
            std::path::Path::new("/data/ocn/settings.json").to_path_buf(),
        );
        assert_eq!(
            l.attachments_dir(),
            std::path::Path::new("/data/ocn/attachments").to_path_buf()
        );
    }

    #[tokio::test]
    async fn lifecycle_falls_back_to_onboarding_when_keychain_locked() {
        let kc = InMemKeychain::default(); // empty = first run
        let dir = tempfile::tempdir().unwrap();
        let state = decide_startup(&kc, &dir.path().join("store.db"));
        assert!(matches!(state, StartupState::Onboarding));
        // After create: phrase written to keychain, store created.
        // (store_path is the store FILE — brief test 3 pins that shape.)
        let l = Lifecycle::new(kc, dir.path().join("store.db"), dir.path().to_path_buf(), settings_path(&dir));
        let m = l.create().await.unwrap();
        assert_eq!(m.phrase.split_whitespace().count(), 24, "24 words (R14)");
        // Restart: keychain now feeds open(Some).
        assert!(matches!(
            decide_startup(l.keychain.as_ref(), &l.store_path),
            StartupState::Open
        ));
    }

    #[tokio::test]
    async fn create_identity_twice_fails_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let l = Lifecycle::new(
            InMemKeychain::default(),
            dir.path().join("store.db"),
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        let _ = l.create().await.unwrap();
        // unwrap_err() would need MnemonicDto: Debug (R12: never derived
        // for mnemonic-bearing types) — take the error out manually.
        let err = l
            .create()
            .await
            .err()
            .expect("second create must fail cleanly");
        assert_eq!(err.code, "already_initialized");
    }

    #[tokio::test]
    async fn keychain_lost_with_existing_store_is_fatal_not_new_identity() {
        let dir = tempfile::tempdir().unwrap();
        let l = Lifecycle::new(
            InMemKeychain::default(),
            dir.path().join("store.db"),
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        let _ = l.create().await.unwrap();
        // Simulate a fresh keychain (OS cleared) but an existing store:
        let state = decide_startup(&InMemKeychain::default(), &l.store_path);
        assert!(
            matches!(state, StartupState::KeychainLost { .. }),
            "must never silently create a new identity over an existing store"
        );
    }

    #[test]
    fn locked_keychain_is_retryable_keychain_lost_even_without_store() {
        // A locked credential store may still hold the phrase: report the
        // same fatal-recovery state, flagged retryable after unlock.
        let dir = tempfile::tempdir().unwrap();
        let state = decide_startup(&DeniedKeychain, &dir.path().join("store.db"));
        assert!(matches!(
            state,
            StartupState::KeychainLost { retryable: true }
        ));
    }

    #[tokio::test]
    async fn restore_rejects_bad_phrase_typed_and_without_echoing_it() {
        let dir = tempfile::tempdir().unwrap();
        let l = Lifecycle::new(
            InMemKeychain::default(),
            dir.path().join("store.db"),
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        // Wrong word count.
        let err = l.restore("abandon abandon art").await.unwrap_err();
        assert_eq!(err.code, "bad_mnemonic");
        // 24 words but not valid BIP-39: distinct marker words that must
        // never leak into the error copy (R12).
        let bad = "zephyr quixotic ".repeat(10) + "zephyr quixotic art art";
        assert_eq!(bad.split_whitespace().count(), 24);
        let err = l.restore(&bad).await.unwrap_err();
        assert_eq!(err.code, "bad_mnemonic");
        assert!(!err.message.contains("zephyr"), "{} leaked phrase", err.message);
        // Nothing was persisted by the failed attempts.
        assert!(!l.store_path.exists());
    }

    #[tokio::test]
    async fn restore_persists_keychain_and_reopens_like_a_restart() {
        // Standard BIP-39 24-word all-abandon vector (23x abandon + art).
        let phrase = "abandon abandon abandon abandon abandon abandon abandon \
                      abandon abandon abandon abandon abandon abandon abandon \
                      abandon abandon abandon abandon abandon abandon abandon \
                      abandon abandon art";
        let dir = tempfile::tempdir().unwrap();
        let l = Lifecycle::new(
            InMemKeychain::default(),
            dir.path().join("store.db"),
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        l.restore(phrase).await.unwrap();
        assert!(l.keychain.load().unwrap().as_deref() == Some(phrase.trim()));
        assert!(matches!(
            decide_startup(l.keychain.as_ref(), &l.store_path),
            StartupState::Open
        ));
        // The restart path itself opens from the keychain alone.
        drop(l.open_persisted().await.unwrap());
    }

    /// The same phrase as a user may type or paste it: padded, a doubled
    /// space, a line break and a tab.
    fn messy(phrase: &str) -> String {
        format!(
            " \n{}  ",
            phrase
                .replacen("abandon abandon", "abandon  abandon", 1)
                .replacen(" art", "\n\tart", 1)
        )
    }

    #[tokio::test]
    async fn restore_stores_the_phrase_as_single_spaced_words() {
        // 2026-11-26 acceptance bug: the phrase went into the keychain
        // exactly as typed, and the reveal later split it on single
        // spaces (25 cells, one masked for good).
        let phrase = "abandon abandon abandon abandon abandon abandon abandon \
                      abandon abandon abandon abandon abandon abandon abandon \
                      abandon abandon abandon abandon abandon abandon abandon \
                      abandon abandon art";
        let typed = messy(phrase);
        assert!(typed.split(' ').count() > 24, "the fixture must not be canonical");

        let dir = tempfile::tempdir().unwrap();
        let l = Lifecycle::new(
            InMemKeychain::default(),
            dir.path().join("store.db"),
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        l.restore(&typed).await.unwrap();
        assert_eq!(l.keychain.load().unwrap().as_deref(), Some(phrase));
        assert!(matches!(
            decide_startup(l.keychain.as_ref(), &l.store_path),
            StartupState::Open
        ));

        // Whitespace never changes the identity: the restart path opens
        // the store from the stored phrase, to the same user a canonical
        // restore would produce.
        let other = tempfile::tempdir().unwrap();
        let canonical = Lifecycle::new(
            InMemKeychain::default(),
            other.path().join("store.db"),
            other.path().to_path_buf(),
            settings_path(&other),
        );
        canonical.restore(phrase).await.unwrap();
        let opened = l.open_persisted().await.unwrap();
        let opened_canonical = canonical.open_persisted().await.unwrap();
        assert_eq!(
            crate::protocol::hex(&opened.core().user_id()),
            crate::protocol::hex(&opened_canonical.core().user_id())
        );
    }

    #[tokio::test]
    async fn restore_with_wrong_phrase_over_existing_store_is_typed_mismatch() {
        // I3: a wrong-but-valid phrase over a KeychainLost store must not
        // silently re-key it. The typed error reaches the UI, the keychain
        // is NOT overwritten, and the store stays on disk.
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store.db");
        let created = Lifecycle::new(
            InMemKeychain::default(),
            store.clone(),
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        let m = created.create().await.unwrap();
        let right_phrase = m.phrase;

        // Keychain lost (fresh keychain) over the existing store.
        let l = Lifecycle::new(
            InMemKeychain::default(),
            store.clone(),
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        assert!(matches!(
            decide_startup(l.keychain.as_ref(), &l.store_path),
            StartupState::KeychainLost { .. }
        ));
        // Wrong but valid: the standard all-abandon BIP-39 vector.
        let wrong = "abandon abandon abandon abandon abandon abandon abandon \
                     abandon abandon abandon abandon abandon abandon abandon \
                     abandon abandon abandon abandon abandon abandon abandon \
                     abandon abandon art";
        let err = l.restore(wrong).await.unwrap_err();
        assert_eq!(err.code, "identity_mismatch");
        // Keychain untouched (still empty) and store intact.
        assert!(l.keychain.load().unwrap().is_none(), "keychain must not be overwritten");
        assert!(store.exists(), "store must be left intact");

        // The right phrase still restores cleanly after the refusal.
        l.restore(&right_phrase).await.unwrap();
        assert!(l.keychain.load().unwrap().as_deref() == Some(right_phrase.as_str()));
    }

    #[tokio::test]
    async fn failed_keychain_persist_rolls_back_store_and_fingerprint() {
        // The rollback paths must also remove the identity fingerprint
        // sidecar ocn-chat pins next to the store, or the next create
        // over the same path would false-positive as identity_mismatch.
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store.db");
        let l = Lifecycle::new(
            DeniedKeychain,
            store.clone(),
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        let err = l.create().await.err().expect("persist must fail");
        assert_eq!(err.code, "keychain_locked");
        assert!(!store.exists(), "store rolled back");
        assert!(
            !ocn_chat::fingerprint::fingerprint_path(&store).exists(),
            "fingerprint sidecar rolled back with the store"
        );
    }

    #[tokio::test]
    async fn import_backup_recovers_over_lost_store_keeping_the_orphan() {
        let dir = tempfile::tempdir().unwrap();

        // Seed a backup from a throwaway identity.
        let (seed, mnemonic) =
            ChatService::open(None, client_config(dir.path()), &dir.path().join("seed.db"))
                .await
                .unwrap();
        let backup = dir.path().join("seed.ocnbk");
        seed.export_backup(&backup, ocn_chat::backup::BackupScope::Full).unwrap();
        let phrase = mnemonic.unwrap().to_string();
        let seed_user = crate::protocol::hex(&seed.core().user_id());
        drop(seed);

        // First run created an identity, then the keychain was lost: the
        // recovery lifecycle sees an empty keychain over the same store.
        let l = Lifecycle::new(
            InMemKeychain::default(),
            dir.path().join("store.db"),
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        let _ = l.create().await.unwrap();
        let store = l.store_path.clone();
        let orphan = orphan_path(&store);
        assert!(!orphan.exists());
        let l = Lifecycle::new(
            InMemKeychain::default(),
            store,
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        assert!(matches!(
            decide_startup(l.keychain.as_ref(), &l.store_path),
            StartupState::KeychainLost { .. }
        ));

        // OCNBK001 recovery from the KeychainLost screen: the existing
        // store is moved aside (never deleted), the backup takes its place.
        // Typed with stray whitespace: the keychain gets the 24 words,
        // single-spaced (2026-11-26 acceptance bug).
        let typed = format!(" \n{} ", phrase.replacen(' ', "  ", 1));
        l.import_backup(backup.to_str().unwrap(), &typed)
            .await
            .unwrap();
        assert!(orphan.exists(), "the locked-out store is preserved aside");
        assert_eq!(l.keychain.load().unwrap().as_deref(), Some(phrase.as_str()));
        assert!(matches!(
            decide_startup(l.keychain.as_ref(), &l.store_path),
            StartupState::Open
        ));
        let opened = l.open_persisted().await.unwrap();
        assert_eq!(crate::protocol::hex(&opened.core().user_id()), seed_user);
    }

    // Not on Windows: the forgotten service keeps its handles open for the
    // life of the test process, and Windows refuses to rename a file another
    // handle holds (os error 32). A real quit ends the process, which is
    // the situation the test simulates; there the handles are gone.
    #[cfg(not(target_os = "windows"))]
    #[tokio::test]
    async fn import_backup_does_not_inherit_the_displaced_stores_wal() {
        let dir = tempfile::tempdir().unwrap();
        let store = dir.path().join("store.db");

        // The identity exports a backup, then commits one more message
        // that never leaves the WAL: the service is dropped without
        // closing its connection, which is what the shell leaves behind
        // on exit (store.db-wal survives a normal quit).
        let (svc, mnemonic) =
            ChatService::open(None, client_config(dir.path()), &store).await.unwrap();
        let phrase = mnemonic.unwrap().to_string();
        let group = [7u8; 32];
        let committed = |id: [u8; 32], body: &[u8], now: u64| {
            svc.core()
                .store()
                .chat_insert_outbound(group, id, body, ocn_chat::state::STATE_R0, now)
                .unwrap();
        };
        committed([1u8; 32], b"backed up", 1_000);
        let backup = dir.path().join("identity.ocnbk");
        svc.export_backup(&backup, ocn_chat::backup::BackupScope::Full).unwrap();
        committed([2u8; 32], b"after the backup", 2_000);
        let wal = dir.path().join("store.db-wal");
        assert!(
            std::fs::metadata(&wal).map(|m| m.len() > 32).unwrap_or(false),
            "precondition: a committed frame sits in the WAL"
        );
        std::mem::forget(svc);

        // Keychain lost over that store -> OCNBK001 recovery. The imported
        // store must hold exactly the backup: SQLite replays any valid WAL
        // found beside a WAL-mode database, so the displaced store's WAL
        // must travel with it instead of staying next to the new file.
        let l = Lifecycle::new(
            InMemKeychain::default(),
            store,
            dir.path().to_path_buf(),
            settings_path(&dir),
        );
        l.import_backup(backup.to_str().unwrap(), &phrase).await.unwrap();
        // Checked before the first open: opening the imported store starts
        // a fresh WAL of its own.
        assert!(!wal.exists(), "no stale WAL beside the imported store");
        assert!(dir.path().join("store.db.orphaned-wal").exists(), "the orphan keeps its WAL");
        let chat = l.open_persisted().await.unwrap();
        let bodies: Vec<Vec<u8>> = chat
            .core()
            .store()
            .chat_list_outbound(group)
            .unwrap()
            .into_iter()
            .map(|row| row.body)
            .collect();
        assert_eq!(
            bodies,
            vec![b"backed up".to_vec()],
            "the post-backup commit must not leak into the imported store"
        );
    }

    fn settings_path(dir: &tempfile::TempDir) -> PathBuf {
        dir.path().join(crate::settings::SETTINGS_FILE)
    }

    #[tokio::test]
    async fn create_resets_settings_to_defaults() {
        // §4.7: a new identity must not inherit the previous one's lock or
        // "backup confirmed" mark.
        let dir = tempfile::tempdir().unwrap();
        let path = settings_path(&dir);
        crate::settings::Settings {
            idle_lock: crate::lock::IdleLock::Minutes(15),
            backup_confirmed_for: Some("ab".repeat(32)),
            lan_discovery: true,
            lan_direct: false,
        }
        .save(&path)
        .unwrap();
        let l = Lifecycle::new(
            InMemKeychain::default(),
            dir.path().join("store.db"),
            dir.path().to_path_buf(),
            path.clone(),
        );
        let created = l.create().await.unwrap();
        assert!(!created.protected, "the command layer turns protection on later");
        assert_eq!(crate::settings::Settings::load(&path), crate::settings::Settings::DEFAULT);
    }

    #[tokio::test]
    async fn backup_confirmation_is_bound_to_the_identity_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let path = settings_path(&dir);
        let l = Lifecycle::new(
            InMemKeychain::default(),
            dir.path().join("store.db"),
            dir.path().to_path_buf(),
            path.clone(),
        );
        l.create().await.unwrap();
        let chat = l.open_persisted().await.unwrap();
        let user_id = crate::protocol::hex(&chat.core().user_id());
        drop(chat);

        l.mark_backup_confirmed(&user_id);
        let settings = crate::settings::Settings::load(&path);
        assert!(settings.confirms_backup_for(&user_id));
        assert!(!settings.confirms_backup_for(&"00".repeat(32)), "another identity inherits nothing");
    }
}

#[cfg(test)]
mod fatal_event_tests {
    use super::*;

    #[test]
    fn pump_death_with_service_installed_is_fatal_with_coded_reason() {
        // Loop task ended (channel gone or task died) while the shell
        // still holds the installed sender: fatal, code-like reason only.
        assert_eq!(
            fatal_reason(PumpTermination::LoopExit, true),
            Some("service_task_stopped")
        );
        assert_eq!(
            fatal_reason(PumpTermination::Panicked, true),
            Some("service_task_panicked")
        );
        // No service installed (onboarding / recovery never completed):
        // a terminated pump is nothing to be fatal about.
        assert_eq!(fatal_reason(PumpTermination::LoopExit, false), None);
        assert_eq!(fatal_reason(PumpTermination::Panicked, false), None);
    }

    #[test]
    fn fatal_dto_is_a_static_reason_string_only() {
        // Spec §3/§4: the payload must be a code-like string — no inner
        // error Debug dumps, no dynamic content that could carry secrets.
        let value =
            serde_json::to_value(FatalDto { reason: "service_task_panicked".into() }).unwrap();
        assert_eq!(value["reason"], "service_task_panicked");
        assert_eq!(value.as_object().unwrap().len(), 1);
    }
}
