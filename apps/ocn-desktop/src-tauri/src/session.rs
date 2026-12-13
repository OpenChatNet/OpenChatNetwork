//! The app lock (V1.1-A §4, §5, §6, §7): the pump's wrapper around
//! `ServiceCore`. Every command passes an explicit allowlist, every
//! deadline is judged here, and every lock-state change becomes a notice
//! that the pump turns into an event.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
use std::path::Path;
#[cfg(test)]
use tokio::sync::mpsc;

use crate::executor::{expand_home, ServiceCore};
use crate::keychain::Keychain;
use crate::lock::{IdleLock, LockState, Now, Window};
use crate::mnemonic_file;
use crate::presence::UserPresence;
use crate::protocol::{AppStateDto, Command, CommandError, Reply, SpotCheck};
use crate::protection::ContentProtection;
use crate::service::{keychain_error, normalize_phrase, MnemonicDto};
use crate::settings::Settings;

/// How long the phrase stays on screen after a reveal (§5.2).
pub const REVEAL_LIMIT: Duration = Duration::from_secs(60);
/// Fallback for the creation page (§7.2).
pub const CREATION_LIMIT: Duration = Duration::from_secs(10 * 60);

/// A lock-state change the pump must turn into an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Notice {
    Locked {
        reason: &'static str,
    },
    Unlocked,
    MnemonicConcealed {
        cause: &'static str,
    },
}

/// The complete list of what works while locked (§4.3). The list is a
/// `matches!`: a `Command` variant not named here is **silently** refused
/// while locked, so the real net is the refused-list test below — a new
/// variant goes into it. The own picture
/// is the one exception to "no business data on the lock screen": the
/// lock screen shows it in place of the app logo (product decision
/// 2026-11-30). It reveals nothing but what the user chose as their
/// own avatar, and the pump's own profile is the only row it reads.
pub fn allowed_when_locked(command: &Command) -> bool {
    matches!(
        command,
        Command::AppState
            | Command::Unlock { .. }
            | Command::LockNow
            | Command::TouchActivity
            | Command::OwnPicture
    )
}

pub struct Session {
    core: ServiceCore,
    settings: Settings,
    settings_path: PathBuf,
    keychain: Arc<dyn Keychain + Send + Sync>,
    presence: Arc<dyn UserPresence>,
    protection: Arc<dyn ContentProtection>,
    lock: LockState,
    /// The 60-second reveal on the "identity and backup" page.
    reveal: Option<Window>,
    /// The 10-minute fallback of the creation page.
    creation: Option<Window>,
    notices: Vec<Notice>,
    /// Test seam: pushed envelopes are taken from here before the network.
    #[cfg(test)]
    test_pushes: Option<mpsc::UnboundedReceiver<ocn_proto::v1::MessageEnvelope>>,
}

impl Session {
    pub fn new(
        mut core: ServiceCore,
        settings: Settings,
        settings_path: PathBuf,
        keychain: Arc<dyn Keychain + Send + Sync>,
        presence: Arc<dyn UserPresence>,
        protection: Arc<dyn ContentProtection>,
        now: Now,
    ) -> Self {
        // §7.3: the flag is "confirmed for this identity", read at start.
        core.set_backup_confirmed(settings.confirms_backup_for(&core.user_id_hex()));
        let idle = settings.idle_lock;
        Self {
            core,
            settings,
            settings_path,
            keychain,
            presence,
            protection,
            lock: LockState::new(idle, now),
            reveal: None,
            creation: None,
            notices: Vec::new(),
            #[cfg(test)]
            test_pushes: None,
        }
    }

    pub fn core_mut(&mut self) -> &mut ServiceCore {
        &mut self.core
    }

    /// Read-only access, for things the session only observes (the
    /// transfer Notify the pump waits on).
    pub fn core(&self) -> &ServiceCore {
        &self.core
    }

    pub fn is_locked(&self) -> bool {
        self.lock.is_locked()
    }

    /// The pump's loop-top pass (§4.4). Fixed order: idle, reveal,
    /// creation.
    pub fn expire(&mut self, now: Now) {
        if self.lock.idle_expired(now) {
            self.enter_lock("idle");
        }
        if self.reveal.is_some_and(|window| window.reached(now)) {
            self.conceal("deadline");
        }
        if self.creation.is_some_and(|window| window.reached(now)) {
            self.conceal("creationDeadline");
        }
    }

    /// When the next deadline falls, for the pump's `sleep_until`.
    pub fn next_wake(&self, now: Now) -> Option<Duration> {
        let mut soonest: Option<Duration> = None;
        for window in self.reveal.iter().chain(self.creation.iter()).chain(self.lock.idle_window().iter()) {
            let left = window.remaining(now);
            soonest = Some(match soonest {
                Some(current) => current.min(left),
                None => left,
            });
        }
        soonest
    }

    pub fn take_notices(&mut self) -> Vec<Notice> {
        std::mem::take(&mut self.notices)
    }

    /// The one business read allowed while locked (§4.6).
    pub fn app_state(&self) -> AppStateDto {
        AppStateDto {
            locked: self.is_locked(),
            idle_lock_minutes: self.lock.idle_lock().minutes(),
            auth: self.presence.availability().into(),
        }
    }

    pub async fn execute(&mut self, command: Command, now: Now) -> Result<Reply, CommandError> {
        self.expire(now);
        if self.is_locked() && !allowed_when_locked(&command) {
            return Err(CommandError::new("locked", "the app is locked"));
        }
        match command {
            Command::AppState => Ok(Reply::AppState(self.app_state())),
            // `grant: _` is the single use (§4.2): ownership ends in the match.
            Command::Unlock { grant: _ } => {
                if self.lock.unlock(now) {
                    tracing::info!("app unlocked");
                    self.notices.push(Notice::Unlocked);
                }
                Ok(Reply::Unlocked)
            }
            Command::LockNow => {
                self.enter_lock("manual");
                Ok(Reply::Unit)
            }
            // §4.3: the idle window refreshes on the activity signal only
            // — background traffic (polls, refreshes) must not keep the
            // app open — and never while locked.
            Command::TouchActivity => {
                if !self.is_locked() {
                    self.lock.touch(now);
                }
                Ok(Reply::Unit)
            }
            Command::RevealMnemonic { grant: _ } => {
                // §5.1: read, protect, then arm the deadline. Any failure
                // returns no phrase and leaves protection off. On a
                // platform without verified window protection (the
                // Windows beta, ruling 2026-12-01) the phrase shows
                // unprotected and the DTO says so.
                let phrase = self.phrase()?;
                let supported = crate::protection::platform_supported();
                if supported && self.protection.set(true).is_err() {
                    let _ = self.protection.set(false);
                    return Err(CommandError::new(
                        "protection_unavailable",
                        "window content protection could not be turned on",
                    ));
                }
                self.reveal = Some(Window::starting(now, REVEAL_LIMIT));
                Ok(Reply::Mnemonic(MnemonicDto {
                    phrase,
                    protected: supported,
                }))
            }
            Command::HideMnemonic => {
                self.conceal("user");
                Ok(Reply::Unit)
            }
            Command::ExportMnemonic { out_path, grant: _ } => {
                let phrase = self.phrase()?;
                let path = expand_home(&out_path);
                if !path.is_absolute() {
                    return Err(CommandError::new(
                        "invalid_path",
                        "choose an absolute path for the recovery phrase file",
                    ));
                }
                if let Err(reason) = mnemonic_file::write(&path, &phrase) {
                    tracing::warn!(reason, "recovery phrase export failed");
                    return Err(CommandError::new(
                        "export_failed",
                        "the recovery phrase file could not be written",
                    ));
                }
                // §6.4: a copy now exists outside the app. The file is
                // written, so a failed settings write only costs the dot.
                if let Err(err) = self.confirm_backup() {
                    tracing::warn!(code = %err.code, "export succeeded but the confirmation was not recorded");
                }
                Ok(Reply::MnemonicExported {
                    out_path: path.display().to_string(),
                })
            }
            Command::MarkBackupWritten => {
                self.confirm_backup()?;
                Ok(Reply::Unit)
            }
            Command::BeginCreationProtection => {
                self.creation = Some(Window::starting(now, CREATION_LIMIT));
                // §7.2: creation never blocks on protection.
                let protected = self.protection.set(true).is_ok();
                if !protected {
                    tracing::warn!("creation page shows the phrase without content protection");
                }
                Ok(Reply::Protection(protected))
            }
            Command::EndCreationProtection => {
                self.conceal("user");
                Ok(Reply::Unit)
            }
            Command::ConfirmBackup { check, grant } => {
                if !check.valid() {
                    return Err(CommandError::new(
                        "bad_request",
                        "the spot check needs two different positions from 1 to 24",
                    ));
                }
                // Not evaluated before the required authentication (§7.4).
                if grant.is_none() && self.lock.spot_check_needs_auth() {
                    return Ok(Reply::SpotCheck {
                        correct: false,
                        auth_required: true,
                    });
                }
                let correct = self.spot_check_matches(&check)?;
                if correct {
                    self.lock.reset_spot_failures();
                    self.confirm_backup()?;
                } else {
                    self.lock.register_spot_failure();
                }
                Ok(Reply::SpotCheck {
                    correct,
                    auth_required: false,
                })
            }
            Command::SetIdleLock { minutes, grant: _ } => {
                if !matches!(minutes, 0 | 5 | 15) {
                    return Err(CommandError::new(
                        "bad_request",
                        "the idle lock is off, 5, or 15 minutes",
                    ));
                }
                let idle = IdleLock::from_minutes(minutes);
                let previous = self.lock.idle_lock();
                self.lock.set_idle_lock(idle, now);
                self.settings.idle_lock = idle;
                if let Err(err) = self.settings.save(&self.settings_path) {
                    // Keep memory and file in step.
                    self.settings.idle_lock = previous;
                    self.lock.set_idle_lock(previous, now);
                    return Err(CommandError::new(
                        "settings",
                        format!("device settings could not be saved: {err}"),
                    ));
                }
                Ok(Reply::Unit)
            }
            Command::SetLanDiscovery { enabled } => {
                // The service first: a switch that cannot start (mDNS
                // refused by the firewall) is refused here, settings
                // untouched. Then the file; a failed save puts the
                // service back.
                self.core_mut().set_lan_discovery(enabled, false).await?;
                let previous = self.settings.lan_discovery;
                self.settings.lan_discovery = enabled;
                if let Err(err) = self.settings.save(&self.settings_path) {
                    self.settings.lan_discovery = previous;
                    if let Err(revert) = self.core_mut().set_lan_discovery(previous, false).await {
                        tracing::warn!(
                            code = %revert.code,
                            "LAN discovery was not put back after a failed settings save"
                        );
                    }
                    return Err(CommandError::new(
                        "settings",
                        format!("device settings could not be saved: {err}"),
                    ));
                }
                Ok(Reply::Unit)
            }
            Command::SetLanDirect { enabled } => {
                // The service first: a switch that cannot start (the port
                // is refused) is refused here, settings untouched. Then
                // the file; a failed save puts the service back.
                self.core_mut().set_lan_direct(enabled).await?;
                let previous = self.settings.lan_direct;
                self.settings.lan_direct = enabled;
                if let Err(err) = self.settings.save(&self.settings_path) {
                    self.settings.lan_direct = previous;
                    if let Err(revert) = self.core_mut().set_lan_direct(previous).await {
                        tracing::warn!(
                            code = %revert.code,
                            "LAN direct transfer was not put back after a failed settings save"
                        );
                    }
                    return Err(CommandError::new(
                        "settings",
                        format!("device settings could not be saved: {err}"),
                    ));
                }
                Ok(Reply::Unit)
            }
            // Everything else is the executor's, already gated by the
            // allowlist and the lock check above.
            command => self.core.execute(command).await,
        }
    }

    /// The pump's startup (docs/13 section 9.2): the switch the user left
    /// on is applied before the pump's own first relay search (the
    /// bootstrap dials began when the service was opened). A failure is
    /// logged, not fatal: the node still runs on the public relays, and
    /// the page's switch shows the truth (off) rather than what the file
    /// says.
    pub async fn restore_lan_discovery(&mut self) {
        if !self.settings.lan_discovery {
            return;
        }
        if let Err(err) = self.core_mut().set_lan_discovery(true, false).await {
            tracing::warn!(
                code = %err.code,
                error = %err.message,
                "LAN discovery could not be turned on at startup"
            );
        }
    }

    /// The pump's startup (LAN direct transfer spec §8): the switch the
    /// user left on is applied after LAN discovery. A failure is logged,
    /// not fatal: the page's switch shows the truth (off) rather than what
    /// the file says.
    pub async fn restore_lan_direct(&mut self) {
        if !self.settings.lan_direct {
            return;
        }
        if let Err(err) = self.core_mut().set_lan_direct(true).await {
            tracing::warn!(
                code = %err.code,
                error = %err.message,
                "LAN direct transfer could not be turned on at startup"
            );
        }
    }

    /// Pushed relay envelopes, the test queue first (test builds only).
    pub async fn recv_push(&mut self) -> Option<ocn_proto::v1::MessageEnvelope> {
        #[cfg(test)]
        if let Some(queue) = self.test_pushes.as_mut() {
            if let Some(envelope) = queue.recv().await {
                return Some(envelope);
            }
        }
        self.core.recv_push().await
    }

    #[cfg(test)]
    pub fn set_push_queue_for_test(&mut self, queue: mpsc::UnboundedReceiver<ocn_proto::v1::MessageEnvelope>) {
        self.test_pushes = Some(queue);
    }

    /// The phrase from the keychain, refused unless it is 24 words, and
    /// single-spaced: a phrase stored before the keychain was written
    /// canonical keeps the whitespace it was typed with.
    fn phrase(&self) -> Result<String, CommandError> {
        let phrase = self
            .keychain
            .load()
            .map_err(keychain_error)?
            .filter(|phrase| phrase.split_whitespace().count() == 24)
            .map(|phrase| normalize_phrase(&phrase))
            .ok_or_else(|| {
                CommandError::new("keychain_unavailable", "the recovery phrase is not readable")
            })?;
        Ok(phrase)
    }

    /// Save first, then the runtime flag (§7.3).
    fn confirm_backup(&mut self) -> Result<(), CommandError> {
        let user_id = self.core.user_id_hex();
        self.settings.mark_backup_confirmed(&user_id);
        self.settings
            .save(&self.settings_path)
            .map_err(|err| CommandError::new("settings", format!("device settings could not be saved: {err}")))?;
        self.core.set_backup_confirmed(true);
        Ok(())
    }

    fn spot_check_matches(&self, check: &SpotCheck) -> Result<bool, CommandError> {
        let phrase = self.phrase()?;
        let words: Vec<&str> = phrase.split_whitespace().collect();
        let matches = |pos: u8, guess: &str| {
            words
                .get(usize::from(pos) - 1)
                .is_some_and(|expected| fold(expected) == fold(guess))
        };
        Ok(matches(check.pos_a, &check.word_a) && matches(check.pos_b, &check.word_b))
    }

    /// Turns protection off and reports it, whatever kept it on. `false`
    /// when nothing was showing (so repeats stay silent).
    fn conceal(&mut self, cause: &'static str) -> bool {
        let showing = self.reveal.take().is_some() | self.creation.take().is_some();
        if !showing {
            return false;
        }
        let _ = self.protection.set(false);
        self.notices.push(Notice::MnemonicConcealed { cause });
        true
    }

    fn enter_lock(&mut self, reason: &'static str) {
        self.conceal("lock");
        if self.lock.lock() {
            // The reason code only: idle, manual or startup.
            tracing::info!(reason, "app locked");
            self.notices.push(Notice::Locked { reason });
        }
    }
}

fn fold(word: &str) -> String {
    word.trim().to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::LanDiscovery;
    use crate::keychain::InMemKeychain;
    use crate::lock::{Clock, FakeClock};
    use crate::presence::{AuthOutcome, FakePresence, Grant};
    use crate::protocol::AuthAvailabilityDto;
    use crate::protection::{platform_supported, FakeProtection};
    use ocn_proto::v1::MessageEnvelope;
    use std::sync::atomic::Ordering;
    use tokio::sync::mpsc;

    /// 24 distinct words, so every position has one known answer.
    const PHRASE: &str = "abandon ability able about above absent absorb abstract absurd abuse \
         access accident account accuse acid acoustic acrylic across act action active actor \
         actual address";

    struct Rig {
        dir: tempfile::TempDir,
        session: Session,
        keychain: Arc<InMemKeychain>,
        protection: Arc<FakeProtection>,
        clock: FakeClock,
    }

    impl Rig {
        async fn new(idle: IdleLock, refuse_protection: bool) -> Self {
            Self::with_settings_dir(idle, refuse_protection, None).await
        }

        /// `settings_dir` replaces the temp dir as the settings file's
        /// home: a directory that does not exist makes every save fail.
        async fn with_settings_dir(
            idle: IdleLock,
            refuse_protection: bool,
            settings_dir: Option<&Path>,
        ) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let keychain = Arc::new(InMemKeychain::default());
            keychain.store(PHRASE).unwrap();
            let protection = Arc::new(FakeProtection {
                refuse_enable: refuse_protection,
                ..Default::default()
            });
            let settings_path = match settings_dir {
                Some(outside) => outside.join("settings.json"),
                None => dir.path().join("settings.json"),
            };
            let session = Session::new(
                ServiceCore::open_test(dir.path()).await,
                Settings {
                    idle_lock: idle,
                    ..Settings::DEFAULT
                },
                settings_path,
                keychain.clone(),
                Arc::new(FakePresence::available()),
                protection.clone(),
                FakeClock::start().now(),
            );
            Self {
                dir,
                session,
                keychain,
                protection,
                clock: FakeClock::start(),
            }
        }

        async fn call(&mut self, command: Command) -> Result<Reply, CommandError> {
            let now = self.clock.now();
            self.session.execute(command, now).await
        }

        /// The pump's loop-top pass, without advancing the clock.
        fn expire(&mut self) {
            let now = self.clock.now();
            self.session.expire(now);
        }

        fn notices(&mut self) -> Vec<Notice> {
            self.session.take_notices()
        }

        fn protected(&self) -> bool {
            self.protection.enabled.load(Ordering::SeqCst)
        }

        async fn confirmed(&mut self) -> bool {
            matches!(
                self.call(Command::IdentityInfo).await,
                Ok(Reply::Identity(dto)) if dto.backup_confirmed
            )
        }

        fn settings_path(&self) -> PathBuf {
            self.dir.path().join("settings.json")
        }
    }

    fn grant() -> Grant {
        crate::presence::finish(AuthOutcome::Granted).unwrap()
    }

    fn check(pos_a: u8, word_a: &str, pos_b: u8, word_b: &str) -> SpotCheck {
        SpotCheck {
            pos_a,
            word_a: word_a.into(),
            pos_b,
            word_b: word_b.into(),
        }
    }

    fn right_check() -> SpotCheck {
        check(1, "abandon", 24, "address")
    }

    fn wrong_check() -> SpotCheck {
        check(1, "ability", 24, "address")
    }

    #[tokio::test]
    async fn locked_session_refuses_every_command_outside_the_allowlist() {
        let mut rig = Rig::new(IdleLock::Minutes(15), false).await;
        assert!(rig.session.is_locked());

        let refused = [
            Command::ServiceStatus,
            Command::RemovePendingInvite { group_id: [3u8; 32] },
            Command::ClearHistory { group_ids: vec![[3u8; 32]] },
            Command::DeleteConversations { group_ids: vec![[3u8; 32]] },
            Command::ShowConversation { group_id: [3u8; 32] },
            Command::DeleteContact { group_id: [3u8; 32] },
            Command::ContactRequests,
            Command::CancelContactRequest { target_device_pk: [3u8; 32] },
            Command::ChatStorage,
            Command::SessionFingerprint { group_id: [3u8; 32] },
            Command::SetOwnProfile { nickname: None, avatar: None },
            Command::SetContactAvatar { group_id: [3u8; 32], avatar: None },
            Command::ConversationPicture { group_id: [3u8; 32] },
            Command::HideMnemonic,
            Command::MarkBackupWritten,
            Command::BeginCreationProtection,
            Command::EndCreationProtection,
            Command::RevealMnemonic { grant: grant() },
            Command::ExportMnemonic {
                out_path: "/tmp/never-written.txt".into(),
                grant: grant(),
            },
            Command::SetIdleLock {
                minutes: 0,
                grant: grant(),
            },
            Command::ConfirmBackup {
                check: right_check(),
                grant: None,
            },
            Command::CreateGroup { name: "Plans".into(), member_user_ids: vec![[3u8; 32]] },
            Command::InviteToGroup { group_id: [3u8; 32], member_user_id: [4u8; 32] },
            Command::RequestGroupJoin { target_group_id: [3u8; 32] },
            Command::CancelGroupJoin { target_group_id: [3u8; 32] },
            Command::GroupMembers { group_id: [3u8; 32] },
            Command::KickMember { group_id: [3u8; 32], member_user_id: [4u8; 32] },
            Command::LeaveGroup { group_id: [3u8; 32] },
            Command::DissolveGroup { group_id: [3u8; 32] },
            Command::RenameGroup { group_id: [3u8; 32], name: "Trip".into() },
            Command::SetLanDiscovery { enabled: true },
            Command::SetLanDirect { enabled: true },
            Command::UserPicture { user_id: [4u8; 32] },
            // Inline media (V1.3 spec §3.5): none of it works while locked.
            Command::SendMedia {
                group_id: [4u8; 32],
                media: ocn_chat::ChatMedia {
                    kind: 1,
                    mime: "image/jpeg".into(),
                    data: Vec::new(),
                    width: None,
                    height: None,
                    duration_ms: None,
                },
            },
            Command::SendSticker {
                group_id: [4u8; 32],
                sticker_id: 7,
            },
            Command::MediaData { local_seq: 1 },
            Command::StickerList,
            Command::StickerData { sticker_id: 7 },
            Command::StickerAdd {
                mime: "image/webp".into(),
                width: 8,
                height: 8,
                bytes: vec![1, 2, 3],
            },
            Command::StickerRemove { sticker_id: 7 },
            Command::SaveMedia {
                local_seq: 1,
                out_path: "/tmp/never-written.m4a".into(),
            },
            // Attachments (docs/15 §7.1): none of it works while locked either.
            Command::AttachmentInfo {
                path: "/tmp/never-read.txt".into(),
            },
            Command::AttachmentPreview {
                path: "/tmp/never-read.txt".into(),
            },
            Command::SendAttachment {
                group_id: [4u8; 32],
                path: "/tmp/never-read.txt".into(),
                name: "never.txt".into(),
                mime: "text/plain".into(),
                kind: 1,
                thumb: Vec::new(),
                thumb_mime: None,
            },
            Command::AttachmentData { local_seq: 1 },
            Command::SaveAttachment {
                local_seq: 1,
                out_path: "/tmp/never-written.txt".into(),
            },
            Command::ExportLogs {
                out_path: "/tmp/never-written-logs.txt".into(),
            },
        ];
        for command in refused {
            let err = rig.call(command).await.unwrap_err();
            assert_eq!(err.code, "locked");
        }

        // The pass-through items answer and leave the lock on.
        assert!(matches!(
            rig.call(Command::AppState).await,
            Ok(Reply::AppState(AppStateDto { locked: true, .. }))
        ));
        // The lock screen's own picture: a contact's picture stays refused.
        assert!(matches!(
            rig.call(Command::OwnPicture).await,
            Ok(Reply::Picture(None))
        ));
        assert!(rig.call(Command::LockNow).await.is_ok());
        assert!(rig.call(Command::TouchActivity).await.is_ok());
        assert!(rig.session.is_locked());
    }

    #[tokio::test]
    async fn unlock_flips_the_state_once_and_reports_it() {
        let mut rig = Rig::new(IdleLock::Minutes(15), false).await;
        assert!(matches!(
            rig.call(Command::Unlock { grant: grant() }).await,
            Ok(Reply::Unlocked)
        ));
        assert!(!rig.session.is_locked());
        assert_eq!(rig.notices(), vec![Notice::Unlocked]);

        // Already unlocked: same reply, no second event.
        rig.call(Command::Unlock { grant: grant() }).await.unwrap();
        assert!(rig.notices().is_empty());
    }

    #[tokio::test]
    async fn grant_minted_before_an_idle_lock_still_unlocks() {
        // Review Focus 2: the grant is not bound to time (§4.2).
        let mut rig = Rig::new(IdleLock::Minutes(5), false).await;
        // With the lock on the session starts locked and no idle window
        // runs until the unlock (§4.1).
        rig.call(Command::Unlock { grant: grant() }).await.unwrap();
        assert_eq!(rig.notices(), vec![Notice::Unlocked]);
        let early = grant();
        rig.clock.advance(5 * 60 * 1000 + 1000);
        rig.expire();
        assert!(rig.session.is_locked());
        assert_eq!(
            rig.notices(),
            vec![Notice::Locked { reason: "idle" }]
        );

        rig.call(Command::Unlock { grant: early }).await.unwrap();
        assert!(!rig.session.is_locked());
        assert_eq!(rig.notices(), vec![Notice::Unlocked]);
    }

    #[tokio::test]
    async fn reveal_reports_a_stored_phrase_with_stray_whitespace_as_single_spaced_words() {
        // 2026-11-26 acceptance bug: a phrase stored before the fix keeps
        // whatever whitespace it was typed with. The pump hands out the
        // 24 words, single-spaced, and writes the same to a file.
        let mut rig = Rig::new(IdleLock::Off, false).await;
        let messy = format!(
            " \n{}\t",
            PHRASE
                .replacen(" abuse ", "  abuse ", 1)
                .replacen("abstract ", "abstract\n ", 1)
        );
        assert!(messy.split(' ').count() > 24, "the fixture must not be canonical");
        rig.keychain.store(&messy).unwrap();

        let reply = rig
            .call(Command::RevealMnemonic { grant: grant() })
            .await
            .unwrap();
        match reply {
            Reply::Mnemonic(dto) => assert_eq!(dto.phrase, PHRASE),
            _ => panic!("expected the phrase"),
        }

        let target = rig.dir.path().join("phrase.txt");
        rig.call(Command::ExportMnemonic {
            out_path: target.display().to_string(),
            grant: grant(),
        })
        .await
        .unwrap();
        // The file ends with the plain phrase (mnemonic_file::render).
        let text = std::fs::read_to_string(&target).unwrap();
        assert_eq!(text.lines().last(), Some(PHRASE));
    }

    #[tokio::test]
    async fn reveal_reports_the_phrase_and_protection_as_the_platform_allows() {
        // The switch is only consulted where window protection is verified
        // (macOS); elsewhere the phrase shows unprotected and the DTO says so.
        let supported = platform_supported();
        let mut rig = Rig::new(IdleLock::Off, false).await;
        let reply = rig
            .call(Command::RevealMnemonic { grant: grant() })
            .await
            .unwrap();
        match reply {
            Reply::Mnemonic(dto) => {
                assert_eq!(dto.phrase, PHRASE);
                assert_eq!(dto.protected, supported);
            }
            _ => panic!("expected the phrase"),
        }
        assert_eq!(rig.protected(), supported);
        assert_eq!(rig.session.next_wake(rig.clock.now()), Some(REVEAL_LIMIT));
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn a_refusing_switch_means_no_protection_and_no_phrase() {
        // §5.2: no protection, no phrase.
        let mut blind = Rig::new(IdleLock::Off, true).await;
        let err = blind
            .call(Command::RevealMnemonic { grant: grant() })
            .await
            .unwrap_err();
        assert_eq!(err.code, "protection_unavailable");
        assert!(!err.message.contains("abandon"));
        assert!(!blind.protected());
        assert_eq!(blind.session.next_wake(blind.clock.now()), None);
    }

    #[tokio::test]
    async fn reveal_expires_on_either_clock_and_turns_protection_off() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        rig.call(Command::RevealMnemonic { grant: grant() }).await.unwrap();
        rig.clock.advance(59_000);
        rig.expire();
        assert_eq!(rig.protected(), platform_supported());
        assert!(rig.notices().is_empty());

        rig.clock.advance(2_000);
        rig.expire();
        assert!(!rig.protected());
        assert_eq!(
            rig.notices(),
            vec![Notice::MnemonicConcealed { cause: "deadline" }]
        );

        // Lid closed for a minute: the wall clock decides (§4.4).
        rig.call(Command::RevealMnemonic { grant: grant() }).await.unwrap();
        rig.clock.advance_wall_only(60_000);
        rig.expire();
        assert!(!rig.protected());
    }

    #[tokio::test]
    async fn lock_during_reveal_turns_protection_off_and_reports_both() {
        // Review Focus 1.
        let mut rig = Rig::new(IdleLock::Off, false).await;
        rig.call(Command::RevealMnemonic { grant: grant() }).await.unwrap();
        assert_eq!(rig.protected(), platform_supported());

        rig.call(Command::LockNow).await.unwrap();
        assert!(!rig.protected());
        assert!(rig.session.is_locked());
        assert_eq!(
            rig.notices(),
            vec![
                Notice::MnemonicConcealed { cause: "lock" },
                Notice::Locked { reason: "manual" },
            ]
        );
    }

    #[tokio::test]
    async fn hide_is_idempotent() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        rig.call(Command::RevealMnemonic { grant: grant() }).await.unwrap();

        rig.call(Command::HideMnemonic).await.unwrap();
        assert!(!rig.protected());
        assert_eq!(
            rig.notices(),
            vec![Notice::MnemonicConcealed { cause: "user" }]
        );

        // Page leave, deadline and lock can all report the same hide.
        rig.call(Command::HideMnemonic).await.unwrap();
        assert!(rig.notices().is_empty());
        let offs = rig
            .protection
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|on| !**on)
            .count();
        assert_eq!(offs, 1);
    }

    #[tokio::test]
    async fn keychain_phrase_that_is_not_24_words_is_never_shown() {
        // Review Focus 4.
        let mut rig = Rig::new(IdleLock::Off, false).await;
        rig.keychain.store("abandon ability").unwrap();

        let err = rig
            .call(Command::RevealMnemonic { grant: grant() })
            .await
            .unwrap_err();
        assert_eq!(err.code, "keychain_unavailable");
        assert!(!rig.protected());
        assert!(rig.protection.calls.lock().unwrap().is_empty());

        let target = rig.dir.path().join("phrase.txt");
        let err = rig
            .call(Command::ExportMnemonic {
                out_path: target.display().to_string(),
                grant: grant(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "keychain_unavailable");
        assert!(!target.exists());
    }

    #[tokio::test]
    async fn spot_check_ignores_case_and_whitespace_and_gives_one_verdict() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        assert!(!rig.confirmed().await);

        let reply = rig
            .call(Command::ConfirmBackup {
                check: check(1, "  Abandon ", 24, "ADDRESS"),
                grant: None,
            })
            .await
            .unwrap();
        assert!(matches!(reply, Reply::SpotCheck { correct: true, auth_required: false }));
        assert!(rig.confirmed().await);

        // One wrong word: one overall verdict, nothing that says which.
        let reply = rig
            .call(Command::ConfirmBackup {
                check: check(1, "abandon", 24, "wrong"),
                grant: None,
            })
            .await
            .unwrap();
        assert!(matches!(reply, Reply::SpotCheck { correct: false, auth_required: false }));
    }

    #[tokio::test]
    async fn spot_check_demands_auth_after_three_failures_and_resets_on_success() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        for _ in 0..crate::lock::SPOT_FAILURES_BEFORE_AUTH {
            let reply = rig
                .call(Command::ConfirmBackup {
                    check: wrong_check(),
                    grant: None,
                })
                .await
                .unwrap();
            assert!(matches!(reply, Reply::SpotCheck { correct: false, auth_required: false }));
        }

        // Even a right answer is not evaluated without a fresh grant.
        let reply = rig
            .call(Command::ConfirmBackup {
                check: right_check(),
                grant: None,
            })
            .await
            .unwrap();
        assert!(matches!(reply, Reply::SpotCheck { correct: false, auth_required: true }));
        assert!(!rig.confirmed().await);

        let reply = rig
            .call(Command::ConfirmBackup {
                check: right_check(),
                grant: Some(grant()),
            })
            .await
            .unwrap();
        assert!(matches!(reply, Reply::SpotCheck { correct: true, auth_required: false }));
        assert!(rig.confirmed().await);

        // Success reset the counter: the next wrong answer is evaluated.
        let reply = rig
            .call(Command::ConfirmBackup {
                check: wrong_check(),
                grant: None,
            })
            .await
            .unwrap();
        assert!(matches!(reply, Reply::SpotCheck { correct: false, auth_required: false }));
    }

    #[tokio::test]
    async fn spot_check_rejects_bad_positions_without_counting() {
        // Review Focus 5: rejected before the keychain is read.
        let mut rig = Rig::new(IdleLock::Off, false).await;
        let bad = [
            check(0, "abandon", 5, "absent"),
            check(5, "absent", 25, "address"),
            check(7, "absorb", 7, "absorb"),
        ];
        for _ in 0..2 {
            for SpotCheck { pos_a, word_a, pos_b, word_b } in &bad {
                let err = rig
                    .call(Command::ConfirmBackup {
                        check: check(*pos_a, word_a, *pos_b, word_b),
                        grant: None,
                    })
                    .await
                    .unwrap_err();
                assert_eq!(err.code, "bad_request");
            }
        }

        let reply = rig
            .call(Command::ConfirmBackup {
                check: right_check(),
                grant: None,
            })
            .await
            .unwrap();
        assert!(matches!(reply, Reply::SpotCheck { correct: true, auth_required: false }));
    }

    #[tokio::test]
    async fn confirmation_is_bound_to_the_identity() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        rig.call(Command::MarkBackupWritten).await.unwrap();
        assert!(rig.confirmed().await);

        let settings = Settings::load(&rig.settings_path());
        let me = rig.session.core_mut().user_id_hex();
        assert!(settings.confirms_backup_for(&me));
        assert!(!settings.confirms_backup_for(&"0".repeat(64)));
    }

    #[tokio::test]
    async fn export_writes_the_file_and_confirms_the_backup() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        let dir = rig.dir.path().join("exported");
        std::fs::create_dir(&dir).unwrap();
        let target = dir.join("phrase.txt");

        let reply = rig
            .call(Command::ExportMnemonic {
                out_path: target.display().to_string(),
                grant: grant(),
            })
            .await
            .unwrap();
        assert!(matches!(reply, Reply::MnemonicExported { ref out_path } if out_path == &target.display().to_string()));
        let text = std::fs::read_to_string(&target).unwrap();
        assert!(text.contains(PHRASE));
        assert!(rig.confirmed().await);
        assert!(Settings::load(&rig.settings_path()).confirms_backup_for(
            &rig.session.core_mut().user_id_hex()
        ));
    }

    #[tokio::test]
    async fn export_to_a_missing_directory_fails_without_confirming() {
        // Review Focus 3.
        let mut rig = Rig::new(IdleLock::Off, false).await;
        let target = rig.dir.path().join("missing").join("phrase.txt");
        let err = rig
            .call(Command::ExportMnemonic {
                out_path: target.display().to_string(),
                grant: grant(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "export_failed");
        assert!(!rig.confirmed().await);
        // No temp or half-written file anywhere beside the target.
        assert!(!target.parent().unwrap().exists());

        // A relative path has no defined destination.
        let err = rig
            .call(Command::ExportMnemonic {
                out_path: "phrase.txt".into(),
                grant: grant(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid_path");
    }

    #[tokio::test]
    async fn lan_discovery_switch_is_persisted_and_a_failed_save_reverts_it() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        assert_eq!(rig.session.core_mut().lan_discovery_state(), LanDiscovery::OFF);

        rig.call(Command::SetLanDiscovery { enabled: true }).await.unwrap();
        assert_eq!(
            rig.session.core_mut().lan_discovery_state(),
            LanDiscovery { enabled: true, auto: false },
            "the user's switch is never the automatic one"
        );
        assert!(Settings::load(&rig.settings_path()).lan_discovery);

        // The settings file cannot be written: the service is put back.
        let missing = std::env::temp_dir().join("ocn-no-such-settings-dir-7f3a");
        assert!(!missing.exists());
        let mut broken =
            Rig::with_settings_dir(IdleLock::Off, false, Some(missing.as_path())).await;
        let err = broken
            .call(Command::SetLanDiscovery { enabled: true })
            .await
            .unwrap_err();
        assert_eq!(err.code, "settings");
        assert_eq!(broken.session.core_mut().lan_discovery_state(), LanDiscovery::OFF);
        assert!(!missing.exists(), "nothing was written anywhere");

        // Startup: a session whose settings say on applies it before the
        // pump's first relay search, as the user's switch, not the
        // automatic one.
        rig.call(Command::SetLanDiscovery { enabled: false }).await.unwrap();
        assert_eq!(rig.session.core_mut().lan_discovery_state(), LanDiscovery::OFF);
        rig.session.settings.lan_discovery = true;
        rig.session.restore_lan_discovery().await;
        assert_eq!(
            rig.session.core_mut().lan_discovery_state(),
            LanDiscovery { enabled: true, auto: false }
        );
    }

    #[tokio::test]
    async fn lan_direct_switch_is_persisted_and_restored_at_startup() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        let recorder = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        rig.session
            .core_mut()
            .record_lan_direct_for_test(std::sync::Arc::clone(&recorder));
        let asks = || recorder.lock().unwrap().clone();
        assert!(!rig.session.core_mut().lan_direct_on());

        rig.call(Command::SetLanDirect { enabled: true }).await.unwrap();
        assert!(rig.session.core_mut().lan_direct_on());
        let saved = Settings::load(&rig.settings_path());
        assert!(saved.lan_direct && !saved.lan_discovery, "its own switch");

        // The settings file cannot be written: the service is put back.
        let missing = std::env::temp_dir().join("ocn-no-such-settings-dir-4c8e");
        assert!(!missing.exists());
        let mut broken =
            Rig::with_settings_dir(IdleLock::Off, false, Some(missing.as_path())).await;
        broken
            .session
            .core_mut()
            .record_lan_direct_for_test(std::sync::Arc::clone(&recorder));
        let err = broken
            .call(Command::SetLanDirect { enabled: true })
            .await
            .unwrap_err();
        assert_eq!(err.code, "settings");
        assert!(!broken.session.core_mut().lan_direct_on(), "put back");
        assert_eq!(asks(), vec![true, true, false], "on, and back off again");
        assert!(!missing.exists(), "nothing was written anywhere");

        // Startup: a session whose settings say on applies it.
        rig.call(Command::SetLanDirect { enabled: false }).await.unwrap();
        assert!(!rig.session.core_mut().lan_direct_on());
        rig.session.settings.lan_direct = true;
        rig.session.restore_lan_direct().await;
        assert!(rig.session.core_mut().lan_direct_on());
        assert_eq!(asks(), vec![true, true, false, false, true]);
    }

    #[tokio::test]
    async fn idle_lock_change_writes_settings() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        rig.call(Command::SetIdleLock {
            minutes: 15,
            grant: grant(),
        })
        .await
        .unwrap();
        assert_eq!(
            Settings::load(&rig.settings_path()).idle_lock,
            IdleLock::Minutes(15)
        );
        // Turning it on does not lock the app that is in use (§8.3).
        assert!(!rig.session.is_locked());
        assert_eq!(
            rig.session.app_state(),
            AppStateDto {
                locked: false,
                idle_lock_minutes: 15,
                auth: AuthAvailabilityDto::Available,
            }
        );

        let err = rig
            .call(Command::SetIdleLock {
                minutes: 7,
                grant: grant(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "bad_request");
        assert_eq!(
            Settings::load(&rig.settings_path()).idle_lock,
            IdleLock::Minutes(15)
        );

        rig.call(Command::SetIdleLock {
            minutes: 0,
            grant: grant(),
        })
        .await
        .unwrap();
        assert_eq!(Settings::load(&rig.settings_path()).idle_lock, IdleLock::Off);
    }

    #[tokio::test]
    async fn creation_protection_runs_for_ten_minutes_or_until_leaving() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        assert!(matches!(
            rig.call(Command::BeginCreationProtection).await,
            Ok(Reply::Protection(true))
        ));
        assert!(rig.protected());
        assert_eq!(
            rig.session.next_wake(rig.clock.now()),
            Some(CREATION_LIMIT)
        );

        rig.clock.advance(599_000);
        rig.expire();
        assert!(rig.protected());
        rig.clock.advance(2_000);
        rig.expire();
        assert!(!rig.protected());
        assert_eq!(
            rig.notices(),
            vec![Notice::MnemonicConcealed { cause: "creationDeadline" }]
        );

        // Leaving the page is the other way it ends (§7.2).
        rig.call(Command::BeginCreationProtection).await.unwrap();
        rig.call(Command::EndCreationProtection).await.unwrap();
        assert!(!rig.protected());
        rig.call(Command::EndCreationProtection).await.unwrap();
        assert_eq!(rig.session.next_wake(rig.clock.now()), None);

        // §7.2: creation never blocks on protection; the UI is told.
        let mut blind = Rig::new(IdleLock::Off, true).await;
        assert!(matches!(
            blind.call(Command::BeginCreationProtection).await,
            Ok(Reply::Protection(false))
        ));
        assert!(!blind.protected());
    }

    #[tokio::test]
    async fn a_background_command_does_not_postpone_the_idle_lock() {
        // §4.3: only the activity signal refreshes the idle window. The
        // Contacts page polls and chat events refresh lists; either of
        // those just before the deadline must not keep the app open.
        let mut rig = Rig::new(IdleLock::Minutes(5), false).await;
        rig.call(Command::Unlock { grant: grant() }).await.unwrap();
        assert_eq!(rig.notices(), vec![Notice::Unlocked]);
        rig.clock.advance(4 * 60 * 1000 + 59_000);
        rig.call(Command::IdentityInfo).await.unwrap();
        rig.clock.advance(2_000);
        rig.expire();
        assert!(rig.session.is_locked(), "a business read restarted the idle window");
        assert_eq!(rig.notices(), vec![Notice::Locked { reason: "idle" }]);

        // Positive control: the activity signal at the same moment does
        // postpone the lock.
        let mut rig = Rig::new(IdleLock::Minutes(5), false).await;
        rig.call(Command::Unlock { grant: grant() }).await.unwrap();
        rig.clock.advance(4 * 60 * 1000 + 59_000);
        rig.call(Command::TouchActivity).await.unwrap();
        rig.clock.advance(2_000);
        rig.expire();
        assert!(!rig.session.is_locked(), "TouchActivity must refresh the idle window");
    }

    #[tokio::test]
    async fn next_wake_is_the_soonest_open_deadline() {
        let mut rig = Rig::new(IdleLock::Minutes(5), false).await;
        rig.call(Command::Unlock { grant: grant() }).await.unwrap();
        assert_eq!(rig.session.next_wake(rig.clock.now()), Some(Duration::from_secs(5 * 60)));

        rig.call(Command::RevealMnemonic { grant: grant() }).await.unwrap();
        assert_eq!(rig.session.next_wake(rig.clock.now()), Some(REVEAL_LIMIT));

        rig.clock.advance(10_000);
        assert_eq!(
            rig.session.next_wake(rig.clock.now()),
            Some(Duration::from_secs(50))
        );

        rig.call(Command::LockNow).await.unwrap();
        assert_eq!(rig.session.next_wake(rig.clock.now()), None);
    }

    #[tokio::test]
    async fn pushed_envelopes_come_from_the_test_queue_first() {
        let mut rig = Rig::new(IdleLock::Off, false).await;
        let (queue, rx) = mpsc::unbounded_channel();
        rig.session.set_push_queue_for_test(rx);
        let envelope = MessageEnvelope { message_id: vec![7; 32], ..Default::default() };
        queue.send(envelope.clone()).unwrap();

        assert_eq!(rig.session.recv_push().await, Some(envelope));
    }
}
