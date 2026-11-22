//! The command executor: `ServiceCore` wraps one `ChatService` and maps
//! every `Command` onto the ocn-chat service layer (M5.3 shell core).
//! Arms stay thin mapping; the AddContact arm composes the M5.2 closed
//! loop exactly as relay_e2e::qr_handshake does on the scanner side.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use ocn_chat::chat::{ChatError, ChatEvent, ChatService, INVITE_TTL_MS};
use ocn_client::store::ClientStoreError;
use ocn_client::{ClientConfig, RelayInfo};
use rand::RngCore;

use crate::protocol::{
    hex, Command, CommandError, ConversationDto, IdentityDto, PendingInviteDto, RelayViewDto,
    Reply, StatusDto,
};
use crate::qr::qr_matrix;

/// Client config for shell-opened services: the secret is replaced by the
/// derived device secret inside `ChatService::open`. Bootstrap relays are
/// wired by the Task 5 lifecycle; the shell core opens relay-less here.
pub fn client_config() -> ClientConfig {
    ClientConfig {
        secret: [0; 32],
        bootstrap: vec![],
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

pub struct ServiceCore {
    chat: ChatService,
    /// Last discovery cache (RelayInfo carries the libp2p PeerId submit
    /// and sync need); refreshed by the RelayPanel command.
    relays: Vec<RelayInfo>,
    /// Where the SQLite store lives; lifecycle commands open into it.
    store_dir: PathBuf,
    /// Pump health for the ServiceStatus command (updated by the pump task).
    consecutive_failures: u32,
    last_error: Option<String>,
}

impl ServiceCore {
    pub fn new(chat: ChatService, store_dir: PathBuf) -> Self {
        Self {
            chat,
            relays: Vec::new(),
            store_dir,
            consecutive_failures: 0,
            last_error: None,
        }
    }

    /// Real `ChatService::open` over a temp dir with an empty bootstrap:
    /// a live (idle, relay-less) network stack. Offline commands work;
    /// network commands return typed errors — relay composition is
    /// covered by relay_e2e at the ocn-chat layer, not here.
    #[cfg(test)]
    pub(crate) async fn open_test(dir: &Path) -> ServiceCore {
        let (chat, _mnemonic) = ChatService::open(
            None,
            ClientConfig {
                secret: [0; 32],
                bootstrap: vec![],
            },
            &dir.join("chat.db"),
        )
        .await
        .expect("open chat service");
        Self::new(chat, dir.to_path_buf())
    }

    /// Discovered relays minus the user-blocked ones (M5.3 panel flag):
    /// the set submits, syncs, and resends go to.
    fn active_relays(&self) -> Vec<RelayInfo> {
        let Ok(prefs) = self.chat.core().store().relay_prefs() else {
            return self.relays.clone();
        };
        let blocked: HashSet<[u8; 32]> = prefs
            .iter()
            .filter(|p| p.blocked)
            .map(|p| p.peer_id)
            .collect();
        self.relays
            .iter()
            .filter(|r| !blocked.contains(&r.public_key))
            .cloned()
            .collect()
    }

    fn reset_health(&mut self) {
        self.consecutive_failures = 0;
        self.last_error = None;
    }

    async fn open_service(
        &mut self,
        mnemonic: Option<String>,
        store_path: &Path,
    ) -> Result<(), CommandError> {
        let (chat, _) = ChatService::open(mnemonic, client_config(), store_path)
            .await
            .map_err(command_error)?;
        self.chat = chat;
        self.relays.clear();
        self.reset_health();
        Ok(())
    }

    pub async fn execute(&mut self, command: Command) -> Result<Reply, CommandError> {
        match command {
            Command::CreateIdentity => {
                let (chat, mnemonic) =
                    ChatService::open(None, client_config(), &self.store_dir.join("chat.db"))
                        .await
                        .map_err(command_error)?;
                self.chat = chat;
                self.relays.clear();
                self.reset_health();
                Ok(Reply::IdentityCreated {
                    // Shown exactly once (spec §2); never persisted by the shell.
                    mnemonic: mnemonic.map(|m| m.to_string()).unwrap_or_default(),
                })
            }
            Command::RestoreIdentity { mnemonic } => {
                self.open_service(Some(mnemonic), &self.store_dir.join("chat.db"))
                    .await?;
                Ok(Reply::IdentityRestored)
            }
            Command::ImportBackup {
                mnemonic,
                backup_path,
            } => {
                // import_backup demands a non-existent target; a fresh name
                // per import avoids colliding with any live store (the
                // first-run lifecycle that owns these paths is Task 5).
                let target = self.store_dir.join("chat-restored.db");
                ocn_chat::backup::import_backup(&mnemonic, Path::new(&backup_path), &target)
                    .map_err(|e| CommandError::new("backup_import_failed", e.to_string()))?;
                self.open_service(Some(mnemonic), &target).await?;
                Ok(Reply::BackupImported)
            }
            Command::Conversations => {
                let rows = self
                    .chat
                    .core()
                    .store()
                    .chat_list_conversations()
                    .map_err(store_error)?;
                Ok(Reply::Conversations(
                    rows.into_iter()
                        .map(|r| ConversationDto {
                            group_id: hex(&r.group_id),
                            kind: r.kind,
                            display_name: r.display_name,
                            pending_peer: r.pending_peer,
                        })
                        .collect(),
                ))
            }
            Command::Timeline { group_id } => {
                let items = self.chat.core().timeline(group_id).map_err(command_error)?;
                Ok(Reply::Timeline(items.into_iter().map(Into::into).collect()))
            }
            Command::SendMessage { group_id, body } => {
                // Messages (unlike invites) have no resend path: sending
                // with zero active relays would park the row at R0 forever
                // as a silent failure. Refuse before the row is inserted.
                let relays = self.active_relays();
                if relays.is_empty() {
                    return Err(CommandError::new(
                        "no_relays",
                        "no relay is reachable — connect a relay before sending",
                    ));
                }
                let local_seq = self
                    .chat
                    .send_message_r2(group_id, &body, &relays)
                    .await
                    .map_err(command_error)?;
                Ok(Reply::Sent { local_seq })
            }
            Command::ResolveGap { group_id } => {
                let relays = self.active_relays();
                let summary = self
                    .chat
                    .resolve_gap(group_id, &relays)
                    .await
                    .map_err(command_error)?;
                Ok(Reply::GapResolved {
                    merged: summary.merged,
                    gaps_remaining: summary.gaps_remaining,
                })
            }
            Command::MyQr => {
                // preferred_relays: V1 cards carry none — RelayInfo exposes
                // no multiaddr; the scanner's welcome goes to every relay
                // the scanner itself knows (AddContact arm below).
                let card = self
                    .chat
                    .core_mut()
                    .identity_card(&[])
                    .map_err(command_error)?;
                let bytes = card.encode();
                Ok(Reply::Qr(qr_matrix(&bytes)?))
            }
            Command::AddContact { card_bytes } => self.add_contact(card_bytes).await,
            Command::PendingInvites => {
                let now = now_ms();
                let rows = self
                    .chat
                    .core()
                    .store()
                    .chat_list_pending_invites()
                    .map_err(store_error)?;
                Ok(Reply::PendingInvites(
                    rows.into_iter()
                        .map(|r| PendingInviteDto {
                            group_id: hex(&r.group_id),
                            created_at_ms: r.created_at_ms,
                            ttl_remaining_ms: INVITE_TTL_MS
                                .saturating_sub(now.saturating_sub(r.created_at_ms)),
                        })
                        .collect(),
                ))
            }
            Command::ResendInvites => {
                let relays = self.active_relays();
                let attempted = self
                    .chat
                    .resend_pending_invites(&relays)
                    .await
                    .map_err(command_error)?;
                Ok(Reply::Resent { attempted })
            }
            Command::RelayPanel => {
                self.relays = self
                    .chat
                    .handle()
                    .discover_relays()
                    .await
                    .map_err(|e| command_error(ChatError::Client(e)))?;
                let views = self.chat.relay_panel().await.map_err(command_error)?;
                Ok(Reply::RelayPanel(
                    views
                        .into_iter()
                        .map(|v| {
                            let short_id = hex(&v.peer_id[..4]);
                            RelayViewDto {
                                peer_id: hex(&v.peer_id),
                                short_id,
                                label: v.label,
                                blocked: v.blocked,
                                rtt_ms: v.rtt_ms,
                                role: "relay".to_string(),
                            }
                        })
                        .collect(),
                ))
            }
            Command::MeasureRtt { peer_id } => {
                let Some(info) = self.relays.iter().find(|r| r.public_key == peer_id) else {
                    return Err(CommandError::new(
                        "unknown_relay",
                        "relay not in the current discovery set",
                    ));
                };
                let peer = info.peer_id;
                let rtt_ms = self.chat.measure_rtt(peer).await.map_err(command_error)?;
                Ok(Reply::Rtt { rtt_ms })
            }
            Command::SetRelayBlocked { peer_id, blocked } => {
                self.chat
                    .set_relay_blocked(peer_id, blocked)
                    .await
                    .map_err(command_error)?;
                Ok(Reply::Unit)
            }
            Command::IdentityInfo => {
                // ChatCore keeps the identity pub(crate); the verified card
                // is the public surface that carries the user id.
                let card = self
                    .chat
                    .core_mut()
                    .identity_card(&[])
                    .map_err(command_error)?;
                Ok(Reply::Identity(IdentityDto {
                    user_id: hex(&card.user_id),
                }))
            }
            Command::ExportBackup { out_path } => {
                let bytes = self
                    .chat
                    .export_backup(Path::new(&out_path))
                    .map_err(command_error)?;
                Ok(Reply::Backup { bytes })
            }
            Command::ServiceStatus => Ok(Reply::Status(StatusDto {
                connected_relays: self.relays.len() as u32,
                consecutive_failures: self.consecutive_failures,
                last_error: self.last_error.clone(),
            })),
        }
    }

    /// The M5.2 closed loop, composed as relay_e2e::qr_handshake does on
    /// the scanner (B) side: verify the card, mint a fresh group with
    /// three independent random 32-byte ids, subscribe, and submit the
    /// welcome to every known relay (best-effort; all-rejected = typed
    /// error).
    async fn add_contact(&mut self, card_bytes: Vec<u8>) -> Result<Reply, CommandError> {
        // Fresh ids from the same RNG the chat layer uses (OsRng).
        let mut route_id = [0u8; 32];
        let mut group_id = [0u8; 32];
        let mut route_key = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut route_id);
        rand::rngs::OsRng.fill_bytes(&mut group_id);
        rand::rngs::OsRng.fill_bytes(&mut route_key);
        let now = now_ms();
        let (_event, welcome, _targets) = self
            .chat
            .core_mut()
            .add_contact_from_qr(&card_bytes, now, route_id, group_id, route_key)
            .map_err(command_error)?;
        let relays = self.active_relays();
        self.chat
            .subscribe_push(group_id, &relays)
            .await
            .map_err(command_error)?;
        let mut accepted = 0u32;
        for info in &relays {
            if let Ok(response) = self.chat.handle().submit(info.peer_id, &welcome).await {
                if response.status != ocn_proto::v1::SubmitStatus::Rejected as i32 {
                    accepted += 1;
                }
            }
        }
        if !relays.is_empty() && accepted == 0 {
            return Err(CommandError::new(
                "submit_rejected",
                "every known relay rejected the welcome envelope",
            ));
        }
        Ok(Reply::AddContact {
            group_id: hex(&group_id),
        })
    }

    /// Periodic sync tick: resolve_gap over every conversation against all
    /// active relays. Best-effort — transient failures heal on the next tick.
    pub async fn sync_all(&mut self) {
        let relays = self.active_relays();
        let groups: Vec<[u8; 32]> = self
            .chat
            .core()
            .store()
            .chat_list_conversations()
            .map(|rows| rows.into_iter().map(|r| r.group_id).collect())
            .unwrap_or_default();
        for group_id in groups {
            let _ = self.chat.resolve_gap(group_id, &relays).await;
        }
    }

    /// Periodic resend tick: rebuilt welcome envelopes for pending invites
    /// still inside INVITE_TTL_MS. Best-effort.
    pub async fn resend_due(&mut self) {
        let relays = self.active_relays();
        let _ = self.chat.resend_pending_invites(&relays).await;
    }

    /// One receive tick (PUSH_WAIT bounded); the pump task maps the result
    /// onto chat://event and service://status.
    pub async fn pump_once(&mut self) -> Result<Vec<ChatEvent>, ChatError> {
        self.chat.pump_once().await
    }

    pub fn record_pump_success(&mut self) {
        self.consecutive_failures = 0;
        self.last_error = None;
    }

    pub fn record_pump_failure(&mut self, code: &str) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.last_error = Some(code.to_string());
    }

    pub fn connected_relays(&self) -> u32 {
        self.relays.len() as u32
    }
}

/// Stable machine codes for ChatError (spec §4: never a Debug dump).
pub fn chat_error_code(err: &ChatError) -> &'static str {
    match err {
        ChatError::Card(_) => "card_malformed",
        ChatError::Store(_) => "store",
        ChatError::Identity(_) => "identity_invalid",
        ChatError::Client(_) => "network",
        ChatError::SubscribeRejected => "subscribe_rejected",
        ChatError::NoTicket => "no_ticket",
        ChatError::Malformed => "malformed",
        ChatError::Mls(_) => "mls",
        ChatError::Spawn(msg) => {
            // Deferred minor from Task 2: export_backup folds
            // BackupError::Busy into Spawn(String). String-match the
            // Display content pending a dedicated ChatError variant
            // (ledgered) so the shell can show the retry-later copy.
            if msg.to_lowercase().contains("busy") {
                "backup_busy"
            } else {
                "internal"
            }
        }
    }
}

fn command_error(err: ChatError) -> CommandError {
    CommandError::new(chat_error_code(&err), err.to_string())
}

/// Store errors surface directly (code "store"): they are local-database
/// failures, never network input.
fn store_error(err: ClientStoreError) -> CommandError {
    CommandError::new("store", err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn executor_add_contact_garbage_returns_typed_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let err = core
            .execute(Command::AddContact {
                card_bytes: vec![0xff, 0x00],
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "card_malformed");
    }

    #[tokio::test]
    async fn executor_conversations_and_timeline_map_dto() {
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let convs = core.execute(Command::Conversations).await.unwrap();
        // empty store -> empty vec (matches!(...) style asserts on the
        // concrete Reply variants)
        assert!(matches!(convs, Reply::Conversations(v) if v.is_empty()));
        let tl = core
            .execute(Command::Timeline { group_id: [1; 32] })
            .await
            .unwrap();
        assert!(matches!(tl, Reply::Timeline(v) if v.is_empty()));
    }

    #[tokio::test]
    async fn resend_counts_attempts_not_deliveries() {
        // No relays reachable: attempted reflects rows tried, sends may be 0.
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let reply = core.execute(Command::ResendInvites).await.unwrap();
        assert!(matches!(reply, Reply::Resent { attempted: 0 }));
    }

    #[tokio::test]
    async fn send_message_without_relays_errors_and_inserts_nothing() {
        // Messages have no resend path: an empty relay set must refuse
        // BEFORE the R0 row lands (a parked R0 row is a silent failure).
        let dir = tempfile::tempdir().unwrap();
        let mut core = ServiceCore::open_test(dir.path()).await;
        let group_id = [2; 32];
        let err = core
            .execute(Command::SendMessage {
                group_id,
                body: b"hello".to_vec(),
            })
            .await
            .unwrap_err();
        assert_eq!(err.code, "no_relays");
        // No row was inserted for the refused send.
        assert!(core
            .chat
            .core()
            .store()
            .chat_list_outbound(group_id)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn chat_error_code_maps_backup_busy_by_display_match() {
        // export_backup folds BackupError::Busy into ChatError::Spawn(String)
        // (Task 2 deferred minor): the shell string-matches "busy" in the
        // Display content pending a dedicated ChatError variant.
        let err = ocn_chat::chat::ChatError::Spawn(
            "backup: store busy, retry when service is quiet".into(),
        );
        assert_eq!(chat_error_code(&err), "backup_busy");
        let spawn = ocn_chat::chat::ChatError::Spawn("network spawn failed: dial".into());
        assert_eq!(chat_error_code(&spawn), "internal");
    }
}
