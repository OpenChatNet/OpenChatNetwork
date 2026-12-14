//! Wire protocol between the Tauri shell and the pump-task executor:
//! commands, replies, and the camelCase DTOs the frontend consumes
//! (Task 6/7). Ids are `[u8; 32]` internally and lowercase hex on the
//! JSON boundary.

use ocn_chat::chat::{ChatEvent, GroupMember};
use ocn_chat::ChatMedia;
use serde::{Deserialize, Serialize};

use crate::presence::{Availability, Grant};
use crate::service::MnemonicDto;

/// Lowercase hex encoding (no external dep — the boundary format is
/// trivial and pinned by tests).
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    }
}

/// Decode a lowercase (or uppercase) hex string into bytes.
pub fn unhex(s: &str) -> Result<Vec<u8>, CommandError> {
    let bytes = s.as_bytes();
    if bytes.len() % 2 != 0 {
        return Err(CommandError::new("bad_hex", "hex string has odd length"));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks(2) {
        let hi =
            nibble(pair[0]).ok_or_else(|| CommandError::new("bad_hex", "invalid hex digit"))?;
        let lo =
            nibble(pair[1]).ok_or_else(|| CommandError::new("bad_hex", "invalid hex digit"))?;
        out.push(hi << 4 | lo);
    }
    Ok(out)
}

/// Decode a 32-byte id (group/route/relay public key) from hex.
pub fn id32(s: &str) -> Result<[u8; 32], CommandError> {
    unhex(s)?
        .try_into()
        .map_err(|_| CommandError::new("bad_hex", "expected 32 bytes (64 hex chars)"))
}

/// Typed error crossing the Tauri command boundary. `code` is a stable
/// machine string the frontend switches on; `message` is display copy.
/// Never a Debug dump of inner errors (spec §4).
#[derive(Debug, Clone, Serialize)]
pub struct CommandError {
    pub code: String,
    pub message: String,
}

impl CommandError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_string(),
            message: message.into(),
        }
    }
}

/// A picture coming in from the frontend (V1.1-B spec §7): raw bytes and
/// the MIME the picker reported. Validated in the chat layer; `None`
/// wherever it is optional means "no picture".
#[derive(Clone, Deserialize)]
pub struct PictureIn {
    pub mime: String,
    pub bytes: Vec<u8>,
}

/// A picture going out to the frontend: `bytes` is a JSON number array.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PictureDto {
    pub mime: String,
    pub bytes: Vec<u8>,
}

/// One command from the frontend; one variant per invoke_handler command.
/// Card bytes are already hex-decoded by the shim; ids stay raw internally.
/// Identity lifecycle commands (create/restore/import) are absent by
/// design: they run at the main.rs layer before the pump task exists
/// (spec §2) and never cross this channel.
pub enum Command {
    Conversations,
    /// One page of the conversation's timeline: the newest `limit` rows
    /// older than `before_seq`, oldest first.
    Timeline {
        group_id: [u8; 32],
        before_seq: Option<u64>,
        limit: u32,
    },
    SendMessage {
        group_id: [u8; 32],
        body: Vec<u8>,
    },
    /// The user's retry of a failed send (acceptance 2026-11-28).
    RetryMessage { local_seq: u64 },
    ResolveGap {
        group_id: [u8; 32],
    },
    /// Every conversation whose relay cursor carries a gap, read from the
    /// store: what the gap bar shows after a start or an unlock, when the
    /// `gap_detected` events of the first sync pass are gone.
    GapState,
    MyQr {
        validity: CardValidityDto,
    },
    AddContact {
        card_bytes: Vec<u8>,
        /// The applicant's optional words (2026-12-01); ride a ContactRequest.
        greeting: Option<String>,
    },
    PendingInvites,
    ResendInvites,
    /// Remove a not-yet-accepted invite and its conversation. Local
    /// only: nothing is sent to the peer (V1.1-A acceptance batch 1).
    RemovePendingInvite {
        group_id: [u8; 32],
    },
    /// The invite requests waiting for a decision (spec 2026-11-29 §6).
    InviteRequests,
    /// Join the group of a pending request; answers the join's events.
    AcceptInvite {
        sender_device_pk: [u8; 32],
    },
    /// Decline a pending request. Silent: nothing is sent to the inviter.
    DeclineInvite {
        sender_device_pk: [u8; 32],
    },
    /// Remove a declined request from the list for good.
    DeleteInviteRequest {
        sender_device_pk: [u8; 32],
    },
    /// The applications we sent that nobody answered yet (spec 2026-11-29 §9).
    ContactRequests,
    /// Withdraw one of them: its KeyPackage opens no Welcome from now on.
    /// Named like the DTO (`ContactRequestOutDto.targetDevicePk`): the
    /// device we applied to.
    CancelContactRequest {
        target_device_pk: [u8; 32],
    },
    RelayPanel,
    /// Run a relay search now and answer with the panel (the page's
    /// "connect" button).
    DiscoverRelays,
    SetRelayBlocked {
        peer_id: [u8; 32],
        blocked: bool,
    },
    /// Take a relay that holds no link off the panel; answers with the
    /// panel. Refused with `relay_connected` while it holds one.
    RemoveRelay {
        peer_id: [u8; 32],
    },
    /// The relays page's LAN discovery switch (docs/13 section 9.2). The
    /// session persists it and the service applies it; answers `Unit`.
    SetLanDiscovery {
        enabled: bool,
    },
    /// The relays page's LAN direct file transfer switch (LAN direct
    /// transfer spec §8). The session persists it and the service applies
    /// it; answers `Unit`.
    SetLanDirect {
        enabled: bool,
    },
    IdentityInfo,
    ExportBackup {
        out_path: String,
        /// false: contacts and encrypted sessions only, no chat history.
        include_history: bool,
    },
    RenameConversation {
        group_id: [u8; 32],
        display_name: String,
    },
    /// Clear the stored history of the named established conversations
    /// (spec 2026-11-28 §5.1). Pending invites among them are skipped.
    ClearHistory {
        group_ids: Vec<[u8; 32]>,
    },
    /// Clear their history and take them off the chats list (spec §3.2).
    DeleteConversations {
        group_ids: Vec<[u8; 32]>,
    },
    /// Put one conversation back on the chats list (Send a Message on the
    /// contact card). A missing or already listed row answers Unit too.
    ShowConversation {
        group_id: [u8; 32],
    },
    /// Delete a contact (2026-11-29): every chat with them and the history,
    /// locally; their messages on the old chats are dropped until a new
    /// invite is accepted.
    DeleteContact {
        group_id: [u8; 32],
    },
    /// What the chats list takes on disk, per conversation (spec §3.4).
    ChatStorage,
    /// Replace the own nickname and picture; both from this call alone
    /// (V1.1-B spec §7: whole replacement). None and empty bytes = cleared.
    /// Pushed to every established DM. Refused while locked.
    SetOwnProfile {
        nickname: Option<String>,
        avatar: Option<PictureIn>,
    },
    /// Set or clear the picture this user chose for one contact. Local
    /// only; `not_found` when the conversation is missing or not a DM.
    SetContactAvatar {
        group_id: [u8; 32],
        avatar: Option<PictureIn>,
    },
    /// The picture one conversation shows now (local, then profile).
    ConversationPicture {
        group_id: [u8; 32],
    },
    /// The own picture as stored.
    OwnPicture,
    // --- Groups (V1.2 spec §7.1). Every command but the two read-only
    // ones queues an envelope that leaves in the same command.
    /// A new group with the chosen contacts (spec §5.3): the owner's
    /// MLS group, then one invite per member over their DM.
    CreateGroup {
        name: String,
        member_user_ids: Vec<[u8; 32]>,
    },
    InviteToGroup {
        group_id: [u8; 32],
        member_user_id: [u8; 32],
    },
    /// "Join" on an invite card (spec §4.4): a GroupJoinRequest over the
    /// inviter's DM, resent every minute until the Welcome comes.
    RequestGroupJoin {
        target_group_id: [u8; 32],
    },
    /// "Cancel" on the same card (spec §4.4).
    CancelGroupJoin {
        target_group_id: [u8; 32],
    },
    GroupMembers {
        group_id: [u8; 32],
    },
    KickMember {
        group_id: [u8; 32],
        member_user_id: [u8; 32],
    },
    LeaveGroup {
        group_id: [u8; 32],
    },
    DissolveGroup {
        group_id: [u8; 32],
    },
    RenameGroup {
        group_id: [u8; 32],
        name: String,
    },
    /// One user's synced picture (spec §7.3): the group timeline's
    /// sender avatars. Read-only; refused while locked.
    UserPicture {
        user_id: [u8; 32],
    },
    /// Who is in the conversation, as one digest both sides compare
    /// (desktop UI round, 2026-11-27). Read-only; refused while locked.
    SessionFingerprint {
        group_id: [u8; 32],
    },
    ServiceStatus,

    // --- V1.1-A: answered by the pump's Session (session.rs), never by
    // the executor. Grant-carrying variants are pump-internal: no Tauri
    // command takes a Grant. The grant is spent by moving into the
    // command and is never read (the session's match arm drops it), so
    // only that field carries `allow(dead_code)`; a variant that nothing
    // constructs still warns.
    AppState,
    Unlock {
        #[allow(dead_code)]
        grant: Grant,
    },
    LockNow,
    TouchActivity,
    RevealMnemonic {
        #[allow(dead_code)]
        grant: Grant,
    },
    HideMnemonic,
    ExportMnemonic {
        out_path: String,
        #[allow(dead_code)]
        grant: Grant,
    },
    MarkBackupWritten,
    /// Creation page: protection on, 10-minute fallback starts (§7.2).
    BeginCreationProtection,
    EndCreationProtection,
    ConfirmBackup {
        check: SpotCheck,
        /// Present only on the second round, after a fresh authentication.
        grant: Option<Grant>,
    },
    SetIdleLock {
        minutes: u8,
        #[allow(dead_code)]
        grant: Grant,
    },

    // --- Inline media (V1.3 spec §8.1).
    /// Send inline media (V1.3 spec §8.1): a picture (kind 1) or a voice
    /// note (kind 3). A sticker goes through `SendSticker`.
    SendMedia { group_id: [u8; 32], media: ChatMedia },
    SendSticker { group_id: [u8; 32], sticker_id: i64 },
    /// One media message's bytes for display; `Reply::Media(None)` when
    /// the row has none.
    MediaData { local_seq: u64 },
    StickerList,
    StickerData { sticker_id: i64 },
    StickerAdd { mime: String, width: u32, height: u32, bytes: Vec<u8> },
    StickerRemove { sticker_id: i64 },
    /// Write one media message's bytes to an absolute path the save panel
    /// answered.
    SaveMedia { local_seq: u64, out_path: String },
    /// docs/15 §7.1. A file the user picked: its name, mime and size.
    AttachmentInfo {
        path: String,
    },
    /// docs/15 §7.1. A picture's bytes for the page to make a thumb of;
    /// anything but an image answers `Reply::Media(None)`.
    AttachmentPreview {
        path: String,
    },
    /// docs/15 §7.1. Send a file: the thumb is the command's raw body.
    SendAttachment {
        group_id: [u8; 32],
        /// Absolute; the file is taken into the attachments directory.
        path: String,
        name: String,
        mime: String,
        /// `attachment_kind::FILE` or `attachment_kind::ORIGINAL`.
        kind: u32,
        thumb: Vec<u8>,
        thumb_mime: Option<String>,
    },
    /// docs/15 §7.1. The plain file of a READY original picture.
    AttachmentData {
        local_seq: u64,
    },
    /// docs/15 §7.1. Copy a READY attachment's file where the user asked.
    SaveAttachment {
        local_seq: u64,
        out_path: String,
    },
    /// Stability batch spec §6.5: write the recent log files, oldest first,
    /// under a header that names the version. Refused while locked.
    ExportLogs {
        out_path: String,
    },
}

/// Manual Debug (R12 red line, ChatService::Debug precedent): shapes
/// render, message bodies and key material never do.
impl std::fmt::Debug for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Command::Conversations => f.write_str("Conversations"),
            Command::Timeline { group_id, before_seq, limit } => {
                write!(f, "Timeline {{ group_id: {:?}, before_seq: {before_seq:?}, limit: {limit} }}", hex(group_id))
            }
            Command::SendMessage { group_id, body } => write!(
                f,
                "SendMessage {{ group_id: {:?}, body: {} bytes }}",
                hex(group_id),
                body.len()
            ),
            Command::RetryMessage { local_seq } => {
                write!(f, "RetryMessage {{ local_seq: {local_seq} }}")
            }
            Command::ResolveGap { group_id } => {
                write!(f, "ResolveGap {{ group_id: {:?} }}", hex(group_id))
            }
            Command::MyQr { validity } => write!(f, "MyQr {{ validity: {validity:?} }}"),
            Command::AddContact { card_bytes, .. } => {
                write!(f, "AddContact {{ card_bytes: {} bytes }}", card_bytes.len())
            }
            Command::PendingInvites => f.write_str("PendingInvites"),
            Command::ResendInvites => f.write_str("ResendInvites"),
            Command::RemovePendingInvite { group_id } => {
                write!(f, "RemovePendingInvite {{ group_id: {:?} }}", hex(group_id))
            }
            Command::InviteRequests => f.write_str("InviteRequests"),
            Command::GapState => f.write_str("GapState"),
            Command::AcceptInvite { sender_device_pk } => {
                write!(f, "AcceptInvite {{ sender_device_pk: {:?} }}", hex(sender_device_pk))
            }
            Command::DeclineInvite { sender_device_pk } => {
                write!(f, "DeclineInvite {{ sender_device_pk: {:?} }}", hex(sender_device_pk))
            }
            Command::DeleteInviteRequest { sender_device_pk } => {
                write!(f, "DeleteInviteRequest {{ sender_device_pk: {:?} }}", hex(sender_device_pk))
            }
            Command::ContactRequests => f.write_str("ContactRequests"),
            Command::CancelContactRequest { target_device_pk } => {
                write!(f, "CancelContactRequest {{ target_device_pk: {:?} }}", hex(target_device_pk))
            }
            Command::RelayPanel => f.write_str("RelayPanel"),
            Command::DiscoverRelays => f.write_str("DiscoverRelays"),
            Command::SetRelayBlocked { peer_id, blocked } => write!(
                f,
                "SetRelayBlocked {{ peer_id: {:?}, blocked: {blocked} }}",
                hex(peer_id)
            ),
            Command::RemoveRelay { peer_id } => {
                write!(f, "RemoveRelay {{ peer_id: {:?} }}", hex(peer_id))
            }
            Command::SetLanDiscovery { enabled } => {
                write!(f, "SetLanDiscovery {{ enabled: {enabled} }}")
            }
            Command::SetLanDirect { enabled } => {
                write!(f, "SetLanDirect {{ enabled: {enabled} }}")
            }
            Command::IdentityInfo => f.write_str("IdentityInfo"),
            Command::ExportBackup { out_path, .. } => {
                write!(f, "ExportBackup {{ out_path: {out_path:?} }}")
            }
            Command::RenameConversation { group_id, .. } => {
                write!(f, "RenameConversation {{ group_id: {:?} }}", hex(group_id))
            }
            Command::ClearHistory { group_ids } => {
                write!(f, "ClearHistory {{ {} group ids }}", group_ids.len())
            }
            Command::DeleteConversations { group_ids } => {
                write!(f, "DeleteConversations {{ {} group ids }}", group_ids.len())
            }
            Command::ShowConversation { group_id } => {
                write!(f, "ShowConversation {{ group_id: {:?} }}", hex(group_id))
            }
            Command::DeleteContact { group_id } => {
                write!(f, "DeleteContact {{ group_id: {:?} }}", hex(group_id))
            }
            Command::ChatStorage => write!(f, "ChatStorage"),
            // Neither the nickname nor the bytes render (R12): the
            // nickname is profile data, the picture is user-chosen.
            Command::SetOwnProfile { nickname, avatar } => write!(
                f,
                "SetOwnProfile {{ nickname: {}, avatar: {} }}",
                if nickname.is_some() { "set" } else { "none" },
                match avatar {
                    Some(picture) => format!("{} bytes", picture.bytes.len()),
                    None => "none".to_string(),
                }
            ),
            Command::SetContactAvatar { group_id, avatar } => write!(
                f,
                "SetContactAvatar {{ group_id: {:?}, avatar: {} }}",
                hex(group_id),
                match avatar {
                    Some(picture) => format!("{} bytes", picture.bytes.len()),
                    None => "none".to_string(),
                }
            ),
            Command::ConversationPicture { group_id } => {
                write!(f, "ConversationPicture {{ group_id: {:?} }}", hex(group_id))
            }
            Command::OwnPicture => f.write_str("OwnPicture"),
            // The group's name is profile data: only its length renders.
            Command::CreateGroup { name, member_user_ids } => write!(
                f,
                "CreateGroup {{ name: {} chars, {} member ids }}",
                name.chars().count(),
                member_user_ids.len()
            ),
            Command::InviteToGroup { group_id, member_user_id } => write!(
                f,
                "InviteToGroup {{ group_id: {:?}, member_user_id: {:?} }}",
                hex(group_id),
                hex(member_user_id)
            ),
            Command::RequestGroupJoin { target_group_id } => write!(
                f,
                "RequestGroupJoin {{ target_group_id: {:?} }}",
                hex(target_group_id)
            ),
            Command::CancelGroupJoin { target_group_id } => write!(
                f,
                "CancelGroupJoin {{ target_group_id: {:?} }}",
                hex(target_group_id)
            ),
            Command::GroupMembers { group_id } => {
                write!(f, "GroupMembers {{ group_id: {:?} }}", hex(group_id))
            }
            Command::KickMember { group_id, member_user_id } => write!(
                f,
                "KickMember {{ group_id: {:?}, member_user_id: {:?} }}",
                hex(group_id),
                hex(member_user_id)
            ),
            Command::LeaveGroup { group_id } => {
                write!(f, "LeaveGroup {{ group_id: {:?} }}", hex(group_id))
            }
            Command::DissolveGroup { group_id } => {
                write!(f, "DissolveGroup {{ group_id: {:?} }}", hex(group_id))
            }
            Command::RenameGroup { group_id, name } => write!(
                f,
                "RenameGroup {{ group_id: {:?}, name: {} chars }}",
                hex(group_id),
                name.chars().count()
            ),
            Command::UserPicture { user_id } => {
                write!(f, "UserPicture {{ user_id: {:?} }}", hex(user_id))
            }
            Command::SessionFingerprint { group_id } => {
                write!(f, "SessionFingerprint {{ group_id: {:?} }}", hex(group_id))
            }
            Command::ServiceStatus => f.write_str("ServiceStatus"),
            Command::AppState => f.write_str("AppState"),
            Command::Unlock { .. } => f.write_str("Unlock"),
            Command::LockNow => f.write_str("LockNow"),
            Command::TouchActivity => f.write_str("TouchActivity"),
            Command::RevealMnemonic { .. } => f.write_str("RevealMnemonic"),
            Command::HideMnemonic => f.write_str("HideMnemonic"),
            Command::ExportMnemonic { out_path, .. } => {
                write!(f, "ExportMnemonic {{ out_path: {out_path:?} }}")
            }
            Command::MarkBackupWritten => f.write_str("MarkBackupWritten"),
            Command::BeginCreationProtection => f.write_str("BeginCreationProtection"),
            Command::EndCreationProtection => f.write_str("EndCreationProtection"),
            // Positions only: a right guess is a word of the phrase.
            Command::ConfirmBackup { check, .. } => write!(
                f,
                "ConfirmBackup {{ pos_a: {}, pos_b: {} }}",
                check.pos_a, check.pos_b
            ),
            Command::SetIdleLock { minutes, .. } => {
                write!(f, "SetIdleLock {{ minutes: {minutes} }}")
            }
            Command::SendMedia { group_id, media } => {
                write!(f, "SendMedia {{ group_id: {}, media: {:?} }}", hex(group_id), media)
            }
            Command::SendSticker { group_id, sticker_id } => {
                write!(f, "SendSticker {{ group_id: {}, sticker_id: {sticker_id} }}", hex(group_id))
            }
            Command::MediaData { local_seq } => write!(f, "MediaData {{ local_seq: {local_seq} }}"),
            Command::StickerList => write!(f, "StickerList"),
            Command::StickerData { sticker_id } => write!(f, "StickerData {{ sticker_id: {sticker_id} }}"),
            Command::StickerAdd { mime, width, height, bytes } => write!(
                f,
                "StickerAdd {{ mime: {mime}, width: {width}, height: {height}, {} bytes }}",
                bytes.len()
            ),
            Command::StickerRemove { sticker_id } => write!(f, "StickerRemove {{ sticker_id: {sticker_id} }}"),
            Command::SaveMedia { local_seq, out_path } => {
                write!(f, "SaveMedia {{ local_seq: {local_seq}, out_path: {out_path} }}")
            }
            Command::AttachmentInfo { path } => {
                write!(f, "AttachmentInfo {{ path: {path} }}")
            }
            Command::AttachmentPreview { path } => {
                write!(f, "AttachmentPreview {{ path: {path} }}")
            }
            Command::SendAttachment {
                group_id,
                path,
                name,
                mime,
                kind,
                thumb,
                thumb_mime,
            } => write!(
                f,
                "SendAttachment {{ group_id: {}, path: {path}, name: {name}, mime: {mime}, kind: {kind}, thumb: {} bytes, thumb_mime: {thumb_mime:?} }}",
                hex(group_id),
                thumb.len()
            ),
            Command::AttachmentData { local_seq } => {
                write!(f, "AttachmentData {{ local_seq: {local_seq} }}")
            }
            Command::SaveAttachment { local_seq, out_path } => {
                write!(
                    f,
                    "SaveAttachment {{ local_seq: {local_seq}, out_path: {out_path} }}"
                )
            }
            Command::ExportLogs { out_path } => write!(f, "ExportLogs {{ out_path: {out_path} }}"),
        }
    }
}

/// What scanning a card led to (spec 2026-11-29 §7.1): an invite out, or
/// an application out to the holder of a new-format card. Tagged by the
/// snake_case kind, variant fields camelCase (ruling: every DTO
/// serializes camelCase).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum AddContactOutcome {
    Invited { group_id: String },
    Requested { user_id: String },
}

/// A conversation whose cursor carries a gap, through which sequence.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct GapEntry {
    pub group_id: [u8; 32],
    pub through_sequence: u64,
}

/// Executor reply; the command shim unwraps the expected variant into a DTO.
pub enum Reply {
    Conversations(Vec<ConversationDto>),
    /// The group `create_group` made (V1.2 spec §7.1): the page opens it.
    GroupCreated { group_id: [u8; 32] },
    GroupMembers(Vec<GroupMemberDto>),
    Timeline(Vec<TimelineItemDto>),
    Sent { local_seq: u64 },
    GapResolved { merged: u32, gaps_remaining: bool },
    GapState { gaps: Vec<GapEntry> },
    Qr(QrMatrixDto),
    AddContact { outcome: AddContactOutcome },
    PendingInvites(Vec<PendingInviteDto>),
    Resent { attempted: u64 },
    InviteRequests(Vec<InviteRequestDto>),
    ContactRequests(Vec<ContactRequestOutDto>),
    ContactRequestCancelled,
    /// The events of an accepted request's join: the page opens the
    /// conversation from them (ruling P6).
    Accepted(Vec<ChatEventDto>),
    RelayPanel(Vec<RelayViewDto>),
    Unit,
    Identity(IdentityDto),
    Conversation(ConversationDto),
    /// The picture, or None when there is nothing to show.
    Picture(Option<PictureDto>),
    Backup { bytes: u64, path: String },
    Status(StatusDto),
    /// 64 lowercase hex chars; the roster digest, not key material.
    SessionFingerprint {
        fingerprint: String,
    },

    // --- Chat history management (spec 2026-11-28 §6.1).
    HistoryCleared {
        conversations: u32,
        messages: u64,
        bytes: u64,
    },
    ConversationsDeleted {
        conversations: u32,
        messages: u64,
        bytes: u64,
    },
    ContactDeleted {
        conversations: u32,
        messages: u64,
        bytes: u64,
    },
    ChatStorage(ChatStorageDto),

    // --- V1.1-A. Built by the pump's Session (session.rs) only.
    AppState(AppStateDto),
    /// The lock state flipped to unlocked.
    Unlocked,
    /// The phrase, only ever as the reply to `RevealMnemonic`.
    Mnemonic(MnemonicDto),
    MnemonicExported { out_path: String },
    /// Whether creation-page protection could be turned on.
    Protection(bool),
    /// `auth_required` means "not evaluated yet: authenticate first".
    SpotCheck { correct: bool, auth_required: bool },

    // --- Inline media (V1.3 spec §8.1).
    /// `MediaData` / `StickerData`: the bytes, or None when nothing is there.
    Media(Option<Vec<u8>>),
    /// `attachment_info`: the picked file's name, mime and size.
    AttachmentInfo(AttachmentInfoDto),
    Stickers(Vec<StickerInfoDto>),
    StickerAdded { sticker_id: i64, added: bool },

    // --- Diagnostics (stability batch spec §6.5).
    /// `export_logs`: how many bytes the file holds.
    LogsExported {
        bytes: u64,
    },
}

/// Manual Debug for the same R12 reasons as `Command`.
impl std::fmt::Debug for Reply {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Reply::Conversations(v) => f.debug_tuple("Conversations").field(v).finish(),
            Reply::GroupCreated { group_id } => {
                write!(f, "GroupCreated {{ group_id: {:?} }}", hex(group_id))
            }
            Reply::GroupMembers(v) => f.debug_tuple("GroupMembers").field(v).finish(),
            Reply::Timeline(v) => f.debug_tuple("Timeline").field(v).finish(),
            Reply::Sent { local_seq } => write!(f, "Sent {{ local_seq: {local_seq} }}"),
            Reply::AttachmentInfo(info) => write!(f, "AttachmentInfo({info:?})"),
            Reply::GapResolved {
                merged,
                gaps_remaining,
            } => write!(
                f,
                "GapResolved {{ merged: {merged}, gaps_remaining: {gaps_remaining} }}"
            ),
            Reply::GapState { gaps } => f.debug_tuple("GapState").field(gaps).finish(),
            Reply::Qr(dto) => f.debug_tuple("Qr").field(dto).finish(),
            Reply::AddContact { outcome } => match outcome {
                AddContactOutcome::Invited { group_id } => {
                    write!(f, "AddContact(Invited {{ group_id: {} bytes }})", group_id.len() / 2)
                }
                AddContactOutcome::Requested { user_id } => {
                    write!(f, "AddContact(Requested {{ user_id: {} bytes }})", user_id.len() / 2)
                }
            },
            Reply::PendingInvites(v) => f.debug_tuple("PendingInvites").field(v).finish(),
            Reply::Resent { attempted } => write!(f, "Resent {{ attempted: {attempted} }}"),
            Reply::InviteRequests(v) => f.debug_tuple("InviteRequests").field(v).finish(),
            Reply::ContactRequests(v) => {
                f.write_str("ContactRequests([")?;
                for (i, r) in v.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(
                        f,
                        "ContactRequestOutDto {{ target_device_pk: {} bytes, target_user_id: {} bytes, short_id: {:?}, nickname: {:?}, created_at_ms: {} }}",
                        r.target_device_pk.len() / 2,
                        r.target_user_id.len() / 2,
                        r.short_id,
                        r.nickname,
                        r.created_at_ms
                    )?;
                }
                f.write_str("])")
            }
            Reply::ContactRequestCancelled => f.write_str("ContactRequestCancelled"),
            Reply::Accepted(v) => f.debug_tuple("Accepted").field(v).finish(),
            Reply::RelayPanel(v) => f.debug_tuple("RelayPanel").field(v).finish(),
            Reply::Unit => f.write_str("Unit"),
            Reply::Identity(dto) => f.debug_tuple("Identity").field(dto).finish(),
            Reply::Conversation(dto) => f.debug_tuple("Conversation").field(dto).finish(),
            // Shape only: the bytes never render (R12).
            Reply::Picture(Some(picture)) => write!(f, "Picture(Some({} bytes))", picture.bytes.len()),
            Reply::Picture(None) => f.write_str("Picture(None)"),
            Reply::Backup { bytes, .. } => write!(f, "Backup {{ bytes: {bytes} }}"),
            Reply::Status(dto) => f.debug_tuple("Status").field(dto).finish(),
            Reply::SessionFingerprint { .. } => f.write_str("SessionFingerprint"),
            Reply::HistoryCleared {
                conversations,
                messages,
                bytes,
            } => f
                .debug_struct("HistoryCleared")
                .field("conversations", conversations)
                .field("messages", messages)
                .field("bytes", bytes)
                .finish(),
            Reply::ConversationsDeleted {
                conversations,
                messages,
                bytes,
            } => f
                .debug_struct("ConversationsDeleted")
                .field("conversations", conversations)
                .field("messages", messages)
                .field("bytes", bytes)
                .finish(),
            Reply::ContactDeleted {
                conversations,
                messages,
                bytes,
            } => f
                .debug_struct("ContactDeleted")
                .field("conversations", conversations)
                .field("messages", messages)
                .field("bytes", bytes)
                .finish(),
            Reply::ChatStorage(dto) => f.debug_tuple("ChatStorage").field(dto).finish(),
            Reply::AppState(dto) => f.debug_tuple("AppState").field(dto).finish(),
            Reply::Unlocked => f.write_str("Unlocked"),
            Reply::Mnemonic(_) => f.write_str("Mnemonic"),
            Reply::MnemonicExported { out_path } => {
                write!(f, "MnemonicExported {{ out_path: {out_path:?} }}")
            }
            Reply::Protection(on) => write!(f, "Protection({on})"),
            Reply::SpotCheck { correct, auth_required } => write!(
                f,
                "SpotCheck {{ correct: {correct}, auth_required: {auth_required} }}"
            ),
            Reply::Media(bytes) => {
                write!(f, "Media({} bytes)", bytes.as_ref().map_or(0, Vec::len))
            }
            Reply::Stickers(stickers) => write!(f, "Stickers({} stickers)", stickers.len()),
            Reply::StickerAdded { sticker_id, added } => {
                write!(f, "StickerAdded {{ sticker_id: {sticker_id}, added: {added} }}")
            }
            Reply::LogsExported { bytes } => write!(f, "LogsExported {{ bytes: {bytes} }}"),
        }
    }
}

/// A command plus the oneshot channel its reply travels back on.
pub struct Envelope {
    pub command: Command,
    pub reply_to: tokio::sync::oneshot::Sender<Result<Reply, CommandError>>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConversationDto {
    pub group_id: String,
    pub kind: String,
    /// The name the list shows (V1.1-B spec §6): remark, then the synced
    /// nickname, then the short-id default. Never None.
    pub display_name: Option<String>,
    /// The local remark alone, possibly None: what the remark box binds to.
    pub remark: Option<String>,
    pub pending_peer: bool,
    pub last_message_preview: Option<String>,
    /// What the last row is when it is not a chat message: the
    /// "invite accepted" line (2026-11-29), which the list words itself.
    pub last_message_kind: Option<RowKindDto>,
    /// Direction of that line: true = the peer accepted our invite, false =
    /// this side accepted the peer's. None when the last row is a message.
    pub last_message_inbound: Option<bool>,
    pub last_message_at_ms: Option<u64>,
    /// When the pending invite stops being acceptable (its creation time
    /// plus `INVITE_TTL_MS`); None once the chat is established or when
    /// no invite row is left.
    pub invite_expires_at_ms: Option<u64>,
    /// The other side of a DM, lowercase hex.
    pub peer_user_id: Option<String>,
    /// Stamp of the peer's synced profile; None when nothing is synced.
    pub profile_updated_at_ms: Option<u64>,
    /// Stamp of the local picture; None when there is none.
    pub local_avatar_updated_at_ms: Option<u64>,
    /// This side's member ticket for the conversation ran out and nobody
    /// here can mint a new one (V1.1-C spec §7): the chat page shows the
    /// line and the jump to Contacts. Never true for a pending invite.
    pub ticket_expired: bool,
    /// Off the chats list (spec 2026-11-28 §3.2): `conversations` still
    /// returns the row; the chats page filters it, Contacts shows it.
    pub hidden: bool,
    // --- Groups (V1.2 spec §7.1). Zero / false / None for a DM.
    /// Members now (MLS roster), as far as this side can see.
    pub member_count: u32,
    /// This side created the group (the effective ticket's issuer).
    pub is_owner: bool,
    /// `REMOVED_*` (ocn-client store): 0 still in, 1 kicked, 2 dissolved.
    pub removed: u8,
    /// Who sent the last message, or who acted on the last system line,
    /// or who sent the last invite card: what the list shows as a prefix
    /// in a group. None for a DM or when nothing names them.
    pub last_message_sender_name: Option<String>,
    /// `SYSTEM_EVENT_*` of the last system line; the list words it.
    pub last_message_system_event: Option<u32>,
}

/// What one history action took (spec §6.1): the reply of `clear_history`,
/// `delete_conversations` and `delete_contact`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryClearedDto {
    pub conversations: u32,
    pub messages: u64,
    pub bytes: u64,
}

/// What one conversation's history takes (spec §3.4): rows and body bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatStorageEntryDto {
    pub group_id: String,
    pub messages: u64,
    pub bytes: u64,
}

/// The chats list's share of the disk (spec §6.2). `db_bytes` is None for
/// a store without a file.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatStorageDto {
    /// Established conversations that have a row, largest first.
    pub entries: Vec<ChatStorageEntryDto>,
    /// The sum of the listed entries.
    pub chat_bytes: u64,
    pub db_bytes: Option<u64>,
}

/// A timeline row's kind, and the list's word for its last row. The
/// media kinds appear only as a conversation's `lastMessageKind`
/// (V1.3 spec §8.2): a media row itself is a `chat` row with `media` set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RowKindDto {
    Chat,
    InviteAccepted,
    GroupInvite,
    System,
    Image,
    Sticker,
    Voice,
    /// An attachment row's kind, for the conversation list only (docs/15
    /// §8.2): a plain file, or a picture sent as its original.
    File,
    PictureFile,
}

/// A media message's kind on the wire: a word here, a number in the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MediaKindDto {
    Image,
    Sticker,
    Voice,
}

/// A media message's facts for the timeline (V1.3 spec §8.2). The bytes
/// are read per row through `media_data`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MediaMetaDto {
    pub kind: MediaKindDto,
    pub mime: String,
    pub width: Option<u32>,
    pub height: Option<u32>,
    pub duration_ms: Option<u32>,
}

impl From<ocn_chat::MediaMeta> for MediaMetaDto {
    fn from(meta: ocn_chat::MediaMeta) -> Self {
        Self {
            kind: match meta.kind {
                ocn_chat::media_kind::STICKER => MediaKindDto::Sticker,
                ocn_chat::media_kind::VOICE => MediaKindDto::Voice,
                _ => MediaKindDto::Image,
            },
            mime: meta.mime,
            width: meta.width,
            height: meta.height,
            duration_ms: meta.duration_ms,
        }
    }
}

/// A picked file, before anything is sent (docs/15 §7.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachmentInfoDto {
    pub name: String,
    pub mime: String,
    pub size: u64,
}

/// An attachment's transfer as the page words it (docs/15 §7.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttachmentStateDto {
    Uploading,
    Remote,
    Downloading,
    Ready,
    Failed,
    /// Not READY and past its expiry; computed against the clock at read
    /// time, never stored.
    Expired,
}

/// What the card makes of the row: a plain file, or a picture sent as its
/// original.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum AttachmentKindDto {
    File,
    Image,
}

/// A file message's facts for the timeline (docs/15 §7.2). The file
/// itself is read per row through `attachment_data` and `save_attachment`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachmentDto {
    pub name: String,
    pub mime: String,
    pub plain_size: u64,
    pub kind: AttachmentKindDto,
    pub state: AttachmentStateDto,
    pub transferred_bytes: u64,
    /// 0 until the relays have the file (then 24 hours from the upload).
    pub expires_at_ms: u64,
    /// 0 while nothing has failed; a local 9xxx or a relay's 5xxx.
    pub fail_code: i32,
    /// The file only travels by LAN direct transfer (LAN direct transfer
    /// spec §5): nothing on the relays can fetch it.
    pub direct_only: bool,
    /// On a row this device sent: how many members hold the file, out of
    /// `member_count`. 0 on a received row.
    pub received_by: u32,
    pub member_count: u32,
    /// The thumb's mime; its bytes come through `media_data`. None
    /// without a thumb.
    pub thumb_mime: Option<String>,
}

impl From<ocn_chat::AttachmentView> for AttachmentDto {
    fn from(view: ocn_chat::AttachmentView) -> Self {
        Self {
            name: view.name,
            mime: view.mime,
            plain_size: view.plain_size,
            kind: if view.kind == ocn_chat::attachment::attachment_kind::ORIGINAL {
                AttachmentKindDto::Image
            } else {
                AttachmentKindDto::File
            },
            state: attachment_state(view.state, view.expired),
            transferred_bytes: view.transferred_bytes,
            expires_at_ms: view.expires_at_ms,
            fail_code: view.fail_code,
            direct_only: view.direct_only,
            received_by: view.received_by,
            member_count: view.member_count,
            thumb_mime: (!view.thumb_mime.is_empty()).then_some(view.thumb_mime),
        }
    }
}

/// The stored state as the page words it. "Expired" is what a file that
/// was on the relays becomes once its 24 hours passed: only Remote and
/// Failed rows can say it — a row still moving is not gone, and a file on
/// this device never is.
pub(crate) fn attachment_state(state: i32, expired: bool) -> AttachmentStateDto {
    use ocn_client::store::{
        ATTACHMENT_DOWNLOADING, ATTACHMENT_FAILED, ATTACHMENT_READY, ATTACHMENT_REMOTE,
    };
    if expired && matches!(state, ATTACHMENT_REMOTE | ATTACHMENT_FAILED) {
        return AttachmentStateDto::Expired;
    }
    match state {
        ATTACHMENT_REMOTE => AttachmentStateDto::Remote,
        ATTACHMENT_DOWNLOADING => AttachmentStateDto::Downloading,
        ATTACHMENT_READY => AttachmentStateDto::Ready,
        ATTACHMENT_FAILED => AttachmentStateDto::Failed,
        _ => AttachmentStateDto::Uploading,
    }
}

/// The list's word for a media row's kind.
pub(crate) fn media_row_kind(kind: i32) -> RowKindDto {
    match kind {
        ocn_chat::media_kind::STICKER => RowKindDto::Sticker,
        ocn_chat::media_kind::VOICE => RowKindDto::Voice,
        _ => RowKindDto::Image,
    }
}

/// The list's word for an attachment row's kind.
pub(crate) fn attachment_row_kind(kind: u32) -> RowKindDto {
    if kind == ocn_chat::attachment::attachment_kind::ORIGINAL {
        RowKindDto::PictureFile
    } else {
        RowKindDto::File
    }
}

/// One entry of the sticker library, for the panel (no bytes).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StickerInfoDto {
    pub sticker_id: i64,
    pub mime: String,
    pub width: u32,
    pub height: u32,
    pub added_at_ms: u64,
}

/// `sticker_add`'s answer: `added` is false when the digest was already
/// in the library.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StickerAddedDto {
    pub sticker_id: i64,
    pub added: bool,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TimelineItemDto {
    pub local_seq: u64,
    pub kind: RowKindDto,
    /// Chat bodies are user text; invalid UTF-8 falls back lossy (never
    /// triggers in practice, and avoids a base64 dep).
    pub body: String,
    pub inbound: bool,
    pub state: u8,
    /// Delivery acks recorded for this message (spec §8 acceptance ③).
    pub acks: u32,
    pub created_at_ms: u64,
    // --- Groups (V1.2 spec §7.1). None on a DM's rows.
    /// The MLS-authenticated sender, lowercase hex; the actor on a
    /// system line.
    pub sender_user_id: Option<String>,
    /// Remark > synced nickname > short id.
    pub sender_name: Option<String>,
    /// The sender's picture stamp (the frontend's cache key); None = no
    /// picture synced.
    pub sender_avatar_updated_at_ms: Option<u64>,
    /// Kind `group_invite`: the card's facts.
    pub group_invite: Option<GroupInviteDto>,
    /// Kind `system`: `SYSTEM_EVENT_*` (ocn-chat chat_payload).
    pub system_event: Option<u32>,
    /// Kind `system`: who did it, lowercase hex.
    pub actor_user_id: Option<String>,
    /// Kind `system`: their name as this side shows it.
    pub actor_name: Option<String>,
    /// Kind `system`, `renamed` only: the old name.
    pub from_name: Option<String>,
    /// Kind `system`, `renamed` only: the new name (`body` is empty on a
    /// system row — never the row's protobuf bytes).
    pub new_name: Option<String>,
    /// Set on a media message (V1.3 spec §8.2); the row's `body` is empty.
    pub media: Option<MediaMetaDto>,
    /// Set on a file message (docs/15 §7.2); the row's `body` is empty.
    pub attachment: Option<AttachmentDto>,
}

/// A group invite card on a DM's timeline (spec §4.3 / §7.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupInviteDto {
    pub target_group_id: String,
    pub group_name: String,
    pub inviter_name: String,
    /// `GROUP_INVITE_*` (ocn-client store).
    pub status: u8,
}

/// One member of a group (spec §7.1, `group_members`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMemberDto {
    pub user_id: String,
    pub device_pk: String,
    pub leaf_index: u32,
    /// Remark > synced nickname > short id.
    pub name: String,
    /// Their picture stamp, for `user_picture`.
    pub avatar_updated_at_ms: Option<u64>,
    pub is_self: bool,
    /// The one whose ticket the group runs on: the drawer's "Owner" badge.
    pub is_owner: bool,
}

impl From<GroupMember> for GroupMemberDto {
    fn from(member: GroupMember) -> Self {
        Self {
            user_id: hex(&member.user_id),
            device_pk: hex(&member.device_pk),
            leaf_index: member.leaf_index,
            name: member.name,
            avatar_updated_at_ms: member.avatar_updated_at_ms,
            is_self: member.is_self,
            is_owner: member.is_owner,
        }
    }
}

fn row_kind(kind: u8) -> RowKindDto {
    match kind {
        k if k == ocn_client::store::CHAT_ROW_KIND_INVITE_ACCEPTED => RowKindDto::InviteAccepted,
        k if k == ocn_client::store::CHAT_ROW_KIND_GROUP_INVITE => RowKindDto::GroupInvite,
        k if k == ocn_client::store::CHAT_ROW_KIND_SYSTEM => RowKindDto::System,
        _ => RowKindDto::Chat,
    }
}

impl From<ocn_chat::TimelineItem> for TimelineItemDto {
    fn from(item: ocn_chat::TimelineItem) -> Self {
        let system = item.system.as_ref();
        // A system row's body is the prost-encoded `SystemRowBody`: nothing
        // the UI shows (it read as the group's new name on a `renamed`
        // line, final-review fix 2). The names travel in their own fields.
        let system_row = item.kind == ocn_client::store::CHAT_ROW_KIND_SYSTEM;
        Self {
            local_seq: item.local_seq,
            kind: row_kind(item.kind),
            body: if system_row {
                String::new()
            } else {
                String::from_utf8(item.body)
                    .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
            },
            inbound: item.inbound,
            state: item.state,
            acks: item.acks,
            created_at_ms: item.created_at_ms,
            sender_user_id: item.sender_user_id.as_ref().map(|id| hex(id)),
            sender_name: item.sender_name,
            sender_avatar_updated_at_ms: item.sender_avatar_updated_at_ms,
            group_invite: item.group_invite.map(|view| GroupInviteDto {
                target_group_id: hex(&view.target_group_id),
                group_name: view.group_name,
                inviter_name: view.inviter_name,
                status: view.status,
            }),
            system_event: system.map(|view| view.event),
            actor_user_id: system.map(|view| hex(&view.actor_user_id)),
            actor_name: system.map(|view| view.actor_name.clone()),
            from_name: system.map(|view| view.from_name.clone()),
            new_name: system.map(|view| view.new_name.clone()),
            media: item.media.map(Into::into),
            attachment: item.attachment.map(Into::into),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayViewDto {
    pub peer_id: String,
    pub short_id: String,
    pub label: Option<String>,
    pub blocked: bool,
    /// An established connection to the relay right now.
    pub connected: bool,
    /// The last probe's RTT, while it is under 30 s old.
    pub rtt_ms: Option<u64>,
    pub role: String,
    /// Found on the local network (mDNS), not through the public relays;
    /// the page tags it "LAN".
    pub lan: bool,
}

/// Where an export landed (the name is numbered when it was taken).
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupExportDto {
    pub bytes: u64,
    pub path: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingInviteDto {
    pub group_id: String,
    pub created_at_ms: u64,
    pub ttl_remaining_ms: u64,
}

/// One invite request (spec 2026-11-29 §6): who asked, when, decided or not.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InviteRequestDto {
    /// "welcome": an old-flow invite; "request": a friend application
    /// (2026-11-29 §9). The page words the row by it.
    pub kind: &'static str,
    pub sender_device_pk: String,
    /// Eight hex chars, as `display_name_for`: the inviter's user id, or
    /// the device key when the Welcome carried no valid card (P14).
    pub short_id: String,
    /// Hex; null when the Welcome carried no valid card.
    pub inviter_user_id: Option<String>,
    pub nickname: Option<String>,
    /// The words the applicant attached (a ContactRequest only).
    pub greeting: Option<String>,
    pub created_at_ms: u64,
    /// "pending" or "declined": accepted requests are not listed.
    pub status: &'static str,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QrMatrixDto {
    pub version: u16,
    pub size: u16,
    /// Row-major 0/1 modules (0 = light, 1 = dark), `size * size` entries.
    pub cells: Vec<u8>,
    /// When the card's invite ticket runs out (spec 2026-11-29 §9).
    pub expires_at_ms: u64,
    pub card_hex: String,
}

/// Which card to show (spec 2026-11-29 §9): the 7-day or the 1-year tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CardValidityDto {
    Short,
    Long,
}

/// One application we sent (spec 2026-11-29 §9): to whom, when.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ContactRequestOutDto {
    pub target_device_pk: String,
    pub target_user_id: String,
    /// Eight hex chars of the user id, as every list shows it.
    pub short_id: String,
    pub nickname: Option<String>,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IdentityDto {
    pub user_id: String,
    /// Whether the user confirmed an offline copy (§7.3).
    pub backup_confirmed: bool,
    /// The own nickname, when one is set (V1.1-B spec §7).
    pub nickname: Option<String>,
    /// Stamp of the own profile; None until the first `set_own_profile`.
    pub profile_updated_at_ms: Option<u64>,
}

/// Can this device authenticate right now (§4.6). Doubles as the
/// "unavailable reason" for the lock screen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthAvailabilityDto {
    Available,
    Unsupported,
    NoPasscode,
    LockedOut,
    Unknown,
}

impl From<Availability> for AuthAvailabilityDto {
    fn from(value: Availability) -> Self {
        match value {
            Availability::Available => Self::Available,
            Availability::Unsupported => Self::Unsupported,
            Availability::NoPasscode => Self::NoPasscode,
            Availability::LockedOut => Self::LockedOut,
            Availability::Unknown => Self::Unknown,
        }
    }
}

/// The only business state readable while locked (§4.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AppStateDto {
    pub locked: bool,
    /// 0 = off, otherwise 5 or 15.
    pub idle_lock_minutes: u8,
    pub auth: AuthAvailabilityDto,
}

/// `app://locked` payload.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct LockedDto {
    pub reason: &'static str,
}

/// `app://mnemonic-concealed` payload.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct ConcealedDto {
    pub cause: &'static str,
}

/// One spot-check attempt (§7.4): two 1-based positions and the typed
/// guesses. No Debug: a correct guess is a word of the phrase.
#[derive(Clone)]
pub struct SpotCheck {
    pub pos_a: u8,
    // Compared by the pump's Session (session.rs).
    pub word_a: String,
    pub pos_b: u8,
    pub word_b: String,
}

impl SpotCheck {
    pub fn valid(&self) -> bool {
        let in_range = |pos: u8| (1..=24).contains(&pos);
        in_range(self.pos_a) && in_range(self.pos_b) && self.pos_a != self.pos_b
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatusDto {
    /// Discovered relays with a live connection right now (not the cache size).
    pub connected_relays: u32,
    /// A relay search is running; shown so the user knows what is happening.
    pub searching_relays: bool,
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
    /// LAN discovery (mDNS) is on right now (docs/13 section 9.2).
    pub lan_discovery: bool,
    /// ...and the pump turned it on by itself: no relay linked within the
    /// grace period. Shown, never persisted.
    pub lan_discovery_auto: bool,
    /// LAN direct file transfer is on right now (LAN direct transfer spec §8).
    pub lan_direct: bool,
    /// Devices found on this LAN that run it too: the page's "found N".
    pub lan_direct_peers: u32,
}

/// `chat://event` payload: tagged with the snake_case event type, variant
/// fields camelCase (ruling: every DTO serializes camelCase).
#[derive(Debug, Clone, Serialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum ChatEventDto {
    MessageNew {
        group_id: String,
        local_seq: u64,
        inbound: bool,
    },
    MessageState {
        group_id: String,
        local_seq: u64,
        state: u8,
    },
    /// An attachment's transfer moved (docs/15 §7.2). Emitted while the
    /// vault is locked too, so the card is current when it opens.
    AttachmentState {
        group_id: String,
        local_seq: u64,
        state: i32,
        transferred_bytes: u64,
        fail_code: i32,
    },
    /// A LAN direct transfer report on a row (LAN direct transfer spec
    /// §8): the bytes moved so far, and on a sent row how many members
    /// hold the file. Emitted while the vault is locked too.
    DirectState {
        group_id: String,
        local_seq: u64,
        transferred_bytes: u64,
        received_by: u32,
    },
    AckCount {
        group_id: String,
        local_seq: u64,
        message_id: String,
        acks: u64,
    },
    GapDetected {
        group_id: String,
        through_sequence: u64,
    },
    ConversationUpdated {
        group_id: String,
    },
    ContactJoined {
        group_id: String,
    },
    /// The peer accepted our invite (2026-11-29): the conversation is
    /// established; the line is in the timeline, nothing is unread.
    InviteAccepted {
        group_id: String,
        local_seq: u64,
    },
    /// Somebody sent us an invite; it waits in the New Friends panel
    /// (2026-11-29).
    InviteReceived {
        sender_device_pk: String,
    },
    /// We said yes to an application (spec 2026-11-29 §7.5): the group
    /// exists and the Welcome is queued; the applicant has not joined yet.
    ContactInvited {
        group_id: String,
    },
    // --- Groups (V1.2 spec §7.2).
    /// The group `create_group` made: subscribe, flush, sync now.
    GroupCreated {
        group_id: String,
    },
    /// This side joined through a Welcome (spec §5.4): subscribe, flush,
    /// sync now; the page opens the group.
    GroupJoined {
        group_id: String,
    },
    /// This side left (spec §5.5): the page closes the group.
    GroupLeft {
        group_id: String,
    },
    /// Name or roster changed: the list and the details drawer reload.
    GroupUpdated {
        group_id: String,
    },
    /// An invite card on `dm_group_id` changed status (spec §4.4):
    /// that DM's timeline reloads.
    GroupInviteChanged {
        dm_group_id: String,
        target_group_id: String,
    },
    /// Kicked, or the owner dissolved the group (spec §5.5 / §5.6): the
    /// page closes the group and shows why in the list.
    RemovedFromGroup {
        group_id: String,
        dissolved: bool,
    },
    /// The route changed (spec §5.7): subscribe, flush, sync now.
    RouteRotated {
        group_id: String,
    },
    /// The old route is done (spec §6.5): nothing to do now, the pump
    /// derives what it follows from the store each tick.
    RouteRetired {
        group_id: String,
        route_id_old: String,
    },
}

impl From<ChatEvent> for ChatEventDto {
    fn from(event: ChatEvent) -> Self {
        match event {
            ChatEvent::MessageNew {
                group_id,
                local_seq,
                inbound,
            } => ChatEventDto::MessageNew {
                group_id: hex(&group_id),
                local_seq,
                inbound,
            },
            ChatEvent::MessageStateChanged {
                group_id,
                local_seq,
                state,
            } => ChatEventDto::MessageState {
                group_id: hex(&group_id),
                local_seq,
                state,
            },
            ChatEvent::AttachmentState {
                group_id,
                local_seq,
                state,
                transferred_bytes,
                fail_code,
            } => ChatEventDto::AttachmentState {
                group_id: hex(&group_id),
                local_seq,
                state,
                transferred_bytes,
                fail_code,
            },
            ChatEvent::DirectState {
                group_id,
                local_seq,
                transferred_bytes,
                received_by,
            } => ChatEventDto::DirectState {
                group_id: hex(&group_id),
                local_seq,
                transferred_bytes,
                received_by,
            },
            ChatEvent::AckCount {
                group_id,
                local_seq,
                message_id,
                acks,
            } => ChatEventDto::AckCount {
                group_id: hex(&group_id),
                local_seq,
                message_id: hex(&message_id),
                acks,
            },
            ChatEvent::GapDetected {
                group_id,
                through_sequence,
            } => ChatEventDto::GapDetected {
                group_id: hex(&group_id),
                through_sequence,
            },
            ChatEvent::ConversationUpdated { group_id } => ChatEventDto::ConversationUpdated {
                group_id: hex(&group_id),
            },
            ChatEvent::ContactJoined { group_id } => ChatEventDto::ContactJoined {
                group_id: hex(&group_id),
            },
            ChatEvent::InviteAccepted { group_id, local_seq } => ChatEventDto::InviteAccepted {
                group_id: hex(&group_id),
                local_seq,
            },
            ChatEvent::InviteReceived { sender_device_pk } => ChatEventDto::InviteReceived {
                sender_device_pk: hex(&sender_device_pk),
            },
            ChatEvent::ContactInvited { group_id, .. } => ChatEventDto::ContactInvited {
                group_id: hex(&group_id),
            },
            ChatEvent::GroupCreated { group_id } => ChatEventDto::GroupCreated {
                group_id: hex(&group_id),
            },
            ChatEvent::GroupJoined { group_id } => ChatEventDto::GroupJoined {
                group_id: hex(&group_id),
            },
            ChatEvent::GroupLeft { group_id } => ChatEventDto::GroupLeft {
                group_id: hex(&group_id),
            },
            ChatEvent::GroupUpdated { group_id } => ChatEventDto::GroupUpdated {
                group_id: hex(&group_id),
            },
            ChatEvent::GroupInviteChanged { dm_group_id, target_group_id } => {
                ChatEventDto::GroupInviteChanged {
                    dm_group_id: hex(&dm_group_id),
                    target_group_id: hex(&target_group_id),
                }
            }
            ChatEvent::RemovedFromGroup { group_id, dissolved } => ChatEventDto::RemovedFromGroup {
                group_id: hex(&group_id),
                dissolved,
            },
            ChatEvent::RouteRotated { group_id } => ChatEventDto::RouteRotated {
                group_id: hex(&group_id),
            },
            ChatEvent::RouteRetired { group_id, route_id_old } => ChatEventDto::RouteRetired {
                group_id: hex(&group_id),
                route_id_old: hex(&route_id_old),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_helpers_roundtrip() {
        assert_eq!(hex(&[0x00, 0x0f, 0xff]), "000fff");
        assert_eq!(unhex("000fff").unwrap(), vec![0x00, 0x0f, 0xff]);
        assert!(unhex("zz").is_err());
        assert!(unhex("0f0").is_err()); // odd length
        let id = id32(&"0a".repeat(32)).unwrap();
        assert_eq!(id, [0x0a; 32]);
        assert!(id32(&"0a".repeat(31)).is_err()); // not 32 bytes
    }

    #[test]
    fn chat_event_dto_serializes_tagged_camel_case() {
        let dto = ChatEventDto::GapDetected {
            group_id: hex(&[1; 32]),
            through_sequence: 9,
        };
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["type"], "gap_detected");
        assert_eq!(value["groupId"], hex(&[1; 32]));
        assert_eq!(value["throughSequence"], 9);
        assert!(value.get("through_sequence").is_none());
    }

    /// docs/15 §7.2: the attachment card's DTO, the list's words for the
    /// row, and which states read as expired.
    #[test]
    fn attachment_dto_words_the_state_and_serializes_camel_case() {
        use ocn_client::store::{
            ATTACHMENT_DOWNLOADING, ATTACHMENT_FAILED, ATTACHMENT_READY, ATTACHMENT_REMOTE,
            ATTACHMENT_UPLOADING,
        };
        let view = |state: i32, expired: bool| ocn_chat::AttachmentView {
            name: "résumé v2.pdf".into(),
            mime: "application/pdf".into(),
            plain_size: 300_000,
            kind: ocn_chat::attachment::attachment_kind::FILE,
            state,
            transferred_bytes: 262_144,
            fail_code: 0,
            expires_at_ms: 1_700_000_000_000,
            expired,
            thumb: None,
            thumb_mime: String::new(),
            direct_only: false,
            received_by: 0,
            member_count: 0,
        };
        let dto = AttachmentDto::from(view(ATTACHMENT_UPLOADING, false));
        assert_eq!(dto.state, AttachmentStateDto::Uploading);
        assert_eq!(dto.kind, AttachmentKindDto::File);
        assert_eq!(dto.thumb_mime, None);
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["name"], "résumé v2.pdf");
        assert_eq!(value["plainSize"], 300_000);
        assert_eq!(value["transferredBytes"], 262_144);
        assert_eq!(value["expiresAtMs"], 1_700_000_000_000u64);
        assert_eq!(value["state"], "uploading");
        assert_eq!(value["kind"], "file");
        assert!(value.get("plain_size").is_none());
        assert_eq!(value["directOnly"], false);
        assert_eq!(value["receivedBy"], 0);
        assert_eq!(value["memberCount"], 0);

        assert_eq!(
            attachment_state(ATTACHMENT_REMOTE, false),
            AttachmentStateDto::Remote
        );
        assert_eq!(
            attachment_state(ATTACHMENT_DOWNLOADING, false),
            AttachmentStateDto::Downloading
        );
        assert_eq!(
            attachment_state(ATTACHMENT_READY, false),
            AttachmentStateDto::Ready
        );
        assert_eq!(
            attachment_state(ATTACHMENT_FAILED, false),
            AttachmentStateDto::Failed
        );
        // Past its expiry reads as expired from Remote and Failed only: a
        // row still moving is not "gone", and a file on this device never is.
        assert_eq!(
            attachment_state(ATTACHMENT_REMOTE, true),
            AttachmentStateDto::Expired
        );
        assert_eq!(
            attachment_state(ATTACHMENT_FAILED, true),
            AttachmentStateDto::Expired
        );
        assert_eq!(
            attachment_state(ATTACHMENT_READY, true),
            AttachmentStateDto::Ready
        );
        assert_eq!(
            attachment_state(ATTACHMENT_UPLOADING, true),
            AttachmentStateDto::Uploading
        );
        assert_eq!(
            attachment_state(ATTACHMENT_DOWNLOADING, true),
            AttachmentStateDto::Downloading
        );

        let original = ocn_chat::AttachmentView {
            kind: ocn_chat::attachment::attachment_kind::ORIGINAL,
            thumb: Some(vec![1, 2]),
            thumb_mime: "image/webp".into(),
            ..view(ATTACHMENT_READY, false)
        };
        let dto = AttachmentDto::from(original);
        assert_eq!(
            (dto.kind, dto.state, dto.thumb_mime.as_deref()),
            (
                AttachmentKindDto::Image,
                AttachmentStateDto::Ready,
                Some("image/webp")
            )
        );
        assert_eq!(
            attachment_row_kind(ocn_chat::attachment::attachment_kind::ORIGINAL),
            RowKindDto::PictureFile
        );
        assert_eq!(
            attachment_row_kind(ocn_chat::attachment::attachment_kind::FILE),
            RowKindDto::File
        );
        assert_eq!(serde_json::to_value(RowKindDto::File).unwrap(), "file");
        assert_eq!(
            serde_json::to_value(RowKindDto::PictureFile).unwrap(),
            "picture_file"
        );
    }

    #[test]
    fn an_attachment_state_event_carries_its_progress() {
        let value = serde_json::to_value(ChatEventDto::from(ChatEvent::AttachmentState {
            group_id: [1; 32],
            local_seq: 9,
            state: 3,
            transferred_bytes: 4096,
            fail_code: 0,
        }))
        .unwrap();
        assert_eq!(value["type"], "attachment_state");
        assert_eq!(value["groupId"], hex(&[1; 32]));
        assert_eq!(value["localSeq"], 9);
        assert_eq!(value["state"], 3);
        assert_eq!(value["transferredBytes"], 4096);
        assert_eq!(value["failCode"], 0);
    }

    #[test]
    fn a_direct_state_event_carries_its_progress_and_who_holds_the_file() {
        let value = serde_json::to_value(ChatEventDto::from(ChatEvent::DirectState {
            group_id: [1; 32],
            local_seq: 12,
            transferred_bytes: 5_000_000,
            received_by: 1,
        }))
        .unwrap();
        assert_eq!(value["type"], "direct_state");
        assert_eq!(value["groupId"], hex(&[1; 32]));
        assert_eq!(value["localSeq"], 12);
        assert_eq!(value["transferredBytes"], 5_000_000u64);
        assert_eq!(value["receivedBy"], 1);
        assert_eq!(value.as_object().unwrap().len(), 5, "no other field: {value}");
    }

    #[test]
    fn ack_count_serializes_its_row_and_camel_case() {
        // The panel raises the counter on the row `localSeq` names (2026-12-06).
        let dto = ChatEventDto::AckCount {
            group_id: hex(&[1; 32]),
            local_seq: 9,
            message_id: hex(&[2; 32]),
            acks: 2,
        };
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["type"], "ack_count");
        assert_eq!(value["groupId"], hex(&[1; 32]));
        assert_eq!(value["localSeq"], 9);
        assert_eq!(value["messageId"], hex(&[2; 32]));
        assert_eq!(value["acks"], 2);
        assert!(value.get("local_seq").is_none());
    }

    #[test]
    fn contact_invited_serializes_tagged_camel_case() {
        // The frontend reads `groupId` (ruling: every DTO serializes
        // camelCase) and only refreshes the conversation list on it.
        let dto = ChatEventDto::ContactInvited { group_id: hex(&[3; 32]) };
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["type"], "contact_invited");
        assert_eq!(value["groupId"], hex(&[3; 32]));
        assert!(value.get("group_id").is_none());
    }

    /// V1.2 spec §7.2: the group events the page acts on.
    #[test]
    fn group_events_serialize_tagged_camel_case() {
        let event: ChatEventDto = ChatEvent::GroupCreated { group_id: [1; 32] }.into();
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["type"], "group_created");
        assert_eq!(value["groupId"], hex(&[1; 32]));

        let event: ChatEventDto = ChatEvent::GroupJoined { group_id: [1; 32] }.into();
        assert_eq!(serde_json::to_value(&event).unwrap()["type"], "group_joined");

        let event: ChatEventDto = ChatEvent::GroupLeft { group_id: [1; 32] }.into();
        assert_eq!(serde_json::to_value(&event).unwrap()["type"], "group_left");

        let event: ChatEventDto = ChatEvent::GroupUpdated { group_id: [1; 32] }.into();
        assert_eq!(serde_json::to_value(&event).unwrap()["type"], "group_updated");

        let event: ChatEventDto = ChatEvent::RouteRotated { group_id: [1; 32] }.into();
        assert_eq!(serde_json::to_value(&event).unwrap()["type"], "route_rotated");

        let event: ChatEventDto = ChatEvent::GroupInviteChanged {
            dm_group_id: [1; 32],
            target_group_id: [2; 32],
        }
        .into();
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["type"], "group_invite_changed");
        assert_eq!(value["dmGroupId"], hex(&[1; 32]));
        assert_eq!(value["targetGroupId"], hex(&[2; 32]));

        let event: ChatEventDto =
            ChatEvent::RemovedFromGroup { group_id: [4; 32], dissolved: true }.into();
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["type"], "removed_from_group");
        assert_eq!(value["dissolved"], true);

        let event: ChatEventDto =
            ChatEvent::RouteRetired { group_id: [4; 32], route_id_old: [5; 32] }.into();
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["type"], "route_retired");
        assert_eq!(value["routeIdOld"], hex(&[5; 32]));
    }

    #[test]
    fn add_contact_outcome_serializes_tagged_camel_case() {
        // The frontend reads `groupId`/`userId` (ruling: every DTO
        // serializes camelCase), not the raw `group_id`/`user_id`.
        let invited = AddContactOutcome::Invited { group_id: hex(&[1; 32]) };
        let value = serde_json::to_value(&invited).unwrap();
        assert_eq!(value["kind"], "invited");
        assert_eq!(value["groupId"], hex(&[1; 32]));
        assert!(value.get("group_id").is_none());

        let requested = AddContactOutcome::Requested { user_id: hex(&[2; 32]) };
        let value = serde_json::to_value(&requested).unwrap();
        assert_eq!(value["kind"], "requested");
        assert_eq!(value["userId"], hex(&[2; 32]));
        assert!(value.get("user_id").is_none());
    }

    #[test]
    fn debug_renders_shapes_not_message_bodies() {
        // R12 successor of the removed mnemonic-redaction test (the
        // mnemonic-bearing Command/Reply variants moved to the pre-pump
        // lifecycle layer, which has no Debug impls at all): message
        // bodies must still never render through Debug.
        let rendered = format!(
            "{:?}",
            Command::SendMessage {
                group_id: [1; 32],
                body: b"secret passphrase".to_vec(),
            }
        );
        assert!(rendered.contains("17 bytes"), "{rendered}");
        assert!(!rendered.contains("secret"), "{rendered}");
    }

    #[test]
    fn timeline_dto_serializes_camel_case() {
        let dto = TimelineItemDto {
            local_seq: 1,
            kind: RowKindDto::Chat,
            body: "hi".into(),
            inbound: false,
            state: 0,
            acks: 2,
            created_at_ms: 42,
            sender_user_id: None,
            sender_name: None,
            sender_avatar_updated_at_ms: None,
            group_invite: None,
            system_event: None,
            actor_user_id: None,
            actor_name: None,
            from_name: None,
            new_name: None,
            media: None,
            attachment: None,
        };
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["localSeq"], 1);
        assert_eq!(value["kind"], "chat");
        assert_eq!(value["body"], "hi");
        assert_eq!(value["acks"], 2);
        assert_eq!(value["createdAtMs"], 42);

        // The invite-accepted line (2026-11-29): its own kind, no body.
        let line = TimelineItemDto::from(ocn_chat::TimelineItem {
            local_seq: 2,
            kind: ocn_client::store::CHAT_ROW_KIND_INVITE_ACCEPTED,
            body: Vec::new(),
            inbound: true,
            state: 4,
            acks: 0,
            created_at_ms: 43,
            sender_user_id: None,
            sender_name: None,
            sender_avatar_updated_at_ms: None,
            group_invite: None,
            system: None,
            media: None,
            attachment: None,
        });
        let value = serde_json::to_value(&line).unwrap();
        assert_eq!(value["kind"], "invite_accepted");
        assert_eq!(value["body"], "");
        assert_eq!(value["inbound"], true);

        let event: ChatEventDto =
            ChatEvent::InviteAccepted { group_id: [1; 32], local_seq: 2 }.into();
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["type"], "invite_accepted");
        assert_eq!(value["localSeq"], 2);

        let event: ChatEventDto = ChatEvent::InviteReceived { sender_device_pk: [2; 32] }.into();
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["type"], "invite_received");
        assert_eq!(value["senderDevicePk"], hex(&[2; 32]));
        assert!(value.get("sender_device_pk").is_none());
    }

    /// V1.2 spec §7.1: the group rows of a timeline — the invite card
    /// (kind 2) and the system line (kind 3) — carry what the page words.
    #[test]
    fn group_timeline_rows_serialize_camel_case() {
        use ocn_chat::chat::{GroupInviteView, SystemView};
        let card = TimelineItemDto::from(ocn_chat::TimelineItem {
            local_seq: 3,
            kind: ocn_client::store::CHAT_ROW_KIND_GROUP_INVITE,
            body: Vec::new(),
            inbound: true,
            state: 4,
            acks: 0,
            created_at_ms: 44,
            sender_user_id: Some([9; 32]),
            sender_name: Some("Ada".into()),
            sender_avatar_updated_at_ms: None,
            group_invite: Some(GroupInviteView {
                target_group_id: [5; 32],
                group_name: "Plans".into(),
                inviter_name: "Ada".into(),
                status: ocn_client::store::GROUP_INVITE_PENDING,
            }),
            system: None,
            media: None,
            attachment: None,
        });
        let value = serde_json::to_value(&card).unwrap();
        assert_eq!(value["kind"], "group_invite");
        assert_eq!(value["senderUserId"], hex(&[9; 32]));
        assert_eq!(value["senderName"], "Ada");
        assert_eq!(value["groupInvite"]["targetGroupId"], hex(&[5; 32]));
        assert_eq!(value["groupInvite"]["groupName"], "Plans");
        assert_eq!(value["groupInvite"]["inviterName"], "Ada");
        assert_eq!(value["groupInvite"]["status"], 0);
        assert!(value["systemEvent"].is_null());
        assert!(value["actorUserId"].is_null());

        let line = TimelineItemDto::from(ocn_chat::TimelineItem {
            local_seq: 4,
            kind: ocn_client::store::CHAT_ROW_KIND_SYSTEM,
            body: Vec::new(),
            inbound: true,
            state: 4,
            acks: 0,
            created_at_ms: 45,
            sender_user_id: None,
            sender_name: None,
            sender_avatar_updated_at_ms: None,
            group_invite: None,
            system: Some(SystemView {
                event: u32::from(ocn_chat::chat_payload::SYSTEM_EVENT_JOINED),
                actor_user_id: [7; 32],
                actor_name: "Grace".into(),
                from_name: String::new(),
                new_name: String::new(),
            }),
            media: None,
            attachment: None,
        });
        let value = serde_json::to_value(&line).unwrap();
        assert_eq!(value["kind"], "system");
        assert_eq!(value["systemEvent"], 1);
        assert_eq!(value["actorUserId"], hex(&[7; 32]));
        assert_eq!(value["actorName"], "Grace");
        assert_eq!(value["fromName"], "");
        assert_eq!(value["newName"], "", "empty on a line that is not a rename");
        assert!(value["groupInvite"].is_null());

        // A chat row in a group names its sender and stamps their picture.
        let chat = TimelineItemDto::from(ocn_chat::TimelineItem {
            local_seq: 5,
            kind: ocn_client::store::CHAT_ROW_KIND_CHAT,
            body: b"hi".to_vec(),
            inbound: true,
            state: 4,
            acks: 0,
            created_at_ms: 46,
            sender_user_id: Some([8; 32]),
            sender_name: Some("Bo".into()),
            sender_avatar_updated_at_ms: Some(12),
            group_invite: None,
            system: None,
            media: None,
            attachment: None,
        });
        let value = serde_json::to_value(&chat).unwrap();
        assert_eq!(value["kind"], "chat");
        assert_eq!(value["senderUserId"], hex(&[8; 32]));
        assert_eq!(value["senderAvatarUpdatedAtMs"], 12);
        assert!(value["groupInvite"].is_null());
        assert!(value["systemEvent"].is_null());
    }

    /// Final-review fix 2: a `renamed` system line carries the new name as
    /// its own field; `body` is never the row's protobuf bytes (the UI read
    /// them as the group's new name on a real device).
    #[test]
    fn a_renamed_system_row_carries_the_names_and_never_its_bytes() {
        use ocn_chat::chat::SystemView;
        use ocn_chat::chat_payload::{SystemRowBody, SYSTEM_EVENT_RENAMED};
        use prost::Message as _;
        let row = SystemRowBody {
            event: u32::from(SYSTEM_EVENT_RENAMED),
            actor_user_id: vec![7; 32],
            from_name: "Plans".into(),
            new_name: Some("Trip".into()),
        };
        let dto = TimelineItemDto::from(ocn_chat::TimelineItem {
            local_seq: 6,
            kind: ocn_client::store::CHAT_ROW_KIND_SYSTEM,
            body: row.encode_to_vec(),
            inbound: true,
            state: 4,
            acks: 0,
            created_at_ms: 46,
            sender_user_id: None,
            sender_name: None,
            sender_avatar_updated_at_ms: None,
            group_invite: None,
            system: Some(SystemView {
                event: u32::from(SYSTEM_EVENT_RENAMED),
                actor_user_id: [7; 32],
                actor_name: "Grace".into(),
                from_name: "Plans".into(),
                new_name: "Trip".into(),
            }),
            media: None,
            attachment: None,
        });
        assert_eq!(dto.body, "", "a system row's body is never its bytes");
        assert_eq!(dto.new_name.as_deref(), Some("Trip"));
        assert_eq!(dto.from_name.as_deref(), Some("Plans"));
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["body"], "");
        assert_eq!(value["newName"], "Trip");
        assert_eq!(value["fromName"], "Plans");
    }

    /// V1.2 spec §7.1: the list row's group facts.
    #[test]
    fn conversation_dto_serializes_group_fields() {
        let dto = ConversationDto {
            group_id: "ab".repeat(32),
            kind: "group".into(),
            display_name: Some("Plans".into()),
            remark: None,
            pending_peer: false,
            last_message_preview: None,
            last_message_kind: Some(RowKindDto::System),
            last_message_inbound: None,
            last_message_at_ms: Some(9),
            invite_expires_at_ms: None,
            peer_user_id: None,
            profile_updated_at_ms: None,
            local_avatar_updated_at_ms: None,
            ticket_expired: false,
            hidden: false,
            member_count: 3,
            is_owner: true,
            removed: ocn_client::store::REMOVED_KICKED,
            last_message_sender_name: Some("Grace".into()),
            last_message_system_event: Some(1),
        };
        let json = serde_json::to_value(&dto).unwrap();
        assert_eq!(json["memberCount"], 3);
        assert_eq!(json["isOwner"], true);
        assert_eq!(json["removed"], 1);
        assert_eq!(json["lastMessageKind"], "system");
        assert_eq!(json["lastMessageSenderName"], "Grace");
        assert_eq!(json["lastMessageSystemEvent"], 1);
    }

    #[test]
    fn group_member_and_invite_dtos_serialize_camel_case() {
        let dto = GroupMemberDto {
            user_id: "ab".repeat(32),
            device_pk: "cd".repeat(32),
            leaf_index: 1,
            name: "Ada".into(),
            avatar_updated_at_ms: Some(7),
            is_self: false,
            is_owner: true,
        };
        let json = serde_json::to_value(&dto).unwrap();
        assert_eq!(json["userId"], "ab".repeat(32));
        assert_eq!(json["devicePk"], "cd".repeat(32));
        assert_eq!(json["leafIndex"], 1);
        assert_eq!(json["name"], "Ada");
        assert_eq!(json["avatarUpdatedAtMs"], 7);
        assert_eq!(json["isSelf"], false);
        assert_eq!(json["isOwner"], true);

        let dto = GroupInviteDto {
            target_group_id: "ab".repeat(32),
            group_name: "Plans".into(),
            inviter_name: "Ada".into(),
            status: 1,
        };
        let json = serde_json::to_value(&dto).unwrap();
        assert_eq!(json["targetGroupId"], "ab".repeat(32));
        assert_eq!(json["groupName"], "Plans");
        assert_eq!(json["inviterName"], "Ada");
        assert_eq!(json["status"], 1);
    }

    /// R12: a group's name is profile data; it never renders.
    #[test]
    fn group_commands_render_shapes_never_names() {
        let rendered = format!(
            "{:?}",
            Command::CreateGroup { name: "Plans".into(), member_user_ids: vec![[7; 32]] }
        );
        assert_eq!(rendered, "CreateGroup { name: 5 chars, 1 member ids }");
        assert!(!rendered.contains("Plans"));

        let rendered = format!(
            "{:?}",
            Command::RenameGroup { group_id: [3; 32], name: "Trip".into() }
        );
        assert_eq!(
            rendered,
            format!("RenameGroup {{ group_id: {:?}, name: 4 chars }}", hex(&[3; 32]))
        );
        assert!(!rendered.contains("Trip"));

        let rendered = format!(
            "{:?}",
            Command::InviteToGroup { group_id: [3; 32], member_user_id: [9; 32] }
        );
        assert_eq!(
            rendered,
            format!(
                "InviteToGroup {{ group_id: {:?}, member_user_id: {:?} }}",
                hex(&[3; 32]),
                hex(&[9; 32])
            )
        );

        assert_eq!(
            format!("{:?}", Command::RequestGroupJoin { target_group_id: [3; 32] }),
            format!("RequestGroupJoin {{ target_group_id: {:?} }}", hex(&[3; 32]))
        );
        assert_eq!(
            format!("{:?}", Command::CancelGroupJoin { target_group_id: [3; 32] }),
            format!("CancelGroupJoin {{ target_group_id: {:?} }}", hex(&[3; 32]))
        );
        assert_eq!(
            format!("{:?}", Command::GroupMembers { group_id: [3; 32] }),
            format!("GroupMembers {{ group_id: {:?} }}", hex(&[3; 32]))
        );
        assert_eq!(
            format!("{:?}", Command::KickMember { group_id: [3; 32], member_user_id: [9; 32] }),
            format!(
                "KickMember {{ group_id: {:?}, member_user_id: {:?} }}",
                hex(&[3; 32]),
                hex(&[9; 32])
            )
        );
        assert_eq!(
            format!("{:?}", Command::LeaveGroup { group_id: [3; 32] }),
            format!("LeaveGroup {{ group_id: {:?} }}", hex(&[3; 32]))
        );
        assert_eq!(
            format!("{:?}", Command::DissolveGroup { group_id: [3; 32] }),
            format!("DissolveGroup {{ group_id: {:?} }}", hex(&[3; 32]))
        );
        assert_eq!(
            format!("{:?}", Command::UserPicture { user_id: [9; 32] }),
            format!("UserPicture {{ user_id: {:?} }}", hex(&[9; 32]))
        );
        assert_eq!(
            format!("{:?}", Reply::GroupCreated { group_id: [3; 32] }),
            format!("GroupCreated {{ group_id: {:?} }}", hex(&[3; 32]))
        );
    }

    #[test]
    fn new_commands_render_shapes_never_words() {
        let rendered = format!(
            "{:?}",
            Command::ConfirmBackup {
                check: SpotCheck {
                    pos_a: 4,
                    word_a: "zephyr".into(),
                    pos_b: 17,
                    word_b: "quixotic".into(),
                },
                grant: None,
            }
        );
        assert!(rendered.contains("pos_a: 4") && rendered.contains("pos_b: 17"), "{rendered}");
        assert!(!rendered.contains("zephyr"), "{rendered}");

        // A correct guess is a real word of the phrase: never rendered.
        let reply = Reply::Mnemonic(crate::service::MnemonicDto {
            phrase: "abandon ".repeat(24),
            protected: true,
        });
        assert_eq!(format!("{reply:?}"), "Mnemonic");
    }

    #[test]
    fn session_fingerprint_renders_its_shape_only() {
        let rendered = format!("{:?}", Command::SessionFingerprint { group_id: [1; 32] });
        assert!(rendered.contains("SessionFingerprint") && rendered.contains("0101"), "{rendered}");
        let reply = Reply::SessionFingerprint { fingerprint: "ab".repeat(32) };
        assert_eq!(format!("{reply:?}"), "SessionFingerprint");
    }

    #[test]
    fn spot_check_positions_must_be_two_distinct_words_in_range() {
        let check = |pos_a: u8, pos_b: u8| SpotCheck {
            pos_a,
            pos_b,
            word_a: String::new(),
            word_b: String::new(),
        };
        assert!(check(1, 24).valid());
        assert!(!check(0, 5).valid(), "positions are 1-based");
        assert!(!check(5, 25).valid());
        assert!(!check(9, 9).valid(), "two different positions");
    }

    #[test]
    fn app_state_and_event_payloads_serialize_camel_case() {
        let state = AppStateDto {
            locked: true,
            idle_lock_minutes: 15,
            auth: AuthAvailabilityDto::NoPasscode,
        };
        let value = serde_json::to_value(&state).unwrap();
        assert_eq!(value, serde_json::json!({
            "locked": true, "idleLockMinutes": 15, "auth": "no_passcode"
        }));
        assert_eq!(
            serde_json::to_value(LockedDto { reason: "idle" }).unwrap()["reason"],
            "idle"
        );
        assert_eq!(
            serde_json::to_value(ConcealedDto { cause: "creationDeadline" }).unwrap()["cause"],
            "creationDeadline"
        );
        assert_eq!(
            AuthAvailabilityDto::from(crate::presence::Availability::LockedOut),
            AuthAvailabilityDto::LockedOut
        );
        assert_eq!(
            serde_json::to_value(IdentityDto {
                user_id: "ab".repeat(32),
                backup_confirmed: true,
                nickname: None,
                profile_updated_at_ms: None,
            })
                .unwrap()["backupConfirmed"],
            true
        );
    }

    #[test]
    fn profile_dtos_render_their_fields_and_never_their_bytes() {
        let picture_in: PictureIn = serde_json::from_str(r#"{"mime":"image/jpeg","bytes":[1,2,3]}"#).unwrap();
        assert_eq!(picture_in.bytes, vec![1, 2, 3]);
        let dto = PictureDto { mime: "image/jpeg".into(), bytes: vec![1, 2, 3] };
        assert_eq!(serde_json::to_value(&dto).unwrap()["bytes"], serde_json::json!([1, 2, 3]));

        let rendered = format!(
            "{:?}",
            Command::SetOwnProfile {
                nickname: Some("Ada Lovelace".into()),
                avatar: Some(picture_in.clone()),
            }
        );
        assert!(rendered.contains("SetOwnProfile") && rendered.contains("3 bytes"), "{rendered}");
        assert!(!rendered.contains("Ada") && !rendered.contains("[1"), "{rendered}");
        let rendered = format!(
            "{:?}",
            Command::SetContactAvatar { group_id: [1; 32], avatar: Some(picture_in) }
        );
        assert!(rendered.contains("SetContactAvatar") && !rendered.contains("[1"), "{rendered}");
        let reply = Reply::Picture(Some(PictureDto { mime: "image/webp".into(), bytes: vec![9; 16] }));
        let rendered = format!("{reply:?}");
        assert!(rendered.contains("Picture") && rendered.contains("16 bytes") && !rendered.contains("9,"), "{rendered}");
        assert_eq!(format!("{:?}", Reply::Picture(None)), "Picture(None)");
    }

    #[test]
    fn conversation_and_identity_dtos_carry_the_profile_fields() {
        let dto = ConversationDto {
            group_id: "ab".repeat(32),
            kind: "dm".into(),
            display_name: Some("Ada".into()),
            remark: None,
            pending_peer: false,
            last_message_preview: None,
            last_message_kind: Some(RowKindDto::InviteAccepted),
            last_message_inbound: Some(true),
            last_message_at_ms: None,
            invite_expires_at_ms: None,
            peer_user_id: Some("cd".repeat(32)),
            profile_updated_at_ms: Some(7),
            local_avatar_updated_at_ms: None,
            ticket_expired: false,
            hidden: true,
            member_count: 0,
            is_owner: false,
            removed: 0,
            last_message_sender_name: None,
            last_message_system_event: None,
        };
        let json = serde_json::to_value(&dto).unwrap();
        assert_eq!(json["displayName"], "Ada");
        assert_eq!(json["lastMessageKind"], "invite_accepted");
        assert_eq!(json["lastMessageInbound"], true);
        assert_eq!(json["remark"], serde_json::Value::Null);
        assert_eq!(json["peerUserId"], "cd".repeat(32));
        assert_eq!(json["profileUpdatedAtMs"], 7);
        assert_eq!(json["localAvatarUpdatedAtMs"], serde_json::Value::Null);
        assert_eq!(json["hidden"], true);
        assert_eq!(json["memberCount"], 0);
        assert_eq!(json["isOwner"], false);
        assert_eq!(json["removed"], 0);
        assert_eq!(json["lastMessageSenderName"], serde_json::Value::Null);
        assert_eq!(json["lastMessageSystemEvent"], serde_json::Value::Null);

        let identity = IdentityDto {
            user_id: "ab".repeat(32),
            backup_confirmed: true,
            nickname: Some("Ada".into()),
            profile_updated_at_ms: Some(7),
        };
        let json = serde_json::to_value(&identity).unwrap();
        assert_eq!(json["backupConfirmed"], true);
        assert_eq!(json["nickname"], "Ada");
        assert_eq!(json["profileUpdatedAtMs"], 7);
    }

    #[test]
    fn history_dtos_render_camel_case() {
        let dto = ChatStorageDto {
            entries: vec![ChatStorageEntryDto {
                group_id: "ab".repeat(32),
                messages: 12,
                bytes: 4200,
            }],
            chat_bytes: 4200,
            db_bytes: Some(38_100_000),
        };
        let json = serde_json::to_value(&dto).unwrap();
        assert_eq!(json["entries"][0]["groupId"], "ab".repeat(32));
        assert_eq!(json["entries"][0]["messages"], 12);
        assert_eq!(json["entries"][0]["bytes"], 4200);
        assert_eq!(json["chatBytes"], 4200);
        assert_eq!(json["dbBytes"], 38_100_000);

        let json = serde_json::to_value(&ChatStorageDto { db_bytes: None, ..dto }).unwrap();
        assert_eq!(json["dbBytes"], serde_json::Value::Null, "no file: null, not 0");

        let json = serde_json::to_value(&HistoryClearedDto {
            conversations: 2,
            messages: 25,
            bytes: 2500,
        })
        .unwrap();
        assert_eq!(json["conversations"], 2);
        assert_eq!(json["messages"], 25);
        assert_eq!(json["bytes"], 2500);
    }

    #[test]
    fn history_commands_render_shapes_never_words() {
        let rendered = format!("{:?}", Command::ClearHistory { group_ids: vec![[1u8; 32]] });
        assert_eq!(rendered, "ClearHistory { 1 group ids }");
        let rendered = format!("{:?}", Command::DeleteConversations { group_ids: vec![[1u8; 32], [2u8; 32]] });
        assert_eq!(rendered, "DeleteConversations { 2 group ids }");
        let rendered = format!("{:?}", Command::DeleteContact { group_id: [1u8; 32] });
        assert!(
            rendered.starts_with("DeleteContact { group_id: \"0101") && rendered.ends_with("0101\" }"),
            "{rendered}"
        );
        let rendered = format!("{:?}", Command::ShowConversation { group_id: [1u8; 32] });
        assert!(
            rendered.starts_with("ShowConversation { group_id: \"0101")
                && rendered.ends_with("0101\" }"),
            "{rendered}"
        );
        assert_eq!(format!("{:?}", Command::ChatStorage), "ChatStorage");

        let reply = Reply::HistoryCleared { conversations: 2, messages: 25, bytes: 2500 };
        assert_eq!(format!("{reply:?}"), "HistoryCleared { conversations: 2, messages: 25, bytes: 2500 }");
        let reply = Reply::ConversationsDeleted { conversations: 1, messages: 0, bytes: 0 };
        assert_eq!(format!("{reply:?}"), "ConversationsDeleted { conversations: 1, messages: 0, bytes: 0 }");
        let reply = Reply::ChatStorage(ChatStorageDto { entries: vec![], chat_bytes: 0, db_bytes: None });
        assert_eq!(
            format!("{reply:?}"),
            "ChatStorage(ChatStorageDto { entries: [], chat_bytes: 0, db_bytes: None })"
        );

        // A card scan has two outcomes (2026-11-29 §7.1): an invite out, or
        // an application out. Shapes only.
        assert_eq!(
            format!("{:?}", Reply::AddContact {
                outcome: AddContactOutcome::Requested { user_id: "ab".repeat(32) },
            }),
            "AddContact(Requested { user_id: 32 bytes })"
        );
        assert_eq!(
            format!("{:?}", Reply::AddContact {
                outcome: AddContactOutcome::Invited { group_id: "ab".repeat(32) },
            }),
            "AddContact(Invited { group_id: 32 bytes })"
        );

        // The card's tier and the outgoing applications (2026-11-29 §9):
        // shapes only — the tier is a word, the ids are lengths.
        assert_eq!(format!("{:?}", Command::MyQr { validity: CardValidityDto::Long }), "MyQr { validity: Long }");
        assert!(
            format!("{:?}", Command::CancelContactRequest { target_device_pk: [3u8; 32] })
                .starts_with("CancelContactRequest { target_device_pk: \"0303")
        );
        assert_eq!(format!("{:?}", Reply::ContactRequestCancelled), "ContactRequestCancelled");
        let outgoing = Reply::ContactRequests(vec![ContactRequestOutDto {
            target_device_pk: "ab".repeat(32),
            target_user_id: "cd".repeat(32),
            short_id: "cdcdcdcd".into(),
            nickname: Some("Ada".into()),
            created_at_ms: 7,
        }]);
        assert_eq!(format!("{outgoing:?}"), "ContactRequests([ContactRequestOutDto { target_device_pk: 32 bytes, target_user_id: 32 bytes, short_id: \"cdcdcdcd\", nickname: Some(\"Ada\"), created_at_ms: 7 }])");
    }

    #[test]
    fn card_tier_and_contact_request_dtos_serialize_camel_case() {
        // The tier travels as a lowercase word; the outgoing-application
        // row and the QR's expiry are camelCase on the wire (ruling:
        // every DTO serializes camelCase).
        let value = serde_json::to_value(CardValidityDto::Short).unwrap();
        assert_eq!(value, "short");
        let value = serde_json::to_value(CardValidityDto::Long).unwrap();
        assert_eq!(value, "long");

        let dto = ContactRequestOutDto {
            target_device_pk: hex(&[1; 32]),
            target_user_id: hex(&[2; 32]),
            short_id: "02020202".into(),
            nickname: Some("Ada".into()),
            created_at_ms: 7,
        };
        let value = serde_json::to_value(&dto).unwrap();
        assert_eq!(value["targetDevicePk"], hex(&[1; 32]));
        assert_eq!(value["targetUserId"], hex(&[2; 32]));
        assert_eq!(value["shortId"], "02020202");
        assert_eq!(value["createdAtMs"], 7);
        assert!(value.get("target_device_pk").is_none());

        let qr = QrMatrixDto { version: 1, size: 21, cells: vec![], expires_at_ms: 9, card_hex: hex(&[3; 32]) };
        let value = serde_json::to_value(&qr).unwrap();
        assert_eq!(value["expiresAtMs"], 9);
        assert!(value.get("expires_at_ms").is_none());

        let value = serde_json::to_value(&InviteRequestDto {
            kind: "request",
            sender_device_pk: hex(&[4; 32]),
            short_id: "04040404".into(),
            inviter_user_id: Some(hex(&[5; 32])),
            nickname: None,
            greeting: Some("hi".into()),
            created_at_ms: 7,
            status: "pending",
        })
        .unwrap();
        assert_eq!(value["kind"], "request");
        assert_eq!(value["greeting"], "hi");
    }

    #[test]
    fn debug_prints_media_shapes_not_bytes() {
        let bytes = vec![0xAB; 4096];
        let command = format!(
            "{:?}",
            Command::SendMedia {
                group_id: [4u8; 32],
                media: ocn_chat::ChatMedia {
                    kind: 1,
                    mime: "image/jpeg".into(),
                    data: bytes.clone(),
                    width: Some(64),
                    height: Some(64),
                    duration_ms: None,
                },
            }
        );
        assert!(command.contains("4096 bytes"), "{command}");
        assert!(!command.contains("171"), "{command}");
        let add = format!(
            "{:?}",
            Command::StickerAdd {
                mime: "image/webp".into(),
                width: 8,
                height: 8,
                bytes: bytes.clone(),
            }
        );
        assert!(add.contains("4096 bytes"), "{add}");
        assert!(!add.contains("171"), "{add}");
        let reply = format!("{:?}", Reply::Media(Some(bytes)));
        assert!(reply.contains("4096 bytes"), "{reply}");
        assert!(!reply.contains("171"), "{reply}");
    }

    #[test]
    fn media_meta_serializes_camel_case_with_a_word_kind() {
        let item = TimelineItemDto {
            local_seq: 1,
            kind: RowKindDto::Chat,
            body: String::new(),
            inbound: true,
            state: 4,
            acks: 0,
            created_at_ms: 1,
            sender_user_id: None,
            sender_name: None,
            sender_avatar_updated_at_ms: None,
            group_invite: None,
            system_event: None,
            actor_user_id: None,
            actor_name: None,
            from_name: None,
            new_name: None,
            media: Some(MediaMetaDto {
                kind: MediaKindDto::Voice,
                mime: "audio/mp4".into(),
                width: None,
                height: None,
                duration_ms: Some(1_500),
            }),
            attachment: None,
        };
        let json = serde_json::to_string(&item).unwrap();
        assert!(json.contains(r#""kind":"voice""#), "{json}");
        assert!(json.contains(r#""durationMs":1500"#), "{json}");
        assert_eq!(serde_json::to_string(&RowKindDto::Sticker).unwrap(), r#""sticker""#);
        assert_eq!(serde_json::to_string(&RowKindDto::Image).unwrap(), r#""image""#);
    }
}
