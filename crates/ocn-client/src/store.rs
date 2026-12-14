use std::path::{Path, PathBuf};

use rusqlite::{params, params_from_iter, Connection, OptionalExtension};

#[derive(Debug, thiserror::Error)]
pub enum ClientStoreError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("invalid identifier")]
    InvalidIdentifier,
    #[error("sync failed with protocol code {0}")]
    SyncFailed(u32),
    #[error("injected crash failpoint: {0}")]
    InjectedFailure(&'static str),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorRecord {
    pub relay_id: Vec<u8>,
    pub route_id: Vec<u8>,
    pub sync_id: Vec<u8>,
    pub high_watermark: u64,
    pub scan_sequence: u64,
    pub sync_complete: bool,
    pub cache_gap: bool,
    pub gap_through_sequence: Option<u64>,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupRecord {
    pub message_id: Vec<u8>,
    pub route_id: Vec<u8>,
    pub first_relay_id: Vec<u8>,
    pub processed_at_ms: u64,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusinessMessageRecord {
    pub message_id: Vec<u8>,
    pub route_id: Vec<u8>,
    pub envelope_bytes: Vec<u8>,
    pub created_at_ms: u64,
    pub stored_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEventRecord {
    pub event_id: Option<u64>,
    pub message_id: Vec<u8>,
    pub event_type: i32,
    pub payload: Vec<u8>,
    pub created_at_ms: u64,
    pub published_at_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncPageMessage {
    pub message_id: Vec<u8>,
    pub route_id: Vec<u8>,
    pub relay_id: Vec<u8>,
    pub envelope_bytes: Vec<u8>,
    pub created_at_ms: u64,
    pub stored_at_ms: u64,
    pub dedup_expires_at_ms: u64,
    pub event_type: i32,
    pub event_payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ApplyPageResult {
    pub inserted_messages: u32,
    pub duplicate_messages: u32,
    pub queued_events: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyFailpoint {
    BeforeMessageWrite,
    BeforeCursorWrite,
    BeforeCommit,
}

/// Chat-domain conversation row (spec M5.1 §5). `kind` is "dm" or "group";
/// `pending_peer` marks a QR-created DM until the peer's first activity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatConversationRow {
    pub group_id: [u8; 32],
    pub kind: String,
    pub display_name: Option<String>,
    pub note: Option<String>,
    pub pending_peer: bool,
    pub created_at_ms: u64,
    /// The other user of a DM (V1.1-B spec §5.2); None for a group.
    pub peer_user_id: Option<[u8; 32]>,
    /// The picture this user chose for the contact (spec §5.2); None = none.
    pub local_avatar: Option<Vec<u8>>,
    pub local_avatar_mime: Option<String>,
    /// When the local picture last changed; the frontend's cache stamp.
    pub local_avatar_updated_at_ms: Option<u64>,
    /// Off the chats list (spec 2026-11-28 §3.2): the history is gone and
    /// the contact stays; an inbound Chat or "Send a Message" clears it.
    pub hidden: bool,
}

/// What a clear took (spec 2026-11-28 §4): rows and body bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ChatClearStats {
    pub messages: u64,
    pub bytes: u64,
}

/// One conversation's share of the chats list on disk (spec §3.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChatUsage {
    pub group_id: [u8; 32],
    pub messages: u64,
    pub bytes: u64,
}

/// A conversation with its peer's profile, as the list reads them in one
/// query (V1.1-B spec §6): no MLS snapshot per row.
#[derive(Debug, Clone, PartialEq)]
pub struct ChatConversationDetail {
    pub conversation: ChatConversationRow,
    /// None for a group, a row without `peer_user_id`, or a peer with no profile.
    pub profile: Option<ChatProfileRow>,
}

/// One user's synced nickname and picture (V1.1-B spec §5.1). The own
/// profile is the row under the own user id. `updated_at_ms = 0` marks a
/// nickname learned from an identity card (spec P17).
#[derive(Debug, Clone, PartialEq)]
pub struct ChatProfileRow {
    pub user_id: [u8; 32],
    /// Cleaned; empty = none set.
    pub nickname: String,
    pub avatar: Option<Vec<u8>>,
    /// `image/jpeg` or `image/webp`; None with `avatar`.
    pub avatar_mime: Option<String>,
    pub updated_at_ms: u64,
    pub received_at_ms: u64,
}

/// One not-yet-accepted contact invite this side sent (spec M5.2 §2.5):
/// the sealed MLS welcome pack is kept so a resend can REBUILD the
/// envelope (fresh created_at_ms -> new message_id; identical bytes
/// never re-push). Deleted when the conversation's pending_peer clears.
#[derive(Debug, Clone, PartialEq)]
pub struct ChatPendingInviteRow {
    pub group_id: [u8; 32],
    pub invite_route_id: [u8; 32],
    pub peer_user_id: [u8; 32],
    pub mls_payload: Vec<u8>,
    pub invite_ticket: Vec<u8>,
    pub created_at_ms: u64,
    /// The inviter's identity card as it rode the Welcome (spec
    /// 2026-11-29 §3): a resend copies it. Empty on rows written before.
    pub sender_card: Vec<u8>,
}

/// What a `chat_outbound` row is: a chat message.
pub const CHAT_ROW_KIND_CHAT: u8 = 0;
/// What a `chat_outbound` row is: the "invite accepted" notice (2026-11-29).
/// Sent by the side that processed the Welcome, the moment it joins; the
/// inviting side's conversation is established by it. Empty body: the UI
/// words the line in the reader's language.
pub const CHAT_ROW_KIND_INVITE_ACCEPTED: u8 = 1;
/// What a `chat_outbound` row is: a group invitation card in a DM (V1.2
/// spec §3.2). Body: prost `GroupInviteRowBody` (ocn-chat).
pub const CHAT_ROW_KIND_GROUP_INVITE: u8 = 2;
/// What a `chat_outbound` row is: a local system line in a group (created /
/// joined / left / removed / renamed / dissolved). Body: prost
/// `SystemRowBody`; the UI words the line in the reader's language.
pub const CHAT_ROW_KIND_SYSTEM: u8 = 3;

/// What a `chat_group_invites.status` is (V1.2 spec §3.2): the card waits
/// for the user's decision.
pub const GROUP_INVITE_PENDING: u8 = 0;
/// … the user asked to join; the owner has not answered.
pub const GROUP_INVITE_REQUESTED: u8 = 1;
/// … the Welcome arrived; the group is on the list.
pub const GROUP_INVITE_JOINED: u8 = 2;
/// … the user declined or cancelled.
pub const GROUP_INVITE_DECLINED: u8 = 3;
/// … seven days of unanswered requests (spec §4.4).
pub const GROUP_INVITE_UNRESPONSIVE: u8 = 4;

/// A group invitation this user received over a DM (V1.2 spec §3.2): one
/// row per target group, however many times the owner invites again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatGroupInviteRow {
    pub target_group_id: [u8; 32],
    /// The DM the card landed in; the join request goes back over it.
    pub dm_group_id: [u8; 32],
    /// The MLS-authenticated sender of the card (spec §0.3 S3).
    pub inviter_user_id: [u8; 32],
    /// Cleaned; empty falls back to the group's short id in the UI.
    pub group_name: String,
    /// `GROUP_INVITE_*` above.
    pub status: u8,
    /// When the latest join request went out (the 60 s resend cadence).
    pub requested_at_ms: u64,
    pub key_package_hash: Option<[u8; 32]>,
    /// The KeyPackage TLS bytes the request carries (plan ruling R9).
    pub key_package: Vec<u8>,
    pub received_at_ms: u64,
}

/// A join request this owner answered with a Welcome (V1.2 spec §3.2):
/// what a rolled-back add needs to resend the Welcome (spec §5.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatGroupRequestRow {
    pub key_package_hash: [u8; 32],
    pub group_id: [u8; 32],
    pub requester_user_id: [u8; 32],
    pub dm_group_id: [u8; 32],
    pub handled_at_ms: u64,
    /// The Welcome bytes as they were sent (plan ruling R20): a rollback
    /// resend hands the same packet back to the group.
    pub welcome_pack: Vec<u8>,
}

/// What `chat_conversations.removed` is (V1.2 spec §0.3 S2): a live member.
pub const REMOVED_NO: u8 = 0;
/// … removed from the group by the owner.
pub const REMOVED_KICKED: u8 = 1;
/// … the owner dissolved the group.
pub const REMOVED_DISSOLVED: u8 = 2;
/// … this side proposed to leave (R27) and is waiting for the owner's
/// covering commit.
pub const REMOVED_LEAVING: u8 = 3;

/// What a `chat_invite_requests.status` is: waiting for the user.
pub const CHAT_INVITE_PENDING: u8 = 0;
/// What a `chat_invite_requests.status` is: accepted, the group joined.
pub const CHAT_INVITE_ACCEPTED: u8 = 1;
/// What a `chat_invite_requests.status` is: declined here, silently.
pub const CHAT_INVITE_DECLINED: u8 = 2;

/// What a `chat_invite_requests` row is (2026-11-29): a Welcome from a
/// card with a KeyPackage, or a ContactRequest from a new-format card.
pub const CHAT_REQUEST_KIND_WELCOME: u8 = 0;
pub const CHAT_REQUEST_KIND_CONTACT: u8 = 1;

/// A Welcome that reached our invite route and waits for a decision (spec
/// 2026-11-29 §4): one row per inviter device, identified by the hash of
/// its `mls_payload` so a resend is recognised.
#[derive(Debug, Clone)]
pub struct ChatInviteRequestRow {
    pub sender_device_pk: [u8; 32],
    /// SHA-256 of the Welcome's `mls_payload`.
    pub payload_hash: [u8; 32],
    /// The whole `MessageEnvelope` while pending; empty once decided.
    pub envelope: Vec<u8>,
    /// The card's user id; all zero when the Welcome carried no valid card.
    pub inviter_user_id: [u8; 32],
    pub nickname: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub status: u8,
    /// `CHAT_REQUEST_KIND_WELCOME` or `CHAT_REQUEST_KIND_CONTACT`.
    pub kind: u8,
    /// The applicant's KeyPackage TLS bytes (kind Contact); empty once decided.
    pub key_package: Vec<u8>,
    /// When the request was decided; 0 while pending.
    pub decided_at_ms: u64,
    /// The words the applicant attached (kind Contact); none for a Welcome
    /// or an application without one.
    pub greeting: Option<String>,
}

/// A friend application this device sent and nobody answered yet (spec
/// 2026-11-29 §7.1). A row exists only while pending: accept, cancel and
/// the 72h expiry all delete it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatContactRequestOutRow {
    pub target_device_pk: [u8; 32],
    pub target_user_id: [u8; 32],
    pub nickname: Option<String>,
    /// The target's card as scanned.
    pub card_bytes: Vec<u8>,
    /// Our KeyPackage for the Welcome: TLS bytes, what the request carried.
    pub key_package: Vec<u8>,
    /// SHA-256 of `key_package`: what `discard_key_package` names.
    pub key_package_hash: [u8; 32],
    pub created_at_ms: u64,
    /// The words sent with the application, kept for the resends.
    pub greeting: Option<String>,
}

/// Chat-domain outbound message row (spec M5.1 §5). `state` is the R-state
/// constant from ocn-chat::state (0=R0 1=R1 2=R2 4=R4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatOutboundRow {
    pub local_seq: u64,
    pub group_id: [u8; 32],
    pub message_id: [u8; 32],
    pub body: Vec<u8>,
    pub state: u8,
    /// Direction record: None = own outbound send, Some(pk) = inbound row
    /// persisted at delivery with the peer's device key.
    pub sender_device_pk: Option<Vec<u8>>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    /// The sealed envelope of an own send (encoded MessageEnvelope), for
    /// sending it again; None on rows written before it was kept, and on
    /// inbound rows.
    pub envelope: Option<Vec<u8>>,
    /// 0 = a chat message, 1 = the "invite accepted" notice (an empty
    /// body the UI words itself); `CHAT_ROW_KIND_*` above.
    pub kind: u8,
}

/// One inline media's bytes, beside its (empty-bodied) message row (V1.3
/// spec §6). `width` / `height` / `duration_ms` are 0 where the kind has
/// no such fact; `ocn_chat::media` turns 0 back into `None`.
#[derive(Clone, PartialEq, Eq)]
pub struct ChatMediaRow {
    pub kind: i32,
    pub mime: String,
    pub width: u32,
    pub height: u32,
    pub duration_ms: u32,
    pub bytes: Vec<u8>,
}

/// The bytes are user content: Debug prints their length.
impl std::fmt::Debug for ChatMediaRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatMediaRow")
            .field("kind", &self.kind)
            .field("mime", &self.mime)
            .field("width", &self.width)
            .field("height", &self.height)
            .field("duration_ms", &self.duration_ms)
            .field("bytes", &format_args!("{} bytes", self.bytes.len()))
            .finish()
    }
}

/// A window of a conversation's rows, for the timeline's pages: the rows
/// with `local_seq >= from_seq` and `local_seq < before_seq`, at most
/// `limit` of the newest. `ChatRowWindow::all()` is every row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChatRowWindow {
    pub from_seq: Option<u64>,
    pub before_seq: Option<u64>,
    pub limit: Option<u32>,
}

impl ChatRowWindow {
    pub const fn all() -> Self {
        ChatRowWindow { from_seq: None, before_seq: None, limit: None }
    }

    /// One page: the newest `limit` rows older than `before_seq` (every
    /// row for None); a limit of zero still answers one row.
    pub const fn page(before_seq: Option<u64>, limit: u32) -> Self {
        ChatRowWindow { from_seq: None, before_seq, limit: Some(limit) }
    }

    /// The same window narrowed to the rows a page holds: `from_seq` is
    /// its oldest row, so the facts read beside it cover no more.
    pub fn from_row(&self, local_seq: u64) -> Self {
        ChatRowWindow { from_seq: Some(local_seq), before_seq: self.before_seq, limit: None }
    }

    /// The window's WHERE terms (empty for `all()`) on the given column,
    /// numbered from `first`, with their values.
    fn filter(&self, first: usize, column: &str) -> (String, Vec<rusqlite::types::Value>) {
        let mut terms = Vec::new();
        let mut values = Vec::new();
        let mut n = first;
        for (op, bound) in [(">=", self.from_seq), ("<", self.before_seq)] {
            if let Some(bound) = bound {
                terms.push(format!("{column} {op} ?{n}"));
                values.push(rusqlite::types::Value::from(bound as i64));
                n += 1;
            }
        }
        let sql = if terms.is_empty() { String::new() } else { format!(" AND {}", terms.join(" AND ")) };
        (sql, values)
    }
}

/// A media row's facts without the bytes: what the timeline reads in one
/// query per page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatMediaMeta {
    pub local_seq: u64,
    pub kind: i32,
    pub mime: String,
    pub width: u32,
    pub height: u32,
    pub duration_ms: u32,
}

/// `chat_attachments.transfer_state` (docs/15 §6.2). Whether an
/// attachment has expired is computed from its `expires_at_ms`, never
/// stored here.
pub const ATTACHMENT_UPLOADING: i32 = 0;
pub const ATTACHMENT_REMOTE: i32 = 1;
pub const ATTACHMENT_DOWNLOADING: i32 = 2;
pub const ATTACHMENT_READY: i32 = 3;
pub const ATTACHMENT_FAILED: i32 = 4;

/// One attachment beside its message row (docs/15 §6.2). `meta` is the
/// encoded `AttachmentMeta` the message carries — `ocn_chat` decodes it,
/// the store never looks inside.
#[derive(Clone, PartialEq, Eq)]
pub struct ChatAttachmentRow {
    pub local_seq: u64,
    /// 64 lowercase hex characters: the name of the file on disk.
    pub file_id: String,
    pub plain_size: u64,
    pub meta: Vec<u8>,
    pub transfer_state: i32,
    pub transferred_bytes: u64,
    pub fail_code: i32,
    pub updated_at_ms: u64,
}

/// `meta` holds the file's decryption key: Debug prints its length.
impl std::fmt::Debug for ChatAttachmentRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatAttachmentRow")
            .field("local_seq", &self.local_seq)
            .field("file_id", &self.file_id)
            .field("plain_size", &self.plain_size)
            .field("meta_len", &self.meta.len())
            .field("transfer_state", &self.transfer_state)
            .field("transferred_bytes", &self.transferred_bytes)
            .field("fail_code", &self.fail_code)
            .field("updated_at_ms", &self.updated_at_ms)
            .finish()
    }
}

/// An attachment's row facts for the timeline, the meta bytes included:
/// one read brings a page's worth, thumbs too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatAttachmentMeta {
    pub local_seq: u64,
    pub meta: Vec<u8>,
    pub transfer_state: i32,
    pub transferred_bytes: u64,
    pub fail_code: i32,
}

/// One entry of the sticker library, without the bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatStickerMeta {
    pub sticker_id: i64,
    pub sha256: [u8; 32],
    pub mime: String,
    pub width: u32,
    pub height: u32,
    pub added_at_ms: u64,
}

/// One sticker's bytes.
#[derive(Clone, PartialEq, Eq)]
pub struct ChatStickerRow {
    pub sticker_id: i64,
    pub mime: String,
    pub width: u32,
    pub height: u32,
    pub bytes: Vec<u8>,
}

impl std::fmt::Debug for ChatStickerRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatStickerRow")
            .field("sticker_id", &self.sticker_id)
            .field("mime", &self.mime)
            .field("width", &self.width)
            .field("height", &self.height)
            .field("bytes", &format_args!("{} bytes", self.bytes.len()))
            .finish()
    }
}

/// Relay preference row for the M5.3 relay panel (label/blocked only;
/// rtt comes from probes, never persisted).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayPrefRow {
    pub peer_id: [u8; 32],
    pub label: Option<String>,
    pub blocked: bool,
    pub added_at_ms: u64,
}

/// Read one `chat_outbound` row, in the column order the store selects.
fn chat_outbound_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatOutboundRow> {
    Ok(ChatOutboundRow {
        local_seq: row.get::<_, i64>(0)? as u64,
        group_id: row.get(1)?,
        message_id: row.get(2)?,
        body: row.get(3)?,
        state: row.get::<_, i64>(4)? as u8,
        sender_device_pk: row.get(5)?,
        created_at_ms: row.get::<_, i64>(6)? as u64,
        updated_at_ms: row.get::<_, i64>(7)? as u64,
        envelope: row.get(8)?,
        kind: row.get::<_, i64>(9)? as u8,
    })
}

fn media_row_of(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatMediaRow> {
    Ok(ChatMediaRow {
        kind: row.get::<_, i64>(0)? as i32,
        mime: row.get(1)?,
        width: row.get::<_, i64>(2)? as u32,
        height: row.get::<_, i64>(3)? as u32,
        duration_ms: row.get::<_, i64>(4)? as u32,
        bytes: row.get(5)?,
    })
}

fn sticker_row_of(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatStickerRow> {
    Ok(ChatStickerRow {
        sticker_id: row.get(0)?,
        mime: row.get(1)?,
        width: row.get::<_, i64>(2)? as u32,
        height: row.get::<_, i64>(3)? as u32,
        bytes: row.get(4)?,
    })
}

/// The `chat_media` columns of one row, in `media_row_of`'s order.
const MEDIA_SELECT: &str = "SELECT kind, mime, width, height, duration_ms, bytes FROM chat_media";

/// Insert the media half of a message inside its row's transaction: the
/// row and its bytes are written together or not at all.
fn insert_media(conn: &Connection, local_seq: u64, media: &ChatMediaRow) -> Result<(), ClientStoreError> {
    conn.execute(
        "INSERT INTO chat_media (local_seq, kind, mime, width, height, duration_ms, bytes)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            local_seq as i64,
            media.kind as i64,
            media.mime,
            media.width as i64,
            media.height as i64,
            media.duration_ms as i64,
            media.bytes,
        ],
    )?;
    Ok(())
}

/// Every `chat_attachments` column, in `attachment_row_of`'s order; the
/// reads below add only their WHERE / ORDER BY.
pub(crate) const ATTACHMENT_SELECT: &str = "SELECT local_seq, file_id, plain_size, meta, transfer_state, transferred_bytes, fail_code, updated_at_ms FROM chat_attachments";

/// Own rows whose upload is still in flight are not sends in flight
/// (docs/15 §6.3): no resend scan, no stale sweep, no retry entry.
const NOT_UPLOADING_SQL: &str = "local_seq NOT IN (SELECT local_seq FROM chat_attachments WHERE transfer_state = 0)";

/// A file id names a file on disk (docs/15 §6.2): exactly 64 lowercase
/// hex characters, so it can never hold a path separator.
fn validate_file_id(file_id: &str) -> Result<(), ClientStoreError> {
    let sound = file_id.len() == 64 && file_id.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'));
    if sound {
        Ok(())
    } else {
        Err(ClientStoreError::InvalidIdentifier)
    }
}

pub(crate) fn attachment_row_of(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatAttachmentRow> {
    Ok(ChatAttachmentRow {
        local_seq: row.get::<_, i64>(0)? as u64,
        file_id: row.get(1)?,
        plain_size: row.get::<_, i64>(2)? as u64,
        meta: row.get(3)?,
        transfer_state: row.get::<_, i64>(4)? as i32,
        transferred_bytes: row.get::<_, i64>(5)? as u64,
        fail_code: row.get::<_, i64>(6)? as i32,
        updated_at_ms: row.get::<_, i64>(7)? as u64,
    })
}

/// Insert the attachment half of a message inside its row's transaction,
/// the way `insert_media` does.
fn insert_attachment(
    conn: &Connection,
    local_seq: u64,
    file_id: &str,
    meta: &[u8],
    plain_size: u64,
    transfer_state: i32,
    now_ms: u64,
) -> Result<(), ClientStoreError> {
    conn.execute(
        "INSERT INTO chat_attachments
            (local_seq, file_id, meta, plain_size, transfer_state, transferred_bytes, fail_code, updated_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, 0, 0, ?6)",
        params![local_seq as i64, file_id, meta, plain_size as i64, transfer_state, now_ms as i64],
    )?;
    Ok(())
}

/// Every column, in the order `map_invite_request` reads them; the two
/// reads below add only their WHERE / ORDER BY.
const REQUEST_SELECT_PREFIX: &str =
    "SELECT sender_device_pk, payload_hash, envelope, inviter_user_id, nickname,
            created_at_ms, updated_at_ms, status, kind, key_package, decided_at_ms, greeting
     FROM chat_invite_requests";

fn map_invite_request(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatInviteRequestRow> {
    Ok(ChatInviteRequestRow {
        sender_device_pk: row.get(0)?,
        payload_hash: row.get(1)?,
        envelope: row.get(2)?,
        inviter_user_id: row.get(3)?,
        nickname: row.get(4)?,
        created_at_ms: row.get::<_, i64>(5)? as u64,
        updated_at_ms: row.get::<_, i64>(6)? as u64,
        status: row.get(7)?,
        kind: row.get(8)?,
        key_package: row.get(9)?,
        decided_at_ms: row.get::<_, i64>(10)? as u64,
        greeting: row.get(11)?,
    })
}

fn map_contact_request_out(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatContactRequestOutRow> {
    Ok(ChatContactRequestOutRow {
        target_device_pk: row.get(0)?,
        target_user_id: row.get(1)?,
        nickname: row.get(2)?,
        card_bytes: row.get(3)?,
        key_package: row.get(4)?,
        key_package_hash: row.get(5)?,
        created_at_ms: row.get::<_, i64>(6)? as u64,
        greeting: row.get(7)?,
    })
}

pub struct ClientStore {
    conn: Connection,
}

impl ClientStore {
    pub fn open(path: &Path) -> Result<Self, ClientStoreError> {
        let conn = Connection::open(path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
        }
        Self::init(&conn)?;
        Ok(Self { conn })
    }

    pub fn open_in_memory() -> Result<Self, ClientStoreError> {
        let conn = Connection::open_in_memory()?;
        Self::init(&conn)?;
        Ok(Self { conn })
    }

    fn init(conn: &Connection) -> Result<(), ClientStoreError> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS sync_cursors (
                relay_id BLOB NOT NULL,
                route_id BLOB NOT NULL,
                sync_id BLOB NOT NULL,
                high_watermark INTEGER NOT NULL,
                scan_sequence INTEGER NOT NULL,
                sync_complete INTEGER NOT NULL,
                cache_gap INTEGER NOT NULL,
                gap_through_sequence INTEGER,
                updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY(relay_id, route_id)
            );
            CREATE TABLE IF NOT EXISTS message_dedup (
                message_id BLOB PRIMARY KEY,
                route_id BLOB NOT NULL,
                first_relay_id BLOB NOT NULL,
                processed_at_ms INTEGER NOT NULL,
                expires_at_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS business_messages (
                message_id BLOB PRIMARY KEY,
                route_id BLOB NOT NULL,
                envelope_bytes BLOB NOT NULL,
                created_at_ms INTEGER NOT NULL,
                stored_at_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS event_outbox (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id BLOB NOT NULL,
                event_type INTEGER NOT NULL,
                payload BLOB NOT NULL,
                created_at_ms INTEGER NOT NULL,
                published_at_ms INTEGER,
                UNIQUE(message_id, event_type)
            );
            CREATE INDEX IF NOT EXISTS idx_outbox_pending
                ON event_outbox(published_at_ms, event_id);
            CREATE TABLE IF NOT EXISTS mls_conversations (
                group_id BLOB PRIMARY KEY,
                route_id BLOB NOT NULL,
                group_route_key BLOB NOT NULL,
                current_epoch INTEGER NOT NULL,
                applied_commit_id BLOB,
                status TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                route_id_old BLOB NOT NULL DEFAULT x'',
                route_ticket_new BLOB,
                transition_deadline_ms INTEGER NOT NULL DEFAULT 0,
                last_ticket BLOB,
                pending_commit_envelope BLOB,
                pending_route_key BLOB,
                pending_rotation_deadline_ms INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS mls_snapshots (
                group_id BLOB NOT NULL,
                epoch INTEGER NOT NULL,
                snapshot BLOB NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY (group_id, epoch)
            );
            CREATE TABLE IF NOT EXISTS mls_key_packages (
                key_package_hash BLOB PRIMARY KEY,
                storage_snapshot BLOB NOT NULL,
                created_at_ms INTEGER NOT NULL
            );
            -- Welcome-pack init secrets of pre-generated KeyPackages
            -- (2026-11-29): what MlsService kept only in memory, so a
            -- pending application survives a restart. The init private
            -- key is already inside mls_key_packages.storage_snapshot;
            -- this adds no at-rest exposure. Same lifetime as that row.
            CREATE TABLE IF NOT EXISTS mls_key_package_secrets (
                key_package_hash BLOB PRIMARY KEY,
                init_sk BLOB NOT NULL
            );
            CREATE TABLE IF NOT EXISTS mls_pending_commits (
                group_id BLOB NOT NULL,
                message_id BLOB NOT NULL,
                epoch INTEGER NOT NULL,
                relay_sequence INTEGER NOT NULL,
                envelope BLOB NOT NULL,
                created_at_ms INTEGER NOT NULL,
                PRIMARY KEY (group_id, message_id)
            );
            CREATE TABLE IF NOT EXISTS mls_pending_decryption (
                group_id BLOB NOT NULL,
                message_id BLOB NOT NULL,
                epoch INTEGER NOT NULL,
                relay_sequence INTEGER NOT NULL,
                envelope BLOB NOT NULL,
                created_at_ms INTEGER NOT NULL,
                PRIMARY KEY (group_id, message_id)
            );
            CREATE INDEX IF NOT EXISTS idx_mls_pending_commits_group_epoch
                ON mls_pending_commits(group_id, epoch, relay_sequence);
            CREATE INDEX IF NOT EXISTS idx_mls_pending_decryption_group_epoch
                ON mls_pending_decryption(group_id, epoch, relay_sequence);
            CREATE TABLE IF NOT EXISTS chat_conversations (
                group_id BLOB PRIMARY KEY,
                kind TEXT NOT NULL,
                display_name TEXT,
                note TEXT,
                pending_peer INTEGER NOT NULL DEFAULT 0,
                created_at_ms INTEGER NOT NULL,
                hidden INTEGER NOT NULL DEFAULT 0,
                group_meta_updated_at_ms INTEGER NOT NULL DEFAULT 0,
                removed INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS chat_profiles (
                user_id BLOB PRIMARY KEY,
                nickname TEXT NOT NULL,
                avatar BLOB,
                avatar_mime TEXT,
                updated_at_ms INTEGER NOT NULL,
                received_at_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS chat_outbound (
                local_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                group_id BLOB NOT NULL,
                message_id BLOB NOT NULL,
                body BLOB NOT NULL,
                state INTEGER NOT NULL,
                -- NULL = own outbound send; non-NULL = inbound row persisted
                -- at delivery, recording the peer's device key (direction).
                sender_device_pk BLOB,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_chat_outbound_group
                ON chat_outbound(group_id, local_seq);
            CREATE TABLE IF NOT EXISTS chat_acks (
                message_id BLOB NOT NULL,
                member_device_pk BLOB NOT NULL,
                PRIMARY KEY (message_id, member_device_pk)
            );
            CREATE TABLE IF NOT EXISTS relay_prefs (
                peer_id BLOB PRIMARY KEY,
                label TEXT,
                blocked INTEGER NOT NULL DEFAULT 0,
                added_at_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS chat_pending_invites (
                group_id BLOB PRIMARY KEY,
                invite_route_id BLOB NOT NULL,
                peer_user_id BLOB NOT NULL,
                mls_payload BLOB NOT NULL,
                invite_ticket BLOB NOT NULL DEFAULT x'',
                created_at_ms INTEGER NOT NULL,
                sender_card BLOB NOT NULL DEFAULT x''
            );
            -- Conversations whose ticket every relay refused as invalid or
            -- expired (per run of sends, until a ticket is installed).
            CREATE TABLE IF NOT EXISTS chat_ticket_refused (
                group_id BLOB PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS chat_invite_requests (
                sender_device_pk BLOB PRIMARY KEY,
                payload_hash BLOB NOT NULL,
                envelope BLOB NOT NULL DEFAULT x'',
                inviter_user_id BLOB NOT NULL,
                nickname TEXT,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                status INTEGER NOT NULL DEFAULT 0,
                greeting TEXT
            );
            -- Contacts deleted on this device (2026-11-29): what they send
            -- on the old chats is dropped until a new invite is accepted.
            CREATE TABLE IF NOT EXISTS chat_deleted_contacts (
                user_id BLOB PRIMARY KEY,
                deleted_at_ms INTEGER NOT NULL
            );
            -- Cards this device invited with (2026-11-29). A card's
            -- KeyPackage is single-use on the holder's side, so a card whose
            -- invite was accepted is refused; the rows age out after three
            -- days so the table does not grow with every contact ever added.
            CREATE TABLE IF NOT EXISTS chat_used_cards (
                kp_hash BLOB PRIMARY KEY,
                group_id BLOB NOT NULL,
                spent INTEGER NOT NULL DEFAULT 0,
                used_at_ms INTEGER NOT NULL
            );
            -- Friend applications this device sent and nobody has answered
            -- yet (2026-11-29). A row exists only while pending: accept,
            -- cancel and the 72h expiry all delete it.
            CREATE TABLE IF NOT EXISTS chat_contact_requests_out (
                target_device_pk BLOB PRIMARY KEY,
                target_user_id BLOB NOT NULL,
                nickname TEXT,
                card_bytes BLOB NOT NULL,
                key_package BLOB NOT NULL,
                key_package_hash BLOB NOT NULL,
                created_at_ms INTEGER NOT NULL,
                greeting TEXT
            );
            -- Group invitation cards this user received over a DM (V1.2
            -- spec §3.2): one row per target group, the latest invitation
            -- wins.
            CREATE TABLE IF NOT EXISTS chat_group_invites (
                target_group_id BLOB PRIMARY KEY,
                dm_group_id BLOB NOT NULL,
                inviter_user_id BLOB NOT NULL,
                group_name TEXT NOT NULL DEFAULT '',
                status INTEGER NOT NULL DEFAULT 0,
                requested_at_ms INTEGER NOT NULL DEFAULT 0,
                key_package_hash BLOB,
                received_at_ms INTEGER NOT NULL
            );
            -- Join requests this device answered with a Welcome (V1.2
            -- spec §3.2): what a rolled-back add needs to resend it.
            CREATE TABLE IF NOT EXISTS chat_group_requests (
                key_package_hash BLOB PRIMARY KEY,
                group_id BLOB NOT NULL,
                requester_user_id BLOB NOT NULL,
                dm_group_id BLOB NOT NULL,
                handled_at_ms INTEGER NOT NULL,
                welcome_pack BLOB NOT NULL DEFAULT x''
            );
            -- Inline media beside its message row (V1.3 spec §6): the
            -- row is an empty-bodied kind 0 row; the bytes live here and
            -- go with the row.
            CREATE TABLE IF NOT EXISTS chat_media (
                local_seq INTEGER PRIMARY KEY REFERENCES chat_outbound(local_seq) ON DELETE CASCADE,
                kind INTEGER NOT NULL,
                mime TEXT NOT NULL,
                width INTEGER NOT NULL DEFAULT 0,
                height INTEGER NOT NULL DEFAULT 0,
                duration_ms INTEGER NOT NULL DEFAULT 0,
                bytes BLOB NOT NULL
            );
            -- A file beside its message row (docs/15 §6.2): the message
            -- is an empty-bodied kind 0 row; the file lives on disk under
            -- file_id in the attachments directory and goes with the row.
            -- Whether it has expired is computed from its meta, never stored.
            CREATE TABLE IF NOT EXISTS chat_attachments (
                local_seq INTEGER PRIMARY KEY REFERENCES chat_outbound(local_seq) ON DELETE CASCADE,
                file_id TEXT NOT NULL,
                meta BLOB NOT NULL,
                plain_size INTEGER NOT NULL DEFAULT 0,
                transfer_state INTEGER NOT NULL,
                transferred_bytes INTEGER NOT NULL DEFAULT 0,
                fail_code INTEGER NOT NULL DEFAULT 0,
                updated_at_ms INTEGER NOT NULL
            );
            -- Who finished receiving a file this device sent over the LAN
            -- direct transfer: what the sender's N-of-M received counts.
            -- The row goes with the message row it hangs off.
            CREATE TABLE IF NOT EXISTS chat_attachment_receivers (
                local_seq INTEGER NOT NULL REFERENCES chat_outbound(local_seq) ON DELETE CASCADE,
                device_pk BLOB NOT NULL,
                received_at_ms INTEGER NOT NULL,
                PRIMARY KEY (local_seq, device_pk)
            );
            -- The user's collected custom stickers: a library, not chat
            -- history (counted in the database size, not a conversation's).
            CREATE TABLE IF NOT EXISTS chat_stickers (
                sticker_id INTEGER PRIMARY KEY AUTOINCREMENT,
                sha256 BLOB NOT NULL UNIQUE,
                mime TEXT NOT NULL,
                width INTEGER NOT NULL,
                height INTEGER NOT NULL,
                bytes BLOB NOT NULL,
                added_at_ms INTEGER NOT NULL
            );
            ",
        )?;
        // 4.4 transition columns on pre-existing databases (CREATE TABLE
        // above only covers fresh ones).
        ensure_column(conn, "chat_pending_invites", "invite_ticket", "BLOB NOT NULL DEFAULT x''")?;
        ensure_column(conn, "chat_pending_invites", "sender_card", "BLOB NOT NULL DEFAULT x''")?;
        ensure_column(conn, "chat_outbound", "sender_device_pk", "BLOB")?;
        // The sealed envelope of an own send, for sending it again.
        ensure_column(conn, "chat_outbound", "envelope", "BLOB")?;
        ensure_column(conn, "mls_conversations", "route_id_old", "BLOB NOT NULL DEFAULT x''")?;
        ensure_column(conn, "mls_conversations", "route_ticket_new", "BLOB")?;
        ensure_column(
            conn,
            "mls_conversations",
            "transition_deadline_ms",
            "INTEGER NOT NULL DEFAULT 0",
        )?;
        ensure_column(conn, "mls_conversations", "last_ticket", "BLOB")?;
        // V1.1-B profile sync columns (spec §5.3).
        ensure_column(conn, "chat_conversations", "peer_user_id", "BLOB")?;
        ensure_column(conn, "chat_conversations", "local_avatar", "BLOB")?;
        // The greeting of a friend application (2026-12-01), on both sides.
        ensure_column(conn, "chat_invite_requests", "greeting", "TEXT")?;
        ensure_column(conn, "chat_contact_requests_out", "greeting", "TEXT")?;
        ensure_column(conn, "chat_conversations", "local_avatar_mime", "TEXT")?;
        ensure_column(conn, "chat_conversations", "local_avatar_updated_at_ms", "INTEGER")?;
        // Chats-list flag (spec 2026-11-28 §4).
        ensure_column(conn, "chat_conversations", "hidden", "INTEGER NOT NULL DEFAULT 0")?;
        // What a chat_outbound row is (2026-11-29): 0 = a chat message,
        // 1 = the "invite accepted" notice. Its body is empty on the wire
        // and in the row; the UI writes the line in the reader's language.
        ensure_column(conn, "chat_outbound", "kind", "INTEGER NOT NULL DEFAULT 0")?;
        // 2026-11-29: what kind of request a row is, the applicant's
        // KeyPackage, and when it was decided.
        ensure_column(conn, "chat_invite_requests", "kind", "INTEGER NOT NULL DEFAULT 0")?;
        ensure_column(conn, "chat_invite_requests", "key_package", "BLOB NOT NULL DEFAULT x''")?;
        ensure_column(conn, "chat_invite_requests", "decided_at_ms", "INTEGER NOT NULL DEFAULT 0")?;
        // V1.2 group chat (spec §3.2). The MLS user id of an inbound row's
        // sender (NULL = own send or a row from before).
        ensure_column(conn, "chat_outbound", "sender_user_id", "BLOB")?;
        // Group name stamp and the removed flag live beside the row, but
        // only the dedicated setters write them (plan ruling R1).
        ensure_column(
            conn,
            "chat_conversations",
            "group_meta_updated_at_ms",
            "INTEGER NOT NULL DEFAULT 0",
        )?;
        ensure_column(conn, "chat_conversations", "removed", "INTEGER NOT NULL DEFAULT 0")?;
        // The owner's dissolve waits for its removal commit to be taken
        // before the MLS state goes (final-review fix 3).
        ensure_column(conn, "chat_conversations", "dissolve_pending", "INTEGER NOT NULL DEFAULT 0")?;
        // The KeyPackage bytes a join request carries (plan ruling R9).
        ensure_column(conn, "chat_group_invites", "key_package", "BLOB NOT NULL DEFAULT x''")?;
        // The latest own commit not yet taken by a relay, and the rotation
        // in flight (plan ruling R2: `upsert_conversation_on` never names
        // these, so every flush keeps them).
        ensure_column(conn, "mls_conversations", "pending_commit_envelope", "BLOB")?;
        ensure_column(conn, "mls_conversations", "pending_route_key", "BLOB")?;
        ensure_column(
            conn,
            "mls_conversations",
            "pending_rotation_deadline_ms",
            "INTEGER NOT NULL DEFAULT 0",
        )?;
        Ok(())
    }

    /// Borrowed access to the underlying connection (spec M5.1, a' accessor
    /// surface). Used by the chat layer for chat-table reads. Callers must
    /// not change pragmas or schema here. The pragma sites on the live
    /// store are `ClientStore::compact` and ocn-chat's backup pre-export
    /// checkpoint (`backup.rs`'s `checkpoint`); the backup module's other
    /// pragmas run on a private copy, never the live one.
    pub fn with_conn<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, ClientStoreError>,
    ) -> Result<T, ClientStoreError> {
        f(&self.conn)
    }

    fn validate_ids(ids: &[&[u8]]) -> Result<(), ClientStoreError> {
        if ids.iter().any(|id| id.is_empty()) {
            return Err(ClientStoreError::InvalidIdentifier);
        }
        Ok(())
    }

    pub fn get_cursor(&self, relay_id: &[u8], route_id: &[u8]) -> Result<Option<CursorRecord>, ClientStoreError> {
        Self::validate_ids(&[relay_id, route_id])?;
        Ok(self.conn.query_row(
            "SELECT relay_id, route_id, sync_id, high_watermark, scan_sequence,
                    sync_complete, cache_gap, gap_through_sequence, updated_at_ms
             FROM sync_cursors WHERE relay_id = ?1 AND route_id = ?2",
            params![relay_id, route_id],
            |row| Ok(CursorRecord {
                relay_id: row.get(0)?, route_id: row.get(1)?, sync_id: row.get(2)?,
                high_watermark: row.get(3)?, scan_sequence: row.get(4)?,
                sync_complete: row.get::<_, i64>(5)? != 0,
                cache_gap: row.get::<_, i64>(6)? != 0,
                gap_through_sequence: row.get(7)?, updated_at_ms: row.get(8)?,
            }),
        ).optional()?)
    }

    pub fn upsert_cursor(&mut self, cursor: &CursorRecord) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&cursor.relay_id, &cursor.route_id, &cursor.sync_id])?;
        self.conn.execute(
            "INSERT INTO sync_cursors
                (relay_id, route_id, sync_id, high_watermark, scan_sequence, sync_complete,
                 cache_gap, gap_through_sequence, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(relay_id, route_id) DO UPDATE SET
                sync_id=excluded.sync_id, high_watermark=excluded.high_watermark,
                scan_sequence=excluded.scan_sequence, sync_complete=excluded.sync_complete,
                cache_gap=excluded.cache_gap, gap_through_sequence=excluded.gap_through_sequence,
                updated_at_ms=excluded.updated_at_ms",
            params![cursor.relay_id, cursor.route_id, cursor.sync_id, cursor.high_watermark,
                cursor.scan_sequence, cursor.sync_complete as i64, cursor.cache_gap as i64,
                cursor.gap_through_sequence, cursor.updated_at_ms],
        )?;
        Ok(())
    }

    pub fn insert_dedup(&mut self, record: &DedupRecord) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&record.message_id, &record.route_id, &record.first_relay_id])?;
        Ok(self.conn.execute(
            "INSERT OR IGNORE INTO message_dedup
                (message_id, route_id, first_relay_id, processed_at_ms, expires_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![record.message_id, record.route_id, record.first_relay_id,
                record.processed_at_ms, record.expires_at_ms],
        )? == 1)
    }

    /// Remove a dedup row — the service layer un-burns the id of an
    /// envelope whose processing failed so relay re-push can retry it.
    /// Returns whether a row was removed.
    pub fn delete_dedup(&mut self, message_id: &[u8]) -> Result<bool, ClientStoreError> {
        let id = message_id.to_vec();
        Self::validate_ids(&[&id])?;
        Ok(self
            .conn
            .execute("DELETE FROM message_dedup WHERE message_id = ?1", params![message_id])?
            > 0)
    }

    pub fn insert_business_message(&mut self, record: &BusinessMessageRecord) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&record.message_id, &record.route_id])?;
        Ok(self.conn.execute(
            "INSERT OR IGNORE INTO business_messages
                (message_id, route_id, envelope_bytes, created_at_ms, stored_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![record.message_id, record.route_id, record.envelope_bytes,
                record.created_at_ms, record.stored_at_ms],
        )? == 1)
    }

    pub fn enqueue_event(&mut self, event: &OutboxEventRecord) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&event.message_id])?;
        Ok(self.conn.execute(
            "INSERT OR IGNORE INTO event_outbox
                (message_id, event_type, payload, created_at_ms, published_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![event.message_id, event.event_type, event.payload,
                event.created_at_ms, event.published_at_ms],
        )? == 1)
    }

    pub fn apply_sync_page(
        &mut self,
        cursor: &CursorRecord,
        messages: &[SyncPageMessage],
    ) -> Result<ApplyPageResult, ClientStoreError> {
        self.apply_sync_page_with_failpoint(cursor, messages, None)
    }

    pub fn apply_sync_page_with_failpoint(
        &mut self,
        cursor: &CursorRecord,
        messages: &[SyncPageMessage],
        failpoint: Option<ApplyFailpoint>,
    ) -> Result<ApplyPageResult, ClientStoreError> {
        Self::validate_ids(&[&cursor.relay_id, &cursor.route_id, &cursor.sync_id])?;
        for message in messages {
            Self::validate_ids(&[&message.message_id, &message.route_id, &message.relay_id])?;
            if message.route_id != cursor.route_id {
                return Err(ClientStoreError::InvalidIdentifier);
            }
        }

        if matches!(failpoint, Some(ApplyFailpoint::BeforeMessageWrite)) {
            return Err(ClientStoreError::InjectedFailure("before-message-write"));
        }
        let tx = self.conn.transaction()?;
        let mut result = ApplyPageResult::default();
        for message in messages {
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO message_dedup
                    (message_id, route_id, first_relay_id, processed_at_ms, expires_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![message.message_id, message.route_id, message.relay_id,
                    message.stored_at_ms, message.dedup_expires_at_ms],
            )? == 1;
            if !inserted {
                result.duplicate_messages += 1;
                continue;
            }
            result.inserted_messages += 1;
            tx.execute(
                "INSERT OR IGNORE INTO business_messages
                    (message_id, route_id, envelope_bytes, created_at_ms, stored_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![message.message_id, message.route_id, message.envelope_bytes,
                    message.created_at_ms, message.stored_at_ms],
            )?;
            result.queued_events += tx.execute(
                "INSERT OR IGNORE INTO event_outbox
                    (message_id, event_type, payload, created_at_ms, published_at_ms)
                 VALUES (?1, ?2, ?3, ?4, NULL)",
                params![message.message_id, message.event_type, message.event_payload, message.stored_at_ms],
            )? as u32;
        }

        if matches!(failpoint, Some(ApplyFailpoint::BeforeCursorWrite)) {
            return Err(ClientStoreError::InjectedFailure("before-cursor-write"));
        }
        tx.execute(
            "INSERT INTO sync_cursors
                (relay_id, route_id, sync_id, high_watermark, scan_sequence, sync_complete,
                 cache_gap, gap_through_sequence, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(relay_id, route_id) DO UPDATE SET
                sync_id=excluded.sync_id, high_watermark=excluded.high_watermark,
                scan_sequence=excluded.scan_sequence, sync_complete=excluded.sync_complete,
                cache_gap=excluded.cache_gap, gap_through_sequence=excluded.gap_through_sequence,
                updated_at_ms=excluded.updated_at_ms",
            params![cursor.relay_id, cursor.route_id, cursor.sync_id, cursor.high_watermark,
                cursor.scan_sequence, cursor.sync_complete as i64, cursor.cache_gap as i64,
                cursor.gap_through_sequence, cursor.updated_at_ms],
        )?;
        if matches!(failpoint, Some(ApplyFailpoint::BeforeCommit)) {
            return Err(ClientStoreError::InjectedFailure("before-commit"));
        }
        tx.commit()?;
        Ok(result)
    }

    pub fn mls_upsert_conversation(
        &mut self,
        record: &MlsConversationRecord,
    ) -> Result<(), ClientStoreError> {
        Self::upsert_conversation_on(&self.conn, record)
    }

    fn upsert_conversation_on(
        conn: &Connection,
        record: &MlsConversationRecord,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&record.group_id, &record.route_id, &record.group_route_key])?;
        let status = match record.status {
            MlsConversationStatus::Active => "active",
            MlsConversationStatus::Inactive => "inactive",
        };
        conn.execute(
            "INSERT INTO mls_conversations
                (group_id, route_id, group_route_key, current_epoch, applied_commit_id, status, created_at_ms,
                 route_id_old, route_ticket_new, transition_deadline_ms, last_ticket)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(group_id) DO UPDATE SET
                route_id=excluded.route_id, group_route_key=excluded.group_route_key,
                current_epoch=excluded.current_epoch,
                applied_commit_id=COALESCE(excluded.applied_commit_id, mls_conversations.applied_commit_id),
                status=excluded.status,
                route_id_old=excluded.route_id_old, route_ticket_new=excluded.route_ticket_new,
                transition_deadline_ms=excluded.transition_deadline_ms,
                last_ticket=COALESCE(excluded.last_ticket, mls_conversations.last_ticket)",
            params![
                record.group_id, record.route_id, record.group_route_key,
                record.current_epoch as i64, record.applied_commit_id, status, record.created_at_ms as i64,
                record.route_id_old, record.route_ticket_new,
                record.transition_deadline_ms as i64, record.last_ticket
            ],
        )?;
        Ok(())
    }

    pub fn mls_get_conversation(
        &self,
        group_id: &[u8],
    ) -> Result<Option<MlsConversationRecord>, ClientStoreError> {
        Self::validate_ids(&[group_id])?;
        self.conn
            .query_row(
                "SELECT group_id, route_id, group_route_key, current_epoch, applied_commit_id, status, created_at_ms,
                        route_id_old, route_ticket_new, transition_deadline_ms, last_ticket
                 FROM mls_conversations WHERE group_id = ?1",
                params![group_id],
                |row| {
                    Ok(MlsConversationRecord {
                        group_id: row.get(0)?,
                        route_id: row.get(1)?,
                        group_route_key: row.get(2)?,
                        current_epoch: row.get::<_, i64>(3)? as u64,
                        applied_commit_id: row.get(4)?,
                        status: match row.get::<_, String>(5)?.as_str() {
                            "active" => MlsConversationStatus::Active,
                            _ => MlsConversationStatus::Inactive,
                        },
                        created_at_ms: row.get::<_, i64>(6)? as u64,
                        route_id_old: row.get(7)?,
                        route_ticket_new: row.get(8)?,
                        transition_deadline_ms: row.get::<_, i64>(9)? as u64,
                        last_ticket: row.get(10)?,
                    })
                },
            )
            .optional()
            .map_err(ClientStoreError::from)
    }

    /// Count of business rows for a message id — a read-side companion to
    /// `insert_business_message` for callers proving atomic flushes.
    pub fn count_business_messages(&self, message_id: &[u8]) -> Result<i64, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT COUNT(*) FROM business_messages WHERE message_id = ?1",
        )?;
        Ok(stmt.query_row(params![message_id], |row| row.get(0))?)
    }

    /// Persist the live-route admission ticket on its own (no snapshot
    /// flush) — the cheap write the receive hot path uses every time an
    /// inbound envelope refreshes the cached ticket.
    pub fn mls_set_last_ticket(
        &self,
        group_id: &[u8],
        ticket_bytes: &[u8],
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[group_id, ticket_bytes])?;
        self.conn.execute(
            "UPDATE mls_conversations SET last_ticket = ?2 WHERE group_id = ?1",
            params![group_id, ticket_bytes],
        )?;
        Ok(())
    }

    /// Flip the status column alone (V1.2 plan ruling R7): the snapshot
    /// flush always writes `active`, so the self-removed path sets
    /// `inactive` after it, and a rollback sets it back.
    pub fn mls_set_status(
        &self,
        group_id: [u8; 32],
        status: MlsConversationStatus,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let status = match status {
            MlsConversationStatus::Active => "active",
            MlsConversationStatus::Inactive => "inactive",
        };
        self.conn.execute(
            "UPDATE mls_conversations SET status = ?2 WHERE group_id = ?1",
            params![group_id.as_slice(), status],
        )?;
        Ok(())
    }

    /// Forget a group's MLS state for good (leave / dissolve / a removed
    /// conversation deleted, spec §5.5 / §6.5): the row, every snapshot
    /// and both buffers. False when the row was already gone.
    pub fn mls_delete_conversation(&mut self, group_id: [u8; 32]) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let tx = self.conn.transaction()?;
        let gone = tx.execute(
            "DELETE FROM mls_conversations WHERE group_id = ?1",
            params![group_id.as_slice()],
        )?;
        for table in ["mls_snapshots", "mls_pending_commits", "mls_pending_decryption"] {
            tx.execute(&format!("DELETE FROM {table} WHERE group_id = ?1"), params![group_id.as_slice()])?;
        }
        tx.commit()?;
        Ok(gone > 0)
    }

    /// The rotation in flight (V1.2 spec §3.2, plan ruling R2): the new
    /// route key and its switch deadline. `None` clears only the key;
    /// the deadline is written as given either way.
    pub fn mls_set_pending_route(
        &self,
        group_id: [u8; 32],
        route_key: Option<&[u8; 32]>,
        deadline_ms: u64,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn.execute(
            "UPDATE mls_conversations
             SET pending_route_key = ?2, pending_rotation_deadline_ms = ?3
             WHERE group_id = ?1",
            params![group_id.as_slice(), route_key.map(|k| k.to_vec()), deadline_ms as i64],
        )?;
        Ok(())
    }

    /// What `mls_set_pending_route` last wrote; `None` when no key is set.
    #[allow(clippy::type_complexity)]
    pub fn mls_pending_route(
        &self,
        group_id: [u8; 32],
    ) -> Result<Option<([u8; 32], u64)>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let row: Option<(Option<Vec<u8>>, i64)> = self
            .conn
            .query_row(
                "SELECT pending_route_key, pending_rotation_deadline_ms
                 FROM mls_conversations WHERE group_id = ?1",
                params![group_id.as_slice()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(ClientStoreError::from)?;
        Ok(row.and_then(|(key, deadline)| {
            let key: [u8; 32] = key?.try_into().ok()?;
            Some((key, deadline as u64))
        }))
    }

    /// Keep (or clear) the latest own commit envelope a relay has not
    /// taken yet (V1.2 spec §3.2): encoded `MessageEnvelope` bytes.
    pub fn mls_set_pending_commit_envelope(
        &self,
        group_id: [u8; 32],
        envelope: Option<&[u8]>,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn.execute(
            "UPDATE mls_conversations SET pending_commit_envelope = ?2 WHERE group_id = ?1",
            params![group_id.as_slice(), envelope],
        )?;
        Ok(())
    }

    pub fn mls_pending_commit_envelope(
        &self,
        group_id: [u8; 32],
    ) -> Result<Option<Vec<u8>>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        // A NULL column and a missing row both read as `None`.
        let row: Option<Option<Vec<u8>>> = self
            .conn
            .query_row(
                "SELECT pending_commit_envelope FROM mls_conversations WHERE group_id = ?1",
                params![group_id.as_slice()],
                |row| row.get::<_, Option<Vec<u8>>>(0),
            )
            .optional()
            .map_err(ClientStoreError::from)?;
        Ok(row.flatten())
    }

    /// Every group with a commit still waiting for a relay (the resend
    /// tick reads this after a restart).
    pub fn mls_list_pending_commit_groups(&self) -> Result<Vec<[u8; 32]>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT group_id FROM mls_conversations
             WHERE pending_commit_envelope IS NOT NULL AND status = 'active'",
        )?;
        let rows = stmt
            .query_map([], |row| row.get::<_, Vec<u8>>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows.into_iter().filter_map(|g| g.try_into().ok()).collect())
    }

    /// Every conversation row, unordered — restart reload enumeration.
    pub fn mls_list_conversations(&self) -> Result<Vec<MlsConversationRecord>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT group_id, route_id, group_route_key, current_epoch, applied_commit_id, status, created_at_ms,
                    route_id_old, route_ticket_new, transition_deadline_ms, last_ticket
             FROM mls_conversations",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(MlsConversationRecord {
                    group_id: row.get(0)?,
                    route_id: row.get(1)?,
                    group_route_key: row.get(2)?,
                    current_epoch: row.get::<_, i64>(3)? as u64,
                    applied_commit_id: row.get(4)?,
                    status: match row.get::<_, String>(5)?.as_str() {
                        "active" => MlsConversationStatus::Active,
                        _ => MlsConversationStatus::Inactive,
                    },
                    created_at_ms: row.get::<_, i64>(6)? as u64,
                    route_id_old: row.get(7)?,
                    route_ticket_new: row.get(8)?,
                    transition_deadline_ms: row.get::<_, i64>(9)? as u64,
                    last_ticket: row.get(10)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn mls_put_key_package(
        &mut self,
        key_package_hash: &[u8],
        storage_snapshot: &[u8],
        created_at_ms: u64,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[key_package_hash])?;
        self.conn.execute(
            "INSERT OR REPLACE INTO mls_key_packages
                (key_package_hash, storage_snapshot, created_at_ms)
             VALUES (?1, ?2, ?3)",
            params![key_package_hash, storage_snapshot, created_at_ms as i64],
        )?;
        Ok(())
    }

    /// Read a pre-join KeyPackage snapshot without consuming it. The join
    /// path validates a Welcome against the snapshot before it takes the
    /// row, so a rejected Welcome leaves the package usable.
    pub fn mls_get_key_package(
        &self,
        key_package_hash: &[u8],
    ) -> Result<Option<Vec<u8>>, ClientStoreError> {
        Self::validate_ids(&[key_package_hash])?;
        self.conn
            .query_row(
                "SELECT storage_snapshot FROM mls_key_packages WHERE key_package_hash = ?1",
                params![key_package_hash],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()
            .map_err(ClientStoreError::from)
    }

    /// Consume a pre-join KeyPackage snapshot. Single-shot and atomic: the
    /// row is deleted in the same RETURNING statement that reads it, so a
    /// used init key can never be handed out twice, not even across a
    /// crash between read and delete.
    pub fn mls_take_key_package(
        &mut self,
        key_package_hash: &[u8],
    ) -> Result<Option<Vec<u8>>, ClientStoreError> {
        Self::validate_ids(&[key_package_hash])?;
        let tx = self.conn.unchecked_transaction()?;
        // The secret goes with the package, whatever happens next.
        tx.execute(
            "DELETE FROM mls_key_package_secrets WHERE key_package_hash = ?1",
            params![key_package_hash],
        )?;
        let taken = tx
            .query_row(
                "DELETE FROM mls_key_packages WHERE key_package_hash = ?1 RETURNING storage_snapshot",
                params![key_package_hash],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?;
        tx.commit()?;
        Ok(taken)
    }

    /// Keep the init secret of a pre-generated KeyPackage (spec 2026-11-29
    /// §6): what opens a Welcome sealed to that package after a restart.
    pub fn mls_put_key_package_secret(
        &self,
        key_package_hash: &[u8],
        init_sk: &[u8],
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[key_package_hash])?;
        self.conn.execute(
            "INSERT OR REPLACE INTO mls_key_package_secrets (key_package_hash, init_sk)
             VALUES (?1, ?2)",
            params![key_package_hash, init_sk],
        )?;
        Ok(())
    }

    /// Drop a package's secret on its own (a discarded package, §7.7).
    pub fn mls_delete_key_package_secret(
        &self,
        key_package_hash: &[u8],
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[key_package_hash])?;
        self.conn.execute(
            "DELETE FROM mls_key_package_secrets WHERE key_package_hash = ?1",
            params![key_package_hash],
        )?;
        Ok(())
    }

    /// Every stored secret, by hash: the order a reload installs them in.
    pub fn mls_list_key_package_secrets(
        &self,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT key_package_hash, init_sk FROM mls_key_package_secrets ORDER BY key_package_hash",
        )?;
        let rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Same-epoch refresh (spec §2.4): upsert the current epoch row in
    /// place. Never prunes — the previous epoch row is the rollback point.
    pub fn mls_store_epoch_snapshot(
        &mut self,
        group_id: &[u8],
        epoch: u64,
        snapshot: &[u8],
        updated_at_ms: u64,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[group_id])?;
        self.conn.execute(
            "INSERT INTO mls_snapshots (group_id, epoch, snapshot, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?4)
             ON CONFLICT(group_id, epoch) DO UPDATE SET
                snapshot=excluded.snapshot, updated_at_ms=excluded.updated_at_ms",
            params![group_id, epoch as i64, snapshot, updated_at_ms as i64],
        )?;
        Ok(())
    }

    /// Cross-epoch commit persistence (spec §2.4): one transaction writes
    /// the post-image at `new_epoch`, bumps the conversation row
    /// (current_epoch and applied_commit_id together — the optimistic apply
    /// in task 4.3 must pin the winning commit id atomically with the epoch
    /// advance), and prunes rows older than the rollback point
    /// (`new_epoch - 1`), so exactly the two most recent epochs are kept.
    pub fn mls_advance_epoch(
        &mut self,
        group_id: &[u8],
        new_epoch: u64,
        post_snapshot: &[u8],
        applied_commit_id: Option<&[u8]>,
        updated_at_ms: u64,
        failpoint: Option<MlsFailpoint>,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[group_id])?;
        if matches!(failpoint, Some(MlsFailpoint::BeforeConversationWrite)) {
            return Err(ClientStoreError::InjectedFailure("before-conversation-write"));
        }
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO mls_snapshots (group_id, epoch, snapshot, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?4)
             ON CONFLICT(group_id, epoch) DO UPDATE SET
                snapshot=excluded.snapshot, updated_at_ms=excluded.updated_at_ms",
            params![group_id, new_epoch as i64, post_snapshot, updated_at_ms as i64],
        )?;
        if matches!(failpoint, Some(MlsFailpoint::BeforeSnapshotWrite)) {
            return Err(ClientStoreError::InjectedFailure("before-snapshot-write"));
        }
        tx.execute(
            "UPDATE mls_conversations SET current_epoch = ?2, applied_commit_id = ?3 WHERE group_id = ?1",
            params![group_id, new_epoch as i64, applied_commit_id],
        )?;
        if matches!(failpoint, Some(MlsFailpoint::BeforePrune)) {
            return Err(ClientStoreError::InjectedFailure("before-prune"));
        }
        tx.execute(
            "DELETE FROM mls_snapshots WHERE group_id = ?1 AND epoch < ?2",
            params![group_id, (new_epoch.saturating_sub(1)) as i64],
        )?;
        if matches!(failpoint, Some(MlsFailpoint::BeforeCommit)) {
            return Err(ClientStoreError::InjectedFailure("before-commit"));
        }
        tx.commit()?;
        Ok(())
    }

    /// Rollback-apply (spec §2.5 step 4): replace the post-image row at
    /// `epoch` (loser state → winner state) and pin the winning commit id.
    /// The caller validated the candidate against the epoch pre-image copy
    /// in RAM before calling this; a validation failure never reaches this
    /// method, and a crash before commit leaves the loser post-image and
    /// applied_commit_id intact on disk.
    pub fn mls_rollback_apply(
        &mut self,
        group_id: &[u8],
        epoch: u64,
        post_snapshot: &[u8],
        applied_commit_id: &[u8],
        updated_at_ms: u64,
        failpoint: Option<MlsFailpoint>,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[group_id, applied_commit_id])?;
        let tx = self.conn.transaction()?;
        tx.execute(
            "INSERT INTO mls_snapshots (group_id, epoch, snapshot, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?4)
             ON CONFLICT(group_id, epoch) DO UPDATE SET
                snapshot=excluded.snapshot, updated_at_ms=excluded.updated_at_ms",
            params![group_id, epoch as i64, post_snapshot, updated_at_ms as i64],
        )?;
        tx.execute(
            "UPDATE mls_conversations
             SET applied_commit_id = ?2, current_epoch = ?3 WHERE group_id = ?1",
            params![group_id, applied_commit_id, epoch as i64],
        )?;
        // §2.4 prune in the same transaction: keep exactly [E, E+1] — the
        // pre-image at `epoch - 1` stays as the new rollback point. Pruning
        // ABOVE `epoch` too is what makes an R6 undo complete (V1.2 review,
        // Important 1): the failed composed mutation may already have
        // flushed a `base+1` snapshot; leaving it on disk would make the
        // next `reload_active` (latest snapshot wins) resurrect the very
        // lineage the undo was meant to discard.
        tx.execute(
            "DELETE FROM mls_snapshots WHERE group_id = ?1 AND epoch < ?2",
            params![group_id, epoch.saturating_sub(1) as i64],
        )?;
        tx.execute(
            "DELETE FROM mls_snapshots WHERE group_id = ?1 AND epoch > ?2",
            params![group_id, epoch as i64],
        )?;
        if matches!(failpoint, Some(MlsFailpoint::BeforeCommit)) {
            return Err(ClientStoreError::InjectedFailure("before-commit"));
        }
        tx.commit()?;
        Ok(())
    }

    pub fn mls_load_epoch_snapshot(
        &self,
        group_id: &[u8],
        epoch: u64,
    ) -> Result<Option<Vec<u8>>, ClientStoreError> {
        Self::validate_ids(&[group_id])?;
        self.conn
            .query_row(
                "SELECT snapshot FROM mls_snapshots WHERE group_id = ?1 AND epoch = ?2",
                params![group_id, epoch as i64],
                |row| row.get(0),
            )
            .optional()
            .map_err(ClientStoreError::from)
    }

    /// Crash-recovery entry point: the snapshot row with the highest epoch.
    pub fn mls_load_latest_snapshot(
        &self,
        group_id: &[u8],
    ) -> Result<Option<(u64, Vec<u8>)>, ClientStoreError> {
        Self::validate_ids(&[group_id])?;
        self.conn
            .query_row(
                "SELECT epoch, snapshot FROM mls_snapshots
                 WHERE group_id = ?1 ORDER BY epoch DESC LIMIT 1",
                params![group_id],
                |row| Ok((row.get::<_, i64>(0)? as u64, row.get(1)?)),
            )
            .optional()
            .map_err(ClientStoreError::from)
    }

    /// One-transaction landing for create/join (spec §2.4): conversation row
    /// plus its first snapshot.
    pub fn mls_open_conversation(
        &mut self,
        record: &MlsConversationRecord,
        epoch: u64,
        snapshot: &[u8],
    ) -> Result<(), ClientStoreError> {
        let tx = self.conn.unchecked_transaction()?;
        Self::upsert_conversation_on(&tx, record)?;
        tx.execute(
            "INSERT INTO mls_snapshots (group_id, epoch, snapshot, created_at_ms, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?4)
             ON CONFLICT(group_id, epoch) DO UPDATE SET
                snapshot=excluded.snapshot, updated_at_ms=excluded.updated_at_ms",
            params![record.group_id, epoch as i64, snapshot, record.created_at_ms as i64],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Post-mutation flush (spec §2.4): conversation row + current-epoch
    /// snapshot refresh (+ optional business row) in ONE transaction. When
    /// the record's epoch is ahead of the stored row this uses the same
    /// advance-and-prune body as `mls_advance_epoch`; otherwise it refreshes
    /// in place.
    pub fn mls_flush_after_mutation(
        &mut self,
        record: &MlsConversationRecord,
        snapshot: &[u8],
        business: Option<&BusinessMessageRecord>,
    ) -> Result<(), ClientStoreError> {
        let previous = self.mls_get_conversation(&record.group_id)?;
        let advanced = previous
            .map(|row| record.current_epoch > row.current_epoch)
            .unwrap_or(false);
        let tx = self.conn.unchecked_transaction()?;
        Self::upsert_conversation_on(&tx, record)?;
        if advanced {
            let new_epoch = record.current_epoch;
            tx.execute(
                "INSERT INTO mls_snapshots (group_id, epoch, snapshot, created_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?4)
                 ON CONFLICT(group_id, epoch) DO UPDATE SET
                    snapshot=excluded.snapshot, updated_at_ms=excluded.updated_at_ms",
                params![record.group_id, new_epoch as i64, snapshot, record.created_at_ms as i64],
            )?;
            tx.execute(
                "DELETE FROM mls_snapshots WHERE group_id = ?1 AND epoch < ?2",
                params![record.group_id, (new_epoch.saturating_sub(1)) as i64],
            )?;
        } else {
            tx.execute(
                "INSERT INTO mls_snapshots (group_id, epoch, snapshot, created_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?4)
                 ON CONFLICT(group_id, epoch) DO UPDATE SET
                    snapshot=excluded.snapshot, updated_at_ms=excluded.updated_at_ms",
                params![record.group_id, record.current_epoch as i64, snapshot, record.created_at_ms as i64],
            )?;
        }
        if let Some(b) = business {
            tx.execute(
                "INSERT OR IGNORE INTO business_messages
                    (message_id, route_id, envelope_bytes, created_at_ms, stored_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![b.message_id, b.route_id, b.envelope_bytes, b.created_at_ms as i64, b.stored_at_ms as i64],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Buffer rows: INSERT OR IGNORE on (group_id, message_id); `Ok(true)`
    /// when newly buffered.
    pub fn mls_buffer_commit(
        &mut self,
        group_id: &[u8; 32],
        record: &MlsPendingRecord,
    ) -> Result<bool, ClientStoreError> {
        Self::buffer_insert(&self.conn, "mls_pending_commits", group_id, record)
    }

    pub fn mls_buffer_decryption(
        &mut self,
        group_id: &[u8; 32],
        record: &MlsPendingRecord,
    ) -> Result<bool, ClientStoreError> {
        Self::buffer_insert(&self.conn, "mls_pending_decryption", group_id, record)
    }

    /// Drain helpers, relay_sequence ascending (spec §4.3 replay order).
    pub fn mls_list_buffered_commits(
        &self,
        group_id: &[u8; 32],
        epoch: u64,
    ) -> Result<Vec<MlsPendingRecord>, ClientStoreError> {
        Self::buffer_list(&self.conn, "mls_pending_commits", group_id, epoch)
    }

    pub fn mls_list_buffered_decryption(
        &self,
        group_id: &[u8; 32],
        epoch: u64,
    ) -> Result<Vec<MlsPendingRecord>, ClientStoreError> {
        Self::buffer_list(&self.conn, "mls_pending_decryption", group_id, epoch)
    }

    pub fn mls_delete_buffered_commit(
        &mut self,
        group_id: &[u8; 32],
        message_id: &[u8],
    ) -> Result<(), ClientStoreError> {
        Self::buffer_delete(&self.conn, "mls_pending_commits", group_id, message_id)
    }

    pub fn mls_delete_buffered_decryption(
        &mut self,
        group_id: &[u8; 32],
        message_id: &[u8],
    ) -> Result<(), ClientStoreError> {
        Self::buffer_delete(&self.conn, "mls_pending_decryption", group_id, message_id)
    }

    fn buffer_insert(
        conn: &Connection,
        table: &str,
        group_id: &[u8; 32],
        record: &MlsPendingRecord,
    ) -> Result<bool, ClientStoreError> {
        let n = conn.execute(
            &format!(
                "INSERT OR IGNORE INTO {table}
                    (group_id, message_id, epoch, relay_sequence, envelope, created_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)"
            ),
            params![
                group_id, record.message_id, record.epoch as i64,
                record.relay_sequence as i64, record.envelope, record.created_at_ms as i64
            ],
        )?;
        Ok(n == 1)
    }

    fn buffer_list(
        conn: &Connection,
        table: &str,
        group_id: &[u8; 32],
        epoch: u64,
    ) -> Result<Vec<MlsPendingRecord>, ClientStoreError> {
        let mut stmt = conn.prepare(&format!(
            "SELECT message_id, epoch, relay_sequence, envelope, created_at_ms
             FROM {table} WHERE group_id = ?1 AND epoch = ?2 ORDER BY relay_sequence ASC"
        ))?;
        let rows = stmt
            .query_map(params![group_id, epoch as i64], |row| {
                Ok(MlsPendingRecord {
                    message_id: row.get(0)?,
                    epoch: row.get::<_, i64>(1)? as u64,
                    relay_sequence: row.get::<_, i64>(2)? as u64,
                    envelope: row.get(3)?,
                    created_at_ms: row.get::<_, i64>(4)? as u64,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    fn buffer_delete(
        conn: &Connection,
        table: &str,
        group_id: &[u8; 32],
        message_id: &[u8],
    ) -> Result<(), ClientStoreError> {
        conn.execute(
            &format!("DELETE FROM {table} WHERE group_id = ?1 AND message_id = ?2"),
            params![group_id, message_id],
        )?;
        Ok(())
    }

    pub fn pending_events(&self, limit: u32) -> Result<Vec<OutboxEventRecord>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT event_id, message_id, event_type, payload, created_at_ms, published_at_ms
             FROM event_outbox WHERE published_at_ms IS NULL ORDER BY event_id LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit.min(1000)], |row| Ok(OutboxEventRecord {
            event_id: row.get(0)?, message_id: row.get(1)?, event_type: row.get(2)?,
            payload: row.get(3)?, created_at_ms: row.get(4)?, published_at_ms: row.get(5)?,
        }))?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    // ---- Chat domain (spec M5.1 §5). Same connection/transaction scope as
    // ---- the MLS tables; called through MlsService::store() by ocn-chat.

    /// One `chat_conversations` row; both SELECTs use this column order.
    fn map_conversation(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatConversationRow> {
        let local_avatar: Option<Vec<u8>> = row.get(7)?;
        Ok(ChatConversationRow {
            group_id: row.get(0)?,
            kind: row.get(1)?,
            display_name: row.get(2)?,
            note: row.get(3)?,
            pending_peer: row.get::<_, i64>(4)? != 0,
            created_at_ms: row.get::<_, i64>(5)? as u64,
            peer_user_id: match row.get::<_, Option<Vec<u8>>>(6)? {
                Some(bytes) => Some(bytes.try_into().map_err(|_| {
                    rusqlite::Error::InvalidColumnType(6, "peer_user_id".into(), rusqlite::types::Type::Blob)
                })?),
                None => None,
            },
            local_avatar,
            local_avatar_mime: row.get(8)?,
            local_avatar_updated_at_ms: row.get::<_, Option<i64>>(9)?.map(|at| at as u64),
            hidden: row.get::<_, i64>(10)? != 0,
        })
    }

    /// `hidden` is written here only for a new row: the ON CONFLICT clause
    /// never updates it, so a writer that clones a row and writes it back
    /// cannot bring a removed conversation to the list (spec §3.2). The
    /// flag moves through `chat_set_hidden` alone.
    pub fn chat_upsert_conversation(&self, row: &ChatConversationRow) -> Result<(), ClientStoreError> {
        self.conn.execute(
            "INSERT INTO chat_conversations
                 (group_id, kind, display_name, note, pending_peer, created_at_ms,
                  peer_user_id, local_avatar, local_avatar_mime, local_avatar_updated_at_ms, hidden)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(group_id) DO UPDATE SET
                kind = excluded.kind,
                display_name = excluded.display_name,
                note = excluded.note,
                pending_peer = excluded.pending_peer,
                created_at_ms = excluded.created_at_ms,
                -- The V1.1-B columns keep what is stored when the writer
                -- passes None: a row cloned before a picture was set must
                -- not wipe it (spec §5.2).
                peer_user_id = COALESCE(excluded.peer_user_id, chat_conversations.peer_user_id),
                local_avatar = COALESCE(excluded.local_avatar, chat_conversations.local_avatar),
                local_avatar_mime = COALESCE(excluded.local_avatar_mime, chat_conversations.local_avatar_mime),
                local_avatar_updated_at_ms = COALESCE(excluded.local_avatar_updated_at_ms, chat_conversations.local_avatar_updated_at_ms)",
            params![
                row.group_id.as_slice(),
                row.kind,
                row.display_name,
                row.note,
                row.pending_peer as i64,
                row.created_at_ms as i64,
                row.peer_user_id.map(|id| id.to_vec()),
                row.local_avatar,
                row.local_avatar_mime,
                row.local_avatar_updated_at_ms.map(|at| at as i64),
                row.hidden as i64,
            ],
        )?;
        Ok(())
    }

    pub fn chat_get_conversation(
        &self,
        group_id: [u8; 32],
    ) -> Result<Option<ChatConversationRow>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn
            .query_row(
                "SELECT group_id, kind, display_name, note, pending_peer, created_at_ms,
                        peer_user_id, local_avatar, local_avatar_mime, local_avatar_updated_at_ms, hidden
                 FROM chat_conversations WHERE group_id = ?1",
                params![group_id.as_slice()],
                Self::map_conversation,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn chat_list_conversations(&self) -> Result<Vec<ChatConversationRow>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT group_id, kind, display_name, note, pending_peer, created_at_ms,
                    peer_user_id, local_avatar, local_avatar_mime, local_avatar_updated_at_ms, hidden
             FROM chat_conversations ORDER BY created_at_ms DESC",
        )?;
        let rows = stmt.query_map([], Self::map_conversation)?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Columns 0-10 are `map_conversation`'s; 11-16 are the profile side of
    /// the LEFT JOIN (V1.1-B spec §6). `nickname` is NOT NULL in
    /// `chat_profiles`, so a NULL there means the join found no row.
    const CONVERSATION_DETAIL_SQL: &str = "SELECT c.group_id, c.kind, c.display_name, c.note, c.pending_peer, c.created_at_ms, c.peer_user_id, c.local_avatar, c.local_avatar_mime, c.local_avatar_updated_at_ms, c.hidden, p.user_id, p.nickname, p.avatar, p.avatar_mime, p.updated_at_ms, p.received_at_ms
             FROM chat_conversations c LEFT JOIN chat_profiles p ON p.user_id = c.peer_user_id";

    fn map_conversation_detail(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatConversationDetail> {
        let conversation = Self::map_conversation(row)?;
        let profile = match row.get::<_, Option<String>>(12)? {
            Some(nickname) => Some(ChatProfileRow {
                user_id: row.get(11)?,
                nickname,
                avatar: row.get(13)?,
                avatar_mime: row.get(14)?,
                updated_at_ms: row.get::<_, i64>(15)? as u64,
                received_at_ms: row.get::<_, i64>(16)? as u64,
            }),
            None => None,
        };
        Ok(ChatConversationDetail { conversation, profile })
    }

    /// Every conversation with its peer profile, newest first.
    pub fn chat_list_conversation_details(&self) -> Result<Vec<ChatConversationDetail>, ClientStoreError> {
        let sql = Self::CONVERSATION_DETAIL_SQL;
        let mut stmt = self
            .conn
            .prepare(&format!("{sql} ORDER BY c.created_at_ms DESC"))?;
        let rows = stmt
            .query_map([], Self::map_conversation_detail)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// One conversation with its peer profile; None for an unknown group.
    pub fn chat_get_conversation_detail(
        &self,
        group_id: [u8; 32],
    ) -> Result<Option<ChatConversationDetail>, ClientStoreError> {
        let sql = Self::CONVERSATION_DETAIL_SQL;
        self.conn
            .query_row(
                &format!("{sql} WHERE c.group_id = ?1"),
                params![group_id.as_slice()],
                Self::map_conversation_detail,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Set or clear the picture this user chose for a conversation
    /// (V1.1-B spec §7 `set_contact_avatar`). False when no such row.
    pub fn chat_set_local_avatar(
        &self,
        group_id: [u8; 32],
        avatar: Option<(&[u8], &str)>,
        updated_at_ms: u64,
    ) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let changed = self.conn.execute(
            "UPDATE chat_conversations
             SET local_avatar = ?2, local_avatar_mime = ?3, local_avatar_updated_at_ms = ?4
             WHERE group_id = ?1",
            params![
                group_id.as_slice(),
                avatar.map(|(bytes, _)| bytes),
                avatar.map(|(_, mime)| mime),
                avatar.map(|_| updated_at_ms as i64),
            ],
        )?;
        Ok(changed > 0)
    }

    /// Set `peer_user_id` on rows that have none, and drop a display name
    /// that is merely the peer's default short id (V1.1-B spec §5.3). One
    /// transaction: all of `fills` land or none does.
    pub fn chat_backfill_conversation_peers(
        &self,
        fills: &[([u8; 32], [u8; 32])],
    ) -> Result<(), ClientStoreError> {
        let tx = self.conn.unchecked_transaction()?;
        for (group_id, peer) in fills {
            // The name goes first and only on a row about to be filled: a
            // row that already knows its peer is not touched at all.
            tx.execute(
                "UPDATE chat_conversations SET display_name = NULL
                 WHERE group_id = ?1 AND peer_user_id IS NULL AND display_name = ?2",
                params![group_id.as_slice(), format!("{:02x}{:02x}{:02x}{:02x}", peer[0], peer[1], peer[2], peer[3])],
            )?;
            tx.execute(
                "UPDATE chat_conversations SET peer_user_id = ?2 WHERE group_id = ?1 AND peer_user_id IS NULL",
                params![group_id.as_slice(), peer.as_slice()],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    // ---- Profiles (V1.1-B spec §5.1). Same connection as the chat tables.

    pub fn chat_get_profile(&self, user_id: [u8; 32]) -> Result<Option<ChatProfileRow>, ClientStoreError> {
        Self::validate_ids(&[&user_id])?;
        self.conn
            .query_row(
                "SELECT user_id, nickname, avatar, avatar_mime, updated_at_ms, received_at_ms
                 FROM chat_profiles WHERE user_id = ?1",
                params![user_id.as_slice()],
                Self::map_profile,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn chat_list_profiles(&self) -> Result<Vec<ChatProfileRow>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT user_id, nickname, avatar, avatar_mime, updated_at_ms, received_at_ms
             FROM chat_profiles ORDER BY updated_at_ms ASC",
        )?;
        let rows = stmt.query_map([], Self::map_profile)?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Store `row` when its stamp is strictly greater than what is held
    /// (spec P3). The comparison and the write share one transaction, so
    /// a concurrent writer cannot slip between them. False: nothing written.
    pub fn chat_put_profile_if_newer(&self, row: &ChatProfileRow) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&row.user_id])?;
        let tx = self.conn.unchecked_transaction()?;
        let held: Option<i64> = tx
            .query_row(
                "SELECT updated_at_ms FROM chat_profiles WHERE user_id = ?1",
                params![row.user_id.as_slice()],
                |r| r.get(0),
            )
            .optional()?;
        if held.is_some_and(|at| at as u64 >= row.updated_at_ms) {
            return Ok(false); // dropped with the transaction: nothing written
        }
        Self::write_profile(&tx, row)?;
        tx.commit()?;
        Ok(true)
    }

    /// Store `row` only when the user has no row yet (spec P17, the
    /// identity-card hint). False: a row exists and is left alone.
    pub fn chat_put_profile_if_absent(&self, row: &ChatProfileRow) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&row.user_id])?;
        let written = self.conn.execute(
            "INSERT OR IGNORE INTO chat_profiles
                 (user_id, nickname, avatar, avatar_mime, updated_at_ms, received_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                row.user_id.as_slice(),
                row.nickname,
                row.avatar,
                row.avatar_mime,
                row.updated_at_ms as i64,
                row.received_at_ms as i64,
            ],
        )?;
        Ok(written > 0)
    }

    /// Delete a conversation row for good (delete contact, 2026-11-29):
    /// the list entry, its flags and the local picture go with it. False
    /// when there was no row. The history is the caller's `chat_clear_history`.
    pub fn chat_delete_conversation(&self, group_id: [u8; 32]) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let gone = self.conn.execute("DELETE FROM chat_conversations WHERE group_id = ?1", params![group_id.as_slice()])?;
        Ok(gone > 0)
    }

    /// Record the MLS-authenticated sender of an inbound row (V1.2 spec
    /// §3.2). Rows the column predates keep NULL.
    pub fn chat_set_row_sender_user_id(
        &self,
        local_seq: u64,
        user_id: [u8; 32],
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&user_id])?;
        self.conn.execute(
            "UPDATE chat_outbound SET sender_user_id = ?2 WHERE local_seq = ?1",
            params![local_seq as i64, user_id.as_slice()],
        )?;
        Ok(())
    }

    /// `(local_seq, sender_user_id)` for every inbound row of the group
    /// inside `window` that recorded one, in row order.
    pub fn chat_sender_user_ids(
        &self,
        group_id: [u8; 32],
        window: ChatRowWindow,
    ) -> Result<Vec<(u64, [u8; 32])>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let (filter, bounds) = window.filter(2, "local_seq");
        let sql = format!(
            "SELECT local_seq, sender_user_id FROM chat_outbound
             WHERE group_id = ?1 AND sender_user_id IS NOT NULL{filter} ORDER BY local_seq"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params_from_iter(std::iter::once(rusqlite::types::Value::Blob(group_id.to_vec())).chain(bounds)), |row| {
                Ok((row.get::<_, i64>(0)? as u64, row.get::<_, Vec<u8>>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows
            .into_iter()
            .filter_map(|(seq, id)| Some((seq, id.try_into().ok()?)))
            .collect())
    }

    /// The synced group name and its stamp (V1.2 spec §3.2 / §5.7). The
    /// name goes in `display_name`: a group row has no local remark.
    pub fn chat_set_group_meta(
        &self,
        group_id: [u8; 32],
        name: &str,
        updated_at_ms: u64,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn.execute(
            "UPDATE chat_conversations
             SET display_name = ?2, group_meta_updated_at_ms = ?3
             WHERE group_id = ?1",
            params![group_id.as_slice(), name, updated_at_ms as i64],
        )?;
        Ok(())
    }

    /// `(name, stamp)` of a group row; `None` when the row does not exist.
    pub fn chat_group_meta(
        &self,
        group_id: [u8; 32],
    ) -> Result<Option<(Option<String>, u64)>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn
            .query_row(
                "SELECT display_name, group_meta_updated_at_ms FROM chat_conversations WHERE group_id = ?1",
                params![group_id.as_slice()],
                |row| Ok((row.get(0)?, row.get::<_, i64>(1)? as u64)),
            )
            .optional()
            .map_err(ClientStoreError::from)
    }

    /// Set the removed flag of a group row (V1.2 spec §0.3 S2): 0 a member,
    /// 1 removed by the owner, 2 the group was dissolved, 3 a leave proposal
    /// is waiting for the owner's covering commit (R27).
    pub fn chat_set_removed(&self, group_id: [u8; 32], removed: u8) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn.execute(
            "UPDATE chat_conversations SET removed = ?2 WHERE group_id = ?1",
            params![group_id.as_slice(), removed as i64],
        )?;
        Ok(())
    }

    /// The removed flag, or `None` without a row.
    pub fn chat_removed(&self, group_id: [u8; 32]) -> Result<Option<u8>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn
            .query_row(
                "SELECT removed FROM chat_conversations WHERE group_id = ?1",
                params![group_id.as_slice()],
                |row| row.get::<_, i64>(0).map(|v| v as u8),
            )
            .optional()
            .map_err(ClientStoreError::from)
    }

    /// The owner side of a dissolve waits for a relay to take its removal
    /// commit before the MLS state goes (final-review fix 3): 1 while the
    /// commit is out, 0 once the group is forgotten. Only the owner writes
    /// it; a member's `removed = 2` row never carries it.
    pub fn chat_set_dissolve_pending(&self, group_id: [u8; 32], pending: bool) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn.execute(
            "UPDATE chat_conversations SET dissolve_pending = ?2 WHERE group_id = ?1",
            params![group_id.as_slice(), pending as i64],
        )?;
        Ok(())
    }

    /// Whether a dissolve is waiting for its commit; `false` without a row.
    pub fn chat_dissolve_pending(&self, group_id: [u8; 32]) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn
            .query_row(
                "SELECT dissolve_pending != 0 FROM chat_conversations WHERE group_id = ?1",
                params![group_id.as_slice()],
                |row| row.get::<_, bool>(0),
            )
            .optional()
            .map(|flag| flag.unwrap_or(false))
            .map_err(ClientStoreError::from)
    }

    fn map_group_invite(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatGroupInviteRow> {
        Ok(ChatGroupInviteRow {
            target_group_id: row.get(0)?,
            dm_group_id: row.get(1)?,
            inviter_user_id: row.get(2)?,
            group_name: row.get(3)?,
            status: row.get::<_, i64>(4)? as u8,
            requested_at_ms: row.get::<_, i64>(5)? as u64,
            key_package_hash: row.get(6)?,
            received_at_ms: row.get::<_, i64>(7)? as u64,
            key_package: row.get(8)?,
        })
    }

    /// Insert or replace the invitation of `target_group_id` (spec §4.3:
    /// a repeat invitation overwrites, status included).
    pub fn chat_upsert_group_invite(&self, row: &ChatGroupInviteRow) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&row.target_group_id, &row.dm_group_id, &row.inviter_user_id])?;
        self.conn.execute(
            "INSERT INTO chat_group_invites
                (target_group_id, dm_group_id, inviter_user_id, group_name, status,
                 requested_at_ms, key_package_hash, received_at_ms, key_package)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(target_group_id) DO UPDATE SET
                dm_group_id=excluded.dm_group_id, inviter_user_id=excluded.inviter_user_id,
                group_name=excluded.group_name, status=excluded.status,
                requested_at_ms=excluded.requested_at_ms,
                key_package_hash=excluded.key_package_hash,
                received_at_ms=excluded.received_at_ms, key_package=excluded.key_package",
            params![
                row.target_group_id.as_slice(), row.dm_group_id.as_slice(), row.inviter_user_id.as_slice(),
                row.group_name, row.status as i64, row.requested_at_ms as i64,
                row.key_package_hash.map(|h| h.to_vec()), row.received_at_ms as i64, row.key_package,
            ],
        )?;
        Ok(())
    }

    pub fn chat_get_group_invite(
        &self,
        target_group_id: [u8; 32],
    ) -> Result<Option<ChatGroupInviteRow>, ClientStoreError> {
        Self::validate_ids(&[&target_group_id])?;
        self.chat_group_invites_where("target_group_id = ?1", params![target_group_id.as_slice()])
            .map(|rows| rows.into_iter().next())
    }

    /// The invitations whose card sits in `dm_group_id`.
    pub fn chat_list_group_invites_of(
        &self,
        dm_group_id: [u8; 32],
    ) -> Result<Vec<ChatGroupInviteRow>, ClientStoreError> {
        Self::validate_ids(&[&dm_group_id])?;
        self.chat_group_invites_where("dm_group_id = ?1", params![dm_group_id.as_slice()])
    }

    /// Every invitation in one status (V1.2 spec §4.4: the resend tick
    /// walks the `requested` ones; the 7-day give-up does too).
    pub fn chat_list_group_invites_by_status(
        &self,
        status: u8,
    ) -> Result<Vec<ChatGroupInviteRow>, ClientStoreError> {
        self.chat_group_invites_where("status = ?1", params![status as i64])
    }

    fn chat_group_invites_where(
        &self,
        cond: &str,
        params: impl rusqlite::Params,
    ) -> Result<Vec<ChatGroupInviteRow>, ClientStoreError> {
        let sql = format!(
            "SELECT target_group_id, dm_group_id, inviter_user_id, group_name, status,
                    requested_at_ms, key_package_hash, received_at_ms, key_package
             FROM chat_group_invites WHERE {cond} ORDER BY received_at_ms"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params, Self::map_group_invite)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Move an invitation's status; false when no row carries that group.
    pub fn chat_set_group_invite_status(
        &self,
        target_group_id: [u8; 32],
        status: u8,
    ) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&target_group_id])?;
        let changed = self.conn.execute(
            "UPDATE chat_group_invites SET status = ?2 WHERE target_group_id = ?1",
            params![target_group_id.as_slice(), status as i64],
        )?;
        Ok(changed > 0)
    }

    /// Forget an invitation (left the group, spec §5.5). False when gone.
    pub fn chat_delete_group_invite(&self, target_group_id: [u8; 32]) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&target_group_id])?;
        let gone = self.conn.execute(
            "DELETE FROM chat_group_invites WHERE target_group_id = ?1",
            params![target_group_id.as_slice()],
        )?;
        Ok(gone > 0)
    }

    /// Remember an answered join request (spec §4.5). Same package hash
    /// overwrites.
    pub fn chat_put_group_request(&self, row: &ChatGroupRequestRow) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&row.key_package_hash, &row.group_id, &row.requester_user_id, &row.dm_group_id])?;
        self.conn.execute(
            "INSERT INTO chat_group_requests
                (key_package_hash, group_id, requester_user_id, dm_group_id, handled_at_ms, welcome_pack)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(key_package_hash) DO UPDATE SET
                group_id=excluded.group_id, requester_user_id=excluded.requester_user_id,
                dm_group_id=excluded.dm_group_id, handled_at_ms=excluded.handled_at_ms,
                welcome_pack=excluded.welcome_pack",
            params![
                row.key_package_hash.as_slice(), row.group_id.as_slice(), row.requester_user_id.as_slice(),
                row.dm_group_id.as_slice(), row.handled_at_ms as i64, row.welcome_pack,
            ],
        )?;
        Ok(())
    }

    pub fn chat_get_group_request(
        &self,
        key_package_hash: [u8; 32],
    ) -> Result<Option<ChatGroupRequestRow>, ClientStoreError> {
        Self::validate_ids(&[&key_package_hash])?;
        self.conn
            .query_row(
                "SELECT key_package_hash, group_id, requester_user_id, dm_group_id, handled_at_ms, welcome_pack
                 FROM chat_group_requests WHERE key_package_hash = ?1",
                params![key_package_hash.as_slice()],
                |row| {
                    Ok(ChatGroupRequestRow {
                        key_package_hash: row.get(0)?,
                        group_id: row.get(1)?,
                        requester_user_id: row.get(2)?,
                        dm_group_id: row.get(3)?,
                        handled_at_ms: row.get::<_, i64>(4)? as u64,
                        welcome_pack: row.get(5)?,
                    })
                },
            )
            .optional()
            .map_err(ClientStoreError::from)
    }

    /// Forget the answered requests of one user in one group (they were
    /// removed, spec §5.2). Answers how many went.
    pub fn chat_delete_group_requests_of(
        &self,
        group_id: [u8; 32],
        user_id: [u8; 32],
    ) -> Result<u32, ClientStoreError> {
        Self::validate_ids(&[&group_id, &user_id])?;
        let gone = self.conn.execute(
            "DELETE FROM chat_group_requests WHERE group_id = ?1 AND requester_user_id = ?2",
            params![group_id.as_slice(), user_id.as_slice()],
        )?;
        Ok(gone as u32)
    }

    /// Remember a deleted contact; deleting again moves the time.
    pub fn chat_add_deleted_contact(&self, user_id: [u8; 32], now_ms: u64) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&user_id])?;
        self.conn.execute(
            "INSERT INTO chat_deleted_contacts (user_id, deleted_at_ms) VALUES (?1, ?2)
             ON CONFLICT(user_id) DO UPDATE SET deleted_at_ms = excluded.deleted_at_ms",
            params![user_id.as_slice(), now_ms as i64],
        )?;
        Ok(())
    }

    /// A new invite was accepted: the contact may write here again.
    pub fn chat_remove_deleted_contact(&self, user_id: [u8; 32]) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&user_id])?;
        self.conn.execute("DELETE FROM chat_deleted_contacts WHERE user_id = ?1", params![user_id.as_slice()])?;
        Ok(())
    }

    pub fn chat_is_deleted_contact(&self, user_id: [u8; 32]) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&user_id])?;
        Ok(self
            .conn
            .query_row(
                "SELECT 1 FROM chat_deleted_contacts WHERE user_id = ?1",
                params![user_id.as_slice()],
                |_| Ok(()),
            )
            .optional()?
            .is_some())
    }

    /// A card this device just invited with: un-spent until the other
    /// side answers. Inviting again with the same card moves it to the
    /// new group and keeps it un-spent.
    pub fn chat_record_card(&self, kp_hash: [u8; 32], group_id: [u8; 32], now_ms: u64) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&kp_hash, &group_id])?;
        self.conn.execute(
            "INSERT INTO chat_used_cards (kp_hash, group_id, spent, used_at_ms) VALUES (?1, ?2, 0, ?3)
             ON CONFLICT(kp_hash) DO UPDATE SET
                group_id = excluded.group_id,
                spent = 0,
                used_at_ms = excluded.used_at_ms",
            params![kp_hash.as_slice(), group_id.as_slice(), now_ms as i64],
        )?;
        Ok(())
    }

    /// Whether a card's invite was accepted: the card cannot be used again.
    pub fn chat_card_spent(&self, kp_hash: [u8; 32]) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&kp_hash])?;
        Ok(self
            .conn
            .query_row(
                "SELECT spent FROM chat_used_cards WHERE kp_hash = ?1",
                params![kp_hash.as_slice()],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0)
            != 0)
    }

    /// The chat a card record belongs to (the one its last invite made).
    pub fn chat_used_card_group(&self, kp_hash: [u8; 32]) -> Result<Option<[u8; 32]>, ClientStoreError> {
        Self::validate_ids(&[&kp_hash])?;
        Ok(self
            .conn
            .query_row(
                "SELECT group_id FROM chat_used_cards WHERE kp_hash = ?1",
                params![kp_hash.as_slice()],
                |row| row.get::<_, Vec<u8>>(0),
            )
            .optional()?
            .and_then(|g| g.try_into().ok()))
    }

    /// The invite sent with a card was accepted; the three days start here.
    pub fn chat_mark_card_spent(&self, group_id: [u8; 32], now_ms: u64) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn.execute(
            "UPDATE chat_used_cards SET spent = 1, used_at_ms = ?2 WHERE group_id = ?1 AND spent = 0",
            params![group_id.as_slice(), now_ms as i64],
        )?;
        Ok(())
    }

    /// Forget card records older than `before_ms`; answers how many went.
    pub fn chat_purge_cards_before(&self, before_ms: u64) -> Result<u64, ClientStoreError> {
        Ok(self
            .conn
            .execute("DELETE FROM chat_used_cards WHERE used_at_ms < ?1", params![before_ms as i64])? as u64)
    }

    pub fn chat_delete_profile(&self, user_id: [u8; 32]) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&user_id])?;
        self.conn.execute("DELETE FROM chat_profiles WHERE user_id = ?1", params![user_id.as_slice()])?;
        Ok(())
    }

    fn write_profile(conn: &Connection, row: &ChatProfileRow) -> Result<(), ClientStoreError> {
        conn.execute(
            "INSERT INTO chat_profiles (user_id, nickname, avatar, avatar_mime, updated_at_ms, received_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(user_id) DO UPDATE SET
                nickname = excluded.nickname,
                avatar = excluded.avatar,
                avatar_mime = excluded.avatar_mime,
                updated_at_ms = excluded.updated_at_ms,
                received_at_ms = excluded.received_at_ms",
            params![
                row.user_id.as_slice(),
                row.nickname,
                row.avatar,
                row.avatar_mime,
                row.updated_at_ms as i64,
                row.received_at_ms as i64,
            ],
        )?;
        Ok(())
    }

    fn map_profile(row: &rusqlite::Row<'_>) -> rusqlite::Result<ChatProfileRow> {
        Ok(ChatProfileRow {
            user_id: row.get(0)?,
            nickname: row.get(1)?,
            avatar: row.get(2)?,
            avatar_mime: row.get(3)?,
            updated_at_ms: row.get::<_, i64>(4)? as u64,
            received_at_ms: row.get::<_, i64>(5)? as u64,
        })
    }

    pub fn chat_upsert_pending_invite(
        &self,
        row: &ChatPendingInviteRow,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&row.group_id, &row.invite_route_id, &row.peer_user_id])?;
        self.conn.execute(
            "INSERT INTO chat_pending_invites
                (group_id, invite_route_id, peer_user_id, mls_payload, invite_ticket, created_at_ms, sender_card)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(group_id) DO UPDATE SET
                invite_route_id = excluded.invite_route_id,
                peer_user_id = excluded.peer_user_id,
                mls_payload = excluded.mls_payload,
                invite_ticket = excluded.invite_ticket,
                created_at_ms = excluded.created_at_ms,
                sender_card = excluded.sender_card",
            params![
                row.group_id.as_slice(),
                row.invite_route_id.as_slice(),
                row.peer_user_id.as_slice(),
                &row.mls_payload,
                &row.invite_ticket,
                row.created_at_ms as i64,
                &row.sender_card,
            ],
        )?;
        Ok(())
    }

    pub fn chat_list_pending_invites(&self) -> Result<Vec<ChatPendingInviteRow>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT group_id, invite_route_id, peer_user_id, mls_payload, invite_ticket, created_at_ms, sender_card
             FROM chat_pending_invites ORDER BY created_at_ms ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(ChatPendingInviteRow {
                    group_id: row.get(0)?,
                    invite_route_id: row.get(1)?,
                    peer_user_id: row.get(2)?,
                    mls_payload: row.get(3)?,
                    invite_ticket: row.get(4)?,
                    created_at_ms: row.get::<_, i64>(5)? as u64,
                    sender_card: row.get(6)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn chat_delete_pending_invite(&self, group_id: [u8; 32]) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.conn.execute(
            "DELETE FROM chat_pending_invites WHERE group_id = ?1",
            params![group_id.as_slice()],
        )?;
        Ok(())
    }

    /// Remove a not-yet-accepted invite for good (V1.1-A acceptance
    /// batch 1, ruling B7): its pending-invite row and its conversation
    /// row, in one transaction, so resend and the list never see half of
    /// it. Whether the group is a pending invite is the caller's check.
    pub fn chat_discard_pending_invite(&self, group_id: [u8; 32]) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let tx = self.conn.unchecked_transaction()?;
        tx.execute(
            "DELETE FROM chat_pending_invites WHERE group_id = ?1",
            params![group_id.as_slice()],
        )?;
        tx.execute(
            "DELETE FROM chat_conversations WHERE group_id = ?1",
            params![group_id.as_slice()],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Write an invite request whole (spec 2026-11-29 §4): every column
    /// comes from `row`, nothing is merged.
    pub fn chat_upsert_invite_request(
        &self,
        row: &ChatInviteRequestRow,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&row.sender_device_pk, &row.payload_hash])?;
        self.conn.execute(
            "INSERT INTO chat_invite_requests
                (sender_device_pk, payload_hash, envelope, inviter_user_id, nickname,
                 created_at_ms, updated_at_ms, status, kind, key_package, decided_at_ms, greeting)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
             ON CONFLICT(sender_device_pk) DO UPDATE SET
                payload_hash = excluded.payload_hash,
                envelope = excluded.envelope,
                inviter_user_id = excluded.inviter_user_id,
                nickname = excluded.nickname,
                created_at_ms = excluded.created_at_ms,
                updated_at_ms = excluded.updated_at_ms,
                status = excluded.status,
                kind = excluded.kind,
                key_package = excluded.key_package,
                decided_at_ms = excluded.decided_at_ms,
                greeting = excluded.greeting",
            params![
                row.sender_device_pk.as_slice(),
                row.payload_hash.as_slice(),
                &row.envelope,
                row.inviter_user_id.as_slice(),
                &row.nickname,
                row.created_at_ms as i64,
                row.updated_at_ms as i64,
                row.status,
                row.kind,
                &row.key_package,
                row.decided_at_ms as i64,
                &row.greeting,
            ],
        )?;
        Ok(())
    }

    pub fn chat_get_invite_request(
        &self,
        sender_device_pk: [u8; 32],
    ) -> Result<Option<ChatInviteRequestRow>, ClientStoreError> {
        Self::validate_ids(&[&sender_device_pk])?;
        Ok(self.conn
            .query_row(
                &format!("{REQUEST_SELECT_PREFIX} WHERE sender_device_pk = ?1"),
                params![sender_device_pk.as_slice()],
                map_invite_request,
            )
            .optional()?)
    }

    /// Pending first (newest first), then declined. Accepted rows are not
    /// listed: they are a dedup record, nothing to show.
    pub fn chat_list_invite_requests(&self) -> Result<Vec<ChatInviteRequestRow>, ClientStoreError> {
        let mut stmt = self.conn.prepare(&format!(
            "{REQUEST_SELECT_PREFIX} WHERE status != ?1 ORDER BY status ASC, created_at_ms DESC, sender_device_pk",
        ))?;
        let rows = stmt
            .query_map(params![CHAT_INVITE_ACCEPTED], map_invite_request)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Record a decision: the status, the time, and the stored Welcome
    /// goes (nothing is ever fed to MLS from a decided row).
    pub fn chat_set_invite_request_status(
        &self,
        sender_device_pk: [u8; 32],
        status: u8,
        now_ms: u64,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&sender_device_pk])?;
        self.conn.execute(
            "UPDATE chat_invite_requests
             SET status = ?2, updated_at_ms = ?3, decided_at_ms = ?3, envelope = x''
             WHERE sender_device_pk = ?1",
            params![sender_device_pk.as_slice(), status, now_ms as i64],
        )?;
        Ok(())
    }

    /// Land a ContactRequest (spec 2026-11-29 §7.3): a first application
    /// from this device, or a new one after a decline aged out. A resend
    /// of the pending one (same payload hash) only refreshes the envelope
    /// and `updated_at_ms`, and answers false — and so does an application
    /// from a device whose Welcome already waits: that row keeps its
    /// envelope, which an accept would otherwise lose (plan ruling 4).
    pub fn chat_set_invite_request_contact(
        &self,
        sender_device_pk: [u8; 32],
        payload_hash: [u8; 32],
        envelope: Vec<u8>,
        inviter_user_id: [u8; 32],
        nickname: Option<String>,
        key_package: Vec<u8>,
        greeting: Option<String>,
        now_ms: u64,
    ) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&sender_device_pk, &payload_hash, &inviter_user_id])?;
        if let Some(row) = self.chat_get_invite_request(sender_device_pk)? {
            if row.status == CHAT_INVITE_PENDING {
                if row.kind == CHAT_REQUEST_KIND_WELCOME {
                    return Ok(false);
                }
                if row.payload_hash == payload_hash {
                    // A resend re-wraps the same payload: only the envelope
                    // and `updated_at_ms` move — the newer envelope is what
                    // an accept feeds MLS.
                    self.conn.execute(
                        "UPDATE chat_invite_requests
                         SET envelope = ?2, updated_at_ms = ?3
                         WHERE sender_device_pk = ?1",
                        params![sender_device_pk.as_slice(), &envelope, now_ms as i64],
                    )?;
                    return Ok(false);
                }
            }
        }
        self.chat_upsert_invite_request(&ChatInviteRequestRow {
            sender_device_pk,
            payload_hash,
            envelope,
            inviter_user_id,
            nickname,
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
            status: CHAT_INVITE_PENDING,
            kind: CHAT_REQUEST_KIND_CONTACT,
            key_package,
            decided_at_ms: 0,
            greeting,
        })?;
        Ok(true)
    }

    /// Decline an application (§7.4): status, the time, and the KeyPackage
    /// goes. Nothing is ever sealed to it from a decided row.
    pub fn chat_decline_invite_request(
        &self,
        sender_device_pk: [u8; 32],
        now_ms: u64,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&sender_device_pk])?;
        self.conn.execute(
            "UPDATE chat_invite_requests
             SET status = ?2, updated_at_ms = ?3, decided_at_ms = ?3, key_package = x''
             WHERE sender_device_pk = ?1",
            params![sender_device_pk.as_slice(), CHAT_INVITE_DECLINED, now_ms as i64],
        )?;
        Ok(())
    }

    const CONTACT_REQUEST_OUT_SELECT: &str =
        "SELECT target_device_pk, target_user_id, nickname, card_bytes, key_package,
                key_package_hash, created_at_ms, greeting
         FROM chat_contact_requests_out";

    /// Write an outgoing application whole: a newer one replaces the old.
    pub fn chat_put_contact_request(
        &self,
        row: &ChatContactRequestOutRow,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&row.target_device_pk, &row.target_user_id, &row.key_package_hash])?;
        self.conn.execute(
            "INSERT INTO chat_contact_requests_out
                (target_device_pk, target_user_id, nickname, card_bytes, key_package,
                 key_package_hash, created_at_ms, greeting)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(target_device_pk) DO UPDATE SET
                target_user_id = excluded.target_user_id,
                nickname = excluded.nickname,
                card_bytes = excluded.card_bytes,
                key_package = excluded.key_package,
                key_package_hash = excluded.key_package_hash,
                created_at_ms = excluded.created_at_ms,
                greeting = excluded.greeting",
            params![
                row.target_device_pk.as_slice(),
                row.target_user_id.as_slice(),
                &row.nickname,
                &row.card_bytes,
                &row.key_package,
                row.key_package_hash.as_slice(),
                row.created_at_ms as i64,
                &row.greeting,
            ],
        )?;
        Ok(())
    }

    pub fn chat_get_contact_request(
        &self,
        target_device_pk: [u8; 32],
    ) -> Result<Option<ChatContactRequestOutRow>, ClientStoreError> {
        Self::validate_ids(&[&target_device_pk])?;
        Ok(self
            .conn
            .query_row(
                &format!("{} WHERE target_device_pk = ?1", Self::CONTACT_REQUEST_OUT_SELECT),
                params![target_device_pk.as_slice()],
                map_contact_request_out,
            )
            .optional()?)
    }

    /// Oldest first: what the resend tick and the list both want.
    pub fn chat_list_contact_requests(
        &self,
    ) -> Result<Vec<ChatContactRequestOutRow>, ClientStoreError> {
        let mut stmt = self.conn.prepare(&format!(
            "{} ORDER BY created_at_ms, target_device_pk",
            Self::CONTACT_REQUEST_OUT_SELECT
        ))?;
        let rows = stmt
            .query_map([], map_contact_request_out)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn chat_delete_contact_request(
        &self,
        target_device_pk: [u8; 32],
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&target_device_pk])?;
        self.conn.execute(
            "DELETE FROM chat_contact_requests_out WHERE target_device_pk = ?1",
            params![target_device_pk.as_slice()],
        )?;
        Ok(())
    }

    pub fn chat_contact_request_count(&self) -> Result<u64, ClientStoreError> {
        Ok(self.conn.query_row(
            "SELECT COUNT(*) FROM chat_contact_requests_out",
            [],
            |row| row.get::<_, i64>(0).map(|n| n as u64),
        )?)
    }

    pub fn chat_delete_invite_request(
        &self,
        sender_device_pk: [u8; 32],
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&sender_device_pk])?;
        self.conn.execute(
            "DELETE FROM chat_invite_requests WHERE sender_device_pk = ?1",
            params![sender_device_pk.as_slice()],
        )?;
        Ok(())
    }

    pub fn chat_count_pending_invite_requests(&self) -> Result<u64, ClientStoreError> {
        Ok(self.conn.query_row(
            "SELECT COUNT(*) FROM chat_invite_requests WHERE status = ?1",
            params![CHAT_INVITE_PENDING],
            |row| row.get::<_, i64>(0).map(|n| n as u64),
        )?)
    }

    /// Keep only the newest `keep` pending rows (a flood guard). Decided
    /// rows are never trimmed.
    pub fn chat_trim_invite_requests(&self, keep: usize) -> Result<(), ClientStoreError> {
        self.conn.execute(
            "DELETE FROM chat_invite_requests
             WHERE status = ?1 AND sender_device_pk NOT IN (
                 SELECT sender_device_pk FROM chat_invite_requests
                 WHERE status = ?1 ORDER BY created_at_ms DESC, sender_device_pk LIMIT ?2)",
            params![CHAT_INVITE_PENDING, keep as i64],
        )?;
        Ok(())
    }

    /// Clear the chat history of the named groups (spec 2026-11-28 §4):
    /// their rows in `chat_outbound` — their `chat_media` bytes cascade
    /// with them — and the acks of those rows, nothing else. The acks go
    /// first: once the rows are gone their message ids cannot be found.
    /// A group without rows, or an empty list, changes nothing and
    /// answers zero.
    pub fn chat_clear_history(
        &self,
        group_ids: &[[u8; 32]],
    ) -> Result<ChatClearStats, ClientStoreError> {
        if group_ids.is_empty() {
            return Ok(ChatClearStats::default());
        }
        let placeholders = (1..=group_ids.len()).map(|n| format!("?{n}")).collect::<Vec<_>>().join(", ");
        let ids = || group_ids.iter().map(|id| id.as_slice());
        let tx = self.conn.unchecked_transaction()?;
        let stats = tx.query_row(
            &format!(
                "SELECT COUNT(*), COALESCE(SUM(LENGTH(o.body) + COALESCE(LENGTH(m.bytes), 0)
                     + COALESCE(CASE WHEN a.transfer_state = 3 THEN a.plain_size ELSE 0 END, 0)), 0)
                 FROM chat_outbound o
                 LEFT JOIN chat_media m ON m.local_seq = o.local_seq
                 LEFT JOIN chat_attachments a ON a.local_seq = o.local_seq
                 WHERE o.group_id IN ({placeholders})"
            ),
            params_from_iter(ids()),
            |row| {
                Ok(ChatClearStats {
                    messages: row.get::<_, i64>(0)? as u64,
                    bytes: row.get::<_, i64>(1)? as u64,
                })
            },
        )?;
        tx.execute(
            &format!(
                "DELETE FROM chat_acks WHERE message_id IN
                 (SELECT message_id FROM chat_outbound WHERE group_id IN ({placeholders}))"
            ),
            params_from_iter(ids()),
        )?;
        tx.execute(
            &format!("DELETE FROM chat_outbound WHERE group_id IN ({placeholders})"),
            params_from_iter(ids()),
        )?;
        tx.commit()?;
        Ok(stats)
    }

    /// The file ids of the named groups' attachments, sorted. The caller
    /// reads them **before** `chat_clear_history` takes the rows, then
    /// deletes the files they name (docs/15 §6.2).
    pub fn chat_attachment_files(&self, group_ids: &[[u8; 32]]) -> Result<Vec<String>, ClientStoreError> {
        if group_ids.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = (1..=group_ids.len()).map(|n| format!("?{n}")).collect::<Vec<_>>().join(", ");
        let mut stmt = self.conn.prepare(&format!(
            "SELECT a.file_id FROM chat_attachments a
             WHERE a.local_seq IN (SELECT local_seq FROM chat_outbound WHERE group_id IN ({placeholders}))
             ORDER BY a.file_id"
        ))?;
        let rows = stmt
            .query_map(params_from_iter(group_ids.iter().map(|id| id.to_vec())), |row| row.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// The file id of every attachment row, sorted: what startup
    /// recovery checks the directory against (docs/15 §6.6).
    pub fn chat_attachment_file_ids(&self) -> Result<Vec<String>, ClientStoreError> {
        let mut stmt = self.conn.prepare("SELECT file_id FROM chat_attachments ORDER BY file_id")?;
        let rows = stmt.query_map([], |row| row.get(0))?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Take a conversation off the chats list, or put it back (spec §3.2).
    /// False when there is no row to flag; true otherwise, whether or not
    /// the flag already had that value.
    pub fn chat_set_hidden(
        &self,
        group_id: [u8; 32],
        hidden: bool,
    ) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let flagged = self.conn.execute(
            "UPDATE chat_conversations SET hidden = ?2 WHERE group_id = ?1",
            params![group_id.as_slice(), hidden as i64],
        )?;
        Ok(flagged > 0)
    }

    /// Rows and bytes per group that has any (spec §3.4): the bodies plus
    /// their inline media bytes, not indexes, acks or page overhead.
    pub fn chat_usage(&self) -> Result<Vec<ChatUsage>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT o.group_id, COUNT(*), COALESCE(SUM(LENGTH(o.body) + COALESCE(LENGTH(m.bytes), 0)
                 + COALESCE(CASE WHEN a.transfer_state = 3 THEN a.plain_size ELSE 0 END, 0)), 0)
             FROM chat_outbound o
             LEFT JOIN chat_media m ON m.local_seq = o.local_seq
             LEFT JOIN chat_attachments a ON a.local_seq = o.local_seq
             WHERE o.kind = 0 GROUP BY o.group_id ORDER BY o.group_id",
        )?;
        let rows = stmt
            .query_map([], |row| {
                let bytes: Vec<u8> = row.get(0)?;
                Ok(ChatUsage {
                    group_id: bytes.try_into().map_err(|_| {
                        rusqlite::Error::InvalidColumnType(0, "group_id".into(), rusqlite::types::Type::Blob)
                    })?,
                    messages: row.get::<_, i64>(1)? as u64,
                    bytes: row.get::<_, i64>(2)? as u64,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Add a custom sticker; `false` when the digest was already in the
    /// library (that row is kept as it was). Answers the sticker's id
    /// either way.
    pub fn sticker_add(
        &self,
        sha256: &[u8; 32],
        mime: &str,
        width: u32,
        height: u32,
        bytes: &[u8],
        now_ms: u64,
    ) -> Result<(i64, bool), ClientStoreError> {
        let added = self.conn.execute(
            "INSERT OR IGNORE INTO chat_stickers (sha256, mime, width, height, bytes, added_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![sha256.as_slice(), mime, width as i64, height as i64, bytes, now_ms as i64],
        )? > 0;
        let sticker_id = self.conn.query_row(
            "SELECT sticker_id FROM chat_stickers WHERE sha256 = ?1",
            params![sha256.as_slice()],
            |row| row.get(0),
        )?;
        Ok((sticker_id, added))
    }

    /// The library, oldest first; no bytes.
    pub fn sticker_list(&self) -> Result<Vec<ChatStickerMeta>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT sticker_id, sha256, mime, width, height, added_at_ms
             FROM chat_stickers ORDER BY added_at_ms, sticker_id",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(ChatStickerMeta {
                    sticker_id: row.get(0)?,
                    sha256: row.get(1)?,
                    mime: row.get(2)?,
                    width: row.get::<_, i64>(3)? as u32,
                    height: row.get::<_, i64>(4)? as u32,
                    added_at_ms: row.get::<_, i64>(5)? as u64,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// One sticker's bytes.
    pub fn sticker_get(&self, sticker_id: i64) -> Result<Option<ChatStickerRow>, ClientStoreError> {
        self.conn
            .query_row(
                "SELECT sticker_id, mime, width, height, bytes FROM chat_stickers WHERE sticker_id = ?1",
                params![sticker_id],
                sticker_row_of,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Take a sticker out; false when it was already gone.
    pub fn sticker_remove(&self, sticker_id: i64) -> Result<bool, ClientStoreError> {
        let gone = self.conn.execute(
            "DELETE FROM chat_stickers WHERE sticker_id = ?1",
            params![sticker_id],
        )?;
        Ok(gone > 0)
    }

    /// The bytes the database takes on disk right now: the store file plus
    /// its WAL (spec §3.4, ★2). None for a store that has no file.
    pub fn db_bytes(&self) -> Result<Option<u64>, ClientStoreError> {
        let Some(path) = self.file_path() else {
            return Ok(None);
        };
        let mut total = 0u64;
        for suffix in ["", "-wal"] {
            let file = PathBuf::from(format!("{path}{suffix}"));
            match std::fs::metadata(&file) {
                Ok(meta) => total += meta.len(),
                // A WAL that was never written, or folded back already.
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
        Ok(Some(total))
    }

    /// A pragma site on the live store, next to ocn-chat's backup
    /// pre-export checkpoint (spec §4): fold the WAL back, rebuild the
    /// file without its free pages, fold again. The journal mode stays
    /// WAL. Not a transaction: a failure half way leaves a consistent,
    /// only partly compacted, database. The `busy`
    /// column of the checkpoint result is ignored: a checkpoint that
    /// cannot complete because another connection holds a read lock still
    /// answers `Ok(())`; the WAL is left for the next attempt and
    /// `db_bytes` keeps reporting the true size.
    pub fn compact(&self) -> Result<(), ClientStoreError> {
        self.conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
        self.conn.execute_batch("VACUUM")?;
        self.conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
        Ok(())
    }

    /// The store's file path; None for an in-memory or temporary store
    /// (SQLite reports those as an empty name).
    fn file_path(&self) -> Option<String> {
        match self.conn.path() {
            Some(path) if !path.is_empty() => Some(path.to_string()),
            _ => None,
        }
    }

    pub fn chat_insert_outbound(
        &self,
        group_id: [u8; 32],
        message_id: [u8; 32],
        body: &[u8],
        state: u8,
        now_ms: u64,
    ) -> Result<u64, ClientStoreError> {
        self.chat_insert_outbound_of_kind(
            group_id,
            message_id,
            body,
            CHAT_ROW_KIND_CHAT,
            state,
            now_ms,
        )
    }

    /// `chat_insert_outbound` for a row that is not a chat message (the
    /// "invite accepted" notice: `kind` 1, an empty body).
    pub fn chat_insert_outbound_of_kind(
        &self,
        group_id: [u8; 32],
        message_id: [u8; 32],
        body: &[u8],
        kind: u8,
        state: u8,
        now_ms: u64,
    ) -> Result<u64, ClientStoreError> {
        Self::validate_ids(&[&group_id, &message_id])?;
        // An empty body is the notice's shape; a message has one.
        if kind == CHAT_ROW_KIND_CHAT {
            Self::validate_ids(&[body])?;
        }
        self.conn.execute(
            "INSERT INTO chat_outbound (group_id, message_id, body, state, created_at_ms, updated_at_ms, kind)
             VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?6)",
            params![
                group_id.as_slice(),
                message_id.as_slice(),
                body,
                state as i64,
                now_ms as i64,
                kind as i64,
            ],
        )?;
        Ok(self.conn.last_insert_rowid() as u64)
    }

    /// Keep the sealed envelope beside its row, for the retries.
    pub fn chat_set_outbound_envelope(
        &self,
        local_seq: u64,
        envelope: &[u8],
    ) -> Result<(), ClientStoreError> {
        self.conn.execute(
            "UPDATE chat_outbound SET envelope = ?2 WHERE local_seq = ?1",
            params![local_seq as i64, envelope],
        )?;
        Ok(())
    }

    /// A row sent again under a new wire id (a re-seal): the id, the
    /// envelope, and the time of the change.
    pub fn chat_set_outbound_message(
        &self,
        local_seq: u64,
        message_id: [u8; 32],
        envelope: &[u8],
        now_ms: u64,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&message_id])?;
        self.conn.execute(
            "UPDATE chat_outbound
             SET message_id = ?2, envelope = ?3, updated_at_ms = ?4
             WHERE local_seq = ?1",
            params![local_seq as i64, message_id.as_slice(), envelope, now_ms as i64],
        )?;
        Ok(())
    }

    /// The own sends still in flight (R0), oldest first: what the tick
    /// sends again.
    pub fn chat_list_sending(&self) -> Result<Vec<ChatOutboundRow>, ClientStoreError> {
        self.chat_outbound_where(&format!("state = 0 AND sender_device_pk IS NULL AND {NOT_UPLOADING_SQL}"), [])
    }

    /// Fail every own send in flight (R0) whose last change is older than
    /// `cutoff_ms`: nobody took it within the retry window. Returns the
    /// `(group, local_seq)` pairs that failed, oldest first.
    pub fn chat_fail_stale_sending(
        &self,
        cutoff_ms: u64,
        now_ms: u64,
    ) -> Result<Vec<([u8; 32], u64)>, ClientStoreError> {
        let tx = self.conn.unchecked_transaction()?;
        let failed: Vec<([u8; 32], u64)> = {
            let mut stmt = tx.prepare(&format!(
                "SELECT group_id, local_seq FROM chat_outbound
                 WHERE state = 0 AND sender_device_pk IS NULL AND {NOT_UPLOADING_SQL} AND updated_at_ms < ?1
                 ORDER BY local_seq"
            ))?;
            let rows = stmt
                .query_map(params![cutoff_ms as i64], |row| {
                    Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)? as u64))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            rows.into_iter()
                .map(|(group_id, local_seq)| (group_id.as_slice().try_into().unwrap(), local_seq))
                .collect()
        };
        tx.execute(
            &format!(
                "UPDATE chat_outbound SET state = 3, updated_at_ms = ?1
                 WHERE state = 0 AND sender_device_pk IS NULL AND {NOT_UPLOADING_SQL} AND updated_at_ms < ?2"
            ),
            params![now_ms as i64, cutoff_ms as i64],
        )?;
        tx.commit()?;
        Ok(failed)
    }

    fn chat_outbound_where(&self, cond: &str, params: impl rusqlite::Params) -> Result<Vec<ChatOutboundRow>, ClientStoreError> {
        let sql = format!(
            "SELECT local_seq, group_id, message_id, body, state, sender_device_pk, created_at_ms, updated_at_ms, envelope, kind
             FROM chat_outbound WHERE {cond} ORDER BY local_seq"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params, chat_outbound_row)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// Remember that every relay refused this conversation's ticket as
    /// invalid or expired. Returns whether it was news.
    pub fn chat_ticket_refuse(&self, group_id: [u8; 32]) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let inserted = self.conn.execute(
            "INSERT OR IGNORE INTO chat_ticket_refused (group_id) VALUES (?1)",
            params![group_id.as_slice()],
        )?;
        Ok(inserted > 0)
    }

    /// Whether every relay refused this conversation's ticket.
    pub fn chat_ticket_is_refused(&self, group_id: [u8; 32]) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let n: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM chat_ticket_refused WHERE group_id = ?1",
            params![group_id.as_slice()],
            |row| row.get(0),
        )?;
        Ok(n > 0)
    }

    /// Forget the refusal (a ticket was installed). Returns whether there was one.
    pub fn chat_ticket_clear(&self, group_id: [u8; 32]) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let deleted = self.conn.execute(
            "DELETE FROM chat_ticket_refused WHERE group_id = ?1",
            params![group_id.as_slice()],
        )?;
        Ok(deleted > 0)
    }

    /// Persist a delivered inbound message at R4 with its sender's device
    /// key — the durable direction record the history view reads after a
    /// restart.
    pub fn chat_insert_inbound(
        &self,
        group_id: [u8; 32],
        message_id: [u8; 32],
        body: &[u8],
        sender_device_pk: &[u8; 32],
        now_ms: u64,
    ) -> Result<u64, ClientStoreError> {
        self.chat_insert_inbound_of_kind(
            group_id,
            message_id,
            body,
            CHAT_ROW_KIND_CHAT,
            sender_device_pk,
            now_ms,
        )
    }

    /// `chat_insert_inbound` for a row that is not a chat message (the
    /// peer's "invite accepted" notice: `kind` 1, an empty body).
    #[allow(clippy::too_many_arguments)]
    pub fn chat_insert_inbound_of_kind(
        &self,
        group_id: [u8; 32],
        message_id: [u8; 32],
        body: &[u8],
        kind: u8,
        sender_device_pk: &[u8; 32],
        now_ms: u64,
    ) -> Result<u64, ClientStoreError> {
        Self::validate_ids(&[&group_id, &message_id, sender_device_pk])?;
        if kind == CHAT_ROW_KIND_CHAT {
            Self::validate_ids(&[body])?;
        }
        self.conn.execute(
            "INSERT INTO chat_outbound
                (group_id, message_id, body, state, sender_device_pk, created_at_ms, updated_at_ms, kind)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7)",
            params![
                group_id.as_slice(),
                message_id.as_slice(),
                body,
                4i64, // R4 per ocn-chat::state — delivered inbound
                sender_device_pk.as_slice(),
                now_ms as i64,
                kind as i64,
            ],
        )?;
        Ok(self.conn.last_insert_rowid() as u64)
    }

    /// An own send that carries inline media (V1.3 spec §6): the
    /// empty-bodied kind 0 row and its `chat_media` row in one
    /// transaction — the second write failing must not leave an empty row
    /// behind. Answers the row's `local_seq`.
    pub fn chat_insert_outbound_media(
        &self,
        group_id: [u8; 32],
        message_id: [u8; 32],
        media: &ChatMediaRow,
        state: u8,
        now_ms: u64,
    ) -> Result<u64, ClientStoreError> {
        Self::validate_ids(&[&group_id, &message_id])?;
        let tx = self.conn.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO chat_outbound (group_id, message_id, body, state, created_at_ms, updated_at_ms, kind)
             VALUES (?1, ?2, x'', ?3, ?4, ?4, 0)",
            params![group_id.as_slice(), message_id.as_slice(), state as i64, now_ms as i64],
        )?;
        let local_seq = tx.last_insert_rowid() as u64;
        insert_media(&tx, local_seq, media)?;
        tx.commit()?;
        Ok(local_seq)
    }

    /// `chat_insert_inbound_media`: the peer's media message, landed at R4
    /// like any inbound row, bytes beside it.
    pub fn chat_insert_inbound_media(
        &self,
        group_id: [u8; 32],
        message_id: [u8; 32],
        media: &ChatMediaRow,
        sender_device_pk: &[u8; 32],
        now_ms: u64,
    ) -> Result<u64, ClientStoreError> {
        Self::validate_ids(&[&group_id, &message_id, sender_device_pk])?;
        let tx = self.conn.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO chat_outbound
                (group_id, message_id, body, state, sender_device_pk, created_at_ms, updated_at_ms, kind)
             VALUES (?1, ?2, x'', 4, ?3, ?4, ?4, 0)",
            params![group_id.as_slice(), message_id.as_slice(), sender_device_pk.as_slice(), now_ms as i64],
        )?;
        let local_seq = tx.last_insert_rowid() as u64;
        insert_media(&tx, local_seq, media)?;
        tx.commit()?;
        Ok(local_seq)
    }

    /// One media message's bytes, or None when the row carries none.
    pub fn chat_get_media(&self, local_seq: u64) -> Result<Option<ChatMediaRow>, ClientStoreError> {
        self.conn
            .query_row(
                &format!("{MEDIA_SELECT} WHERE local_seq = ?1"),
                params![local_seq as i64],
                media_row_of,
            )
            .optional()
            .map_err(Into::into)
    }

    /// The media rows of the conversation inside `window`, bytes left
    /// behind, in row order.
    pub fn chat_list_media_meta(
        &self,
        group_id: [u8; 32],
        window: ChatRowWindow,
    ) -> Result<Vec<ChatMediaMeta>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let (filter, bounds) = window.filter(2, "o.local_seq");
        let sql = format!(
            "SELECT m.local_seq, m.kind, m.mime, m.width, m.height, m.duration_ms
             FROM chat_media m JOIN chat_outbound o ON o.local_seq = m.local_seq
             WHERE o.group_id = ?1{filter} ORDER BY m.local_seq"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(params_from_iter(std::iter::once(rusqlite::types::Value::Blob(group_id.to_vec())).chain(bounds)), |row| {
                Ok(ChatMediaMeta {
                    local_seq: row.get::<_, i64>(0)? as u64,
                    kind: row.get::<_, i64>(1)? as i32,
                    mime: row.get(2)?,
                    width: row.get::<_, i64>(3)? as u32,
                    height: row.get::<_, i64>(4)? as u32,
                    duration_ms: row.get::<_, i64>(5)? as u32,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// An own send that carries an attachment (docs/15 §6.3): the
    /// empty-bodied kind 0 row at R0 with a placeholder `message_id`, and
    /// its `chat_attachments` row at UPLOADING, in one transaction. The
    /// placeholder id is replaced once the file is uploaded and the
    /// message sealed (`chat_set_outbound_message`). Answers `local_seq`.
    pub fn chat_insert_outbound_attachment(
        &self,
        group_id: [u8; 32],
        message_id: [u8; 32],
        file_id: &str,
        meta: &[u8],
        plain_size: u64,
        now_ms: u64,
    ) -> Result<u64, ClientStoreError> {
        Self::validate_ids(&[&group_id, &message_id])?;
        validate_file_id(file_id)?;
        let tx = self.conn.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO chat_outbound (group_id, message_id, body, state, created_at_ms, updated_at_ms, kind)
             VALUES (?1, ?2, x'', 0, ?3, ?3, 0)",
            params![group_id.as_slice(), message_id.as_slice(), now_ms as i64],
        )?;
        let local_seq = tx.last_insert_rowid() as u64;
        insert_attachment(&tx, local_seq, file_id, meta, plain_size, ATTACHMENT_UPLOADING, now_ms)?;
        tx.commit()?;
        Ok(local_seq)
    }

    /// The peer's attachment message (docs/15 §6.4): landed at R4 like any
    /// inbound row, the file still out on the relays (REMOTE).
    #[allow(clippy::too_many_arguments)]
    pub fn chat_insert_inbound_attachment(
        &self,
        group_id: [u8; 32],
        message_id: [u8; 32],
        file_id: &str,
        meta: &[u8],
        plain_size: u64,
        sender_device_pk: &[u8; 32],
        now_ms: u64,
    ) -> Result<u64, ClientStoreError> {
        Self::validate_ids(&[&group_id, &message_id, sender_device_pk])?;
        validate_file_id(file_id)?;
        let tx = self.conn.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO chat_outbound
                (group_id, message_id, body, state, sender_device_pk, created_at_ms, updated_at_ms, kind)
             VALUES (?1, ?2, x'', 4, ?3, ?4, ?4, 0)",
            params![group_id.as_slice(), message_id.as_slice(), sender_device_pk.as_slice(), now_ms as i64],
        )?;
        let local_seq = tx.last_insert_rowid() as u64;
        insert_attachment(&tx, local_seq, file_id, meta, plain_size, ATTACHMENT_REMOTE, now_ms)?;
        tx.commit()?;
        Ok(local_seq)
    }

    /// One attachment row, or None when the row carries none.
    pub fn chat_get_attachment(&self, local_seq: u64) -> Result<Option<ChatAttachmentRow>, ClientStoreError> {
        self.conn
            .query_row(
                &format!("{ATTACHMENT_SELECT} WHERE local_seq = ?1"),
                params![local_seq as i64],
                attachment_row_of,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Move an attachment to `transfer_state` with its progress and its
    /// failure code (0 when none). False when there is no such row.
    pub fn chat_set_attachment_state(
        &self,
        local_seq: u64,
        transfer_state: i32,
        transferred_bytes: u64,
        fail_code: i32,
        now_ms: u64,
    ) -> Result<bool, ClientStoreError> {
        let changed = self.conn.execute(
            "UPDATE chat_attachments
             SET transfer_state = ?2, transferred_bytes = ?3, fail_code = ?4, updated_at_ms = ?5
             WHERE local_seq = ?1",
            params![local_seq as i64, transfer_state, transferred_bytes as i64, fail_code, now_ms as i64],
        )?;
        Ok(changed > 0)
    }

    /// Replace the meta an attachment row keeps: the upload wrote the
    /// locations and the expiry into it. False when there is no such row.
    pub fn chat_set_attachment_meta(
        &self,
        local_seq: u64,
        meta: &[u8],
        now_ms: u64,
    ) -> Result<bool, ClientStoreError> {
        let changed = self.conn.execute(
            "UPDATE chat_attachments SET meta = ?2, updated_at_ms = ?3 WHERE local_seq = ?1",
            params![local_seq as i64, meta, now_ms as i64],
        )?;
        Ok(changed > 0)
    }

    /// Every attachment in `transfer_state`, oldest first: what startup
    /// recovery and the transfer pump read.
    pub fn chat_list_attachments_in_state(
        &self,
        transfer_state: i32,
    ) -> Result<Vec<ChatAttachmentRow>, ClientStoreError> {
        let mut stmt = self
            .conn
            .prepare(&format!("{ATTACHMENT_SELECT} WHERE transfer_state = ?1 ORDER BY local_seq"))?;
        let rows = stmt
            .query_map(params![transfer_state], attachment_row_of)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// The attachment rows of the conversation inside `window`, in row
    /// order.
    pub fn chat_list_attachment_meta(
        &self,
        group_id: [u8; 32],
        window: ChatRowWindow,
    ) -> Result<Vec<ChatAttachmentMeta>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let (filter, bounds) = window.filter(2, "o.local_seq");
        let sql = format!(
            "SELECT a.local_seq, a.meta, a.transfer_state, a.transferred_bytes, a.fail_code
             FROM chat_attachments a JOIN chat_outbound o ON o.local_seq = a.local_seq
             WHERE o.group_id = ?1{filter} ORDER BY a.local_seq"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt
            .query_map(
                params_from_iter(
                    std::iter::once(rusqlite::types::Value::Blob(group_id.to_vec())).chain(bounds),
                ),
                |row| {
                    Ok(ChatAttachmentMeta {
                        local_seq: row.get::<_, i64>(0)? as u64,
                        meta: row.get(1)?,
                        transfer_state: row.get::<_, i64>(2)? as i32,
                        transferred_bytes: row.get::<_, i64>(3)? as u64,
                        fail_code: row.get::<_, i64>(4)? as i32,
                    })
                },
            )?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn chat_get_outbound(&self, local_seq: u64) -> Result<Option<ChatOutboundRow>, ClientStoreError> {
        self.conn
            .query_row(
                "SELECT local_seq, group_id, message_id, body, state, sender_device_pk, created_at_ms, updated_at_ms, envelope, kind
                 FROM chat_outbound WHERE local_seq = ?1",
                params![local_seq as i64],
                chat_outbound_row,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn chat_set_outbound_state(
        &self,
        local_seq: u64,
        state: u8,
        now_ms: u64,
    ) -> Result<(), ClientStoreError> {
        self.conn.execute(
            "UPDATE chat_outbound SET state = ?2, updated_at_ms = ?3 WHERE local_seq = ?1",
            params![local_seq as i64, state as i64, now_ms as i64],
        )?;
        Ok(())
    }

    /// Outbound row lookup by wire message_id (ack referencing; at most one
    /// row per (group, message_id) in practice — first match returned).
    pub fn chat_get_outbound_by_message(
        &self,
        message_id: [u8; 32],
    ) -> Result<Option<ChatOutboundRow>, ClientStoreError> {
        Self::validate_ids(&[&message_id])?;
        self.conn
            .query_row(
                "SELECT local_seq, group_id, message_id, body, state, sender_device_pk, created_at_ms, updated_at_ms, envelope, kind
                 FROM chat_outbound WHERE message_id = ?1 ORDER BY local_seq LIMIT 1",
                params![message_id.as_slice()],
                chat_outbound_row,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn chat_list_outbound(&self, group_id: [u8; 32]) -> Result<Vec<ChatOutboundRow>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        self.chat_outbound_where("group_id = ?1", params![group_id.as_slice()])
    }

    /// `chat_list_outbound` without the sealed envelopes, inside `window`,
    /// oldest first: the timeline reads this (V1.3 spec §6), a page at a
    /// time, so opening a conversation neither pulls every envelope nor
    /// every row out of the database.
    pub fn chat_list_outbound_light(
        &self,
        group_id: [u8; 32],
        window: ChatRowWindow,
    ) -> Result<Vec<ChatOutboundRow>, ClientStoreError> {
        Self::validate_ids(&[&group_id])?;
        let (filter, bounds) = window.filter(2, "local_seq");
        // A page takes the newest rows of its window and is read back
        // oldest first, like every timeline.
        let limit = window.limit.map(|limit| format!(" LIMIT {}", limit.max(1))).unwrap_or_default();
        let sql = format!(
            "SELECT local_seq, group_id, message_id, body, state, sender_device_pk, created_at_ms, updated_at_ms, NULL, kind
             FROM chat_outbound WHERE group_id = ?1{filter} ORDER BY local_seq DESC{limit}"
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt
            .query_map(params_from_iter(std::iter::once(rusqlite::types::Value::Blob(group_id.to_vec())).chain(bounds)), chat_outbound_row)?
            .collect::<Result<Vec<_>, _>>()?;
        rows.reverse();
        Ok(rows)
    }

    /// Record a delivery ack. Returns true when the (message_id, member)
    /// pair is new — false means the ack was a duplicate and the ack count
    /// must not grow.
    pub fn chat_add_ack(
        &self,
        message_id: [u8; 32],
        member_device_pk: [u8; 32],
    ) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&message_id, &member_device_pk])?;
        let inserted = self.conn.execute(
            "INSERT OR IGNORE INTO chat_acks (message_id, member_device_pk)
             VALUES (?1, ?2)",
            params![message_id.as_slice(), member_device_pk.as_slice()],
        )?;
        Ok(inserted == 1)
    }

    pub fn chat_count_acks(&self, message_id: [u8; 32]) -> Result<u64, ClientStoreError> {
        Self::validate_ids(&[&message_id])?;
        let n: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM chat_acks WHERE message_id = ?1",
            params![message_id.as_slice()],
            |r| r.get(0),
        )?;
        Ok(n as u64)
    }

    pub fn chat_list_acks(&self, message_id: [u8; 32]) -> Result<Vec<[u8; 32]>, ClientStoreError> {
        Self::validate_ids(&[&message_id])?;
        let mut stmt = self.conn.prepare(
            "SELECT member_device_pk FROM chat_acks WHERE message_id = ?1",
        )?;
        let rows = stmt
            .query_map(params![message_id.as_slice()], |row| row.get(0))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn relay_pref_upsert(
        &self,
        peer_id: [u8; 32],
        label: Option<&str>,
        blocked: bool,
        now_ms: u64,
    ) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&peer_id])?;
        self.conn.execute(
            "INSERT INTO relay_prefs (peer_id, label, blocked, added_at_ms)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(peer_id) DO UPDATE SET
                label = COALESCE(excluded.label, label),
                blocked = excluded.blocked",
            params![peer_id.as_slice(), label, blocked as i64, now_ms as i64],
        )?;
        Ok(())
    }

    /// Forget a relay's saved row (the panel's Remove). A row that is not
    /// there is fine: the end state is the same.
    pub fn relay_pref_delete(&self, peer_id: [u8; 32]) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&peer_id])?;
        self.conn
            .execute("DELETE FROM relay_prefs WHERE peer_id = ?1", params![peer_id.as_slice()])?;
        Ok(())
    }

    pub fn relay_prefs(&self) -> Result<Vec<RelayPrefRow>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT peer_id, label, blocked, added_at_ms FROM relay_prefs ORDER BY added_at_ms",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(RelayPrefRow {
                    peer_id: row.get(0)?,
                    label: row.get(1)?,
                    blocked: row.get::<_, i64>(2)? != 0,
                    added_at_ms: row.get::<_, i64>(3)? as u64,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::mls_store_tests::conversation;

    fn cursor(relay: u8, route: u8) -> CursorRecord {
        CursorRecord {
            relay_id: vec![relay; 8], route_id: vec![route; 32], sync_id: vec![9; 16],
            high_watermark: 100, scan_sequence: 42, sync_complete: true, cache_gap: true,
            gap_through_sequence: Some(12), updated_at_ms: 1000,
        }
    }

    fn dedup(id: u8) -> DedupRecord {
        DedupRecord { message_id: vec![id; 32], route_id: vec![7; 32], first_relay_id: vec![1; 8], processed_at_ms: 1, expires_at_ms: 2 }
    }

    #[test]
    fn cursor_round_trips_all_fields() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let expected = cursor(1, 2);
        store.upsert_cursor(&expected).unwrap();
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap(), Some(expected));
    }

    #[test]
    fn pending_invite_round_trips_and_deletes() {
        let store = ClientStore::open_in_memory().unwrap();
        let row = ChatPendingInviteRow {
            group_id: [4u8; 32],
            invite_route_id: [9u8; 32],
            peer_user_id: [1u8; 32],
            mls_payload: vec![7u8; 48],
            invite_ticket: vec![6u8; 32],
            created_at_ms: 1_800_000_000_000,
            sender_card: Vec::new(),
        };
        store.chat_upsert_pending_invite(&row).unwrap();
        assert_eq!(store.chat_list_pending_invites().unwrap(), vec![row.clone()]);
        // Upsert replaces (a rescan of the same peer must not duplicate).
        let mut newer = row.clone();
        newer.mls_payload = vec![8u8; 48];
        store.chat_upsert_pending_invite(&newer).unwrap();
        assert_eq!(store.chat_list_pending_invites().unwrap(), vec![newer.clone()]);
        store.chat_delete_pending_invite([4u8; 32]).unwrap();
        assert!(store.chat_list_pending_invites().unwrap().is_empty());
        // Delete of an unknown group is a no-op, not an error.
        store.chat_delete_pending_invite([4u8; 32]).unwrap();
    }

    #[test]
    fn discard_pending_invite_removes_both_rows_and_nothing_else() {
        // V1.1-A acceptance batch 1 (ruling B7): both rows go in one
        // transaction; whether the group is a pending invite is the
        // caller's check (ocn-chat re-checks before calling).
        let store = ClientStore::open_in_memory().unwrap();
        let created_at_ms = 1_800_000_000_000u64;
        store
            .chat_upsert_pending_invite(&ChatPendingInviteRow {
                group_id: [4u8; 32],
                invite_route_id: [9u8; 32],
                peer_user_id: [1u8; 32],
                mls_payload: vec![7u8; 48],
                invite_ticket: vec![6u8; 32],
                created_at_ms,
                sender_card: Vec::new(),
            })
            .unwrap();
        let row = |group_id: [u8; 32], pending: bool| ChatConversationRow {
            group_id,
            kind: "dm".into(),
            display_name: None,
            note: None,
            pending_peer: pending,
            created_at_ms,
            peer_user_id: None,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        };
        store.chat_upsert_conversation(&row([4u8; 32], true)).unwrap();
        store.chat_upsert_conversation(&row([5u8; 32], false)).unwrap();

        store.chat_discard_pending_invite([4u8; 32]).unwrap();
        assert!(store.chat_list_pending_invites().unwrap().is_empty());
        assert_eq!(
            store.chat_list_conversations().unwrap(),
            vec![row([5u8; 32], false)],
            "the other conversation is untouched"
        );

        // Only a conversation row: it goes too.
        store.chat_discard_pending_invite([5u8; 32]).unwrap();
        assert!(store.chat_list_conversations().unwrap().is_empty());

        // An unknown group is a no-op, not an error.
        store.chat_discard_pending_invite([6u8; 32]).unwrap();
    }

    fn conversation_row(group_id: [u8; 32], pending: bool) -> ChatConversationRow {
        ChatConversationRow {
            group_id,
            kind: "dm".into(),
            display_name: None,
            note: None,
            pending_peer: pending,
            created_at_ms: 1_800_000_000_000,
            peer_user_id: None,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        }
    }

    fn profile_row(user_id: [u8; 32], updated_at_ms: u64) -> ChatProfileRow {
        ChatProfileRow {
            user_id,
            nickname: "Ada".into(),
            avatar: Some(vec![0xFF, 0xD8, 0xFF]),
            avatar_mime: Some("image/jpeg".into()),
            updated_at_ms,
            received_at_ms: updated_at_ms + 1,
        }
    }

    #[test]
    fn chat_profiles_roundtrip_and_only_newer_wins() {
        let store = ClientStore::open_in_memory().unwrap();
        assert!(store.chat_get_profile([9u8; 32]).unwrap().is_none());
        assert!(store.chat_list_profiles().unwrap().is_empty());

        assert!(store.chat_put_profile_if_newer(&profile_row([9u8; 32], 10)).unwrap());
        assert!(!store.chat_put_profile_if_newer(&profile_row([9u8; 32], 10)).unwrap(), "equal is a replay");
        let held = store.chat_get_profile([9u8; 32]).unwrap().unwrap();
        assert!(!store.chat_put_profile_if_newer(&ChatProfileRow { nickname: "Stale".into(), ..profile_row([9u8; 32], 9) }).unwrap());
        // Nothing was written for the stale call: not the name, not the receive time.
        assert_eq!(store.chat_get_profile([9u8; 32]).unwrap(), Some(held));
        let newer = ChatProfileRow { nickname: "Grace".into(), ..profile_row([9u8; 32], 11) };
        assert!(store.chat_put_profile_if_newer(&newer).unwrap());
        let got = store.chat_get_profile([9u8; 32]).unwrap().unwrap();
        assert_eq!(got.nickname, "Grace");
        assert_eq!(got.avatar.as_deref(), Some(&[0xFF, 0xD8, 0xFF][..]));
        assert_eq!(store.chat_list_profiles().unwrap(), vec![got]);

        store.chat_delete_profile([9u8; 32]).unwrap();
        assert!(store.chat_get_profile([9u8; 32]).unwrap().is_none());
    }

    #[test]
    fn an_absent_profile_row_is_adopted_once() {
        let store = ClientStore::open_in_memory().unwrap();
        assert!(store.chat_put_profile_if_absent(&profile_row([9u8; 32], 0)).unwrap());
        assert!(!store.chat_put_profile_if_absent(&profile_row([9u8; 32], 99)).unwrap());
        assert_eq!(store.chat_get_profile([9u8; 32]).unwrap().unwrap().updated_at_ms, 0);
    }

    #[test]
    fn a_row_written_back_without_the_new_columns_keeps_them() {
        // Review Focus 3: `rename` clones a row, edits the name and upserts
        // the clone. A writer that knows nothing of the new columns must not
        // wipe what is stored.
        let store = ClientStore::open_in_memory().unwrap();
        let mut row = conversation_row([4u8; 32], false);
        row.peer_user_id = Some([9u8; 32]);
        store.chat_upsert_conversation(&row).unwrap();
        assert!(store.chat_set_local_avatar([4u8; 32], Some((&[1, 2, 3], "image/webp")), 77).unwrap());

        let mut naive = conversation_row([4u8; 32], false);
        naive.display_name = Some("Boss".into());
        store.chat_upsert_conversation(&naive).unwrap();

        let got = store.chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert_eq!(got.display_name.as_deref(), Some("Boss"));
        assert_eq!(got.peer_user_id, Some([9u8; 32]));
        assert_eq!(got.local_avatar.as_deref(), Some(&[1, 2, 3][..]));
        assert_eq!(got.local_avatar_mime.as_deref(), Some("image/webp"));
        assert_eq!(got.local_avatar_updated_at_ms, Some(77));

        // Clearing puts all three back to NULL; an unknown row reports false.
        assert!(store.chat_set_local_avatar([4u8; 32], None, 78).unwrap());
        let got = store.chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert!(got.local_avatar.is_none() && got.local_avatar_mime.is_none());
        assert_eq!(got.local_avatar_updated_at_ms, None);
        assert!(!store.chat_set_local_avatar([8u8; 32], None, 78).unwrap());
    }

    #[test]
    fn backfill_sets_the_peer_and_clears_only_the_default_short_id() {
        let store = ClientStore::open_in_memory().unwrap();
        let short_id = "09090909"; // the first four bytes of [9u8; 32], hex
        let mut default_named = conversation_row([4u8; 32], false);
        default_named.display_name = Some(short_id.into());
        let mut remarked = conversation_row([5u8; 32], false);
        remarked.display_name = Some("Alice".into());
        let mut already = conversation_row([6u8; 32], false);
        already.peer_user_id = Some([7u8; 32]);
        already.display_name = Some(short_id.into());
        for row in [&default_named, &remarked, &already] {
            store.chat_upsert_conversation(row).unwrap();
        }

        store.chat_backfill_conversation_peers(&[([4u8; 32], [9u8; 32]), ([5u8; 32], [9u8; 32]), ([6u8; 32], [9u8; 32])]).unwrap();

        let got = store.chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert_eq!(got.peer_user_id, Some([9u8; 32]));
        assert_eq!(got.display_name, None, "the default name was never a remark");
        let got = store.chat_get_conversation([5u8; 32]).unwrap().unwrap();
        assert_eq!(got.display_name.as_deref(), Some("Alice"), "a real remark stays");
        let got = store.chat_get_conversation([6u8; 32]).unwrap().unwrap();
        assert_eq!(got.peer_user_id, Some([7u8; 32]), "a filled peer is not overwritten");
        assert_eq!(got.display_name.as_deref(), Some(short_id), "nor is its name touched");
    }

    #[test]
    fn upgrade_adds_the_profile_table_and_the_conversation_columns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.db");
        {
            // A database as the previous release left it.
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE chat_conversations (
                    group_id BLOB PRIMARY KEY, kind TEXT NOT NULL, display_name TEXT, note TEXT,
                    pending_peer INTEGER NOT NULL DEFAULT 0, created_at_ms INTEGER NOT NULL);
                 INSERT INTO chat_conversations VALUES (
                    x'0404040404040404040404040404040404040404040404040404040404040404',
                    'dm', 'Alice', NULL, 0, 5);",
            )
            .unwrap();
        }

        let store = ClientStore::open(&path).unwrap();

        let row = store.chat_get_conversation([4u8; 32]).unwrap().expect("the row survives");
        assert_eq!(row.display_name.as_deref(), Some("Alice"));
        assert_eq!(row.peer_user_id, None);
        assert!(row.local_avatar.is_none());
        assert!(store.chat_list_profiles().unwrap().is_empty());
        assert!(store.chat_set_local_avatar([4u8; 32], Some((&[0xFF, 0xD8], "image/jpeg")), 7).unwrap());
    }

    #[test]
    fn chat_tables_exist_after_init() {
        let store = ClientStore::open_in_memory().unwrap();
        for table in ["chat_conversations", "chat_outbound", "chat_acks", "relay_prefs", "chat_pending_invites", "chat_profiles", "chat_ticket_refused", "chat_invite_requests"] {
            let n: i64 = store
                .with_conn(|conn| {
                    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                        .map_err(ClientStoreError::Sqlite)
                })
                .unwrap_or_else(|e| panic!("{table}: {e}"));
            assert_eq!(n, 0, "{table} must exist and be empty after init");
        }
    }

    #[test]
    fn upgrade_adds_the_hidden_flag_and_it_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.db");
        {
            // A database as the previous release left it: the V1.1-B
            // columns are there, `hidden` is not.
            let conn = rusqlite::Connection::open(&path).unwrap();
            conn.execute_batch(
                "CREATE TABLE chat_conversations (
                    group_id BLOB PRIMARY KEY, kind TEXT NOT NULL, display_name TEXT, note TEXT,
                    pending_peer INTEGER NOT NULL DEFAULT 0, created_at_ms INTEGER NOT NULL,
                    peer_user_id BLOB, local_avatar BLOB, local_avatar_mime TEXT,
                    local_avatar_updated_at_ms INTEGER);
                 INSERT INTO chat_conversations VALUES (
                    x'0404040404040404040404040404040404040404040404040404040404040404',
                    'dm', 'Alice', NULL, 0, 5, NULL, NULL, NULL, NULL);",
            )
            .unwrap();
        }

        let store = ClientStore::open(&path).unwrap();

        let row = store.chat_get_conversation([4u8; 32]).unwrap().expect("the row survives");
        assert_eq!(row.display_name.as_deref(), Some("Alice"));
        assert!(!row.hidden, "an old row is listed, as before");
        assert!(store.chat_set_hidden([4u8; 32], true).unwrap());
        assert!(store.chat_get_conversation([4u8; 32]).unwrap().unwrap().hidden);
        assert!(store.chat_list_conversation_details().unwrap()[0].conversation.hidden, "the joined read carries it too");
        drop(store);
        let store = ClientStore::open(&path).unwrap();
        assert!(store.chat_get_conversation([4u8; 32]).unwrap().unwrap().hidden, "the flag is in the file");
    }

    #[test]
    fn an_upsert_never_touches_the_hidden_flag() {
        // Review Focus 3: writers clone a row and write it back (a rename,
        // a remark, the pending flip). None of them may bring a removed
        // conversation back.
        let store = ClientStore::open_in_memory().unwrap();
        store.chat_upsert_conversation(&conversation_row([4u8; 32], false)).unwrap();
        assert!(!store.chat_set_hidden([9u8; 32], true).unwrap(), "no row: false");
        assert!(store.chat_set_hidden([4u8; 32], true).unwrap());

        let mut renamed = store.chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert!(renamed.hidden);
        renamed.display_name = Some("Ada".into());
        store.chat_upsert_conversation(&renamed).unwrap();
        // A writer that cloned the row before the removal still knows the
        // flag as false: writing that back must not list the row again.
        let mut stale = conversation_row([4u8; 32], false);
        stale.note = Some("note".into());
        store.chat_upsert_conversation(&stale).unwrap();

        let row = store.chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert!(row.hidden, "only chat_set_hidden moves the flag");
        assert_eq!(row.note.as_deref(), Some("note"));
        assert!(store.chat_set_hidden([4u8; 32], false).unwrap());
        assert!(!store.chat_get_conversation([4u8; 32]).unwrap().unwrap().hidden);
    }

    #[test]
    fn clear_history_removes_only_the_named_groups_rows_and_acks() {
        let mut store = ClientStore::open_in_memory().unwrap();
        for group in [[4u8; 32], [5u8; 32]] {
            store.chat_upsert_conversation(&conversation_row(group, false)).unwrap();
        }
        store.chat_insert_outbound([4u8; 32], [1u8; 32], b"hell", 4, 1).unwrap();
        store.chat_insert_outbound([4u8; 32], [2u8; 32], b"o!!!", 4, 2).unwrap();
        store.chat_insert_outbound([5u8; 32], [3u8; 32], b"keep", 4, 3).unwrap();
        store.chat_add_ack([2u8; 32], [8u8; 32]).unwrap();
        store.chat_add_ack([3u8; 32], [8u8; 32]).unwrap();
        store.upsert_cursor(&cursor(1, 2)).unwrap();
        store.chat_put_profile_if_newer(&profile_row([7u8; 32], 9)).unwrap();

        let stats = store.chat_clear_history(&[[4u8; 32], [6u8; 32]]).unwrap();

        assert_eq!(stats, ChatClearStats { messages: 2, bytes: 8 });
        assert!(store.chat_list_outbound([4u8; 32]).unwrap().is_empty());
        assert_eq!(store.chat_count_acks([2u8; 32]).unwrap(), 0, "the ack of a cleared row goes with it");
        assert_eq!(store.chat_list_outbound([5u8; 32]).unwrap().len(), 1);
        assert_eq!(store.chat_count_acks([3u8; 32]).unwrap(), 1, "another group's ack stays");
        assert_eq!(store.chat_list_conversations().unwrap().len(), 2, "the conversation rows stay");
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap(), Some(cursor(1, 2)));
        assert_eq!(store.chat_list_profiles().unwrap().len(), 1);
        assert_eq!(store.chat_clear_history(&[[6u8; 32]]).unwrap(), ChatClearStats::default(), "a group without rows: zero");
        assert_eq!(store.chat_clear_history(&[]).unwrap(), ChatClearStats::default(), "an empty list: zero");
    }

    #[test]
    fn usage_is_per_group_and_skips_groups_without_rows() {
        let store = ClientStore::open_in_memory().unwrap();
        assert!(store.chat_usage().unwrap().is_empty());
        store.chat_insert_outbound([5u8; 32], [1u8; 32], b"abcd", 4, 1).unwrap();
        store.chat_insert_outbound([4u8; 32], [2u8; 32], b"ab", 4, 1).unwrap();
        store.chat_insert_outbound([4u8; 32], [3u8; 32], b"cde", 4, 1).unwrap();
        store.chat_upsert_conversation(&conversation_row([9u8; 32], false)).unwrap();
        assert_eq!(
            store.chat_usage().unwrap(),
            vec![
                ChatUsage { group_id: [4u8; 32], messages: 2, bytes: 5 },
                ChatUsage { group_id: [5u8; 32], messages: 1, bytes: 4 },
            ],
            "a conversation without rows is not in the answer"
        );
    }

    #[test]
    fn a_row_of_another_kind_keeps_it_and_is_no_message_for_usage() {
        // The "invite accepted" notice (2026-11-29) is a row of kind 1 on
        // both sides: listed with the messages, empty, and not counted as
        // a message by the usage the history manager shows.
        let store = ClientStore::open_in_memory().unwrap();
        store.chat_insert_outbound([4u8; 32], [1u8; 32], b"hi", 4, 1).unwrap();
        let own = store
            .chat_insert_outbound_of_kind([4u8; 32], [2u8; 32], &[], CHAT_ROW_KIND_INVITE_ACCEPTED, 0, 2)
            .unwrap();
        let _theirs = store
            .chat_insert_inbound_of_kind([4u8; 32], [3u8; 32], &[], CHAT_ROW_KIND_INVITE_ACCEPTED, &[9u8; 32], 3)
            .unwrap();
        let rows = store.chat_list_outbound([4u8; 32]).unwrap();
        assert_eq!(rows.iter().map(|r| r.kind).collect::<Vec<_>>(), vec![0, 1, 1]);
        assert_eq!(rows.iter().map(|r| r.sender_device_pk.is_some()).collect::<Vec<_>>(), vec![false, false, true]);
        let kept = store.chat_get_outbound(own).unwrap().unwrap();
        assert_eq!((kept.kind, kept.body.clone()), (CHAT_ROW_KIND_INVITE_ACCEPTED, Vec::new()));
        assert_eq!(
            store.chat_usage().unwrap(),
            vec![ChatUsage { group_id: [4u8; 32], messages: 1, bytes: 2 }],
            "the notice is not a message"
        );
    }

    #[test]
    fn a_pending_invite_row_keeps_the_sender_card() {
        // The inviter's card rides a Welcome and its resends (spec
        // 2026-11-29 §3): stored on the pending-invite row, so a rebuild
        // does not need the inviter's live profile.
        let store = ClientStore::open_in_memory().unwrap();
        let row = ChatPendingInviteRow {
            group_id: [4u8; 32],
            invite_route_id: [9u8; 32],
            peer_user_id: [1u8; 32],
            mls_payload: vec![7u8; 10],
            invite_ticket: vec![5, 6],
            created_at_ms: 7,
            sender_card: vec![0xCA, 0x1D],
        };
        store.chat_upsert_pending_invite(&row).unwrap();
        let read = store.chat_list_pending_invites().unwrap();
        assert!(matches!(read.as_slice(), [r] if r.sender_card == vec![0xCA, 0x1D]));
    }

    fn request_row(pk: u8, status: u8, created_at_ms: u64) -> ChatInviteRequestRow {
        ChatInviteRequestRow {
            sender_device_pk: [pk; 32],
            payload_hash: [pk + 1; 32],
            envelope: vec![pk, 1, 2],
            inviter_user_id: [pk + 2; 32],
            nickname: Some(format!("peer {pk}")),
            created_at_ms,
            updated_at_ms: created_at_ms,
            status,
            kind: CHAT_REQUEST_KIND_WELCOME,
            key_package: Vec::new(),
            decided_at_ms: 0,
            greeting: None,
        }
    }

    #[test]
    fn an_invite_request_keeps_the_greeting_it_was_applied_with() {
        let store = ClientStore::open_in_memory().unwrap();
        let mut row = request_row(6, CHAT_INVITE_PENDING, 10);
        row.kind = CHAT_REQUEST_KIND_CONTACT;
        row.greeting = Some("Ada from the meetup".into());
        store.chat_upsert_invite_request(&row).unwrap();
        let read = store.chat_get_invite_request([6u8; 32]).unwrap().unwrap();
        assert_eq!(read.greeting.as_deref(), Some("Ada from the meetup"));
        // Deciding keeps the words with the record.
        store.chat_set_invite_request_status([6u8; 32], CHAT_INVITE_DECLINED, 20).unwrap();
        let read = store.chat_get_invite_request([6u8; 32]).unwrap().unwrap();
        assert_eq!(read.greeting.as_deref(), Some("Ada from the meetup"));
    }

    #[test]
    fn an_invite_request_goes_pending_then_declined_and_loses_its_envelope() {
        let store = ClientStore::open_in_memory().unwrap();
        assert!(store.chat_get_invite_request([3u8; 32]).unwrap().is_none());
        store.chat_upsert_invite_request(&request_row(3, CHAT_INVITE_PENDING, 10)).unwrap();
        let row = store.chat_get_invite_request([3u8; 32]).unwrap().unwrap();
        assert_eq!((row.status, row.envelope.clone(), row.nickname.as_deref()), (CHAT_INVITE_PENDING, vec![3, 1, 2], Some("peer 3")));
        assert_eq!(store.chat_count_pending_invite_requests().unwrap(), 1);

        store.chat_set_invite_request_status([3u8; 32], CHAT_INVITE_DECLINED, 20).unwrap();
        let row = store.chat_get_invite_request([3u8; 32]).unwrap().unwrap();
        assert_eq!((row.status, row.updated_at_ms), (CHAT_INVITE_DECLINED, 20));
        assert!(row.envelope.is_empty(), "the decision drops the stored Welcome");
        assert_eq!(store.chat_count_pending_invite_requests().unwrap(), 0);

        // An upsert overwrites the whole row.
        store.chat_upsert_invite_request(&request_row(3, CHAT_INVITE_PENDING, 30)).unwrap();
        let row = store.chat_get_invite_request([3u8; 32]).unwrap().unwrap();
        assert_eq!((row.status, row.created_at_ms, row.envelope), (CHAT_INVITE_PENDING, 30, vec![3, 1, 2]));

        store.chat_delete_invite_request([3u8; 32]).unwrap();
        assert!(store.chat_get_invite_request([3u8; 32]).unwrap().is_none());
    }

    #[test]
    fn the_request_list_is_pending_first_newest_first_and_never_accepted() {
        let store = ClientStore::open_in_memory().unwrap();
        for (pk, status, at) in [(1, CHAT_INVITE_DECLINED, 50), (2, CHAT_INVITE_PENDING, 10), (3, CHAT_INVITE_PENDING, 30), (4, CHAT_INVITE_ACCEPTED, 99)] {
            store.chat_upsert_invite_request(&request_row(pk, status, at)).unwrap();
        }
        let listed: Vec<(u8, u64)> = store
            .chat_list_invite_requests()
            .unwrap()
            .iter()
            .map(|r| (r.sender_device_pk[0], r.created_at_ms))
            .collect();
        assert_eq!(listed, vec![(3, 30), (2, 10), (1, 50)]);
    }

    #[test]
    fn trim_drops_the_oldest_pending_rows_only() {
        // Review Focus #3: a flood of requests keeps the newest `keep`
        // pending rows; decisions are never trimmed (they are what keeps a
        // declined sender quiet).
        let store = ClientStore::open_in_memory().unwrap();
        for n in 1..=6u8 {
            store.chat_upsert_invite_request(&request_row(n, CHAT_INVITE_PENDING, n as u64)).unwrap();
        }
        store.chat_upsert_invite_request(&request_row(7, CHAT_INVITE_DECLINED, 1)).unwrap();
        store.chat_trim_invite_requests(3).unwrap();
        let listed: Vec<u8> = store.chat_list_invite_requests().unwrap().iter().map(|r| r.sender_device_pk[0]).collect();
        assert_eq!(listed, vec![6, 5, 4, 7], "pending 6, 5, 4 stay; 1, 2, 3 go; the declined 7 stays");
    }

    #[test]
    fn compact_shrinks_a_file_store_and_keeps_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("store.db");
        let store = ClientStore::open(&path).unwrap();
        let body = vec![b'x'; 4096];
        for n in 0..512u32 {
            store.chat_insert_outbound([4u8; 32], [n as u8; 32], &body, 4, n as u64).unwrap();
        }
        assert!(store.db_bytes().unwrap().unwrap() > 2_000_000, "2 MB of bodies went in");

        store.chat_clear_history(&[[4u8; 32]]).unwrap();
        let before = store.db_bytes().unwrap().unwrap();
        store.compact().unwrap();
        let after = store.db_bytes().unwrap().unwrap();

        assert!(after * 4 < before, "the freed pages leave the file: {before} -> {after}");
        let mode = store
            .with_conn(|conn| {
                conn.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
                    .map_err(ClientStoreError::Sqlite)
            })
            .unwrap();
        assert_eq!(mode, "wal", "compaction does not change the journal mode");
        // Still open for business afterwards.
        store.chat_insert_outbound([4u8; 32], [1u8; 32], b"again", 4, 1).unwrap();
        assert_eq!(store.chat_list_outbound([4u8; 32]).unwrap().len(), 1);
    }

    #[test]
    fn an_in_memory_store_has_no_file_size_and_compacts_anyway() {
        let store = ClientStore::open_in_memory().unwrap();
        assert_eq!(store.db_bytes().unwrap(), None);
        store.chat_insert_outbound([4u8; 32], [1u8; 32], b"x", 4, 1).unwrap();
        store.chat_clear_history(&[[4u8; 32]]).unwrap();
        store.compact().unwrap();
    }

    #[test]
    fn chat_outbound_state_advances_and_acks_are_idempotent() {
        let store = ClientStore::open_in_memory().unwrap();
        let g = [7u8; 32];
        let seq = store
            .chat_insert_outbound(g, [1u8; 32], b"hi", 0, 1_000)
            .unwrap();
        store.chat_set_outbound_state(seq, 1, 2_000).unwrap();
        store.chat_set_outbound_state(seq, 2, 3_000).unwrap();
        let row = store.chat_get_outbound(seq).unwrap().expect("row exists");
        assert_eq!(row.state, 2);
        assert_eq!(row.updated_at_ms, 3_000);
        assert_eq!(row.created_at_ms, 1_000);
        assert_eq!(row.group_id, g);
        assert_eq!(row.body, b"hi");
        // ack idempotence: same (message_id, member) twice -> false on re-insert
        assert!(store.chat_add_ack([1u8; 32], [9u8; 32]).unwrap());
        assert!(!store.chat_add_ack([1u8; 32], [9u8; 32]).unwrap());
        assert_eq!(store.chat_count_acks([1u8; 32]).unwrap(), 1);
        store.chat_add_ack([1u8; 32], [8u8; 32]).unwrap();
        assert_eq!(store.chat_count_acks([1u8; 32]).unwrap(), 2);
        let acks = store.chat_list_acks([1u8; 32]).unwrap();
        assert!(acks.contains(&[9u8; 32]) && acks.contains(&[8u8; 32]));
    }

    #[test]
    fn chat_outbound_lists_per_group_in_seq_order() {
        let store = ClientStore::open_in_memory().unwrap();
        let g = [3u8; 32];
        let s1 = store.chat_insert_outbound(g, [1u8; 32], b"m1", 0, 1_000).unwrap();
        store.chat_insert_outbound(g, [2u8; 32], b"m2", 0, 2_000).unwrap();
        store
            .chat_insert_outbound([4u8; 32], [3u8; 32], b"other", 0, 3_000)
            .unwrap();
        let rows = store.chat_list_outbound(g).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].local_seq, s1);
        assert_eq!(rows[0].body, b"m1");
        assert_eq!(rows[1].body, b"m2");
    }

    #[test]
    fn chat_conversations_upsert_and_sort_newest_first() {
        let store = ClientStore::open_in_memory().unwrap();
        for (i, ts) in [3_000u64, 1_000, 2_000].iter().enumerate() {
            let mut gid = [0u8; 32];
            gid[0] = i as u8;
            store
                .chat_upsert_conversation(&ChatConversationRow {
                    group_id: gid,
                    kind: "dm".into(),
                    display_name: Some("peer".into()),
                    note: None,
                    pending_peer: true,
                    created_at_ms: *ts,
                    peer_user_id: None,
                    local_avatar: None,
                    local_avatar_mime: None,
                    local_avatar_updated_at_ms: None,
                    hidden: false,
                })
                .unwrap();
        }
        // upsert overwrites in place
        let gid0 = [0u8; 32];
        store
            .chat_upsert_conversation(&ChatConversationRow {
                group_id: gid0,
                kind: "dm".into(),
                display_name: None,
                note: Some("renamed".into()),
                pending_peer: false,
                created_at_ms: 3_000,
                peer_user_id: None,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();
        let rows = store.chat_list_conversations().unwrap();
        assert_eq!(rows.len(), 3);
        let times: Vec<u64> = rows.iter().map(|r| r.created_at_ms).collect();
        assert_eq!(times, vec![3_000, 2_000, 1_000]);
        let first = store.chat_get_conversation(gid0).unwrap().unwrap();
        assert_eq!(first.note.as_deref(), Some("renamed"));
        assert!(!first.pending_peer);
        assert_eq!(first.kind, "dm");
        assert!(store.chat_get_conversation([42u8; 32]).unwrap().is_none());
    }

    #[test]
    fn relay_prefs_block_roundtrip() {
        let store = ClientStore::open_in_memory().unwrap();
        // The panel's block button is the only product writer of this
        // table: the first block lands on an empty table and must create
        // the row.
        store.relay_pref_upsert([3u8; 32], None, true, 1_000).unwrap();
        let prefs = store.relay_prefs().unwrap();
        assert_eq!(prefs.len(), 1);
        assert!(prefs[0].blocked);
        assert_eq!(prefs[0].label, None);
        assert_eq!(prefs[0].added_at_ms, 1_000);
        // A label set once survives later block/unblock writes, and the
        // row keeps its original added_at_ms.
        store
            .relay_pref_upsert([3u8; 32], Some("primary"), false, 2_000)
            .unwrap();
        store.relay_pref_upsert([3u8; 32], None, true, 3_000).unwrap();
        let prefs = store.relay_prefs().unwrap();
        assert_eq!(prefs.len(), 1);
        assert!(prefs[0].blocked);
        assert_eq!(prefs[0].label.as_deref(), Some("primary"));
        assert_eq!(prefs[0].added_at_ms, 1_000);
    }

    #[test]
    fn relay_pref_delete_drops_the_row() {
        // The panel lists every saved row, so a relay that went away and
        // was once blocked stays listed until its row goes.
        let store = ClientStore::open_in_memory().unwrap();
        store.relay_pref_upsert([3u8; 32], None, true, 1_000).unwrap();
        store.relay_pref_upsert([4u8; 32], None, false, 2_000).unwrap();

        store.relay_pref_delete([3u8; 32]).unwrap();
        let prefs = store.relay_prefs().unwrap();
        assert_eq!(prefs.len(), 1);
        assert_eq!(prefs[0].peer_id, [4u8; 32]);

        // A row that is not there is not an error: the removal is done.
        store.relay_pref_delete([3u8; 32]).unwrap();
        store.relay_pref_delete([9u8; 32]).unwrap();
        assert_eq!(store.relay_prefs().unwrap().len(), 1);
    }

    #[test]
    fn an_outbound_row_keeps_its_envelope_for_the_retries() {
        // Acceptance 2026-11-28: a send no relay took is sent again from
        // the row — the sealed envelope is what goes out, so it is stored
        // beside the body.
        let store = ClientStore::open_in_memory().unwrap();
        let g = [1u8; 32];
        let seq = store.chat_insert_outbound(g, [7u8; 32], b"hi", 0, 1_000).unwrap();
        assert!(
            store.chat_get_outbound(seq).unwrap().unwrap().envelope.is_none(),
            "a row from before the column holds no envelope"
        );
        store.chat_set_outbound_envelope(seq, &[9, 9]).unwrap();
        assert_eq!(
            store.chat_get_outbound(seq).unwrap().unwrap().envelope.as_deref(),
            Some(&[9u8, 9][..])
        );
        assert_eq!(
            store.chat_list_outbound(g).unwrap()[0].envelope.as_deref(),
            Some(&[9u8, 9][..])
        );

        // A re-seal gives the row a new wire id: an ack for it must find
        // the row, and the message keeps its own time.
        store.chat_set_outbound_message(seq, [8u8; 32], &[1, 2, 3], 2_000).unwrap();
        assert!(store.chat_get_outbound_by_message([7u8; 32]).unwrap().is_none());
        let row = store.chat_get_outbound_by_message([8u8; 32]).unwrap().unwrap();
        assert_eq!(
            (row.local_seq, row.envelope.as_deref(), row.created_at_ms, row.updated_at_ms),
            (seq, Some(&[1, 2, 3][..]), 1_000, 2_000)
        );
    }

    #[test]
    fn a_send_nobody_took_for_five_minutes_fails_and_leaves_the_sending_set() {
        let store = ClientStore::open_in_memory().unwrap();
        let g = [1u8; 32];
        let stale = store.chat_insert_outbound(g, [1u8; 32], b"old", 0, 1_000).unwrap();
        let fresh = store.chat_insert_outbound(g, [2u8; 32], b"new", 0, 296_000).unwrap();
        let sending: Vec<u64> = store.chat_list_sending().unwrap().iter().map(|r| r.local_seq).collect();
        assert_eq!(sending, vec![stale, fresh]);

        // Cutoff 100_000: the row last in flight at 1_000 is past the window.
        let failed = store.chat_fail_stale_sending(100_000, 400_000).unwrap();
        assert_eq!(failed, vec![(g, stale)]);
        let row = store.chat_get_outbound(stale).unwrap().unwrap();
        assert_eq!((row.state, row.updated_at_ms), (3, 400_000));
        assert_eq!(store.chat_get_outbound(fresh).unwrap().unwrap().state, 0);
        let sending: Vec<u64> = store.chat_list_sending().unwrap().iter().map(|r| r.local_seq).collect();
        assert_eq!(sending, vec![fresh], "a failed row is not retried on its own");

        // An accepted row and an already failed one are left alone.
        store.chat_set_outbound_state(fresh, 1, 400_000).unwrap();
        assert!(store.chat_fail_stale_sending(100_000, 500_000).unwrap().is_empty());
    }

    #[test]
    fn a_ticket_refusal_is_remembered_per_conversation_until_a_ticket_arrives() {
        let store = ClientStore::open_in_memory().unwrap();
        assert!(!store.chat_ticket_is_refused([1u8; 32]).unwrap());
        assert!(store.chat_ticket_refuse([1u8; 32]).unwrap(), "the first refusal is news");
        assert!(!store.chat_ticket_refuse([1u8; 32]).unwrap(), "the next one is not");
        assert!(store.chat_ticket_is_refused([1u8; 32]).unwrap());
        assert!(!store.chat_ticket_is_refused([2u8; 32]).unwrap(), "per conversation");

        assert!(store.chat_ticket_clear([1u8; 32]).unwrap());
        assert!(!store.chat_ticket_clear([1u8; 32]).unwrap());
        assert!(!store.chat_ticket_is_refused([1u8; 32]).unwrap());
    }

    #[test]
    fn relay_route_cursors_are_independent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.upsert_cursor(&cursor(1, 2)).unwrap();
        store.upsert_cursor(&cursor(3, 2)).unwrap();
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().relay_id, vec![1; 8]);
        assert_eq!(store.get_cursor(&[3; 8], &[2; 32]).unwrap().unwrap().relay_id, vec![3; 8]);
    }

    #[test]
    fn duplicate_message_id_is_idempotent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        assert!(store.insert_dedup(&dedup(1)).unwrap());
        assert!(!store.insert_dedup(&dedup(1)).unwrap());
    }

    #[test]
    fn duplicate_business_message_is_idempotent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let record = BusinessMessageRecord { message_id: vec![1; 32], route_id: vec![2; 32], envelope_bytes: vec![3], created_at_ms: 1, stored_at_ms: 2 };
        assert!(store.insert_business_message(&record).unwrap());
        assert!(!store.insert_business_message(&record).unwrap());
    }

    #[test]
    fn duplicate_event_type_for_message_is_idempotent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let event = OutboxEventRecord { event_id: None, message_id: vec![1; 32], event_type: 1, payload: vec![2], created_at_ms: 1, published_at_ms: None };
        assert!(store.enqueue_event(&event).unwrap());
        assert!(!store.enqueue_event(&event).unwrap());
    }

    #[test]
    fn pending_outbox_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.db");
        let event = OutboxEventRecord { event_id: None, message_id: vec![1; 32], event_type: 1, payload: vec![2], created_at_ms: 1, published_at_ms: None };
        {
            let mut store = ClientStore::open(&path).unwrap();
            store.enqueue_event(&event).unwrap();
        }
        let store = ClientStore::open(&path).unwrap();
        assert_eq!(store.pending_events(10).unwrap().len(), 1);
    }

    #[test]
    fn empty_identifiers_are_rejected() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let mut record = cursor(1, 2);
        record.route_id.clear();
        assert!(matches!(store.upsert_cursor(&record), Err(ClientStoreError::InvalidIdentifier)));
    }

    #[test]
    fn conversation_details_carry_the_peer_profile_in_one_read() {
        let store = ClientStore::open_in_memory().unwrap();
        let mut dm = conversation_row([1u8; 32], false);
        dm.peer_user_id = Some([7u8; 32]);
        dm.display_name = Some("Boss".into());
        store.chat_upsert_conversation(&dm).unwrap();
        store.chat_upsert_conversation(&conversation_row([2u8; 32], false)).unwrap();
        let mut lonely = conversation_row([3u8; 32], false);
        lonely.peer_user_id = Some([8u8; 32]);
        store.chat_upsert_conversation(&lonely).unwrap();
        store.chat_put_profile_if_newer(&profile_row([7u8; 32], 5)).unwrap();

        let details = store.chat_list_conversation_details().unwrap();

        assert_eq!(details.len(), 3);
        let by_group = |g: [u8; 32]| details.iter().find(|d| d.conversation.group_id == g).unwrap();
        let dm = by_group([1u8; 32]);
        assert_eq!(dm.conversation.display_name.as_deref(), Some("Boss"));
        assert_eq!(dm.profile.as_ref().unwrap().updated_at_ms, 5, "joined on peer_user_id");
        assert!(by_group([2u8; 32]).profile.is_none(), "no peer: nothing to join");
        assert!(by_group([3u8; 32]).profile.is_none(), "a peer without a profile");

        let one = store.chat_get_conversation_detail([1u8; 32]).unwrap().unwrap();
        assert_eq!(one.profile.unwrap().user_id, [7u8; 32]);
        assert!(store.chat_get_conversation_detail([9u8; 32]).unwrap().is_none());
    }

    #[test]
    fn group_columns_round_trip_without_touching_the_row_upsert() {
        let store = ClientStore::open_in_memory().unwrap();
        let id = [7u8; 32];
        store
            .chat_upsert_conversation(&ChatConversationRow {
                group_id: id,
                kind: "group".into(),
                display_name: None,
                note: None,
                pending_peer: false,
                created_at_ms: 1,
                peer_user_id: None,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();
        assert_eq!(store.chat_removed(id).unwrap(), Some(0), "a fresh row is not removed");
        assert!(!store.chat_dissolve_pending(id).unwrap(), "and no dissolve is pending (fix 3)");
        assert!(!store.chat_dissolve_pending([9u8; 32]).unwrap(), "no row: not pending");
        assert_eq!(store.chat_group_meta(id).unwrap(), Some((None, 0)));
        store.chat_set_group_meta(id, "Ops", 42).unwrap();
        store.chat_set_removed(id, REMOVED_DISSOLVED).unwrap();
        store.chat_set_dissolve_pending(id, true).unwrap();
        // The row writer clones what it was given: the flags survive it.
        let mut row = store.chat_get_conversation(id).unwrap().unwrap();
        row.note = Some("n".into());
        store.chat_upsert_conversation(&row).unwrap();
        assert_eq!(store.chat_group_meta(id).unwrap(), Some((Some("Ops".into()), 42)));
        assert_eq!(store.chat_removed(id).unwrap(), Some(2));
        assert!(store.chat_dissolve_pending(id).unwrap(), "the dissolve marker survives the row writer");
        store.chat_set_dissolve_pending(id, false).unwrap();
        assert!(!store.chat_dissolve_pending(id).unwrap());
    }

    #[test]
    fn group_invites_upsert_by_target_group_and_move_status() {
        let store = ClientStore::open_in_memory().unwrap();
        let row = ChatGroupInviteRow {
            target_group_id: [7u8; 32],
            dm_group_id: [1u8; 32],
            inviter_user_id: [2u8; 32],
            group_name: "Ops".into(),
            status: GROUP_INVITE_PENDING,
            requested_at_ms: 0,
            key_package_hash: None,
            key_package: Vec::new(),
            received_at_ms: 10,
        };
        store.chat_upsert_group_invite(&row).unwrap();
        assert_eq!(store.chat_get_group_invite([7u8; 32]).unwrap(), Some(row.clone()));
        // A second invitation of the same group replaces the first (spec §4.3).
        let mut again = row.clone();
        again.group_name = "Ops 2".into();
        again.received_at_ms = 20;
        store.chat_upsert_group_invite(&again).unwrap();
        assert_eq!(store.chat_get_group_invite([7u8; 32]).unwrap().unwrap().group_name, "Ops 2");
        assert!(store.chat_set_group_invite_status([7u8; 32], GROUP_INVITE_REQUESTED).unwrap());
        assert_eq!(store.chat_get_group_invite([7u8; 32]).unwrap().unwrap().status, GROUP_INVITE_REQUESTED);
        assert_eq!(store.chat_list_group_invites_of([1u8; 32]).unwrap().len(), 1);
        assert_eq!(store.chat_list_group_invites_by_status(GROUP_INVITE_REQUESTED).unwrap().len(), 1);
        assert_eq!(store.chat_list_group_invites_by_status(GROUP_INVITE_PENDING).unwrap().len(), 0);
        assert!(store.chat_delete_group_invite([7u8; 32]).unwrap());
        assert!(!store.chat_set_group_invite_status([7u8; 32], GROUP_INVITE_JOINED).unwrap(), "no row: nothing set");
    }

    #[test]
    fn group_requests_key_by_package_hash_and_clear_by_user() {
        let store = ClientStore::open_in_memory().unwrap();
        let row = ChatGroupRequestRow {
            key_package_hash: [3u8; 32],
            group_id: [7u8; 32],
            requester_user_id: [2u8; 32],
            dm_group_id: [1u8; 32],
            handled_at_ms: 5,
            welcome_pack: vec![7, 7],
        };
        store.chat_put_group_request(&row).unwrap();
        assert_eq!(store.chat_get_group_request([3u8; 32]).unwrap().unwrap().welcome_pack, vec![7, 7]);
        assert_eq!(store.chat_get_group_request([3u8; 32]).unwrap(), Some(row));
        assert_eq!(store.chat_delete_group_requests_of([7u8; 32], [2u8; 32]).unwrap(), 1);
        assert_eq!(store.chat_get_group_request([3u8; 32]).unwrap(), None);
    }

    #[test]
    fn sender_user_ids_come_back_by_local_seq() {
        let store = ClientStore::open_in_memory().unwrap();
        let seq = store
            .chat_insert_inbound_of_kind([7u8; 32], [9u8; 32], b"x", CHAT_ROW_KIND_CHAT, &[3u8; 32], 1)
            .unwrap();
        assert!(store.chat_sender_user_ids([7u8; 32], ChatRowWindow::all()).unwrap().is_empty(), "nothing recorded yet");
        store.chat_set_row_sender_user_id(seq, [5u8; 32]).unwrap();
        assert_eq!(store.chat_sender_user_ids([7u8; 32], ChatRowWindow::all()).unwrap(), vec![(seq, [5u8; 32])]);
        // A page below the row does not carry its sender.
        assert!(store.chat_sender_user_ids([7u8; 32], ChatRowWindow::page(Some(seq), 10)).unwrap().is_empty());
        assert_eq!(store.chat_sender_user_ids([7u8; 32], ChatRowWindow::page(None, 10)).unwrap(), vec![(seq, [5u8; 32])]);
    }

    #[test]
    fn pending_route_and_commit_columns_round_trip() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_upsert_conversation(&conversation(1)).unwrap();
        let id = [1u8; 32];
        assert_eq!(store.mls_pending_route(id).unwrap(), None);
        assert!(store.mls_pending_commit_envelope(id).unwrap().is_none());
        store.mls_set_pending_route(id, Some(&[6u8; 32]), 99).unwrap();
        store.mls_set_pending_commit_envelope(id, Some(&[1, 2, 3])).unwrap();
        // A flush (the record writer) keeps both: its upsert names neither column.
        let mut record = conversation(1);
        record.current_epoch = 9;
        store.mls_upsert_conversation(&record).unwrap();
        assert_eq!(store.mls_pending_route(id).unwrap(), Some(([6u8; 32], 99)));
        assert_eq!(store.mls_pending_commit_envelope(id).unwrap(), Some(vec![1, 2, 3]));
        assert_eq!(store.mls_list_pending_commit_groups().unwrap(), vec![id]);
        store.mls_set_pending_commit_envelope(id, None).unwrap();
        assert!(store.mls_list_pending_commit_groups().unwrap().is_empty());
        store.mls_set_status(id, MlsConversationStatus::Inactive).unwrap();
        assert_eq!(store.mls_get_conversation(&id).unwrap().unwrap().status, MlsConversationStatus::Inactive);
        assert!(store.mls_delete_conversation(id).unwrap());
        assert!(store.mls_get_conversation(&id).unwrap().is_none());
        assert!(!store.mls_delete_conversation(id).unwrap(), "a second delete finds nothing");
    }
}

#[cfg(test)]
mod atomic_tests {
    use super::*;

    fn cursor() -> CursorRecord {
        CursorRecord {
            relay_id: vec![1; 8], route_id: vec![2; 32], sync_id: vec![3; 16],
            high_watermark: 10, scan_sequence: 10, sync_complete: true, cache_gap: false,
            gap_through_sequence: None, updated_at_ms: 100,
        }
    }

    fn item(id: u8) -> SyncPageMessage {
        SyncPageMessage {
            message_id: vec![id; 32], route_id: vec![2; 32], relay_id: vec![1; 8],
            envelope_bytes: vec![id], created_at_ms: 1, stored_at_ms: 2,
            dedup_expires_at_ms: 1000, event_type: 1, event_payload: vec![id],
        }
    }

    #[test]
    fn atomic_page_writes_all_four_data_classes() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let result = store.apply_sync_page(&cursor(), &[item(1)]).unwrap();
        assert_eq!(result.inserted_messages, 1);
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 10);
        assert_eq!(store.pending_events(10).unwrap().len(), 1);
    }

    #[test]
    fn duplicate_page_advances_cursor_without_duplicate_event() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.apply_sync_page(&cursor(), &[item(1)]).unwrap();
        let mut next = cursor(); next.scan_sequence = 20; next.high_watermark = 20;
        let result = store.apply_sync_page(&next, &[item(1)]).unwrap();
        assert_eq!(result.duplicate_messages, 1);
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 20);
        assert_eq!(store.pending_events(10).unwrap().len(), 1);
    }

    #[test]
    fn empty_page_advances_cursor_without_business_or_event_rows() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.apply_sync_page(&cursor(), &[]).unwrap();
        assert!(store.pending_events(10).unwrap().is_empty());
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 10);
    }

    #[test]
    fn route_mismatch_is_rejected_before_mutation() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let mut wrong = item(1); wrong.route_id = vec![9; 32];
        assert!(matches!(store.apply_sync_page(&cursor(), &[wrong]), Err(ClientStoreError::InvalidIdentifier)));
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
    }

    #[test]
    fn different_relay_route_cursor_is_not_overwritten() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.apply_sync_page(&cursor(), &[]).unwrap();
        let mut other = cursor(); other.relay_id = vec![8; 8]; other.scan_sequence = 99;
        store.apply_sync_page(&other, &[]).unwrap();
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 10);
        assert_eq!(store.get_cursor(&[8; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 99);
    }

    #[test]
    fn mid_transaction_failure_rolls_back_message_and_cursor() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.conn.execute_batch(
            "CREATE TRIGGER fail_second_business BEFORE INSERT ON business_messages
             WHEN NEW.message_id = zeroblob(32) + 2
             BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        ).unwrap();
        let mut second = item(2);
        second.message_id = vec![2; 32];
        // The trigger is replaced below with a deterministic message-id check.
        store.conn.execute_batch("DROP TRIGGER fail_second_business;").unwrap();
        store.conn.execute_batch(
            "CREATE TRIGGER fail_second_business BEFORE INSERT ON business_messages
             WHEN hex(NEW.message_id) = '0202020202020202020202020202020202020202020202020202020202020202'
             BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        ).unwrap();
        assert!(store.apply_sync_page(&cursor(), &[item(1), second]).is_err());
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
        assert!(store.pending_events(10).unwrap().is_empty());
    }
}

#[cfg(test)]
mod crash_tests {
    use super::*;

    fn cursor() -> CursorRecord {
        CursorRecord {
            relay_id: vec![1; 8], route_id: vec![2; 32], sync_id: vec![3; 16],
            high_watermark: 10, scan_sequence: 10, sync_complete: true, cache_gap: false,
            gap_through_sequence: None, updated_at_ms: 100,
        }
    }

    fn item(id: u8) -> SyncPageMessage {
        SyncPageMessage {
            message_id: vec![id; 32], route_id: vec![2; 32], relay_id: vec![1; 8],
            envelope_bytes: vec![id], created_at_ms: 1, stored_at_ms: 2,
            dedup_expires_at_ms: 1000, event_type: 1, event_payload: vec![id],
        }
    }

    #[test]
    fn failure_before_message_write_leaves_all_tables_unchanged() {
        let mut store = ClientStore::open_in_memory().unwrap();
        assert!(store.apply_sync_page_with_failpoint(&cursor(), &[item(1)], Some(ApplyFailpoint::BeforeMessageWrite)).is_err());
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
        assert!(store.pending_events(10).unwrap().is_empty());
    }

    #[test]
    fn failure_after_message_write_before_commit_rolls_back_everything() {
        let mut store = ClientStore::open_in_memory().unwrap();
        assert!(store.apply_sync_page_with_failpoint(&cursor(), &[item(1)], Some(ApplyFailpoint::BeforeCursorWrite)).is_err());
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
        assert!(store.pending_events(10).unwrap().is_empty());
    }

    #[test]
    fn failure_before_commit_rolls_back_everything() {
        let mut store = ClientStore::open_in_memory().unwrap();
        assert!(store.apply_sync_page_with_failpoint(&cursor(), &[item(1)], Some(ApplyFailpoint::BeforeCommit)).is_err());
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
        assert!(store.pending_events(10).unwrap().is_empty());
    }

    #[test]
    fn process_restart_after_committed_page_preserves_pending_outbox_and_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.db");
        {
            let mut store = ClientStore::open(&path).unwrap();
            store.apply_sync_page(&cursor(), &[item(1)]).unwrap();
        }
        let reopened = ClientStore::open(&path).unwrap();
        assert_eq!(reopened.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 10);
        assert_eq!(reopened.pending_events(10).unwrap().len(), 1);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MlsConversationStatus {
    Active,
    Inactive,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MlsConversationRecord {
    pub group_id: Vec<u8>,
    /// LIVE route id — after a route-transition install this is the NEW
    /// route; the retired one lives only in `route_id_old`.
    pub route_id: Vec<u8>,
    /// LIVE group route key (same canonical semantics as `route_id`).
    pub group_route_key: Vec<u8>,
    pub current_epoch: u64,
    pub applied_commit_id: Option<Vec<u8>>,
    pub status: MlsConversationStatus,
    pub created_at_ms: u64,
    /// Retired route id; NON-EMPTINESS is the dual-track transition marker.
    pub route_id_old: Vec<u8>,
    /// This device's own admission ticket for the new route.
    pub route_ticket_new: Option<Vec<u8>>,
    /// Absolute epoch ms after which the old route may be retired (0 = none).
    pub transition_deadline_ms: u64,
    /// This device's admission ticket for the LIVE route (encoded
    /// GroupAdmissionTicket). Survives restarts so a reopened service can
    /// send without waiting for an inbound envelope to re-cache it
    /// (acceptance ③, 2026-11-23).
    pub last_ticket: Option<Vec<u8>>,
}

/// Add `column` to `table` if missing (guarded ALTER; idempotent) —
/// pre-4.4 databases have no schema-version machinery, so migration is
/// per-column at init.
fn ensure_column(
    conn: &Connection,
    table: &str,
    column: &str,
    decl: &str,
) -> Result<(), ClientStoreError> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let exists = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .any(|c| c.as_deref() == Ok(column));
    if !exists {
        conn.execute(&format!("ALTER TABLE {table} ADD COLUMN {column} {decl}"), [])?;
    }
    Ok(())
}

#[cfg(test)]
mod mls_store_tests {
    use super::*;

    // Shared with `mod tests`'s pending-signal round-trip test below.
    pub(super) fn conversation(group: u8) -> MlsConversationRecord {
        MlsConversationRecord {
            group_id: vec![group; 32],
            route_id: vec![group + 1; 32],
            group_route_key: vec![group + 2; 32],
            current_epoch: 5,
            applied_commit_id: Some(vec![group + 3; 32]),
            status: MlsConversationStatus::Active,
            created_at_ms: 1_000,
    route_id_old: Vec::new(),
        route_ticket_new: None,
        transition_deadline_ms: 0,
        last_ticket: None,
    }
    }

    #[test]
    fn conversation_round_trips_all_fields() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_upsert_conversation(&conversation(1)).unwrap();
        assert_eq!(
            store.mls_get_conversation(&[1; 32]).unwrap(),
            Some(conversation(1))
        );
    }

    #[test]
    fn conversation_upsert_overwrites() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let mut updated = conversation(1);
        updated.current_epoch = 6;
        updated.status = MlsConversationStatus::Inactive;
        store.mls_upsert_conversation(&conversation(1)).unwrap();
        store.mls_upsert_conversation(&updated).unwrap();
        assert_eq!(store.mls_get_conversation(&[1; 32]).unwrap(), Some(updated));
    }

    #[test]
    fn key_package_put_then_take_consumes_once() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_put_key_package(&[9; 32], &[1, 2, 3], 500).unwrap();
        assert_eq!(
            store.mls_take_key_package(&[9; 32]).unwrap(),
            Some(vec![1, 2, 3])
        );
        assert_eq!(store.mls_take_key_package(&[9; 32]).unwrap(), None);
    }

    #[test]
    fn key_package_get_does_not_consume() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_put_key_package(&[9; 32], &[1, 2, 3], 500).unwrap();
        assert_eq!(
            store.mls_get_key_package(&[9; 32]).unwrap(),
            Some(vec![1, 2, 3])
        );
        assert_eq!(
            store.mls_get_key_package(&[9; 32]).unwrap(),
            Some(vec![1, 2, 3]),
            "a read must not consume the row"
        );
        assert_eq!(store.mls_get_key_package(&[8; 32]).unwrap(), None);
        assert_eq!(
            store.mls_take_key_package(&[9; 32]).unwrap(),
            Some(vec![1, 2, 3])
        );
        assert_eq!(store.mls_get_key_package(&[9; 32]).unwrap(), None);
    }

    #[test]
    fn key_packages_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.db");
        {
            let mut store = ClientStore::open(&path).unwrap();
            store.mls_put_key_package(&[9; 32], &[7; 64], 500).unwrap();
        }
        let mut store = ClientStore::open(&path).unwrap();
        assert_eq!(
            store.mls_take_key_package(&[9; 32]).unwrap(),
            Some(vec![7; 64])
        );
    }

    #[test]
    fn mls_identifiers_are_validated() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let mut bad = conversation(1);
        bad.group_id.clear();
        assert!(matches!(
            store.mls_upsert_conversation(&bad),
            Err(ClientStoreError::InvalidIdentifier)
        ));
    }
}

/// A future-epoch message parked until its epoch arrives (spec §4.3).
#[derive(Debug, Clone, PartialEq)]
pub struct MlsPendingRecord {
    pub message_id: Vec<u8>,
    pub epoch: u64,
    pub relay_sequence: u64,
    /// Full MessageEnvelope, prost-encoded.
    pub envelope: Vec<u8>,
    pub created_at_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MlsFailpoint {
    BeforeConversationWrite,
    BeforeSnapshotWrite,
    BeforePrune,
    BeforeCommit,
}

#[cfg(test)]
mod mls_snapshot_txn_tests {
    use super::*;

    fn conv(group: u8) -> MlsConversationRecord {
        MlsConversationRecord {
            group_id: vec![group; 32],
            route_id: vec![group + 1; 32],
            group_route_key: vec![group + 2; 32],
            current_epoch: 0,
            applied_commit_id: None,
            status: MlsConversationStatus::Active,
            created_at_ms: 1_000,
    route_id_old: Vec::new(),
        route_ticket_new: None,
        transition_deadline_ms: 0,
        last_ticket: None,
    }
    }

    fn snapshot_of(epoch: u8) -> Vec<u8> {
        vec![epoch; 16]
    }

    fn snapshot_epochs(store: &ClientStore, group: &[u8]) -> Vec<u64> {
        let mut stmt = store
            .conn
            .prepare("SELECT epoch FROM mls_snapshots WHERE group_id = ?1 ORDER BY epoch")
            .unwrap();
        let rows = stmt
            .query_map(params![group], |row| row.get::<_, i64>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        rows.into_iter().map(|e| e as u64).collect()
    }

    /// Review Focus #2: retention after advancing to E keeps exactly {E-1, E}.
    #[test]
    fn advance_epoch_retains_two_epochs() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_upsert_conversation(&conv(1)).unwrap();
        store.mls_store_epoch_snapshot(&[1; 32], 0, &snapshot_of(0), 1_000).unwrap();
        store.mls_store_epoch_snapshot(&[1; 32], 1, &snapshot_of(1), 2_000).unwrap();
        store.mls_store_epoch_snapshot(&[1; 32], 2, &snapshot_of(2), 3_000).unwrap();

        store
            .mls_advance_epoch(&[1; 32], 3, &snapshot_of(3), Some(&[0xAA; 32]), 4_000, None)
            .unwrap();
        assert_eq!(snapshot_epochs(&store, &[1; 32]), vec![2, 3]);
        let record = store.mls_get_conversation(&[1; 32]).unwrap().unwrap();
        assert_eq!(record.current_epoch, 3);
        assert_eq!(record.applied_commit_id, Some(vec![0xAA; 32]));
    }

    #[test]
    fn same_epoch_refresh_keeps_previous_epoch_row() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_upsert_conversation(&conv(1)).unwrap();
        store.mls_store_epoch_snapshot(&[1; 32], 0, &snapshot_of(0), 500).unwrap();
        store
            .mls_advance_epoch(&[1; 32], 1, &snapshot_of(1), None, 1_000, None)
            .unwrap();
        let refreshed = [9u8; 16];
        store.mls_store_epoch_snapshot(&[1; 32], 1, &refreshed, 2_000).unwrap();

        assert_eq!(snapshot_epochs(&store, &[1; 32]), vec![0, 1]);
        assert_eq!(
            store.mls_load_epoch_snapshot(&[1; 32], 1).unwrap(),
            Some(refreshed.to_vec())
        );
    }

    /// Review Focus #3: any failpoint before commit leaves disk untouched.
    #[test]
    fn failpoints_roll_back_the_advance_entirely() {
        for failpoint in [
            MlsFailpoint::BeforeConversationWrite,
            MlsFailpoint::BeforeSnapshotWrite,
            MlsFailpoint::BeforePrune,
            MlsFailpoint::BeforeCommit,
        ] {
            let mut store = ClientStore::open_in_memory().unwrap();
            store.mls_upsert_conversation(&conv(1)).unwrap();
            store.mls_store_epoch_snapshot(&[1; 32], 0, &snapshot_of(0), 1_000).unwrap();
            store.mls_store_epoch_snapshot(&[1; 32], 1, &snapshot_of(1), 2_000).unwrap();

            let result = store.mls_advance_epoch(
                &[1; 32], 2, &snapshot_of(2), None, 3_000, Some(failpoint),
            );
            assert!(
                matches!(result, Err(ClientStoreError::InjectedFailure(_))),
                "{failpoint:?}"
            );
            assert_eq!(
                snapshot_epochs(&store, &[1; 32]),
                vec![0, 1],
                "{failpoint:?} must leave the previous disk state intact"
            );
            assert_eq!(
                store.mls_get_conversation(&[1; 32]).unwrap().unwrap().current_epoch,
                0,
                "{failpoint:?} must not advance the conversation row"
            );
        }
    }

    /// Spec §2.5: rollback-apply replaces the E+1 post-image and pins the
    /// winning commit; the E pre-image row (rollback point) is untouched.
    #[test]
    fn rollback_apply_replaces_post_image_and_pins_winner() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_upsert_conversation(&conv(1)).unwrap();
        store.mls_store_epoch_snapshot(&[1; 32], 0, &snapshot_of(0), 1_000).unwrap();
        let loser = [1u8; 16];
        store.mls_store_epoch_snapshot(&[1; 32], 1, &loser, 2_000).unwrap();
        store
            .mls_upsert_conversation(&MlsConversationRecord {
                current_epoch: 1,
                applied_commit_id: Some(vec![0xff; 32]),
                ..conv(1)
            })
            .unwrap();

        let winner = [2u8; 16];
        let winner_commit = [0x01; 32];
        store
            .mls_rollback_apply(&[1; 32], 1, &winner, &winner_commit, 3_000, None)
            .unwrap();

        assert_eq!(snapshot_epochs(&store, &[1; 32]), vec![0, 1]);
        assert_eq!(
            store.mls_load_epoch_snapshot(&[1; 32], 1).unwrap(),
            Some(winner.to_vec())
        );
        let record = store.mls_get_conversation(&[1; 32]).unwrap().unwrap();
        assert_eq!(record.applied_commit_id, Some(winner_commit.to_vec()));
        assert_eq!(record.current_epoch, 1);
    }

    #[test]
    fn rollback_apply_failpoint_keeps_loser_state() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_upsert_conversation(&conv(1)).unwrap();
        let loser = [1u8; 16];
        store.mls_store_epoch_snapshot(&[1; 32], 1, &loser, 1_000).unwrap();

        let result = store.mls_rollback_apply(
            &[1; 32], 1, &[2u8; 16], &[0x01; 32], 2_000, Some(MlsFailpoint::BeforeCommit),
        );
        assert!(matches!(result, Err(ClientStoreError::InjectedFailure(_))));
        assert_eq!(
            store.mls_load_epoch_snapshot(&[1; 32], 1).unwrap(),
            Some(loser.to_vec())
        );
        assert_eq!(
            store.mls_get_conversation(&[1; 32]).unwrap().unwrap().applied_commit_id,
            None
        );
    }

    /// §2.4 after rollback: exactly [E, E+1] remain — nothing older survives.
    #[test]
    fn rollback_apply_prunes_epochs_below_pre_image() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_upsert_conversation(&conv(1)).unwrap();
        // Land rows E-1, E (a longer history), then roll forward to E+1.
        store.mls_store_epoch_snapshot(&[1; 32], 0, &snapshot_of(0), 1_000).unwrap();
        store.mls_store_epoch_snapshot(&[1; 32], 1, &snapshot_of(1), 2_000).unwrap();
        store
            .mls_rollback_apply(&[1; 32], 2, &snapshot_of(2), &[0x01; 32], 3_000, None)
            .unwrap();
        assert_eq!(snapshot_epochs(&store, &[1; 32]), vec![1, 2], "epoch 0 pruned");
        assert_eq!(
            store.mls_get_conversation(&[1; 32]).unwrap().unwrap().current_epoch,
            2
        );
    }

    /// R6 undo (V1.2 review, Important 1): rollback-apply also prunes
    /// snapshots ABOVE the restored epoch — a failed composed mutation may
    /// already have flushed a `base+1` snapshot, and leaving it would make
    /// the next `reload_active` (latest snapshot wins) resurrect the
    /// discarded lineage.
    #[test]
    fn rollback_apply_prunes_epochs_above_the_restored_epoch() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_upsert_conversation(&conv(1)).unwrap();
        store.mls_store_epoch_snapshot(&[1; 32], 2, &snapshot_of(2), 1_000).unwrap();
        store.mls_store_epoch_snapshot(&[1; 32], 3, &snapshot_of(3), 2_000).unwrap();
        // The failed attempt's snapshot: the undo restores the BASE epoch.
        store.mls_store_epoch_snapshot(&[1; 32], 4, &snapshot_of(4), 3_000).unwrap();
        store
            .mls_rollback_apply(&[1; 32], 2, &snapshot_of(2), &[0x01; 32], 4_000, None)
            .unwrap();
        assert_eq!(
            snapshot_epochs(&store, &[1; 32]),
            vec![2],
            "the base+1 snapshot is gone"
        );
        assert_eq!(
            store.mls_load_latest_snapshot(&[1; 32]).unwrap(),
            Some((2, snapshot_of(2)))
        );
        assert_eq!(store.mls_get_conversation(&[1; 32]).unwrap().unwrap().current_epoch, 2);
    }

    #[test]
    fn latest_snapshot_returns_highest_epoch() {
        let mut store = ClientStore::open_in_memory().unwrap();
        assert_eq!(store.mls_load_latest_snapshot(&[1; 32]).unwrap(), None);
        store.mls_store_epoch_snapshot(&[1; 32], 4, &snapshot_of(4), 1_000).unwrap();
        store.mls_store_epoch_snapshot(&[1; 32], 5, &snapshot_of(5), 2_000).unwrap();
        assert_eq!(
            store.mls_load_latest_snapshot(&[1; 32]).unwrap(),
            Some((5, snapshot_of(5)))
        );
    }

    /// Review Focus #4 companion at the SQLite layer: snapshots are opaque
    /// blobs; binary content must round-trip byte-exactly through the DB.
    #[test]
    fn snapshot_blob_round_trips_arbitrary_bytes() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let blob: Vec<u8> = (0..=255u8).chain([0x00, 0xff]).collect();
        store.mls_store_epoch_snapshot(&[1; 32], 0, &blob, 1_000).unwrap();
        assert_eq!(
            store.mls_load_epoch_snapshot(&[1; 32], 0).unwrap(),
            Some(blob)
        );
    }

    #[test]
    fn snapshots_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.db");
        {
            let mut store = ClientStore::open(&path).unwrap();
            store.mls_upsert_conversation(&conv(1)).unwrap();
            store.mls_store_epoch_snapshot(&[1; 32], 1, &snapshot_of(1), 1_000).unwrap();
        }
        let store = ClientStore::open(&path).unwrap();
        assert_eq!(
            store.mls_load_latest_snapshot(&[1; 32]).unwrap(),
            Some((1, snapshot_of(1)))
        );
    }
}

#[cfg(test)]
mod mls_buffer_tests {
    use super::*;

    fn conv(group: u8, epoch: u64) -> MlsConversationRecord {
        MlsConversationRecord {
            group_id: vec![group; 32],
            route_id: vec![9; 32],
            group_route_key: vec![8; 32],
            current_epoch: epoch,
            applied_commit_id: None,
            status: MlsConversationStatus::Active,
            created_at_ms: 1,
    route_id_old: Vec::new(),
        route_ticket_new: None,
        transition_deadline_ms: 0,
        last_ticket: None,
    }
    }

    fn pending(id: u8, epoch: u64, seq: u64) -> MlsPendingRecord {
        MlsPendingRecord {
            message_id: vec![id; 16],
            epoch,
            relay_sequence: seq,
            envelope: vec![id; 40],
            created_at_ms: 7,
        }
    }

    #[test]
    fn mls_open_conversation_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.db");
        {
            let mut store = ClientStore::open(&path).unwrap();
            store
                .mls_open_conversation(&conv(3, 0), 0, b"snapshot-e0")
                .unwrap();
        }
        let store = ClientStore::open(&path).unwrap();
        let row = store.mls_get_conversation(&[3; 32]).unwrap().unwrap();
        assert_eq!(row.current_epoch, 0);
        assert_eq!(store.mls_load_latest_snapshot(&[3; 32]).unwrap().unwrap().1, b"snapshot-e0");
    }

    #[test]
    fn buffer_commit_idempotent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let group = [4u8; 32];
        assert!(store.mls_buffer_commit(&group, &pending(1, 5, 100)).unwrap());
        assert!(!store.mls_buffer_commit(&group, &pending(1, 5, 100)).unwrap());
    }

    #[test]
    fn list_buffered_orders_by_relay_sequence() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let group = [4u8; 32];
        store.mls_buffer_commit(&group, &pending(3, 5, 300)).unwrap();
        store.mls_buffer_commit(&group, &pending(1, 5, 100)).unwrap();
        store.mls_buffer_commit(&group, &pending(2, 5, 200)).unwrap();
        // Different epoch must not leak in.
        store.mls_buffer_commit(&group, &pending(4, 6, 50)).unwrap();
        let listed = store.mls_list_buffered_commits(&group, 5).unwrap();
        let seqs: Vec<u64> = listed.iter().map(|r| r.relay_sequence).collect();
        assert_eq!(seqs, vec![100, 200, 300]);
        assert!(store.mls_list_buffered_commits(&group, 9).unwrap().is_empty());
    }

    #[test]
    fn flush_after_mutation_advances_and_prunes() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ClientStore::open(&dir.path().join("client.db")).unwrap();
        store.mls_open_conversation(&conv(3, 0), 0, b"snapshot-e0").unwrap();
        store.mls_store_epoch_snapshot(&[3; 32], 1, b"snapshot-e1", 2).unwrap();
        let mut record = conv(3, 2);
        record.applied_commit_id = Some(vec![7u8; 16]);
        store
            .mls_flush_after_mutation(&record, b"snapshot-e2", None)
            .unwrap();
        // Exactly the two most recent epochs survive.
        assert_eq!(
            store.mls_load_epoch_snapshot(&[3; 32], 2).unwrap().unwrap(),
            b"snapshot-e2"
        );
        assert_eq!(
            store.mls_load_epoch_snapshot(&[3; 32], 1).unwrap().unwrap(),
            b"snapshot-e1"
        );
        assert!(store.mls_load_epoch_snapshot(&[3; 32], 0).unwrap().is_none());
        let row = store.mls_get_conversation(&[3; 32]).unwrap().unwrap();
        assert_eq!(row.current_epoch, 2);
        assert_eq!(row.applied_commit_id, Some(vec![7u8; 16]));
    }

    #[test]
    fn flush_same_epoch_refreshes_in_place() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_open_conversation(&conv(3, 1), 1, b"snapshot-old").unwrap();
        store
            .mls_flush_after_mutation(&conv(3, 1), b"snapshot-new", None)
            .unwrap();
        assert_eq!(
            store.mls_load_epoch_snapshot(&[3; 32], 1).unwrap().unwrap(),
            b"snapshot-new"
        );
        // No pruning on same-epoch refresh: nothing else existed, and the row stays.
        assert!(store.mls_get_conversation(&[3; 32]).unwrap().is_some());
    }

    #[test]
    fn flush_with_business_row_is_atomic() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.mls_open_conversation(&conv(3, 1), 1, b"snapshot-e1").unwrap();
        let business = BusinessMessageRecord {
            message_id: vec![5; 32],
            route_id: vec![9; 32],
            envelope_bytes: vec![1, 2, 3],
            created_at_ms: 10,
            stored_at_ms: 11,
        };
        store
            .mls_flush_after_mutation(&conv(3, 1), b"snapshot-e1b", Some(&business))
            .unwrap();
        let count: i64 = store
            .conn
            .query_row(
                "SELECT COUNT(*) FROM business_messages WHERE message_id = ?1",
                params![vec![5u8; 32]],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn delete_buffered_removes_only_requested() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let group = [4u8; 32];
        store.mls_buffer_decryption(&group, &pending(1, 5, 100)).unwrap();
        store.mls_buffer_decryption(&group, &pending(2, 5, 200)).unwrap();
        store
            .mls_delete_buffered_decryption(&group, &[1u8; 16])
            .unwrap();
        let listed = store.mls_list_buffered_decryption(&group, 5).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].message_id, vec![2u8; 16]);
        store
            .mls_delete_buffered_decryption(&group, &[1u8; 16])
            .unwrap();
        assert_eq!(store.mls_list_buffered_decryption(&group, 5).unwrap().len(), 1);
    }

    /// Task 4.4 transition columns round-trip, survive a reopen (reload
    /// path), and the guarded ALTER migration is idempotent (init twice).
    #[test]
    fn transition_columns_roundtrip_and_restore() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("t.db");
        let mut store = ClientStore::open(&db).unwrap();
        let mut record = conv(1, 3);
        record.route_id_old = vec![9u8; 32]; // old route marker
        record.route_ticket_new = Some(vec![7u8; 16]); // own new-route ticket
        record.transition_deadline_ms = 1_800_060_000_000;
        store.mls_upsert_conversation(&record).unwrap();
        assert_eq!(
            store.mls_get_conversation(&record.group_id).unwrap(),
            Some(record.clone())
        );
        assert_eq!(store.mls_list_conversations().unwrap(), vec![record.clone()]);
        // Reopen: guarded ALTER runs again (idempotent) and the row keeps
        // every transition field.
        let reopened = ClientStore::open(&db).unwrap();
        assert_eq!(
            reopened.mls_get_conversation(&record.group_id).unwrap(),
            Some(record)
        );
    }

    #[test]
    fn key_package_secret_lives_and_dies_with_its_package() {
        // Spec 2026-11-29 §6: the init secret of a pre-generated package
        // is on disk, so a Welcome sealed to it opens after a restart —
        // and never outlives the package.
        let mut store = ClientStore::open_in_memory().unwrap();
        let hash = [7u8; 32];
        store.mls_put_key_package(&hash, b"snapshot", 1).unwrap();
        store.mls_put_key_package_secret(&hash, b"init-sk").unwrap();
        let other = [1u8; 32];
        store.mls_put_key_package_secret(&other, b"second").unwrap();
        // Ordered by hash: a reload installs them deterministically.
        assert_eq!(
            store.mls_list_key_package_secrets().unwrap(),
            vec![(other.to_vec(), b"second".to_vec()), (hash.to_vec(), b"init-sk".to_vec())]
        );
        // Taking the package takes the secret with it, in one transaction.
        assert_eq!(store.mls_take_key_package(&hash).unwrap(), Some(b"snapshot".to_vec()));
        assert_eq!(
            store.mls_list_key_package_secrets().unwrap(),
            vec![(other.to_vec(), b"second".to_vec())]
        );
        store.mls_delete_key_package_secret(&other).unwrap();
        assert!(store.mls_list_key_package_secrets().unwrap().is_empty());
        // Deleting what is not there is not an error.
        store.mls_delete_key_package_secret(&other).unwrap();
    }

    fn contact_request_row(pk: u8) -> ChatContactRequestOutRow {
        ChatContactRequestOutRow {
            target_device_pk: [pk; 32],
            target_user_id: [1u8; 32],
            nickname: Some("Ada".into()),
            card_bytes: vec![7u8; 40],
            key_package: vec![8u8; 120],
            key_package_hash: [9u8; 32],
            created_at_ms: 1_800_000_000_000,
            greeting: None,
        }
    }

    #[test]
    fn an_outgoing_contact_request_round_trips_and_upserts() {
        let store = ClientStore::open_in_memory().unwrap();
        let row = contact_request_row(4);
        store.chat_put_contact_request(&row).unwrap();
        assert_eq!(store.chat_get_contact_request(row.target_device_pk).unwrap(), Some(row.clone()));
        assert_eq!(store.chat_contact_request_count().unwrap(), 1);
        // One row per target device: a newer application replaces it.
        let mut again = row.clone();
        again.nickname = None;
        again.created_at_ms = 1_800_000_001_000;
        again.greeting = Some("It's me, from the office".into());
        store.chat_put_contact_request(&again).unwrap();
        assert_eq!(store.chat_list_contact_requests().unwrap(), vec![again.clone()]);
        assert_eq!(store.chat_contact_request_count().unwrap(), 1);
        store.chat_delete_contact_request(row.target_device_pk).unwrap();
        assert_eq!(store.chat_get_contact_request(row.target_device_pk).unwrap(), None);
        assert_eq!(store.chat_contact_request_count().unwrap(), 0);
    }

    fn row_greeting(store: &ClientStore, sender: [u8; 32]) -> Option<String> {
        store.chat_get_invite_request(sender).unwrap().expect("row").greeting
    }

    #[test]
    fn a_contact_request_lands_with_its_key_package_and_a_resend_is_quiet() {
        let store = ClientStore::open_in_memory().unwrap();
        let sender = [5u8; 32];
        let fresh = store
            .chat_set_invite_request_contact(
                sender, [6u8; 32], vec![1u8; 50], [7u8; 32],
                Some("Bob".into()), vec![2u8; 120], Some("Bob here, we met on Tuesday".into()), 1_800_000_000_000,
            )
            .unwrap();
        assert!(fresh, "a first application is news");
        assert_eq!(row_greeting(&store, sender).as_deref(), Some("Bob here, we met on Tuesday"));
        let row = store.chat_get_invite_request(sender).unwrap().expect("row");
        assert_eq!(row.kind, CHAT_REQUEST_KIND_CONTACT);
        assert_eq!(row.key_package, vec![2u8; 120]);
        assert_eq!(row.status, CHAT_INVITE_PENDING);
        assert_eq!(row.inviter_user_id, [7u8; 32]);
        assert_eq!(row.decided_at_ms, 0);
        // The same payload again: not news, only updated_at moves — and
        // the newer envelope is what an accept feeds MLS.
        let again = store
            .chat_set_invite_request_contact(
                sender, [6u8; 32], vec![1u8; 60], [7u8; 32],
                Some("Bob".into()), vec![2u8; 120], None, 1_800_000_060_000,
            )
            .unwrap();
        assert!(!again);
        // The resend's (absent) greeting does not erase the one first seen.
        assert_eq!(row_greeting(&store, sender).as_deref(), Some("Bob here, we met on Tuesday"));
        let row = store.chat_get_invite_request(sender).unwrap().expect("row");
        assert_eq!(row.created_at_ms, 1_800_000_000_000);
        assert_eq!(row.updated_at_ms, 1_800_000_060_000);
        assert_eq!(row.envelope, vec![1u8; 60]);
        // Declining records when, and drops the KeyPackage with it.
        store.chat_decline_invite_request(sender, 1_800_000_100_000).unwrap();
        let row = store.chat_get_invite_request(sender).unwrap().expect("row");
        assert_eq!(row.status, CHAT_INVITE_DECLINED);
        assert_eq!(row.decided_at_ms, 1_800_000_100_000);
        assert!(row.key_package.is_empty());
    }

    #[test]
    fn an_application_never_replaces_a_pending_welcome_row() {
        // Plan ruling 4: that row holds the Welcome envelope an accept needs.
        let store = ClientStore::open_in_memory().unwrap();
        let sender = [5u8; 32];
        store
            .chat_upsert_invite_request(&ChatInviteRequestRow {
                sender_device_pk: sender,
                payload_hash: [8u8; 32],
                envelope: vec![3u8; 10],
                inviter_user_id: [7u8; 32],
                nickname: None,
                created_at_ms: 1,
                updated_at_ms: 1,
                status: CHAT_INVITE_PENDING,
                kind: CHAT_REQUEST_KIND_WELCOME,
                key_package: Vec::new(),
                decided_at_ms: 0,
                greeting: None,
            })
            .unwrap();
        let fresh = store
            .chat_set_invite_request_contact(
                sender, [6u8; 32], vec![1u8; 50], [7u8; 32], None, vec![2u8; 120], None, 5,
            )
            .unwrap();
        assert!(!fresh);
        let row = store.chat_get_invite_request(sender).unwrap().unwrap();
        assert_eq!(row.kind, CHAT_REQUEST_KIND_WELCOME);
        assert_eq!(row.envelope, vec![3u8; 10]);
    }

    #[test]
    fn an_old_store_gains_the_request_columns_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.db");
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TABLE chat_invite_requests (
                    sender_device_pk BLOB PRIMARY KEY, payload_hash BLOB NOT NULL,
                    envelope BLOB NOT NULL DEFAULT x'', inviter_user_id BLOB NOT NULL,
                    nickname TEXT, created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,
                    status INTEGER NOT NULL DEFAULT 0);
                 INSERT INTO chat_invite_requests
                     VALUES (x'0101010101010101010101010101010101010101010101010101010101010101',
                             x'0202020202020202020202020202020202020202020202020202020202020202', x'',
                             x'0303030303030303030303030303030303030303030303030303030303030303',
                             NULL, 5, 5, 0);
                 CREATE TABLE chat_contact_requests_out (
                    target_device_pk BLOB PRIMARY KEY, target_user_id BLOB NOT NULL,
                    nickname TEXT, card_bytes BLOB NOT NULL, key_package BLOB NOT NULL,
                    key_package_hash BLOB NOT NULL, created_at_ms INTEGER NOT NULL);
                 INSERT INTO chat_contact_requests_out
                     VALUES (x'0404040404040404040404040404040404040404040404040404040404040404',
                             x'0505050505050505050505050505050505050505050505050505050505050505',
                             NULL, x'06', x'07',
                             x'0808080808080808080808080808080808080808080808080808080808080808', 9);",
            )
            .unwrap();
        let store = ClientStore::open(&path).unwrap();
        let row = store.chat_get_invite_request([1u8; 32]).unwrap().expect("the old row survived");
        assert_eq!(row.kind, CHAT_REQUEST_KIND_WELCOME);
        assert!(row.key_package.is_empty());
        assert_eq!(row.decided_at_ms, 0);
        // The greeting columns come with the same open; old rows have none.
        assert_eq!(row.greeting, None);
        let sent = store.chat_list_contact_requests().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].greeting, None);
    }

    fn media_row(kind: i32) -> ChatMediaRow {
        ChatMediaRow {
            kind,
            mime: if kind == 3 { "audio/mp4".into() } else { "image/jpeg".into() },
            width: if kind == 3 { 0 } else { 64 },
            height: if kind == 3 { 0 } else { 64 },
            duration_ms: if kind == 3 { 1_500 } else { 0 },
            bytes: vec![7; 300],
        }
    }

    const FILE_ID: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    #[test]
    fn media_rows_land_with_their_row_and_cascade_on_clear() {
        let store = ClientStore::open_in_memory().unwrap();
        let out = store.chat_insert_outbound_media([4u8; 32], [1u8; 32], &media_row(1), 0, 1).unwrap();
        let inbound = store.chat_insert_inbound_media([4u8; 32], [2u8; 32], &media_row(3), &[9u8; 32], 2).unwrap();

        let row = store.chat_get_outbound(out).unwrap().unwrap();
        assert_eq!((row.kind, row.body.len(), row.state), (0, 0, 0), "a chat row with an empty body at R0");
        let row = store.chat_get_outbound(inbound).unwrap().unwrap();
        assert_eq!((row.state, row.sender_device_pk.is_some()), (4, true), "an inbound row lands at R4");

        let stored = store.chat_get_media(out).unwrap().expect("the outbound media");
        assert_eq!((stored.kind, stored.bytes.len()), (1, 300));
        assert_eq!(store.chat_get_media(inbound).unwrap().unwrap().duration_ms, 1_500);
        assert!(store.chat_get_media(inbound + 1).unwrap().is_none());

        let metas = store.chat_list_media_meta([4u8; 32], ChatRowWindow::all()).unwrap();
        assert_eq!(metas.iter().map(|m| m.local_seq).collect::<Vec<_>>(), vec![out, inbound]);
        assert!(store.chat_list_media_meta([5u8; 32], ChatRowWindow::all()).unwrap().is_empty());
        // A page holds the media facts of its rows alone.
        let page = store.chat_list_media_meta([4u8; 32], ChatRowWindow { from_seq: Some(out + 1), ..ChatRowWindow::all() }).unwrap();
        assert_eq!(page.iter().map(|m| m.local_seq).collect::<Vec<_>>(), vec![inbound]);
    }

    #[test]
    fn usage_and_clear_count_the_media_bytes() {
        let store = ClientStore::open_in_memory().unwrap();
        store.chat_insert_outbound_media([4u8; 32], [1u8; 32], &media_row(1), 0, 1).unwrap();
        store.chat_insert_outbound([4u8; 32], [3u8; 32], b"abcd", 4, 3).unwrap();
        store.chat_insert_outbound_media([5u8; 32], [4u8; 32], &media_row(3), 4, 4).unwrap();

        let usage = store.chat_usage().unwrap();
        assert_eq!(usage.len(), 2, "one entry per group that has rows");
        let four = usage.iter().find(|u| u.group_id == [4u8; 32]).unwrap();
        assert_eq!((four.messages, four.bytes), (2, 4 + 300), "the media row counts as a message, its bytes as bytes");
        assert_eq!(usage[1].bytes, 300);

        let stats = store.chat_clear_history(&[[4u8; 32]]).unwrap();
        assert_eq!(stats, ChatClearStats { messages: 2, bytes: 304 });
        assert!(store.chat_list_media_meta([4u8; 32], ChatRowWindow::all()).unwrap().is_empty(), "the media went with its rows");
        assert_eq!(store.chat_list_media_meta([5u8; 32], ChatRowWindow::all()).unwrap().len(), 1, "the other group is untouched");
    }

    #[test]
    fn an_upload_in_flight_is_not_a_send_in_flight() {
        // docs/15 §6.3: the attachment row lands at once as UPLOADING and
        // no resend scan, stale sweep or retry entry touches it until the
        // upload is over.
        let store = ClientStore::open_in_memory().unwrap();
        let seq = store
            .chat_insert_outbound_attachment([4u8; 32], [9u8; 32], FILE_ID, b"meta", 300_000, 1_800_000_000_000)
            .unwrap();
        let row = store.chat_get_attachment(seq).unwrap().expect("the attachment row");
        assert_eq!(
            (row.file_id.as_str(), row.plain_size, row.transfer_state, row.transferred_bytes, row.fail_code),
            (FILE_ID, 300_000, ATTACHMENT_UPLOADING, 0, 0)
        );
        assert_eq!(store.chat_get_media(seq).unwrap(), None, "no inline media beside it");
        let outbound = store.chat_get_outbound(seq).unwrap().expect("the message row");
        assert_eq!((outbound.state, outbound.body.len(), outbound.kind), (0, 0, 0));
        assert!(store.chat_list_sending().unwrap().is_empty(), "the resend scan skips it");
        assert!(store.chat_fail_stale_sending(1_800_000_000_001, 1_800_000_000_002).unwrap().is_empty(), "the stale sweep skips it");
        assert_eq!(store.chat_get_outbound(seq).unwrap().unwrap().state, 0, "not failed behind the sweep's back");

        assert!(store.chat_set_attachment_state(seq, ATTACHMENT_DOWNLOADING, 5_000, 0, 1_800_000_000_001).unwrap());
        assert_eq!(store.chat_list_sending().unwrap().len(), 1, "once the upload is over the row sends like any other");
        assert_eq!(store.chat_list_attachments_in_state(ATTACHMENT_DOWNLOADING).unwrap()[0].local_seq, seq);
        assert!(!store.chat_set_attachment_state(seq + 1, ATTACHMENT_READY, 1, 0, 1).unwrap(), "no row, no change");
    }

    #[test]
    fn usage_clear_and_the_file_list_follow_the_attachment_rows() {
        let store = ClientStore::open_in_memory().unwrap();
        let outbound = store
            .chat_insert_outbound_attachment([4u8; 32], [9u8; 32], FILE_ID, b"meta", 300_000, 1)
            .unwrap();
        let inbound = store
            .chat_insert_inbound_attachment([4u8; 32], [10u8; 32], &"ab".repeat(32), b"meta", 12, &[3u8; 32], 1)
            .unwrap();
        assert_eq!(
            store.chat_get_outbound(inbound).unwrap().unwrap().sender_device_pk.as_deref(),
            Some([3u8; 32].as_slice())
        );
        assert_eq!(store.chat_get_attachment(inbound).unwrap().unwrap().transfer_state, ATTACHMENT_REMOTE);
        assert_eq!(store.chat_usage().unwrap()[0].bytes, 0, "a file that is not on disk is not counted");

        assert!(store.chat_set_attachment_state(inbound, ATTACHMENT_READY, 12, 0, 2).unwrap());
        assert_eq!(store.chat_usage().unwrap()[0].bytes, 12, "a file on disk counts its plain size");
        assert_eq!(
            store.chat_attachment_files(&[[4u8; 32], [5u8; 32]]).unwrap(),
            vec![FILE_ID.to_string(), "ab".repeat(32)],
            "every file of the groups, ordered"
        );

        let stats = store.chat_clear_history(&[[4u8; 32]]).unwrap();
        assert_eq!(stats, ChatClearStats { messages: 2, bytes: 12 }, "the clear counts what was on disk");
        assert_eq!(store.chat_get_attachment(outbound).unwrap(), None, "the rows went with their message rows");
        assert!(store.chat_usage().unwrap().is_empty());
    }

    #[test]
    fn a_file_id_that_is_not_a_hex_name_is_refused() {
        // The id names a file on disk: no separator, no case, exactly 64
        // lowercase hex characters.
        let store = ClientStore::open_in_memory().unwrap();
        for bad in ["../etc/passwd".to_string(), "A".repeat(64), "ab".repeat(31)] {
            let err = store.chat_insert_outbound_attachment([4u8; 32], [9u8; 32], &bad, b"meta", 1, 1);
            assert!(matches!(err, Err(ClientStoreError::InvalidIdentifier)), "{bad}");
        }
        assert!(store.chat_list_attachments_in_state(ATTACHMENT_UPLOADING).unwrap().is_empty(), "nothing landed");
    }

    #[test]
    fn every_attachment_file_id_is_listed_once() {
        let store = ClientStore::open_in_memory().unwrap();
        store
            .chat_insert_outbound_attachment([4u8; 32], [9u8; 32], FILE_ID, b"meta", 10, 1_800_000_000_000)
            .unwrap();
        store
            .chat_insert_outbound_attachment([4u8; 32], [10u8; 32], &"ab".repeat(32), b"meta", 10, 1_800_000_000_001)
            .unwrap();
        assert_eq!(
            store.chat_attachment_file_ids().unwrap(),
            vec![FILE_ID.to_string(), "ab".repeat(32)],
            "every row's file, ordered"
        );
    }

    #[test]
    fn the_light_list_leaves_the_envelope_behind() {
        let store = ClientStore::open_in_memory().unwrap();
        let seq = store.chat_insert_outbound([4u8; 32], [3u8; 32], b"abcd", 0, 1).unwrap();
        store.chat_set_outbound_envelope(seq, b"sealed").unwrap();

        let full = store.chat_list_outbound([4u8; 32]).unwrap();
        let light = store.chat_list_outbound_light([4u8; 32], ChatRowWindow::all()).unwrap();
        assert_eq!(full[0].envelope.as_deref(), Some(b"sealed".as_slice()));
        assert_eq!(light[0].envelope, None);
        assert_eq!((light[0].local_seq, light[0].body.clone()), (full[0].local_seq, full[0].body.clone()));
    }

    #[test]
    fn a_row_page_takes_the_newest_rows_before_a_cursor_oldest_first() {
        // Ten-thousand-record conversations (2026-12-06): the timeline
        // opens on the newest page and pages back from its oldest row.
        let store = ClientStore::open_in_memory().unwrap();
        let mut seqs = Vec::new();
        for i in 0..7u8 {
            seqs.push(store.chat_insert_outbound([4u8; 32], [i; 32], &vec![b'a'; i as usize + 1], 4, i as u64 + 1).unwrap());
        }
        store.chat_insert_outbound([5u8; 32], [9u8; 32], b"other group", 4, 1).unwrap();
        let light = |window: ChatRowWindow| {
            store
                .chat_list_outbound_light([4u8; 32], window)
                .unwrap()
                .iter()
                .map(|row| row.local_seq)
                .collect::<Vec<_>>()
        };

        // The newest three, oldest first; the other group's row is not a page row.
        assert_eq!(light(ChatRowWindow::page(None, 3)), seqs[4..]);
        // The three before the page's oldest row.
        assert_eq!(light(ChatRowWindow::page(Some(seqs[4]), 3)), seqs[1..4]);
        // A cursor past the end answers an empty page.
        assert!(light(ChatRowWindow::page(Some(seqs[0]), 3)).is_empty());
        // Unbounded: every row.
        assert_eq!(light(ChatRowWindow::all()), seqs);
        // A limit of zero still answers one row.
        assert_eq!(light(ChatRowWindow::page(None, 0)), seqs[6..]);
    }

    #[test]
    fn stickers_are_deduplicated_by_digest_ordered_oldest_first_and_removable() {
        let store = ClientStore::open_in_memory().unwrap();
        let (first, added) = store.sticker_add(&[1u8; 32], "image/webp", 64, 64, &[3; 100], 10).unwrap();
        assert!(added, "the first insert is new");
        let (same, added_again) = store.sticker_add(&[1u8; 32], "image/webp", 64, 64, &[3; 100], 20).unwrap();
        assert_eq!((same, added_again), (first, false), "the digest is already there");
        let (second, _) = store.sticker_add(&[2u8; 32], "image/jpeg", 32, 32, &[4; 50], 5).unwrap();

        let list = store.sticker_list().unwrap();
        assert_eq!(list.iter().map(|s| s.sticker_id).collect::<Vec<_>>(), vec![second, first], "added_at_ms, then id");
        assert_eq!(list[1].sha256, [1u8; 32]);
        let got = store.sticker_get(second).unwrap().unwrap();
        assert_eq!((got.mime.as_str(), got.bytes.len()), ("image/jpeg", 50));

        assert!(store.sticker_remove(first).unwrap());
        assert!(!store.sticker_remove(first).unwrap(), "a second remove finds nothing");
        assert_eq!(store.sticker_list().unwrap().len(), 1);
        assert!(store.sticker_get(first).unwrap().is_none());
    }
}
