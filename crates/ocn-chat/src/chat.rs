//! ChatCore: headless send/receive orchestration over MlsService (spec
//! M5.1 §3-§4, §8). No network: callers drive envelope transport; ChatCore
//! persists chat rows through `MlsService::store()` (a' borrow), runs the
//! R0-R4 machine, and auto-acks inbound chat messages.

use ocn_client::mls::{DeliveredMessage, Handled, MlsService, RoutePhase, ServiceError};
use ocn_core::mls::ConversationError;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};

use ocn_client::store::{
    ChatAttachmentMeta, ChatClearStats, ChatContactRequestOutRow, ChatConversationRow,
    ChatGroupInviteRow,
    ChatGroupRequestRow, ChatInviteRequestRow, ChatMediaRow, ChatOutboundRow, ChatRowWindow,
    ChatAttachmentRow, ChatPendingInviteRow, ChatProfileRow, ChatStickerMeta, ClientStore,
    ClientStoreError,
    MlsConversationStatus, RelayPrefRow, CHAT_INVITE_ACCEPTED, CHAT_INVITE_DECLINED,
    CHAT_INVITE_PENDING, CHAT_REQUEST_KIND_CONTACT, CHAT_REQUEST_KIND_WELCOME,
    CHAT_ROW_KIND_CHAT, CHAT_ROW_KIND_GROUP_INVITE, CHAT_ROW_KIND_INVITE_ACCEPTED,
    CHAT_ROW_KIND_SYSTEM, GROUP_INVITE_DECLINED, GROUP_INVITE_JOINED, GROUP_INVITE_PENDING,
    GROUP_INVITE_REQUESTED, GROUP_INVITE_UNRESPONSIVE, REMOVED_DISSOLVED, REMOVED_KICKED,
    REMOVED_LEAVING, REMOVED_NO, ATTACHMENT_DOWNLOADING, ATTACHMENT_FAILED, ATTACHMENT_READY,
    ATTACHMENT_REMOTE, ATTACHMENT_UPLOADING,
};
use ocn_client::{ClientConfig, ClientError, ClientHandle, RelayInfo};
use ocn_core::envelope::verify_envelope;
use ocn_core::mls::OcnSigner;
use ocn_proto::v1::{
    CacheSyncRequest, ContactRequestBody, GroupAdmissionTicket, GroupAdmissionTicketClaims,
    GroupRole, MessageEnvelope, MessageEnvelopeBody, MessageSubmitResponse, MessageType,
    ProtocolVersion, RouteSubscribeRequest, SubmitStatus,
};
use openmls::prelude::tls_codec::{Deserialize as _, Serialize as _};
use openmls::prelude::{KeyPackageIn, OpenMlsProvider as _, ProtocolVersion as MlsVersion};
use prost::Message as _;
use rand::RngCore;
use sha2::{Digest, Sha256};

use crate::chat_payload::{
    chat_payload::Kind, media_kind, ChatMedia, ChatPayload, GroupInvite, GroupInviteRowBody,
    GroupJoinRequest, GroupMeta, GroupWelcome, ProfileMessage, ProfileRequest, TicketRenewal,
    SystemRowBody, SYSTEM_EVENT_CREATED, SYSTEM_EVENT_DISSOLVED, SYSTEM_EVENT_JOINED,
    SYSTEM_EVENT_LEFT, SYSTEM_EVENT_MEMBER_JOINED, SYSTEM_EVENT_REMOVED, SYSTEM_EVENT_RENAMED,
};
use ocn_core::group_control::MemberTicketBinding;
use ocn_core::ticket::{member_ticket, verify_ticket};
use crate::attachment::{
    self, parse_blob_location, AttachmentMeta, ATTACHMENT_FAIL_ALL_RELAYS,
    ATTACHMENT_FAIL_NO_LOCATION,
};
use crate::media::{self, MediaMeta};
use crate::profile::{
    check_picture, clean_nickname, OWN_AVATAR_MAX_BYTES, RECEIVE_AVATAR_MAX_BYTES,
    PROFILE_FUTURE_SLACK_MS,
};
use crate::identity::ChatIdentity;
use crate::card::CardValidity;
use crate::state::{advance, SendEvent};
use crate::transfer::{DownloadTarget, TransferHub, TransferReport, MAX_UPLOAD_RELAYS, SECOND_RELAY_GRACE};
use crate::direct::DirectHub;

/// Events ChatCore emits while handling sends and receives; the UI layer
/// (M5.3) renders from these plus store queries.
#[derive(Debug, Clone)]
pub enum ChatEvent {
    MessageNew {
        group_id: [u8; 32],
        local_seq: u64,
        inbound: bool,
    },
    MessageStateChanged {
        group_id: [u8; 32],
        local_seq: u64,
        state: u8,
    },
    /// An attachment's transfer state or byte count moved (docs/15 §7.2).
    /// `state` is `ATTACHMENT_*` as `ocn_client::store` numbers it.
    AttachmentState {
        group_id: [u8; 32],
        local_seq: u64,
        state: i32,
        transferred_bytes: u64,
        fail_code: i32,
    },
    /// A LAN direct pull's byte count, or how many received an own file
    /// (LAN direct transfer spec §7.2). The row's state does not move: a
    /// pulled row stays REMOTE, a served one READY.
    DirectState {
        group_id: [u8; 32],
        local_seq: u64,
        transferred_bytes: u64,
        received_by: u32,
    },
    AckCount {
        group_id: [u8; 32],
        /// The outbound row the ack counts for: the panel raises its
        /// counter in place, without reading the timeline again.
        local_seq: u64,
        message_id: [u8; 32],
        acks: u64,
    },
    GapDetected {
        group_id: [u8; 32],
        through_sequence: u64,
    },
    ConversationUpdated {
        group_id: [u8; 32],
    },
    /// The invitee joined a group we invited them to (their Welcome was
    /// processed on this side, spec M5.2 §2.4).
    ContactJoined {
        group_id: [u8; 32],
    },
    /// Somebody sent us a Welcome on our invite route and it waits for a
    /// decision (spec 2026-11-29 §4). Not a join: nothing to open yet.
    InviteReceived {
        sender_device_pk: [u8; 32],
    },
    /// The peer's "invite accepted" notice landed (2026-11-29): the
    /// inviting side's conversation is established by it. Not a
    /// `MessageNew`: nothing to count as unread.
    InviteAccepted {
        group_id: [u8; 32],
        local_seq: u64,
    },
    /// We said yes to an application (spec 2026-11-29 §7.5): the group
    /// exists, the Welcome is queued for the applicant's invite route.
    ContactInvited {
        group_id: [u8; 32],
        peer_user_id: [u8; 32],
    },
    // V1.2 groups (spec §3.4)
    GroupCreated { group_id: [u8; 32] },
    GroupJoined { group_id: [u8; 32] },
    GroupLeft { group_id: [u8; 32] },
    GroupUpdated { group_id: [u8; 32] },
    /// An invite card landed in the DM `dm_group_id` (spec §4.3), or its
    /// status changed after a request / an answer.
    GroupInviteChanged { dm_group_id: [u8; 32], target_group_id: [u8; 32] },
    RemovedFromGroup { group_id: [u8; 32], dissolved: bool },
    RouteRotated { group_id: [u8; 32] },
    RouteRetired { group_id: [u8; 32], route_id_old: [u8; 32] },
}

/// What scanning a card led to (spec 2026-11-29 §7.1): the old card's
/// invite, or an application back to a new-format card's holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppliedContact {
    Invited { group_id: [u8; 32] },
    Requested { target_user_id: [u8; 32], target_device_pk: [u8; 32] },
}

/// What a landed row carries beside its body (docs/15 §6.4).
#[allow(clippy::large_enum_variant)]
enum Landed<'a> {
    Plain,
    /// Inline media: the bytes land with the row.
    Media(&'a ChatMediaRow),
    /// A file still out on the relays: only its meta lands, as REMOTE.
    Attachment { file_id: String, meta: AttachmentMeta },
}

/// What "send it again" means for one failed row (docs/15 §6.3, §6.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryPlan {
    /// The file is on this device and was never fully uploaded: upload
    /// it, then send.
    Upload,
    /// The file is on the relays and only the message failed: the
    /// ordinary resend (`retry_row`).
    Send,
    /// The file is not on this device but the relays hold it: download.
    Download,
    /// The file is gone here and nothing was uploaded.
    FileGone,
}

/// What the user picked to send (docs/15 §6.3, step 1): the file, and
/// what the card shows beside it.
#[derive(Debug)]
pub struct NewAttachment {
    pub name: String,
    pub mime: String,
    /// `attachment_kind::FILE` or `attachment_kind::ORIGINAL`.
    pub kind: u32,
    pub thumb: Option<Vec<u8>>,
    pub thumb_mime: Option<String>,
    pub source: PathBuf,
}

/// What an upload job needs from the core (docs/15 §6.3): everything but
/// the network, which the job takes from its `ClientHandle`.
#[derive(Clone)]
pub struct UploadTarget {
    pub local_seq: u64,
    pub group_id: [u8; 32],
    pub file_id: String,
    /// The kept plain file, read chunk by chunk.
    pub kept_path: PathBuf,
    pub route_id: [u8; 32],
    pub ticket: GroupAdmissionTicket,
    /// The group's epoch the ticket is shown with on every blob request.
    pub epoch: u64,
    /// Without locations: the upload writes them.
    pub meta: AttachmentMeta,
}

/// How long a used card stays refused (2026-11-29): the record ages out so
/// the table does not grow with every card ever scanned.
pub const CARD_MEMORY_MS: u64 = 3 * 86_400_000;

/// Minimum spacing between two profile replies to the same peer (spec §4.3).
pub const PROFILE_REPLY_COOLDOWN_MS: u64 = 60_000;

/// A ticket with less than this left is renewed (V1.1-C spec §3.1).
pub const RENEW_BEFORE_MS: u64 = 60 * 86_400_000;
/// Minimum spacing between two whole-roster renewal pushes of one group.
pub const RENEW_PUSH_INTERVAL_MS: u64 = 24 * 3_600_000;
/// Minimum spacing between two periodic renewal requests of one group.
pub const RENEW_REQUEST_INTERVAL_MS: u64 = 3_600_000;
/// Minimum spacing between two requests a Chat from the issuer triggers.
pub const RENEW_REQUEST_ON_CHAT_INTERVAL_MS: u64 = 300_000;
/// Minimum spacing between two renewal replies to one device.
pub const RENEW_REPLY_COOLDOWN_MS: u64 = 60_000;

/// How long an own send no relay took stays "sending" before the tick reads
/// it as failed (acceptance 2026-11-28).
pub const SEND_RETRY_WINDOW_MS: u64 = 5 * 60_000;
/// A sealed envelope lives `ttl_seconds` (600 s) on a relay. One sealed
/// this recently goes out again as is; an older one is sealed afresh.
pub const ENVELOPE_FRESH_MS: u64 = 9 * 60_000;

/// Who decides whether a Welcome on our invite route joins (spec
/// 2026-11-29 §4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvitePolicy {
    /// The user: the Welcome lands as a request (the product default).
    Manual,
    /// Nobody: the Welcome joins on arrival (tests and headless peers that
    /// expect the behaviour before 2026-11-29).
    Auto,
}

/// Pending invite requests kept at most (spec 2026-11-29 §4): past it the
/// oldest pending one goes.
pub const MAX_PENDING_INVITE_REQUESTS: usize = 100;

/// V1.2 spec §3.5: the soft member limit of a group.
pub const GROUP_MEMBER_LIMIT: usize = 100;
/// V1.2 spec §4.4: how often a join request is resent.
pub const JOIN_REQUEST_RETRY_MS: u64 = 60_000;
/// V1.2 spec §4.4: how long a join request is resent before "unresponsive".
pub const JOIN_REQUEST_GIVE_UP_MS: u64 = 7 * 86_400_000;
/// V1.2 spec §5.7 (S1): how far ahead of our clock a group-meta stamp may be.
pub const META_FUTURE_SLACK_MS: u64 = 86_400_000;

pub struct ChatCore {
    pub(crate) mls: MlsService,
    pub(crate) identity: ChatIdentity,
    /// Envelopes queued outside the send path, awaiting transport:
    /// auto-acks and profile traffic (V1.1-B spec §4). ChatService sends
    /// the head of the queue one envelope at a time (`submit_one_envelope`,
    /// which leaves it in place when no relay can be asked); only headless
    /// tests drain it whole via take_pending_envelopes.
    pub(crate) pending_envelopes: Vec<MessageEnvelope>,
    /// Per-run memory of the profile pull (spec §4.3, P21).
    profile_sync: ProfileSyncState,
    /// Per-run memory of the ticket renewal and the invite resend tiers
    /// (V1.1-C spec §10), all keyed by an injected `now_ms`.
    renew_pushed: HashMap<[u8; 32], u64>,
    renew_requested: HashMap<[u8; 32], u64>,
    renew_replied: HashMap<([u8; 32], [u8; 32]), u64>,
    self_minted_expired: HashSet<[u8; 32]>,
    invite_last_resend: HashMap<[u8; 32], u64>,
    /// When each outgoing application was last resent (spec 2026-11-29
    /// §7.7), by target device; absent = never.
    request_last_resend: HashMap<[u8; 32], u64>,
    /// When each group join request was last resent (V1.2 spec §4.4), by
    /// group; absent = never. Memory-only by decision (review M7): after a
    /// restart the first tick resends each still-requested invite once
    /// immediately, which is bounded by the persisted `requested_at_ms`
    /// give-up window — persisting the stamps would add a schema column for
    /// one duplicate envelope at most.
    group_request_last_resend: HashMap<[u8; 32], u64>,
    /// When each `REMOVED_LEAVING` group's proposal was last re-sent
    /// (R27 safety net), by group; absent = never. Memory-only like the
    /// join-request stamps: a restart re-proposes once immediately, which
    /// is exactly what the net is for.
    leave_last_resend: HashMap<[u8; 32], u64>,
    /// How far this core's clock runs ahead of the wall clock (tests).
    clock_offset_ms: u64,
    /// Manual in the product; Auto in tests that feed a Welcome straight
    /// in (ruling P10).
    invite_policy: InvitePolicy,
    /// Where attachment files live (docs/15 §6.2): `<file_id>` finished,
    /// `<file_id>.part` half downloaded. None in a headless core: nothing
    /// is kept, read or deleted.
    attachment_dir: Option<PathBuf>,
    /// Whether files go over the LAN this run (LAN direct transfer spec
    /// §4); off until the user turns it on.
    lan_direct: bool,
}

/// Peers already asked this run, and when each was last answered.
#[derive(Default)]
struct ProfileSyncState {
    asked: HashSet<[u8; 32]>,
    last_reply_ms: HashMap<[u8; 32], u64>,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

impl ChatCore {
    pub fn new(mls: MlsService, identity: ChatIdentity) -> Self {
        Self {
            mls,
            identity,
            pending_envelopes: Vec::new(),
            profile_sync: ProfileSyncState::default(),
            renew_pushed: HashMap::new(),
            renew_requested: HashMap::new(),
            renew_replied: HashMap::new(),
            self_minted_expired: HashSet::new(),
            invite_last_resend: HashMap::new(),
            request_last_resend: HashMap::new(),
            group_request_last_resend: HashMap::new(),
            leave_last_resend: HashMap::new(),
            clock_offset_ms: 0,
            invite_policy: InvitePolicy::Manual,
            attachment_dir: None,
            lan_direct: false,
        }
    }

    /// This core's clock: the wall clock plus the test offset.
    fn now(&self) -> u64 {
        now_ms() + self.clock_offset_ms
    }

    /// Test-only: move the clock ahead (cooldowns, future stamps).
    #[cfg(test)]
    fn advance_clock(&mut self, ms: u64) {
        self.clock_offset_ms += ms;
    }

    /// Switch who decides on a Welcome on our invite route. Tests and
    /// headless peers opt into `Auto`; the product never changes it.
    pub fn set_invite_policy(&mut self, policy: InvitePolicy) {
        self.invite_policy = policy;
    }

    /// Name the attachments directory (docs/15 §6.2): from here files are
    /// kept, read and deleted. `ChatService::open_with_attachments` is the
    /// caller; a headless core has none.
    pub fn set_attachment_dir(&mut self, dir: Option<PathBuf>) {
        self.attachment_dir = dir;
    }

    pub fn store(&self) -> &ClientStore {
        self.mls.store()
    }

    /// Read-only UserID accessor (avoids minting a fresh MLS KeyPackage just
    /// to display the user's own identity).
    pub fn user_id(&self) -> [u8; 32] {
        self.identity.root.user_id()
    }



}

/// Relay multiaddrs a queued envelope should be delivered to (from the peer's
/// identity card; the caller owns transport).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerTarget(pub Vec<String>);

/// One row of the group drawer (V1.2 spec §7.1 `GroupMemberDto`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupMember {
    pub user_id: [u8; 32],
    pub device_pk: [u8; 32],
    pub leaf_index: u32,
    pub name: String,
    pub avatar_updated_at_ms: Option<u64>,
    pub is_self: bool,
    /// Whoever issued the ticket in effect (R14) — the drawer's "Owner" badge.
    pub is_owner: bool,
}

/// The thumb is user content: Debug prints its length.
impl std::fmt::Debug for AttachmentView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AttachmentView")
            .field("name", &self.name)
            .field("mime", &self.mime)
            .field("plain_size", &self.plain_size)
            .field("kind", &self.kind)
            .field("state", &self.state)
            .field("transferred_bytes", &self.transferred_bytes)
            .field("fail_code", &self.fail_code)
            .field("expires_at_ms", &self.expires_at_ms)
            .field("expired", &self.expired)
            .field("thumb_len", &self.thumb.as_ref().map(Vec::len))
            .field("thumb_mime", &self.thumb_mime)
            .field("direct_only", &self.direct_only)
            .field("received_by", &self.received_by)
            .field("member_count", &self.member_count)
            .finish()
    }
}

/// How long a pending invite stays acceptable (V1.1-C spec §9.1): a
/// pending invite older than this is never resent and the UI stops
/// offering "accept". Public so the shell reuses the same number for copy.
pub const INVITE_TTL_MS: u64 = 72 * 3_600_000;

/// A ContactRequest is at most this many bytes of payload plus sender card
/// (spec 2026-11-29 §4); anything larger is dropped before parsing.
pub const CONTACT_REQUEST_MAX_BYTES: usize = 8_192;
/// The longest greeting on an application (2026-12-01): 80 characters of
/// any script in UTF-8. The shell's textarea caps the characters; this
/// caps the bytes a caller could still send.
pub const GREETING_MAX_BYTES: usize = 320;

/// How long an outgoing application waits for an answer before it is
/// cancelled (§7.7): the same 72 hours as an old-flow invite.
pub const CONTACT_REQUEST_TTL_MS: u64 = INVITE_TTL_MS;

/// How long a declined application stays silent (spec 2026-11-29 §7.4).
pub const CONTACT_REQUEST_SILENCE_MS: u64 = 7 * 86_400_000;

/// The relay-side lifetime of a Welcome envelope (spec §9.1): the same
/// three days, in the envelope's unit.
pub const WELCOME_TTL_SECONDS: u32 = 259_200;

/// ChatCore plus a live network handle (spec M5.1 §8): the production
/// service layer. Owns nothing async itself — callers drive pumping and
/// periodic sync; the future Tauri shell wraps this in a tokio task.
pub struct ChatService {
    core: ChatCore,
    handle: ClientHandle,
    /// Relay set last used for sending; auto-acks flushed from pump_once
    /// ride the same set (updated on every send_message_r2).
    relays: Vec<RelayInfo>,
    /// When the next invite-route keepalive is due (two-tier gate: 60s
    /// after success, 10s after a failure).
    invite_subscribe_due: std::time::Instant,
    /// Identity root secret backing the backup key (spec R8). Key
    /// material: never logged, never rendered by Debug.
    root_secret: [u8; 32],
    /// Where the SQLite store lives — the file export_backup seals.
    store_path: std::path::PathBuf,
    /// The bootstrap addresses the client was opened with: a connected
    /// bootstrap peer is a linked relay whatever the discovery cache
    /// holds yet (docs/13 section 9.2, the desktop's mDNS fallback).
    bootstrap: Vec<libp2p::Multiaddr>,
    /// The one upload and the one download of docs/15 §6.5.
    transfers: TransferHub,
    /// Where kept files and finished downloads live (docs/15 §6.2).
    attachments_dir: PathBuf,
    /// The LAN direct transfer's pull job and queues (LAN direct transfer
    /// spec §7).
    direct: DirectHub,
    /// What this device answers LAN peers for right now.
    serving: service_direct::Serving,
    /// Direct-only files whose message still has to go out.
    offers: std::collections::VecDeque<u64>,
    /// Whether the user wants LAN relay discovery on: the direct transfer
    /// needs it while it runs, and the switch alone must not undo that.
    lan_discovery: bool,
}

impl std::fmt::Debug for ChatService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatService")
            .field("relays", &self.relays.len())
            .field("store_path", &self.store_path)
            .finish() // root_secret deliberately absent (spec R8)
    }
}

mod attachments;
mod contacts;
mod direct_rows;
mod conversations;
mod error;
mod group_lifecycle;
mod groups;
mod inbound;
mod profile;
mod requests;
mod routes;
mod send;
mod service;
mod service_direct;
mod service_send;
mod service_sync;
mod tickets;
mod timeline;

pub use contacts::{clean_greeting};
pub use error::{ContactDeleted, ChatError};
pub use groups::{clean_group_name};
pub use service::{RelayView};
pub use service_send::{SubmitVerdict, classify_round, ticket_answers_only, SubmitOutcome};
pub use service_sync::{RelayPull, GapResolveSummary};
pub use timeline::{session_fingerprint_of, AttachmentView, TimelineItem, GroupInviteView, SystemView, display_name_for};

#[cfg(test)]
mod tests;
