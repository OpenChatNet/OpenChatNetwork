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

/// What deleting a contact took (2026-11-29): the conversation rows of
/// that person that went, pending or not, listed or hidden, and the
/// history with them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ContactDeleted {
    pub conversations: u32,
    pub messages: u64,
    pub bytes: u64,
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

#[derive(Debug, thiserror::Error)]
pub enum ChatError {
    // ServiceError is a plain Debug enum (no Display) — converted explicitly.
    #[error("mls: {0:?}")]
    Mls(ServiceError),
    #[error("store: {0}")]
    Store(#[from] ClientStoreError),
    #[error("card: {0}")]
    Card(#[from] crate::card::CardError),
    #[error("identity: {0}")]
    Identity(#[from] crate::identity::IdentityError),
    #[error("client: {0}")]
    Client(#[from] ClientError),
    #[error("network spawn failed: {0}")]
    Spawn(String),
    #[error("relay refused the subscribe")]
    SubscribeRejected,
    #[error("no route ticket cached for this group")]
    NoTicket,
    #[error("malformed envelope or payload")]
    Malformed,
    /// The conversation is not a pending invite (unknown, or already
    /// established): "remove this invite" refuses and touches nothing
    /// (V1.1-A acceptance batch 1, ruling B6).
    #[error("the conversation is not a pending invite")]
    NotPendingInvite,
    /// The phrase-derived identity does not match the identity an
    /// existing store is pinned to (final-review I3): opening would
    /// silently re-key the store, so it is refused. No store content is
    /// touched and no key material appears in the error (R12).
    #[error("recovery phrase does not match this device's stored identity")]
    IdentityMismatch,
    /// A picture failed validation (V1.1-B spec §7: `avatar_invalid`,
    /// `avatar_too_large`).
    #[error("picture: {0}")]
    Picture(#[from] crate::profile::PictureError),
    /// Inline media failed the gate (V1.3 spec §5: `media_too_large`,
    /// `media_invalid`).
    #[error("media: {0}")]
    Media(#[from] crate::media::MediaError),
    /// `set_contact_avatar` on a conversation that is missing or not a DM.
    #[error("conversation not found")]
    NotFound,
    /// This side's route ticket for the conversation ran out and this
    /// device does not issue the route's tickets (V1.1-C spec §7).
    #[error("the conversation's route ticket has expired")]
    TicketExpired,
    /// A failed upload whose kept file is gone while nothing reached the
    /// relays (docs/15 §6.3: the page says the original file is no longer
    /// on this device).
    #[error("the original file is no longer on this device")]
    AttachmentFileGone,
    /// A file that cannot be sent: empty, over the cap, or not readable
    /// on this device (docs/15 §6.3, step 1).
    #[error(transparent)]
    Attachment(#[from] crate::attachment::AttachmentError),
    /// The scanned card is this device's own (one conversation per contact,
    /// 2026-11-29).
    #[error("a device cannot add its own card")]
    CannotAddSelf,
    /// The application's greeting is over `GREETING_MAX_BYTES`.
    #[error("greeting over {GREETING_MAX_BYTES} bytes")]
    GreetingTooLong,
    /// The contact already has a standing conversation; the id names it
    /// (the shell answers with the code only, the chat is on the list).
    #[error("this contact already has a conversation")]
    AlreadyContact { group_id: [u8; 32] },
    /// An invite to this contact waits for the other side; the id is the
    /// waiting invite.
    #[error("an invite to this contact is already waiting")]
    InviteAlreadyPending { group_id: [u8; 32] },
    /// The card's KeyPackage went into an invite the other side already
    /// accepted: their side has spent it, so a new invite built from it
    /// would fail over there (`mls: NotActive`). The id is that chat.
    #[error("this card was already used for an accepted invite")]
    CardUsed { group_id: [u8; 32] },
    /// The scanned card's invite ticket ran out (spec 2026-11-29 §3):
    /// the holder must generate a new card.
    #[error("the card's invite ticket has expired")]
    CardExpired,
    /// An application to this device already waits for an answer (spec
    /// 2026-11-29 §7.1): one pending application per person.
    #[error("an application to this contact is already waiting")]
    RequestAlreadyPending { target_user_id: [u8; 32] },
    #[error("invalid group name")]
    InvalidGroupName,
    #[error("group is full")]
    GroupFull,
    #[error("not the group owner")]
    NotGroupOwner,
    #[error("already a group member")]
    AlreadyGroupMember,
    #[error("group removed")]
    GroupRemoved,
    #[error("the owner cannot leave; dissolve the group instead")]
    OwnerCannotLeave,
    #[error("invalid key package")]
    InvalidKeyPackage,
    #[error("not a direct message")]
    NotADm,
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

/// The attachments directory of a store opened without one (docs/15
/// §6.2): beside it, `<store path>.attachments`.
fn default_attachments_dir(store_path: &Path) -> PathBuf {
    let mut name = store_path.as_os_str().to_os_string();
    name.push(".attachments");
    PathBuf::from(name)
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

/// The route a ticket is for, read from its claims.
fn ticket_route_id(ticket: &GroupAdmissionTicket) -> Result<[u8; 32], ChatError> {
    GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())
        .map_err(|_| ChatError::Malformed)?
        .route_id
        .as_slice()
        .try_into()
        .map_err(|_| ChatError::Malformed)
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

/// What `MlsService::current_route_ticket` says when it holds no ticket.
const NO_CACHED_TICKET: &str = "no cached route ticket for the commit envelope";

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
}

/// Peers already asked this run, and when each was last answered.
#[derive(Default)]
struct ProfileSyncState {
    asked: HashSet<[u8; 32]>,
    last_reply_ms: HashMap<[u8; 32], u64>,
}

/// Short hex prefix for log lines (diagnostics only; never full ids).
fn hex_preview(bytes: &[u8]) -> String {
    let prefix: String = bytes.iter().take(4).map(|b| format!("{b:02x}")).collect();
    format!("{prefix}..")
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

fn envelope_msg_id(envelope: &MessageEnvelope) -> Result<[u8; 32], ChatError> {
    envelope
        .message_id
        .as_slice()
        .try_into()
        .map_err(|_| ChatError::Malformed)
}

/// SHA-256 of a Welcome's `mls_payload`: what tells a resend from a new
/// invite (spec 2026-11-29 §4).
fn payload_hash(payload: &[u8]) -> [u8; 32] {
    Sha256::digest(payload).into()
}

/// Verify a card, naming an expired invite ticket (spec 2026-11-29 §3):
/// every other card failure stays `ChatError::Card`.
fn verify_card(bytes: &[u8], now_ms: u64) -> Result<crate::card::VerifiedIdentityCard, ChatError> {
    crate::card::verify_identity_card(bytes, now_ms).map_err(|err| match err {
        crate::card::CardError::TicketExpired => ChatError::CardExpired,
        other => ChatError::Card(other),
    })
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

    /// Whether a group is a DM, by its conversation row; a row that is
    /// not written yet defers to the member count.
    fn is_dm(&self, group_id: [u8; 32]) -> bool {
        match self.store().chat_get_conversation(group_id) {
            Ok(Some(row)) => row.kind == "dm",
            _ => self
                .mls
                .members(group_id)
                .map(|members| members.len() <= 2)
                .unwrap_or(false),
        }
    }

    /// Profile traffic runs on DMs and on groups alike (V1.2 spec §6.1).
    /// A DM behaves exactly as before — a pending one included, the
    /// joiner's push must land before the notice flips the row. A row not
    /// written yet defers to the member count, like `is_dm`.
    fn profile_scope(&self, group_id: [u8; 32]) -> bool {
        match self.store().chat_get_conversation(group_id) {
            Ok(Some(row)) => row.kind == "dm" || (row.kind == "group" && !row.pending_peer),
            _ => self.is_dm(group_id),
        }
    }

    /// One `conversation_updated` per DM with `peer`: all that a stored
    /// profile or a local picture announces (spec §7).
    fn dm_events_for(&self, peer: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        Ok(self
            .store()
            .chat_list_conversations()?
            .into_iter()
            .filter(|row| row.kind == "dm" && row.peer_user_id == Some(peer))
            .map(|row| ChatEvent::ConversationUpdated { group_id: row.group_id })
            .collect())
    }

    pub fn own_profile_row(&self) -> Result<Option<ChatProfileRow>, ChatError> {
        Ok(self.store().chat_get_profile(self.user_id())?)
    }

    /// The wire form of a stored profile: every push and reply is the
    /// whole current profile, never a delta (spec §4.1).
    fn profile_payload(row: &ChatProfileRow) -> ChatPayload {
        let avatar = row.avatar.clone().unwrap_or_default();
        let avatar_mime = row.avatar_mime.clone().unwrap_or_default();
        ChatPayload::profile(&row.nickname, &avatar, &avatar_mime, row.updated_at_ms)
    }

    /// The "invite accepted" notice at join: the own row (R0, kind 1) and
    /// its envelope queued for transport. Answers the row's seq.
    fn queue_invite_accepted(&mut self, group_id: [u8; 32]) -> Result<u64, ChatError> {
        let (seq, envelope, _ticket) = self.send_invite_accepted(group_id)?;
        self.pending_envelopes.push(envelope);
        Ok(seq)
    }

    /// Seal `payload` for `group_id` and queue it for transport. True when
    /// an envelope was queued. A failure (an expired ticket, MLS) is logged
    /// and dropped: `what` completes the log line ("a ticket renewal is
    /// lost; the peer's next pull asks again").
    fn queue_payload(&mut self, group_id: [u8; 32], payload: &ChatPayload, what: &'static str) -> bool {
        let queued = self.group_route_ticket(group_id).and_then(|ticket| {
            let signer = OcnSigner::new(&self.identity.device);
            self.mls
                .send_envelope(&signer, group_id, &payload.encode(), &ticket, None)
                .map_err(ChatError::Mls)
        });
        match queued {
            Ok(envelope) => {
                self.pending_envelopes.push(envelope);
                true
            }
            Err(err) => {
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    error = %err,
                    "envelope not queued; {what}"
                );
                false
            }
        }
    }

    /// Profile traffic (spec §4.2): a lost envelope is recovered by the
    /// pull, never retried.
    fn queue_profile_payload(&mut self, group_id: [u8; 32], payload: &ChatPayload) {
        self.queue_payload(group_id, payload, "the peer's pull recovers it");
    }

    /// Push the own profile to one conversation (spec §4.1, V1.2 §6.1).
    /// False when it is not an established DM with a known peer or a live
    /// group, or when there is no profile to push; true when an envelope
    /// was queued for transport.
    fn queue_profile_push(&mut self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        let Some(row) = self.store().chat_get_conversation(group_id)? else {
            return Ok(false);
        };
        let in_scope = match row.kind.as_str() {
            "dm" => !row.pending_peer && row.peer_user_id.is_some(),
            // A live group only (V1.2 spec §6.1): nothing is pushed to a
            // group this side left or was removed from.
            "group" => {
                self.store().chat_removed(group_id)?.unwrap_or(REMOVED_NO) == REMOVED_NO
                    && self.group_is_live(group_id)?
            }
            _ => false,
        };
        if !in_scope {
            return Ok(false);
        }
        let Some(own) = self.own_profile_row()? else {
            return Ok(false);
        };
        self.queue_profile_payload(group_id, &Self::profile_payload(&own));
        Ok(true)
    }

    /// Validate and store a received profile (spec §3.2). The key is the
    /// MLS-authenticated sender. A stamp that is not strictly newer than
    /// the stored one is a replay: no write, no event.
    fn on_profile(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
        profile: &ProfileMessage,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        // Any failed check drops the whole message: no write, no event,
        // no reply (spec §3.2). The log carries neither the nickname nor
        // the picture bytes.
        let rejected = if !self.profile_scope(group_id) {
            Some("not a dm or a group")
        } else if profile.updated_at_ms == 0 {
            Some("zero stamp is reserved for the identity-card hint")
        } else if profile.updated_at_ms > self.now() + PROFILE_FUTURE_SLACK_MS {
            Some("stamp too far in the future")
        } else {
            check_picture(&profile.avatar_mime, &profile.avatar, RECEIVE_AVATAR_MAX_BYTES)
                .err()
                .map(|_| "unusable picture")
        };
        if let Some(reason) = rejected {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                user_id = %hex_preview(&sender),
                reason,
                "profile dropped"
            );
            return Ok(Vec::new());
        }
        let has_picture = !profile.avatar.is_empty();
        let row = ChatProfileRow {
            user_id: sender,
            nickname: clean_nickname(&profile.nickname),
            avatar: has_picture.then(|| profile.avatar.clone()),
            avatar_mime: has_picture.then(|| profile.avatar_mime.clone()),
            updated_at_ms: profile.updated_at_ms,
            received_at_ms: self.now(),
        };
        if !self.store().chat_put_profile_if_newer(&row)? {
            return Ok(Vec::new());
        }
        // A row written before this release may still lack its peer.
        if let Some(mut conv) = self.store().chat_get_conversation(group_id)? {
            if conv.peer_user_id.is_none() && conv.kind == "dm" {
                conv.peer_user_id = Some(sender);
                self.store().chat_upsert_conversation(&conv)?;
            }
        }
        // A profile heard in a group refreshes that group too (V1.2 spec
        // §6.1); the DMs with the sender refresh either way.
        let mut events = self.dm_events_for(sender)?;
        if matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group") {
            events.push(ChatEvent::GroupUpdated { group_id });
        }
        Ok(events)
    }

    /// Answer a pull (spec §4.3): only with a stamp strictly newer than
    /// what the peer holds.
    fn on_profile_request(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
        request: &ProfileRequest,
    ) -> Result<(), ChatError> {
        if !self.profile_scope(group_id) {
            return Ok(());
        }
        // Cooldown (spec §4.3): a request inside 60 s of the last reply is
        // not answered; the peer asks again on its next run. Keyed by the
        // peer in a DM, by the group in a group (V1.2 spec §6.1): one
        // broadcast per group per minute, whoever asks.
        let now = self.now();
        let cooldown_key = if self.is_dm(group_id) { sender } else { group_id };
        if let Some(last) = self.profile_sync.last_reply_ms.get(&cooldown_key) {
            if now.saturating_sub(*last) < PROFILE_REPLY_COOLDOWN_MS {
                return Ok(());
            }
        }
        let Some(own) = self.own_profile_row()? else {
            return Ok(());
        };
        if own.updated_at_ms <= request.known_updated_at_ms {
            return Ok(());
        }
        self.profile_sync.last_reply_ms.insert(cooldown_key, now);
        self.queue_profile_payload(group_id, &Self::profile_payload(&own));
        Ok(())
    }

    /// The first inbound Chat from a peer this run asks for their profile
    /// (spec §4.3): in a DM or a live group, once per peer per run,
    /// carrying the stamp we hold.
    fn maybe_queue_profile_request(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
    ) -> Result<(), ChatError> {
        if !self.profile_scope(group_id) {
            return Ok(());
        }
        if !self.profile_sync.asked.insert(sender) {
            return Ok(());
        }
        let known = self
            .store()
            .chat_get_profile(sender)?
            .map(|row| row.updated_at_ms)
            .unwrap_or(0);
        self.queue_profile_payload(group_id, &ChatPayload::profile_request(known));
        Ok(())
    }

    /// Install the issuer's renewal (V1.1-C spec §6.2). Any failed check
    /// drops the whole envelope: no write, no event, no error — the issuer
    /// pushes again. Returns one `ConversationUpdated` when the
    /// conversation was expired and is not any more.
    fn on_ticket_renewal(
        &mut self,
        group_id: [u8; 32],
        sender_user_id: [u8; 32],
        renewal: &TicketRenewal,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let now = self.now();
        let ignored = |why: &str| {
            tracing::debug!(
                group_id = %hex_preview(&group_id),
                reason = why,
                "ticket renewal ignored"
            );
            Vec::new()
        };
        // 1. A ticket to compare against.
        let Some((_, cached_claims)) = self.effective_ticket(group_id)? else {
            return Ok(ignored("no cached ticket"));
        };
        // 2. The sender is the issuer of the ticket we hold.
        if sender_user_id.as_slice() != cached_claims.issuer_user_id.as_slice() {
            return Ok(ignored("the sender is not the issuer"));
        }
        // 3. Our binding.
        let own_pk = self.identity.device.public_key();
        let Some(binding) = renewal.tickets.iter().find(|b| b.member_device_id == own_pk) else {
            return Ok(ignored("no binding for this device"));
        };
        // 4. Signature, issuer consistency, route anchor, clock, epoch.
        let route_id = self.route_of_group(group_id)?;
        let epoch = self.mls.epoch(group_id).map_err(ChatError::Mls)?;
        let claims = match verify_ticket(&binding.ticket, now, &route_id, epoch) {
            Ok(claims) => claims,
            Err(err) => return Ok(ignored(&format!("ticket not valid on this route: {err:?}"))),
        };
        // 5. The same issuer as the ticket we hold, and the salt of the
        //    route as derived from it.
        let Some((_, route_key)) = self.stored_route(group_id)? else {
            return Ok(ignored("no conversation record"));
        };
        let Ok(issuer_pk) = <[u8; 32]>::try_from(claims.issuer_public_key.as_slice()) else {
            return Ok(ignored("issuer key is not 32 bytes"));
        };
        let derived = ocn_core::route::derive_route(&group_id, &route_key, &issuer_pk);
        if claims.issuer_user_id != cached_claims.issuer_user_id
            || claims.issuer_public_key != cached_claims.issuer_public_key
        {
            return Ok(ignored("another issuer"));
        }
        if claims.route_salt != derived.route_salt {
            return Ok(ignored("the salt is not the route's"));
        }
        // 6. For this user and this device, in every id form.
        if claims.member_user_id != self.identity.root.user_id()
            || claims.member_device_id != own_pk
            || claims.member_device_public_key != own_pk
            || claims.member_peer_id != crate::identity::peer_id_bytes(&own_pk)
        {
            return Ok(ignored("the ticket is not for this device"));
        }
        // 7. The full member permissions.
        if ["submit", "sync", "subscribe"]
            .iter()
            .any(|need| !claims.permissions.iter().any(|p| p == need))
        {
            return Ok(ignored("permissions are missing"));
        }
        // 8. Strictly newer than what we hold.
        if claims.expires_at_ms <= cached_claims.expires_at_ms {
            return Ok(ignored("not newer than the ticket in effect"));
        }
        self.mls
            .install_route_ticket(group_id, binding.ticket.clone())
            .map_err(ChatError::Mls)?;
        self.self_minted_expired.remove(&group_id);
        // The list showed the expired line while the ticket was past its
        // time, legacy, or refused by the relays: it re-reads now.
        let refused_line = self.clear_ticket_refused(group_id)?;
        let line_was_up =
            legacy_ticket(&cached_claims) || now > cached_claims.expires_at_ms || refused_line;
        Ok(if line_was_up {
            vec![ChatEvent::ConversationUpdated { group_id }]
        } else {
            Vec::new()
        })
    }

    /// Answer a renewal request (V1.1-C spec §6.3): only the route's
    /// issuer answers, only a device on the roster, one ticket for that
    /// device, at most once a minute per device.
    fn on_ticket_renew_request(
        &mut self,
        group_id: [u8; 32],
        sender_device_pk: [u8; 32],
    ) -> Result<(), ChatError> {
        let Some((route_id, route_salt)) = self.anchored_route(group_id)? else {
            tracing::debug!(group_id = %hex_preview(&group_id), "renewal request ignored: not the issuer");
            return Ok(());
        };
        let key = (group_id, sender_device_pk);
        let now = self.now();
        if let Some(last) = self.renew_replied.get(&key) {
            if now.saturating_sub(*last) < RENEW_REPLY_COOLDOWN_MS {
                return Ok(());
            }
        }
        let Some(member) = self
            .mls
            .members(group_id)
            .map_err(ChatError::Mls)?
            .into_iter()
            .find(|m| m.device_public_key == sender_device_pk)
        else {
            tracing::debug!(group_id = %hex_preview(&group_id), "renewal request ignored: device not on the roster");
            return Ok(());
        };
        let ticket = self.mint_member_ticket(
            route_id,
            route_salt,
            &member.user_id,
            &member.device_public_key,
            0,
            u64::MAX,
            now,
        );
        let payload = ChatPayload::ticket_renewal(vec![MemberTicketBinding {
            member_device_id: sender_device_pk.to_vec(),
            ticket,
        }]);
        // Recorded only when the reply was actually queued.
        if self.queue_payload(group_id, &payload, "a ticket renewal is lost; the device asks again") {
            self.renew_replied.insert(key, now);
        }
        Ok(())
    }

    /// A Chat from the issuer while our ticket is inside the window asks
    /// for a fresh one now (V1.1-C spec §5.3): a member only, at most once
    /// every `RENEW_REQUEST_ON_CHAT_INTERVAL_MS`. Recorded only when the
    /// request was actually queued — an expired ticket seals nothing.
    fn maybe_queue_ticket_renew_request(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
    ) -> Result<(), ChatError> {
        let now = self.now();
        let Ok(Some((_, claims))) = self.effective_ticket(group_id) else {
            return Ok(());
        };
        if sender.as_slice() != claims.issuer_user_id.as_slice()
            || claims.expires_at_ms.saturating_sub(now) >= RENEW_BEFORE_MS
        {
            return Ok(());
        }
        if let Some(last) = self.renew_requested.get(&group_id) {
            if now.saturating_sub(*last) < RENEW_REQUEST_ON_CHAT_INTERVAL_MS {
                return Ok(());
            }
        }
        if self.queue_payload(
            group_id,
            &ChatPayload::ticket_renew_request(),
            "a ticket renewal request is lost; the next tick asks again",
        ) {
            self.renew_requested.insert(group_id, now);
        }
        Ok(())
    }

    /// One renewal tick (V1.1-C spec §5). The issuer renews itself and
    /// pushes one envelope of tickets to the roster when its own ticket is
    /// inside the window (`RENEW_BEFORE_MS`) or it self-minted after an
    /// expiry — at most once a day. A member inside the window asks the
    /// issuer — at most once an hour; a member whose ticket already ran out
    /// can seal nothing and waits for the issuer's push. A pending invite
    /// and a conversation without an MLS group are skipped. Everything is
    /// queued into `pending_envelopes`; the tick itself emits no event (the
    /// expiry that clears shows on the shell's next list read).
    pub fn maintain_tickets(&mut self, now_ms: u64) -> Result<Vec<ChatEvent>, ChatError> {
        for row in self.store().chat_list_conversations()? {
            let group_id = row.group_id;
            if row.pending_peer {
                continue;
            }
            let marked = self.self_minted_expired.contains(&group_id);
            let claims = match self.effective_ticket(group_id) {
                Ok(Some((_, claims))) => claims,
                Ok(None) => continue,
                Err(err) => {
                    // A row whose MLS group is gone (a restored store).
                    tracing::debug!(
                        group_id = %hex_preview(&group_id),
                        error = %err,
                        "renewal tick skips the conversation"
                    );
                    continue;
                }
            };
            let in_window = claims.expires_at_ms.saturating_sub(now_ms) < RENEW_BEFORE_MS;
            // A legacy ticket (before the route salt) is as good as an
            // expired one on the wire: the issuer renews the whole roster
            // at once, whatever the clock says (acceptance 2026-11-28).
            let legacy = legacy_ticket(&claims);
            if !in_window && !marked && !legacy {
                continue;
            }
            match self.anchored_route(group_id)? {
                Some((route_id, route_salt)) => {
                    let due = self
                        .renew_pushed
                        .get(&group_id)
                        .map_or(true, |last| now_ms.saturating_sub(*last) >= RENEW_PUSH_INTERVAL_MS);
                    // The mark bypasses the day's throttle: the roster has
                    // not been told of the self-minted ticket yet.
                    if !marked && !due {
                        continue;
                    }
                    if let Err(err) = self.renew_own_ticket(group_id, route_id, route_salt, now_ms) {
                        tracing::debug!(
                            group_id = %hex_preview(&group_id),
                            error = %err,
                            "renewal tick skips the self-renewal"
                        );
                        continue;
                    }
                    // A failed build keeps the mark: the next tick pushes.
                    let payload = match self.build_renewal(group_id, route_id, route_salt, now_ms) {
                        Ok(payload) => payload,
                        Err(err) => {
                            tracing::debug!(
                                group_id = %hex_preview(&group_id),
                                error = %err,
                                "renewal tick skips the push"
                            );
                            continue;
                        }
                    };
                    if self.queue_payload(group_id, &payload, "a ticket renewal is lost; the peer's next pull asks again") {
                        self.self_minted_expired.remove(&group_id);
                        self.renew_pushed.insert(group_id, now_ms);
                    }
                }
                None => {
                    // Expired: nothing can be sealed. Legacy: no relay
                    // would take the request. The issuer's push is the way.
                    if now_ms > claims.expires_at_ms || legacy {
                        continue;
                    }
                    let due = self
                        .renew_requested
                        .get(&group_id)
                        .map_or(true, |last| now_ms.saturating_sub(*last) >= RENEW_REQUEST_INTERVAL_MS);
                    if !due {
                        continue;
                    }
                    if self.queue_payload(
                        group_id,
                        &ChatPayload::ticket_renew_request(),
                        "a ticket renewal request is lost; the next tick asks again",
                    ) {
                        self.renew_requested.insert(group_id, now_ms);
                    }
                }
            }
        }
        Ok(Vec::new())
    }

    /// The issuer renews its own ticket (spec §5.2): a fresh one installed
    /// in the slot in effect, and the roster marked as not told — the mark
    /// is spent only by a queued push, so a push that fails this tick is
    /// retried on the next one instead of being forgotten behind the now
    /// fresh own ticket.
    fn renew_own_ticket(
        &mut self,
        group_id: [u8; 32],
        route_id: [u8; 32],
        route_salt: [u8; 32],
        now_ms: u64,
    ) -> Result<(), ChatError> {
        let own_pk = self.identity.device.public_key();
        let own = self.mint_member_ticket(
            route_id,
            route_salt,
            &self.identity.root.user_id(),
            &own_pk,
            0,
            u64::MAX,
            now_ms,
        );
        self.mls.install_route_ticket(group_id, own).map_err(ChatError::Mls)?;
        self.self_minted_expired.insert(group_id);
        self.clear_ticket_refused(group_id)?;
        Ok(())
    }

    /// The issuer's push (spec §5.1): one binding per roster device, each
    /// a ticket for the route that lives `MEMBER_TICKET_LIFETIME_MS` from
    /// `now_ms`, valid for any epoch.
    fn build_renewal(
        &self,
        group_id: [u8; 32],
        route_id: [u8; 32],
        route_salt: [u8; 32],
        now_ms: u64,
    ) -> Result<ChatPayload, ChatError> {
        let tickets = self
            .mls
            .members(group_id)
            .map_err(ChatError::Mls)?
            .into_iter()
            .map(|m| MemberTicketBinding {
                member_device_id: m.device_public_key.to_vec(),
                ticket: self.mint_member_ticket(
                    route_id,
                    route_salt,
                    &m.user_id,
                    &m.device_public_key,
                    0,
                    u64::MAX,
                    now_ms,
                ),
            })
            .collect();
        Ok(ChatPayload::ticket_renewal(tickets))
    }

    /// Replace the own nickname and picture (V1.1-B spec §7
    /// `set_own_profile`). Both are taken from this call alone: `None`
    /// clears. The stamp never moves backwards (spec §4.4). Returns one
    /// `conversation_updated` per established DM the profile was pushed to.
    pub fn set_own_profile(
        &mut self,
        now_ms: u64,
        nickname: Option<&str>,
        avatar: Option<(&[u8], &str)>,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        // Empty bytes mean "no picture", same as None.
        let avatar = avatar.filter(|(bytes, _)| !bytes.is_empty());
        if let Some((bytes, mime)) = avatar {
            check_picture(mime, bytes, OWN_AVATAR_MAX_BYTES)?;
        }
        let prev = self
            .own_profile_row()?
            .map(|row| row.updated_at_ms)
            .unwrap_or(0);
        let row = ChatProfileRow {
            user_id: self.user_id(),
            nickname: clean_nickname(nickname.unwrap_or_default()),
            avatar: avatar.map(|(bytes, _)| bytes.to_vec()),
            avatar_mime: avatar.map(|(_, mime)| mime.to_string()),
            updated_at_ms: now_ms.max(prev.saturating_add(1)),
            received_at_ms: now_ms,
        };
        self.store().chat_put_profile_if_newer(&row)?;
        let mut events = Vec::new();
        for conv in self.store().chat_list_conversations()? {
            if self.queue_profile_push(conv.group_id)? {
                events.push(ChatEvent::ConversationUpdated {
                    group_id: conv.group_id,
                });
            }
        }
        Ok(events)
    }

    /// Set or clear the picture this user chose for a contact (V1.1-B
    /// spec §7 `set_contact_avatar`). An unknown conversation, or one that
    /// is not a DM, is `NotFound`.
    pub fn set_local_avatar(
        &mut self,
        group_id: [u8; 32],
        avatar: Option<(&[u8], &str)>,
        now_ms: u64,
    ) -> Result<(), ChatError> {
        let Some(row) = self.store().chat_get_conversation(group_id)? else {
            return Err(ChatError::NotFound);
        };
        if row.kind != "dm" {
            return Err(ChatError::NotFound);
        }
        let avatar = avatar.filter(|(bytes, _)| !bytes.is_empty());
        if let Some((bytes, mime)) = avatar {
            check_picture(mime, bytes, OWN_AVATAR_MAX_BYTES)?;
        }
        self.store().chat_set_local_avatar(group_id, avatar, now_ms)?;
        Ok(())
    }

    /// Backfill `peer_user_id` on DM rows that predate the column, and
    /// drop display names that were only the default short id (V1.1-B
    /// spec §5.3). Rows whose MLS group is gone are skipped and retried
    /// at the next start; one transaction for everything that qualifies.
    pub fn migrate_conversation_peers(&mut self) -> Result<(), ChatError> {
        let own = self.user_id();
        let mut fills = Vec::new();
        for row in self.store().chat_list_conversations()? {
            if row.kind != "dm" || row.peer_user_id.is_some() {
                continue;
            }
            let Ok(members) = self.mls.members(row.group_id) else {
                continue;
            };
            let peers: Vec<[u8; 32]> = members
                .into_iter()
                .map(|member| member.user_id)
                .filter(|user_id| *user_id != own)
                .collect();
            if let [peer] = peers.as_slice() {
                fills.push((row.group_id, *peer));
            }
        }
        Ok(self.store().chat_backfill_conversation_peers(&fills)?)
    }

    pub fn store(&self) -> &ClientStore {
        self.mls.store()
    }

    /// Read-only UserID accessor (avoids minting a fresh MLS KeyPackage just
    /// to display the user's own identity).
    pub fn user_id(&self) -> [u8; 32] {
        self.identity.root.user_id()
    }

    /// The ticket a send, a subscribe or a sync on `group_id` carries
    /// (V1.1-C spec §5.2). Returned as is while it is valid. Missing or
    /// expired: only the root that anchors the route
    /// (`derive_route(group_id, group_route_key, own pk).route_id == the
    /// stored route_id`) mints one — on expiry the conversation is also
    /// marked for one whole-roster push on the next tick. A member with an
    /// expired ticket gets `ChatError::TicketExpired`.
    pub fn group_route_ticket(
        &mut self,
        group_id: [u8; 32],
    ) -> Result<GroupAdmissionTicket, ChatError> {
        let now = self.now();
        let current = self.effective_ticket(group_id)?;
        if let Some((ticket, claims)) = &current {
            if now <= claims.expires_at_ms {
                return Ok(ticket.clone());
            }
        }
        let Some((route_id, route_salt)) = self.anchored_route(group_id)? else {
            return match current {
                Some(_) => Err(ChatError::TicketExpired),
                None => Err(ChatError::Mls(ServiceError::Mls(ConversationError::Mls(
                    NO_CACHED_TICKET,
                )))),
            };
        };
        let ticket = self.mint_member_ticket(
            route_id,
            route_salt,
            &self.identity.root.user_id(),
            &self.identity.device.public_key(),
            0,
            u64::MAX,
            now,
        );
        self.mls
            .install_route_ticket(group_id, ticket.clone())
            .map_err(ChatError::Mls)?;
        if current.is_some() {
            // The expiry fallback ran: the roster still needs the push.
            self.self_minted_expired.insert(group_id);
        }
        self.clear_ticket_refused(group_id)?;
        Ok(ticket)
    }

    /// Forget that the relays refused this conversation's ticket; true when
    /// there was something to forget (the expired line was up).
    fn clear_ticket_refused(&self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        Ok(self.store().chat_ticket_clear(group_id)?)
    }

    /// The ticket in effect and its claims: the transition slot's during a
    /// rotation, else the last one installed. `Ok(None)` when there is none.
    fn effective_ticket(
        &self,
        group_id: [u8; 32],
    ) -> Result<Option<(GroupAdmissionTicket, GroupAdmissionTicketClaims)>, ChatError> {
        let ticket = match self.mls.current_route_ticket(group_id) {
            Ok(ticket) => ticket,
            Err(ServiceError::Mls(ConversationError::Mls(NO_CACHED_TICKET))) => return Ok(None),
            Err(err) => return Err(ChatError::Mls(err)),
        };
        let claims = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        Ok(Some((ticket, claims)))
    }

    /// `(route_id, group_route_key)` as the conversation record holds them.
    #[allow(clippy::type_complexity)]
    fn stored_route(&self, group_id: [u8; 32]) -> Result<Option<([u8; 32], [u8; 32])>, ChatError> {
        let Some(record) = self.store().mls_get_conversation(&group_id)? else {
            return Ok(None);
        };
        let route_id: [u8; 32] = record
            .route_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Mls(ServiceError::UnknownGroup))?;
        let route_key: [u8; 32] = record
            .group_route_key
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Mls(ServiceError::UnknownGroup))?;
        Ok(Some((route_id, route_key)))
    }

    /// The route this root anchors, with its salt; `None` when the stored
    /// route was issued by another root (we are a member, not the issuer).
    #[allow(clippy::type_complexity)]
    fn anchored_route(&self, group_id: [u8; 32]) -> Result<Option<([u8; 32], [u8; 32])>, ChatError> {
        let Some((route_id, route_key)) = self.stored_route(group_id)? else {
            return Ok(None);
        };
        let derived = ocn_core::route::derive_route(
            &group_id,
            &route_key,
            &self.identity.root.public_key(),
        );
        Ok((derived.route_id == route_id).then_some((derived.route_id, derived.route_salt)))
    }

    /// Whether this device's root issues the route's tickets (V1.1-C
    /// spec §5): the QR scanner in a DM, the founder in a group.
    pub fn anchors_route(&self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        Ok(self.anchored_route(group_id)?.is_some())
    }

    /// Whether this side can no longer send in the conversation because
    /// its ticket is no good (V1.1-C spec §7.1, acceptance 2026-11-28): a
    /// non-issuer whose ticket in effect is past `expires_at_ms`, or in the
    /// format from before the route salt existed (no relay verifies it), or
    /// one every relay refused with a ticket error. No ticket, an issuer, a
    /// group this service does not hold, or a store error read as false.
    pub fn ticket_expired(&self, group_id: [u8; 32], now_ms: u64) -> bool {
        let Ok(Some((_, claims))) = self.effective_ticket(group_id) else {
            return false;
        };
        if self.anchors_route(group_id).unwrap_or(true) {
            return false;
        }
        legacy_ticket(&claims)
            || now_ms > claims.expires_at_ms
            || self.store().chat_ticket_is_refused(group_id).unwrap_or(false)
    }

    /// The pending invites the automatic tick resends now (V1.1-C spec
    /// §9.2, ruling P4): those inside the TTL whose next due time passed —
    /// `anchor + interval(age at the anchor)`, the anchor being the last
    /// resend or the creation. Each selected invite is stamped with
    /// `now_ms` here, before anything goes out: a failed submit is not
    /// retried by the tier logic (the manual button still covers it).
    pub fn invites_due_for_resend(
        &mut self,
        now_ms: u64,
    ) -> Result<Vec<ChatPendingInviteRow>, ChatError> {
        let mut due = Vec::new();
        for row in self.store().chat_list_pending_invites()? {
            if now_ms.saturating_sub(row.created_at_ms) >= INVITE_TTL_MS {
                continue;
            }
            let anchor = self
                .invite_last_resend
                .get(&row.group_id)
                .copied()
                .unwrap_or(row.created_at_ms);
            let due_at = anchor.saturating_add(
                invite_resend_interval(anchor.saturating_sub(row.created_at_ms)).as_millis() as u64,
            );
            if now_ms >= due_at {
                self.invite_last_resend.insert(row.group_id, now_ms);
                due.push(row);
            }
        }
        Ok(due)
    }

    /// A member ticket signed by our root for one device (spec §3.2).
    #[allow(clippy::too_many_arguments)]
    fn mint_member_ticket(
        &self,
        route_id: [u8; 32],
        route_salt: [u8; 32],
        member_user_id: &[u8],
        member_device_pk: &[u8; 32],
        epoch_min: u64,
        epoch_max: u64,
        now_ms: u64,
    ) -> GroupAdmissionTicket {
        member_ticket(
            &self.identity.root,
            route_id,
            route_salt,
            member_user_id,
            member_device_pk,
            &crate::identity::peer_id_bytes(member_device_pk),
            epoch_min,
            epoch_max,
            now_ms,
        )
    }

    // ---- Groups (V1.2 spec §3-§7). Creation lands this task; the invite,
    // ---- join, kick, rotate and dissolve paths are Tasks 9-16.

    /// V1.2 spec §4.1: found a group. The route is anchored by this
    /// device's root (the owner mints every ticket). The owner is the only
    /// member until the invites are taken; `created` is the first line.
    pub fn create_group(
        &mut self,
        name: &str,
        member_user_ids: &[[u8; 32]],
        now: u64,
    ) -> Result<([u8; 32], Vec<ChatEvent>), ChatError> {
        let name = clean_group_name(name).ok_or(ChatError::InvalidGroupName)?;
        if member_user_ids.is_empty() {
            return Err(ChatError::Malformed);
        }
        let mut members: Vec<[u8; 32]> = Vec::new();
        for id in member_user_ids {
            if members.contains(id) {
                continue;
            }
            self.established_dm_of(*id)?;
            members.push(*id);
        }
        if members.len() + 1 > GROUP_MEMBER_LIMIT {
            return Err(ChatError::GroupFull);
        }
        let group_id: [u8; 32] = rand::random();
        let group_route_key: [u8; 32] = rand::random();
        let route_ids =
            ocn_core::route::derive_route(&group_id, &group_route_key, &self.identity.root.public_key());
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.user_id(), &self.identity.device);
        self.mls
            .create_group(&signer, &credential, group_id, route_ids.route_id, group_route_key)
            .map_err(ChatError::Mls)?;
        let ticket = self.mint_member_ticket(
            route_ids.route_id,
            route_ids.route_salt,
            &self.user_id(),
            &self.identity.device.public_key(),
            0,
            u64::MAX,
            now,
        );
        self.mls.set_route_ticket(group_id, ticket).map_err(ChatError::Mls)?;
        self.ensure_group_row(group_id, &name, now)?;
        self.land_system_row(group_id, SYSTEM_EVENT_CREATED, self.user_id(), "", None, now)?;
        let mut events = vec![ChatEvent::GroupCreated { group_id }];
        for member in &members {
            events.extend(self.invite_to_group(group_id, *member, now)?);
        }
        Ok((group_id, events))
    }

    /// V1.2 spec §7.1: the roster with what the drawer shows. Names follow
    /// the sender rule (remark > synced nickname > short id); this device
    /// first, then by name.
    pub fn group_members(&self, group_id: [u8; 32]) -> Result<Vec<GroupMember>, ChatError> {
        self.require_live_group(group_id)?;
        let own = self.user_id();
        let owner = self.group_owner_user_id(group_id)?;
        let mut members: Vec<GroupMember> = self
            .mls
            .members(group_id)
            .map_err(ChatError::Mls)?
            .into_iter()
            .map(|m| {
                Ok(GroupMember {
                    user_id: m.user_id,
                    device_pk: m.device_public_key,
                    leaf_index: m.leaf_index,
                    name: self.user_display(&m.user_id)?,
                    avatar_updated_at_ms: self.user_avatar_stamp(&m.user_id)?,
                    is_self: m.user_id == own,
                    is_owner: m.user_id == owner,
                })
            })
            .collect::<Result<_, ChatError>>()?;
        members.sort_by(|a, b| b.is_self.cmp(&a.is_self).then_with(|| a.name.cmp(&b.name)));
        Ok(members)
    }

    /// One user's synced picture (V1.2 spec §7.3): the group timeline
    /// shows a sender's avatar by their id, not by a conversation row.
    /// None when nothing is synced for them.
    pub fn user_picture(&self, user_id: [u8; 32]) -> Result<Option<(Vec<u8>, String)>, ChatError> {
        let Some(profile) = self.store().chat_get_profile(user_id)? else {
            return Ok(None);
        };
        let Some((bytes, mime)) = profile.avatar.zip(profile.avatar_mime) else {
            return Ok(None);
        };
        Ok(Some((bytes, mime)))
    }

    /// R14: the owner is whoever issued the ticket in effect.
    pub fn group_owner_user_id(&self, group_id: [u8; 32]) -> Result<[u8; 32], ChatError> {
        let (_, claims) = self
            .effective_ticket(group_id)?
            .ok_or(ChatError::Mls(ServiceError::UnknownGroup))?;
        claims
            .issuer_user_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Malformed)
    }

    /// The group's conversation row, written explicitly as a group: the
    /// generic restore path labels a two-member conversation "dm".
    fn ensure_group_row(&self, group_id: [u8; 32], name: &str, now: u64) -> Result<(), ChatError> {
        self.store().chat_upsert_conversation(&ChatConversationRow {
            group_id,
            kind: "group".into(),
            display_name: Some(name.to_owned()),
            note: None,
            pending_peer: false,
            created_at_ms: now,
            peer_user_id: None,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })?;
        self.store().chat_set_group_meta(group_id, name, now)?;
        Ok(())
    }

    /// A system line (V1.2 spec §3.2): local only, never sent, never
    /// retried — state R4 (ruling R12). `actor` is always filled, own
    /// actions included (the UI says "you" when it is the own id).
    /// `from_name` / `new_name` are the `renamed` line's two names; empty /
    /// None on every other line. Returns the row's seq.
    fn land_system_row(
        &self,
        group_id: [u8; 32],
        event: u8,
        actor: [u8; 32],
        from_name: &str,
        new_name: Option<&str>,
        now: u64,
    ) -> Result<u64, ChatError> {
        let body = SystemRowBody {
            event: u32::from(event),
            actor_user_id: actor.to_vec(),
            from_name: from_name.to_owned(),
            new_name: new_name.map(str::to_owned),
        };
        let seq = self.store().chat_insert_outbound_of_kind(
            group_id,
            rand::random(),
            &body.encode_to_vec(),
            CHAT_ROW_KIND_SYSTEM,
            crate::state::STATE_R4,
            now,
        )?;
        self.store().chat_set_row_sender_user_id(seq, actor)?;
        Ok(seq)
    }

    /// Remark on the DM with `user_id`, else their synced nickname, else
    /// the short id (V1.2 spec §6.2).
    fn user_display(&self, user_id: &[u8; 32]) -> Result<String, ChatError> {
        let remark = self
            .store()
            .chat_list_conversations()?
            .into_iter()
            .find(|row| row.kind == "dm" && row.peer_user_id == Some(*user_id))
            .and_then(|row| row.display_name.filter(|name| !name.is_empty()));
        if let Some(remark) = remark {
            return Ok(remark);
        }
        if let Some(profile) = self.store().chat_get_profile(*user_id)? {
            if !profile.nickname.is_empty() {
                return Ok(profile.nickname);
            }
        }
        Ok(display_name_for(user_id))
    }

    /// When the user's picture last changed (the frontend's cache stamp);
    /// None = no picture synced.
    fn user_avatar_stamp(&self, user_id: &[u8; 32]) -> Result<Option<u64>, ChatError> {
        Ok(self
            .store()
            .chat_get_profile(*user_id)?
            .filter(|p| p.avatar.is_some())
            .map(|p| p.updated_at_ms))
    }

    /// The established DM with `peer` (V1.2 spec §4.1/§4.2): `NotFound`
    /// when there is none.
    fn established_dm_of(&self, peer: [u8; 32]) -> Result<[u8; 32], ChatError> {
        self.store()
            .chat_list_conversations()?
            .into_iter()
            .find(|row| row.kind == "dm" && !row.pending_peer && row.peer_user_id == Some(peer))
            .map(|row| row.group_id)
            .ok_or(ChatError::NotFound)
    }

    /// A command on a group: the row exists, it is a group, this side was
    /// not removed from it, and MLS still tracks it (Review Focus 5).
    fn require_live_group(&self, group_id: [u8; 32]) -> Result<(), ChatError> {
        let row = self
            .store()
            .chat_get_conversation(group_id)?
            .ok_or(ChatError::NotFound)?;
        if row.kind != "group" {
            return Err(ChatError::NotFound);
        }
        if self.store().chat_removed(group_id)?.unwrap_or(0) != 0 {
            return Err(ChatError::GroupRemoved);
        }
        if !matches!(
            self.mls.conversation_row(&group_id).map_err(ChatError::Mls)?,
            Some(record) if record.status == MlsConversationStatus::Active
        ) {
            return Err(ChatError::GroupRemoved);
        }
        Ok(())
    }

    /// Whether `group_id` is a group this side can still talk on: a group
    /// row, not removed, and an Active MLS group (R27: a leaver's flag is
    /// `REMOVED_LEAVING` while it waits, and its row is Inactive once the
    /// cover landed — either way it is not live).
    /// The executor's `tracked_groups` and the old-route pull use it too.
    pub fn group_is_live(&self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        self.require_live_group(group_id).map(|_| true).or_else(|err| match err {
            ChatError::NotFound | ChatError::GroupRemoved => Ok(false),
            other => Err(other),
        })
    }

    /// Whether the pump keeps following a conversation's route (V1.2
    /// spec §6.5 / R8). A DM or a pending invite: always. A group: while
    /// this side is a member, and — once it was removed, left, or the
    /// group was dissolved — until MLS goes Inactive, so the commit that
    /// ends the membership still lands (R27: a leaver stays Active until
    /// the covering commit removes it; the dissolve notice leads the
    /// commit). A store failure follows: an empty pull costs less than a
    /// missed route.
    pub fn route_is_followed(&self, group_id: [u8; 32]) -> bool {
        let Ok(Some(row)) = self.store().chat_get_conversation(group_id) else {
            return true;
        };
        if row.kind != "group" {
            return true;
        }
        let removed = self
            .store()
            .chat_removed(group_id)
            .map(|flag| flag.unwrap_or(0))
            .unwrap_or(0);
        // Fix 3: the OWNER of a dissolved group keeps its MLS row (and its
        // Active status) only so the removal commit can be re-sent; it has
        // nothing to receive, so the pump is done with it at once. A member
        // never carries the marker and keeps following until the commit.
        if removed == REMOVED_DISSOLVED && self.store().chat_dissolve_pending(group_id).unwrap_or(false) {
            return false;
        }
        match self.mls.conversation_row(&group_id) {
            Ok(Some(record)) => record.status == MlsConversationStatus::Active,
            Ok(None) => removed == REMOVED_NO,
            Err(_) => true,
        }
    }

    /// Owner-only commands (R14).
    fn require_owner(&self, group_id: [u8; 32]) -> Result<(), ChatError> {
        if !self.anchors_route(group_id)? {
            return Err(ChatError::NotGroupOwner);
        }
        Ok(())
    }

    /// V1.2 spec §4.2: one invitation card, on the member's DM. It rides
    /// the normal send path (R0-R2, acked by the peer) and the owner keeps
    /// no invite row: a request that comes back names the group (R19).
    pub fn invite_to_group(
        &mut self,
        group_id: [u8; 32],
        member_user_id: [u8; 32],
        _now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        self.require_owner(group_id)?;
        if member_user_id == self.user_id() {
            return Err(ChatError::CannotAddSelf);
        }
        let members = self.mls.members(group_id).map_err(ChatError::Mls)?;
        if members.len() >= GROUP_MEMBER_LIMIT {
            return Err(ChatError::GroupFull);
        }
        if members.iter().any(|m| m.user_id == member_user_id) {
            return Err(ChatError::AlreadyGroupMember);
        }
        let dm = self.established_dm_of(member_user_id)?;
        let name = self
            .store()
            .chat_get_conversation(group_id)?
            .and_then(|row| row.display_name)
            .unwrap_or_else(|| display_name_for(&group_id));
        let body = GroupInviteRowBody { target_group_id: group_id.to_vec(), group_name: name.clone() };
        let (seq, envelope, _ticket) = self.send_row(
            dm,
            ChatPayload::group_invite(&group_id, &name),
            &body.encode_to_vec(),
            CHAT_ROW_KIND_GROUP_INVITE,
        )?;
        self.pending_envelopes.push(envelope);
        Ok(vec![ChatEvent::MessageNew { group_id: dm, local_seq: seq, inbound: false }])
    }

    /// The status a (re)delivered card leaves the invite row in (spec
    /// §4.3): `joined` once this side holds the group and it is active.
    fn invite_status_for(&self, target: [u8; 32]) -> u8 {
        let active = matches!(self.store().chat_get_conversation(target), Ok(Some(row)) if row.kind == "group")
            && matches!(
                self.mls.conversation_row(&target),
                Ok(Some(record)) if record.status == MlsConversationStatus::Active
            );
        if active { GROUP_INVITE_JOINED } else { GROUP_INVITE_PENDING }
    }

    /// V1.2 spec §4.3: a card on an established DM. The inviter is the
    /// MLS-authenticated sender, never anything in the card. The invite
    /// row is upserted before the card row lands (review M4, accepted): a
    /// store failure in `land_inbound` leaves a `pending` invite with no
    /// card row, but after the envelope's dedup id is spent neither write
    /// is retried — reordering would only move which of the two writes is
    /// the lost one.
    fn on_group_invite_card(
        &mut self,
        dm: [u8; 32],
        envelope: &MessageEnvelope,
        auth_sender_pk: [u8; 32],
        inviter: [u8; 32],
        card: &GroupInvite,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if !self.is_dm(dm) {
            return Ok(Vec::new());
        }
        let Ok(target) = <[u8; 32]>::try_from(card.target_group_id.as_slice()) else {
            return Ok(Vec::new());
        };
        let name = clean_group_name(&card.group_name).unwrap_or_else(|| display_name_for(&target));
        let status = self.invite_status_for(target);
        self.store().chat_upsert_group_invite(&ChatGroupInviteRow {
            target_group_id: target,
            dm_group_id: dm,
            inviter_user_id: inviter,
            group_name: name.clone(),
            status,
            requested_at_ms: 0,
            key_package_hash: None,
            key_package: Vec::new(),
            received_at_ms: self.now(),
        })?;
        let body = GroupInviteRowBody { target_group_id: target.to_vec(), group_name: name };
        let seq = self.land_inbound(
            dm,
            envelope,
            &body.encode_to_vec(),
            CHAT_ROW_KIND_GROUP_INVITE,
            auth_sender_pk,
            inviter,
            Landed::Plain,
        )?;
        Ok(vec![
            ChatEvent::MessageNew { group_id: dm, local_seq: seq, inbound: true },
            ChatEvent::GroupInviteChanged { dm_group_id: dm, target_group_id: target },
        ])
    }

    /// The card's answer (spec §4.4): yes asks to join, no cancels.
    pub fn respond_group_invite(
        &mut self,
        target_group_id: [u8; 32],
        accept: bool,
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if accept {
            self.request_group_join(target_group_id, now)
        } else {
            self.cancel_group_join(target_group_id, now)
        }
    }

    /// V1.2 spec §4.4: ask the owner. A fresh KeyPackage every time (R15);
    /// the request rides the DM as a pending envelope with no timeline row
    /// and is resent by `resend_group_join_requests` until the Welcome
    /// comes or the week is over.
    pub fn request_group_join(
        &mut self,
        target_group_id: [u8; 32],
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let mut invite = self
            .store()
            .chat_get_group_invite(target_group_id)?
            .ok_or(ChatError::NotFound)?;
        if invite.status == GROUP_INVITE_REQUESTED {
            return Ok(Vec::new());
        }
        if !matches!(invite.status, GROUP_INVITE_PENDING | GROUP_INVITE_DECLINED | GROUP_INVITE_UNRESPONSIVE) {
            return Err(ChatError::NotFound);
        }
        let dm = invite.dm_group_id;
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.user_id(), &self.identity.device);
        let prepared = self.mls.prepare_key_package(&signer, &credential).map_err(ChatError::Mls)?;
        let kp_tls = prepared
            .key_package
            .tls_serialize_detached()
            .map_err(|_| ChatError::Malformed)?;
        invite.status = GROUP_INVITE_REQUESTED;
        invite.requested_at_ms = now;
        invite.key_package_hash = Some(prepared.hash);
        invite.key_package = kp_tls.clone();
        if let Err(err) = self.store().chat_upsert_group_invite(&invite) {
            // The package row and its init secret are already persisted:
            // drop them so a failed request leaves no orphan package that a
            // later Welcome could open (review M6).
            if let Err(discard) = self.mls.discard_key_package(prepared.hash) {
                tracing::debug!(error = ?discard, "could not discard the request's key package");
            }
            return Err(err.into());
        }
        self.queue_join_request(dm, target_group_id, &kp_tls);
        self.group_request_last_resend.insert(target_group_id, now);
        Ok(vec![ChatEvent::GroupInviteChanged { dm_group_id: dm, target_group_id }])
    }

    fn queue_join_request(&mut self, dm: [u8; 32], target: [u8; 32], kp_tls: &[u8]) -> bool {
        self.queue_payload(
            dm,
            &ChatPayload::group_join_request(kp_tls, &target),
            "the join request is resent every minute while it is requested",
        )
    }

    /// "Cancel" or "decline" (spec §4.4): the package is withdrawn so a
    /// late Welcome cannot be opened; asking again later makes a new one.
    pub fn cancel_group_join(
        &mut self,
        target_group_id: [u8; 32],
        _now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let invite = self
            .store()
            .chat_get_group_invite(target_group_id)?
            .ok_or(ChatError::NotFound)?;
        if !matches!(invite.status, GROUP_INVITE_PENDING | GROUP_INVITE_REQUESTED) {
            return Err(ChatError::NotFound);
        }
        if let Some(hash) = invite.key_package_hash {
            if let Err(err) = self.mls.discard_key_package(hash) {
                tracing::debug!(error = ?err, "join request package already gone at cancel");
            }
        }
        self.store().chat_set_group_invite_status(target_group_id, GROUP_INVITE_DECLINED)?;
        self.group_request_last_resend.remove(&target_group_id);
        Ok(vec![ChatEvent::GroupInviteChanged { dm_group_id: invite.dm_group_id, target_group_id }])
    }

    /// The 60 s tick (spec §4.4): every `requested` invite is resent; at
    /// seven days it becomes `unresponsive` and the package is withdrawn.
    pub fn resend_group_join_requests(&mut self, now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = Vec::new();
        for invite in self.store().chat_list_group_invites_by_status(GROUP_INVITE_REQUESTED)? {
            if now.saturating_sub(invite.requested_at_ms) >= JOIN_REQUEST_GIVE_UP_MS {
                if let Some(hash) = invite.key_package_hash {
                    if let Err(err) = self.mls.discard_key_package(hash) {
                        tracing::debug!(error = ?err, "join request package already gone at give-up");
                    }
                }
                self.store().chat_set_group_invite_status(invite.target_group_id, GROUP_INVITE_UNRESPONSIVE)?;
                self.group_request_last_resend.remove(&invite.target_group_id);
                events.push(ChatEvent::GroupInviteChanged {
                    dm_group_id: invite.dm_group_id,
                    target_group_id: invite.target_group_id,
                });
                continue;
            }
            let due = self
                .group_request_last_resend
                .get(&invite.target_group_id)
                .map(|last| now.saturating_sub(*last) >= JOIN_REQUEST_RETRY_MS)
                .unwrap_or(true);
            if due {
                self.queue_join_request(invite.dm_group_id, invite.target_group_id, &invite.key_package);
                self.group_request_last_resend.insert(invite.target_group_id, now);
            }
        }
        Ok(events)
    }

    /// The requester's KeyPackage (spec §4.5): it must parse, validate,
    /// and its leaf credential must name the MLS-authenticated requester.
    /// Returns it with the device key the ticket will name — taken from the
    /// leaf's signature key, which `validate()` just proved the requester
    /// holds, not from the credential identity the requester wrote itself
    /// (review M1).
    fn requester_key_package(
        kp_tls: &[u8],
        requester: [u8; 32],
    ) -> Option<(openmls::prelude::KeyPackage, [u8; 32])> {
        let kp_in = KeyPackageIn::tls_deserialize(&mut &kp_tls[..]).ok()?;
        let key_package = kp_in
            .validate(ocn_core::mls::MlsProvider::new().crypto(), MlsVersion::default())
            .ok()?;
        let (user, _) = credential_owner(key_package.leaf_node().credential().serialized_content())?;
        let device: [u8; 32] = openmls::prelude::OpenMlsSignaturePublicKey::from_signature_key(
                key_package.leaf_node().signature_key().clone(),
                openmls::prelude::SignatureScheme::ED25519,
            )
            .as_slice()
            .try_into()
            .ok()?;
        (user == requester).then_some((key_package, device))
    }

    fn queue_group_welcome(&mut self, dm: [u8; 32], pack: &[u8], name: &str) -> bool {
        self.queue_payload(
            dm,
            &ChatPayload::group_welcome(pack, name),
            "the requester's resend brings another request",
        )
    }

    /// V1.2 spec §4.5: the owner's answer to a join request. Every refusal
    /// is silent — the requester can only wait or give up — and a store or
    /// MLS failure after the add propagates (the dedup id is spent).
    fn on_group_join_request(
        &mut self,
        dm: [u8; 32],
        requester: [u8; 32],
        request: &GroupJoinRequest,
    ) -> Result<(), ChatError> {
        let Some(target) = <[u8; 32]>::try_from(request.target_group_id.as_slice()).ok() else {
            return Ok(());
        };
        let holds = matches!(self.store().chat_get_conversation(target), Ok(Some(row)) if row.kind == "group");
        let anchor = self.anchored_route(target)?;
        let live = holds
            && self.store().chat_removed(target)?.unwrap_or(0) == 0
            && anchor.is_some();
        if !live {
            tracing::debug!(group_id = %hex_preview(&target), "join request for a group this side does not own; ignored");
            return Ok(());
        }
        let Ok(members) = self.mls.members(target) else {
            return Ok(());
        };
        let hash: [u8; 32] = Sha256::digest(&request.key_package).into();
        if members.iter().any(|m| m.user_id == requester) {
            // Added on an earlier request, Welcome maybe lost (R20): answer
            // again with the pack kept on the request row; a member who
            // never asked is ignored.
            if let Some(row) = self.store().chat_get_group_request(hash)? {
                if !row.welcome_pack.is_empty() {
                    let name = self
                        .store()
                        .chat_get_conversation(target)?
                        .and_then(|row| row.display_name)
                        .unwrap_or_else(|| display_name_for(&target));
                    self.queue_group_welcome(dm, &row.welcome_pack, &name);
                }
            }
            return Ok(());
        }
        if members.len() >= GROUP_MEMBER_LIMIT {
            tracing::warn!(group_id = %hex_preview(&target), "group is full; join request ignored");
            return Ok(());
        }
        let Some((key_package, device)) = Self::requester_key_package(&request.key_package, requester) else {
            tracing::warn!(group_id = %hex_preview(&target), "join request carries a key package that is not the requester's; ignored");
            return Ok(());
        };
        let now = self.now();
        // Belt-and-braces: `live` above already required `anchor.is_some()`;
        // a receive path never panics on input either way (review M5).
        let Some((route_id, route_salt)) = anchor else {
            return Ok(());
        };
        let epoch = self.mls.epoch(target).map_err(ChatError::Mls)?;
        let ticket = self.mint_member_ticket(route_id, route_salt, &requester, &device, epoch, u64::MAX, now);
        let signer = OcnSigner::new(&self.identity.device);
        let pack = match self.mls.invite(&signer, target, &key_package, &ticket) {
            Ok(pack) => pack,
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&target), error = ?err, "the add was refused; join request ignored");
                return Ok(());
            }
        };
        // invite() caches the new member's ticket; the owner sends with its
        // own (relay submit gates bind member_peer_id to the sender).
        let own = self.mint_member_ticket(
            route_id,
            route_salt,
            &self.user_id(),
            &self.identity.device.public_key(),
            0,
            u64::MAX,
            now,
        );
        self.mls.set_route_ticket(target, own).map_err(ChatError::Mls)?;
        // The add commit reaches the other members on the group route (R5:
        // the tick resends it until a relay takes it).
        if let Some(commit) = self.mls.last_commit_envelope(target).map_err(ChatError::Mls)? {
            self.pending_envelopes.push(commit);
        }
        // The row goes down before the Welcome is queued (R20): a repeated
        // request after a restart still finds the pack to answer with.
        self.store().chat_put_group_request(&ChatGroupRequestRow {
            key_package_hash: hash,
            group_id: target,
            requester_user_id: requester,
            dm_group_id: dm,
            handled_at_ms: now,
            welcome_pack: pack.clone(),
        })?;
        let name = self
            .store()
            .chat_get_conversation(target)?
            .and_then(|row| row.display_name)
            .unwrap_or_else(|| display_name_for(&target));
        self.queue_group_welcome(dm, &pack, &name);
        Ok(())
    }

    /// V1.2 spec §4.6: the owner's Welcome on the DM. A pack that does not
    /// open is dropped with a log line (a spent or foreign package).
    pub fn on_group_welcome(
        &mut self,
        dm_group_id: [u8; 32],
        inviter: [u8; 32],
        welcome: &GroupWelcome,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let Ok((group_id, _epoch)) = self.mls.join_from_welcome_pack(&welcome.pack) else {
            // Expected traffic, not a fault (review M2): the owner's R20
            // re-Welcome arrives once a minute until our resend is acked,
            // and every replay after the join lands here.
            tracing::debug!(dm_group_id = %hex_preview(&dm_group_id), "group welcome did not open; dropped");
            return Ok(Vec::new());
        };
        // The pack's issuer must be the MLS-authenticated sender of the
        // Welcome: anything else is a group somebody else tried to put us in.
        match self.group_owner_user_id(group_id) {
            Ok(owner) if owner == inviter => {}
            _ => {
                tracing::warn!(group_id = %hex_preview(&group_id), "group welcome names another owner; the group is forgotten");
                if let Err(err) = self.mls.forget_group(group_id) {
                    tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "forgotten group stays in memory for this session");
                }
                return Ok(Vec::new());
            }
        }
        let now = self.now();
        let name = clean_group_name(&welcome.group_name).unwrap_or_else(|| display_name_for(&group_id));
        self.ensure_group_row(group_id, &name, now)?;
        if !self.store().chat_set_group_invite_status(group_id, GROUP_INVITE_JOINED)? {
            tracing::debug!(group_id = %hex_preview(&group_id), "joined a group with no invite row; status not written");
        }
        self.land_system_row(group_id, SYSTEM_EVENT_JOINED, self.user_id(), "", None, now)?;
        // The group learns this side at once, and this side asks for the
        // roster's profiles (V1.2 spec §6.1): push, then the ask.
        self.queue_profile_push(group_id)?;
        self.queue_profile_payload(group_id, &ChatPayload::profile_request(0));
        let mut events = vec![
            ChatEvent::GroupJoined { group_id },
            ChatEvent::GroupInviteChanged { dm_group_id, target_group_id: group_id },
        ];
        // The owner may already have committed again past our join (R17).
        events.extend(self.drain_after_advance(group_id)?);
        Ok(events)
    }

    /// V1.2 spec §5.1: a membership commit landed. Group rows only — a DM
    /// behaves as before (nothing to write). This side removed: the row
    /// says so and the events tell the shell to stop. Otherwise a system
    /// line per removed member (`left` when the commit covered the
    /// member's own signed Remove proposal — a leave, R26 — else
    /// `removed`, actor = the author), `member_joined` per joiner, and the
    /// owner rotates the route when somebody else removed somebody (Q2).
    fn on_commit_applied(
        &mut self,
        group_id: [u8; 32],
        joined: Vec<ocn_core::mls::OcnMember>,
        removed: Vec<ocn_core::mls::OcnMember>,
        author: Option<ocn_core::mls::OcnMember>,
        left: &[ocn_core::mls::OcnMember],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if !matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group") {
            return Ok(Vec::new());
        }
        // R27: a leave waiting for its cover is already gone locally — ANY
        // commit here writes no system rows and emits no
        // `RemovedFromGroup`. If the commit did not cover us (the MLS row
        // is still Active: the epoch raced our proposal, or a covering
        // commit was rolled back), re-propose at the new epoch at once.
        if self.store().chat_removed(group_id)? == Some(REMOVED_LEAVING) {
            let covered = !matches!(
                self.mls.conversation_row(&group_id),
                Ok(Some(record)) if record.status == MlsConversationStatus::Active
            );
            if covered {
                self.leave_last_resend.remove(&group_id);
            } else {
                self.repropose_leave(group_id);
                self.leave_last_resend.insert(group_id, self.now());
            }
            return Ok(Vec::new());
        }
        let own = self.user_id();
        let now = self.now();
        if removed.iter().any(|m| m.user_id == own) {
            let dissolved = self.store().chat_removed(group_id)? == Some(REMOVED_DISSOLVED);
            if !dissolved {
                self.store().chat_set_removed(group_id, REMOVED_KICKED)?;
            }
            return Ok(vec![
                ChatEvent::RemovedFromGroup { group_id, dissolved },
                ChatEvent::GroupUpdated { group_id },
            ]);
        }
        let mut events = Vec::new();
        let mut lines = 0usize;
        for member in &removed {
            let is_leave = left.iter().any(|l| l.user_id == member.user_id);
            let event = if is_leave { SYSTEM_EVENT_LEFT } else { SYSTEM_EVENT_REMOVED };
            let actor = if is_leave {
                member.user_id
            } else {
                author.as_ref().map(|a| a.user_id).unwrap_or(member.user_id)
            };
            self.land_system_row(group_id, event, actor, "", None, now)?;
            lines += 1;
        }
        for member in &joined {
            self.land_system_row(group_id, SYSTEM_EVENT_MEMBER_JOINED, member.user_id, "", None, now)?;
            lines += 1;
        }
        if lines > 0 {
            events.push(ChatEvent::GroupUpdated { group_id });
        }
        let author_id = author.as_ref().map(|a| a.user_id);
        if !removed.is_empty() && author_id != Some(own) && self.anchors_route(group_id)? {
            if let Some(event) = self.rotate_route(group_id, now)? {
                events.push(event);
            }
        }
        Ok(events)
    }

    /// V1.2 spec §5.3: install the staged rotation. A failure is logged
    /// and dropped: the old route keeps working until `retire_old_route`,
    /// and the owner's tick re-sends the control.
    fn on_group_control(&mut self, group_id: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        match self
            .mls
            .apply_group_control(group_id, &self.identity.device.public_key())
        {
            Ok(_) => Ok(vec![ChatEvent::RouteRotated { group_id }]),
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "group control not installed; the owner's tick resends it");
                Ok(Vec::new())
            }
        }
    }

    /// Install the staged rotation for this device and report it; None
    /// when it was refused (logged).
    fn install_control(&mut self, group_id: [u8; 32]) -> Option<ChatEvent> {
        match self
            .mls
            .apply_group_control(group_id, &self.identity.device.public_key())
        {
            Ok(_) => Some(ChatEvent::RouteRotated { group_id }),
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "group control not installed; the tick resends it");
                None
            }
        }
    }

    /// A rotation without a removal (V1.2 spec §5.4): the owner re-mints
    /// the tickets, broadcasts the control on the old route, and installs
    /// its own. None when the rotation was refused (logged): the old route
    /// stays.
    fn rotate_route(&mut self, group_id: [u8; 32], now: u64) -> Result<Option<ChatEvent>, ChatError> {
        let signer = OcnSigner::new(&self.identity.device);
        match self
            .mls
            .rotate_route(&signer, &self.identity.root, group_id, rand::random(), now)
        {
            Ok(out) => {
                self.pending_envelopes.push(out.control_envelope);
                Ok(Some(ChatEvent::RouteRotated { group_id }))
            }
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "route rotation refused; the old route stays");
                Ok(None)
            }
        }
    }

    /// V1.2 spec §5.4: our commit lost; propose it again at the new epoch
    /// and finish what it started — a fresh control for a removal, the
    /// re-sealed Welcome for an add. A side with nothing pending only sees
    /// its stale `removed` flag go (Review Focus 2) — except a leaver
    /// (R27): the rollback rebuilt the pre-image with it still in the
    /// tree, so the leave proposal is re-sent at the new epoch and the
    /// `REMOVED_LEAVING` marker stays (the group is still not live).
    fn on_rolled_back(&mut self, group_id: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = Vec::new();
        let is_group = matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group");
        let active = matches!(
            self.mls.conversation_row(&group_id).map_err(ChatError::Mls)?,
            Some(record) if record.status == MlsConversationStatus::Active
        );
        if is_group && active {
            match self.store().chat_removed(group_id)?.unwrap_or(0) {
                // R27: the rolled-back commit consumed the proposal that
                // would have covered us. Never touch the marker; propose
                // again at once (the tick's net then keeps it alive).
                REMOVED_LEAVING => {
                    self.repropose_leave(group_id);
                    self.leave_last_resend.insert(group_id, self.now());
                    return Ok(events);
                }
                flag if flag != 0 => {
                    self.store().chat_set_removed(group_id, REMOVED_NO)?;
                    events.push(ChatEvent::GroupUpdated { group_id });
                }
                _ => {}
            }
        }
        let signer = OcnSigner::new(&self.identity.device);
        let Some(commit) = self.mls.repropose_pending(&signer, group_id).map_err(ChatError::Mls)? else {
            return Ok(events);
        };
        self.pending_envelopes.push(commit);
        let packs = self
            .mls
            .take_pending_welcome_packs_with_hash(group_id)
            .map_err(ChatError::Mls)?;
        if !packs.is_empty() {
            let name = self
                .store()
                .chat_get_conversation(group_id)?
                .and_then(|row| row.display_name)
                .unwrap_or_else(|| display_name_for(&group_id));
            for (hash, pack) in packs {
                // The re-sealed Welcome replaces the one kept on the
                // request row (R20), then rides the requester's DM again.
                let Some(row) = self.store().chat_get_group_request(hash)? else {
                    tracing::warn!(group_id = %hex_preview(&group_id), "a re-sealed Welcome has no request to ride; dropped");
                    continue;
                };
                self.store()
                    .chat_put_group_request(&ChatGroupRequestRow { welcome_pack: pack.clone(), ..row })?;
                self.queue_group_welcome(row.dm_group_id, &pack, &name);
            }
            return Ok(events);
        }
        if self.mls.pending_route(group_id).map_err(ChatError::Mls)?.is_some() {
            let control = self
                .mls
                .group_control_envelope(&signer, &self.identity.root, group_id, self.now())
                .map_err(ChatError::Mls)?;
            self.pending_envelopes.push(control);
            events.extend(self.install_control(group_id));
        }
        Ok(events)
    }

    /// R17: after the epoch moved, replay what was buffered for it and
    /// react to each commit / control / rollback the replay applied.
    pub(crate) fn drain_after_advance(&mut self, group_id: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        let outcome = match self.mls.drain_tracked(group_id) {
            Ok(outcome) => outcome,
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the buffered replay failed; retried on the next advance");
                return Ok(Vec::new());
            }
        };
        let mut events = Vec::new();
        for (envelope, message) in outcome.delivered {
            let Ok(body) = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice()) else {
                continue;
            };
            let Ok(pk) = <[u8; 32]>::try_from(body.sender_device_id.as_slice()) else {
                continue;
            };
            events.extend(self.land_delivered(group_id, &envelope, message, &pk)?);
        }
        for effect in outcome.commits {
            events.extend(self.on_commit_applied(group_id, effect.joined, effect.removed, effect.author, &effect.left)?);
        }
        if outcome.controls > 0 {
            events.extend(self.on_group_control(group_id)?);
        }
        if outcome.rolled_back {
            events.extend(self.on_rolled_back(group_id)?);
        }
        Ok(events)
    }

    /// V1.2 spec §5.5 / R26: a member queued a Remove proposal on its own
    /// leaf — the owner covers it with a rotation; a non-owner just keeps
    /// the proposal queued for the covering commit. A group this side is
    /// no longer on (stale or replayed proposal), and a proposal for
    /// someone already gone or for the owner itself, is noise.
    fn on_leave_proposal(
        &mut self,
        group_id: [u8; 32],
        leaver: [u8; 32],
        leaf: u32,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if !self.group_is_live(group_id)? {
            return Ok(Vec::new());
        }
        if !self.anchors_route(group_id)? {
            return Ok(Vec::new());
        }
        match self.remove_member(group_id, leaver, self.now(), SYSTEM_EVENT_LEFT, true, Some(leaf)) {
            Ok(events) => Ok(events),
            Err(ChatError::NotFound | ChatError::CannotAddSelf) => Ok(Vec::new()),
            Err(err) => Err(err),
        }
    }

    /// V1.2 spec §5.2: the owner removes every leaf of `member_user_id`
    /// and rotates the route in one go (Task 7 composes the MLS side).
    /// The command side writes its own `removed` line (spec §5.1) and
    /// forgets the member's answered join requests. The commit and the
    /// control wait in the queue; the commit stays "pending" (R5) until a
    /// relay takes it.
    pub fn kick_member(
        &mut self,
        group_id: [u8; 32],
        member_user_id: [u8; 32],
        now: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.remove_member(group_id, member_user_id, now, SYSTEM_EVENT_REMOVED, false, None)
    }

    /// The one removal command over both shapes: an owner kick (`removed`,
    /// the commit carries the owner's own Remove proposals) and the owner
    /// covering a leave (`left`, R26 — the commit covers the leaver's own
    /// signed proposal, nothing of our own, so it does not outrank it and
    /// read as a kick). An explicit `leaf` covers ONLY that leaf — the
    /// proposal is signed on one leaf, and a multi-leaf user must not have
    /// its other devices dragged out with it. With `None` every leaf of
    /// `member_user_id` goes. The roster check runs BEFORE the MLS call:
    /// the covering commit consumes the whole proposal store, so with two
    /// leavers close together the second one is already gone and must be a
    /// no-op, not a failed rotation.
    fn remove_member(
        &mut self,
        group_id: [u8; 32],
        member_user_id: [u8; 32],
        now: u64,
        event: u8,
        covering: bool,
        leaf: Option<u32>,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        self.require_owner(group_id)?;
        if member_user_id == self.user_id() {
            return Err(ChatError::CannotAddSelf);
        }
        let victims: Vec<u32> = match leaf {
            Some(leaf) => {
                // The proposal names one leaf; if that leaf is no longer in
                // the roster (its proposal was already consumed by an
                // earlier covering commit) there is nothing to do.
                if !self.group_members(group_id)?.iter().any(|m| m.leaf_index == leaf) {
                    return Err(ChatError::NotFound);
                }
                vec![leaf]
            }
            None => self
                .group_members(group_id)?
                .into_iter()
                .filter(|m| m.user_id == member_user_id)
                .map(|m| m.leaf_index)
                .collect(),
        };
        if victims.is_empty() {
            return Err(ChatError::NotFound);
        }
        let signer = OcnSigner::new(&self.identity.device);
        let out = if covering {
            self.mls
                .kick_and_rotate_covering(&signer, &self.identity.root, group_id, &victims, rand::random(), now)
        } else {
            self.mls
                .kick_and_rotate(&signer, &self.identity.root, group_id, &victims, rand::random(), now)
        }
        .map_err(ChatError::Mls)?;
        if let Some(commit) = out.commit_envelope {
            self.pending_envelopes.push(commit);
        }
        self.pending_envelopes.push(out.control_envelope);
        self.store().chat_delete_group_requests_of(group_id, member_user_id)?;
        let actor = if event == SYSTEM_EVENT_LEFT { member_user_id } else { self.user_id() };
        self.land_system_row(group_id, event, actor, "", None, now)?;
        Ok(vec![
            ChatEvent::RouteRotated { group_id },
            ChatEvent::GroupUpdated { group_id },
        ])
    }

    /// V1.2 spec §5.5, rulings R26 + R27: leave by signing a Remove
    /// proposal on our own leaf — OpenMLS refuses a commit that removes
    /// its author, so the OWNER covers the proposal with a commit and the
    /// group's roster drops us only once the owner has been online to do
    /// it. One proposal on the group route, no rotation. Locally the MLS
    /// row STAYS Active (a member that remains in the tree is still
    /// cryptographically a member — the pump keeps following the route so
    /// the covering commit lands), the history and the listing go, our
    /// invite row goes, and `removed` moves to `REMOVED_LEAVING`: every
    /// command refuses from here, inbound group traffic is dropped, and
    /// the safety net below re-proposes if the proposal went stale. When
    /// the covering commit lands, the row goes Inactive and this side is
    /// done (no rows, no `RemovedFromGroup` — the group was already gone).
    pub fn leave_group(&mut self, group_id: [u8; 32], _now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        if self.anchors_route(group_id)? {
            return Err(ChatError::OwnerCannotLeave);
        }
        let signer = OcnSigner::new(&self.identity.device);
        let proposal = self.mls.leave_proposal(&signer, group_id).map_err(ChatError::Mls)?;
        self.pending_envelopes.push(proposal);
        // The safety net starts counting from this proposal, not from 0.
        self.leave_last_resend.insert(group_id, self.now());
        self.store().chat_set_removed(group_id, REMOVED_LEAVING)?;
        self.forget_attachment_files(std::slice::from_ref(&group_id))?;
        self.store().chat_clear_history(std::slice::from_ref(&group_id))?;
        self.store().chat_set_hidden(group_id, true)?;
        self.store().chat_delete_group_invite(group_id)?;
        Ok(vec![ChatEvent::GroupLeft { group_id }])
    }

    /// V1.2 spec §5.6: the owner dissolves. The notice (an application
    /// message, 600s TTL) goes first so online members read `dissolved`
    /// before the removal commit takes them out; then everyone else is
    /// removed with a rotation, and the owner's own side is dropped —
    /// history, listing. A group that already emptied out (everyone left
    /// or was covered) skips the notice and the removal: there is nobody to
    /// notify, only the teardown runs. The row stays hidden with
    /// `removed = DISSOLVED`, so nothing can be commanded on it again.
    ///
    /// The MLS state is NOT dropped here (final-review fix 3): the removal
    /// commit rides the R5 pending-commit path and the row that holds it
    /// must outlive the submit. `maintain_routes` re-sends the commit every
    /// tick; the acceptance path forgets the group once a relay took it.
    pub fn dissolve_group(&mut self, group_id: [u8; 32], now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        self.require_owner(group_id)?;
        let own = self.user_id();
        let victims: Vec<u32> = self
            .group_members(group_id)?
            .into_iter()
            .filter(|m| m.user_id != own)
            .map(|m| m.leaf_index)
            .collect();
        if victims.is_empty() {
            // The owner is alone (everyone else left or was covered): there
            // is nobody to notify, nothing to remove, so no commit to wait
            // for — tear the local side down to the end.
            self.tear_down_dissolved(group_id)?;
            self.finish_dissolve(group_id)?;
            return Ok(vec![ChatEvent::GroupLeft { group_id }]);
        }
        self.queue_payload(
            group_id,
            &ChatPayload::group_meta("", now, true),
            "a dissolve notice is lost on the wire; the removal commit still tells the members",
        );
        let signer = OcnSigner::new(&self.identity.device);
        let out = self
            .mls
            .kick_and_rotate(&signer, &self.identity.root, group_id, &victims, rand::random(), now)
            .map_err(ChatError::Mls)?;
        if let Some(commit) = out.commit_envelope {
            self.pending_envelopes.push(commit);
        }
        self.pending_envelopes.push(out.control_envelope);
        self.tear_down_dissolved(group_id)?;
        Ok(vec![ChatEvent::GroupLeft { group_id }])
    }

    /// The owner side of a dissolve (spec §5.6): `removed = DISSOLVED`, the
    /// `dissolve_pending` marker, the history and the listing gone, the
    /// invite row gone. The row stays hidden so nothing can be commanded
    /// on it. The MLS state stays until [`ChatCore::finish_dissolve`].
    fn tear_down_dissolved(&mut self, group_id: [u8; 32]) -> Result<(), ChatError> {
        self.forget_attachment_files(std::slice::from_ref(&group_id))?;
        self.store().chat_set_removed(group_id, REMOVED_DISSOLVED)?;
        self.store().chat_set_dissolve_pending(group_id, true)?;
        let store = self.store();
        store.chat_clear_history(std::slice::from_ref(&group_id))?;
        store.chat_set_hidden(group_id, true)?;
        store.chat_delete_group_invite(group_id)?;
        Ok(())
    }

    /// Fix 3, the second half of the owner's teardown: forget the MLS state
    /// once no commit of ours is waiting for a relay. While one is, this is
    /// a no-op — the tick keeps re-sending it, the acceptance path comes
    /// back here. Idempotent, so a crash between the acceptance and this
    /// call is healed by the next tick (the marker outlives the process).
    fn finish_dissolve(&mut self, group_id: [u8; 32]) -> Result<(), ChatError> {
        if self.mls.pending_commit(group_id).map_err(ChatError::Mls)?.is_some() {
            return Ok(());
        }
        self.mls.forget_group(group_id).map_err(ChatError::Mls)?;
        self.store().chat_set_dissolve_pending(group_id, false)?;
        Ok(())
    }

    /// V1.2 spec §5.7: the owner renames. Local first, then the group
    /// hears (a `GroupMeta` application message — never retried), and the
    /// `renamed` line records what it was.
    pub fn rename_group(&mut self, group_id: [u8; 32], name: &str, now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        self.require_live_group(group_id)?;
        self.require_owner(group_id)?;
        let name = clean_group_name(name).ok_or(ChatError::InvalidGroupName)?;
        let from = self
            .store()
            .chat_group_meta(group_id)?
            .and_then(|(name, _)| name)
            .unwrap_or_default();
        self.store().chat_set_group_meta(group_id, &name, now)?;
        self.queue_payload(
            group_id,
            &ChatPayload::group_meta(&name, now, false),
            "a rename is lost on the wire; nothing retries it",
        );
        self.land_system_row(group_id, SYSTEM_EVENT_RENAMED, self.user_id(), &from, Some(name.as_str()), now)?;
        Ok(vec![ChatEvent::GroupUpdated { group_id }])
    }

    /// V1.2 spec §5.7 / §5.6, the receiving side: only the owner's meta
    /// counts, and only a stamp newer than the last one and no further
    /// than a day ahead. A dissolve sets `removed = 2` at once (R16);
    /// a rename writes the name and the `renamed` line. Everything else
    /// is dropped silently.
    fn on_group_meta(
        &mut self,
        group_id: [u8; 32],
        sender: [u8; 32],
        meta: &GroupMeta,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        if !matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group") {
            return Ok(Vec::new());
        }
        if self.group_owner_user_id(group_id).ok() != Some(sender) {
            tracing::debug!(group_id = %hex_preview(&group_id), "group meta from a non-owner dropped");
            return Ok(Vec::new());
        }
        let now = self.now();
        if meta.updated_at_ms <= self.store().chat_group_meta(group_id)?.map_or(0, |(_, stamp)| stamp)
            || meta.updated_at_ms > now.saturating_add(META_FUTURE_SLACK_MS)
        {
            tracing::debug!(group_id = %hex_preview(&group_id), stamp = meta.updated_at_ms, "group meta with a stale or future stamp dropped");
            return Ok(Vec::new());
        }
        if meta.dissolved {
            self.store().chat_set_removed(group_id, REMOVED_DISSOLVED)?;
            // The stamp moves (it orders later metas), but the member keeps
            // the group's name: the row stays for the history and the shell
            // still renders its title.
            let keep = self
                .store()
                .chat_group_meta(group_id)?
                .and_then(|(name, _)| name)
                .unwrap_or_default();
            self.store().chat_set_group_meta(group_id, &keep, meta.updated_at_ms)?;
            self.land_system_row(group_id, SYSTEM_EVENT_DISSOLVED, sender, "", None, now)?;
            return Ok(vec![
                ChatEvent::RemovedFromGroup { group_id, dissolved: true },
                ChatEvent::GroupUpdated { group_id },
            ]);
        }
        let Some(name) = clean_group_name(&meta.name) else {
            return Ok(Vec::new());
        };
        // Defensive: a group this side already tore down (the dissolve
        // notice landed) takes no further metas — the removal commit is the
        // only thing left to hear. Unreachable from a legitimate owner (its
        // own `send_row` refuses a torn-down group).
        if self.store().chat_removed(group_id)?.unwrap_or(REMOVED_NO) != REMOVED_NO {
            tracing::debug!(group_id = %hex_preview(&group_id), "group meta for a torn-down group dropped");
            return Ok(Vec::new());
        }
        let from = self
            .store()
            .chat_group_meta(group_id)?
            .and_then(|(name, _)| name)
            .unwrap_or_default();
        self.store().chat_set_group_meta(group_id, &name, meta.updated_at_ms)?;
        self.land_system_row(group_id, SYSTEM_EVENT_RENAMED, sender, &from, Some(name.as_str()), now)?;
        Ok(vec![ChatEvent::GroupUpdated { group_id }])
    }

    /// R27 safety net: the leave proposal again. A proposal that reaches
    /// the owner after the epoch moved is `Ignored` there; the re-proposal
    /// at the current epoch is what gets covered. Failures are logged:
    /// the next window tries again.
    fn repropose_leave(&mut self, group_id: [u8; 32]) {
        let signer = OcnSigner::new(&self.identity.device);
        match self.mls.leave_proposal(&signer, group_id) {
            Ok(proposal) => {
                self.pending_envelopes.push(proposal);
                tracing::debug!(group_id = %hex_preview(&group_id), "the leave proposal was re-sent (R27)");
            }
            Err(err) => {
                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the leave proposal was not re-sent; retried on the next window");
            }
        }
    }

    /// V1.2 spec §5.3, the 30s tick's local half (the network half is
    /// `old_route_targets` + `resolve_gap_route`): a window past its
    /// deadline retires; the owner re-sends the control — and an
    /// unconfirmed commit (R5) — every tick while the window lasts; a
    /// rotation armed on the row but never installed here (a restart
    /// between the kick's flush and the apply) is rebuilt and installed.
    /// One group's failure is logged, never the tick's.
    pub fn maintain_routes(&mut self, now: u64) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = Vec::new();
        for row in self.store().chat_list_conversations()? {
            let group_id = row.group_id;
            // R27 safety net: a leave proposal still waiting for its cover
            // re-sends at most once per retry window. This covers the
            // epoch race (the proposal read `Ignored` on the owner), a
            // rolled-back covering commit, and a restart (the REMOVED_LEAVING
            // marker is persisted, the stamp is not — so the first tick
            // after a restart goes at once, which is the net's point).
            if row.kind == "group"
                && self.store().chat_removed(group_id).ok().flatten() == Some(REMOVED_LEAVING)
                && matches!(
                    self.mls.conversation_row(&group_id),
                    Ok(Some(record)) if record.status == MlsConversationStatus::Active
                )
                && now.saturating_sub(self.leave_last_resend.get(&group_id).copied().unwrap_or(0))
                    >= JOIN_REQUEST_RETRY_MS
            {
                self.repropose_leave(group_id);
                self.leave_last_resend.insert(group_id, now);
            }
            // Fix 3: a dissolve is not live (nothing to command), but its
            // removal commit is still owed to a relay — the R5 resend below
            // never reaches a group that is not live, so it runs here. With
            // the commit already taken (a crash before the teardown), the
            // tick finishes the teardown instead.
            if row.kind == "group" && self.store().chat_dissolve_pending(group_id).unwrap_or(false) {
                match self.mls.pending_commit(group_id) {
                    Ok(Some(_)) => self.resend_pending_commit(group_id),
                    Ok(None) => {
                        if let Err(err) = self.finish_dissolve(group_id) {
                            tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the dissolved group was not forgotten; retried on the next tick");
                        }
                    }
                    Err(err) => {
                        tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the dissolve commit was not re-sent this tick");
                    }
                }
                continue;
            }
            if row.kind != "group" || !self.group_is_live(row.group_id)? {
                continue;
            }
            // A store error reading the phase — or a group's armed-route
            // row — is logged and skips only this group's rotation arms,
            // never the tick and never the group's R5 resend below.
            match self.mls.route_phase(group_id, now) {
                Err(err) => {
                    tracing::debug!(group_id = %hex_preview(&group_id), error = ?err, "route tick skips the rotation arms");
                }
                Ok(RoutePhase::OldOnly) => {
                    // Armed but never installed (a restart between the
                    // kick's flush and the apply): rebuild, install, queue.
                    let armed = match self.mls.pending_route(group_id) {
                        Ok(pending) => pending.is_some(),
                        Err(err) => {
                            tracing::debug!(group_id = %hex_preview(&group_id), error = ?err, "the armed rotation could not be read; retried on the next tick");
                            false
                        }
                    };
                    if armed {
                        match self.self_heal_rotation(group_id, now) {
                            Ok(()) => events.push(ChatEvent::RouteRotated { group_id }),
                            Err(err) => {
                                tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "an armed rotation could not be installed; retried on the next tick");
                            }
                        }
                    }
                }
                Ok(RoutePhase::DualTrack { route_id_old, switch_deadline_ms, .. }) => {
                    if now >= switch_deadline_ms {
                        match self.mls.retire_old_route(group_id, now) {
                            Ok(true) => events.push(ChatEvent::RouteRetired { group_id, route_id_old }),
                            Ok(false) => {}
                            Err(err) => tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the old route did not retire; retried on the next tick"),
                        }
                    } else {
                        self.resend_rotation(group_id, now);
                    }
                }
                // The deadline tick itself already reads NewOnly (route_phase
                // flips at `now >= deadline`), so the retirement is attempted
                // here too.
                Ok(RoutePhase::NewOnly) => {
                    // A live window's row holds the old route id; a retired
                    // row holds 32 zero bytes (the deadline column is the
                    // rotated marker). The idempotence of this arm comes
                    // from `retire_old_route` answering `Ok(false)` once the
                    // window is gone, not from any guard here; unreadable
                    // bytes only skip the retirement report.
                    let route_id_old: Option<[u8; 32]> = match self.mls.conversation_row(&group_id) {
                        Ok(Some(record)) => record.route_id_old.as_slice().try_into().ok(),
                        _ => None,
                    };
                    match self.mls.retire_old_route(group_id, now) {
                        Ok(true) => {
                            if let Some(route_id_old) = route_id_old {
                                events.push(ChatEvent::RouteRetired { group_id, route_id_old });
                            }
                        }
                        Ok(false) => {
                            // No window to retire, but this group carries the
                            // rotated-history marker: `route_phase` reports
                            // NewOnly for it from its SECOND rotation on, so
                            // an armed-but-uninstalled rotation (the crash
                            // the self-heal exists for) is healed here, not
                            // in the OldOnly arm.
                            let armed = match self.mls.pending_route(group_id) {
                                Ok(pending) => pending.is_some(),
                                Err(err) => {
                                    tracing::debug!(group_id = %hex_preview(&group_id), error = ?err, "the armed rotation could not be read; retried on the next tick");
                                    false
                                }
                            };
                            if armed {
                                match self.self_heal_rotation(group_id, now) {
                                    Ok(()) => events.push(ChatEvent::RouteRotated { group_id }),
                                    Err(err) => {
                                        tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "an armed rotation could not be installed; retried on the next tick");
                                    }
                                }
                            }
                        }
                        Err(err) => tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the old route did not retire; retried on the next tick"),
                    }
                }
            }
            // R5 is "until a relay takes it" — not "until the window
            // retires": a commit no relay confirmed within the window (the
            // owner kicked while offline, then restarted, which drops the
            // in-memory queue) still goes out on every tick. No-op when
            // nothing is pending; the relay's Duplicate reply ends the loop.
            self.resend_pending_commit(group_id);
        }
        Ok(events)
    }

    /// Spec §5.3 self-heal: the rotation is on the row, nothing is in
    /// memory (the staged control is not persisted). Build the control
    /// again — tickets are minted at build time for whoever is in the
    /// group now, and the build is what stages it — install our own
    /// window, and queue that control for the wire.
    fn self_heal_rotation(&mut self, group_id: [u8; 32], now: u64) -> Result<(), ChatError> {
        self.mls.ensure_pending_rotation(group_id).map_err(ChatError::Mls)?;
        let signer = OcnSigner::new(&self.identity.device);
        let control = self
            .mls
            .group_control_envelope(&signer, &self.identity.root, group_id, now)
            .map_err(ChatError::Mls)?;
        self.mls
            .apply_group_control(group_id, &self.identity.device.public_key())
            .map_err(ChatError::Mls)?;
        self.pending_envelopes.push(control);
        Ok(())
    }

    /// The owner's share of a tick inside a window (spec §5.3): the
    /// control goes out again, and (from `maintain_routes`, for every live
    /// group) so does a commit no relay confirmed yet (R5). A relay keeps
    /// 120s of ids. Failures are logged: the next tick tries again. Note
    /// the control is NOT de-duplicated by members: each rebuild mints
    /// fresh tickets and a fresh ciphertext, so every tick's copy carries a
    /// new message id and re-applies on the members (a `RouteRotated` event
    /// per owner tick) — harmless, but the executor's subscribe handling
    /// must stay idempotent (flagged for Task 14).
    fn resend_rotation(&mut self, group_id: [u8; 32], now: u64) {
        if self.mls.pending_route(group_id).map_err(ChatError::Mls).ok().flatten().is_none() {
            return;
        }
        let signer = OcnSigner::new(&self.identity.device);
        match self
            .mls
            .group_control_envelope(&signer, &self.identity.root, group_id, now)
        {
            Ok(control) => self.pending_envelopes.push(control),
            Err(err) => tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the control was not re-sent this tick"),
        }
    }

    /// R5: our commit no relay confirmed yet goes out again.
    fn resend_pending_commit(&mut self, group_id: [u8; 32]) {
        match self.mls.pending_commit(group_id) {
            Ok(Some(commit)) => self.pending_envelopes.push(commit),
            Ok(None) => {}
            Err(err) => tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the pending commit was not re-sent this tick"),
        }
    }

    /// R4: every live group inside a window, with the route being
    /// retired — the executor pulls each on its old route as well.
    #[allow(clippy::type_complexity)] // the brief's (group_id, route_id_old) pair list
    pub fn old_route_targets(&self, now: u64) -> Result<Vec<([u8; 32], [u8; 32])>, ChatError> {
        let mut targets = Vec::new();
        for row in self.store().chat_list_conversations()? {
            if row.kind != "group" || !self.group_is_live(row.group_id)? {
                continue;
            }
            if let RoutePhase::DualTrack { route_id_old, .. } = self.mls.route_phase(row.group_id, now).map_err(ChatError::Mls)? {
                targets.push((row.group_id, route_id_old));
            }
        }
        Ok(targets)
    }

    /// R5: a relay took `envelope`. When it is our pending commit for a
    /// group, that group's resend loop ends. Fix 3: a dissolve among those
    /// groups is torn down the moment its commit is the one taken.
    pub fn on_envelope_accepted(&mut self, envelope: &MessageEnvelope) -> Result<(), ChatError> {
        let pending = self.mls.groups_with_pending_commit().map_err(ChatError::Mls)?;
        for group_id in &pending {
            self.mls.note_accepted(*group_id, &envelope.message_id).map_err(ChatError::Mls)?;
        }
        for group_id in &pending {
            if self.store().chat_dissolve_pending(*group_id)? {
                self.finish_dissolve(*group_id)?;
            }
        }
        Ok(())
    }

    /// R0: encode a chat message, seal it into an MLS application envelope,
    /// and record it in chat_outbound at R0. Transport (submitting the
    /// envelope to relays) is the caller's job; relay receipts drive
    /// on_submit_accepted.
    pub fn send_message(
        &mut self,
        group_id: [u8; 32],
        body: &[u8],
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        self.send_row(group_id, ChatPayload::chat(body), body, CHAT_ROW_KIND_CHAT)
    }

    /// The "invite accepted" notice (2026-11-29), sent by the side that
    /// processed the Welcome the moment it joins: the inviting side's
    /// conversation is established by it. Like `send_message` otherwise:
    /// an own row at R0, an empty body, `kind` 1.
    pub fn send_invite_accepted(
        &mut self,
        group_id: [u8; 32],
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        self.send_row(
            group_id,
            ChatPayload::invite_accepted(),
            &[],
            CHAT_ROW_KIND_INVITE_ACCEPTED,
        )
    }

    /// The removed-group guard every send shares: a group this side left
    /// or was removed from answers like a removed one (Review Focus 5).
    fn ensure_group_sendable(&self, group_id: [u8; 32]) -> Result<(), ChatError> {
        if matches!(self.store().chat_get_conversation(group_id)?, Some(row) if row.kind == "group")
            && !self.group_is_live(group_id)?
        {
            return Err(ChatError::GroupRemoved);
        }
        Ok(())
    }

    /// R0 for one own row: seal `payload`, record the row with `body` and
    /// `kind`, keep the envelope beside it.
    fn send_row(
        &mut self,
        group_id: [u8; 32],
        payload: ChatPayload,
        body: &[u8],
        kind: u8,
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        self.send_sealed(group_id, &payload, |store, message_id| {
            store.chat_insert_outbound_of_kind(
                group_id,
                message_id,
                body,
                kind,
                crate::state::STATE_R0,
                now_ms(),
            )
        })
    }

    /// What every send shares (text, media, a notice): the removed-group
    /// guard, the route ticket, the sealed envelope, the stored envelope.
    /// `insert` writes the row and answers its `local_seq` — the only
    /// step where the kinds of send differ.
    fn send_sealed(
        &mut self,
        group_id: [u8; 32],
        payload: &ChatPayload,
        insert: impl FnOnce(&ClientStore, [u8; 32]) -> Result<u64, ClientStoreError>,
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        self.ensure_group_sendable(group_id)?;
        let ticket = self.group_route_ticket(group_id)?;
        let signer = OcnSigner::new(&self.identity.device);
        let bytes = payload.encode();
        let envelope = self
            .mls
            .send_envelope(&signer, group_id, &bytes, &ticket, None)
            .map_err(ChatError::Mls)?;
        let message_id: [u8; 32] = envelope
            .message_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Malformed)?;
        let seq = insert(self.store(), message_id)?;
        // Kept beside the row so a retry sends the same envelope (same
        // message_id: a relay that took it answers Duplicate) while it is
        // fresh.
        self.store()
            .chat_set_outbound_envelope(seq, &envelope.encode_to_vec())?;
        Ok((seq, envelope, ticket))
    }

    /// R0 for inline media (V1.3 spec §7): the gate first — the bytes a
    /// webpage hands over are no more trusted than the ones a relay
    /// delivers — then the same send, the row written with its bytes.
    pub fn send_media(
        &mut self,
        group_id: [u8; 32],
        media: ChatMedia,
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        media::check_media(&media)?;
        let row: ChatMediaRow = (&media).into();
        self.send_sealed(group_id, &ChatPayload::media(media), |store, message_id| {
            store.chat_insert_outbound_media(
                group_id,
                message_id,
                &row,
                crate::state::STATE_R0,
                now_ms(),
            )
        })
    }

    /// R0 for a file message (docs/15 §6.3, step 3): an empty kind 0 row
    /// with a placeholder `message_id`, and its attachment row at
    /// UPLOADING — nothing to send yet, the upload is still to run. The
    /// route ticket is read first, so an expired one refuses the send
    /// before any row lands.
    pub fn stage_attachment(
        &mut self,
        group_id: [u8; 32],
        meta: AttachmentMeta,
        file_id: String,
    ) -> Result<u64, ChatError> {
        self.ensure_group_sendable(group_id)?;
        self.group_route_ticket(group_id)?;
        let mut placeholder = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut placeholder);
        Ok(self.store().chat_insert_outbound_attachment(
            group_id,
            placeholder,
            &file_id,
            &meta.encode_to_vec(),
            meta.plain_size,
            self.now(),
        )?)
    }

    /// Everything the upload of a staged row needs. None when the row is
    /// gone or no longer uploading; `AttachmentFileGone` when the kept
    /// file is not on disk.
    pub fn attachment_upload_target(
        &mut self,
        local_seq: u64,
    ) -> Result<Option<UploadTarget>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if att.transfer_state != ATTACHMENT_UPLOADING {
            return Ok(None);
        }
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let Some(kept_path) = self.kept_file(&att.file_id) else {
            return Err(ChatError::AttachmentFileGone);
        };
        let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
        let ticket = self.group_route_ticket(row.group_id)?;
        Ok(Some(UploadTarget {
            local_seq,
            group_id: row.group_id,
            route_id: ticket_route_id(&ticket)?,
            ticket,
            epoch: self.mls.epoch(row.group_id).map_err(ChatError::Mls)?,
            kept_path,
            meta,
            file_id: att.file_id,
        }))
    }

    /// At least one relay holds the whole file (docs/15 §6.3, the finish
    /// rule): the locations and the expiry go into the row's meta, the
    /// attachment is READY, and the message is sealed onto its row like
    /// any send — from here the row rides the ordinary R0–R4. The READY
    /// state event comes back with the envelope so the open conversation
    /// hears it without a re-read (the download path reports the same
    /// way). None when the row was cleared while the upload ran.
    pub fn finish_attachment(
        &mut self,
        local_seq: u64,
        locations: Vec<String>,
        expires_at_ms: u64,
    ) -> Result<Option<(MessageEnvelope, GroupAdmissionTicket, Option<ChatEvent>)>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let mut meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
        meta.locations = locations;
        meta.expires_at_ms = expires_at_ms;
        let now = self.now();
        self.store().chat_set_attachment_meta(local_seq, &meta.encode_to_vec(), now)?;
        // Progress is plain bytes, on both ends: READY is the whole plain size.
        self.store().chat_set_attachment_state(local_seq, ATTACHMENT_READY, meta.plain_size, 0, now)?;
        // `att` was read before the state write, but `attachment_event`
        // only takes the row's local_seq — the READY state goes out
        // verbatim, mirroring the download path.
        let ready = self.attachment_event(&att, ATTACHMENT_READY, meta.plain_size, 0)?;
        let (_seq, envelope, ticket) =
            self.send_sealed(row.group_id, &ChatPayload::attachment(meta), |store, message_id| {
                // The row exists since the staging: this send only puts
                // the envelope's message id and bytes on it, and a row a
                // failed upload left at R3 goes back to R0 — from here it
                // rides the ordinary R0–R4 again.
                store.chat_set_outbound_message(local_seq, message_id, &[], now)?;
                store.chat_set_outbound_state(local_seq, crate::state::STATE_R0, now)?;
                Ok(local_seq)
            })?;
        Ok(Some((envelope, ticket, ready)))
    }

    /// No relay ended up holding the whole file (docs/15 §6.3): the row
    /// reads as a failed send and the attachment as FAILED with the code.
    /// No events when the row was cleared while the upload ran.
    pub fn fail_attachment(
        &mut self,
        local_seq: u64,
        fail_code: i32,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let (Some(att), Some(row)) = (
            self.store().chat_get_attachment(local_seq)?,
            self.store().chat_get_outbound(local_seq)?,
        ) else {
            return Ok(Vec::new());
        };
        let now = self.now();
        self.store()
            .chat_set_outbound_state(local_seq, crate::state::STATE_R3, now)?;
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_FAILED, att.transferred_bytes, fail_code, now)?;
        Ok(vec![
            ChatEvent::MessageStateChanged {
                group_id: row.group_id,
                local_seq,
                state: crate::state::STATE_R3,
            },
            ChatEvent::AttachmentState {
                group_id: row.group_id,
                local_seq,
                state: ATTACHMENT_FAILED,
                transferred_bytes: att.transferred_bytes,
                fail_code,
            },
        ])
    }

    /// The upload finished — the file is on the relays — but the message
    /// could not be sealed (docs/15 §6.3): the attachment stays READY and
    /// only the row reads as a failed send, so "send it again" is the
    /// ordinary resend. None when the row was cleared meanwhile.
    pub fn attachment_send_failed(&mut self, local_seq: u64) -> Result<Option<ChatEvent>, ChatError> {
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        self.store()
            .chat_set_outbound_state(local_seq, crate::state::STATE_R3, self.now())?;
        Ok(Some(ChatEvent::MessageStateChanged {
            group_id: row.group_id,
            local_seq,
            state: crate::state::STATE_R3,
        }))
    }

    /// The finished file of a READY attachment, when it is on disk: what
    /// "save as" and the picture preview read.
    pub fn attachment_kept_path(&self, local_seq: u64) -> Result<Option<PathBuf>, ChatError> {
        let att = self.store().chat_get_attachment(local_seq)?;
        Ok(att
            .filter(|att| att.transfer_state == ATTACHMENT_READY)
            .and_then(|att| self.kept_file(&att.file_id)))
    }

    /// The kept or finished file of `file_id`, when it is on disk.
    fn kept_file(&self, file_id: &str) -> Option<PathBuf> {
        let path = self.attachment_dir.as_ref()?.join(file_id);
        path.is_file().then_some(path)
    }

    /// Delete the files of the groups' attachments, finished and half
    /// downloaded. Called right before each `chat_clear_history` takes
    /// their rows (docs/15 §6.2). Nothing to do without a directory.
    fn forget_attachment_files(&self, group_ids: &[[u8; 32]]) -> Result<(), ChatError> {
        if self.attachment_dir.is_none() {
            return Ok(());
        }
        for file_id in self.store().chat_attachment_files(group_ids)? {
            self.discard_attachment_files(&file_id);
        }
        Ok(())
    }

    /// Delete whatever a download may have left of `file_id`: the finished
    /// file and the half file. A file that will not go is said once and
    /// left alone.
    fn discard_attachment_files(&self, file_id: &str) {
        let Some(dir) = self.attachment_dir.as_deref() else {
            return;
        };
        for suffix in ["", ".part"] {
            let path = dir.join(format!("{file_id}{suffix}"));
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => tracing::warn!(
                    file_id,
                    error = %err,
                    "an attachment file stayed behind its cleared row"
                ),
            }
        }
    }

    /// The group of the row `local_seq` names; None when there is no row.
    fn row_group(&self, local_seq: u64) -> Result<Option<[u8; 32]>, ChatError> {
        Ok(self.store().chat_get_outbound(local_seq)?.map(|row| row.group_id))
    }

    /// Whether `local_seq` is a row this device sent.
    fn own_row(&self, local_seq: u64) -> Result<bool, ChatError> {
        Ok(self
            .store()
            .chat_get_outbound(local_seq)?
            .is_some_and(|row| row.sender_device_pk.is_none()))
    }

    /// The event for an attachment row's new state; None when the row
    /// is gone.
    fn attachment_event(
        &self,
        att: &ChatAttachmentRow,
        state: i32,
        transferred_bytes: u64,
        fail_code: i32,
    ) -> Result<Option<ChatEvent>, ChatError> {
        let Some(group_id) = self.row_group(att.local_seq)? else {
            return Ok(None);
        };
        Ok(Some(ChatEvent::AttachmentState {
            group_id,
            local_seq: att.local_seq,
            state,
            transferred_bytes,
            fail_code,
        }))
    }

    /// A transfer job's byte count (docs/15 §6.5) on a row that is still
    /// transferring; the event, or None when the row is gone or done.
    pub fn set_attachment_progress(
        &mut self,
        local_seq: u64,
        transferred_bytes: u64,
    ) -> Result<Option<ChatEvent>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if !matches!(att.transfer_state, ATTACHMENT_UPLOADING | ATTACHMENT_DOWNLOADING) {
            return Ok(None);
        }
        self.store()
            .chat_set_attachment_state(local_seq, att.transfer_state, transferred_bytes, 0, self.now())?;
        self.attachment_event(&att, att.transfer_state, transferred_bytes, 0)
    }

    /// The oldest own row still UPLOADING, as a target for the upload job
    /// (docs/15 §6.3), and the events so far. One whose kept file is gone
    /// or whose route ticket cannot be read is FAILED with `9002` on the
    /// way and never taken. None when nothing is left; one job at a time
    /// is the caller's business.
    pub fn next_attachment_upload(
        &mut self,
    ) -> Result<(Option<UploadTarget>, Vec<ChatEvent>), ChatError> {
        let waiting = self.store().chat_list_attachments_in_state(ATTACHMENT_UPLOADING)?;
        let mut events = Vec::new();
        for att in waiting {
            if !self.own_row(att.local_seq)? {
                continue;
            }
            match self.attachment_upload_target(att.local_seq) {
                Ok(Some(target)) => {
                    events.extend(self.attachment_event(&att, ATTACHMENT_UPLOADING, 0, 0)?);
                    return Ok((Some(target), events));
                }
                Ok(None) => {}
                // The original is gone: the row reads as a failed send.
                Err(ChatError::AttachmentFileGone) => {
                    events.extend(self.fail_attachment(att.local_seq, ATTACHMENT_FAIL_ALL_RELAYS)?);
                }
                // No ticket for its group any more: it cannot be uploaded,
                // and must not hold back the rows behind it.
                Err(err) => {
                    tracing::warn!(
                        local_seq = att.local_seq,
                        error = %err,
                        "an attachment could not be queued for upload"
                    );
                    events.extend(self.fail_attachment(att.local_seq, ATTACHMENT_FAIL_ALL_RELAYS)?);
                }
            }
        }
        Ok((None, events))
    }

    /// Everything the download of a waiting row needs, and the row set to
    /// DOWNLOADING from zero. None when the row is gone or no longer
    /// waits: not REMOTE, and not DOWNLOADING behind a job that died —
    /// `ChatService::poll_transfers` asks only while no download is
    /// running, so a row a live job holds never comes here.
    fn attachment_download_target(
        &mut self,
        local_seq: u64,
    ) -> Result<Option<DownloadTarget>, ChatError> {
        let Some(dir) = self.attachment_dir.clone() else {
            return Ok(None);
        };
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if !matches!(att.transfer_state, ATTACHMENT_REMOTE | ATTACHMENT_DOWNLOADING) {
            return Ok(None);
        }
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
        let ticket = self.group_route_ticket(row.group_id)?;
        let target = DownloadTarget {
            local_seq,
            file_id: att.file_id.clone(),
            route_id: ticket_route_id(&ticket)?,
            epoch: self.mls.epoch(row.group_id).map_err(ChatError::Mls)?,
            ticket,
            meta,
            part_path: dir.join(format!("{}.part", att.file_id)),
        };
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_DOWNLOADING, 0, 0, self.now())?;
        Ok(Some(target))
    }

    /// The next row to download (docs/15 §6.4, ★15): the oldest REMOTE row
    /// — or DOWNLOADING row a dead job left behind — that is not past its
    /// expiry, and the events so far. A row with no
    /// address this build can fetch — and one whose meta never got its
    /// expiry (a finished upload always writes one), which no clock could
    /// fetch under — is FAILED with `9001` on the way and never taken; one
    /// whose route ticket cannot be read is FAILED with `9002`; one past
    /// its expiry is left alone. None when nothing is left — also on a
    /// core without an attachments directory.
    pub fn next_attachment_download(
        &mut self,
    ) -> Result<(Option<DownloadTarget>, Vec<ChatEvent>), ChatError> {
        if self.attachment_dir.is_none() {
            return Ok((None, Vec::new()));
        }
        let now = self.now();
        // REMOTE rows and the DOWNLOADING ones a dead job left behind,
        // oldest first across both. A row a live job holds is never
        // looked at: the caller asks only while no download is running.
        let mut waiting = self.store().chat_list_attachments_in_state(ATTACHMENT_REMOTE)?;
        waiting.extend(self.store().chat_list_attachments_in_state(ATTACHMENT_DOWNLOADING)?);
        waiting.sort_by_key(|att| att.local_seq);
        let mut events = Vec::new();
        for att in waiting {
            let meta = AttachmentMeta::decode(att.meta.as_slice()).ok();
            // 0 means no expiry was ever written: a finished upload
            // always seals one, so the row is hostile or half-written
            // and no clock would fetch it — it fails below with the
            // addressless rows instead of sitting REMOTE forever or
            // being handed to the download job.
            let dated = meta.as_ref().is_some_and(|meta| meta.expires_at_ms > 0);
            let expired = meta.as_ref().is_some_and(|meta| meta.expires_at_ms > 0 && now >= meta.expires_at_ms);
            let fetchable = dated
                && meta
                    .as_ref()
                    .is_some_and(|meta| meta.locations.iter().any(|l| parse_blob_location(l).is_some()));
            if expired {
                continue;
            }
            if !fetchable {
                events.extend(self.attachment_download_failed(
                    att.local_seq,
                    &att.file_id,
                    ATTACHMENT_FAIL_NO_LOCATION,
                )?);
                continue;
            }
            match self.attachment_download_target(att.local_seq) {
                Ok(Some(target)) => {
                    events.extend(self.attachment_event(&att, ATTACHMENT_DOWNLOADING, 0, 0)?);
                    return Ok((Some(target), events));
                }
                Ok(None) => {}
                // No ticket for its group any more: not fetchable, and it
                // must not hold back the rows behind it.
                Err(err) => {
                    tracing::warn!(
                        local_seq = att.local_seq,
                        error = %err,
                        "an attachment could not be queued for download"
                    );
                    events.extend(self.attachment_download_failed(
                        att.local_seq,
                        &att.file_id,
                        ATTACHMENT_FAIL_ALL_RELAYS,
                    )?);
                }
            }
        }
        Ok((None, events))
    }

    /// The download of `local_seq` wrote the whole file (docs/15 §6.4,
    /// step 6): the half file becomes `<file_id>` and the row is READY,
    /// its count the whole plain size. The row gone meanwhile — cleared
    /// while the last chunks landed — the file goes with it.
    pub fn attachment_downloaded(
        &mut self,
        local_seq: u64,
        file_id: &str,
    ) -> Result<Option<ChatEvent>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            self.discard_attachment_files(file_id);
            return Ok(None);
        };
        if att.file_id != file_id || att.transfer_state != ATTACHMENT_DOWNLOADING {
            self.discard_attachment_files(file_id);
            return Ok(None);
        }
        let Some(dir) = self.attachment_dir.as_deref() else {
            return Ok(None);
        };
        let part = dir.join(format!("{file_id}.part"));
        if let Err(err) = std::fs::rename(&part, dir.join(file_id)) {
            // The download is over as far as the job knows, and the file
            // is not where the row can show it from.
            tracing::warn!(local_seq, error = %err, "a finished download could not be moved into place");
            let _ = std::fs::remove_file(&part);
            return Ok(self
                .attachment_download_failed(local_seq, file_id, ATTACHMENT_FAIL_ALL_RELAYS)?
                .into_iter()
                .next());
        }
        let now = self.now();
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_READY, att.plain_size, 0, now)?;
        self.attachment_event(&att, ATTACHMENT_READY, att.plain_size, 0)
    }

    /// The download of `local_seq` failed (docs/15 §6.4): the row is FAILED
    /// with the code and nothing of the file stays behind. The row gone
    /// meanwhile: whatever the job wrote goes too, and there is no event.
    pub fn attachment_download_failed(
        &mut self,
        local_seq: u64,
        file_id: &str,
        fail_code: i32,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let att = self.store().chat_get_attachment(local_seq)?;
        self.discard_attachment_files(file_id);
        let Some(att) = att.filter(|att| att.file_id == file_id) else {
            return Ok(Vec::new());
        };
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_FAILED, 0, fail_code, self.now())?;
        Ok(self.attachment_event(&att, ATTACHMENT_FAILED, 0, fail_code)?.into_iter().collect())
    }

    /// The user's retry of a failed download (docs/15 §6.4): back to
    /// DOWNLOADING from zero. `Malformed` when `plan_retry` does not say
    /// `Download`.
    pub fn retry_attachment_download(
        &mut self,
        local_seq: u64,
    ) -> Result<Option<DownloadTarget>, ChatError> {
        if self.plan_retry(local_seq)? != Some(RetryPlan::Download) {
            return Err(ChatError::Malformed);
        }
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_REMOTE, 0, 0, self.now())?;
        self.attachment_download_target(local_seq)
    }

    /// Startup recovery (docs/15 §6.6) for rows whose job did not survive
    /// the last run: an upload left UPLOADING is a failed send, a download
    /// left DOWNLOADING is back to REMOTE, a finished file that is not on
    /// disk is fetched again, and files no row names are deleted. Returns
    /// the events. Nothing to do without an attachments directory.
    pub fn recover_attachments(&mut self) -> Result<Vec<ChatEvent>, ChatError> {
        if self.attachment_dir.is_none() {
            return Ok(Vec::new());
        }
        let now = self.now();
        let mut events = Vec::new();
        for att in self.store().chat_list_attachments_in_state(ATTACHMENT_UPLOADING)? {
            events.extend(self.fail_attachment(att.local_seq, ATTACHMENT_FAIL_ALL_RELAYS)?);
        }
        for att in self.store().chat_list_attachments_in_state(ATTACHMENT_DOWNLOADING)? {
            self.store()
                .chat_set_attachment_state(att.local_seq, ATTACHMENT_REMOTE, 0, 0, now)?;
            events.extend(self.attachment_event(&att, ATTACHMENT_REMOTE, 0, 0)?);
        }
        for att in self.store().chat_list_attachments_in_state(ATTACHMENT_READY)? {
            if self.kept_file(&att.file_id).is_some() {
                continue;
            }
            // Gone and past its expiry: the relays are done with it, and
            // the card says so already.
            let live = AttachmentMeta::decode(att.meta.as_slice())
                .map(|meta| now < meta.expires_at_ms)
                .unwrap_or(false);
            if !live {
                continue;
            }
            self.store()
                .chat_set_attachment_state(att.local_seq, ATTACHMENT_REMOTE, 0, 0, now)?;
            events.extend(self.attachment_event(&att, ATTACHMENT_REMOTE, 0, 0)?);
        }
        let kept: HashSet<String> = self.store().chat_attachment_file_ids()?.into_iter().collect();
        let dir = self.attachment_dir.as_deref().expect("checked above");
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(err) => {
                tracing::warn!(error = %err, "the attachments directory could not be read");
                return Ok(events);
            }
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let (id, half) = match name.strip_suffix(".part") {
                // No job is running: every half file is a dead one's.
                Some(id) => (id, true),
                None => (name, false),
            };
            let shaped = id.len() == 2 * crate::attachment::ATTACHMENT_HASH_BYTES
                && id.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase());
            if shaped && (half || !kept.contains(id)) {
                let path = dir.join(name);
                if let Err(err) = std::fs::remove_file(&path) {
                    tracing::warn!(
                        file = %name,
                        error = %err,
                        "an attachment file no row names stayed on disk"
                    );
                }
            }
        }
        Ok(events)
    }

    /// Send a collected sticker as a sticker message; `NotFound` when it
    /// is no longer in the library. `send_media` runs the gate on what the
    /// library holds, like on anything else.
    pub fn send_sticker(
        &mut self,
        group_id: [u8; 32],
        sticker_id: i64,
    ) -> Result<(u64, MessageEnvelope, GroupAdmissionTicket), ChatError> {
        let sticker = self.store().sticker_get(sticker_id)?.ok_or(ChatError::NotFound)?;
        self.send_media(
            group_id,
            ChatMedia {
                kind: media_kind::STICKER,
                mime: sticker.mime,
                data: sticker.bytes,
                width: Some(sticker.width),
                height: Some(sticker.height),
                duration_ms: None,
            },
        )
    }

    /// A relay accepted one of our submits. `first` distinguishes the first
    /// acceptance (R0->R1) from the second (R1->R2).
    pub fn on_submit_accepted(
        &mut self,
        local_seq: u64,
        first: bool,
    ) -> Result<Option<ChatEvent>, ChatError> {
        // The row can be gone: cleared while the relays had it (spec
        // 2026-11-28 §5.3). Nothing to advance, nothing to report.
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let next = advance(row.state, SendEvent::RelayAccepted { first });
        let Some(state) = next else {
            return Ok(None);
        };
        self.store()
            .chat_set_outbound_state(local_seq, state, now_ms())?;
        Ok(Some(ChatEvent::MessageStateChanged {
            group_id: row.group_id,
            local_seq,
            state,
        }))
    }

    /// The round is in (acceptances already fed to `on_submit_accepted`):
    /// a round every relay refused fails the row, and one where every code
    /// says the ticket is no good latches the expired line on the
    /// conversation until a ticket is installed.
    pub fn on_submit_round(
        &mut self,
        local_seq: u64,
        answers: &[Option<u32>],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = Vec::new();
        if classify_round(answers) == SubmitVerdict::Refused {
            let Some(row) = self.store().chat_get_outbound(local_seq)? else {
                // Cleared while the relays had it (spec 2026-11-28 §5.3).
                return Ok(events);
            };
            // Only a row still waiting for its first receipt. One already
            // delivered (the peer's ack won the race) stays as it is.
            if row.state == crate::state::STATE_R0 {
                self.store()
                    .chat_set_outbound_state(local_seq, crate::state::STATE_R3, self.now())?;
                events.push(ChatEvent::MessageStateChanged {
                    group_id: row.group_id,
                    local_seq,
                    state: crate::state::STATE_R3,
                });
                if ticket_answers_only(answers)
                    && self.store().chat_ticket_refuse(row.group_id)?
                {
                    events.push(ChatEvent::ConversationUpdated { group_id: row.group_id });
                }
            }
        }
        Ok(events)
    }

    /// The tick's sweep: own rows nobody took for [`SEND_RETRY_WINDOW_MS`]
    /// read as failed from now on. Each row is reported once.
    pub fn expire_stale_sends(&mut self, now_ms: u64) -> Result<Vec<ChatEvent>, ChatError> {
        let cutoff = now_ms.saturating_sub(SEND_RETRY_WINDOW_MS);
        Ok(self
            .store()
            .chat_fail_stale_sending(cutoff, now_ms)?
            .into_iter()
            .map(|(group_id, local_seq)| ChatEvent::MessageStateChanged {
                group_id,
                local_seq,
                state: crate::state::STATE_R3,
            })
            .collect())
    }

    /// Own rows still waiting for a relay (the tick sends them again).
    pub fn sending_rows(&self) -> Result<Vec<ChatOutboundRow>, ChatError> {
        Ok(self.store().chat_list_sending()?)
    }

    /// The payload an own row carries, for sealing it again: an
    /// attachment row's meta from `chat_attachments`, a media row's bytes
    /// from `chat_media` (a retry must not send a picture as empty text,
    /// V1.3 spec §7, nor a file as empty text), anything else from the row
    /// itself. A row without either falls back; a store error is an error.
    fn payload_for_row(&self, row: &ChatOutboundRow) -> Result<ChatPayload, ChatError> {
        if let Some(att) = self.store().chat_get_attachment(row.local_seq)? {
            let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
            return Ok(ChatPayload::attachment(meta));
        }
        match self.store().chat_get_media(row.local_seq)? {
            Some(media) => Ok(ChatPayload::media(media.into())),
            None => Ok(payload_of_row(row)),
        }
    }

    /// The envelope a resend of `local_seq` carries: the one kept beside
    /// the row while it is fresh and sealed with the ticket in effect, else
    /// the message sealed afresh (a new message_id, recorded on the row).
    /// The row's state is not touched.
    pub fn resend_envelope(
        &mut self,
        row: &ChatOutboundRow,
        now_ms: u64,
    ) -> Result<MessageEnvelope, ChatError> {
        let ticket = self.group_route_ticket(row.group_id)?;
        if let Some(bytes) = row.envelope.as_deref() {
            let fresh = MessageEnvelope::decode(bytes)
                .ok()
                .filter(|env| envelope_is_fresh(env, &ticket, now_ms));
            if let Some(envelope) = fresh {
                return Ok(envelope);
            }
        }
        let signer = OcnSigner::new(&self.identity.device);
        let payload = self.payload_for_row(row)?.encode();
        let envelope = self
            .mls
            .send_envelope(&signer, row.group_id, &payload, &ticket, None)
            .map_err(ChatError::Mls)?;
        let message_id = envelope_msg_id(&envelope)?;
        self.store().chat_set_outbound_message(
            row.local_seq,
            message_id,
            &envelope.encode_to_vec(),
            now_ms,
        )?;
        Ok(envelope)
    }

    /// Whether `local_seq` can go again (docs/15 §6.3, §6.4): what
    /// `plan_retry` says.
    pub fn retryable(&self, local_seq: u64) -> Result<bool, ChatError> {
        Ok(self.plan_retry(local_seq)?.is_some())
    }

    /// What "send it again" means for `local_seq`; None when it cannot.
    /// A plain or media row goes again only as a failed own send. An
    /// attachment goes by where its file is: kept and never fully
    /// uploaded → upload; on the relays and the message alone failed →
    /// resend; gone here but on the relays → download; gone here and
    /// never uploaded → `FileGone` (the card says so; no plan). An
    /// expired attachment is never tried again, and one with no address
    /// this build can fetch (9001) neither.
    pub fn plan_retry(&self, local_seq: u64) -> Result<Option<RetryPlan>, ChatError> {
        let Some(row) = self.store().chat_get_outbound(local_seq)? else {
            return Ok(None);
        };
        let own = row.sender_device_pk.is_none();
        let failed_send = own && row.state == crate::state::STATE_R3;
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(failed_send.then_some(RetryPlan::Send));
        };
        let meta = AttachmentMeta::decode(att.meta.as_slice()).map_err(|_| ChatError::Malformed)?;
        let live = self.now() < meta.expires_at_ms;
        if !own {
            let again = att.transfer_state == ATTACHMENT_FAILED
                && att.fail_code != ATTACHMENT_FAIL_NO_LOCATION
                && live;
            return Ok(again.then_some(RetryPlan::Download));
        }
        if att.transfer_state != ATTACHMENT_FAILED {
            if failed_send {
                return Ok(Some(RetryPlan::Send));
            }
            // The message went out; only this device's copy is missing.
            let lost = matches!(att.transfer_state, ATTACHMENT_READY | ATTACHMENT_REMOTE)
                && self.kept_file(&att.file_id).is_none()
                && !meta.locations.is_empty()
                && live;
            return Ok(lost.then_some(RetryPlan::Download));
        }
        Ok(Some(match self.kept_file(&att.file_id) {
            Some(_) => RetryPlan::Upload,
            None if meta.locations.is_empty() => RetryPlan::FileGone,
            None => RetryPlan::Download,
        }))
    }

    /// The user's retry of a failed upload (docs/15 §6.3): back to
    /// UPLOADING and R0; the caller starts the upload from the target.
    /// `Malformed` when `plan_retry` does not say `Upload`.
    pub fn retry_attachment_upload(
        &mut self,
        local_seq: u64,
    ) -> Result<Option<UploadTarget>, ChatError> {
        if self.plan_retry(local_seq)? != Some(RetryPlan::Upload) {
            return Err(ChatError::Malformed);
        }
        let now = self.now();
        self.store()
            .chat_set_outbound_state(local_seq, crate::state::STATE_R0, now)?;
        self.store()
            .chat_set_attachment_state(local_seq, ATTACHMENT_UPLOADING, 0, 0, now)?;
        self.attachment_upload_target(local_seq)
    }

    /// The user's retry of a failed send (acceptance 2026-11-28): the row
    /// goes back to R0 and the caller submits the returned envelope. Only
    /// a failed own row can go again: one in flight, delivered, or unknown
    /// is `Malformed`.
    pub fn retry_row(
        &mut self,
        local_seq: u64,
        now_ms: u64,
    ) -> Result<([u8; 32], MessageEnvelope, ChatEvent), ChatError> {
        let row = self
            .store()
            .chat_get_outbound(local_seq)?
            .ok_or(ChatError::Malformed)?;
        if !self.retryable(local_seq)? {
            return Err(ChatError::Malformed);
        }
        let envelope = self.resend_envelope(&row, now_ms)?;
        let state = advance(row.state, SendEvent::Retried).ok_or(ChatError::Malformed)?;
        self.store().chat_set_outbound_state(local_seq, state, now_ms)?;
        Ok((
            row.group_id,
            envelope,
            ChatEvent::MessageStateChanged {
                group_id: row.group_id,
                local_seq,
                state,
            },
        ))
    }

    /// What an inbound Chat and the peer's "invite accepted" notice share
    /// (2026-11-29): the row lands at R4 with the MLS-authenticated peer
    /// device key, the conversation row comes back if it was removed, the
    /// pending flag goes, a hidden conversation is listed again (and, for
    /// a DM, the contact's other chats leave the list in its place), the
    /// auto-ack is queued, and the peer is asked for its profile (and
    /// for tickets). A media message passes its bytes and lands through
    /// chat_insert_inbound_media. An attachment passes its meta and lands through
    /// chat_insert_inbound_attachment. Answers the row's seq.
    #[allow(clippy::too_many_arguments)]
    fn land_inbound(
        &mut self,
        group_id: [u8; 32],
        envelope: &MessageEnvelope,
        body: &[u8],
        kind: u8,
        auth_sender_pk: [u8; 32],
        peer_user_id: [u8; 32],
        landed: Landed<'_>,
    ) -> Result<u64, ChatError> {
        // A peer who joins after their invite was removed has no
        // conversation row any more (spec §5): bring one back before the
        // message lands.
        let row_was_missing = self.restore_conversation_row(group_id)?;
        let inbound_seq = match landed {
            Landed::Media(media) => self.store().chat_insert_inbound_media(
                group_id,
                envelope_msg_id(envelope)?,
                media,
                &auth_sender_pk,
                now_ms(),
            )?,
            Landed::Attachment { file_id, meta } => self.store().chat_insert_inbound_attachment(
                group_id,
                envelope_msg_id(envelope)?,
                &file_id,
                &meta.encode_to_vec(),
                meta.plain_size,
                &auth_sender_pk,
                now_ms(),
            )?,
            Landed::Plain => self.store().chat_insert_inbound_of_kind(
                group_id,
                envelope_msg_id(envelope)?,
                body,
                kind,
                &auth_sender_pk,
                now_ms(),
            )?,
        };
        // The MLS-authenticated sender, for the timeline's name row
        // (V1.2 spec §6.2). Rows the column predates keep NULL.
        self.store().chat_set_row_sender_user_id(inbound_seq, peer_user_id)?;
        self.clear_pending_peer(group_id)?;
        // The peer accepted an invite whose row was gone (replaced after
        // its TTL, or refused as a repeat by the gate): that chat is the
        // one now (2026-11-29, final review).
        if row_was_missing && kind == CHAT_ROW_KIND_INVITE_ACCEPTED {
            self.supersede_other_dms(group_id)?;
        }
        // A conversation the user took off the chats list comes back with
        // the message (spec 2026-11-28 §5.2). An Ack or a Profile does not
        // bring it back, and nothing here touches the ticket: a removed
        // conversation that is expired comes back expired (spec §5.4).
        // One conversation per contact (2026-11-29): the chat the contact
        // writes on is the one — a hidden DM of theirs that gets a message
        // is listed, and their other DMs go off the list in its place. A
        // message is never left on a chat that is not listed.
        if self
            .store()
            .chat_get_conversation(group_id)?
            .is_some_and(|row| row.hidden)
        {
            self.store().chat_set_hidden(group_id, false)?;
            if let Err(err) = self.supersede_other_dms(group_id) {
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    error = %err,
                    "the contact's other chats stayed on the list"
                );
            }
        }
        // Auto-ack (spec Ruling 5): persisting the message IS the
        // delivery; queue an ack envelope for transport. A group does
        // not ack (V1.2 spec §6.3): 100 members would make 100 envelopes
        // per message, for a bubble that never shows a tick there.
        if self.is_dm(group_id) {
            let ack_payload = ChatPayload::ack(
                envelope_msg_id(envelope)?,
                self.identity.device.public_key(),
            )
            .encode();
            match self.group_route_ticket(group_id) {
                Ok(ticket) => {
                    let signer = OcnSigner::new(&self.identity.device);
                    let ack_env = self
                        .mls
                        .send_envelope(&signer, group_id, &ack_payload, &ticket, None)
                        .map_err(ChatError::Mls)?;
                    self.pending_envelopes.push(ack_env);
                }
                // A member whose ticket ran out cannot ack (V1.1-C spec §7);
                // the row itself landed above. Debug: it repeats for every
                // message while the ticket is expired.
                Err(err) => tracing::debug!(
                    group_id = %hex_preview(&group_id),
                    error = %err,
                    "ack not queued"
                ),
            }
        }
        // First Chat from this peer this run: pull their profile (V1.1-B
        // spec §4.3). Queued after the ack, so the wire order is push (on
        // the pending flip), ack, request.
        self.maybe_queue_profile_request(group_id, peer_user_id)?;
        // A member inside the renewal window asks the issuer now (V1.1-C
        // spec §5.3), at most once every five minutes.
        self.maybe_queue_ticket_renew_request(group_id, peer_user_id)?;
        Ok(inbound_seq)
    }

    /// Receive path: MLS handling, ChatPayload dispatch, auto-ack on chat
    /// messages, ack counting on delivery acks. Garbage application payloads
    /// are dropped silently (Ok with no events) — attacker input must not
    /// error the receive loop.
    pub fn receive_envelope(
        &mut self,
        envelope: &MessageEnvelope,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        Ok(self.receive_envelope_tracked(envelope)?.0)
    }

    /// The receive path with the MLS outcome kept: `Some(err)` is an
    /// envelope MLS dropped — its dedup id is un-burned, so gap recovery
    /// must hold the cursor (see resolve_gap).
    fn receive_envelope_detailed(
        &mut self,
        envelope: &MessageEnvelope,
    ) -> Result<(Vec<ChatEvent>, Option<ServiceError>), ChatError> {
        // Sender device key: the envelope body's sender_device_id, checked
        // by MLS against the group's leaf credentials in handle_envelope.
        // Envelope bytes are attacker-controlled input — any decode or
        // shape failure here drops the envelope instead of erroring the
        // receive loop (same posture as the MLS-layer drops below).
        let Ok(body) = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice()) else {
            return Ok((Vec::new(), None));
        };
        let Ok(sender_pk) = <[u8; 32]>::try_from(body.sender_device_id.as_slice()) else {
            return Ok((Vec::new(), None));
        };
        // Loopback echo: relays push every envelope to all push subscribers,
        // including our own submits. Our own envelopes carry no new
        // information (we wrote the outbound row at send time) — drop them.
        if sender_pk == self.identity.device.public_key() {
            return Ok((Vec::new(), None));
        }
        // An application to us (spec 2026-11-29 §7.3): rides our permanent
        // invite route under a wildcard ticket, like a Welcome, but there
        // is no group yet — caught before MLS, whatever the invite policy.
        if body.message_type == MessageType::ContactRequest as i32
            && body.route_id == self.identity.invite_route_id
        {
            let events = self
                .land_contact_request(envelope, &body, sender_pk)?
                .into_iter()
                .collect();
            return Ok((events, None));
        }
        // The answer to our application (spec 2026-11-29 §7.6): a Welcome
        // on our invite route from a device we applied to. We already said
        // yes by applying, so it joins whatever the invite policy says —
        // the same MLS dispatch a Welcome always gets, caught before the
        // Manual block. Signature checked first, like every request.
        if body.message_type == MessageType::MlsWelcome as i32
            && body.route_id == self.identity.invite_route_id
            && self.store().chat_get_contact_request(sender_pk)?.is_some()
        {
            if verify_envelope(envelope, &sender_pk).is_err() {
                return Ok((Vec::new(), None));
            }
            let handled = match self.mls.handle_envelope(envelope, &sender_pk) {
                Ok(handled) => handled,
                Err(err) => return Ok((Vec::new(), Some(err))),
            };
            let events = self.apply_handled(handled, envelope, &sender_pk)?;
            if events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })) {
                // Answered. The package is spent inside MLS already; only
                // the row remains to go.
                self.forget_contact_request(sender_pk)?;
                // Their application to us, if one still waits, is answered
                // by this join too (sequential D6, spec §13): left pending,
                // an accept would make a second group and hide this one.
                if let Err(err) = self.mark_application_answered(sender_pk) {
                    tracing::warn!(error = %err, "an application the join answered stayed pending; accepting it would make a second group");
                }
            }
            return Ok((events, None));
        }
        // A Welcome on OUR invite route is somebody asking to add us (spec
        // 2026-11-29 §4): under the product default it waits for a
        // decision instead of joining. Caught before MLS, so its dedup id
        // stays unspent — a resend is recognised by its payload hash, not
        // by a replayed envelope id. The envelope must carry its claimed
        // sender's device signature: MLS only checks it after a join, and
        // a request row must not trust a sender the envelope does not
        // prove (Review Focus #4).
        if self.invite_policy == InvitePolicy::Manual
            && body.message_type == MessageType::MlsWelcome as i32
            && body.route_id == self.identity.invite_route_id
        {
            // Not the claimed sender's signature: pre-MLS garbage, dropped
            // exactly like the undecodable bodies above — silently, the
            // dedup id left alone.
            if verify_envelope(envelope, &sender_pk).is_err() {
                return Ok((Vec::new(), None));
            }
            if let Some((events, mls_failed)) = self.break_cross_invite(envelope, &body, sender_pk)? {
                return Ok((events, mls_failed));
            }
            return Ok((self.land_invite_request(envelope, &body, sender_pk)?, None));
        }
        // MLS-layer failures on inbound envelopes (garbage ciphertext,
        // validation failures) are dropped: the receive loop must survive
        // attacker input (ledgered ruling; store/ChatCore errors still
        // propagate). Only the dispatch's own error maps to that outcome —
        // an error raised after a successful dispatch (store, ChatCore)
        // keeps propagating: the dedup id is spent by then.
        let handled = match self.mls.handle_envelope(envelope, &sender_pk) {
            Ok(handled) => handled,
            Err(err) => return Ok((Vec::new(), Some(err))),
        };
        Ok((self.apply_handled(handled, envelope, &sender_pk)?, None))
    }

    /// Receive path with an MLS-failure signal (spec M5.3 R9): the bool is
    /// true when MLS processing of this envelope FAILED — handle_envelope
    /// returned Err and un-burned the envelope's dedup id, so the envelope
    /// stays replayable. The public path drops such envelopes silently
    /// (receive-loop posture); gap recovery must know, because advancing
    /// the sync cursor past a failed envelope would burn it for good.
    /// Pre-MLS garbage (undecodable body, short device id), loopback
    /// echoes, intercepted invite requests, and dropped or duplicate
    /// applications report false: they will never succeed on retry.
    pub(crate) fn receive_envelope_tracked(
        &mut self,
        envelope: &MessageEnvelope,
    ) -> Result<(Vec<ChatEvent>, bool), ChatError> {
        let (events, mls_failed) = self.receive_envelope_detailed(envelope)?;
        Ok((events, mls_failed.is_some()))
    }

    /// The MLS dispatch after the preamble: every envelope type, and the
    /// Welcome when it is not intercepted. The only code that feeds MLS an
    /// inbound envelope — accept_invite calls it with a stored Welcome,
    /// past the interceptor. The live receive path dispatches directly in
    /// receive_envelope_detailed, so only the dispatch's own error maps to
    /// the MLS-drop outcome.
    fn apply_envelope(
        &mut self,
        envelope: &MessageEnvelope,
        sender_pk: &[u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let handled = self
            .mls
            .handle_envelope(envelope, sender_pk)
            .map_err(ChatError::Mls)?;
        self.apply_handled(handled, envelope, sender_pk)
    }

    /// What a handled MLS dispatch turns into: the payload arms. An error
    /// here is raised after a successful dispatch — the envelope's dedup id
    /// is already spent, so it propagates as `Err` and must never be read
    /// as an MLS drop.
    fn apply_handled(
        &mut self,
        handled: Handled,
        envelope: &MessageEnvelope,
        sender_pk: &[u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        match handled {
            Handled::Delivered { group_id, message } => {
                self.land_delivered(group_id, envelope, message, sender_pk)
            }
            Handled::JoinCompleted { group_id, .. } => {
                let mut events = vec![self.finish_join(group_id)];
                events.extend(self.drain_after_advance(group_id)?);
                Ok(events)
            }
            // V1.2 spec §5.1: membership moved under us.
            Handled::CommitApplied { group_id, joined, removed, author, left, .. } => {
                let mut events = self.on_commit_applied(group_id, joined, removed, author, &left)?;
                events.extend(self.drain_after_advance(group_id)?);
                Ok(events)
            }
            // V1.2 spec §5.4: our own commit lost the arbitration.
            Handled::RolledBack { group_id, .. } => {
                let mut events = self.on_rolled_back(group_id)?;
                events.extend(self.drain_after_advance(group_id)?);
                Ok(events)
            }
            // V1.2 spec §5.5 / R26: a member queued a Remove proposal on its
            // own leaf — the MLS way of leaving; only the owner covers it.
            Handled::ProposalQueued { group_id, proposer, removes_self: true } => {
                self.on_leave_proposal(group_id, proposer.user_id, proposer.leaf_index)
            }
            Handled::ProposalQueued { removes_self: false, .. } => Ok(Vec::new()),
            // V1.2 spec §5.3: the rotation's control, staged for us.
            Handled::GroupControl { group_id, .. } => self.on_group_control(group_id),
            Handled::Buffered | Handled::Ignored => Ok(Vec::new()),
        }
    }

    /// What a handled MLS dispatch turns into: the payload arms. An error
    /// here is raised after a successful dispatch — the envelope's dedup id
    /// is already spent, so it propagates as `Err` and must never be read
    /// as an MLS drop. Shared by the live receive path and the replay
    /// after an epoch advance (R17).
    fn land_delivered(
        &mut self,
        group_id: [u8; 32],
        envelope: &MessageEnvelope,
        message: DeliveredMessage,
        sender_pk: &[u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        // Bind outer envelope sender to the MLS-authenticated leaf credential:
        // prevents a malicious relay from re-wrapping authentic MLS ciphertext
        // under a forged outer sender_device_id to spoof message/ack attribution.
        let auth_sender_pk = message.sender.device_public_key;
        if auth_sender_pk != *sender_pk {
            return Ok(Vec::new());
        }
        // A deleted contact (2026-11-29): what they send on a chat that is
        // theirs alone — the old DMs, a late acceptance of the invite we
        // removed — is dropped here: no row, no event, no ack. A group
        // they share with others is not theirs alone, and lands — even
        // one that is down to the two of them (V1.2 spec §6.5).
        if self.is_dm(group_id)
            && self.store().chat_is_deleted_contact(message.sender.user_id)?
            && self.dm_peer_of(group_id) == Some(message.sender.user_id)
        {
            return Ok(Vec::new());
        }
        // A group this side is out of takes no inbound traffic: no rows, no
        // events, no acks. For `removed`/`dissolved` this is already
        // implied (MLS drops what arrives for an Inactive group); R27 keeps
        // the LEAVING leaver's row Active, so without this gate the group's
        // messages would land on a group that is already gone locally. A
        // group with NO row yet is not gated: the peer's first message is
        // what rebuilds the row. And between a dissolve notice and its
        // commit, application messages are dropped for that member — the
        // group is dead by the owner's decree (N5).
        let has_group_row = matches!(
            self.store().chat_get_conversation(group_id)?,
            Some(row) if row.kind == "group"
        );
        if !self.is_dm(group_id) && has_group_row && !self.group_is_live(group_id)? {
            return Ok(Vec::new());
        }
        let payload = match ChatPayload::decode(&message.payload) {
            Ok(p) => p,
            Err(_) => return Ok(Vec::new()), // garbage: drop silently
        };
        match payload.kind {
            Some(Kind::Chat(chat)) => {
                let inbound_seq = self.land_inbound(
                    group_id,
                    envelope,
                    &chat.body,
                    CHAT_ROW_KIND_CHAT,
                    auth_sender_pk,
                    message.sender.user_id,
                    Landed::Plain,
                )?;
                Ok(vec![ChatEvent::MessageNew {
                    group_id,
                    local_seq: inbound_seq,
                    inbound: true,
                }])
            }
            Some(Kind::InviteAccepted(_)) => {
                // The peer accepted our invite (2026-11-29): the
                // conversation is established, and the line lands as a row
                // the UI words itself. Everything else is the Chat path.
                let inbound_seq = self.land_inbound(
                    group_id,
                    envelope,
                    &[],
                    CHAT_ROW_KIND_INVITE_ACCEPTED,
                    auth_sender_pk,
                    message.sender.user_id,
                    Landed::Plain,
                )?;
                Ok(vec![ChatEvent::InviteAccepted {
                    group_id,
                    local_seq: inbound_seq,
                }])
            }
            Some(Kind::Ack(ack)) => {
                // The ack's member identity is the MLS-authenticated sender
                // (final review): the payload's ack_member is a claim any
                // group member could forge, and the authenticated value is
                // already in hand. Malformed ref ids drop silently.
                let Ok(ref_id) = <[u8; 32]>::try_from(ack.ref_message_id.as_slice()) else {
                    return Ok(Vec::new());
                };
                Ok(self.on_ack(ref_id, auth_sender_pk)?)
            }
            Some(Kind::Profile(profile)) => {
                // Silent by design (V1.1-B spec §3.2): no ack, no event
                // beyond the conversation refresh, nothing in the timeline.
                let sender = message.sender.user_id;
                Ok(self.on_profile(group_id, sender, &profile)?)
            }
            Some(Kind::ProfileRequest(request)) => {
                let sender = message.sender.user_id;
                self.on_profile_request(group_id, sender, &request)?;
                Ok(Vec::new())
            }
            Some(Kind::TicketRenewal(renewal)) => {
                // Silent by design (V1.1-C spec §6): no ack; one event
                // only when the conversation was shown as expired.
                let sender = message.sender.user_id;
                Ok(self.on_ticket_renewal(group_id, sender, &renewal)?)
            }
            Some(Kind::TicketRenewRequest(_)) => {
                // The requester is the MLS-authenticated leaf device.
                self.on_ticket_renew_request(group_id, auth_sender_pk)?;
                Ok(Vec::new())
            }
            Some(Kind::GroupInvite(card)) => {
                let inviter = message.sender.user_id;
                self.on_group_invite_card(group_id, envelope, auth_sender_pk, inviter, &card)
            }
            Some(Kind::GroupJoinRequest(request)) => {
                let requester = message.sender.user_id;
                self.on_group_join_request(group_id, requester, &request)?;
                Ok(Vec::new())
            }
            Some(Kind::GroupWelcome(welcome)) => {
                let inviter = message.sender.user_id;
                self.on_group_welcome(group_id, inviter, &welcome)
            }
            Some(Kind::GroupMeta(meta)) => {
                let sender = message.sender.user_id;
                self.on_group_meta(group_id, sender, &meta)
            }
            Some(Kind::Media(media)) => {
                // Inline media (V1.3 spec §5): what fails the gate is
                // dropped whole — no row, no event, no ack — and said once.
                // An empty row would read as a blank bubble.
                if let Err(err) = media::check_media(&media) {
                    tracing::warn!(
                        group_id = %hex_preview(&group_id),
                        kind = media.kind,
                        mime = %media.mime,
                        bytes = media.data.len(),
                        error = %err,
                        "invalid media dropped"
                    );
                    return Ok(Vec::new());
                }
                let row: ChatMediaRow = (&media).into();
                let inbound_seq = self.land_inbound(
                    group_id,
                    envelope,
                    &[],
                    CHAT_ROW_KIND_CHAT,
                    auth_sender_pk,
                    message.sender.user_id,
                    Landed::Media(&row),
                )?;
                Ok(vec![ChatEvent::MessageNew {
                    group_id,
                    local_seq: inbound_seq,
                    inbound: true,
                }])
            }
            Some(Kind::Attachment(mut meta)) => {
                // A file message (docs/15 §5): what fails the gate is
                // dropped whole — no row, no event, no ack.
                if let Err(err) = attachment::check_inbound(&meta) {
                    tracing::warn!(
                        group_id = %hex_preview(&group_id),
                        kind = meta.kind,
                        plain_size = meta.plain_size,
                        locations = meta.locations.len(),
                        error = %err,
                        "invalid attachment dropped"
                    );
                    return Ok(Vec::new());
                }
                attachment::clean_inbound(&mut meta);
                let inbound_seq = self.land_inbound(
                    group_id,
                    envelope,
                    &[],
                    CHAT_ROW_KIND_CHAT,
                    auth_sender_pk,
                    message.sender.user_id,
                    Landed::Attachment { file_id: attachment::new_file_id(), meta },
                )?;
                Ok(vec![ChatEvent::MessageNew { group_id, local_seq: inbound_seq, inbound: true }])
            }
            None => Ok(Vec::new()),
        }
    }

    /// What a completed Welcome join does on this side (M5.1, V1.1-B,
    /// 2026-11-29): list the conversation, push the profile, tell the
    /// inviter. Shared by the live receive path and accept_invite.
    fn finish_join(&mut self, group_id: [u8; 32]) -> ChatEvent {
        // The joiner lists the new conversation from the moment it
        // joins (M5.1: both sides list it). A group that already
        // has a row is left alone. A failed write is logged, not
        // returned: the Welcome's dedup id is spent, and the shell
        // follows a group from this event, so the peer's first
        // message is what rebuilds the row (the inbound gate in
        // `land_delivered` lets a row-less group through for it).
        if let Err(err) = self.restore_conversation_row(group_id) {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                error = %err,
                "conversation row not written at join; rebuilt on the peer's first message"
            );
        }
        if let Err(err) = self.supersede_other_dms(group_id) {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                error = %err,
                "the contact's earlier chats stayed on the list"
            );
        }
        // Accepting their invite makes a deleted contact a contact again
        // (2026-11-29); a failed write only means the next message of
        // theirs is dropped until the next accept or add.
        if let Some(peer) = self.dm_peer_of(group_id) {
            if let Err(err) = self.store().chat_remove_deleted_contact(peer) {
                tracing::warn!(group_id = %hex_preview(&group_id), error = %err, "deleted-contact mark not cleared at join");
            }
        }
        // The joiner's profile reaches the inviter now (V1.1-B
        // spec §4.1). A push that cannot be queued is recovered
        // by the inviter's pull.
        if let Err(err) = self.queue_profile_push(group_id) {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                error = %err,
                "profile not pushed at join"
            );
        }
        // Accepting the invite tells the inviter (2026-11-29): the
        // notice is the inviter's cue that the conversation is
        // established, so it goes out before anything the user
        // types. Its own row (kind 1) rides the normal send
        // path: a lost one is retried with the other sends.
        if let Err(err) = self.queue_invite_accepted(group_id) {
            tracing::warn!(
                group_id = %hex_preview(&group_id),
                error = %err,
                "invite-accepted notice not queued at join"
            );
        }
        ChatEvent::ContactJoined { group_id }
    }

    /// Ack accounting shared by receive_envelope and direct feeders.
    /// Returns AckCount plus MessageStateChanged events when the ack moves
    /// the outbound row to R4.
    pub(crate) fn on_ack(
        &mut self,
        message_id: [u8; 32],
        member_device_pk: [u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let fresh = self.store().chat_add_ack(message_id, member_device_pk)?;
        let count = self.store().chat_count_acks(message_id)?;
        let mut events = Vec::new();
        // Locate the outbound row this ack references (if known yet).
        let row = self.store().chat_get_outbound_by_message(message_id)?;
        if fresh {
            if let Some(row) = row {
                let group_id = row.group_id;
                events.push(ChatEvent::AckCount {
                    group_id,
                    local_seq: row.local_seq,
                    message_id,
                    acks: count,
                });
                if let Some(state) = advance(row.state, SendEvent::DeliveryAcked) {
                    self.store().chat_set_outbound_state(
                        row.local_seq,
                        state,
                        now_ms(),
                    )?;
                    events.push(ChatEvent::MessageStateChanged {
                        group_id,
                        local_seq: row.local_seq,
                        state,
                    });
                }
            }
        }
        Ok(events)
    }

    /// pending_peer clears on the peer's first inbound Chat or Ack in the
    /// conversation (spec §6). A Profile does not count: it is one-way.
    /// The flip on a DM is also the moment the inviter's new chat with a
    /// contact is the one (2026-11-29): the older ones go off the list.
    fn clear_pending_peer(&mut self, group_id: [u8; 32]) -> Result<(), ChatError> {
        let mut established_dm = false;
        if let Some(row) = self.store().chat_get_conversation(group_id)? {
            if row.pending_peer {
                let mut updated = row;
                updated.pending_peer = false;
                established_dm = updated.kind == "dm";
                self.store().chat_upsert_conversation(&updated)?;
            }
        }
        if established_dm {
            // The card this invite was built from is spent on the holder's
            // side now: it cannot carry another invite (2026-11-29).
            if let Err(err) = self.store().chat_mark_card_spent(group_id, now_ms()) {
                tracing::warn!(group_id = %hex_preview(&group_id), error = %err, "the used card was not marked");
            }
            if let Err(err) = self.supersede_other_dms(group_id) {
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    error = %err,
                    "the contact's earlier chats stayed on the list"
                );
            }
        }
        // The peer answered: stop resending this invite (spec M5.2 §2.5).
        self.store().chat_delete_pending_invite(group_id)?;
        // The peer is here, so the own profile reaches them now
        // (V1.1-B spec §4.1).
        if established_dm {
            self.queue_profile_push(group_id)?;
        }
        Ok(())
    }

    /// Remove a not-yet-accepted invite for good (V1.1-A acceptance
    /// batch 1, spec §4.2): the pending-invite row and the conversation
    /// row, nothing else. The MLS group, its route and its sync cursor
    /// stay, so a peer who joins late still gets a conversation (see
    /// `restore_conversation_row`). Anything that is not a pending
    /// invite is refused before anything is touched.
    pub fn remove_pending_invite(&mut self, group_id: [u8; 32]) -> Result<(), ChatError> {
        match self.store().chat_get_conversation(group_id)? {
            Some(row) if row.pending_peer => {}
            _ => return Err(ChatError::NotPendingInvite),
        }
        Ok(self.store().chat_discard_pending_invite(group_id)?)
    }

    /// Store (or recognise) a Welcome that reached our invite route (spec
    /// 2026-11-29 §4). Same sender and same payload: pending → the newer
    /// envelope replaces the old one, quietly; decided → dropped, quietly.
    /// Anything else is a new request and says so.
    fn land_invite_request(
        &mut self,
        envelope: &MessageEnvelope,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let hash = payload_hash(&body.mls_payload);
        let now = self.now();
        if let Some(existing) = self.store().chat_get_invite_request(sender_pk)? {
            if existing.payload_hash == hash {
                if existing.status != CHAT_INVITE_PENDING {
                    return Ok(Vec::new());
                }
                // A resend re-wraps the same payload: only the envelope
                // moves. The inviter identity stays the one first seen,
                // even when the resend's card no longer verifies.
                self.store()
                    .chat_upsert_invite_request(&ChatInviteRequestRow {
                        envelope: envelope.encode_to_vec(),
                        updated_at_ms: now,
                        ..existing
                    })?;
                return Ok(Vec::new());
            }
        }
        let (inviter_user_id, nickname) = self.inviter_from_card(body, sender_pk);
        let row = ChatInviteRequestRow {
            sender_device_pk: sender_pk,
            payload_hash: hash,
            envelope: envelope.encode_to_vec(),
            inviter_user_id,
            nickname,
            created_at_ms: now,
            updated_at_ms: now,
            status: CHAT_INVITE_PENDING,
            kind: CHAT_REQUEST_KIND_WELCOME,
            key_package: Vec::new(),
            decided_at_ms: 0,
            greeting: None,
        };
        self.store().chat_upsert_invite_request(&row)?;
        self.store().chat_trim_invite_requests(MAX_PENDING_INVITE_REQUESTS)?;
        Ok(vec![ChatEvent::InviteReceived { sender_device_pk: sender_pk }])
    }

    /// Who is asking, as far as the card on the Welcome says: trusted only
    /// if it verifies now and names the device that signed the envelope
    /// (spec §3). Otherwise the row carries no inviter — all-zero id, no
    /// nickname — and the UI shows the short id alone.
    fn inviter_from_card(
        &self,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
    ) -> ([u8; 32], Option<String>) {
        if !body.sender_card.is_empty() {
            if let Ok(card) = crate::card::verify_identity_card(&body.sender_card, self.now()) {
                if card.device_public_key == sender_pk {
                    return (card.user_id, card.nickname.filter(|n| !n.is_empty()));
                }
                tracing::debug!("welcome card names another device; shown by short id only");
            }
        }
        ([0u8; 32], None)
    }

    /// Land a friend application (spec 2026-11-29 §7.3): the checks
    /// run before anything is written, so garbage never takes quota; a
    /// declined applicant stays silent for a week (§7.4). `None` when the
    /// envelope was dropped or is a resend nobody needs to hear about.
    fn land_contact_request(
        &mut self,
        envelope: &MessageEnvelope,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
    ) -> Result<Option<ChatEvent>, ChatError> {
        let now = self.now();
        let Some((card, key_package, greeting)) = Self::parse_contact_request(envelope, body, sender_pk, now) else {
            return Ok(None);
        };
        if let Some(row) = self.store().chat_get_invite_request(sender_pk)? {
            if row.status == CHAT_INVITE_DECLINED
                && now.saturating_sub(row.decided_at_ms) < CONTACT_REQUEST_SILENCE_MS
            {
                return Ok(None);
            }
        }
        let fresh = self.store().chat_set_invite_request_contact(
            sender_pk,
            payload_hash(&body.mls_payload),
            envelope.encode_to_vec(),
            card.user_id,
            card.nickname.clone().filter(|n| !n.is_empty()),
            key_package,
            greeting,
            now,
        )?;
        self.store().chat_trim_invite_requests(MAX_PENDING_INVITE_REQUESTS)?;
        if fresh {
            // The card's signed nickname is a hint, like on a Welcome.
            if let Some(nickname) = card.nickname.filter(|n| !n.is_empty()) {
                self.store()
                    .chat_put_profile_if_absent(&ChatProfileRow {
                        user_id: card.user_id,
                        nickname,
                        avatar: None,
                        avatar_mime: None,
                        updated_at_ms: 0,
                        received_at_ms: now,
                    })?;
            }
        }
        Ok(fresh.then_some(ChatEvent::InviteReceived { sender_device_pk: sender_pk }))
    }

    /// D6 (spec 2026-11-29 §7.6): a Welcome from a device we invited too.
    /// Both sides accepted the other's application and each made a group;
    /// exactly one must survive. Deterministic on the user ids: the lower
    /// joins the other's Welcome and drops its own pending invite; the
    /// higher ignores this one — its own stands, and the lower's accept
    /// notice flips it into the chat. Either way the dropped payload is
    /// remembered as declined, so the sender's resends of it stay silent.
    /// `None` when this Welcome is not part of a cross invite.
    #[allow(clippy::type_complexity)]
    fn break_cross_invite(
        &mut self,
        envelope: &MessageEnvelope,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
    ) -> Result<Option<(Vec<ChatEvent>, Option<ServiceError>)>, ChatError> {
        let Some(card) = crate::card::verify_identity_card(&body.sender_card, self.now()).ok() else {
            return Ok(None);
        };
        if card.device_public_key != sender_pk {
            return Ok(None);
        }
        let own = self
            .store()
            .chat_list_conversations()?
            .into_iter()
            .find(|row| row.kind == "dm" && row.pending_peer && row.peer_user_id == Some(card.user_id))
            .map(|row| row.group_id);
        let Some(own_group) = own else {
            return Ok(None);
        };
        self.remember_dropped_welcome(sender_pk, body, &card)?;
        if self.user_id() > card.user_id {
            return Ok(Some((Vec::new(), None)));
        }
        // The join keeps the live path's MLS-failure signal: a Welcome MLS
        // dropped stays replayable for gap recovery, like any other.
        let handled = match self.mls.handle_envelope(envelope, &sender_pk) {
            Ok(handled) => handled,
            Err(err) => return Ok(Some((Vec::new(), Some(err)))),
        };
        let events = self.apply_handled(handled, envelope, &sender_pk)?;
        if events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })) {
            self.store().chat_discard_pending_invite(own_group)?;
        }
        Ok(Some((events, None)))
    }

    /// Their application to us, when one still waits as a pending
    /// CONTACT-kind row, is answered by our joining their Welcome
    /// (sequential D6, spec §13): marked accepted like a tapped accept,
    /// minus the group. Anything else (no row, a decided row, a
    /// WELCOME-kind request of the old flow) is left alone.
    fn mark_application_answered(&mut self, sender_pk: [u8; 32]) -> Result<(), ChatError> {
        let row = self.store().chat_get_invite_request(sender_pk)?;
        if let Some(row) = row {
            if row.kind == CHAT_REQUEST_KIND_CONTACT && row.status == CHAT_INVITE_PENDING {
                self.store()
                    .chat_set_invite_request_status(sender_pk, CHAT_INVITE_ACCEPTED, self.now())?;
            }
        }
        Ok(())
    }

    /// A Welcome we dropped on purpose must not come back as a request on
    /// its next resend (spec §7.6): a declined row with its payload hash
    /// makes `land_invite_request` treat every resend as already answered.
    fn remember_dropped_welcome(
        &mut self,
        sender_pk: [u8; 32],
        body: &MessageEnvelopeBody,
        card: &crate::card::VerifiedIdentityCard,
    ) -> Result<(), ChatError> {
        let now = self.now();
        self.store().chat_upsert_invite_request(&ChatInviteRequestRow {
            sender_device_pk: sender_pk,
            payload_hash: payload_hash(&body.mls_payload),
            envelope: Vec::new(),
            inviter_user_id: card.user_id,
            nickname: card.nickname.clone().filter(|n| !n.is_empty()),
            created_at_ms: now,
            updated_at_ms: now,
            status: CHAT_INVITE_DECLINED,
            kind: CHAT_REQUEST_KIND_WELCOME,
            key_package: Vec::new(),
            decided_at_ms: now,
            greeting: None,
        })?;
        Ok(())
    }

    /// The checks of §7.3, cheapest first. Any failure drops the envelope
    /// before a row exists: size, the signer's own signature, the body
    /// shape, the card chain, the card naming the signer, and a
    /// KeyPackage that parses, validates and belongs to the card's device.
    /// The greeting comes back bounded whatever the peer sent.
    fn parse_contact_request(
        envelope: &MessageEnvelope,
        body: &MessageEnvelopeBody,
        sender_pk: [u8; 32],
        now: u64,
    ) -> Option<(crate::card::VerifiedIdentityCard, Vec<u8>, Option<String>)> {
        if body
            .mls_payload
            .len()
            .saturating_add(body.sender_card.len())
            > CONTACT_REQUEST_MAX_BYTES
        {
            return None;
        }
        verify_envelope(envelope, &sender_pk).ok()?;
        let parsed = ContactRequestBody::decode(body.mls_payload.as_slice()).ok()?;
        if parsed.key_package.is_empty() {
            return None;
        }
        let card = crate::card::verify_identity_card(&body.sender_card, now).ok()?;
        if card.device_public_key != sender_pk {
            tracing::debug!("contact request card names another device; dropped");
            return None;
        }
        Self::applicant_key_package(&parsed.key_package, &card)?;
        let greeting = clean_greeting(&parsed.greeting).and_then(fit_greeting);
        Some((card, parsed.key_package, greeting))
    }

    /// The applicant's KeyPackage, if it parses, validates, and its leaf
    /// credential names exactly the card's user and device.
    fn applicant_key_package(
        kp_tls: &[u8],
        card: &crate::card::VerifiedIdentityCard,
    ) -> Option<openmls::prelude::KeyPackage> {
        let kp_in = KeyPackageIn::tls_deserialize(&mut &kp_tls[..]).ok()?;
        let key_package = kp_in
            .validate(ocn_core::mls::MlsProvider::new().crypto(), MlsVersion::default())
            .ok()?;
        let identity = key_package.leaf_node().credential().serialized_content();
        (identity == OcnSigner::credential_identity(&card.user_id, &card.device_public_key))
            .then_some(key_package)
    }

    /// Every invite request the user can see (spec 2026-11-29 §6): pending
    /// ones first, newest first; declined ones after them.
    pub fn list_invite_requests(&self) -> Result<Vec<ChatInviteRequestRow>, ChatError> {
        Ok(self.store().chat_list_invite_requests()?)
    }

    /// Join the group of a pending request (spec 2026-11-29 §5): the
    /// stored Welcome goes through the same MLS dispatch the receive path
    /// uses, so the join does exactly what an automatic one did — row,
    /// profile push, the "invite accepted" notice (ChatPayload tag 7). A
    /// failure leaves the request
    /// pending for another try. For a CONTACT-kind row (an application,
    /// §7.5) the group is created here and the Welcome is queued for the
    /// applicant; a card that ran out while it waited answers
    /// `CardExpired` with the row kept pending.
    pub fn accept_invite(&mut self, sender_device_pk: [u8; 32]) -> Result<Vec<ChatEvent>, ChatError> {
        let row = Self::require_pending(self.store().chat_get_invite_request(sender_device_pk)?)?;
        match row.kind {
            CHAT_REQUEST_KIND_WELCOME => {}
            CHAT_REQUEST_KIND_CONTACT => return self.accept_contact_request(row),
            _ => return Err(ChatError::Malformed),
        }
        let envelope = MessageEnvelope::decode(row.envelope.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        let events = self.apply_envelope(&envelope, &sender_device_pk)?;
        if !matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]) {
            return Err(ChatError::Malformed);
        }
        self.store().chat_set_invite_request_status(
            sender_device_pk,
            CHAT_INVITE_ACCEPTED,
            self.now(),
        )?;
        Ok(events)
    }

    /// Say yes to an application (spec 2026-11-29 §7.5). Our own
    /// application to them, if any, goes first — both said yes at once
    /// (D6) and one group must survive. The stored card is verified
    /// again: it may have run out while the request waited, and then the
    /// request stays pending with `CardExpired`. The Welcome is sealed to
    /// the KeyPackage the application carried and queued for the service
    /// to send on the applicant's invite route; nothing is recorded as a
    /// used card (the package never was one).
    fn accept_contact_request(&mut self, row: ChatInviteRequestRow) -> Result<Vec<ChatEvent>, ChatError> {
        let now = self.now();
        let envelope = MessageEnvelope::decode(row.envelope.as_slice()).map_err(|_| ChatError::Malformed)?;
        let body = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        let card = verify_card(&body.sender_card, now)?;
        if card.device_public_key != row.sender_device_pk {
            return Err(ChatError::Malformed);
        }
        Self::applicant_key_package(&row.key_package, &card).ok_or(ChatError::Malformed)?;
        if self.store().chat_get_contact_request(row.sender_device_pk)?.is_some() {
            // The row goes, the KeyPackage stays: when they accepted our
            // application too, their Welcome is sealed to that very package
            // and the §7.6 tie-break needs it to open. A withdrawal (§7.7)
            // discards; this is not one.
            self.forget_contact_request(row.sender_device_pk)?;
        }
        // Fresh ids from the same RNG the shell uses for a scanned card.
        let mut group_id = [0u8; 32];
        let mut route_key = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut group_id);
        rand::rngs::OsRng.fill_bytes(&mut route_key);
        self.store().chat_remove_deleted_contact(card.user_id)?;
        // Their other chats leave the list once this invite stands; their
        // history stays (the withdrawn ★3 ruling, 2026-11-30). An
        // unanswered invite of ours to them goes with its row instead of
        // being hidden: hidden alone it kept resending for up to 72h.
        let mut replaced = Vec::new();
        for group in self.other_dms_of(card.user_id) {
            if self.store().chat_get_conversation(group)?.is_some_and(|row| row.pending_peer) {
                self.store().chat_discard_pending_invite(group)?;
            } else {
                replaced.push(group);
            }
        }
        let (welcome, _targets) =
            self.invite_card_holder(group_id, route_key, &card, &row.key_package, false, replaced, now)?;
        self.pending_envelopes.push(welcome);
        self.store().chat_set_invite_request_status(row.sender_device_pk, CHAT_INVITE_ACCEPTED, now)?;
        Ok(vec![ChatEvent::ContactInvited { group_id, peer_user_id: card.user_id }])
    }

    /// Withdraw an application (spec 2026-11-29 §7.7): the row goes, and
    /// its KeyPackage can no longer open a Welcome. The discard is
    /// best-effort — a package already consumed elsewhere (their Welcome
    /// opened it) must not keep the row alive. Only a real withdrawal
    /// (the command, the 72h expiry, `delete_contact`) comes here; the
    /// D6 step inside `accept_contact_request` goes through
    /// `forget_contact_request` and keeps the package (plan ruling).
    /// `NotFound` when no application to that device waits.
    pub fn cancel_contact_request(&mut self, target_device_pk: [u8; 32]) -> Result<(), ChatError> {
        let row = self
            .store()
            .chat_get_contact_request(target_device_pk)?
            .ok_or(ChatError::NotFound)?;
        if let Err(err) = self.mls.discard_key_package(row.key_package_hash) {
            tracing::warn!(
                target = %hex_preview(&target_device_pk),
                error = ?err,
                "the withdrawn KeyPackage was already consumed"
            );
        }
        self.forget_contact_request(target_device_pk)
    }

    /// Drop the row and the resend stamp; the KeyPackage is not touched.
    fn forget_contact_request(&mut self, target_device_pk: [u8; 32]) -> Result<(), ChatError> {
        self.store().chat_delete_contact_request(target_device_pk)?;
        self.request_last_resend.remove(&target_device_pk);
        Ok(())
    }

    /// Applications past their TTL go, with their KeyPackages (spec
    /// 2026-11-29 §7.7): nobody answered for three days. Counted.
    pub fn expire_contact_requests(&mut self, now_ms: u64) -> Result<u64, ChatError> {
        let expired: Vec<[u8; 32]> = self
            .store()
            .chat_list_contact_requests()?
            .into_iter()
            .filter(|row| now_ms.saturating_sub(row.created_at_ms) >= CONTACT_REQUEST_TTL_MS)
            .map(|row| row.target_device_pk)
            .collect();
        for target in &expired {
            if let Err(err) = self.cancel_contact_request(*target) {
                tracing::warn!(error = %err, "an expired application was not cancelled; retried at the next tick");
            }
        }
        Ok(expired.len() as u64)
    }

    /// The applications the automatic tick resends now: inside the TTL,
    /// on the same tiers as invites — `anchor + interval(age at the
    /// anchor)`, the anchor being the last resend or the creation. Stamped
    /// here, before anything goes out.
    pub fn contact_requests_due_for_resend(
        &mut self,
        now_ms: u64,
    ) -> Result<Vec<ChatContactRequestOutRow>, ChatError> {
        self.expire_contact_requests(now_ms)?;
        let mut due = Vec::new();
        for row in self.store().chat_list_contact_requests()? {
            // A card that no longer verifies carries no resend: the
            // application is cancelled here, with its KeyPackage, so a
            // fresh scan of a new card is not refused on a dead row.
            if let Err(err) = verify_card(&row.card_bytes, now_ms) {
                tracing::warn!(
                    target = %hex_preview(&row.target_device_pk),
                    error = %err,
                    "an application whose card ran out was cancelled; scan their card again"
                );
                if let Err(err) = self.cancel_contact_request(row.target_device_pk) {
                    tracing::warn!(error = %err, "the application stayed; retried at the next tick");
                }
                continue;
            }
            let anchor = self
                .request_last_resend
                .get(&row.target_device_pk)
                .copied()
                .unwrap_or(row.created_at_ms);
            let due_at = anchor.saturating_add(
                invite_resend_interval(anchor.saturating_sub(row.created_at_ms)).as_millis() as u64,
            );
            if now_ms >= due_at {
                self.request_last_resend.insert(row.target_device_pk, now_ms);
                due.push(row);
            }
        }
        Ok(due)
    }

    /// A resend's envelope: the stored KeyPackage under the stored card's
    /// ticket, with a fresh `created_at_ms` (a new message id per relay).
    /// Fails when the card no longer verifies. The card's remaining life
    /// at scan time, not its nominal length, must cover the TTL: a card
    /// scanned from an old QR image can run out first, and then
    /// `contact_requests_due_for_resend` cancels the row — this is not
    /// reached with a dead card from the tick.
    pub fn rebuild_contact_request_envelope(
        &mut self,
        row: &ChatContactRequestOutRow,
        now_ms: u64,
    ) -> Result<MessageEnvelope, ChatError> {
        let card = verify_card(&row.card_bytes, now_ms)?;
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: card.invite_route_id.to_vec(),
            sender_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            sender_device_id: self.identity.device.public_key().to_vec(),
            epoch: 0,
            message_type: MessageType::ContactRequest as i32,
            created_at_ms: now_ms,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: ContactRequestBody {
                key_package: row.key_package.clone(),
                greeting: row.greeting.clone().unwrap_or_default(),
            }
            .encode_to_vec(),
            sender_card: self.identity_card(&[], CardValidity::Short)?.encode(),
        };
        Ok(ocn_core::envelope::build_envelope(
            &self.identity.device,
            &body,
            card.invite_ticket,
        ))
    }

    /// Every listed or hidden DM with `peer`, resolved through the
    /// recorded peer or, on old rows, the group's members.
    fn other_dms_of(&self, peer: [u8; 32]) -> Vec<[u8; 32]> {
        self.store()
            .chat_list_conversations()
            .map(|rows| {
                rows.iter()
                    .filter(|row| row.kind == "dm")
                    .filter(|row| row.peer_user_id == Some(peer) || self.dm_peer_of(row.group_id) == Some(peer))
                    .map(|row| row.group_id)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Say no, silently (spec 2026-11-29 §0.2): nothing goes out, the
    /// sender is remembered so a resend does not ask again. For a
    /// CONTACT-kind application this also stamps the 7-day silence
    /// window (§7.4) and drops the sealed KeyPackage.
    pub fn decline_invite(&mut self, sender_device_pk: [u8; 32]) -> Result<(), ChatError> {
        let row = Self::require_pending(self.store().chat_get_invite_request(sender_device_pk)?)?;
        match row.kind {
            CHAT_REQUEST_KIND_WELCOME => {
                self.store().chat_set_invite_request_status(
                    sender_device_pk,
                    CHAT_INVITE_DECLINED,
                    self.now(),
                )?;
            }
            // An application's KeyPackage goes with the decision (§7.4).
            CHAT_REQUEST_KIND_CONTACT => {
                self.store().chat_decline_invite_request(sender_device_pk, self.now())?;
            }
            _ => return Err(ChatError::Malformed),
        }
        Ok(())
    }

    /// Remove a declined request from the list for good (★2): the next
    /// Welcome — or application, the rule is kind-agnostic — from that
    /// sender asks again like a first one. Anything that is not declined
    /// is refused before anything is touched.
    pub fn delete_invite_request(&mut self, sender_device_pk: [u8; 32]) -> Result<(), ChatError> {
        match self.store().chat_get_invite_request(sender_device_pk)? {
            Some(row) if row.status == CHAT_INVITE_DECLINED => {}
            _ => return Err(ChatError::NotPendingInvite),
        }
        self.store().chat_delete_invite_request(sender_device_pk)?;
        Ok(())
    }

    fn require_pending(row: Option<ChatInviteRequestRow>) -> Result<ChatInviteRequestRow, ChatError> {
        match row {
            Some(row) if row.status == CHAT_INVITE_PENDING => Ok(row),
            _ => Err(ChatError::NotPendingInvite),
        }
    }

    /// The groups among `group_ids` that have an established conversation
    /// row (spec 2026-11-28 §5.1): pending invites are skipped, unknown ids
    /// ignored, each group once, in the order given.
    fn established_targets(&self, group_ids: &[[u8; 32]]) -> Result<Vec<[u8; 32]>, ChatError> {
        let store = self.store();
        let mut targets = Vec::new();
        for group_id in group_ids {
            if targets.contains(group_id) {
                continue;
            }
            if let Some(row) = store.chat_get_conversation(*group_id)? {
                if !row.pending_peer {
                    targets.push(*group_id);
                }
            }
        }
        Ok(targets)
    }

    /// Clear the history of the named established conversations (spec §5.1):
    /// their stored messages and acks — and, on disk, their attachment
    /// files. Purely local: no
    /// envelope, no event. Answers how many conversations were touched and
    /// what went.
    pub fn clear_history(
        &self,
        group_ids: &[[u8; 32]],
    ) -> Result<(u32, ChatClearStats), ChatError> {
        let targets = self.established_targets(group_ids)?;
        self.forget_attachment_files(&targets)?;
        let stats = self.store().chat_clear_history(&targets)?;
        Ok((targets.len() as u32, stats))
    }

    /// Take the named established conversations off the chats list (spec
    /// §3.2): the history goes, the row stays with `hidden` set. The MLS
    /// group, the route and the contact stay; an inbound Chat puts the
    /// conversation back (the Chat arm of `receive_envelope_tracked`).
    /// A group row is never deleted (V1.2 R18): `restore_conversation_row`
    /// would relabel a two-member group "dm" when the next message came.
    /// A group this side is done with — removed, dissolved, left — takes
    /// its dead MLS state and invite row along.
    pub fn delete_conversations(
        &mut self,
        group_ids: &[[u8; 32]],
    ) -> Result<(u32, ChatClearStats), ChatError> {
        let targets = self.established_targets(group_ids)?;
        self.forget_attachment_files(&targets)?;
        let store = self.store();
        let stats = store.chat_clear_history(&targets)?;
        // Two steps, not one transaction (ruling P18): a crash in between
        // leaves a cleared conversation that is still listed.
        let mut flagged = 0u32;
        for group_id in &targets {
            if store.chat_set_hidden(*group_id, true)? {
                flagged += 1;
            }
        }
        let mut done: Vec<[u8; 32]> = Vec::new();
        for group_id in &targets {
            let is_group = matches!(store.chat_get_conversation(*group_id)?, Some(row) if row.kind == "group");
            if !is_group {
                continue;
            }
            let removed = store.chat_removed(*group_id)?.unwrap_or(REMOVED_NO) != REMOVED_NO;
            let active = matches!(
                self.mls.conversation_row(group_id).map_err(ChatError::Mls)?,
                Some(record) if record.status == MlsConversationStatus::Active
            );
            if removed || !active {
                done.push(*group_id);
            }
        }
        for group_id in &done {
            self.mls.forget_group(*group_id).map_err(ChatError::Mls)?;
            self.store().chat_delete_group_invite(*group_id)?;
        }
        Ok((flagged, stats))
    }

    /// The one other member of a two-member group; None for anything
    /// else, and for a group MLS does not know.
    fn dm_peer_of(&self, group_id: [u8; 32]) -> Option<[u8; 32]> {
        let members = self.mls.members(group_id).ok()?;
        let own = self.user_id();
        let mut peers = members.into_iter().map(|member| member.user_id).filter(|user_id| *user_id != own);
        let peer = peers.next()?;
        peers.next().is_none().then_some(peer)
    }

    /// Delete a contact (2026-11-29), by person: every DM with the peer
    /// of `group_id` goes with its history, our pending invites to them,
    /// our application to them, their waiting request and their profile;
    /// a tombstone then drops what they send on the old chats
    /// (`apply_handled`) until a new invite is accepted on either side.
    /// Purely local: the peer is not told and keeps their side. Group
    /// chats with them are untouched. `NotFound` when `group_id` is no
    /// conversation, `NotADm` when it is a group.
    pub fn delete_contact(&mut self, group_id: [u8; 32]) -> Result<ContactDeleted, ChatError> {
        let store = self.store();
        // A row from before peers were recorded answers through MLS.
        let peer_of = |row: &ChatConversationRow| row.peer_user_id.or_else(|| self.dm_peer_of(row.group_id));
        let row = store.chat_get_conversation(group_id)?.ok_or(ChatError::NotFound)?;
        if row.kind != "dm" {
            return Err(ChatError::NotADm);
        }
        let Some(peer) = peer_of(&row) else {
            return Err(ChatError::NotFound);
        };
        let rows: Vec<ChatConversationRow> = store
            .chat_list_conversations()?
            .into_iter()
            .filter(|row| row.kind == "dm" && peer_of(row) == Some(peer))
            .collect();
        let groups: Vec<[u8; 32]> = rows.iter().map(|row| row.group_id).collect();
        self.forget_attachment_files(&groups)?;
        let stats = store.chat_clear_history(&groups)?;
        for row in &rows {
            if row.pending_peer {
                store.chat_discard_pending_invite(row.group_id)?;
            } else {
                store.chat_delete_conversation(row.group_id)?;
            }
        }
        // Their waiting request goes for good rather than declined: a
        // declined row would refuse their next Welcome (★2), and that
        // Welcome is how the link is rebuilt.
        for request in store.chat_list_invite_requests()? {
            if request.status == CHAT_INVITE_PENDING && request.inviter_user_id == peer {
                store.chat_delete_invite_request(request.sender_device_pk)?;
            }
        }
        store.chat_delete_profile(peer)?;
        // Last: a crash above leaves a half-deleted contact, not a contact
        // deleted on paper alone.
        store.chat_add_deleted_contact(peer, self.now())?;
        // Our application to them, if one waits, goes too (spec §7.7).
        // Collected after the last `store` use above, so the mutable
        // calls below do not overlap that borrow.
        let outgoing: Vec<[u8; 32]> = self
            .store()
            .chat_list_contact_requests()?
            .into_iter()
            .filter(|row| row.target_user_id == peer)
            .map(|row| row.target_device_pk)
            .collect();
        for target in outgoing {
            if let Err(err) = self.cancel_contact_request(target) {
                tracing::warn!(error = %err, "an application to the deleted contact stayed; its expiry takes it");
            }
        }
        Ok(ContactDeleted {
            conversations: rows.len() as u32,
            messages: stats.messages,
            bytes: stats.bytes,
        })
    }

    /// Whether the user deleted this contact and no new invite was
    /// accepted since (2026-11-29).
    /// Forget used-card records older than `CARD_MEMORY_MS`; answers how
    /// many went. Runs at start and before every add.
    pub fn purge_used_cards(&self, now_ms: u64) -> Result<u64, ChatError> {
        Ok(self.store().chat_purge_cards_before(now_ms.saturating_sub(CARD_MEMORY_MS))?)
    }

    pub fn is_deleted_contact(&self, user_id: [u8; 32]) -> Result<bool, ChatError> {
        Ok(self.store().chat_is_deleted_contact(user_id)?)
    }

    /// Make sure a group has a conversation row. Two callers: the joiner
    /// of a Welcome, who lists the new conversation from the moment it
    /// joins (M5.1), and the peer who joins after the user removed the
    /// invite (V1.1-A acceptance batch 1, spec §5). An existing row is
    /// left alone. A DM gets the peer's user id as its peer; anything
    /// else gets none. The kind follows the member count: two or fewer
    /// members are a DM, more are a group. Answers whether a row was
    /// written.
    fn restore_conversation_row(&self, group_id: [u8; 32]) -> Result<bool, ChatError> {
        if self.store().chat_get_conversation(group_id)?.is_some() {
            return Ok(false);
        }
        let members = self.mls.members(group_id).map_err(ChatError::Mls)?;
        let own = self.user_id();
        let peers: Vec<[u8; 32]> = members
            .iter()
            .map(|member| member.user_id)
            .filter(|user_id| *user_id != own)
            .collect();
        let peer = match peers.as_slice() {
            [peer] => Some(*peer),
            _ => None,
        };
        let kind = if members.len() <= 2 { "dm" } else { "group" };
        self.store().chat_upsert_conversation(&ChatConversationRow {
            group_id,
            kind: kind.into(),
            // `display_name` is the user's remark only (V1.1-B spec §5.2);
            // the shown name is resolved from the peer's profile.
            display_name: None,
            note: None,
            pending_peer: false,
            created_at_ms: now_ms(),
            peer_user_id: peer,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })?;
        Ok(true)
    }

    /// Collect a sticker (V1.3 spec §3.2): validated as the sticker it
    /// will be sent as, keyed by its digest. `false` means the digest was
    /// already in the library.
    pub fn sticker_add(
        &mut self,
        mime: &str,
        data: &[u8],
        width: u32,
        height: u32,
    ) -> Result<(i64, bool), ChatError> {
        media::check_media(&ChatMedia {
            kind: media_kind::STICKER,
            mime: mime.to_string(),
            data: data.to_vec(),
            width: Some(width),
            height: Some(height),
            duration_ms: None,
        })?;
        let digest = media::sticker_digest(data);
        Ok(self.store().sticker_add(&digest, mime, width, height, data, now_ms())?)
    }

    /// The library, oldest first.
    pub fn sticker_list(&self) -> Result<Vec<ChatStickerMeta>, ChatError> {
        Ok(self.store().sticker_list()?)
    }

    /// A sticker's bytes and mime, for the panel's tiles.
    pub fn sticker_data(&self, sticker_id: i64) -> Result<Option<(Vec<u8>, String)>, ChatError> {
        Ok(self.store().sticker_get(sticker_id)?.map(|row| (row.bytes, row.mime)))
    }

    /// Take a sticker out; false when it was already gone.
    pub fn sticker_remove(&self, sticker_id: i64) -> Result<bool, ChatError> {
        Ok(self.store().sticker_remove(sticker_id)?)
    }

    /// One media message's bytes and mime, for display and "save as". An
    /// attachment row answers its thumb (docs/15 §7.1 `media_data`): the
    /// page's ordinary picture loader shows it, whatever the transfer
    /// state. None on a row that carries neither.
    pub fn media_data(&self, local_seq: u64) -> Result<Option<(Vec<u8>, String)>, ChatError> {
        if let Some(media) = self.store().chat_get_media(local_seq)? {
            return Ok(Some((media.bytes, media.mime)));
        }
        let thumb = self
            .store()
            .chat_get_attachment(local_seq)?
            .and_then(|att| attachment_row_view(&att, self.now()))
            .and_then(|view| view.thumb.map(|thumb| (thumb, view.thumb_mime)));
        Ok(thumb)
    }

    /// The plain file of a READY original picture (docs/15 §7.1
    /// `attachment_data`): what the viewer opens. Any other row — a plain
    /// file, one still transferring, a row with no attachment — is None.
    /// `AttachmentFileGone` when the row says READY and the file is not
    /// on disk.
    pub fn attachment_original(&self, local_seq: u64) -> Result<Option<Vec<u8>>, ChatError> {
        let Some(att) = self.store().chat_get_attachment(local_seq)? else {
            return Ok(None);
        };
        if att.transfer_state != ATTACHMENT_READY {
            return Ok(None);
        }
        let Some(view) = attachment_row_view(&att, self.now()) else {
            return Ok(None);
        };
        if view.kind != crate::attachment::attachment_kind::ORIGINAL {
            return Ok(None);
        }
        let path = self
            .kept_file(&att.file_id)
            .ok_or(ChatError::AttachmentFileGone)?;
        std::fs::read(&path)
            .map(Some)
            .map_err(|_| ChatError::AttachmentFileGone)
    }

    /// Drain auto-ack envelopes queued during receive; the caller submits
    /// them like any other envelope.
    pub fn take_pending_envelopes(&mut self) -> Vec<MessageEnvelope> {
        std::mem::take(&mut self.pending_envelopes)
    }

    /// Put an envelope back at the end of the send queue (a caller that
    /// took the queue to route it by destination puts back what it kept).
    pub fn stash_envelope(&mut self, envelope: MessageEnvelope) {
        self.pending_envelopes.push(envelope);
    }

    /// Mint this identity's QR identity card in the new format (spec
    /// 2026-11-29 §3): no KeyPackage — whoever scans it applies back
    /// with a ContactRequest, and this side seals the Welcome on accept.
    /// The tier is the invite ticket's lifetime, nothing else.
    pub fn identity_card(
        &mut self,
        preferred_relays: &[String],
        validity: CardValidity,
    ) -> Result<crate::card::IdentityCard, ChatError> {
        let nickname = self.card_nickname()?;
        Ok(crate::card::build_identity_card(
            &self.identity,
            &[],
            preferred_relays,
            &nickname,
            validity.ms(),
        ))
    }

    /// The old card format (KeyPackage inside, year-long ticket): what
    /// the old flow's tests still invite with. The desktop no longer
    /// shows it.
    pub fn legacy_identity_card(
        &mut self,
        preferred_relays: &[String],
    ) -> Result<crate::card::IdentityCard, ChatError> {
        // The card carries the current nickname as a signed hint (V1.1-B
        // spec §10): whatever the own profile holds right now.
        let nickname = self.card_nickname()?;
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.identity.root.user_id(), &self.identity.device);
        let prepared = self
            .mls
            .prepare_key_package(&signer, &credential)
            .map_err(ChatError::Mls)?;
        let kp_tls = prepared
            .key_package
            .tls_serialize_detached()
            .map_err(|_| ChatError::Malformed)?;
        Ok(crate::card::build_identity_card(
            &self.identity,
            &kp_tls,
            preferred_relays,
            &nickname,
            CardValidity::Long.ms(),
        ))
    }

    /// The nickname our card signs: the own profile's, or none.
    fn card_nickname(&self) -> Result<String, ChatError> {
        Ok(self
            .own_profile_row()?
            .map(|row| row.nickname)
            .unwrap_or_default())
    }

    /// Self-signed capability ticket on an arbitrary route (spec M5.2
    /// Mint a capability ticket for a route OWNED by this identity
    /// (`route_id == route_id_from_issuer_and_salt(root_pk, route_salt)`).
    pub fn route_ticket(
        &self,
        route_id: [u8; 32],
        route_salt: [u8; 32],
        now_ms: u64,
        permissions: &[&str],
    ) -> GroupAdmissionTicket {
        ocn_core::ticket::issue_ticket(
            &self.identity.root,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: route_id.to_vec(),
                member_user_id: self.identity.root.user_id().to_vec(),
                member_device_id: self.identity.device.public_key().to_vec(),
                member_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
                member_device_public_key: self.identity.device.public_key().to_vec(),
                role: GroupRole::Member as i32,
                valid_from_ms: now_ms
                    .saturating_sub(ocn_core::ticket::MEMBER_TICKET_VALID_FROM_SKEW_MS),
                expires_at_ms: now_ms + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS,
                epoch_min: 0,
                epoch_max: u64::MAX,
                permissions: permissions.iter().map(|s| s.to_string()).collect(),
                route_salt: route_salt.to_vec(),
                ..Default::default()
            },
        )
    }

    /// Capability ticket on OUR invite route: A (subscriber) wants
    /// subscribe+sync+submit; bound cryptographically via `invite_route_salt`.
    pub fn invite_route_ticket(&self, now_ms: u64, permissions: &[&str]) -> GroupAdmissionTicket {
        self.route_ticket(
            self.identity.invite_route_id,
            self.identity.invite_route_salt,
            now_ms,
            permissions,
        )
    }

    /// Rebuild the welcome envelope for a pending invite (spec M5.2 §2.5)
    /// using the invitee's stored `invite_submit` ticket.
    pub fn rebuild_welcome_envelope(
        &self,
        row: &ChatPendingInviteRow,
        now_ms: u64,
    ) -> Result<MessageEnvelope, ChatError> {
        let ticket = GroupAdmissionTicket::decode(row.invite_ticket.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: row.invite_route_id.to_vec(),
            sender_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            sender_device_id: self.identity.device.public_key().to_vec(),
            epoch: self.mls.epoch(row.group_id).unwrap_or(0),
            message_type: MessageType::MlsWelcome as i32,
            created_at_ms: now_ms,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: row.mls_payload.clone(),
            sender_card: row.sender_card.clone(),
        };
        Ok(ocn_core::envelope::build_envelope(&self.identity.device, &body, ticket))
    }

    /// Scan a card (spec 2026-11-29 §7.1). An old-format card (KeyPackage
    /// inside) is invited as before; a new-format card gets an application
    /// back instead — the holder creates the group on accept. Every check
    /// runs before anything is written, so a refusal leaves no row.
    pub fn add_contact_from_qr(
        &mut self,
        card_bytes: &[u8],
        now_ms: u64,
        group_id: [u8; 32],
        group_route_key: [u8; 32],
    ) -> Result<(AppliedContact, MessageEnvelope, PeerTarget), ChatError> {
        self.add_contact_from_card(card_bytes, now_ms, group_id, group_route_key, None)
    }

    /// `add_contact_from_qr` with the greeting the applicant attached
    /// (2026-12-01). It rides a ContactRequest only: a card that invites
    /// directly (no KeyPackage of the holder's to answer) has nowhere to
    /// carry it, and the words are dropped. Over `GREETING_MAX_BYTES`
    /// (after trimming) is `GreetingTooLong`, refused before any row.
    pub fn add_contact_from_card(
        &mut self,
        card_bytes: &[u8],
        now_ms: u64,
        group_id: [u8; 32],
        group_route_key: [u8; 32],
        greeting: Option<&str>,
    ) -> Result<(AppliedContact, MessageEnvelope, PeerTarget), ChatError> {
        let greeting = greeting.and_then(clean_greeting);
        if greeting.as_ref().is_some_and(|g| g.len() > GREETING_MAX_BYTES) {
            return Err(ChatError::GreetingTooLong);
        }
        let verified = verify_card(card_bytes, now_ms)?;
        // One conversation per contact (acceptance 2026-11-29): the gate
        // runs before anything exists, so a refusal leaves no row.
        if verified.user_id == self.user_id() {
            return Err(ChatError::CannotAddSelf);
        }
        let replaced = self.contact_gate(verified.user_id, now_ms)?;
        if verified.key_package.is_empty() {
            return self.apply_contact_from_card(card_bytes, &verified, now_ms, greeting);
        }
        // A card is single-use on the holder's side (its KeyPackage goes
        // into the Welcome they join with): one whose invite they already
        // accepted is refused here, or their answer would be NotActive
        // (2026-11-29). Records age out first so the table stays small.
        let kp_hash: [u8; 32] = Sha256::digest(&verified.key_package).into();
        self.purge_used_cards(now_ms)?;
        if self.store().chat_card_spent(kp_hash)? {
            let spent_on = self
                .store()
                .chat_used_card_group(kp_hash)?
                .unwrap_or(group_id);
            return Err(ChatError::CardUsed { group_id: spent_on });
        }
        // A deleted contact comes back with a fresh invite (2026-11-29).
        self.store().chat_remove_deleted_contact(verified.user_id)?;
        let (welcome, targets) =
            self.invite_card_holder(group_id, group_route_key, &verified, &verified.key_package, true, replaced, now_ms)?;
        Ok((AppliedContact::Invited { group_id }, welcome, targets))
    }

    /// Apply to the holder of a new-format card (spec 2026-11-29 §7.1):
    /// a fresh KeyPackage rides a ContactRequest on the holder's invite
    /// route, under the card's wildcard ticket; they seal the Welcome to
    /// it on accept. The old chats the gate named are hidden on accept,
    /// not here — until then nothing about the contact has changed.
    /// `greeting` is already clean and within the cap.
    fn apply_contact_from_card(
        &mut self,
        card_bytes: &[u8],
        card: &crate::card::VerifiedIdentityCard,
        now_ms: u64,
        greeting: Option<String>,
    ) -> Result<(AppliedContact, MessageEnvelope, PeerTarget), ChatError> {
        let target_device_pk = card.device_public_key;
        // One pending application per device: a second scan of the card
        // changes nothing while the first waits — "waits" meaning the
        // stored card still verifies, so a resend can carry it. One whose
        // card ran out (scanned from an old QR image, less life left than
        // the TTL) gives way to the new application here. The check is
        // keyed on the device, so the same person's second device can
        // carry a second application.
        if let Some(existing) = self.store().chat_get_contact_request(target_device_pk)? {
            if verify_card(&existing.card_bytes, now_ms).is_ok() {
                return Err(ChatError::RequestAlreadyPending { target_user_id: card.user_id });
            }
            self.cancel_contact_request(target_device_pk)?;
        }
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.identity.root.user_id(), &self.identity.device);
        let prepared = self
            .mls
            .prepare_key_package(&signer, &credential)
            .map_err(ChatError::Mls)?;
        let key_package = prepared
            .key_package
            .tls_serialize_detached()
            .map_err(|_| ChatError::Malformed)?;
        // Our card rides the body (spec §4): the holder sees who is asking.
        let sender_card = self.identity_card(&[], CardValidity::Short)?.encode();
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: card.invite_route_id.to_vec(),
            sender_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            sender_device_id: self.identity.device.public_key().to_vec(),
            epoch: 0,
            message_type: MessageType::ContactRequest as i32,
            created_at_ms: now_ms,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: ContactRequestBody {
                key_package: key_package.clone(),
                greeting: greeting.clone().unwrap_or_default(),
            }
            .encode_to_vec(),
            sender_card,
        };
        let request = ocn_core::envelope::build_envelope(
            &self.identity.device,
            &body,
            card.invite_ticket.clone(),
        );
        // Cleared only once the application actually stands: above this
        // line any failure must leave the deletion tombstone in place.
        self.store().chat_remove_deleted_contact(card.user_id)?;
        self.store().chat_put_contact_request(&ChatContactRequestOutRow {
            target_device_pk,
            target_user_id: card.user_id,
            nickname: card.nickname.clone().filter(|n| !n.is_empty()),
            card_bytes: card_bytes.to_vec(),
            key_package,
            key_package_hash: prepared.hash,
            created_at_ms: now_ms,
            greeting,
        })?;
        Ok((
            AppliedContact::Requested { target_user_id: card.user_id, target_device_pk },
            request,
            PeerTarget(card.preferred_relays.clone()),
        ))
    }

    /// Create the DM group and seal a Welcome to a scanned card's
    /// KeyPackage (the old flow; also what accepting an application does,
    /// spec §7.5). `record_card` writes the used-card record — true for a
    /// scanned card, false for an application's KeyPackage, which is
    /// never on a card.
    #[allow(clippy::too_many_arguments)]
    fn invite_card_holder(
        &mut self,
        group_id: [u8; 32],
        group_route_key: [u8; 32],
        card: &crate::card::VerifiedIdentityCard,
        key_package_tls: &[u8],
        record_card: bool,
        replaced: Vec<[u8; 32]>,
        now_ms: u64,
    ) -> Result<(MessageEnvelope, PeerTarget), ChatError> {
        let route_ids = ocn_core::route::derive_route(
            &group_id,
            &group_route_key,
            &self.identity.root.public_key(),
        );
        let route_id = route_ids.route_id;
        let route_salt = route_ids.route_salt;
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.identity.root.user_id(), &self.identity.device);
        self.mls
            .create_group(&signer, &credential, group_id, route_id, group_route_key)
            .map_err(ChatError::Mls)?;
        // Both admission tickets are minted by our root: in the face-to-face
        // QR flow the scanner is the founding admin of the fresh group.
        let invitee_ticket = member_ticket(
            &self.identity.root,
            route_id,
            route_salt,
            &card.user_id,
            &card.device_public_key,
            &crate::identity::peer_id_bytes(&card.device_public_key),
            0,
            u64::MAX,
            now_ms,
        );
        // KeyPackage TLS bytes from the card -> validated KeyPackage: the
        // card signature already covers the bytes, but validation is free
        // defense-in-depth (leaf signature, lifetime, version).
        let kp_in = KeyPackageIn::tls_deserialize(&mut &key_package_tls[..])
            .map_err(|_| ChatError::Malformed)?;
        let key_package = kp_in
            .validate(ocn_core::mls::MlsProvider::new().crypto(), MlsVersion::default())
            .map_err(|_| ChatError::Malformed)?;
        let pack = self
            .mls
            .invite(&signer, group_id, &key_package, &invitee_ticket)
            .map_err(ChatError::Mls)?;
        let own_ticket = member_ticket(
            &self.identity.root,
            route_id,
            route_salt,
            &self.identity.root.user_id(),
            &self.identity.device.public_key(),
            &crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            0,
            u64::MAX,
            now_ms,
        );
        // invite() caches the invitee's ticket; the inviter must send with
        // its own (relay submit gates bind member_peer_id to the sender).
        self.mls
            .set_route_ticket(group_id, own_ticket.clone())
            .map_err(ChatError::Mls)?;
        self.clear_ticket_refused(group_id)?;
        // The invitee shows who is asking before joining (spec 2026-11-29
        // §3): our card rides the body, which build_envelope signs whole.
        // Our card on the Welcome is the new format (spec 2026-11-29
        // §7.1): no KeyPackage is generated for it. Stored on the
        // pending-invite row so a resend reuses it (ruling P1).
        let sender_card = self
            .identity_card(&[], CardValidity::Short)?
            .encode();
        // Welcome rides the INVITE route from the scanned card using the
        // holder-signed wildcard `invite_submit` ticket embedded in the card.
        let invite_route = card.invite_route_id;
        let invite_ticket = card.invite_ticket.clone();
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: invite_route.to_vec(),
            sender_peer_id: crate::identity::peer_id_bytes(&self.identity.device.public_key()),
            sender_device_id: self.identity.device.public_key().to_vec(),
            epoch: self.mls.epoch(group_id).map_err(ChatError::Mls)?,
            message_type: MessageType::MlsWelcome as i32,
            created_at_ms: now_ms,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: pack.clone(),
            sender_card: sender_card.clone(),
        };
        let welcome = ocn_core::envelope::build_envelope(
            &self.identity.device,
            &body,
            invite_ticket.clone(),
        );
        self.store().chat_upsert_pending_invite(&ChatPendingInviteRow {
            group_id,
            invite_route_id: invite_route,
            peer_user_id: card.user_id,
            mls_payload: pack,
            invite_ticket: invite_ticket.encode_to_vec(),
            created_at_ms: now_ms,
            sender_card,
        })?;
        if record_card {
            let kp_hash: [u8; 32] = Sha256::digest(key_package_tls).into();
            self.store().chat_record_card(kp_hash, group_id, now_ms)?;
        }
        self.store().chat_upsert_conversation(&ChatConversationRow {
            group_id,
            kind: "dm".into(),
            display_name: None,
            note: None,
            pending_peer: true,
            created_at_ms: now_ms,
            peer_user_id: Some(card.user_id),
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })?;
        // The chats the new invite replaces leave the list: their history
        // stays, and a message on one brings it back like any hidden chat.
        for old in replaced {
            if let Err(err) = self.store().chat_set_hidden(old, true) {
                tracing::warn!(
                    group_id = %hex_preview(&old),
                    error = %err,
                    "an expired chat stayed on the list"
                );
            }
        }
        // The card's signed nickname is a hint for the pending list
        // (V1.1-B spec §10.3): adopted only when nothing is known about
        // this user yet. Every session-synced profile (stamp >= 1) outranks it.
        if let Some(nickname) = &card.nickname {
            self.store()
                .chat_put_profile_if_absent(&ChatProfileRow {
                    user_id: card.user_id,
                    nickname: nickname.clone(),
                    avatar: None,
                    avatar_mime: None,
                    updated_at_ms: 0,
                    received_at_ms: now_ms,
                })?;
        }
        Ok((welcome, PeerTarget(card.preferred_relays.clone())))
    }

    /// The one-conversation-per-contact gate of `add_contact_from_qr`
    /// (2026-11-29), before anything is written. A standing DM answers
    /// `AlreadyContact` (and goes back on the list if it was hidden); an
    /// invite inside its TTL answers `InviteAlreadyPending`; an invite past
    /// its TTL is discarded here. DMs whose ticket ran out (V1.1-C: cards
    /// are exchanged again) are answered with their ids — the caller hides
    /// them once the new invite stands.
    fn contact_gate(&self, peer: [u8; 32], now_ms: u64) -> Result<Vec<[u8; 32]>, ChatError> {
        let rows: Vec<ChatConversationRow> = self
            .store()
            .chat_list_conversations()?
            .into_iter()
            .filter(|row| row.kind == "dm" && row.peer_user_id == Some(peer))
            .collect();
        if let Some(row) = rows
            .iter()
            .find(|row| !row.pending_peer && !self.ticket_expired(row.group_id, now_ms))
        {
            if row.hidden {
                self.store().chat_set_hidden(row.group_id, false)?;
            }
            return Err(ChatError::AlreadyContact { group_id: row.group_id });
        }
        // An invite's age is its pending-invite row's (what the resend
        // tick and the TTL line read), not the conversation row's.
        let invites = self.store().chat_list_pending_invites()?;
        let mut expired = Vec::new();
        for row in &rows {
            if row.pending_peer {
                let created_at_ms = invites
                    .iter()
                    .find(|invite| invite.group_id == row.group_id)
                    .map(|invite| invite.created_at_ms)
                    .unwrap_or(row.created_at_ms);
                if now_ms.saturating_sub(created_at_ms) >= INVITE_TTL_MS {
                    self.store().chat_discard_pending_invite(row.group_id)?;
                } else {
                    return Err(ChatError::InviteAlreadyPending { group_id: row.group_id });
                }
            } else {
                expired.push(row.group_id);
            }
        }
        Ok(expired)
    }

    /// One conversation per contact, for stores that predate the gate
    /// (2026-11-29): at open, each contact's listed DMs collapse to one.
    /// The keeper is the newest standing chat (a ticket inside its
    /// validity — what the gate answers to a repeat add); with none, the
    /// newest of the rest, so a newer invite replaces an expired chat
    /// (V1.1-C) and an older one gives way to the chat the peer answered.
    /// An invite past its TTL is never the keeper: it goes as the gate
    /// would send it. The other chats go off the list, the other invites go
    /// with their rows. Answers how many rows changed.
    fn dedupe_dms(&mut self) -> Result<u32, ChatError> {
        let now_ms = now_ms();
        let invites = self.store().chat_list_pending_invites()?;
        let invite_age = |row: &ChatConversationRow| {
            let created_at_ms = invites
                .iter()
                .find(|invite| invite.group_id == row.group_id)
                .map(|invite| invite.created_at_ms)
                .unwrap_or(row.created_at_ms);
            now_ms.saturating_sub(created_at_ms) >= INVITE_TTL_MS
        };
        let mut by_peer: BTreeMap<[u8; 32], Vec<ChatConversationRow>> = BTreeMap::new();
        for row in self.store().chat_list_conversations()? {
            if row.kind == "dm" && !row.hidden {
                if let Some(peer) = row.peer_user_id {
                    by_peer.entry(peer).or_default().push(row);
                }
            }
        }
        let newest = |rows: Vec<&ChatConversationRow>| {
            rows.into_iter()
                .max_by_key(|row| (row.created_at_ms, row.group_id))
                .map(|row| row.group_id)
        };
        let mut changed = 0u32;
        for rows in by_peer.into_values() {
            if rows.len() < 2 {
                continue;
            }
            let candidates: Vec<&ChatConversationRow> = rows
                .iter()
                .filter(|row| !(row.pending_peer && invite_age(row)))
                .collect();
            let standing: Vec<&ChatConversationRow> = candidates
                .iter()
                .copied()
                .filter(|row| !row.pending_peer && !self.ticket_expired(row.group_id, now_ms))
                .collect();
            let keep = if !standing.is_empty() {
                newest(standing)
            } else {
                newest(candidates)
            }
            .expect("two rows name one to keep");
            for row in &rows {
                if row.group_id == keep {
                    continue;
                }
                if row.pending_peer {
                    self.store().chat_discard_pending_invite(row.group_id)?;
                } else {
                    self.store().chat_set_hidden(row.group_id, true)?;
                }
                changed += 1;
            }
        }
        Ok(changed)
    }

    /// The moment a DM with `peer` becomes the one (2026-11-29, final
    /// review): this contact's other DMs go off the list, and an invite
    /// of ours to them still waiting goes with its row — it would keep
    /// resending a second conversation. A failed write is logged by the
    /// caller: the chat stands.
    fn supersede_other_dms(&self, group_id: [u8; 32]) -> Result<(), ChatError> {
        let peer = self
            .store()
            .chat_get_conversation(group_id)?
            .filter(|row| row.kind == "dm")
            .and_then(|row| row.peer_user_id);
        let Some(peer) = peer else {
            return Ok(());
        };
        for row in self.store().chat_list_conversations()? {
            if row.kind == "dm" && row.peer_user_id == Some(peer) && row.group_id != group_id {
                if row.pending_peer {
                    self.store().chat_discard_pending_invite(row.group_id)?;
                } else if !row.hidden {
                    self.store().chat_set_hidden(row.group_id, true)?;
                }
            }
        }
        Ok(())
    }

    /// Scan a group invite QR: open the card, external-join via the exported
    /// GroupInfo, and return the commit envelope the caller must broadcast to
    /// the existing members plus the joined group id.
    pub fn join_group_from_qr(
        &mut self,
        card_bytes: &[u8],
    ) -> Result<(MessageEnvelope, [u8; 32]), ChatError> {
        let (group_info, ticket) = crate::card::open_group_invite_card(card_bytes)?;
        let signer = OcnSigner::new(&self.identity.device);
        let credential = OcnSigner::credential(&self.identity.root.user_id(), &self.identity.device);
        let envelope = self
            .mls
            .external_join(&signer, &credential, &group_info, &ticket)
            .map_err(ChatError::Mls)?;
        // external_join returns only the envelope; recover the group id from
        // the freshly landed conversation row via the route the ticket set.
        let body = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())
            .map_err(|_| ChatError::Malformed)?;
        let route: [u8; 32] = body
            .route_id
            .as_slice()
            .try_into()
            .map_err(|_| ChatError::Malformed)?;
        let group_id: [u8; 32] = self
            .store()
            .mls_list_conversations()?
            .into_iter()
            .find(|r| r.route_id.as_slice() == route.as_slice())
            .and_then(|r| r.group_id.try_into().ok())
            .ok_or(ChatError::Malformed)?;
        self.store().chat_upsert_conversation(&ChatConversationRow {
            group_id,
            kind: "group".into(),
            display_name: None,
            note: None,
            pending_peer: false,
            created_at_ms: now_ms(),
            peer_user_id: None,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        })?;
        Ok((envelope, group_id))
    }

    /// Call after a sync against `relay_id`: every listed route whose cursor
    /// carries a gap becomes a GapDetected event (spec Ruling 7) for the
    /// conversation owning that route. Routes without a cursor, without a
    /// gap, or not backed by a local conversation report nothing.
    pub fn gap_events(
        &self,
        relay_id: &[u8; 32],
        routes: &[[u8; 32]],
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let mut group_of_route = std::collections::HashMap::new();
        for record in self.mls.store().mls_list_conversations()? {
            if let Ok(route) = <[u8; 32]>::try_from(record.route_id.as_slice()) {
                group_of_route.insert(route, record.group_id);
            }
        }
        let mut events = Vec::new();
        for route in routes {
            let Some(cursor) = self.store().get_cursor(relay_id, route)? else {
                continue;
            };
            if !cursor.cache_gap {
                continue;
            }
            let (Some(group_bytes), Some(through_sequence)) = (
                group_of_route.get(route).cloned(),
                cursor.gap_through_sequence,
            ) else {
                continue;
            };
            let Ok(group_id) = <[u8; 32]>::try_from(group_bytes.as_slice()) else {
                continue;
            };
            events.push(ChatEvent::GapDetected { group_id, through_sequence });
        }
        Ok(events)
    }

    /// Route owning a conversation (spec M5.3 R9): the route resolve_gap
    /// syncs. Unknown group or non-32-byte route id reports UnknownGroup.
    pub fn route_of_group(&self, group_id: [u8; 32]) -> Result<[u8; 32], ChatError> {
        self.store()
            .mls_list_conversations()?
            .into_iter()
            .find(|r| r.group_id.as_slice() == group_id.as_slice())
            .and_then(|r| r.route_id.as_slice().try_into().ok())
            .ok_or(ChatError::Mls(ServiceError::UnknownGroup))
    }

    /// The ticket of a route being retired (R4), for the desktop's sync
    /// round: one pull unit reads it when the unit runs.
    pub fn retiring_route_ticket(
        &self,
        group_id: [u8; 32],
    ) -> Result<GroupAdmissionTicket, ChatError> {
        self.mls.old_route_ticket(group_id).map_err(ChatError::Mls)
    }

    /// Merged send/receive timeline for one conversation (spec R6), every
    /// row: both directions live in chat_outbound; inbound rows carry a
    /// sender_device_pk, outbound rows have NULL.
    pub fn timeline(&self, group_id: [u8; 32]) -> Result<Vec<TimelineItem>, ChatError> {
        self.timeline_window(group_id, ChatRowWindow::all())
    }

    /// One page of the timeline (ten-thousand-record conversations,
    /// 2026-12-06): the newest `limit` rows older than `before_seq`,
    /// oldest first. The page is what the panel opens on; the rows before
    /// its first one are the next page.
    pub fn timeline_page(&self, group_id: [u8; 32], before_seq: Option<u64>, limit: u32) -> Result<Vec<TimelineItem>, ChatError> {
        self.timeline_window(group_id, ChatRowWindow::page(before_seq, limit))
    }

    /// The conversation's last row, or None for one without history: what
    /// the list previews, read without the rows before it.
    pub fn timeline_last(&self, group_id: [u8; 32]) -> Result<Option<TimelineItem>, ChatError> {
        Ok(self.timeline_page(group_id, None, 1)?.into_iter().next())
    }

    /// The rows of one window of a conversation, as timeline items. The
    /// senders' names and avatar stamps are read once per sender inside
    /// the window: a page costs a handful of lookups, not one per row.
    fn timeline_window(&self, group_id: [u8; 32], window: ChatRowWindow) -> Result<Vec<TimelineItem>, ChatError> {
        let store = self.store();
        let rows = store.chat_list_outbound_light(group_id, window)?;
        let peer = store
            .chat_get_conversation(group_id)?
            .filter(|row| row.kind == "dm")
            .and_then(|row| row.peer_user_id);
        // The facts read beside the rows cover the window's rows alone.
        let facts = rows.first().map(|row| window.from_row(row.local_seq)).unwrap_or(window);
        let senders: HashMap<u64, [u8; 32]> = store.chat_sender_user_ids(group_id, facts)?.into_iter().collect();
        let media: HashMap<u64, MediaMeta> = store
            .chat_list_media_meta(group_id, facts)?
            .into_iter()
            .map(|meta| (meta.local_seq, meta.into()))
            .collect();
        let attachments: HashMap<u64, AttachmentView> = store
            .chat_list_attachment_meta(group_id, facts)?
            .into_iter()
            .filter_map(|row| attachment_view(&row, self.now()).map(|view| (row.local_seq, view)))
            .collect();
        let own = self.user_id();
        let mut named: HashMap<[u8; 32], (String, Option<u64>)> = HashMap::new();
        rows.into_iter()
            .map(|r| {
                // Per-row ack count via the existing store accessor
                // (M5.3 §8 acceptance: the timeline shows ack counts).
                let count = store.chat_count_acks(r.message_id)?;
                let inbound = r.sender_device_pk.is_some();
                let sender = match senders.get(&r.local_seq) {
                    Some(sender) => Some(*sender),
                    // A row the column predates: the peer on a DM, the
                    // own id on anything we sent.
                    None => if inbound { peer } else { Some(own) },
                };
                let (name, stamp) = match sender {
                    Some(sender) => match named.get(&sender) {
                        Some(found) => found.clone(),
                        None => {
                            let found = (self.user_display(&sender)?, self.user_avatar_stamp(&sender)?);
                            named.insert(sender, found.clone());
                            found
                        }
                    },
                    None => (String::new(), None),
                };
                let sender_name = sender.map(|_| name);
                let sender_avatar_updated_at_ms = stamp;
                let item = TimelineItem {
                    local_seq: r.local_seq,
                    kind: r.kind,
                    body: r.body.clone(),
                    inbound,
                    state: r.state,
                    acks: u32::try_from(count).unwrap_or(u32::MAX),
                    created_at_ms: r.created_at_ms,
                    sender_user_id: sender,
                    sender_name,
                    sender_avatar_updated_at_ms,
                    group_invite: (r.kind == CHAT_ROW_KIND_GROUP_INVITE)
                        .then(|| self.invite_view(&r.body))
                        .flatten(),
                    system: (r.kind == CHAT_ROW_KIND_SYSTEM).then(|| self.system_view(&r.body)).flatten(),
                    media: media.get(&r.local_seq).cloned(),
                    attachment: attachments.get(&r.local_seq).cloned(),
                };
                Ok(item)
            })
            .collect()
    }

    /// A kind 2 row decoded, with the invite's live status; None when
    /// the body does not decode or the invite row is gone.
    fn invite_view(&self, body: &[u8]) -> Option<GroupInviteView> {
        let row = GroupInviteRowBody::decode(body).ok()?;
        let target_group_id = <[u8; 32]>::try_from(row.target_group_id.as_slice()).ok()?;
        let invite = self.store().chat_get_group_invite(target_group_id).ok().flatten()?;
        let inviter_name = self.user_display(&invite.inviter_user_id).ok()?;
        Some(GroupInviteView {
            target_group_id,
            group_name: row.group_name,
            inviter_name,
            status: invite.status,
        })
    }

    /// A kind 3 row decoded; None when the body does not decode.
    fn system_view(&self, body: &[u8]) -> Option<SystemView> {
        let row = SystemRowBody::decode(body).ok()?;
        let actor_user_id = <[u8; 32]>::try_from(row.actor_user_id.as_slice()).ok()?;
        Some(SystemView {
            event: row.event,
            actor_name: self.user_display(&actor_user_id).ok()?,
            actor_user_id,
            from_name: row.from_name,
            new_name: row.new_name.unwrap_or_default(),
        })
    }

    /// The session security fingerprint (desktop UI round, 2026-11-27):
    /// what two people compare over another channel. It moves when
    /// someone joins or a device key is replaced, not with the epochs.
    /// A group this service does not hold is `UnknownGroup`.
    pub fn session_fingerprint(&self, group_id: [u8; 32]) -> Result<[u8; 32], ChatError> {
        Ok(session_fingerprint_of(
            &self.mls.members(group_id).map_err(ChatError::Mls)?,
        ))
    }
}

/// Domain separator of the session fingerprint (desktop UI round,
/// 2026-11-27): identities and message ids use the same hash function,
/// and none may collide with this.
const SESSION_FINGERPRINT_DOMAIN: &[u8] = b"OCN-SESSION-FP-V1";

/// One digest of who is in a conversation: every member's user id and
/// device key, sorted so each side derives the same bytes from the same
/// roster whatever order the group stores it in. Leaf positions are left
/// out on purpose: a ratchet step moves them, and must not change what
/// two people compare.
pub fn session_fingerprint_of(members: &[ocn_core::mls::OcnMember]) -> [u8; 32] {
    let mut pairs: Vec<[u8; 64]> = members
        .iter()
        .map(|m| {
            let mut pair = [0u8; 64];
            pair[..32].copy_from_slice(&m.user_id);
            pair[32..].copy_from_slice(&m.device_public_key);
            pair
        })
        .collect();
    pairs.sort_unstable();
    pairs.dedup();
    let mut hash = Sha256::new();
    hash.update(SESSION_FINGERPRINT_DOMAIN);
    for pair in &pairs {
        hash.update(pair);
    }
    hash.finalize().into()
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

/// One attachment on the timeline (docs/15 §7.2): what the file card
/// shows, the thumb bytes included, so a page reads each row once.
#[derive(Clone, PartialEq, Eq)]
pub struct AttachmentView {
    pub name: String,
    pub mime: String,
    pub plain_size: u64,
    /// `attachment_kind::FILE` or `attachment_kind::ORIGINAL`.
    pub kind: u32,
    /// `ATTACHMENT_UPLOADING` … `ATTACHMENT_FAILED`, as `ocn_client::store` numbers them.
    pub state: i32,
    pub transferred_bytes: u64,
    /// 0 while nothing has failed.
    pub fail_code: i32,
    pub expires_at_ms: u64,
    /// Computed against the clock at read time, never stored.
    pub expired: bool,
    pub thumb: Option<Vec<u8>>,
    /// Empty when there is no thumb (as `AttachmentMeta` keeps it).
    pub thumb_mime: String,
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
            .finish()
    }
}

/// An attachment row as the timeline shows it. None when the stored meta
/// does not decode: the row then reads as an empty bubble.
fn attachment_view(row: &ChatAttachmentMeta, now: u64) -> Option<AttachmentView> {
    let meta = AttachmentMeta::decode(row.meta.as_slice()).ok()?;
    Some(AttachmentView {
        name: meta.name,
        mime: meta.mime,
        plain_size: meta.plain_size,
        kind: meta.kind,
        state: row.transfer_state,
        transferred_bytes: row.transferred_bytes,
        fail_code: row.fail_code,
        expires_at_ms: meta.expires_at_ms,
        // 0 means no expiry was ever written (a staged send): there is
        // nothing out there to be past its time.
        expired: meta.expires_at_ms > 0 && meta.expires_at_ms <= now,
        thumb: meta.thumb,
        thumb_mime: meta.thumb_mime,
    })
}

/// An attachment's view from the single-row read (`chat_get_attachment`
/// answers a `ChatAttachmentRow`): the row facts `attachment_view` reads.
fn attachment_row_view(row: &ChatAttachmentRow, now: u64) -> Option<AttachmentView> {
    attachment_view(
        &ChatAttachmentMeta {
            local_seq: row.local_seq,
            meta: row.meta.clone(),
            transfer_state: row.transfer_state,
            transferred_bytes: row.transferred_bytes,
            fail_code: row.fail_code,
        },
        now,
    )
}

/// One message in a conversation's merged timeline (spec M5.3 R6), as
/// returned by `ChatCore::timeline`. `inbound` is derived from the row's
/// direction record (sender_device_pk present = received).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimelineItem {
    pub local_seq: u64,
    /// `CHAT_ROW_KIND_*` (ocn-client store): 0 a chat message, 1 the
    /// "invite accepted" notice, whose body is empty and whose words the
    /// UI supplies; 2 a group invite card (`group_invite` is set); 3 a
    /// system line (`system` is set, local only).
    pub kind: u8,
    pub body: Vec<u8>,
    pub inbound: bool,
    pub state: u8,
    /// Delivery acks recorded for this message (0 for inbound rows —
    /// peers ack our outbound, never the reverse; 0 in a group always).
    pub acks: u32,
    pub created_at_ms: u64,
    /// The MLS-authenticated sender (V1.2 spec §6.2): the own id on own
    /// rows, the actor on a system line; None on an inbound row the
    /// column predates (the UI reads the peer for a DM).
    pub sender_user_id: Option<[u8; 32]>,
    /// Remark > synced nickname > short id; None only for a sender id
    /// that is not 32 bytes.
    pub sender_name: Option<String>,
    /// When the sender's picture last changed (the frontend's cache
    /// stamp); None = no picture synced.
    pub sender_avatar_updated_at_ms: Option<u64>,
    /// Set on a kind 2 row: the card as the UI words it.
    pub group_invite: Option<GroupInviteView>,
    /// Set on a kind 3 row.
    pub system: Option<SystemView>,
    /// Set on a media message (V1.3 spec §3.4): its kind, mime and size
    /// facts. The bytes are not here — the UI reads them per row.
    pub media: Option<MediaMeta>,
    /// A file message's card; None on every other row.
    pub attachment: Option<AttachmentView>,
}

/// A group invite card on a DM's timeline (V1.2 spec §4.3 / §7.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupInviteView {
    pub target_group_id: [u8; 32],
    pub group_name: String,
    /// The inviter as this side names them.
    pub inviter_name: String,
    /// `GROUP_INVITE_*` (ocn-client store), read live from the invite row.
    pub status: u8,
}

/// A system line on a group's timeline (V1.2 spec §3.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemView {
    /// `SYSTEM_EVENT_*` (crate::chat_payload).
    pub event: u32,
    pub actor_user_id: [u8; 32],
    pub actor_name: String,
    /// Only on `renamed`: what the group was called.
    pub from_name: String,
    /// Only on `renamed`: what the group is called now (final-review fix 2 —
    /// the UI used to read it out of the row's protobuf bytes). Empty on
    /// every other line, and on a `renamed` row from before the field
    /// existed.
    pub new_name: String,
}

/// What one relay's pull of one route did (stability batch spec §5.2).
#[derive(Debug, Default)]
pub struct RelayPull {
    pub merged: u32,
    /// The relay has more to give but this pass could not take it.
    pub stalled: bool,
    /// The sync request itself failed: nothing moved, and the caller
    /// skips the relay for the rest of its round (R3).
    pub relay_failed: bool,
    pub events: Vec<ChatEvent>,
}

/// Outcome of `ChatService::resolve_gap` (spec M5.3 R9): how many messages
/// the sync+merge converged into the store, and whether any cursor still
/// carries a cache gap afterwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GapResolveSummary {
    pub merged: u32,
    pub gaps_remaining: bool,
}

/// One row of the relay panel (M5.3): discovery results merged with the
/// user's saved preferences. `peer_id` is the relay's ed25519 public key
/// (the relay_prefs primary key); `rtt_ms` stays None until the caller
/// probes with `measure_rtt` — latency is never persisted.
#[derive(Debug, Clone)]
pub struct RelayView {
    pub peer_id: [u8; 32],
    pub label: Option<String>,
    pub blocked: bool,
    pub rtt_ms: Option<u64>,
    /// docs/13 §9.2: found over mDNS on this device's LAN (the panel tags it).
    pub lan: bool,
}

/// Merge discovered relays with saved preferences, keyed by relay public
/// key: a discovered relay inherits its pref's label/blocked flag, a
/// pref-only relay (currently undiscovered) still shows up.
fn merge_relay_views(discovered: &[RelayInfo], prefs: &[RelayPrefRow]) -> Vec<RelayView> {
    let mut views: Vec<RelayView> = discovered
        .iter()
        .map(|r| RelayView {
            peer_id: r.public_key,
            label: None,
            blocked: false,
            rtt_ms: None,
            lan: r.lan,
        })
        .collect();
    for pref in prefs {
        if let Some(view) = views.iter_mut().find(|v| v.peer_id == pref.peer_id) {
            view.label = pref.label.clone();
            view.blocked = pref.blocked;
        } else {
            views.push(RelayView {
                peer_id: pref.peer_id,
                label: pref.label.clone(),
                blocked: pref.blocked,
                rtt_ms: None,
                lan: false,
            });
        }
    }
    views
}

/// A group name is a nickname (V1.2 spec §4.1): the same cleaning, and a
/// name whose cleaned form runs over `NICKNAME_MAX_CHARS` scalars is
/// None (the caller answers `InvalidGroupName`) rather than silently
/// shortened. None also when nothing usable is left.
pub fn clean_group_name(raw: &str) -> Option<String> {
    if crate::profile::clean_name_uncut(raw).chars().count() > crate::profile::NICKNAME_MAX_CHARS {
        return None;
    }
    let cleaned = crate::profile::clean_nickname(raw);
    (!cleaned.is_empty()).then_some(cleaned)
}

/// Short hex label for a user with no remark and no synced nickname.
pub fn display_name_for(user_id: &[u8]) -> String {
    user_id[..4].iter().map(|b| format!("{b:02x}")).collect()
}

/// `(user_id, device_pk)` from a leaf credential's identity bytes (the
/// OCN shape is the two concatenated); None for any other shape.
fn credential_owner(identity: &[u8]) -> Option<([u8; 32], [u8; 32])> {
    let user: [u8; 32] = identity.get(..32)?.try_into().ok()?;
    let device: [u8; 32] = identity.get(32..64)?.try_into().ok()?;
    Some((user, device))
}

/// How long pump_once waits for a relay push before returning empty.
const PUSH_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Keepalive cadence for the invite route subscription (spec M5.2 §2.1):
/// relays clear push state on connection loss and idle routes are reclaimed,
/// so the invitee side re-subscribes at most this often.
const INVITE_RESUBSCRIBE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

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

/// A greeting as it travels and is kept: trimmed, control characters
/// other than newline replaced by a space. `None` when nothing is left.
pub fn clean_greeting(raw: &str) -> Option<String> {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() && c != '\n' { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

/// `greeting` (already clean) cut to `GREETING_MAX_BYTES` on a character
/// boundary, for what a peer sends that does not respect the cap.
fn fit_greeting(greeting: String) -> Option<String> {
    if greeting.len() <= GREETING_MAX_BYTES {
        return Some(greeting);
    }
    let mut cut = GREETING_MAX_BYTES;
    while !greeting.is_char_boundary(cut) {
        cut -= 1;
    }
    clean_greeting(&greeting[..cut])
}
/// How long an outgoing application waits for an answer before it is
/// cancelled (§7.7): the same 72 hours as an old-flow invite.
pub const CONTACT_REQUEST_TTL_MS: u64 = INVITE_TTL_MS;

/// How long a declined application stays silent (spec 2026-11-29 §7.4).
pub const CONTACT_REQUEST_SILENCE_MS: u64 = 7 * 86_400_000;

/// The relay-side lifetime of a Welcome envelope (spec §9.1): the same
/// three days, in the envelope's unit.
pub const WELCOME_TTL_SECONDS: u32 = 259_200;

/// Automatic resend cadence of a pending invite (spec §9.2), by the
/// invite's age: every minute for the first ten, every quarter-hour
/// until two hours, every two hours after that.
fn invite_resend_interval(age_ms: u64) -> std::time::Duration {
    let secs = if age_ms < 600_000 {
        60
    } else if age_ms < 7_200_000 {
        900
    } else {
        7200
    };
    std::time::Duration::from_secs(secs)
}

/// Page cap for one resolve_gap call per relay (spec M5.3 R9): 10 pages
/// of 100 messages bound the loop so a pathological relay cannot pin the
/// pump; hitting the cap with more to pull reports gaps_remaining and
/// the next call pages on from the stored cursor.
const GAP_SYNC_MAX_PAGES: usize = 10;

/// Keepalive scheduling, two tiers (spec M5.3 R3): success -> 60s, a
/// failed (re)subscribe -> 10s so a flapping relay heals fast without
/// per-pick churn. Returns the Instant the next attempt is due at.
fn invite_next_due(last: Option<std::time::Instant>, failed: bool) -> std::time::Instant {
    let gap = if failed { 10 } else { INVITE_RESUBSCRIBE_INTERVAL.as_secs() };
    last.unwrap_or_else(std::time::Instant::now)
        + std::time::Duration::from_secs(gap)
}

/// Pending invites still inside the TTL window: the MANUAL "resend"
/// button's list (spec §9.2) — every one of them, whatever its age. The
/// automatic tick selects through `ChatCore::invites_due_for_resend`.
fn pending_invites_due_for_resend(
    core: &ChatCore, now_ms: u64,
) -> Result<Vec<ChatPendingInviteRow>, ChatError> {
    Ok(core.store().chat_list_pending_invites()?
        .into_iter()
        .filter(|r| now_ms.saturating_sub(r.created_at_ms) < INVITE_TTL_MS)
        .collect())
}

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
}

impl std::fmt::Debug for ChatService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatService")
            .field("relays", &self.relays.len())
            .field("store_path", &self.store_path)
            .finish() // root_secret deliberately absent (spec R8)
    }
}

impl ChatService {
    /// Production entry point: derive the identity, open the store, and
    /// spawn the network end. `mnemonic = None` creates a fresh identity
    /// (the 24-word phrase is handed to the UI exactly once via the return
    /// value); `Some` restores. The client config's secret is replaced by
    /// the derived device secret so the transport peer always matches the
    /// chat identity. Restoring over an EXISTING store pinned to a
    /// different identity fails [`ChatError::IdentityMismatch`] before
    /// anything is written; a fresh store (or one never bound) opens
    /// unchanged and is pinned on success (final-review I3).
    ///
    /// `attachments_dir` is where kept files and finished downloads live
    /// (docs/15 §6.2); None means beside the store. Rows the last run
    /// left mid-transfer are recovered here (docs/15 §6.6) — nothing
    /// listens for events yet, so only the log tells.
    pub async fn open_with_attachments(
        mnemonic: Option<String>,
        client: ClientConfig,
        store_path: &Path,
        attachments_dir: Option<PathBuf>,
    ) -> Result<(ChatService, Option<bip39::Mnemonic>), ChatError> {
        let (root_secret, fresh) = match mnemonic {
            Some(phrase) => (crate::identity::root_secret_from_mnemonic(&phrase)?, None),
            None => {
                let m = crate::identity::generate_mnemonic();
                (crate::identity::root_secret_from_mnemonic(&m.to_string())?, Some(m))
            }
        };
        let identity = crate::identity::identity_from_secret(root_secret);
        // Store-identity binding (final-review I3), checked BEFORE the
        // store is opened so a refusal touches nothing: an existing store
        // pinned to a different identity means the phrase is wrong —
        // error typed instead of silently re-keying the store.
        let store_existed = store_path.try_exists().unwrap_or(false);
        if store_existed
            && !crate::fingerprint::verify(store_path, &identity.root.user_id())
        {
            return Err(ChatError::IdentityMismatch);
        }
        let mls = MlsService::open(ClientStore::open(store_path)?).map_err(ChatError::Mls)?;
        let bootstrap = client.bootstrap.clone();
        let handle = ocn_client::spawn(ClientConfig {
            secret: crate::identity::device_secret_from(&root_secret),
            bootstrap: client.bootstrap,
            mdns: client.mdns,
        })
        .await
        .map_err(|e| ChatError::Spawn(e.to_string()))?;
        // Pin the store to this identity (fresh stores get their first
        // fingerprint here; legacy stores without one get bound now).
        crate::fingerprint::persist(store_path, &identity.root.user_id())
            .map_err(|e| ChatError::Store(ClientStoreError::Io(e)))?;
        let mut service = ChatService {
            core: ChatCore::new(mls, identity),
            handle,
            relays: Vec::new(),
            // First subscribe is explicit at startup, not timer-driven.
            invite_subscribe_due: std::time::Instant::now(),
            root_secret,
            store_path: store_path.to_path_buf(),
            bootstrap,
            transfers: TransferHub::new(SECOND_RELAY_GRACE),
            attachments_dir: default_attachments_dir(store_path),
        };
        // One-time backfill of conversation peers (V1.1-B spec §5.3). A
        // failure is logged, not returned: the rows it missed are retried
        // at the next start, and nothing else waits on them.
        if let Err(err) = service.core.migrate_conversation_peers() {
            tracing::warn!(error = %err, "conversation peer backfill not finished; retried at the next start");
        }
        // One conversation per contact, for the rows written before the
        // gate existed (2026-11-29). Idempotent, so a failure here costs
        // one start with the duplicates still listed.
        match service.core.dedupe_dms() {
            Ok(0) => {}
            Ok(n) => tracing::info!(rows = n, "duplicate chats of a contact taken off the list"),
            Err(err) => tracing::warn!(error = %err, "duplicate chats of a contact not collapsed; retried at the next start"),
        }
        // Used-card records older than three days (2026-11-29). Same
        // stance: a failure costs one start with a few stale rows.
        match service.core.purge_used_cards(now_ms()) {
            Ok(0) => {}
            Ok(n) => tracing::debug!(rows = n, "used-card records aged out"),
            Err(err) => tracing::warn!(error = %err, "used-card records not purged; retried at the next start"),
        }
        // Applications nobody answered for three days (2026-11-29 §7.7).
        match service.core.expire_contact_requests(now_ms()) {
            Ok(0) => {}
            Ok(n) => tracing::info!(rows = n, "unanswered applications cancelled"),
            Err(err) => tracing::warn!(error = %err, "applications not expired; retried on the tick"),
        }
        let attachments_dir = attachments_dir.unwrap_or_else(|| default_attachments_dir(store_path));
        std::fs::create_dir_all(&attachments_dir)
            .map_err(|err| ChatError::Store(ClientStoreError::Io(err)))?;
        service.attachments_dir = attachments_dir.clone();
        service.core.set_attachment_dir(Some(attachments_dir));
        if let Err(err) = service.core.recover_attachments() {
            tracing::warn!(error = %err, "attachment recovery did not finish");
        }
        // ★15: what arrived while this device was away waits as REMOTE.
        service.transfers.mark_dirty();
        Ok((service, fresh))
    }

    /// `open_with_attachments` with the default attachments directory
    /// (`<store path>.attachments`).
    pub async fn open(
        mnemonic: Option<String>,
        client: ClientConfig,
        store_path: &Path,
    ) -> Result<(ChatService, Option<bip39::Mnemonic>), ChatError> {
        Self::open_with_attachments(mnemonic, client, store_path, None).await
    }

    /// Submit the envelopes queued outside the receive loop — today the
    /// profile push `set_own_profile` queued — to every relay. Errors are
    /// swallowed for the same reason the ack flush swallows them.
    pub async fn flush_pending_envelopes(&mut self, relays: &[RelayInfo]) {
        submit_pending_envelopes(&mut self.core, &self.handle, relays).await;
    }

    /// One queued envelope to the relays — one job unit (stability batch
    /// spec §5.2, ruling P1). Returns whether it left the queue and the
    /// relays whose submit errored (the contract is on `submit_one_envelope`
    /// and `SubmitOutcome`). `left == false` means either that the queue
    /// was empty or that the head stayed; `has_pending_envelopes` tells the
    /// two apart.
    pub async fn submit_envelope(&mut self, relays: &[RelayInfo]) -> SubmitOutcome {
        submit_one_envelope(&mut self.core, &self.handle, relays).await
    }

    /// Whether the send queue holds an envelope: after `submit_envelope`
    /// answered `left == false`, true means the head stayed queued and
    /// false means the queue was empty.
    pub fn has_pending_envelopes(&self) -> bool {
        !self.core.pending_envelopes.is_empty()
    }

    pub fn core(&self) -> &ChatCore {
        &self.core
    }

    pub fn core_mut(&mut self) -> &mut ChatCore {
        &mut self.core
    }

    /// Protocol-level handle (discovery, sync, panel queries) for callers
    /// that need more than the chat surface.
    pub fn handle(&self) -> &ClientHandle {
        &self.handle
    }

    /// The bootstrap addresses the client was opened with, in dial order.
    pub fn bootstrap(&self) -> &[libp2p::Multiaddr] {
        &self.bootstrap
    }

    /// Subscribe to the group's route on every relay with realtime push
    /// enabled — the precondition for pump_once to observe traffic.
    /// Resilient per relay: one temporarily unreachable relay does not block
    /// subscribing to the remaining healthy relays.
    pub async fn subscribe_push(
        &mut self,
        group_id: [u8; 32],
        relays: &[RelayInfo],
    ) -> Result<(), ChatError> {
        let mut results = self.subscribe_push_many(&[group_id], relays).await;
        match results.pop() {
            Some((_, result)) => result,
            None => unreachable!("one group in, one result out"),
        }
    }

    /// `subscribe_push` for many groups in one pass: every (group, relay)
    /// request is in flight together, so the pass costs one relay round
    /// trip however many conversations there are (the pump loop waits it
    /// out). The results come back in `groups` order; a group whose
    /// ticket cannot be read fails on its own, the others still go.
    pub async fn subscribe_push_many(
        &mut self,
        groups: &[[u8; 32]],
        relays: &[RelayInfo],
    ) -> Vec<([u8; 32], Result<(), ChatError>)> {
        // Per group: the ticket and the route its claims name.
        let mut targets: Vec<(usize, GroupAdmissionTicket, [u8; 32])> = Vec::new();
        let mut results: Vec<Option<([u8; 32], Result<(), ChatError>)>> =
            (0..groups.len()).map(|_| None).collect();
        for (index, &group_id) in groups.iter().enumerate() {
            let target = self.core.group_route_ticket(group_id).and_then(|ticket| {
                let claims = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())
                    .map_err(|_| ChatError::Malformed)?;
                let route: [u8; 32] = claims
                    .route_id
                    .as_slice()
                    .try_into()
                    .map_err(|_| ChatError::Malformed)?;
                Ok((ticket, route))
            });
            match target {
                Ok((ticket, route)) => targets.push((index, ticket, route)),
                Err(err) => results[index] = Some((group_id, Err(err))),
            }
        }
        let ChatService { handle, relays: cache, .. } = self;
        let requests: Vec<RouteSubscribeRequest> = targets
            .iter()
            .flat_map(|(_, ticket, route)| {
                relays.iter().map(move |_| RouteSubscribeRequest {
                    route_id: route.to_vec(),
                    ticket: Some(ticket.clone()),
                    enable_realtime_push: true,
                })
            })
            .collect();
        let asks = requests.iter().zip(relays.iter().cycle()).map(|(request, info)| {
            handle.subscribe(info.peer_id, request.clone())
        });
        let answers = futures::future::join_all(asks).await;
        let relays_len = relays.len();
        let mut answers = answers.into_iter();
        for (index, _, _) in targets {
            let mut accepted = 0usize;
            let mut last_err: Option<ChatError> = None;
            for _ in 0..relays_len {
                match answers.next().expect("one answer per (group, relay) ask") {
                    Ok(response) if response.accepted => accepted += 1,
                    Ok(_) => last_err = Some(ChatError::SubscribeRejected),
                    Err(err) => last_err = Some(ChatError::Client(err)),
                }
            }
            let result = if relays_len > 0 && accepted == 0 {
                Err(last_err.unwrap_or(ChatError::SubscribeRejected))
            } else {
                Ok(())
            };
            results[index] = Some((groups[index], result));
        }
        // A peer that has only subscribed (never sent) still needs the
        // relay set cached so pump_once can flush its auto-acks.
        let results: Vec<([u8; 32], Result<(), ChatError>)> =
            results.into_iter().map(|slot| slot.expect("every group got a result")).collect();
        if results.iter().any(|(_, result)| result.is_ok()) {
            *cache = relays.to_vec();
        }
        results
    }

    /// Subscribe to OUR invite route (derived from the root secret, spec
    /// M5.2 §2.1) on every relay with realtime push — the channel QR
    /// scanners submit Welcome envelopes to. Idempotent; this is also
    /// the reconnect path: ConnectionClosed clears the relay's
    /// push_peers, so a re-established connection without a
    /// re-subscribe receives nothing.
    pub async fn subscribe_invite_route(
        &mut self,
        relays: &[RelayInfo],
    ) -> Result<(), ChatError> {
        let mut accepted = 0usize;
        let mut last_err: Option<ChatError> = None;
        for info in relays {
            match self.subscribe_invite_route_on(info).await {
                Ok(taken) => accepted += taken as usize,
                Err(err) => last_err = Some(err),
            }
        }
        if !relays.is_empty() && accepted == 0 {
            return Err(last_err.unwrap_or(ChatError::SubscribeRejected));
        }
        self.relays = relays.to_vec();
        self.invite_subscribe_due = invite_next_due(None, false);
        Ok(())
    }

    /// One relay's subscribe of OUR invite route — one job unit of the
    /// desktop's rounds (stability batch spec §5.2). `Ok(true)`: the
    /// relay accepted; `Err`: it refused or could not be asked.
    pub async fn subscribe_invite_route_on(&mut self, info: &RelayInfo) -> Result<bool, ChatError> {
        let route = self.core.identity.invite_route_id;
        let ticket = self
            .core
            .invite_route_ticket(now_ms(), &["subscribe", "sync", "submit"]);
        match self
            .handle
            .subscribe(
                info.peer_id,
                RouteSubscribeRequest {
                    route_id: route.to_vec(),
                    ticket: Some(ticket),
                    enable_realtime_push: true,
                },
            )
            .await
        {
            Ok(response) if response.accepted => Ok(true),
            Ok(_) => Err(ChatError::SubscribeRejected),
            Err(err) => Err(ChatError::Client(err)),
        }
    }

    /// The outcome of a round of `subscribe_invite_route_on` (stability
    /// batch spec §5.2): a relay that took the route is cached and the
    /// next keepalive is the 60 s tier; with none, only the next attempt
    /// moves closer (the 10 s tier) and the cache stays as it was.
    pub fn invite_route_subscribed(&mut self, relays: &[RelayInfo], accepted: usize) {
        if accepted > 0 {
            self.relays = relays.to_vec();
            self.invite_subscribe_due = invite_next_due(None, false);
        } else {
            self.invite_subscribe_due = invite_next_due(None, true);
        }
    }

    /// Whether the keepalive tick has a round to run: due now, with a
    /// relay to ask. The relays are the cached ones.
    pub fn invite_route_due(&self) -> Option<Vec<RelayInfo>> {
        if std::time::Instant::now() < self.invite_subscribe_due || self.relays.is_empty() {
            return None;
        }
        Some(self.relays.clone())
    }

    /// The automatic resend (V1.1-C spec §9.2): every pending invite the
    /// tiers say is due now, with rebuilt envelopes — and every outgoing
    /// application on the same tiers (spec 2026-11-29 §7.7).
    pub async fn resend_due_invites(
        &mut self,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<u64, ChatError> {
        let rows = self.core.invites_due_for_resend(now_ms)?;
        let requests = self.core.contact_requests_due_for_resend(now_ms)?;
        let sent = self.resend_rows(rows, relays, now_ms).await?
            + self.resend_requests(requests, relays, now_ms).await?;
        Ok(sent)
    }

    /// The manual "resend" button (spec §9.2): every pending invite inside
    /// the TTL, whatever its age, plus the applications the tiers say are
    /// due now (`contact_requests_due_for_resend` selects and stamps them).
    pub async fn resend_pending_invites(&mut self, relays: &[RelayInfo]) -> Result<u64, ChatError> {
        let now = now_ms();
        let rows = pending_invites_due_for_resend(&self.core, now)?;
        let requests = self.core.contact_requests_due_for_resend(now)?;
        let sent = self.resend_rows(rows, relays, now).await?
            + self.resend_requests(requests, relays, now).await?;
        Ok(sent)
    }

    /// Applications, with rebuilt envelopes (spec 2026-11-29 §7.7): the
    /// same posture as `resend_rows`. One whose card ran out is cancelled
    /// (the tick already does that; this is the belt); any other rebuild
    /// failure is skipped and its expiry takes it.
    async fn resend_requests(
        &mut self,
        rows: Vec<ChatContactRequestOutRow>,
        relays: &[RelayInfo],
        now: u64,
    ) -> Result<u64, ChatError> {
        let mut sent = 0;
        for row in rows {
            sent += self.resend_request_row(row, relays, now).await as u64;
        }
        Ok(sent)
    }

    /// One outgoing application, resent with a rebuilt envelope — one
    /// job unit. A card that ran out is cancelled as the tick did.
    pub async fn resend_request_row(
        &mut self,
        row: ChatContactRequestOutRow,
        relays: &[RelayInfo],
        now: u64,
    ) -> bool {
        let envelope = match self.core.rebuild_contact_request_envelope(&row, now) {
            Ok(envelope) => envelope,
            // A card that ran out between the selection and here
            // carries no resend, now or later: the row goes.
            Err(ChatError::CardExpired) => {
                tracing::warn!(target = %hex_preview(&row.target_device_pk), "an application whose card ran out was cancelled");
                if let Err(err) = self.core.cancel_contact_request(row.target_device_pk) {
                    tracing::warn!(error = %err, "the application stayed; the tick takes it");
                }
                return false;
            }
            Err(_) => return false,
        };
        for info in relays {
            let _ = self.handle.submit(info.peer_id, &envelope).await;
        }
        true
    }

    /// Resend `rows` with REBUILT envelopes (spec M5.2 §2.5): fresh
    /// created_at_ms -> new message_id, so each relay treats it as new and
    /// pushes to subscribers. Serves invitees that were offline or
    /// unsubscribed when the original Welcome went out; a resend to an
    /// already-joined peer fails harmlessly inside MLS (KeyPackage already
    /// consumed) and changes nothing. Counts attempts, not deliveries.
    async fn resend_rows(
        &mut self,
        rows: Vec<ChatPendingInviteRow>,
        relays: &[RelayInfo],
        now: u64,
    ) -> Result<u64, ChatError> {
        let mut sent = 0;
        for row in rows {
            sent += self.resend_invite_row(row, relays, now).await as u64;
        }
        Ok(sent)
    }

    /// One pending invite, resent with a REBUILT envelope — one job unit
    /// of the desktop's resend round (stability batch spec §5.2). Counts
    /// attempts, like `resend_rows`.
    pub async fn resend_invite_row(
        &mut self,
        row: ChatPendingInviteRow,
        relays: &[RelayInfo],
        now: u64,
    ) -> bool {
        let Ok(envelope) = self.core.rebuild_welcome_envelope(&row, now) else {
            return false;
        };
        for info in relays {
            let _ = self.handle.submit(info.peer_id, &envelope).await;
        }
        true
    }

    /// Keepalive tick (spec M5.2 §2.1): re-subscribe the invite route
    /// when due. Best-effort — errors are swallowed; a failure only
    /// pulls the next attempt closer (10s tier) and a live subscription
    /// keeps working regardless.
    pub async fn maintain_invite_route(&mut self) {
        if std::time::Instant::now() < self.invite_subscribe_due || self.relays.is_empty() {
            return;
        }
        let relays = self.relays.clone();
        let failed = self.subscribe_invite_route(&relays).await.is_err();
        self.invite_subscribe_due = invite_next_due(None, failed);
    }

    /// Send a chat message and drive it to R2: submit to every relay in
    /// parallel, feed each accepted receipt into the state machine (first
    /// acceptance -> R1, second -> R2), then flush any pending auto-acks
    /// along the same relays. A relay that did not answer, or whose
    /// receipt did not verify, changes nothing. A round every relay
    /// refused fails the row (R3, with retry on it) and, when every code
    /// says the ticket is no good, latches the expired line on the
    /// conversation (V1.1-C spec §7, acceptance 2026-11-28). Returns the
    /// row's local_seq with the events of the round.
    pub async fn send_message_r2(
        &mut self,
        group_id: [u8; 32],
        body: &[u8],
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        let (seq, envelope, _ticket) = self.core.send_message(group_id, body)?;
        self.submit_round(seq, envelope, relays).await
    }

    /// The half of every send after its row is at R0: submit the sealed
    /// envelope to every relay in parallel, feed each accepted receipt
    /// into the state machine, flush any pending auto-acks along the same
    /// relays, and answer the row's seq with the events of the round.
    /// What the round decides is documented on `send_message_r2`.
    async fn submit_round(
        &mut self,
        seq: u64,
        envelope: MessageEnvelope,
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        self.relays = relays.to_vec();
        let ChatService { core, handle, .. } = self;
        let mut submits = Vec::new();
        for info in relays {
            submits.push(handle.submit(info.peer_id, &envelope));
        }
        let answers = collect_round_answers(core, seq, relays, &envelope, submits).await?;
        submit_pending_envelopes(core, handle, relays).await;
        let events = core.on_submit_round(seq, &answers)?;
        Ok((seq, events))
    }

    /// `send_message_r2` for inline media (V1.3 spec §7).
    pub async fn send_media_r2(
        &mut self,
        group_id: [u8; 32],
        media: ChatMedia,
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        let (seq, envelope, _ticket) = self.core.send_media(group_id, media)?;
        self.submit_round(seq, envelope, relays).await
    }

    /// `send_message_r2` for a collected sticker.
    pub async fn send_sticker_r2(
        &mut self,
        group_id: [u8; 32],
        sticker_id: i64,
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        let (seq, envelope, _ticket) = self.core.send_sticker(group_id, sticker_id)?;
        self.submit_round(seq, envelope, relays).await
    }

    /// Send a file (docs/15 §6.3): the file is taken into the attachments
    /// directory and the row lands at once as UPLOADING; the upload runs
    /// outside this call and `poll_transfers` reports it. The relays are
    /// the ones the upload goes to, at most two. An empty or oversized
    /// file, or one that cannot be read, is refused before any row lands.
    pub async fn send_attachment(
        &mut self,
        group_id: [u8; 32],
        file: NewAttachment,
        relays: &[RelayInfo],
    ) -> Result<(u64, Vec<ChatEvent>), ChatError> {
        let dir = self.attachments_dir.clone();
        let source = file.source.clone();
        let ingested =
            tokio::task::spawn_blocking(move || crate::transfer::ingest_file(&source, &dir))
                .await
                .map_err(|_| ChatError::Attachment(crate::attachment::AttachmentError::Io))??;
        let mut meta = AttachmentMeta {
            version: attachment::ATTACHMENT_VERSION,
            name: file.name,
            mime: file.mime,
            plain_size: ingested.plain_size,
            cipher_size: attachment::cipher_size_of(ingested.plain_size),
            cipher_hash: ingested.cipher_hash.to_vec(),
            decrypt_key: ingested.key.key.to_vec(),
            nonce_salt: ingested.key.salt.to_vec(),
            chunk_size: attachment::ATTACHMENT_CHUNK_BYTES as u32,
            chunk_count: attachment::chunk_count_of(ingested.plain_size),
            kind: file.kind,
            thumb: file.thumb,
            thumb_mime: file.thumb_mime.unwrap_or_default(),
            locations: Vec::new(),
            expires_at_ms: 0,
        };
        // Held to what the receive gate accepts from anyone.
        attachment::clean_outbound(&mut meta);
        let local_seq = match self.core.stage_attachment(group_id, meta, ingested.file_id.clone()) {
            Ok(local_seq) => local_seq,
            Err(err) => {
                self.core.discard_attachment_files(&ingested.file_id);
                return Err(err);
            }
        };
        self.relays = relays.to_vec();
        self.transfers.mark_dirty();
        Ok((
            local_seq,
            vec![
                ChatEvent::MessageNew { group_id, local_seq, inbound: false },
                ChatEvent::AttachmentState {
                    group_id,
                    local_seq,
                    state: ATTACHMENT_UPLOADING,
                    transferred_bytes: 0,
                    fail_code: 0,
                },
            ],
        ))
    }

    /// The user's retry of a failed row (acceptance 2026-11-28; docs/15
    /// §6.3, §6.4): a plain or media row goes back to R0 and the envelope
    /// goes to every relay like a first send. An attachment goes again by
    /// where its file is: its upload or download only starts here and
    /// reports like a first one. Returns the events.
    pub async fn retry_message(
        &mut self,
        local_seq: u64,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.relays = relays.to_vec();
        match self.core.plan_retry(local_seq)? {
            Some(RetryPlan::Send) => self.retry_send(local_seq, relays, now_ms).await,
            Some(RetryPlan::Upload) => {
                let target = self.core.retry_attachment_upload(local_seq)?;
                let mut events = Vec::new();
                if let Some(target) = target {
                    events.push(ChatEvent::AttachmentState {
                        group_id: target.group_id,
                        local_seq,
                        state: ATTACHMENT_UPLOADING,
                        transferred_bytes: 0,
                        fail_code: 0,
                    });
                    self.start_upload(target);
                }
                Ok(events)
            }
            Some(RetryPlan::Download) => {
                let group_id = self.core.row_group(local_seq)?;
                let target = self.core.retry_attachment_download(local_seq)?;
                let mut events = Vec::new();
                if let (Some(group_id), Some(target)) = (group_id, target) {
                    events.push(ChatEvent::AttachmentState {
                        group_id,
                        local_seq,
                        state: ATTACHMENT_DOWNLOADING,
                        transferred_bytes: 0,
                        fail_code: 0,
                    });
                    self.transfers.start_download(self.handle.sender(), target);
                }
                Ok(events)
            }
            Some(RetryPlan::FileGone) => Err(ChatError::AttachmentFileGone),
            None => Err(ChatError::Malformed),
        }
    }

    /// A plain or media row's retry: the row goes back to R0 and the
    /// envelope goes to every relay like a first send. Returns the events:
    /// R0, then whatever the round decided.
    async fn retry_send(
        &mut self,
        local_seq: u64,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let (_group_id, envelope, event) = self.core.retry_row(local_seq, now_ms)?;
        let ChatService { core, handle, .. } = self;
        let mut submits = Vec::new();
        for info in relays {
            submits.push(handle.submit(info.peer_id, &envelope));
        }
        let answers = collect_round_answers(core, local_seq, relays, &envelope, submits).await?;
        submit_pending_envelopes(core, handle, relays).await;
        let mut events = vec![event];
        events.extend(core.on_submit_round(local_seq, &answers)?);
        Ok(events)
    }

    /// The tick's sweep for sends (acceptance 2026-11-28): own rows nobody
    /// took for the retry window read as failed; the rest go to every
    /// relay again — the same envelope while it is fresh, so a relay that
    /// took it answers Duplicate. Returns the events.
    pub async fn retry_sending(
        &mut self,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let mut events = self.expire_sends(relays, now_ms)?;
        let rows = self.core.sending_rows()?;
        for row in rows {
            events.extend(self.retry_sending_row(row, relays, now_ms).await?);
        }
        submit_pending_envelopes(&mut self.core, &self.handle, relays).await;
        Ok(events)
    }

    /// The sweep's local part: own rows nobody took for the retry window
    /// read as failed. One job unit; the rows themselves are
    /// `retry_sending_row`. It also replaces the service's relay cache
    /// (`self.relays`), which `maintain_invite_route` and `invite_route_due`
    /// read.
    pub fn expire_sends(
        &mut self,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        self.relays = relays.to_vec();
        self.core.expire_stale_sends(now_ms)
    }

    /// One own row at R0 goes to every relay in parallel again — one job
    /// unit. The queued envelopes are NOT sent here: they leave with
    /// their own units (`submit_envelope`).
    pub async fn retry_sending_row(
        &mut self,
        row: ChatOutboundRow,
        relays: &[RelayInfo],
        now_ms: u64,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let ChatService { core, handle, .. } = self;
        // One row that cannot be sealed (an expired ticket, a group
        // gone) holds at R0 for its own window; the others still go.
        let envelope = match core.resend_envelope(&row, now_ms) {
            Ok(envelope) => envelope,
            Err(err) => {
                tracing::debug!(
                    group_id = %hex_preview(&row.group_id),
                    local_seq = row.local_seq,
                    error = %err,
                    "send retry tick skipped a row"
                );
                return Ok(Vec::new());
            }
        };
        let mut submits = Vec::new();
        for info in relays {
            submits.push(handle.submit(info.peer_id, &envelope));
        }
        let answers =
            collect_round_answers(core, row.local_seq, relays, &envelope, submits).await?;
        core.on_submit_round(row.local_seq, &answers)
    }

    /// One report's landing on its row. A store failure here is logged
    /// and skipped: the row stays as it was — the restart recovery and
    /// `settle`'s dirty mark come back to it — and the reports queued
    /// behind it in this poll still land.
    fn landed<I: IntoIterator<Item = ChatEvent>>(
        &self,
        events: Result<I, ChatError>,
        local_seq: u64,
        what: &'static str,
    ) -> Vec<ChatEvent> {
        match events {
            Ok(events) => events.into_iter().collect(),
            Err(err) => {
                tracing::warn!(
                    local_seq,
                    error = %err,
                    what,
                    "an attachment transfer report could not land"
                );
                Vec::new()
            }
        }
    }

    /// The transfers' report round (docs/15 §6.5), run at the top of every
    /// pump iteration: what the jobs said lands on the rows, a finished
    /// upload's message goes to the relays, and whatever waits starts.
    /// Returns the events. A report the store refuses is logged where it
    /// happens; the others are not held back by it.
    pub async fn poll_transfers(&mut self) -> Vec<ChatEvent> {
        let mut events = Vec::new();
        self.transfers.settle();
        while let Some(report) = self.transfers.take_report() {
            match report {
                TransferReport::Progress { local_seq, transferred_bytes } => {
                    let landed = self.core.set_attachment_progress(local_seq, transferred_bytes);
                    events.extend(self.landed(landed, local_seq, "progress"));
                }
                TransferReport::Uploaded { local_seq, locations, expires_at_ms } => {
                    self.transfers.mark_dirty();
                    self.transfers.upload_done();
                    match self.core.finish_attachment(local_seq, locations, expires_at_ms) {
                        Ok(Some((envelope, _ticket, ready))) => {
                            events.extend(ready);
                            let relays = self.relays.clone();
                            // The file is on the relays and the row is READY
                            // whatever the round does. A round that errors
                            // (a store failure on the way to R1, most often)
                            // is logged, not propagated: the events of this
                            // poll — the READY one included — still reach the
                            // caller, and the row stays an ordinary R0 for the
                            // send sweep.
                            match self.submit_round(local_seq, envelope, &relays).await {
                                Ok((_seq, round_events)) => events.extend(round_events),
                                Err(err) => tracing::warn!(
                                    local_seq,
                                    error = %err,
                                    "an uploaded attachment's message could not be submitted"
                                ),
                            }
                        }
                        Ok(None) => {}
                        Err(err) => {
                            // The file is on the relays; only the message
                            // could not be sealed (a ticket that ran out,
                            // most often).
                            tracing::warn!(
                                local_seq,
                                error = %err,
                                "an uploaded attachment could not be sealed"
                            );
                            let landed = self.core.attachment_send_failed(local_seq);
                            events.extend(self.landed(landed, local_seq, "send failure"));
                        }
                    }
                }
                TransferReport::UploadFailed { local_seq, code } => {
                    self.transfers.mark_dirty();
                    self.transfers.upload_done();
                    let landed = self.core.fail_attachment(local_seq, code);
                    events.extend(self.landed(landed, local_seq, "upload failure"));
                }
                TransferReport::Downloaded { local_seq, file_id } => {
                    self.transfers.mark_dirty();
                    self.transfers.download_done();
                    let landed = self.core.attachment_downloaded(local_seq, &file_id);
                    events.extend(self.landed(landed, local_seq, "download finish"));
                }
                TransferReport::DownloadFailed { local_seq, file_id, code } => {
                    self.transfers.mark_dirty();
                    self.transfers.download_done();
                    let landed = self.core.attachment_download_failed(local_seq, &file_id, code);
                    events.extend(self.landed(landed, local_seq, "download failure"));
                }
            }
        }
        match self.start_waiting_transfers() {
            Ok(found) => events.extend(found),
            Err(err) => {
                // `take_dirty` already took the mark: put it back, or the
                // waiting rows are not thought of until the next report.
                self.transfers.mark_dirty();
                tracing::warn!(error = %err, "waiting attachment transfers could not be started");
            }
        }
        events
    }

    /// The relays an upload goes to (docs/15 §6.3): the first
    /// [`MAX_UPLOAD_RELAYS`] different ones this device knows.
    fn upload_relays(&self) -> Vec<libp2p::PeerId> {
        let mut relays: Vec<libp2p::PeerId> = Vec::with_capacity(MAX_UPLOAD_RELAYS);
        for info in &self.relays {
            if !relays.contains(&info.peer_id) {
                relays.push(info.peer_id);
                if relays.len() == MAX_UPLOAD_RELAYS {
                    break;
                }
            }
        }
        relays
    }

    /// Start the upload of a staged row, or leave it waiting while no
    /// relay is known: the dirty mark stays, so every poll looks again.
    fn start_upload(&mut self, target: UploadTarget) {
        let relays = self.upload_relays();
        if relays.is_empty() {
            self.transfers.mark_dirty();
            return;
        }
        self.transfers.start_upload(self.handle.sender(), target, relays);
    }

    /// Take what waits, one upload and one download (docs/15 §6.5). The
    /// store is read only when something may have arrived.
    fn start_waiting_transfers(&mut self) -> Result<Vec<ChatEvent>, ChatError> {
        if !self.transfers.take_dirty() {
            return Ok(Vec::new());
        }
        let mut events = Vec::new();
        if !self.transfers.upload_running() {
            let (target, found) = self.core.next_attachment_upload()?;
            events.extend(found);
            if let Some(target) = target {
                self.start_upload(target);
            }
        }
        if !self.transfers.download_running() {
            let (target, found) = self.core.next_attachment_download()?;
            events.extend(found);
            if let Some(target) = target {
                self.transfers.start_download(self.handle.sender(), target);
            }
        }
        Ok(events)
    }

    /// What wakes the pump when a transfer job has something to say
    /// (docs/15 §6.5): one more `select!` branch beside the push.
    pub fn transfer_notify(&self) -> std::sync::Arc<tokio::sync::Notify> {
        self.transfers.notify()
    }

    /// Something changed for the transfers — the lock screen opened, the
    /// user asked for a retry: look once more on the next poll.
    pub fn wake_transfers(&mut self) {
        self.transfers.mark_dirty();
        self.transfers.notify().notify_one();
    }

    /// How long an upload waits for its second relay once the first is
    /// done (docs/15 ★17): 30 s, shorter where a test says so.
    pub fn set_second_relay_grace(&mut self, grace: std::time::Duration) {
        self.transfers.set_second_relay_grace(grace);
    }

    /// Events that may have landed a file to fetch (docs/15 §6.4, ★15):
    /// the next poll looks for it.
    fn note_inbound(&mut self, events: &[ChatEvent]) {
        if events
            .iter()
            .any(|event| matches!(event, ChatEvent::MessageNew { inbound: true, .. }))
        {
            self.transfers.mark_dirty();
        }
    }

    /// Cancel-safe wait for the next pushed envelope from any relay.
    /// Callers using `tokio::select!` against UI commands should await this
    /// directly and then hand the returned envelope to `process_pushed_envelope`.
    pub async fn recv_push(&mut self) -> Option<MessageEnvelope> {
        self.handle.recv_push().await
    }

    /// Process one pushed envelope through ChatCore and flush any auto-acks.
    pub async fn process_pushed_envelope(
        &mut self,
        envelope: MessageEnvelope,
    ) -> Result<Vec<ChatEvent>, ChatError> {
        let events = self.core.receive_envelope(&envelope)?;
        self.note_inbound(&events);
        submit_pending_envelopes(&mut self.core, &self.handle, &self.relays).await;
        Ok(events)
    }

    /// One receive tick: take a relay push (bounded wait), run it through
    /// the ChatCore receive path, and submit any auto-ack it queued.
    /// Periodic sync is driven separately by the caller.
    pub async fn pump_once(&mut self) -> Result<Vec<ChatEvent>, ChatError> {
        self.maintain_invite_route().await;
        let envelope = match tokio::time::timeout(PUSH_WAIT, self.handle.recv_push()).await {
            Ok(Some(envelope)) => envelope,
            // Idle tick (timeout) or actor shutdown: nothing to report.
            Ok(None) | Err(_) => return Ok(Vec::new()),
        };
        self.process_pushed_envelope(envelope).await
    }

    /// Single-sample relay RTT in milliseconds: one timed handshake round
    /// trip (plan probe ruling — no ping protocol exists in V1).
    pub async fn measure_rtt(&self, relay: libp2p::PeerId) -> Result<u64, ChatError> {
        let start = std::time::Instant::now();
        self.handle.handshake(relay).await?;
        Ok(start.elapsed().as_millis() as u64)
    }

    /// The relay panel rows: current discovery merged with saved
    /// preferences. `rtt_ms` is None until the caller probes.
    pub async fn relay_panel(&self) -> Result<Vec<RelayView>, ChatError> {
        let discovered = self.handle.discover_relays().await?;
        let prefs = self.core.store().relay_prefs()?;
        Ok(merge_relay_views(&discovered, &prefs))
    }

    /// docs/13 §9.2: turn LAN relay discovery (mDNS) on or off for this
    /// process. Off forgets the addresses mDNS brought; established
    /// connections stay up. Nothing is persisted here: the caller owns the
    /// setting.
    pub async fn set_lan_discovery(&self, enabled: bool) -> Result<(), ChatError> {
        Ok(self.handle.set_mdns(enabled).await?)
    }

    /// Block or unblock a relay by public key for the panel (M5.3 reads
    /// the flag when choosing where to submit). Upsert: the first block
    /// of a relay lands on a table with no row for it yet.
    pub async fn set_relay_blocked(
        &mut self,
        peer_id: [u8; 32],
        blocked: bool,
    ) -> Result<(), ChatError> {
        Ok(self.core.store().relay_pref_upsert(peer_id, None, blocked, now_ms())?)
    }

    /// Forget a relay's saved preference (the panel's Remove). Nothing is
    /// kept against it, so discovery lists it again once it answers.
    pub async fn remove_relay(&mut self, peer_id: [u8; 32]) -> Result<(), ChatError> {
        Ok(self.core.store().relay_pref_delete(peer_id)?)
    }

    /// OCNBK001 export (spec R8): sealed with the backup key derived from
    /// the identity root secret. Busy -> caller retries when quiet.
    pub fn export_backup(
        &self,
        out_path: &std::path::Path,
        scope: crate::backup::BackupScope,
    ) -> Result<crate::backup::BackupExport, ChatError> {
        let key = crate::backup::backup_key_from(&self.root_secret);
        crate::backup::export_backup(&key, &self.store_path, out_path, scope)
            .map_err(|e| ChatError::Spawn(format!("backup: {e}")))
    }

    /// Cache-gap recovery (spec M5.3 R9): for the conversation's route,
    /// sync every given relay from the local cursor and merge each
    /// response into the store, then re-check the gap flags.
    ///
    /// Paging: while the relay reports `has_more`, keep pulling pages (one
    /// fresh sync_id per pass and relay, shared by its pages — the replay
    /// session pins (peer, sync_id) to one route) up to
    /// [`GAP_SYNC_MAX_PAGES`]; hitting the cap, or a
    /// relay that reports more but makes no progress, reports
    /// `gaps_remaining` so the next call continues from the cursor.
    ///
    /// Synced envelopes are replayed through the receive path BEFORE the
    /// merge: merge marks message_dedup, and a deduped envelope would be
    /// Ignored downstream — the decrypted chat row would never land. If
    /// any envelope FAILS MLS processing this round, the relay's
    /// apply_sync is skipped entirely: handle_envelope un-burns the
    /// failed id (it stays replayable) and the cursor stays where it was,
    /// so the next tick (or the user re-pressing the gap button) retries;
    /// envelopes that already replayed land again next round as harmless
    /// duplicates. The held cursor means non-convergence, which is
    /// reported: `gaps_remaining` is true (transient failures heal on
    /// retry; permanent poison at least stays visible instead of lying).
    /// Relays that cannot be synced are skipped the same way
    /// (their gap cursor stays untouched).
    /// Returns the merge summary plus every ChatEvent the synced envelopes
    /// produced (MessageNew / AckCount / ...). Callers that surface a UI
    /// (the desktop shell) MUST forward these — the sync tick is the only
    /// delivery path once a group-route push subscription has died, and
    /// swallowing the events left the UI stale (acceptance ③, 2026-11-23).
    pub async fn resolve_gap(
        &mut self,
        group_id: [u8; 32],
        relays: &[RelayInfo],
    ) -> Result<(GapResolveSummary, Vec<ChatEvent>), ChatError> {
        // The follow predicate (R8), not `group_is_live`: a DM has no group
        // row at all and a kick victim must keep pulling until the commit
        // that ends its membership lands; a removed, left or dissolved
        // group answers `group_removed`.
        if !self.core.route_is_followed(group_id) {
            return Err(ChatError::GroupRemoved);
        }
        let route = self.core.route_of_group(group_id)?;
        let ticket = self.core.group_route_ticket(group_id)?;
        self.resolve_gap_on(group_id, route, ticket, relays).await
    }

    /// R4: the same pull for a route being retired — with THAT route's
    /// ticket (`last_ticket` is still the old route's during a window).
    /// Buffered commits and controls the replay lets land are handled by
    /// the receive path itself (R17's drain lives in `apply_handled`).
    pub async fn resolve_gap_route(
        &mut self,
        group_id: [u8; 32],
        route: [u8; 32],
        relays: &[RelayInfo],
    ) -> Result<(GapResolveSummary, Vec<ChatEvent>), ChatError> {
        if !self.core.route_is_followed(group_id) {
            return Err(ChatError::GroupRemoved);
        }
        let ticket = self.core.mls.old_route_ticket(group_id).map_err(ChatError::Mls)?;
        self.resolve_gap_on(group_id, route, ticket, relays).await
    }

    /// The pull itself, over one route with one ticket — the live-route
    /// special case is `resolve_gap`, the retiring-route one is
    /// `resolve_gap_route`.
    async fn resolve_gap_on(
        &mut self,
        group_id: [u8; 32],
        route: [u8; 32],
        ticket: GroupAdmissionTicket,
        relays: &[RelayInfo],
    ) -> Result<(GapResolveSummary, Vec<ChatEvent>), ChatError> {
        let mut merged = 0u32;
        let mut stalled = false;
        let mut events = Vec::new();
        for info in relays {
            let pull = self
                .pull_relay(group_id, route, ticket.clone(), info)
                .await?;
            merged += pull.merged;
            stalled |= pull.stalled;
            events.extend(pull.events);
        }
        submit_pending_envelopes(&mut self.core, &self.handle, relays).await;
        let (summary, remaining) = self.finish_pull(route, relays, merged, stalled)?;
        // The re-check's GapDetected rides the returned events: callers
        // that forward them (the sync tick) are what puts the gap bar on
        // screen. Dropping it here left the bar unreachable (acceptance ④).
        events.extend(remaining);
        Ok((summary, events))
    }

    /// One relay's pull of one route — one job unit of the desktop's sync
    /// round (stability batch spec §5.2): pages from the local cursor,
    /// replays every synced envelope, merges the pages. The job queue
    /// composes these the way `resolve_gap_on` does.
    pub async fn pull_relay(
        &mut self,
        group_id: [u8; 32],
        route: [u8; 32],
        ticket: GroupAdmissionTicket,
        info: &RelayInfo,
    ) -> Result<RelayPull, ChatError> {
        let mut pull = RelayPull::default();
        let ChatService { core, handle, .. } = self;
        let relay_id: [u8; 32] = info.public_key;
        let mut after = core
            .store()
            .get_cursor(&relay_id, &route)?
            .map(|c| c.scan_sequence)
            .unwrap_or(0);
        let mut pages = 0usize;
        // Fresh session id per pass, random: the relay pins a replay
        // session to (peer, sync_id) and answers an identical request
        // with the cached response, so a later pass that reused this
        // pass's id would never see anything new. Pages within the
        // pass keep the id — that is what lets the relay tell a
        // continuation from a new pass.
        let mut sync_id = [0u8; 16];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut sync_id);
        loop {
            let request = CacheSyncRequest {
                route_id: route.to_vec(),
                after_local_sequence: after,
                max_messages: 100,
                max_bytes: 1 << 20,
                high_watermark: 0,
                sync_id: sync_id.to_vec(),
                admission_ticket: Some(ticket.clone()),
                ..Default::default()
            };
            let Ok(response) = handle.sync(info.peer_id, request).await else {
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    relay = %hex_preview(&relay_id),
                    after,
                    "cache sync request failed; relay skipped this round"
                );
                pull.relay_failed = true;
                break;
            };
            let mut mls_failed = false;
            for item in &response.items {
                let Some(envelope) = item.envelope.as_ref() else { continue };
                let (item_events, failed) = core.receive_envelope_tracked(envelope)?;
                mls_failed |= failed;
                for event in item_events {
                    pull.merged += matches!(
                        &event,
                        ChatEvent::MessageNew { group_id: g, .. } if *g == group_id
                    ) as u32;
                    pull.events.push(event);
                }
            }
            if mls_failed {
                // Never advance the cursor past an envelope MLS could
                // not process: apply_sync would re-insert its dedup
                // row and burn the un-burned id for good. The cursor
                // stays, so this relay is NOT converged — report it
                // (the tick/user retries; transient failures heal,
                // permanent poison at least stops lying about it).
                tracing::warn!(
                    group_id = %hex_preview(&group_id),
                    relay = %hex_preview(&relay_id),
                    after,
                    items = response.items.len(),
                    "MLS processing failed for a synced envelope; cursor held"
                );
                pull.stalled = true;
                break;
            }
            let summary = core
                .mls
                .apply_sync(&relay_id, &route, &response, now_ms())
                .map_err(ChatError::Mls)?;
            pull.merged += summary.inserted_messages;
            pages += 1;
            let next = response.next_scan_sequence;
            if !response.has_more {
                break;
            }
            if next <= after {
                // has_more without progress would pin the loop; treat
                // the relay as not converged this call.
                pull.stalled = true;
                break;
            }
            if pages >= GAP_SYNC_MAX_PAGES {
                // Page cap reached with more to pull: report the gap
                // so the next call pages on from the cursor.
                pull.stalled = true;
                break;
            }
            after = next;
        }
        self.note_inbound(&pull.events);
        Ok(pull)
    }

    /// A conversation's last sync unit: its gap flags re-checked over
    /// every relay the round pulled — not only the first: a
    /// blocked-then-unblocked relay is wherever the discovery order puts
    /// it, and its cursor is the one that carries the gap.
    pub fn finish_pull(
        &mut self,
        route: [u8; 32],
        relays: &[RelayInfo],
        merged: u32,
        stalled: bool,
    ) -> Result<(GapResolveSummary, Vec<ChatEvent>), ChatError> {
        let core = &mut self.core;
        let mut remaining = Vec::new();
        let mut seen_relays = std::collections::HashSet::new();
        for relay_id in relays.iter().map(|r| r.public_key) {
            if seen_relays.insert(relay_id) {
                remaining.extend(core.gap_events(&relay_id, std::slice::from_ref(&route))?);
            }
        }
        let gaps_remaining = !remaining.is_empty() || stalled;
        Ok((
            GapResolveSummary {
                merged,
                gaps_remaining,
            },
            remaining,
        ))
    }
}

/// What one submit round says about the message (acceptance 2026-11-28).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitVerdict {
    /// At least one relay took it, gave no usable receipt, or stayed
    /// silent: the send stands on its own feet.
    Open,
    /// Every relay answered with a definitive refusal, none took it.
    Refused,
}

/// Whether a submit answer is the relay's "not now" (`3006`): the peer
/// bucket is the one a burst of sends — or a finished upload — has just
/// spent. Not a verdict: rows stay R0 for the sweep, queued envelopes stay.
fn rate_limited(response: &MessageSubmitResponse) -> bool {
    response.error.as_ref().is_some_and(|err| err.code == ocn_core::OcnError::RateLimited.code())
}

/// Classify one submit round. `Some(code)` is a relay that answered with
/// that error, `None` a relay that accepted, gave no usable receipt, or
/// did not answer.
pub fn classify_round(answers: &[Option<u32>]) -> SubmitVerdict {
    if !answers.is_empty() && answers.iter().all(Option::is_some) {
        SubmitVerdict::Refused
    } else {
        SubmitVerdict::Open
    }
}

/// A refused round where every code says the ticket is no good
/// (INVALID_TICKET or TICKET_EXPIRED, V1.1-C spec §7): the relay set
/// agrees that this side cannot send, whatever the clock says.
pub fn ticket_answers_only(answers: &[Option<u32>]) -> bool {
    let invalid = ocn_core::OcnError::InvalidTicket.code();
    let expired = ocn_core::OcnError::TicketExpired.code();
    classify_round(answers) == SubmitVerdict::Refused
        && answers
            .iter()
            .all(|code| matches!(code, Some(code) if *code == invalid || *code == expired))
}

/// A ticket from before the route salt existed: no relay verifies it.
fn legacy_ticket(claims: &GroupAdmissionTicketClaims) -> bool {
    claims.route_salt.len() != 32
}

/// The wire payload of a kept outbound row, by `kind`: the "invite
/// accepted" notice has an empty body and a type of its own, everything
/// else is a Chat (2026-11-29).
fn payload_of_row(row: &ChatOutboundRow) -> ChatPayload {
    if row.kind == CHAT_ROW_KIND_INVITE_ACCEPTED {
        ChatPayload::invite_accepted()
    } else if row.kind == CHAT_ROW_KIND_GROUP_INVITE {
        // A card is re-sealed from its row (R0-R2 retry); a body that
        // does not decode goes as what it is — the peer drops it.
        GroupInviteRowBody::decode(row.body.as_slice())
            .ok()
            .and_then(|body| {
                <[u8; 32]>::try_from(body.target_group_id.as_slice())
                    .ok()
                    .map(|target| ChatPayload::group_invite(&target, &body.group_name))
            })
            .unwrap_or_else(|| ChatPayload::chat(&row.body))
    } else {
        ChatPayload::chat(&row.body)
    }
}

/// Whether a kept envelope can go out as is: sealed with the ticket in
/// effect, and young enough that a relay still holds it.
fn envelope_is_fresh(envelope: &MessageEnvelope, ticket: &GroupAdmissionTicket, now_ms: u64) -> bool {
    if envelope.admission_ticket.as_ref() != Some(ticket) {
        return false;
    }
    match MessageEnvelopeBody::decode(envelope.body_bytes.as_slice()) {
        Ok(body) => now_ms.saturating_sub(body.created_at_ms) < ENVELOPE_FRESH_MS,
        Err(_) => false,
    }
}

/// Await one submit round and read it: every verified receipt advances
/// the row (`on_submit_accepted`), and the answer of each relay is
/// returned in relay order — `Some(code)` for a refusal, `None` for an
/// acceptance, a receipt that did not verify, or no answer.
async fn collect_round_answers(
    core: &mut ChatCore,
    local_seq: u64,
    relays: &[RelayInfo],
    envelope: &MessageEnvelope,
    submits: Vec<impl std::future::Future<Output = Result<MessageSubmitResponse, ClientError>>>,
) -> Result<Vec<Option<u32>>, ChatError> {
    let mut verified_relays = std::collections::HashSet::new();
    let mut first = true;
    let mut answers = Vec::with_capacity(relays.len());
    for (info, result) in relays.iter().zip(futures::future::join_all(submits).await) {
        let Ok(response) = result else {
            answers.push(None);
            continue;
        };
        let accepted = response.status == SubmitStatus::Accepted as i32
            || response.status == SubmitStatus::Duplicate as i32;
        if !accepted {
            // A `3006` is "not now", not a refusal: the round stays open
            // and the sweep asks again.
            answers.push(if rate_limited(&response) { None } else { response.error.as_ref().map(|e| e.code) });
            continue;
        }
        answers.push(None);
        let Some(receipt) = response.receipt.as_ref() else {
            continue;
        };
        let Ok(receipt_body) = ocn_core::relay::verify_receipt(receipt, &info.public_key) else {
            continue;
        };
        let expected_peer_bytes = info.peer_id.to_bytes();
        if receipt_body.message_id != envelope.message_id
            || (receipt_body.relay_id.as_slice() != expected_peer_bytes.as_slice()
                && receipt_body.relay_id.as_slice() != info.public_key.as_slice())
        {
            continue;
        }
        if verified_relays.insert(info.public_key) {
            let _ = core.on_submit_accepted(local_seq, first)?;
            first = false;
        }
    }
    Ok(answers)
}

/// What one submit of the envelope at the head of the queue did (stability
/// batch spec §5.2, ruling P1).
#[derive(Debug, Default, PartialEq, Eq)]
pub struct SubmitOutcome {
    /// Whether the envelope LEFT the queue: when a relay took it (Accepted
    /// or Duplicate), or when the list is non-empty, at least one relay
    /// answered and none took it. It stays for a round with a relay when
    /// no relay is listed, or when no relay took it and at least one submit
    /// errored — including the mixed case of one relay refusing and another
    /// not answering.
    pub left: bool,
    /// The relays whose submit errored, in the order asked. A submit that
    /// errors names its relay: the caller skips each for the rest of its
    /// round (R3), so one unreachable relay stalls one envelope, not every
    /// one behind it. A relay that answers — Accepted, Duplicate or a
    /// refusal — is not in it, except for a `3006`: the relay asks to be
    /// asked later, so the envelope stays queued and the relay is skipped
    /// for the rest of the round like an unreachable one.
    pub errored: Vec<libp2p::PeerId>,
}

/// Submit the envelope at the head of the queue to every relay. See
/// `SubmitOutcome` for when it leaves the queue. A relay that took it is
/// fed back (R5): a pending commit's resend loop ends there.
async fn submit_one_envelope(
    core: &mut ChatCore,
    handle: &ClientHandle,
    relays: &[RelayInfo],
) -> SubmitOutcome {
    let Some(envelope) = core.pending_envelopes.first().cloned() else {
        return SubmitOutcome::default();
    };
    let mut taken = false;
    let mut errored = Vec::new();
    for info in relays {
        match handle.submit(info.peer_id, &envelope).await {
            Ok(response) if rate_limited(&response) => errored.push(info.peer_id),
            Ok(response) => {
                taken |= response.status == SubmitStatus::Accepted as i32
                    || response.status == SubmitStatus::Duplicate as i32;
            }
            Err(_) => errored.push(info.peer_id),
        }
    }
    if (relays.is_empty() || !errored.is_empty()) && !taken {
        return SubmitOutcome {
            left: false,
            errored,
        };
    }
    core.pending_envelopes.remove(0);
    if taken {
        if let Err(err) = core.on_envelope_accepted(&envelope) {
            tracing::warn!(error = ?err, "a taken commit stayed marked pending; the tick resends it harmlessly");
        }
    }
    SubmitOutcome {
        left: true,
        errored,
    }
}

/// Submit every queued envelope to every relay, one at a time, until the
/// queue is empty or an envelope finds no relay (then it waits for a
/// round that has one). Errors are swallowed as before — the pull
/// recovers — so the relays a submit errored on are not named upward.
async fn submit_pending_envelopes(core: &mut ChatCore, handle: &ClientHandle, relays: &[RelayInfo]) {
    while submit_one_envelope(core, handle, relays).await.left {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::attachment::{attachment_kind, ATTACHMENT_CHUNK_BYTES, ATTACHMENT_VERSION};
    use crate::attachment::{ATTACHMENT_FAIL_ALL_RELAYS, ATTACHMENT_FAIL_NO_LOCATION};
    use ocn_client::store::{ATTACHMENT_DOWNLOADING, ATTACHMENT_REMOTE};
    use ocn_core::envelope::build_envelope;
    use ocn_core::identity::RootIdentity;
    use ocn_core::ticket::{issue_ticket, verify_ticket};
    use ocn_proto::v1::{
        ContactRequestBody, GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole,
        MessageType, ProtocolVersion,
    };
    use ocn_proto::wire_sign::{domain_sha256, DOMAIN_MSG_ID};
    use crate::card::verify_identity_card;
    use crate::media::MediaError;

    const NOW: u64 = 1_800_000_000_000;
    /// A second DM with the same contact (one-conversation-per-contact).
    const GROUP_B: [u8; 32] = [0x46; 32];
    const GROUP: [u8; 32] = [7u8; 32];
    const ROUTE: [u8; 32] = [9u8; 32];

    fn service() -> MlsService {
        MlsService::open(ClientStore::open_in_memory().expect("store")).expect("service")
    }

    #[tokio::test]
    async fn open_existing_store_with_wrong_phrase_is_identity_mismatch() {
        // I3: a wrong-but-valid phrase over an existing store must fail
        // typed, leave the store intact, and keep the pinned fingerprint
        // untouched (a retry with the right phrase still works after).
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let (chat, mnemonic) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &db,
        )
        .await
        .unwrap();
        let right_phrase = mnemonic.unwrap().to_string();
        drop(chat);
        let wrong_phrase = crate::identity::generate_mnemonic().to_string();
        let err = ChatService::open(
            Some(wrong_phrase),
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &db,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ChatError::IdentityMismatch), "got {err:?}");
        // Store intact and still pinned to the original identity.
        assert!(db.exists());
        // The right phrase still opens after the refused attempt.
        let (chat, fresh) = ChatService::open(
            Some(right_phrase),
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &db,
        )
        .await
        .unwrap();
        assert!(fresh.is_none());
        drop(chat);
    }

    #[tokio::test]
    async fn open_fresh_store_ok_writes_fingerprint_legacy_self_heals() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let (chat, mnemonic) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &db,
        )
        .await
        .unwrap();
        let phrase = mnemonic.unwrap().to_string();
        drop(chat);
        // Fresh open pinned the store: the fingerprint file exists.
        let fp = crate::fingerprint::fingerprint_path(&db);
        assert!(fp.exists(), "open persists the identity fingerprint");
        // Legacy store (pre-binding): no fingerprint file -> any valid
        // phrase opens and the store gets bound to that identity.
        let legacy = dir.path().join("legacy.db");
        {
            let (chat, m) = ChatService::open(
                None,
                ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
                &legacy,
            )
            .await
            .unwrap();
            let legacy_phrase = m.unwrap().to_string();
            drop(chat);
            std::fs::remove_file(crate::fingerprint::fingerprint_path(&legacy)).unwrap();
            let other = crate::identity::generate_mnemonic().to_string();
            ChatService::open(
                Some(other),
                ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
                &legacy,
            )
            .await
            .unwrap_or_else(|e| panic!("legacy store must open unbound: {e:?}"));
            // Now bound to `other`: the original phrase no longer opens it.
            let err = ChatService::open(
                Some(legacy_phrase),
                ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
                &legacy,
            )
            .await
            .unwrap_err();
            assert!(matches!(err, ChatError::IdentityMismatch));
        }
        // Sanity on the happy path used above: same phrase reopens.
        let (_again, fresh) = ChatService::open(
            Some(phrase),
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &db,
        )
        .await
        .unwrap();
        assert!(fresh.is_none(), "restore path hands back no fresh mnemonic");
    }

    #[tokio::test]
    async fn import_backup_pins_target_to_the_backup_identity() {
        // The imported store must open with the backup's phrase and refuse
        // a different one — the fingerprint travels with the import logic.
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let (chat, mnemonic) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &db,
        )
        .await
        .unwrap();
        let phrase = mnemonic.unwrap().to_string();
        let out = dir.path().join("b.ocnbk");
        chat.export_backup(&out, crate::backup::BackupScope::Full).unwrap();
        drop(chat);
        let target = dir.path().join("imported.db");
        crate::backup::import_backup(&phrase, &out, &target).unwrap();
        let (_ok, fresh) = ChatService::open(
            Some(phrase),
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &target,
        )
        .await
        .unwrap();
        assert!(fresh.is_none());
        let other = crate::identity::generate_mnemonic().to_string();
        let err = ChatService::open(
            Some(other),
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &target,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ChatError::IdentityMismatch));
    }

    #[test]
    fn identity_mismatch_error_carries_no_phrase_or_key_material() {
        // R12: neither Debug nor Display of the new variant may render
        // anything derived from the phrase (it carries no payload at all).
        let err = ChatError::IdentityMismatch;
        let text = format!("{err:?} {err}");
        for word in ["abandon", "mnemonic", "secret", "seed"] {
            assert!(!text.contains(word), "{word} leaked: {text}");
        }
    }

    #[test]
    fn invite_next_due_sixty_on_success_ten_on_failure() {
        let now = std::time::Instant::now();
        // Never subscribed: not due yet, first subscribe is explicit.
        assert!(invite_next_due(None, false) > now);
        // Success tier: due 60s out.
        assert_eq!(
            invite_next_due(Some(now), false).duration_since(now).as_secs(),
            60
        );
        // Failure tier: due 10s out (retry sooner, no per-pick churn).
        assert_eq!(
            invite_next_due(Some(now), true).duration_since(now).as_secs(),
            10
        );
    }

    #[test]
    fn the_timeline_pages_back_from_its_newest_rows() {
        // Ten-thousand-record conversations (2026-12-06): the panel opens
        // on the newest page, the next page starts before the oldest row
        // of the last, and together the pages are the whole timeline.
        let core = fresh_core(31);
        let group = [4u8; 32];
        let mut seqs = Vec::new();
        for i in 0..7u8 {
            // Row 2 carries a picture, from a sender with a synced profile:
            // an older page reads the media and the name like the whole does.
            seqs.push(if i == 2 {
                core.store()
                    .chat_insert_outbound_media(
                        group,
                        [i; 32],
                        &ChatMediaRow { kind: 1, mime: "image/webp".into(), width: 300, height: 200, duration_ms: 0, bytes: vec![7; 32] },
                        4,
                        1_002,
                    )
                    .unwrap()
            } else {
                let body = format!("row {i}");
                core.store().chat_insert_outbound(group, [i; 32], body.as_bytes(), 4, 1_000 + u64::from(i)).unwrap()
            });
        }
        core.store().chat_set_row_sender_user_id(seqs[2], [2; 32]).unwrap();
        core.store()
            .chat_put_profile_if_absent(&ChatProfileRow {
                user_id: [2; 32],
                nickname: "Ada".into(),
                avatar: Some(vec![8; 16]),
                avatar_mime: Some("image/jpeg".into()),
                updated_at_ms: 77,
                received_at_ms: 1,
            })
            .unwrap();
        core.store().chat_insert_outbound([5u8; 32], [9u8; 32], b"another conversation", 4, 1).unwrap();

        let whole = core.timeline(group).unwrap();
        assert_eq!(whole.iter().map(|item| item.local_seq).collect::<Vec<_>>(), seqs);

        // The newest three, oldest first.
        let first = core.timeline_page(group, None, 3).unwrap();
        assert_eq!(first.iter().map(|item| item.local_seq).collect::<Vec<_>>(), seqs[4..]);
        assert_eq!(first[2].body, b"row 6");
        // The page before the first page's oldest row, then the rest.
        let second = core.timeline_page(group, Some(first[0].local_seq), 3).unwrap();
        assert_eq!(second.iter().map(|item| item.local_seq).collect::<Vec<_>>(), seqs[1..4]);
        let third = core.timeline_page(group, Some(second[0].local_seq), 3).unwrap();
        assert_eq!(third.iter().map(|item| item.local_seq).collect::<Vec<_>>(), seqs[..1]);
        // Nothing before the first row; nothing in a conversation without history.
        assert!(core.timeline_page(group, Some(seqs[0]), 3).unwrap().is_empty());
        assert!(core.timeline_page([6u8; 32], None, 50).unwrap().is_empty());

        // A paged item reads like the same row of the whole timeline; the
        // older page's media row carries its picture facts and its sender's
        // name and avatar stamp.
        for (paged, every) in second.iter().zip(&whole[1..]) {
            assert_eq!(paged.body, every.body);
            assert_eq!((paged.state, paged.inbound, paged.acks), (every.state, every.inbound, every.acks));
            assert_eq!((paged.sender_user_id, &paged.sender_name), (every.sender_user_id, &every.sender_name));
            assert_eq!(paged.sender_avatar_updated_at_ms, every.sender_avatar_updated_at_ms);
            assert_eq!(paged.media, every.media);
        }
        let picture = second.iter().find(|item| item.local_seq == seqs[2]).unwrap();
        assert_eq!((picture.media.as_ref().map(|m| m.mime.as_str()), picture.sender_name.as_deref()), (Some("image/webp"), Some("Ada")));
        assert_eq!(picture.sender_avatar_updated_at_ms, Some(77));

        // The list's preview is the last row alone.
        let last = core.timeline_last(group).unwrap().unwrap();
        assert_eq!((last.local_seq, last.body.clone()), (seqs[6], b"row 6".to_vec()));
        assert!(core.timeline_last([6u8; 32]).unwrap().is_none());
    }

    #[test]
    fn resend_skips_expired_pending_invites() {
        // Row older than INVITE_TTL_MS must not be resent; fresh row must.
        let core = fresh_core(31);
        core.store().chat_upsert_pending_invite(&ChatPendingInviteRow {
            group_id: [4u8; 32],
            invite_route_id: [9u8; 32],
            peer_user_id: [1u8; 32],
            mls_payload: vec![7u8; 10],
            invite_ticket: Vec::new(),
            created_at_ms: NOW - INVITE_TTL_MS - 1, // expired
            sender_card: Vec::new(),
        }).unwrap();
        core.store().chat_upsert_pending_invite(&ChatPendingInviteRow {
            group_id: [5u8; 32],
            invite_route_id: [9u8; 32],
            peer_user_id: [1u8; 32],
            mls_payload: vec![8u8; 10],
            invite_ticket: Vec::new(),
            created_at_ms: NOW - 1, // fresh
            sender_card: Vec::new(),
        }).unwrap();
        let due: Vec<[u8; 32]> = pending_invites_due_for_resend(&core, NOW)
            .unwrap().iter().map(|r| r.group_id).collect();
        assert_eq!(due, vec![[5u8; 32]], "expired row skipped, fresh row kept");
    }

    #[test]
    fn timeline_merges_directions_by_sender_presence() {
        // fresh_core opens an in-memory MlsService; write rows directly.
        let core = fresh_core(31);
        let store = core.store();
        let out = store.chat_insert_outbound(
            [4u8; 32], [1u8; 32], b"sent", crate::state::STATE_R0, NOW).unwrap();
        let _inb = store.chat_insert_inbound(
            [4u8; 32], [2u8; 32], b"got", &[99u8; 32], NOW + 1).unwrap();
        // Ack the outbound row twice via the existing ack-writing path
        // (idempotent per member): the timeline must surface the count.
        assert!(store.chat_add_ack([1u8; 32], [7u8; 32]).unwrap());
        assert!(!store.chat_add_ack([1u8; 32], [7u8; 32]).unwrap(), "duplicate ack");
        assert!(store.chat_add_ack([1u8; 32], [8u8; 32]).unwrap());
        let items = core.timeline([4u8; 32]).unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].local_seq, out);
        assert!(!items[0].inbound, "outbound row: sender_device_pk is NULL");
        assert_eq!(items[0].body, b"sent".to_vec());
        assert_eq!(items[0].acks, 2, "outbound row carries its ack count");
        assert!(items[1].inbound, "inbound row: sender_device_pk present");
        assert_eq!(items[1].state, 4, "inbound lands as R4/delivered");
        assert_eq!(items[1].acks, 0, "inbound rows collect no acks");
    }

    fn ocn_net_peer_id_bytes(pk: &[u8; 32]) -> Vec<u8> {
        ocn_net::peer_id_from_ed25519(pk)
            .expect("32-byte ed25519 key always yields a PeerId")
            .to_bytes()
            .to_vec()
    }

    /// A creates the group and invites B; both return wrapped in ChatCore.
    /// The whole flow uses the ChatIdentity devices (NOT separate Member
    /// fixtures): ChatCore signs with identity.device, so the group's leaf
    /// credentials must come from the same identities.
    fn dm_pair() -> (ChatCore, ChatCore, [u8; 32], [u8; 32]) {
        let ia = crate::identity::identity_from_secret([11u8; 32]);
        let ib = crate::identity::identity_from_secret([12u8; 32]);
        let route_ids = ocn_core::route::derive_route(&GROUP, &[3u8; 32], &ia.root.public_key());
        let cred_a = OcnSigner::credential(&ia.root.user_id(), &ia.device);
        let cred_b = OcnSigner::credential(&ib.root.user_id(), &ib.device);
        let mut a = service();
        let mut b = service();
        let sa = OcnSigner::new(&ia.device);
        let sb = OcnSigner::new(&ib.device);
        a.create_group(&sa, &cred_a, GROUP, route_ids.route_id, [3u8; 32]).expect("create");
        let prepared = b.prepare_key_package(&sb, &cred_b).expect("prepare");
        let pack = a
            .invite(&sa, GROUP, &prepared.key_package, &ticket_for(&ia.root, &ib, &route_ids))
            .expect("invite");
        let welcome = welcome_envelope(&ia, &route_ids, pack);
        let handled = b
            .handle_envelope(&welcome, &ia.device.public_key())
            .expect("b joins");
        assert!(matches!(handled, Handled::JoinCompleted { .. }));
        a.set_route_ticket(GROUP, ticket_for(&ia.root, &ia, &route_ids)).expect("own ticket");
        let ua = ia.root.user_id();
        let ub = ib.root.user_id();
        (ChatCore::new(a, ia), ChatCore::new(b, ib), ua, ub)
    }

    fn member(seed: u8) -> ocn_core::mls::OcnMember {
        ocn_core::mls::OcnMember {
            user_id: [seed; 32],
            device_public_key: [seed.wrapping_add(100); 32],
            leaf_index: 0,
        }
    }

    #[test]
    fn session_fingerprint_ignores_roster_order_and_repeated_members() {
        let a = member(1);
        let mut b = member(2);
        b.leaf_index = 7;
        assert_eq!(session_fingerprint_of(&[a, b]), session_fingerprint_of(&[b, a]));
        assert_eq!(
            session_fingerprint_of(&[a, b]),
            session_fingerprint_of(&[a, b, a]),
            "a repeated member adds nothing"
        );
    }

    #[test]
    fn session_fingerprint_moves_with_a_new_member_or_a_new_device_key() {
        let (a, b) = (member(1), member(2));
        let dm = session_fingerprint_of(&[a, b]);
        assert_ne!(dm, session_fingerprint_of(&[a, b, member(3)]), "someone else joined");
        let mut rotated = b;
        rotated.device_public_key = [9; 32];
        assert_ne!(dm, session_fingerprint_of(&[a, rotated]), "a device key was replaced");
        let mut other_user = b;
        other_user.user_id = [8; 32];
        assert_ne!(dm, session_fingerprint_of(&[a, other_user]));
    }

    #[test]
    fn session_fingerprint_is_domain_separated() {
        // The same bytes hashed without the session domain must differ:
        // identities and message ids use this hash function too.
        let members = [member(1), member(2)];
        let mut bare = Sha256::new();
        for m in &members {
            bare.update(m.user_id);
            bare.update(m.device_public_key);
        }
        let unseparated: [u8; 32] = bare.finalize().into();
        assert_ne!(session_fingerprint_of(&members), unseparated);
    }

    #[test]
    fn session_fingerprint_agrees_on_both_sides_of_a_dm() {
        let (a, b, _ua, _ub) = dm_pair();
        assert_eq!(
            a.session_fingerprint(GROUP).expect("a's roster"),
            b.session_fingerprint(GROUP).expect("b's roster")
        );
    }

    #[test]
    fn session_fingerprint_names_a_group_this_service_does_not_hold() {
        let a = fresh_core(21);
        assert!(matches!(
            a.session_fingerprint([4u8; 32]),
            Err(ChatError::Mls(ServiceError::UnknownGroup))
        ));
    }

    #[test]
    fn session_fingerprint_matches_once_the_peer_has_joined() {
        // A offers a card, B scans it. B creates the group and invites
        // A's key package, so B's roster already names both devices; A
        // holds no group until the Welcome is processed. Until then there
        // is nobody to compare with, which is why the contact card says
        // "generated once the contact accepts" for a pending invite.
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&[]).expect("card").encode();
        let (_applied, welcome, _targets) =
            b.add_contact_from_qr(&card, NOW, [4u8; 32], [5u8; 32]).expect("add contact");
        let before = b.session_fingerprint([4u8; 32]).expect("the inviter's roster");
        assert_ne!(before, session_fingerprint_of(&[]), "the inviter is in it");
        assert!(a.session_fingerprint([4u8; 32]).is_err(), "the joiner holds no group yet");
        a.receive_envelope(&welcome).expect("a joins");
        let established = b.session_fingerprint([4u8; 32]).expect("both joined");
        assert_eq!(
            established,
            a.session_fingerprint([4u8; 32]).expect("the joiner's roster")
        );
        // The inviter's digest did not move: it named A's device from the
        // invite on, so what A compares against is what B had all along.
        assert_eq!(before, established);
    }

    fn ticket_for(
        issuer: &RootIdentity,
        identity: &crate::identity::ChatIdentity,
        route_ids: &ocn_core::route::RouteIds,
    ) -> GroupAdmissionTicket {
        issue_ticket(
            issuer,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: route_ids.route_id.to_vec(),
                member_user_id: identity.root.user_id().to_vec(),
                member_device_id: identity.device.public_key().to_vec(),
                member_peer_id: ocn_net_peer_id_bytes(&identity.device.public_key()),
                member_device_public_key: identity.device.public_key().to_vec(),
                role: GroupRole::Member as i32,
                // A year from the wall clock, never a fixed date: the send
                // gate reads this expiry against the wall clock.
                valid_from_ms: now_ms() - 1_000,
                expires_at_ms: now_ms() + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS,
                epoch_min: 0,
                epoch_max: 100,
                permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
                route_salt: route_ids.route_salt.to_vec(),
                ..Default::default()
            },
        )
    }

    fn welcome_envelope(
        inviter: &crate::identity::ChatIdentity,
        route_ids: &ocn_core::route::RouteIds,
        pack: Vec<u8>,
    ) -> MessageEnvelope {
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: route_ids.route_id.to_vec(),
            sender_peer_id: ocn_net_peer_id_bytes(&inviter.device.public_key()),
            sender_device_id: inviter.device.public_key().to_vec(),
            epoch: 1,
            message_type: MessageType::MlsWelcome as i32,
            created_at_ms: NOW,
            ttl_seconds: 600,
            mls_payload: pack,
            sender_card: Vec::new(),
        };
        build_envelope(&inviter.device, &body, ticket_for(&inviter.root, inviter, route_ids))
    }

    #[test]
    fn send_message_creates_r0_and_envelope() {
        let (mut a, _b, _ua, _ub) = dm_pair();
        let (seq, env, _t) = a.send_message(GROUP, b"hi").expect("send");
        let row = a.store().chat_get_outbound(seq).expect("store").expect("row");
        assert_eq!(row.state, crate::state::STATE_R0);
        assert_eq!(row.body, b"hi");
        assert_eq!(row.group_id, GROUP);
        // mls_payload is MLS ciphertext (decrypted only by group members);
        // payload correctness is asserted end-to-end in the receive test.
        // Envelope identity must match the stored row for ack referencing.
        assert_eq!(env.message_id.as_slice(), &row.message_id);
    }

    #[test]
    fn receive_persists_and_auto_acks_then_r4() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        // A year on the fixture ticket: outside the renewal window, so a
        // Chat queues no ticket request here, only the ack and the profile
        // request.
        let (seq, env, _t) = a.send_message(GROUP, b"hello").expect("send");
        // B receives: chat events, auto-ack queued.
        let events = b.receive_envelope(&env).expect("receive");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { inbound: true, .. })));
        let inbound_seq = events
            .iter()
            .find_map(|e| match e {
                ChatEvent::MessageNew { local_seq, .. } => Some(*local_seq),
                _ => None,
            })
            .expect("MessageNew carries local_seq");
        assert_eq!(
            b.store().chat_get_outbound(inbound_seq).unwrap().unwrap().body,
            b"hello"
        );
        let acks = b.take_pending_envelopes();
        assert_eq!(acks.len(), 2, "auto-ack queued, then the profile request");
        // A receives B's ack: R4.
        let events_a = a.receive_envelope(&acks[0]).expect("a gets ack");
        assert!(events_a
            .iter()
            .any(|e| matches!(e, ChatEvent::AckCount { acks: 1, message_id, .. }
                if *message_id == a.store().chat_get_outbound(seq).unwrap().unwrap().message_id)));
        let row = a.store().chat_get_outbound(seq).expect("store").expect("row");
        assert_eq!(row.state, crate::state::STATE_R4, "first ack reaches R4");
    }

    #[test]
    fn ack_for_unknown_message_persists_without_error() {
        // Review Focus 3: ack arriving before/outliving its message row must
        // not be dropped nor error the receive loop.
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let ack = ChatPayload::ack([42u8; 32], b.identity.device.public_key()).encode();
        let ticket = {
            // Build the ack envelope through B's own send path machinery:
            // simplest is send_message then swap the payload — instead we
            // craft one directly with B's device + the group ticket A knows.
            let signer = OcnSigner::new(&b.identity.device);
            let body = b
                .mls
                .send_application(&signer, GROUP, &ack, None)
                .expect("b seals ack payload");
            let epoch = b.mls.epoch(GROUP).expect("epoch");
            let full = ocn_proto::v1::MessageEnvelopeBody {
                version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
                route_id: b.route_of_group(GROUP).unwrap().to_vec(),
                sender_peer_id: ocn_net_peer_id_bytes(&b.identity.device.public_key()),
                sender_device_id: b.identity.device.public_key().to_vec(),
                epoch,
                message_type: MessageType::MlsApplication as i32,
                created_at_ms: NOW,
                ttl_seconds: 600,
                mls_payload: body,
                sender_card: Vec::new(),
            };
            let t = b.mls.current_route_ticket(GROUP).expect("ticket");
            build_envelope(&b.identity.device, &full, t)
        };
        let events = a.receive_envelope(&ack_envelope_ref(&ticket)).expect("ack first");
        // No outbound row for [42;32] on A: ack persists in chat_acks, no
        // events reference it.
        assert_eq!(a.store().chat_count_acks([42u8; 32]).expect("count"), 1);
        assert!(events.is_empty());
        // When A actually learns of the message later the ack is already
        // counted (no loss): insert a matching row and ack again -> dedup.
        let seq = a
            .store()
            .chat_insert_outbound(GROUP, [42u8; 32], b"late-known", crate::state::STATE_R0, NOW)
            .expect("insert late row");
        let _ = a
            .store()
            .chat_add_ack([42u8; 32], b.identity.device.public_key());
        assert_eq!(a.store().chat_count_acks([42u8; 32]).expect("count"), 1, "idempotent");
        let _ = seq;
    }

    fn ack_envelope_ref(env: &MessageEnvelope) -> MessageEnvelope {
        env.clone()
    }

    /// Seal an arbitrary chat payload as an MLS application message from
    /// `core`'s device (used to craft forged/malformed acks).
    fn seal_from(core: &mut ChatCore, payload: &[u8]) -> MessageEnvelope {
        let signer = OcnSigner::new(&core.identity.device);
        let mls_payload = core
            .mls
            .send_application(&signer, GROUP, payload, None)
            .expect("seal");
        let full = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: core.route_of_group(GROUP).unwrap().to_vec(),
            sender_peer_id: ocn_net_peer_id_bytes(&core.identity.device.public_key()),
            sender_device_id: core.identity.device.public_key().to_vec(),
            epoch: core.mls.epoch(GROUP).expect("epoch"),
            message_type: MessageType::MlsApplication as i32,
            created_at_ms: NOW,
            ttl_seconds: 600,
            mls_payload,
            sender_card: Vec::new(),
        };
        let t = core.mls.current_route_ticket(GROUP).expect("ticket");
        build_envelope(&core.identity.device, &full, t)
    }

    #[test]
    fn forged_ack_member_is_attributed_to_authenticated_sender() {
        // Final review Important 4: the payload's ack_member is a claim;
        // the MLS-authenticated sender is the truth. A member forging an
        // ack in another's name must not pollute chat_acks.
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let (seq, _env, _t) = a.send_message(GROUP, b"m").expect("send");
        let message_id: [u8; 32] = a
            .store()
            .chat_get_outbound(seq)
            .unwrap()
            .unwrap()
            .message_id
            .as_slice()
            .try_into()
            .unwrap();
        let forged = ChatPayload {
            kind: Some(Kind::Ack(crate::chat_payload::DeliveryAck {
                ref_message_id: message_id.to_vec(),
                ack_member: vec![9u8; 32],
            })),
        }
        .encode();
        let ack = seal_from(&mut b, &forged);
        a.receive_envelope(&ack).expect("receive must not error");
        let acks = a.store().chat_list_acks(message_id).expect("acks");
        assert_eq!(acks.len(), 1);
        assert_eq!(
            acks[0], b.identity.device.public_key(),
            "ack attributed to the MLS-authenticated sender, not the payload claim"
        );
        assert_ne!(acks[0], [9u8; 32]);
    }

    #[test]
    fn malformed_ack_fields_are_dropped_not_errored() {
        // Final review Important 2: pre-MLS/payload decode garbage must not
        // error the pump. A well-formed envelope whose ack payload carries
        // a non-32B ref_message_id is dropped silently.
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let bad = ChatPayload {
            kind: Some(Kind::Ack(crate::chat_payload::DeliveryAck {
                ref_message_id: vec![0u8; 31],
                ack_member: vec![0u8; 32],
            })),
        }
        .encode();
        let ack = seal_from(&mut b, &bad);
        let events = a.receive_envelope(&ack).expect("must not error the pump");
        assert!(events.is_empty());
    }

    #[test]
    fn garbage_envelope_bytes_are_dropped_not_errored() {        // Final review Important 2: attacker-controlled envelope bytes hit
        // MessageEnvelopeBody::decode first — that must drop, not error.
        let (mut a, _b, _ua, _ub) = dm_pair();
        let env = MessageEnvelope {
            body_bytes: b"\xff\xff\xffgarbage".to_vec(),
            ..Default::default()
        };
        assert!(a.receive_envelope(&env).expect("no error").is_empty());

        // Decodable body with a short sender_device_id: dropped too.
        let short = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: ROUTE.to_vec(),
            sender_peer_id: vec![],
            sender_device_id: vec![7u8; 31],
            epoch: 0,
            message_type: MessageType::MlsApplication as i32,
            created_at_ms: NOW,
            ttl_seconds: 600,
            mls_payload: vec![],
            sender_card: Vec::new(),
        };
        let env2 = MessageEnvelope {
            body_bytes: short.encode_to_vec(),
            ..Default::default()
        };
        assert!(a.receive_envelope(&env2).expect("no error").is_empty());
    }

    #[test]
    fn inbound_rows_carry_sender_outbound_rows_do_not() {
        // Final review Important 1: persisted history must distinguish
        // sent from received across restarts — the row's sender column is
        // the only durable record of direction.
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let (seq, env, _t) = a.send_message(GROUP, b"hi").expect("send");
        let events = b.receive_envelope(&env).expect("receive");
        let inbound_seq = events
            .iter()
            .find_map(|e| match e {
                ChatEvent::MessageNew { local_seq, .. } => Some(*local_seq),
                _ => None,
            })
            .expect("MessageNew carries local_seq");
        let inbound = b.store().chat_get_outbound(inbound_seq).unwrap().unwrap();
        assert_eq!(inbound.state, crate::state::STATE_R4);
        assert_eq!(
            inbound.sender_device_pk.as_deref(),
            Some(a.identity.device.public_key().as_slice()),
            "inbound row records the peer's device key"
        );
        let own = a.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!(own.sender_device_pk, None, "own sends carry no sender");
    }

    #[test]
    fn garbage_application_payload_is_dropped_silently() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let (_seq, env, _t) = a.send_message(GROUP, b"real").expect("send");
        // Rebuild the envelope with garbage MLS payload but valid framing.
        let mut body = MessageEnvelopeBody::decode(env.body_bytes.as_slice()).expect("body");
        body.mls_payload = b"\xff\xff\xff".to_vec();
        let signer = OcnSigner::new(&a.identity.device);
        let t = a.mls.current_route_ticket(GROUP).expect("ticket");
        let bad = build_envelope(&a.identity.device, &body, t);
        let _ = &signer;
        let events = b.receive_envelope(&bad).expect("no error");
        assert!(events.is_empty(), "garbage must not error nor emit events");
        assert!(b.take_pending_envelopes().is_empty());
    }

    #[test]
    fn duplicate_ack_is_idempotent() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let (seq, env, _t) = a.send_message(GROUP, b"m").expect("send");
        let _ = b.receive_envelope(&env).expect("b receives");
        for ack in b.take_pending_envelopes() {
            // Same ack replayed twice (relay dedup failure simulation).
            let _ = a.receive_envelope(&ack.clone()).expect("ack 1");
            let events = a.receive_envelope(&ack).expect("ack 2");
            assert!(!events
                .iter()
                .any(|e| matches!(e, ChatEvent::AckCount { acks, .. } if *acks != 1)));
        }
        assert_eq!(a.store().chat_count_acks(env_message_id(&env)).expect("count"), 1);
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!(row.state, crate::state::STATE_R4);
    }

    fn env_message_id(env: &MessageEnvelope) -> [u8; 32] {
        let mut id = [0u8; 32];
        id.copy_from_slice(&env.message_id);
        id
    }

    #[test]
    fn relay_receipts_drive_r1_r2_via_on_submit_accepted() {
        let (mut a, _b, _ma, _mb) = dm_pair();
        let (seq, _env, _t) = a.send_message(GROUP, b"m").expect("send");
        assert!(a.on_submit_accepted(seq, true).expect("first").is_some());
        assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R1);
        // duplicate first receipt must not advance twice
        assert!(a.on_submit_accepted(seq, true).expect("dup").is_none());
        assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R1);
        assert!(a.on_submit_accepted(seq, false).expect("second").is_some());
        assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R2);
    }

    #[test]
    fn message_id_verifies_against_body_hash() {
        // Sanity: envelopes carry domain_sha256(DOMAIN_MSG_ID, body_bytes) —
        // ChatCore relies on it for ack referencing.
        let (mut a, _b, _ma, _mb) = dm_pair();
        let (_seq, env, _t) = a.send_message(GROUP, b"x").expect("send");
        assert_eq!(env.message_id, domain_sha256(DOMAIN_MSG_ID, &env.body_bytes));
    }

    fn fresh_core(seed: u8) -> ChatCore {
        // Tests feed a Welcome straight into receive_envelope and expect a
        // join (ruling P10): the behaviour before 2026-11-29, opted into
        // here. The product default is Manual; `manual_pair` asks for it.
        let mut core = ChatCore::new(service(), crate::identity::identity_from_secret([seed; 32]));
        core.set_invite_policy(InvitePolicy::Auto);
        core
    }

    #[test]
    fn send_message_self_mints_when_no_cached_ticket() {
        // Ticket persistence shipped mid-M5.3: rows written before it reload
        // with no cached route ticket, and the first send after restart
        // failed with "no cached route ticket for the commit envelope".
        // The relay gate accepts any self-consistent ticket on the
        // submitted route (see route_ticket_claims_the_target_route_not_
        // our_own), so the sender recovers by minting a fresh one for the
        // group's route instead of failing.
        let identity = crate::identity::identity_from_secret([21u8; 32]);
        let route_ids = ocn_core::route::derive_route(&GROUP, &[3u8; 32], &identity.root.public_key());
        let credential =
            OcnSigner::credential(&identity.root.user_id(), &identity.device);
        let mut mls = service();
        let signer = OcnSigner::new(&identity.device);
        mls.create_group(&signer, &credential, GROUP, route_ids.route_id, [3u8; 32])
            .expect("create");
        // Deliberately NO set_route_ticket: the cache is empty.
        let mut core = ChatCore::new(mls, identity);
        let (seq, _envelope, ticket) =
            core.send_message(GROUP, b"hi").expect("send self-mints a ticket");
        assert_eq!(seq, 1);
        let claims =
            GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice()).unwrap();
        assert_eq!(claims.route_id, route_ids.route_id.to_vec());
        assert_eq!(claims.route_salt, route_ids.route_salt.to_vec());
        // The minted ticket is cached (and persisted) for later sends.
        assert!(core.mls.current_route_ticket(GROUP).is_ok());
        let (_seq2, _env2, ticket2) =
            core.send_message(GROUP, b"again").expect("second send uses cache");
        // Same ticket object comes back: no re-mint churn per message.
        assert_eq!(ticket2.claims_bytes, ticket.claims_bytes);
    }

    #[tokio::test]
    async fn contacts_only_export_through_the_service_restores_without_history() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("a.db");
        let (svc, mnemonic) = ChatService::open(
            None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db).await.unwrap();
        let phrase = mnemonic.expect("mnemonic from open");
        svc.core()
            .store()
            .chat_upsert_conversation(&ocn_client::store::ChatConversationRow {
                group_id: GROUP,
                kind: "dm".into(),
                display_name: Some("ab12".into()),
                note: None,
                pending_peer: false,
                created_at_ms: NOW,
                peer_user_id: None,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();
        svc.core()
            .store()
            .chat_insert_outbound(GROUP, [7u8; 32], b"hello", crate::state::STATE_R1, NOW)
            .unwrap();
        let out = dir.path().join("lite.ocnbk");

        // The live service's connection can pin the WAL; retry once quiet.
        let scope = crate::backup::BackupScope::ContactsOnly;
        let exported = match svc.export_backup(&out, scope) {
            Ok(exported) => exported,
            Err(_) => {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                svc.export_backup(&out, scope).expect("export after quiet retry")
            }
        };

        assert_eq!(exported.path, out);
        let target = dir.path().join("b.db");
        crate::backup::import_backup(&phrase.to_string(), &out, &target).unwrap();
        let store = ocn_client::store::ClientStore::open(&target).unwrap();
        assert!(store.chat_get_conversation(GROUP).unwrap().is_some(), "the contact survives");
        assert!(store.chat_list_outbound(GROUP).unwrap().is_empty(), "the history does not");
    }

    #[tokio::test]
    async fn export_backup_wraps_root_secret_and_store_path() {
        // ChatService-level wrapper is exercised headless via ChatCore-level
        // plumbing: open a service over a temp dir, export, re-import into a
        // second path, reopen. (Uses the real BackupService round-trip.)
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("a.db");
        let (svc, mnemonic) = ChatService::open(
            None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db).await.unwrap();
        let phrase = mnemonic.expect("mnemonic from open");
        let out = dir.path().join("a.ocnbk");
        // The live service's connection can pin the WAL; retry once quiet.
        let exported = match svc.export_backup(&out, crate::backup::BackupScope::Full) {
            Ok(exported) => exported,
            Err(_) => {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                svc.export_backup(&out, crate::backup::BackupScope::Full)
                    .expect("export after quiet retry")
            }
        };
        assert!(exported.bytes > 0, "plaintext db size reported");
        let target = dir.path().join("b.db");
        crate::backup::import_backup(&phrase.to_string(), &out, &target).unwrap();
        let (_svc2, restored) = ChatService::open(
            Some(phrase.to_string()),
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &target,
        )
        .await
        .unwrap();
        assert!(restored.is_none(), "restore path hands back no fresh mnemonic");
    }

    #[test]
    fn tracked_receive_flags_mls_processing_failure() {
        // Gap recovery must know when MLS processing of an envelope failed:
        // handle_envelope un-burns the dedup id so the envelope stays
        // replayable, and resolve_gap must not advance the cursor past it.
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let (_seq, env, _t) = a.send_message(GROUP, b"m").expect("send");
        let (events, failed) = b.receive_envelope_tracked(&env).expect("tracked");
        assert!(!failed, "good envelope reports no failure");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })));
        // Valid framing, garbage MLS payload: MLS processing fails and the
        // dedup id is un-burned — the failure must be observable.
        let mut body = MessageEnvelopeBody::decode(env.body_bytes.as_slice()).unwrap();
        body.mls_payload = b"\xff\xff\xff".to_vec();
        let ticket = a.mls.current_route_ticket(GROUP).unwrap();
        let bad = build_envelope(&a.identity.device, &body, ticket);
        let (events, failed) = b.receive_envelope_tracked(&bad).expect("tracked");
        assert!(failed, "MLS processing failure is reported");
        assert!(events.is_empty());
        // Un-burned id: a retry reaches MLS again instead of being
        // swallowed as a duplicate (transient failures heal on retry).
        let (_, failed_again) = b.receive_envelope_tracked(&bad).expect("retry");
        assert!(failed_again, "retry still reaches MLS processing");
    }

    #[test]
    fn gap_events_reports_only_gapped_routes() {
        use ocn_client::store::CursorRecord;
        const ROUTE_A: [u8; 32] = [0x61; 32];
        const ROUTE_B: [u8; 32] = [0x62; 32];
        const RELAY: [u8; 32] = [1; 32];

        let mut store = ClientStore::open_in_memory().expect("store");
        store
            .upsert_cursor(&CursorRecord {
                relay_id: RELAY.to_vec(),
                route_id: ROUTE_A.to_vec(),
                sync_id: vec![2; 16],
                high_watermark: 10,
                scan_sequence: 9,
                sync_complete: false,
                cache_gap: true,
                gap_through_sequence: Some(9),
                updated_at_ms: NOW,
            })
            .expect("cursor A");
        store
            .upsert_cursor(&CursorRecord {
                relay_id: RELAY.to_vec(),
                route_id: ROUTE_B.to_vec(),
                sync_id: vec![2; 16],
                high_watermark: 30,
                scan_sequence: 30,
                sync_complete: true,
                cache_gap: false,
                gap_through_sequence: None,
                updated_at_ms: NOW,
            })
            .expect("cursor B");
        let mut mls = MlsService::open(store).expect("service");
        let identity = crate::identity::identity_from_secret([31; 32]);
        let signer = OcnSigner::new(&identity.device);
        let credential = OcnSigner::credential(&identity.root.user_id(), &identity.device);
        mls.create_group(&signer, &credential, GROUP, ROUTE_A, [6; 32])
            .expect("group");
        let core = ChatCore::new(mls, identity);

        let events = core.gap_events(&RELAY, &[ROUTE_A, ROUTE_B]).expect("gap events");
        assert_eq!(events.len(), 1, "only the gapped route reports");
        assert!(matches!(
            events[0],
            ChatEvent::GapDetected { group_id: GROUP, through_sequence: 9 }
        ));
    }

    #[tokio::test]
    async fn resolve_gap_hands_the_replayed_gap_back_as_an_event() {
        use ocn_client::store::CursorRecord;
        use libp2p::PeerId;
        // A relay that purged messages the client never scanned answers the
        // sync with cache_gap. resolve_gap must hand that back as a
        // GapDetected event: the sync tick forwards its events to the UI,
        // which is the only way the gap bar ever appears (spec §3 gap).
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("gap.db");
        let (mut svc, _mnemonic) =
            ChatService::open(None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db)
                .await
                .unwrap();
        let identity = crate::identity::identity_from_secret([11u8; 32]);
        let route_ids = ocn_core::route::derive_route(&GROUP, &[3u8; 32], &identity.root.public_key());
        let mut store = ClientStore::open_in_memory().expect("store");
        store
            .upsert_cursor(&CursorRecord {
                // No relay in the list: the gap re-check keys on the zero id.
                relay_id: [0u8; 32].to_vec(),
                route_id: route_ids.route_id.to_vec(),
                sync_id: vec![2; 16],
                high_watermark: 10,
                scan_sequence: 10,
                sync_complete: true,
                cache_gap: true,
                gap_through_sequence: Some(9),
                updated_at_ms: NOW,
            })
            .expect("cursor");
        let mut mls = MlsService::open(store).expect("service");
        let signer = OcnSigner::new(&identity.device);
        let credential = OcnSigner::credential(&identity.root.user_id(), &identity.device);
        mls.create_group(&signer, &credential, GROUP, route_ids.route_id, [3u8; 32])
            .expect("group");
        mls.set_route_ticket(GROUP, ticket_for(&identity.root, &identity, &route_ids))
            .expect("ticket");
        svc.core = ChatCore::new(mls, identity);

        // The relay is unreachable, so the pass syncs nothing and only the
        // closing re-check sees the seeded cursor.
        let relay = RelayInfo { peer_id: PeerId::random(), public_key: [0u8; 32], lan: false };
        let (summary, events) = svc.resolve_gap(GROUP, &[relay]).await.expect("resolve");

        assert!(summary.gaps_remaining, "the purged range is still missing");
        assert!(
            events.iter().any(|e| matches!(
                e,
                ChatEvent::GapDetected { group_id: GROUP, through_sequence: 9 }
            )),
            "the gap must reach the caller as an event, got {events:?}"
        );
    }

    #[test]
    fn merge_relay_views_dedupes_discovered_and_prefs() {
        use ocn_client::store::RelayPrefRow;
        let discovered = vec![
            RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [1; 32], lan: false },
            RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [2; 32], lan: true },
        ];
        let prefs = vec![
            RelayPrefRow { peer_id: [1; 32], label: Some("home".into()), blocked: true, added_at_ms: 1 },
            RelayPrefRow { peer_id: [3; 32], label: None, blocked: false, added_at_ms: 2 },
        ];
        let views = merge_relay_views(&discovered, &prefs);
        assert_eq!(views.len(), 3, "discovered ∪ prefs, deduped by key");
        let known = views.iter().find(|v| v.peer_id == [1; 32]).expect("merged row");
        assert_eq!(known.label.as_deref(), Some("home"));
        assert!(known.blocked);
        assert!(!known.lan, "a DHT relay is not tagged as LAN");
        assert_eq!(known.rtt_ms, None, "rtt is probed separately, never persisted");
        let fresh = views.iter().find(|v| v.peer_id == [2; 32]).expect("discovered-only row");
        assert_eq!(fresh.label, None);
        assert!(!fresh.blocked);
        assert!(fresh.lan, "docs/13 §9.2: an mDNS relay carries the LAN tag into the panel");
        let saved = views.iter().find(|v| v.peer_id == [3; 32]).expect("pref-only row kept");
        assert!(!saved.lan, "a saved-but-unseen relay is not a LAN relay");
    }

    #[tokio::test]
    async fn lan_discovery_switch_answers_and_toggling_off_is_a_no_op() {
        // Spawned with mDNS off; turning off what is off must not touch the
        // network (docs/13 §9.6: no test but lan_discovery.rs enables mDNS).
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let (service, _mnemonic) =
            ChatService::open(None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db)
                .await
                .unwrap();
        service.set_lan_discovery(false).await.unwrap();
        assert!(service.relay_panel().await.unwrap().is_empty());
    }

    #[test]
    fn add_contact_welcome_rides_invite_route_and_stores_pending() {
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, welcome, _targets) =
            b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
        let body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
        assert_eq!(
            body.route_id,
            a.identity.invite_route_id.to_vec(),
            "welcome must ride the card's invite route, not the group route"
        );
        assert_ne!(body.route_id, vec![3u8; 32]);
        let pending = b.store().chat_list_pending_invites().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].group_id, [4u8; 32]);
        assert_eq!(pending[0].invite_route_id, a.identity.invite_route_id);
        assert_eq!(pending[0].peer_user_id, a.identity.root.user_id());
        assert_eq!(pending[0].mls_payload, body.mls_payload);
        assert!(!pending[0].invite_ticket.is_empty());
    }

    #[test]
    fn rebuilt_welcome_keeps_payload_and_rotates_message_id() {
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, welcome, _t) =
            b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
        let row = b.store().chat_list_pending_invites().unwrap().pop().unwrap();
        // Same inputs -> deterministic id (the original envelope replays).
        let again = b.rebuild_welcome_envelope(&row, NOW).unwrap();
        assert_eq!(again.message_id, welcome.message_id);
        // Fresh timestamp -> new id; sealed pack stays byte-identical.
        let later = b.rebuild_welcome_envelope(&row, NOW + 10_000).unwrap();
        assert_ne!(later.message_id, welcome.message_id);
        let body_orig = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
        assert_eq!(body_orig.ttl_seconds, WELCOME_TTL_SECONDS, "the first Welcome lives three days as well");
        let body_later = MessageEnvelopeBody::decode(later.body_bytes.as_slice()).unwrap();
        assert_eq!(body_orig.mls_payload, body_later.mls_payload);
        assert_eq!(body_later.created_at_ms, NOW + 10_000);
        assert_eq!(body_later.route_id, a.identity.invite_route_id.to_vec());
        assert_eq!(body_later.ttl_seconds, WELCOME_TTL_SECONDS, "three days on the relay (V1.1-C spec §9.1)");
    }

    #[test]
    fn welcome_receive_emits_contact_joined() {
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, welcome, _t) =
            b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
        let events = a.receive_envelope(&welcome).unwrap();
        assert!(events.iter().any(|e| matches!(
            e,
            ChatEvent::ContactJoined { group_id } if *group_id == [4u8; 32]
        )));
    }

    #[test]
    fn joining_from_a_welcome_lists_the_dm_on_the_joiner() {
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, welcome, _t) =
            b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
        let events = a.receive_envelope(&welcome).unwrap();
        assert!(events.iter().any(|e| matches!(
            e,
            ChatEvent::ContactJoined { group_id } if *group_id == [4u8; 32]
        )));
        let row = a
            .store()
            .chat_get_conversation([4u8; 32])
            .unwrap()
            .expect("the joiner lists the dm");
        assert_eq!(row.kind, "dm");
        assert!(!row.pending_peer);
        assert_eq!(row.display_name, None, "the shown name is resolved from the profile, not stored");
        assert_eq!(row.peer_user_id, Some(b.user_id()));
        // A replayed welcome leaves the listed row alone.
        let _ = a.receive_envelope(&welcome);
        let again = a.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert_eq!(again.created_at_ms, row.created_at_ms);
    }

    #[test]
    fn joining_queues_the_invite_accepted_notice_and_it_establishes_the_inviters_conversation() {
        // 2026-11-29: the joiner (a) sends the notice by itself; the
        // inviter (b) is "waiting for the peer to accept" until it lands.
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, welcome, _t) =
            b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
        assert!(b.store().chat_get_conversation([4u8; 32]).unwrap().unwrap().pending_peer);
        let before = b.timeline([4u8; 32]).unwrap();
        assert!(before.is_empty(), "the inviter has no rows while it waits");

        let events = a.receive_envelope(&welcome).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]), "the join alone is the event");
        // The joiner's own line: kind 1, no body, own, at R0.
        let own = a.timeline([4u8; 32]).unwrap();
        assert!(matches!(
            own.as_slice(),
            [item] if item.kind == CHAT_ROW_KIND_INVITE_ACCEPTED
                && item.body.is_empty()
                && !item.inbound
                && item.state == crate::state::STATE_R0
        ));
        // The joiner set no profile here, so the notice is all it queued.
        let queue = a.take_pending_envelopes();
        assert_eq!(queue.len(), 1);

        let events = b.receive_envelope(&queue[0]).expect("the notice lands");
        assert!(matches!(
            events.as_slice(),
            [ChatEvent::InviteAccepted { group_id, local_seq: 1 }] if *group_id == [4u8; 32]
        ), "not a MessageNew: nothing to count as unread");
        let after = b.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert!(!after.pending_peer, "the notice establishes the conversation");
        let theirs = b.timeline([4u8; 32]).unwrap();
        assert!(matches!(
            theirs.as_slice(),
            [item] if item.kind == CHAT_ROW_KIND_INVITE_ACCEPTED && item.body.is_empty() && item.inbound
        ));
        // The inviter auto-acks it like a message: the joiner's row lands at R4.
        let acks = b.take_pending_envelopes();
        assert_eq!(acks.len(), 2, "the ack, then the profile request");
        let _ = a.receive_envelope(&acks[0]).unwrap();
        assert_eq!(a.timeline([4u8; 32]).unwrap()[0].state, crate::state::STATE_R4);
        // A replay is dropped by the Welcome's spent dedup id on the joiner
        // side; on the inviter side the notice's own id does it.
        assert!(b.receive_envelope(&queue[0]).unwrap().is_empty());
        assert_eq!(b.timeline([4u8; 32]).unwrap().len(), 1);
    }

    #[test]
    fn a_resend_of_the_notice_keeps_its_type() {
        // A resend is sealed afresh from the row once the kept envelope is
        // stale: a kind-1 row must go out as the notice again, not as an
        // empty Chat.
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, welcome, _t) =
            b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
        let _ = a.receive_envelope(&welcome).unwrap();
        a.take_pending_envelopes();
        let row = a.store().chat_get_outbound(1).unwrap().unwrap();
        assert_eq!(row.kind, CHAT_ROW_KIND_INVITE_ACCEPTED);
        let resent = a.resend_envelope(&row, NOW + ENVELOPE_FRESH_MS + 1).expect("re-sealed");
        assert_ne!(resent.message_id, row.message_id.to_vec(), "sealed afresh, under a new id");
        let events = b.receive_envelope(&resent).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::InviteAccepted { .. }]));
    }

    #[test]
    fn a_failed_row_write_at_join_still_reports_the_join_and_the_first_message_rebuilds_it() {
        // The shell follows a group through its conversation row and
        // subscribes to its pushes on ContactJoined. A Welcome whose dedup
        // id is spent cannot be processed twice, so failing here would
        // leave the joiner unfollowed for good: report the join, and let
        // the peer's first message rebuild the row.
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, welcome, _t) =
            b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
        a.store()
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER fail_conversation_row
                     BEFORE INSERT ON chat_conversations
                     BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
                )
                .map_err(Into::into)
            })
            .expect("trigger");

        let events = a
            .receive_envelope(&welcome)
            .expect("a failed row write does not fail the join");
        assert!(matches!(
            events.as_slice(),
            [ChatEvent::ContactJoined { group_id }] if *group_id == [4u8; 32]
        ));
        assert!(a.store().chat_get_conversation([4u8; 32]).unwrap().is_none());

        a.store()
            .with_conn(|conn| {
                conn.execute_batch("DROP TRIGGER fail_conversation_row")
                    .map_err(Into::into)
            })
            .expect("drop trigger");
        let (_seq, env, _t) = b.send_message([4u8; 32], b"hi").expect("b sends");
        let events = a.receive_envelope(&env).expect("a receives");
        assert!(matches!(
            events.as_slice(),
            [ChatEvent::MessageNew { inbound: true, .. }]
        ));
        let row = a
            .store()
            .chat_get_conversation([4u8; 32])
            .unwrap()
            .expect("the peer's first message rebuilds the row");
        assert_eq!(row.kind, "dm");
        assert_eq!(row.display_name, None, "the shown name is resolved from the profile, not stored");
        assert_eq!(row.peer_user_id, Some(b.user_id()));
    }

    #[test]
    fn invite_route_ticket_binds_multihash_peer_and_full_epoch_range() {
        let core = fresh_core(23);
        let ticket = core.invite_route_ticket(NOW, &["subscribe", "sync", "submit"]);
        let claims = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice()).unwrap();
        assert_eq!(claims.route_id, core.identity.invite_route_id.to_vec());
        assert_eq!(claims.route_salt, core.identity.invite_route_salt.to_vec());
        let device_pk = core.identity.device.public_key();
        assert_eq!(
            claims.member_peer_id,
            ocn_net_peer_id_bytes(&device_pk),
            "multihash PeerId bytes, never the raw pk (M4 Critical)"
        );
        assert_ne!(claims.member_peer_id, device_pk.to_vec());
        assert_eq!(claims.member_device_public_key, device_pk.to_vec());
        assert_eq!(claims.epoch_min, 0);
        assert_eq!(claims.epoch_max, u64::MAX);
        for perm in ["submit", "subscribe", "sync"] {
            assert!(claims.permissions.contains(&perm.to_string()), "missing {perm}");
        }
    }

    #[test]
    fn route_ticket_binds_salt_and_verifies_against_issuer() {
        let core = fresh_core(23);
        let salt = [77u8; 32];
        let route_id = ocn_core::route::route_id_from_issuer_and_salt(
            &core.identity.root.public_key(),
            &salt,
        );
        let ticket = core.route_ticket(route_id, salt, NOW, &["submit", "sync"]);
        let claims = ocn_core::ticket::verify_ticket(&ticket, NOW, &route_id, 0).unwrap();
        assert_eq!(claims.route_id, route_id.to_vec());
        assert_eq!(claims.route_salt, salt.to_vec());
        assert_eq!(claims.member_user_id, core.identity.root.user_id().to_vec());
        assert_eq!(claims.issuer_public_key, core.identity.root.public_key().to_vec());
    }

    #[test]
    fn garbage_on_invite_route_drops_silently() {
        // Capability = write access (spec Ruling 4): any card holder can
        // submit to the invite route. A garbage welcome-looking envelope
        // must drop without erroring the receive loop.
        let mut a = fresh_core(21);
        let attacker = fresh_core(22);
        let route = a.identity.invite_route_id;
        let ticket = issue_ticket(
            &attacker.identity.root,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: route.to_vec(),
                member_user_id: attacker.identity.root.user_id().to_vec(),
                member_device_id: attacker.identity.device.public_key().to_vec(),
                member_peer_id: ocn_net_peer_id_bytes(&attacker.identity.device.public_key()),
                member_device_public_key: attacker.identity.device.public_key().to_vec(),
                role: GroupRole::Member as i32,
                valid_from_ms: NOW - 1_000,
                expires_at_ms: NOW + 1_000_000,
                epoch_min: 0,
                epoch_max: u64::MAX,
                permissions: vec!["submit".into()],
                ..Default::default()
            },
        );
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: route.to_vec(),
            sender_peer_id: ocn_net_peer_id_bytes(&attacker.identity.device.public_key()),
            sender_device_id: attacker.identity.device.public_key().to_vec(),
            epoch: 0,
            message_type: MessageType::MlsWelcome as i32,
            created_at_ms: NOW,
            ttl_seconds: 600,
            mls_payload: vec![0xA5; 64], // garbage: MLS decode fails downstream
            sender_card: Vec::new(),
        };
        let envelope = build_envelope(&attacker.identity.device, &body, ticket);
        assert!(a.receive_envelope(&envelope).unwrap().is_empty());
    }

    #[test]
    fn pending_invite_clears_with_pending_peer() {
        let mut b = fresh_core(22);
        b.store().chat_upsert_pending_invite(&ChatPendingInviteRow {
            group_id: [4u8; 32],
            invite_route_id: [9u8; 32],
            peer_user_id: [1u8; 32],
            mls_payload: vec![7u8; 10],
            invite_ticket: Vec::new(),
            created_at_ms: NOW,
            sender_card: Vec::new(),
        }).unwrap();
        b.store().chat_upsert_conversation(&ChatConversationRow {
            group_id: [4u8; 32],
            kind: "dm".into(),
            display_name: None,
            note: None,
            pending_peer: true,
            created_at_ms: NOW,
            peer_user_id: None,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        }).unwrap();
        b.clear_pending_peer([4u8; 32]).unwrap();
        assert!(b.store().chat_list_pending_invites().unwrap().is_empty());
    }

    /// A (inviter) and B (scanner, left holding the pending invite) as
    /// the QR handshake leaves them. `welcome` is what A must receive to
    /// join; it stands in for "the peer joins late".
    fn pending_pair() -> (ChatCore, ChatCore, [u8; 32], MessageEnvelope) {
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a
            .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
            .expect("card");
        let group_id = [4u8; 32];
        let (_applied, welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), NOW, group_id, [5u8; 32])
            .expect("add contact");
        (a, b, group_id, welcome)
    }

    #[test]
    fn remove_pending_invite_drops_both_rows_and_keeps_the_group() {
        let (_a, mut b, group_id, _welcome) = pending_pair();
        let epoch = b.mls.epoch(group_id).expect("epoch");

        b.remove_pending_invite(group_id).unwrap();

        assert!(b.store().chat_list_pending_invites().unwrap().is_empty());
        assert!(b.store().chat_get_conversation(group_id).unwrap().is_none());
        // Ruling B2: the MLS group is untouched.
        assert_eq!(b.mls.epoch(group_id).unwrap(), epoch);
        // Not resent any more: the unexpired row is gone too.
        assert!(pending_invites_due_for_resend(&b, NOW).unwrap().is_empty());
    }

    #[test]
    fn remove_pending_invite_refuses_what_is_not_pending() {
        let (_a, mut b, group_id, _welcome) = pending_pair();
        // The peer answered: this is an established DM now.
        b.clear_pending_peer(group_id).unwrap();
        let row = b.store().chat_get_conversation(group_id).unwrap().unwrap();

        let err = b.remove_pending_invite(group_id).unwrap_err();
        assert!(matches!(err, ChatError::NotPendingInvite));
        assert_eq!(b.store().chat_get_conversation(group_id).unwrap(), Some(row));

        let err = b.remove_pending_invite([8u8; 32]).unwrap_err();
        assert!(matches!(err, ChatError::NotPendingInvite));
    }

    /// A (the invitee) under the product default: a Welcome on its invite
    /// route is a request, not a join.
    fn manual_pair() -> (ChatCore, ChatCore, [u8; 32], MessageEnvelope) {
        let (mut a, b, group_id, welcome) = pending_pair();
        a.set_invite_policy(InvitePolicy::Manual);
        (a, b, group_id, welcome)
    }

    #[test]
    fn a_welcome_on_our_invite_route_becomes_a_request_not_a_join() {
        // Spec 2026-11-29 §4: under the product default the Welcome is
        // stored and announced; MLS never sees it, nothing is joined.
        let (mut a, b, group_id, welcome) = manual_pair();
        let sender = b.identity.device.public_key();

        let events = a.receive_envelope(&welcome).expect("stored");

        assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { sender_device_pk }] if *sender_device_pk == sender));
        let requests = a.list_invite_requests().unwrap();
        assert!(matches!(requests.as_slice(), [row] if row.sender_device_pk == sender && row.status == CHAT_INVITE_PENDING));
        assert_eq!(requests[0].inviter_user_id, b.user_id(), "the card on the Welcome names the inviter");
        assert!(requests[0].nickname.is_none(), "the inviter set no nickname");
        assert!(!requests[0].envelope.is_empty(), "the Welcome is kept for the accept");
        assert!(a.store().chat_get_conversation(group_id).unwrap().is_none(), "nothing joined");
        assert!(a.mls.epoch(group_id).is_err(), "MLS did not process the Welcome");
        assert!(a.take_pending_envelopes().is_empty(), "nothing goes out: the inviter keeps waiting");
        assert!(b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer);
    }

    #[test]
    fn a_resend_of_a_pending_request_replaces_the_envelope_and_stays_quiet() {
        // Review Focus #2: the inviter's resend is a re-wrapped Welcome
        // (new envelope id, same MLS payload). One request, no second
        // event, and the newer envelope is what an accept will feed MLS.
        let (mut a, b, _group_id, welcome) = manual_pair();
        let _sender = b.identity.device.public_key();
        a.receive_envelope(&welcome).unwrap();
        let first = a.list_invite_requests().unwrap().remove(0);
        a.advance_clock(60_000);
        let row = b.store().chat_list_pending_invites().unwrap().remove(0);
        let resend = b.rebuild_welcome_envelope(&row, NOW + 60_000).unwrap();
        assert_ne!(resend.message_id, welcome.message_id);

        let events = a.receive_envelope(&resend).unwrap();

        assert!(events.is_empty(), "not a new request");
        let requests = a.list_invite_requests().unwrap();
        assert!(matches!(requests.as_slice(), [row] if row.status == CHAT_INVITE_PENDING));
        assert_eq!(requests[0].envelope, resend.encode_to_vec());
        assert_ne!(requests[0].envelope, welcome.encode_to_vec());
        assert_eq!(requests[0].created_at_ms, first.created_at_ms, "the arrival time is kept");
        assert!(requests[0].updated_at_ms > requests[0].created_at_ms);
    }

    #[test]
    fn a_resend_without_a_card_keeps_the_inviter_first_seen() {
        // The resend's card is not re-read: if the re-wrapped Welcome
        // carries no card (or one that no longer verifies), the inviter
        // identity and nickname of the first arrival stay on the row.
        let (mut a, b, _group_id, welcome) = manual_pair();
        a.receive_envelope(&welcome).unwrap();
        let first = a.list_invite_requests().unwrap().remove(0);
        a.advance_clock(60_000);
        let row = b.store().chat_list_pending_invites().unwrap().remove(0);
        let ticket = GroupAdmissionTicket::decode(row.invite_ticket.as_slice()).unwrap();
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: row.invite_route_id.to_vec(),
            sender_peer_id: ocn_net_peer_id_bytes(&b.identity.device.public_key()),
            sender_device_id: b.identity.device.public_key().to_vec(),
            epoch: b.mls.epoch(row.group_id).unwrap_or(0),
            message_type: MessageType::MlsWelcome as i32,
            created_at_ms: NOW + 60_000,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: row.mls_payload.clone(),
            sender_card: Vec::new(),
        };
        let resend = build_envelope(&b.identity.device, &body, ticket);
        assert_ne!(resend.message_id, welcome.message_id);

        let events = a.receive_envelope(&resend).unwrap();

        assert!(events.is_empty(), "not a new request");
        let requests = a.list_invite_requests().unwrap();
        assert!(matches!(requests.as_slice(), [row] if row.status == CHAT_INVITE_PENDING));
        assert_eq!(requests[0].inviter_user_id, first.inviter_user_id, "the inviter id survives");
        assert_eq!(requests[0].inviter_user_id, b.user_id());
        assert_eq!(requests[0].nickname, first.nickname);
        assert_eq!(requests[0].created_at_ms, first.created_at_ms);
        assert_eq!(requests[0].envelope, resend.encode_to_vec());
    }

    #[test]
    fn a_new_invite_from_the_same_device_is_a_new_request() {
        // The inviter removed the pending invite and invited again: a new
        // group, a new MLS payload, a new request.
        let (mut a, mut b, group_id, welcome) = manual_pair();
        let sender = b.identity.device.public_key();
        a.receive_envelope(&welcome).unwrap();
        let first_hash = a.list_invite_requests().unwrap()[0].payload_hash;
        b.remove_pending_invite(group_id).unwrap();
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, second, _targets) =
            b.add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [5u8; 32]).unwrap();

        let events = a.receive_envelope(&second).unwrap();

        assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { sender_device_pk }] if *sender_device_pk == sender));
        let requests = a.list_invite_requests().unwrap();
        assert!(matches!(requests.as_slice(), [row] if row.sender_device_pk == sender && row.status == CHAT_INVITE_PENDING));
        assert_ne!(requests[0].payload_hash, first_hash);
    }

    #[test]
    fn a_declined_sender_stays_quiet_until_they_send_a_new_invite() {
        // Spec §0.2: the decline is silent and remembered. The same
        // Welcome again (the relay re-pushing it, or a resend) is dropped
        // without a word; a genuinely new invite asks again.
        let (mut a, mut b, group_id, welcome) = manual_pair();
        let sender = b.identity.device.public_key();
        a.receive_envelope(&welcome).unwrap();
        a.decline_invite(sender).unwrap();

        assert!(a.receive_envelope(&welcome).unwrap().is_empty(), "the same Welcome is not news");
        let row = b.store().chat_list_pending_invites().unwrap().remove(0);
        let resend = b.rebuild_welcome_envelope(&row, NOW + 60_000).unwrap();
        assert!(a.receive_envelope(&resend).unwrap().is_empty(), "nor is a resend of it");
        assert!(matches!(a.list_invite_requests().unwrap().as_slice(), [row] if row.status == CHAT_INVITE_DECLINED));

        b.remove_pending_invite(group_id).unwrap();
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, second, _targets) =
            b.add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [5u8; 32]).unwrap();
        let events = a.receive_envelope(&second).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { sender_device_pk }] if *sender_device_pk == sender), "a new invite asks again");
        assert!(matches!(a.list_invite_requests().unwrap().as_slice(), [row] if row.status == CHAT_INVITE_PENDING));
    }

    #[test]
    fn a_card_from_another_device_costs_the_sender_their_name() {
        // Review Focus #4 / spec §3: the card is bound to the envelope's
        // sender. A Welcome whose card names somebody else shows the short
        // id alone — no nickname, no inviter id. The honest one is the control.
        let mut a = fresh_core(21);
        a.set_invite_policy(InvitePolicy::Manual);
        let mut b = fresh_core(22);
        b.set_own_profile(NOW, Some("Ming"), None).unwrap();
        let mut mallory = fresh_core(23);
        let mut c = fresh_core(24);
        c.set_invite_policy(InvitePolicy::Manual);
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let (_applied, welcome, _targets) =
            b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32]).unwrap();
        // b's Welcome, with mallory's card in the body, sealed by b — and
        // re-targeted at c's invite route: the relay delivers by the body's
        // route, so this is what would bring the envelope to c at all.
        let mut body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
        body.sender_card = mallory.legacy_identity_card(&[]).unwrap().encode();
        body.route_id = c.identity.invite_route_id.to_vec();
        let ticket = welcome.admission_ticket.clone().unwrap();
        let forged = build_envelope(&b.identity.device, &body, ticket);

        a.receive_envelope(&welcome).unwrap();
        c.receive_envelope(&forged).unwrap();

        let honest = a.list_invite_requests().unwrap().remove(0);
        assert_eq!((honest.inviter_user_id, honest.nickname.as_deref()), (b.user_id(), Some("Ming")));
        let shown = c.list_invite_requests().unwrap().remove(0);
        assert_eq!(shown.sender_device_pk, b.identity.device.public_key(), "the row is still the sender's");
        assert_eq!(shown.inviter_user_id, [0u8; 32]);
        assert_eq!(shown.nickname, None);
    }

    #[test]
    fn a_welcome_for_a_group_we_already_joined_is_dropped() {
        // A Welcome replayed after we accepted (relay re-push, a resend)
        // is neither a request nor a second join.
        let (mut a, b, group_id, welcome) = manual_pair();
        let sender = b.identity.device.public_key();
        a.receive_envelope(&welcome).unwrap();
        let events = a.accept_invite(sender).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]));
        let epoch = a.mls.epoch(group_id).unwrap();
        a.take_pending_envelopes();
        let row = b.store().chat_list_pending_invites().unwrap().remove(0);
        let resend = b.rebuild_welcome_envelope(&row, NOW + 60_000).unwrap();

        assert!(a.receive_envelope(&welcome).unwrap().is_empty());
        assert!(a.receive_envelope(&resend).unwrap().is_empty());
        // P12: the list never shows an accepted row; the decided row stays
        // in the store as a dedup record.
        let decided = a.store().chat_get_invite_request(sender).unwrap().expect("the accepted row stays in the store");
        assert_eq!(decided.status, CHAT_INVITE_ACCEPTED, "the request is decided");
        assert_eq!(a.mls.epoch(group_id).unwrap(), epoch, "joined once");
        assert!(a.take_pending_envelopes().is_empty(), "no second notice");
    }

    #[test]
    fn the_oldest_pending_requests_go_past_the_cap() {
        // Spec §4: at most 100 pending requests; the oldest go first. Each
        // sender is a real device signing its own envelope (seeds chosen
        // past a's and b's, so no sender collides with the pair): the
        // interceptor checks the envelope's signature against the claimed
        // sender, so a key nobody owns would be dropped, not stored.
        let (mut a, _b, _group_id, welcome) = manual_pair();
        let body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
        let ticket = welcome.admission_ticket.clone().unwrap();
        let mut senders: Vec<[u8; 32]> = Vec::new();
        for n in 0..=100u8 {
            let sender = crate::identity::identity_from_secret([50 + n; 32]).device;
            let mut body = body.clone();
            body.sender_device_id = sender.public_key().to_vec();
            body.sender_card = Vec::new();
            senders.push(sender.public_key());
            let envelope = build_envelope(&sender, &body, ticket.clone());
            let events = a.receive_envelope(&envelope).unwrap();
            assert_eq!(events.len(), 1, "every sender is a new request");
            a.advance_clock(1_000);
        }

        let listed = a.list_invite_requests().unwrap();
        assert_eq!(listed.len(), 100);
        assert!(!listed.iter().any(|r| r.sender_device_pk == senders[0]), "the oldest went");
        assert!(listed.iter().any(|r| r.sender_device_pk == senders[100]), "the newest stays");
        assert!(listed.iter().all(|r| r.status == CHAT_INVITE_PENDING));
    }

    #[test]
    fn accepting_a_request_joins_establishes_the_inviter_and_leaves_a_notice() {
        // Spec §5: accept does what the automatic join did — the row, the
        // profile push, the "invite accepted" notice — and the inviter's wait
        // ends when the notice lands.
        let (mut a, mut b, group_id, welcome) = manual_pair();
        let sender = b.identity.device.public_key();
        a.receive_envelope(&welcome).unwrap();

        let events = a.accept_invite(sender).unwrap();

        assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { group_id: g }] if *g == group_id));
        let conv = a.store().chat_get_conversation(group_id).unwrap().expect("the joiner lists the conversation");
        assert!(!conv.pending_peer);
        // P12: the list never shows an accepted row; the decided row stays
        // in the store as a dedup record.
        let row = a.store().chat_get_invite_request(sender).unwrap().expect("the accepted row stays in the store");
        assert_eq!(row.status, CHAT_INVITE_ACCEPTED, "the request is decided");
        assert!(row.envelope.is_empty(), "the stored Welcome goes");
        let own = a.timeline(group_id).unwrap();
        assert!(matches!(own.as_slice(), [item] if item.kind == CHAT_ROW_KIND_INVITE_ACCEPTED));

        let queue = a.take_pending_envelopes();
        assert_eq!(queue.len(), 1, "the notice is all that is queued");
        let events = b.receive_envelope(&queue[0]).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::InviteAccepted { .. }]));
        assert!(!b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer, "the inviter's wait is over");
    }

    #[test]
    fn a_request_that_waited_over_a_restart_can_still_be_accepted() {
        // Invite confirmation spec, section 8: a request received before
        // a restart is accepted after it. The KeyPackage's secret is in the
        // store (permanent card spec, section 7.8), so there is no dead end
        // and the old wording needs no change.
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("a.db");
        let owner = crate::identity::identity_from_secret([21u8; 32]);
        let mut a = ChatCore::new(
            MlsService::open(ClientStore::open(&db).expect("store")).expect("service"),
            owner,
        );
        a.set_invite_policy(InvitePolicy::Manual);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()]).unwrap();
        let group_id = [4u8; 32];
        let (_applied, welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), NOW, group_id, [5u8; 32])
            .unwrap();
        let sender = b.identity.device.public_key();
        let events = a.receive_envelope(&welcome).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { .. }]), "a request, not a join");

        // Quit and start again.
        drop(a);
        let mut a = ChatCore::new(
            MlsService::open(ClientStore::open(&db).expect("reopen")).expect("service"),
            crate::identity::identity_from_secret([21u8; 32]),
        );
        a.set_invite_policy(InvitePolicy::Manual);

        let events = a.accept_invite(sender).unwrap();

        assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { group_id: g }] if *g == group_id));
        let row = a.store().chat_get_invite_request(sender).unwrap().expect("the decided row stays in the store");
        assert_eq!(row.status, CHAT_INVITE_ACCEPTED);
        assert!(a.timeline(group_id).unwrap().iter().all(|item| item.kind == CHAT_ROW_KIND_INVITE_ACCEPTED));
    }

    #[test]
    fn accepting_a_request_mls_rejects_keeps_it_pending() {
        // Review Focus #1: garbage in the stored Welcome fails in MLS; the
        // request stays pending (nothing is decided), nothing panics, and
        // a later try answers the same way.
        let (mut a, b, _group_id, welcome) = manual_pair();
        let sender = b.identity.device.public_key();
        let mut body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
        body.mls_payload = vec![0xA5; 64];
        let ticket = welcome.admission_ticket.clone().unwrap();
        let noise = build_envelope(&b.identity.device, &body, ticket);
        a.receive_envelope(&noise).unwrap();

        let err = a.accept_invite(sender).unwrap_err();

        assert!(matches!(err, ChatError::Mls(_)), "got {err:?}");
        assert!(matches!(a.list_invite_requests().unwrap().as_slice(), [row] if row.status == CHAT_INVITE_PENDING));
        assert!(a.take_pending_envelopes().is_empty(), "no notice went out");
        assert!(matches!(a.accept_invite(sender).unwrap_err(), ChatError::Mls(_)));
    }

    #[test]
    fn a_decided_request_cannot_be_decided_twice() {
        let (mut a, b, group_id, welcome) = manual_pair();
        let sender = b.identity.device.public_key();
        a.receive_envelope(&welcome).unwrap();

        a.decline_invite(sender).unwrap();
        assert!(matches!(a.decline_invite(sender).unwrap_err(), ChatError::NotPendingInvite));
        assert!(matches!(a.accept_invite(sender).unwrap_err(), ChatError::NotPendingInvite));
        assert!(matches!(a.delete_invite_request([7u8; 32]).unwrap_err(), ChatError::NotPendingInvite), "unknown sender");

        a.delete_invite_request(sender).unwrap();
        assert!(a.list_invite_requests().unwrap().is_empty(), "a real delete (★2)");
        let events = a.receive_envelope(&welcome).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { .. }]), "the same Welcome asks again once the row is gone");
        assert!(matches!(a.delete_invite_request(sender).unwrap_err(), ChatError::NotPendingInvite), "a pending request is not deletable");

        a.accept_invite(sender).unwrap();
        assert!(matches!(a.decline_invite(sender).unwrap_err(), ChatError::NotPendingInvite));
        assert!(matches!(a.delete_invite_request(sender).unwrap_err(), ChatError::NotPendingInvite));
        assert!(a.store().chat_get_conversation(group_id).unwrap().is_some());
    }

    #[test]
    fn declining_sends_nothing_and_keeps_the_inviter_waiting() {
        let (mut a, b, group_id, welcome) = manual_pair();
        let sender = b.identity.device.public_key();
        a.receive_envelope(&welcome).unwrap();

        a.decline_invite(sender).unwrap();

        assert!(a.take_pending_envelopes().is_empty(), "silent");
        assert!(a.store().chat_get_conversation(group_id).unwrap().is_none());
        assert!(a.mls.epoch(group_id).is_err());
        assert!(b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer);
    }

    #[test]
    fn a_welcome_not_signed_by_its_claimed_sender_is_dropped() {
        // Review Focus #4: the interceptor trusts the body's claimed sender
        // only as far as the envelope's device signature proves it. An
        // envelope sealed by one device while naming another as sender is
        // dropped before it can become a request row.
        let (mut a, b, _group_id, welcome) = manual_pair();
        let mut body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
        body.sender_device_id = [9u8; 32].to_vec();
        body.sender_card = Vec::new();
        let forged =
            build_envelope(&b.identity.device, &body, welcome.admission_ticket.clone().unwrap());

        let events = a.receive_envelope(&forged).unwrap();

        assert!(events.is_empty(), "nothing is announced");
        assert!(a.list_invite_requests().unwrap().is_empty(), "nothing is stored");
    }

    #[test]
    fn the_welcome_carries_the_inviters_card_and_so_does_a_resend() {
        // Spec 2026-11-29 §3: the inviter's card rides the Welcome body,
        // bound to the sender (its device key is the body's sender), and a
        // rebuilt resend carries the same card.
        let (_a, b, group_id, welcome) = pending_pair();
        let body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).unwrap();
        let card = crate::card::verify_identity_card(&body.sender_card, now_ms()).unwrap();
        assert_eq!(card.device_public_key, b.identity.device.public_key());
        assert_eq!(card.invite_route_id, b.identity.invite_route_id);
        let row = b.store().chat_list_pending_invites().unwrap().remove(0);
        assert_eq!(row.sender_card, body.sender_card, "the row keeps what went out");
        let again = b.rebuild_welcome_envelope(&row, NOW + 10_000).unwrap();
        let again_body = MessageEnvelopeBody::decode(again.body_bytes.as_slice()).unwrap();
        assert_eq!(again_body.sender_card, body.sender_card);
        assert_eq!(again_body.mls_payload, body.mls_payload, "the invite itself is unchanged");
        assert_eq!(group_id, row.group_id);
    }

    #[test]
    fn a_peer_who_joins_after_the_invite_was_removed_gets_their_conversation_back() {
        // Spec §5 (ruling B3): the removed invite leaves the group, so the
        // peer can still join; their first message rebuilds the row.
        let (mut a, mut b, group_id, welcome) = pending_pair();
        b.remove_pending_invite(group_id).unwrap();
        a.receive_envelope(&welcome).expect("a joins");
        let (_seq, env, _t) = a.send_message(group_id, b"yo, late").expect("a sends");

        let events = b.receive_envelope(&env).expect("b receives");

        assert!(matches!(
            events.as_slice(),
            [ChatEvent::MessageNew { inbound: true, .. }]
        ));
        let row = b.store().chat_get_conversation(group_id).unwrap().expect("row rebuilt");
        assert_eq!(row.kind, "dm");
        assert!(!row.pending_peer);
        assert_eq!(row.display_name, None);
        assert_eq!(row.peer_user_id, Some(a.user_id()));
        assert_eq!(b.timeline(group_id).unwrap().len(), 1);
        assert_eq!(b.take_pending_envelopes().len(), 2, "acked, then the profile request");
    }

    #[test]
    fn a_restored_row_for_a_three_member_group_is_a_group() {
        // Spec §5: the restored kind follows the member count — two or
        // fewer are a dm (covered above), more are a group, with no
        // display name to guess.
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let mut c = fresh_core(23);
        let route_ids = ocn_core::route::derive_route(&GROUP, &[8u8; 32], &a.identity.root.public_key());
        let sa = OcnSigner::new(&a.identity.device);
        let cred_a = OcnSigner::credential(&a.identity.root.user_id(), &a.identity.device);
        a.mls
            .create_group(&sa, &cred_a, GROUP, route_ids.route_id, [8u8; 32])
            .expect("create");
        let sc = OcnSigner::new(&c.identity.device);
        let cred_c = OcnSigner::credential(&c.identity.root.user_id(), &c.identity.device);
        let prepared = c.mls.prepare_key_package(&sc, &cred_c).expect("prepare");
        let pack = a
            .mls
            .invite(&sa, GROUP, &prepared.key_package, &ticket_for(&a.identity.root, &c.identity, &route_ids))
            .expect("invite");
        let welcome = welcome_envelope(&a.identity, &route_ids, pack);
        let handled = c
            .mls
            .handle_envelope(&welcome, &a.identity.device.public_key())
            .expect("c joins");
        assert!(matches!(handled, Handled::JoinCompleted { .. }));
        let info = a.mls.export_group_info_bytes(&sa, GROUP).expect("export");
        let card = crate::card::build_group_invite_card(&info, &ticket_for(&a.identity.root, &b.identity, &route_ids));
        let (_commit, group_id) = b.join_group_from_qr(&card.encode()).expect("join");
        // Drop the row the join created so the restore path runs for real.
        b.store().chat_discard_pending_invite(group_id).expect("discard");

        b.restore_conversation_row(group_id).expect("restore");

        let row = b.store().chat_get_conversation(group_id).unwrap().expect("row rebuilt");
        assert_eq!(row.kind, "group");
        assert_eq!(row.display_name, None);
        assert!(!row.pending_peer);
    }

    #[test]
    fn add_contact_from_qr_creates_pending_dm_and_welcome_flows_back() {
        // A shows a QR card (with a real pre-generated KeyPackage); B scans.
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a
            .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
            .expect("card");
        let bytes = card.encode();
        let v = crate::card::verify_identity_card(&bytes, NOW).expect("verify chain");
        assert_eq!(v.user_id, a.identity.root.user_id());
        let (applied, welcome, targets) = b
            .add_contact_from_qr(&bytes, NOW, [4u8; 32], [5u8; 32])
            .expect("add contact");
        assert!(matches!(applied, AppliedContact::Invited { group_id } if group_id == [4u8; 32]));
        assert_eq!(
            targets.0,
            vec!["/ip4/127.0.0.1/udp/9000/quic-v1".to_string()]
        );
        // B lands a pending dm row.
        let row = b.mls.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert_eq!(row.kind, "dm");
        assert!(row.pending_peer);
        // The welcome flows back through "the relay" to A: both sides now
        // share the group at the same epoch with the same authenticator.
        a.receive_envelope(&welcome).expect("a joins");
        assert_eq!(
            a.mls.epoch([4u8; 32]).expect("epoch"),
            b.mls.epoch([4u8; 32]).expect("epoch")
        );
        assert_eq!(
            a.mls.epoch_authenticator([4u8; 32]).unwrap(),
            b.mls.epoch_authenticator([4u8; 32]).unwrap()
        );
        // pending_peer clears on the peer's first inbound message.
        let (_seq, env, _t) = a.send_message([4u8; 32], b"yo").expect("a sends");
        let _ = b.receive_envelope(&env).expect("b receives");
        let row = b.mls.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert!(!row.pending_peer, "cleared on first peer activity");
    }

    #[test]
    fn forged_identity_card_is_rejected() {
        let mut a = fresh_core(21);
        let card = a.legacy_identity_card(&[]).expect("card");
        let mut bytes = card.encode();
        // Flip a byte in the trailing signature field: the whole tampered
        // encoding must be rejected.
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        let mut b = fresh_core(22);
        assert!(b.add_contact_from_qr(&bytes, NOW, [4u8; 32], [5u8; 32]).is_err());
        // No group or conversation may land from a forged card.
        assert!(b.mls.store().chat_get_conversation([4u8; 32]).unwrap().is_none());
    }

    // ---- One conversation per contact (acceptance 2026-11-29): scanning
    // ---- the same card twice used to give a second contact and a second
    // ---- chat. The gate sits in add_contact_from_qr, before any row.

    #[test]
    fn adding_own_card_is_refused_and_writes_nothing() {
        let mut a = fresh_core(21);
        let card = a.legacy_identity_card(&[]).expect("card");
        let err = a
            .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
            .expect_err("own card");
        assert!(matches!(err, ChatError::CannotAddSelf));
        assert!(a.store().chat_list_conversations().unwrap().is_empty());
        assert!(a.store().chat_list_pending_invites().unwrap().is_empty());
    }

    #[test]
    fn scanning_a_card_twice_is_still_one_invite() {
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&[]).expect("card");
        let (_applied, _welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
            .expect("first add");
        let err = b
            .add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [7u8; 32])
            .expect_err("the same card again");
        assert!(
            matches!(err, ChatError::InviteAlreadyPending { group_id } if group_id == [4u8; 32]),
            "names the waiting invite: {err:?}"
        );
        assert!(b.store().chat_get_conversation([6u8; 32]).unwrap().is_none(), "no second conversation");
        assert_eq!(b.store().chat_list_pending_invites().unwrap().len(), 1, "one invite");
    }

    #[test]
    fn adding_an_established_contact_again_answers_the_existing_chat() {
        // a is the issuer of GROUP: its ticket never reads as expired, so
        // the chat stands and the second add is refused with its id.
        let (mut a, mut b, _ua, _ub) = established_pair();
        assert!(a.anchors_route(GROUP).unwrap(), "the premise: a issues the tickets");
        let card = b.legacy_identity_card(&[]).expect("card");
        // The chat was taken off the list earlier: the refusal puts it back.
        a.store().chat_set_hidden(GROUP, true).unwrap();
        let err = a
            .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
            .expect_err("already a contact");
        assert!(matches!(err, ChatError::AlreadyContact { group_id } if group_id == GROUP), "{err:?}");
        assert!(!a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "back on the list");
        assert!(a.store().chat_get_conversation([4u8; 32]).unwrap().is_none(), "nothing new");
        assert!(a.store().chat_list_pending_invites().unwrap().is_empty());
    }

    #[test]
    fn an_expired_pending_invite_gives_way_to_the_new_one() {
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&[]).expect("card");
        let (_applied, _welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
            .expect("first add");
        // The first invite is past its 72 hours.
        let row = b.store().chat_list_pending_invites().unwrap().remove(0);
        b.store()
            .chat_upsert_pending_invite(&ChatPendingInviteRow {
                created_at_ms: NOW - INVITE_TTL_MS - 1,
                ..row
            })
            .unwrap();
        let (_applied, _welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [7u8; 32])
            .expect("a fresh invite replaces the expired one");
        let pending = b.store().chat_list_pending_invites().unwrap();
        assert!(matches!(pending.as_slice(), [row] if row.group_id == [6u8; 32]), "only the new invite");
        assert!(
            b.store().chat_get_conversation([4u8; 32]).unwrap().is_none(),
            "the expired conversation went with it"
        );
        assert!(b.store().chat_get_conversation([6u8; 32]).unwrap().unwrap().pending_peer);
    }

    #[test]
    fn an_expired_chat_gives_way_to_a_new_invite_and_leaves_the_list() {
        // b is not the issuer of GROUP and its ticket ran out (V1.1-C):
        // exchanging cards again is the only way back, and the dead chat
        // goes off the list instead of standing next to the new one.
        let (mut a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() - 1);
        assert!(b.ticket_expired(GROUP, b.now()));
        let card = a.legacy_identity_card(&[]).expect("card");
        let (_applied, _welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), NOW, GROUP_B, [7u8; 32])
            .expect("a new invite");
        assert!(
            b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
            "the expired chat is off the list"
        );
        let row = b.store().chat_get_conversation(GROUP_B).unwrap().unwrap();
        assert!(!row.hidden && row.pending_peer && row.peer_user_id == Some(a.user_id()));
    }

    #[test]
    fn joining_a_second_chat_with_the_same_contact_hides_the_first() {
        // The joiner's half of the same rule: the peer whose ticket ran
        // out invites again; accepting lists the new chat and takes the
        // old one off the list.
        let (mut a, mut b, _ua, ub) = established_pair();
        // Load-bearing: without a cached ticket the gate would answer
        // `AlreadyContact` (no ticket never reads as expired) and the
        // second invite would be refused.
        arm(&mut b, now_ms() - 1);
        let card = a.legacy_identity_card(&[]).expect("card");
        let (_applied, welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), now_ms(), GROUP_B, [7u8; 32])
            .expect("a new invite");
        let events = a.receive_envelope(&welcome).expect("a request");
        let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else {
            panic!("a request, not a join: {events:?}");
        };
        assert!(!a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "untouched by the request");
        let events = a.accept_invite(sender_device_pk).expect("a accepts");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { group_id } if *group_id == GROUP_B)));
        assert!(
            a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
            "the first chat is off the list"
        );
        let row = a.store().chat_get_conversation(GROUP_B).unwrap().unwrap();
        assert!(
            !row.hidden && !row.pending_peer && row.kind == "dm" && row.peer_user_id == Some(ub),
            "the new chat is the listed one: {row:?}"
        );
    }

    #[test]
    fn the_peer_accepting_the_new_invite_takes_the_old_chat_off_the_list_again() {
        // Final review: until the peer accepts, the old chat is the only
        // one standing, so a message on it lists it again (spec
        // 2026-11-28 §5.2). The acceptance is the inviter's cue that the
        // new chat is the one — the joiner's half hides the old chat at
        // the same moment.
        let (mut a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() - 1);
        let card = a.legacy_identity_card(&[]).expect("card");
        let (_applied, welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), now_ms(), GROUP_B, [7u8; 32])
            .expect("a new invite");
        assert!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden);
        // The peer writes on the old chat first: it comes back.
        let (_seq, envelope, _ticket) = a.send_message(GROUP, b"still here").expect("a sends");
        b.receive_envelope(&envelope).expect("b receives");
        assert!(
            !b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
            "back with the message"
        );
        // The peer accepts the new invite.
        let events = a.receive_envelope(&welcome).expect("a request");
        let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else {
            panic!("a request, not a join: {events:?}");
        };
        a.accept_invite(sender_device_pk).expect("a accepts");
        for envelope in a.take_pending_envelopes() {
            b.receive_envelope(&envelope).expect("b receives");
        }
        assert!(
            b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
            "the old chat is off the list again"
        );
        let row = b.store().chat_get_conversation(GROUP_B).unwrap().unwrap();
        assert!(!row.hidden && !row.pending_peer, "the new chat is the one: {row:?}");
    }

    #[test]
    fn a_message_on_the_hidden_old_chat_makes_it_the_one_again() {
        // Final review, second round: a hidden DM is never left holding
        // messages nobody sees. The chat the contact writes on is the
        // one: it comes back, and their other DM leaves the list in its
        // place (the "newest wins" guard hid the old chat for good and
        // split two sides that each listed the other's chat).
        let (mut a, mut b, ua, _ub) = established_pair();
        seed_row_at(&b, GROUP_B, false, Some(ua), NOW + 60_000);
        b.store().chat_set_hidden(GROUP, true).unwrap();
        let listed = |core: &ChatCore| -> Vec<[u8; 32]> {
            core.store()
                .chat_list_conversations()
                .unwrap()
                .iter()
                .filter(|row| !row.hidden)
                .map(|row| row.group_id)
                .collect()
        };
        let events = b
            .receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"old chat").encode()))
            .expect("lands");
        assert!(
            matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]),
            "the message lands: {events:?}"
        );
        assert_eq!(listed(&b), vec![GROUP], "the old chat is the one, the newer one is off the list");
        assert_eq!(b.timeline(GROUP).unwrap().len(), 1);
        // Same with an invite of ours to the contact still waiting: the
        // contact is on the old chat, so the invite goes.
        seed_row_at(&b, GROUP_B, true, Some(ua), NOW + 120_000);
        b.store().chat_set_hidden(GROUP, true).unwrap();
        b.receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"still here").encode()))
            .expect("lands");
        assert_eq!(listed(&b), vec![GROUP]);
        assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "the waiting invite went with its row");
    }

    #[test]
    fn accepting_a_welcome_request_while_our_own_invite_stands_discards_the_own_invite() {
        // One chat per contact, joiner side: their Welcome lands as a
        // request first (§7.6 step 3 — no invite of ours stands yet), we
        // then scan their card, and then we accept the request. The side
        // that answers holds one standing chat and one invite of its own
        // to the same contact, which would keep resending: `finish_join`
        // supersedes it — the invite goes, with its row. (A cross invite
        // that arrives while our own invite already stands breaks on the
        // user id instead: an_old_card_cross_invite_converges_the_same_way.)
        let mut a = fresh_core(21);
        a.set_invite_policy(InvitePolicy::Manual);
        let mut b = fresh_core(22);
        let card_a = a.legacy_identity_card(&[]).expect("card");
        let (_applied, welcome, _targets) = b
            .add_contact_from_qr(&card_a.encode(), NOW, [6u8; 32], [7u8; 32])
            .expect("b invites a");
        let [ChatEvent::InviteReceived { sender_device_pk }] = a.receive_envelope(&welcome).expect("a request")[..]
        else {
            panic!("a request, not a join");
        };
        let card_b = b.legacy_identity_card(&[]).expect("card");
        let (_applied, _welcome, _targets) = a
            .add_contact_from_qr(&card_b.encode(), NOW, [4u8; 32], [5u8; 32])
            .expect("a invites b");
        assert_eq!(a.store().chat_list_pending_invites().unwrap().len(), 1, "our own invite stands");
        a.accept_invite(sender_device_pk).expect("a accepts the request");
        assert!(
            a.store().chat_list_pending_invites().unwrap().is_empty(),
            "a's own invite to b is gone"
        );
        assert!(
            a.store().chat_get_conversation([4u8; 32]).unwrap().is_none(),
            "with its conversation row"
        );
        let row = a.store().chat_get_conversation([6u8; 32]).unwrap().unwrap();
        assert!(
            !row.hidden && !row.pending_peer && row.peer_user_id == Some(b.user_id()),
            "the accepted chat is the one: {row:?}"
        );
    }

    #[test]
    fn a_late_accept_of_an_expired_invite_supersedes_the_new_one() {
        // Final review: the invite went past its TTL and was replaced, and
        // the peer then answers the old one anyway (their request sat
        // unanswered). That acceptance stands a chat, so the newer invite
        // to the same contact is refused like a repeat add.
        let mut a = fresh_core(21);
        a.set_invite_policy(InvitePolicy::Manual);
        let mut b = fresh_core(22);
        let card = a.legacy_identity_card(&[]).expect("card");
        let (_applied, old_welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
            .expect("first add");
        let row = b.store().chat_list_pending_invites().unwrap().remove(0);
        b.store()
            .chat_upsert_pending_invite(&ChatPendingInviteRow {
                created_at_ms: NOW - INVITE_TTL_MS - 1,
                ..row
            })
            .unwrap();
        let (_applied, _welcome, _targets) = b
            .add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [7u8; 32])
            .expect("second add");
        let events = a.receive_envelope(&old_welcome).expect("a request");
        let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else {
            panic!("a request, not a join: {events:?}");
        };
        a.accept_invite(sender_device_pk).expect("a accepts the old invite");
        for envelope in a.take_pending_envelopes() {
            b.receive_envelope(&envelope).expect("b receives");
        }
        assert!(
            b.store().chat_list_pending_invites().unwrap().is_empty(),
            "the second invite went with the first being accepted"
        );
        assert!(b.store().chat_get_conversation([6u8; 32]).unwrap().is_none());
        let row = b.store().chat_get_conversation([4u8; 32]).unwrap().unwrap();
        assert!(
            !row.hidden && !row.pending_peer && row.peer_user_id == Some(a.user_id()),
            "the accepted chat is back on the list: {row:?}"
        );
    }

    #[test]
    fn dedupe_dms_keeps_one_chat_per_contact() {
        // Stores from before the gate hold two chats for one contact. A
        // standing chat wins over a newer invite (what the gate answers);
        // of two standing chats the newest stands.
        let (mut a, _b, _ua, ub) = established_pair();
        let newer = |pending_peer: bool| ChatConversationRow {
            group_id: GROUP_B,
            kind: "dm".into(),
            display_name: None,
            note: None,
            pending_peer,
            created_at_ms: NOW + 60_000,
            peer_user_id: Some(ub),
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        };
        a.store().chat_upsert_conversation(&newer(true)).expect("the newer invite");
        assert_eq!(a.dedupe_dms().unwrap(), 1, "one row changed");
        assert!(
            a.store().chat_get_conversation(GROUP_B).unwrap().is_none(),
            "the newer invite is refused like a repeat add"
        );
        assert!(!a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden);
        a.store().chat_upsert_conversation(&newer(false)).expect("the newer chat");
        assert_eq!(a.dedupe_dms().unwrap(), 1, "one row changed");
        assert!(
            a.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
            "the older chat is off the list"
        );
        assert!(!a.store().chat_get_conversation(GROUP_B).unwrap().unwrap().hidden);
        assert_eq!(a.dedupe_dms().unwrap(), 0, "nothing left to change");
    }

    #[test]
    fn dedupe_dms_lets_a_newer_invite_replace_an_expired_chat() {
        // The pre-gate form of an expired ticket (V1.1-C): the chat was
        // exchanged for a new invite, and both stayed on the list.
        let (_a, mut b, ua, _ub) = established_pair();
        arm(&mut b, now_ms() - 1);
        assert!(b.ticket_expired(GROUP, now_ms()));
        seed_row_at(&b, GROUP_B, true, Some(ua), NOW + 60_000);
        assert_eq!(b.dedupe_dms().unwrap(), 1, "one row changed");
        assert!(
            b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
            "the expired chat is off the list"
        );
        let row = b.store().chat_get_conversation(GROUP_B).unwrap().unwrap();
        assert!(!row.hidden && row.pending_peer, "the newer invite stays: {row:?}");
    }

    #[test]
    fn dedupe_dms_keeps_the_answered_chat_over_an_older_invite() {
        // Two scans before the gate, the peer answered the second, and
        // this side's ticket ran out since: the chat with the conversation
        // stays, the invite the peer never answered goes.
        let (_a, mut b, ua, _ub) = established_pair();
        arm(&mut b, now_ms() - 1);
        seed_row_at(&b, GROUP_B, true, Some(ua), NOW - 60_000);
        assert_eq!(b.dedupe_dms().unwrap(), 1, "one row changed");
        assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "the older invite goes");
        assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "the chat stays");
    }

    #[test]
    fn dedupe_dms_discards_an_invite_past_its_ttl_whatever_else_stands() {
        // The gate discards an invite past its TTL on a repeat add; the
        // one-off reads the same clock (the pending-invite row's) and
        // never keeps such an invite over a chat.
        let (_a, mut b, ua, _ub) = established_pair();
        arm(&mut b, now_ms() - 1);
        seed_row_at(&b, GROUP_B, true, Some(ua), now_ms() + 60_000);
        b.store()
            .chat_upsert_pending_invite(&ChatPendingInviteRow {
                group_id: GROUP_B,
                invite_route_id: [9u8; 32],
                peer_user_id: ua,
                mls_payload: Vec::new(),
                invite_ticket: Vec::new(),
                created_at_ms: now_ms() - INVITE_TTL_MS - 1,
                sender_card: Vec::new(),
            })
            .unwrap();
        assert_eq!(b.dedupe_dms().unwrap(), 1, "one row changed");
        assert!(b.store().chat_list_pending_invites().unwrap().is_empty(), "the stale invite goes");
        assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "with its row");
        assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "the chat stays");
    }

    #[tokio::test]
    async fn open_dedupes_the_chats_of_one_contact() {
        // The one-off runs at open, after the peer backfill it reads.
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let config = ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false };
        let (chat, mnemonic) = ChatService::open(None, config, &db).await.unwrap();
        let phrase = mnemonic.unwrap().to_string();
        let peer = [9u8; 32];
        for (group_id, created_at_ms) in [([4u8; 32], 1_000u64), ([6u8; 32], 2_000u64)] {
            chat.core()
                .store()
                .chat_upsert_conversation(&ChatConversationRow {
                    group_id,
                    kind: "dm".into(),
                    display_name: None,
                    note: None,
                    pending_peer: false,
                    created_at_ms,
                    peer_user_id: Some(peer),
                    local_avatar: None,
                    local_avatar_mime: None,
                    local_avatar_updated_at_ms: None,
                    hidden: false,
                })
                .unwrap();
        }
        drop(chat);
        let (chat, _mnemonic) = ChatService::open(
            Some(phrase),
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &db,
        ).await.unwrap();
        let listed: Vec<[u8; 32]> = chat
            .core()
            .store()
            .chat_list_conversations()
            .unwrap()
            .iter()
            .filter(|row| !row.hidden)
            .map(|row| row.group_id)
            .collect();
        assert_eq!(listed, vec![[6u8; 32]], "one chat per contact after open");
    }

    #[test]
    fn a_non_issuer_with_a_valid_ticket_is_already_a_contact() {
        // The other side of the expiry split: a cached ticket inside its
        // validity keeps the chat standing for a non-issuer too.
        let (mut a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() + 200 * DAY);
        assert!(b.effective_ticket(GROUP).unwrap().is_some());
        assert!(!b.anchors_route(GROUP).unwrap());
        let card = a.legacy_identity_card(&[]).expect("card");
        let err = b
            .add_contact_from_qr(&card.encode(), NOW, GROUP_B, [7u8; 32])
            .expect_err("already a contact");
        assert!(matches!(err, ChatError::AlreadyContact { group_id } if group_id == GROUP), "{err:?}");
        assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "nothing new");
    }

    #[test]
    fn join_group_from_qr_external_join_converges() {
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let mut c = fresh_core(23);
        let route_ids = ocn_core::route::derive_route(&GROUP, &[8u8; 32], &a.identity.root.public_key());
        // A creates the group and invites C first (non-singleton tree),
        // mirroring the mls.rs four_member_group path for the first member.
        let sa = OcnSigner::new(&a.identity.device);
        let cred_a = OcnSigner::credential(&a.identity.root.user_id(), &a.identity.device);
        a.mls
            .create_group(&sa, &cred_a, GROUP, route_ids.route_id, [8u8; 32])
            .expect("create");
        let sc = OcnSigner::new(&c.identity.device);
        let cred_c = OcnSigner::credential(&c.identity.root.user_id(), &c.identity.device);
        let prepared = c.mls.prepare_key_package(&sc, &cred_c).expect("prepare");
        let pack = a
            .mls
            .invite(&sa, GROUP, &prepared.key_package, &ticket_for(&a.identity.root, &c.identity, &route_ids))
            .expect("invite");
        let welcome = welcome_envelope(&a.identity, &route_ids, pack);
        let handled = c
            .mls
            .handle_envelope(&welcome, &a.identity.device.public_key())
            .expect("c joins");
        assert!(matches!(handled, Handled::JoinCompleted { .. }));
        // A exports GroupInfo + mints B's admission ticket into the card.
        let info = a.mls.export_group_info_bytes(&sa, GROUP).expect("export");
        let card = crate::card::build_group_invite_card(&info, &ticket_for(&a.identity.root, &b.identity, &route_ids));
        let (commit, group_id) = b.join_group_from_qr(&card.encode()).expect("join");
        assert_eq!(group_id, GROUP);
        // The commit envelope flows back to A and C.
        let _ = a.receive_envelope(&commit).expect("a applies");
        let _ = c.receive_envelope(&commit).expect("c applies");
        let row = b.mls.store().chat_get_conversation(group_id).unwrap().unwrap();
        assert_eq!(row.kind, "group");
        assert!(!row.pending_peer);
        // Three-way convergence: same epoch, byte-equal authenticators.
        let ea = a.mls.epoch(group_id).expect("epoch");
        assert_eq!(ea, b.mls.epoch(group_id).expect("epoch"));
        assert_eq!(ea, c.mls.epoch(group_id).expect("epoch"));
        let auth = a.mls.epoch_authenticator(group_id).unwrap();
        assert_eq!(auth, b.mls.epoch_authenticator(group_id).unwrap());
        assert_eq!(auth, c.mls.epoch_authenticator(group_id).unwrap());
    }

    // ---- Delete contact (2026-11-29). A deletion is by person: every DM
    // ---- of that peer goes with its history, our pending invites to them
    // ---- and their waiting request, and a tombstone drops what they send
    // ---- on the old chats until a new invite is accepted on either side.

    /// A third group id for the delete-contact tests (no MLS group).
    const GROUP_C: [u8; 32] = [0x47; 32];

    fn waiting_request(sender: [u8; 32], inviter: [u8; 32]) -> ChatInviteRequestRow {
        ChatInviteRequestRow {
            sender_device_pk: sender,
            payload_hash: [0x51; 32],
            envelope: Vec::new(),
            inviter_user_id: inviter,
            nickname: None,
            created_at_ms: NOW,
            updated_at_ms: NOW,
            status: CHAT_INVITE_PENDING,
            kind: CHAT_REQUEST_KIND_WELCOME,
            key_package: Vec::new(),
            decided_at_ms: 0,
            greeting: None,
        }
    }

    #[test]
    fn deleting_a_contact_removes_every_chat_of_that_person() {
        let (mut a, _b, _ua, ub) = established_pair();
        let uc = [0x44u8; 32];
        // The same person twice more: an older hidden DM, and an invite
        // of ours still waiting; and a second contact that must survive.
        seed_row_at(&a, GROUP_B, false, Some(ub), NOW - 60_000);
        a.store().chat_set_hidden(GROUP_B, true).unwrap();
        seed_row(&a, GROUP_C, "dm", true, Some(ub));
        seed_row(&a, [0x48; 32], "dm", false, Some(uc));
        a.send_message(GROUP, b"hi").expect("send");
        let history = a.store().chat_list_outbound(GROUP).unwrap().len() as u64;
        a.store()
            .chat_put_profile_if_absent(&ChatProfileRow {
                user_id: ub,
                nickname: "Bea".into(),
                avatar: None,
                avatar_mime: None,
                updated_at_ms: NOW,
                received_at_ms: NOW,
            })
            .unwrap();
        a.store().chat_upsert_invite_request(&waiting_request([0x52; 32], ub)).unwrap();
        a.store().chat_upsert_invite_request(&waiting_request([0x50; 32], uc)).unwrap();

        let gone = a.delete_contact(GROUP).expect("delete");
        assert_eq!(gone.conversations, 3, "every chat of that person");
        assert_eq!(gone.messages, history);
        assert!(history >= 1, "the premise: there was a message");
        for group in [GROUP, GROUP_B, GROUP_C] {
            assert!(a.store().chat_get_conversation(group).unwrap().is_none(), "{group:?}");
        }
        assert!(a.store().chat_list_outbound(GROUP).unwrap().is_empty(), "the history went");
        assert!(
            matches!(a.store().chat_get_conversation([0x48; 32]).unwrap(), Some(row) if !row.hidden && row.peer_user_id == Some(uc)),
            "the other contact stays"
        );
        assert!(a.store().chat_get_profile(ub).unwrap().is_none(), "their profile went");
        assert!(a.is_deleted_contact(ub).unwrap());
        assert!(!a.is_deleted_contact(uc).unwrap());
        assert!(
            matches!(a.list_invite_requests().unwrap().as_slice(), [row] if row.inviter_user_id == uc),
            "their waiting request went; the other one stays"
        );
    }

    #[test]
    fn a_deleted_contacts_message_is_dropped_silently() {
        let (mut a, mut b, ua, _ub) = established_pair();
        let (_seq, first, _t) = a.send_message(GROUP, b"hi").expect("send");
        assert!(b.receive_envelope(&first).expect("lands").iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })));
        b.take_pending_envelopes();
        b.delete_contact(GROUP).expect("delete");

        let (_seq, again, _t) = a.send_message(GROUP, b"again").expect("send");
        let events = b.receive_envelope(&again).expect("no error");
        assert!(events.is_empty(), "no event: {events:?}");
        assert!(b.store().chat_get_conversation(GROUP).unwrap().is_none(), "no row comes back");
        assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty(), "nothing stored");
        assert!(b.take_pending_envelopes().is_empty(), "no ack goes back");
        assert!(b.is_deleted_contact(ua).unwrap());
    }

    #[test]
    fn a_late_acceptance_of_the_deleted_invite_is_dropped_too() {
        let (mut a, mut b, _ua, ub) = established_pair();
        a.delete_contact(GROUP).expect("a deletes b");
        // b still holds the Welcome and accepts it after all.
        b.queue_invite_accepted(GROUP).expect("queued");
        let notice = b.take_pending_envelopes().remove(0);
        let events = a.receive_envelope(&notice).expect("no error");
        assert!(events.is_empty(), "{events:?}");
        assert!(a.store().chat_get_conversation(GROUP).unwrap().is_none(), "the contact does not come back");
        assert!(a.is_deleted_contact(ub).unwrap());
    }

    #[test]
    fn adding_their_card_again_rebuilds_the_link() {
        let (mut a, mut b, _ua, ub) = established_pair();
        a.delete_contact(GROUP).expect("delete");
        assert!(a.is_deleted_contact(ub).unwrap());
        let card = b.legacy_identity_card(&[]).expect("card");
        let (_applied, _welcome, _targets) =
            a.add_contact_from_qr(&card.encode(), NOW, GROUP_B, [5u8; 32]).expect("a fresh invite");
        assert!(!a.is_deleted_contact(ub).unwrap(), "the new invite clears the tombstone");
        assert!(matches!(a.store().chat_get_conversation(GROUP_B).unwrap(), Some(row) if row.pending_peer));
    }

    #[test]
    fn accepting_a_new_invite_from_a_deleted_contact_rebuilds_the_link() {
        let (mut a, mut b, _ua, ub) = established_pair();
        // Both sides deleted each other, so b's new invite passes its gate.
        a.delete_contact(GROUP).expect("a deletes b");
        b.delete_contact(GROUP).expect("b deletes a");
        let card_a = a.legacy_identity_card(&[]).expect("card");
        let (_applied, welcome, _targets) =
            b.add_contact_from_qr(&card_a.encode(), NOW, GROUP_B, [5u8; 32]).expect("b invites a again");
        // Manual policy on a (ChatCore::new): the request waits for the user.
        let events = a.receive_envelope(&welcome).expect("a request");
        let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else {
            panic!("a request, not a join: {events:?}");
        };
        assert!(a.is_deleted_contact(ub).unwrap(), "the request alone changes nothing");
        a.accept_invite(sender_device_pk).expect("a accepts");
        assert!(!a.is_deleted_contact(ub).unwrap(), "the acceptance clears the tombstone");

        let (_seq, env, _t) = b.send_message(GROUP_B, b"new chat").expect("send");
        let events = a.receive_envelope(&env).expect("receive");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })), "{events:?}");
    }

    #[test]
    fn a_readded_contact_acceptance_and_message_land_on_the_new_chat() {
        // The desktop side of "delete, then add their fresh card": the
        // acceptance flips the invite to established and the contact's
        // first message lands on the new chat (2026-11-29, real-machine
        // report "the probe writes, the desktop hears nothing").
        let (mut a, mut b, _ua, _ub) = established_pair();
        a.delete_contact(GROUP).expect("a deletes b");
        let card = b.legacy_identity_card(&[]).expect("fresh card");
        let (_applied, welcome, _targets) =
            a.add_contact_from_qr(&card.encode(), NOW, GROUP_B, [5u8; 32]).expect("re-add");
        let events = b.receive_envelope(&welcome).expect("request");
        let [ChatEvent::InviteReceived { sender_device_pk }] = events[..] else { panic!("{events:?}") };
        b.accept_invite(sender_device_pk).expect("b accepts");
        let ia = b.take_pending_envelopes().remove(0);
        let events = a.receive_envelope(&ia).expect("ia");
        assert!(matches!(events.as_slice(), [ChatEvent::InviteAccepted { .. }]), "{events:?}");
        let row = a.store().chat_get_conversation(GROUP_B).unwrap().expect("the chat");
        assert!(!row.pending_peer && !row.hidden, "{row:?}");

        let (_seq, env, _t) = b.send_message(GROUP_B, b"probe says").expect("b sends");
        let events = a.receive_envelope(&env).expect("a receives");
        assert!(
            matches!(events.as_slice(), [ChatEvent::MessageNew { group_id, inbound: true, .. }] if *group_id == GROUP_B),
            "{events:?}"
        );
        let history = a.store().chat_list_outbound(GROUP_B).unwrap();
        assert_eq!(
            history.iter().map(|r| (r.kind, r.sender_device_pk.is_some())).collect::<Vec<_>>(),
            vec![(CHAT_ROW_KIND_INVITE_ACCEPTED, true), (CHAT_ROW_KIND_CHAT, true)]
        );
    }

    /// a invites b through the real add flow with b's card and b joins
    /// (fresh_core's Auto policy): the pair is established, so a holds a
    /// spent card record for it.
    fn accepted_invite(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore, crate::card::IdentityCard) {
        let (mut a, mut b, card) = unanswered_invite(seed_a, seed_b);
        // Real time: the record's three days are counted on the wall clock.
        let events = b.receive_envelope(&card.1).expect("b joins");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })), "{events:?}");
        let ia = b.take_pending_envelopes().remove(0);
        let _ = a.receive_envelope(&ia).expect("a gets the acceptance");
        (a, b, card.0)
    }

    #[test]
    fn a_card_whose_invite_was_accepted_is_refused_the_second_time() {
        // The real-machine report: delete the contact, scan their old card
        // again, the invite goes out and the probe answers NotActive.
        let (mut a, _b, card) = accepted_invite(31, 32);
        a.delete_contact(GROUP).expect("a deletes b");
        let again = a.add_contact_from_qr(&card.encode(), now_ms(), GROUP_B, [5u8; 32]);
        assert!(matches!(again, Err(ChatError::CardUsed { group_id }) if group_id == GROUP), "{:?}", again.err());
        assert!(a.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "a refusal writes no chat");
        assert!(a.store().chat_list_pending_invites().unwrap().is_empty(), "and sends no invite");
        assert!(!a.store().mls_list_conversations().unwrap().iter().any(|r| r.group_id == GROUP_B), "no group either");
    }

    #[test]
    fn a_card_whose_invite_was_never_answered_can_be_used_again() {
        // Removed before b answered: their side never spent the KeyPackage,
        // so the same card may carry the new invite, and b can still join.
        let (mut a, mut b, card) = unanswered_invite(41, 42);
        a.delete_contact(GROUP).expect("a removes the invite");
        let (_applied, welcome, _t) =
            a.add_contact_from_qr(&card.0.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("the same card again");
        let events = b.receive_envelope(&welcome).expect("b joins on the second welcome");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { group_id } if *group_id == GROUP_B)), "{events:?}");
    }

    /// a invites b with b's card and the Welcome has not reached b yet:
    /// `(a, b, (card, welcome))`.
    type UnansweredInvite = (ChatCore, ChatCore, (crate::card::IdentityCard, MessageEnvelope));

    fn unanswered_invite(seed_a: u8, seed_b: u8) -> UnansweredInvite {
        let mut a = fresh_core(seed_a);
        let mut b = fresh_core(seed_b);
        let card = b.legacy_identity_card(&[]).expect("card");
        let (_applied, welcome, _t) =
            a.add_contact_from_qr(&card.encode(), now_ms(), GROUP, [3u8; 32]).expect("first add");
        (a, b, (card, welcome))
    }

    #[test]
    fn a_spent_card_is_refused_for_three_days() {
        let marked_after = now_ms();
        let (mut a, _b, card) = accepted_invite(51, 52);
        a.delete_contact(GROUP).expect("a deletes b");
        // The record was marked somewhere after `marked_after`; three days
        // less a millisecond from then is inside the window for sure, a
        // minute past it is outside for sure.
        let again = a.add_contact_from_qr(&card.encode(), marked_after + 3 * DAY - 1, GROUP_B, [5u8; 32]);
        assert!(matches!(again, Err(ChatError::CardUsed { .. })), "still inside the window: {:?}", again.err());
        let (_applied, _welcome, _t) =
            a.add_contact_from_qr(&card.encode(), marked_after + 3 * DAY + 60_000, GROUP_B, [5u8; 32]).expect("aged out");
    }

    #[test]
    fn a_group_chat_with_a_deleted_contact_still_lands() {
        // Three members, the way join_group_from_qr_external_join_converges
        // builds it: a, c, then b through the external join.
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let mut c = fresh_core(23);
        let route_ids = ocn_core::route::derive_route(&GROUP, &[8u8; 32], &a.identity.root.public_key());
        let credential = |core: &ChatCore| OcnSigner::credential(&core.identity.root.user_id(), &core.identity.device);
        let sa = OcnSigner::new(&a.identity.device);
        a.mls.create_group(&sa, &credential(&a), GROUP, route_ids.route_id, [8u8; 32]).expect("create");
        let prepared = c.mls.prepare_key_package(&OcnSigner::new(&c.identity.device), &credential(&c)).expect("prepare");
        let pack = a
            .mls
            .invite(&sa, GROUP, &prepared.key_package, &ticket_for(&a.identity.root, &c.identity, &route_ids))
            .expect("invite");
        let welcome = welcome_envelope(&a.identity, &route_ids, pack);
        assert!(matches!(
            c.mls.handle_envelope(&welcome, &a.identity.device.public_key()).expect("c joins"),
            Handled::JoinCompleted { .. }
        ));
        let info = a.mls.export_group_info_bytes(&sa, GROUP).expect("export");
        let card = crate::card::build_group_invite_card(&info, &ticket_for(&a.identity.root, &b.identity, &route_ids));
        let (commit, _group) = b.join_group_from_qr(&card.encode()).expect("b joins");
        let _ = a.receive_envelope(&commit).expect("a applies");
        let _ = c.receive_envelope(&commit).expect("c applies");
        a.mls
            .set_route_ticket(GROUP, ticket_for(&a.identity.root, &a.identity, &route_ids))
            .expect("own ticket");
        // b deletes a as a contact, over a DM that is theirs alone.
        let ua = a.user_id();
        seed_row(&b, GROUP_B, "dm", false, Some(ua));
        b.delete_contact(GROUP_B).expect("delete");
        assert!(b.is_deleted_contact(ua).unwrap());

        let env = seal_from(&mut a, &ChatPayload::chat(b"in the group").encode());
        let events = b.receive_envelope(&env).expect("receive");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })), "{events:?}");
        assert_eq!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().kind, "group");
    }

    #[test]
    fn deleting_what_is_not_a_contact_is_refused() {
        let (mut a, _b, _ua, _ub) = established_pair();
        assert!(matches!(a.delete_contact([6u8; 32]), Err(ChatError::NotFound)), "no such chat");
        seed_row(&a, GROUP_B, "group", false, None);
        assert!(matches!(a.delete_contact(GROUP_B), Err(ChatError::NotADm)), "a group has no contact to delete");
        assert!(a.store().chat_get_conversation(GROUP_B).unwrap().is_some());
    }


    use crate::profile::PictureError;

    // ---- Profile sync (V1.1-B spec §3-§6). `seal_from` and the profile
    // ---- stamps use the wall clock: a stamp is checked against the
    // ---- receiver's "now + 24h", and NOW is days ahead of it.

    /// A conversation row as the handshake leaves it, new columns included.
    fn seed_row(core: &ChatCore, group_id: [u8; 32], kind: &str, pending: bool, peer: Option<[u8; 32]>) {
        seed_row_full(core, group_id, kind, pending, peer, NOW)
    }

    /// A DM conversation row with `created_at_ms` of its own (ordering
    /// matters to the one-off dedupe).
    fn seed_row_at(core: &ChatCore, group_id: [u8; 32], pending: bool, peer: Option<[u8; 32]>, created_at_ms: u64) {
        seed_row_full(core, group_id, "dm", pending, peer, created_at_ms)
    }

    fn seed_row_full(
        core: &ChatCore,
        group_id: [u8; 32],
        kind: &str,
        pending: bool,
        peer: Option<[u8; 32]>,
        created_at_ms: u64,
    ) {
        core.store()
            .chat_upsert_conversation(&ChatConversationRow {
                group_id,
                kind: kind.into(),
                display_name: None,
                note: None,
                pending_peer: pending,
                created_at_ms,
                peer_user_id: peer,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .expect("row");
    }

    /// A joined DM with an established row on both sides and no profile.
    fn established_pair() -> (ChatCore, ChatCore, [u8; 32], [u8; 32]) {
        let (a, b, ua, ub) = dm_pair();
        seed_row(&a, GROUP, "dm", false, Some(ub));
        seed_row(&b, GROUP, "dm", false, Some(ua));
        (a, b, ua, ub)
    }

    /// V1.2 tests: one owner with several contacts. Each contact is a DM
    /// built the way `dm_pair` builds its one, on its own group id, with
    /// an established row on both sides. Returns (owner, contacts, owner
    /// user id, contact user ids, the DM group ids in contact order).
    #[allow(clippy::type_complexity)] // the five-tuple is the fixture's contract
    fn owner_with_contacts(
        seeds: &[u8],
    ) -> (ChatCore, Vec<ChatCore>, [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>) {
        owner_with_contacts_in(seeds, service())
    }

    /// The same with the owner's MLS service chosen by the caller (a
    /// file-backed store for the restart tests).
    #[allow(clippy::type_complexity)] // the five-tuple is the fixture's contract
    fn owner_with_contacts_in(
        seeds: &[u8],
        a: MlsService,
    ) -> (ChatCore, Vec<ChatCore>, [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>) {
        let owner = crate::identity::identity_from_secret([11u8; 32]);
        let mut a = a;
        let sa = OcnSigner::new(&owner.device);
        let cred_a = OcnSigner::credential(&owner.root.user_id(), &owner.device);
        let mut contacts = Vec::new();
        let mut ids = Vec::new();
        let mut dms = Vec::new();
        for seed in seeds {
            let dm = [*seed; 32];
            let other = crate::identity::identity_from_secret([*seed; 32]);
            let route_ids = ocn_core::route::derive_route(&dm, &[3u8; 32], &owner.root.public_key());
            let cred_b = OcnSigner::credential(&other.root.user_id(), &other.device);
            let mut b = service();
            let sb = OcnSigner::new(&other.device);
            a.create_group(&sa, &cred_a, dm, route_ids.route_id, [3u8; 32]).expect("create dm");
            let prepared = b.prepare_key_package(&sb, &cred_b).expect("prepare");
            let pack = a
                .invite(&sa, dm, &prepared.key_package, &ticket_for(&owner.root, &other, &route_ids))
                .expect("invite");
            let welcome = welcome_envelope(&owner, &route_ids, pack);
            assert!(matches!(
                b.handle_envelope(&welcome, &owner.device.public_key()).expect("joins"),
                Handled::JoinCompleted { .. }
            ));
            a.set_route_ticket(dm, ticket_for(&owner.root, &owner, &route_ids)).expect("own ticket");
            ids.push(other.root.user_id());
            contacts.push(ChatCore::new(b, other));
            dms.push(dm);
        }
        let a = ChatCore::new(a, owner);
        let ua = a.user_id();
        for (dm, id) in dms.iter().zip(ids.iter()) {
            seed_row(&a, *dm, "dm", false, Some(*id));
        }
        (a, contacts, ua, ids, dms)
    }

    /// The relay in one line: what `sender` queued for the DM `dm` goes to
    /// `receiver`; everything else stays queued. Returns the receiver's events.
    fn deliver_dm(sender: &mut ChatCore, receiver: &mut ChatCore, dm: [u8; 32]) -> Vec<ChatEvent> {
        let route = sender.route_of_group(dm).expect("dm route");
        let mut events = Vec::new();
        for envelope in sender.take_pending_envelopes() {
            let Ok(body) = MessageEnvelopeBody::decode(envelope.body_bytes.as_slice()) else {
                continue;
            };
            if body.route_id == route {
                events.extend(receiver.receive_envelope(&envelope).expect("receive"));
            } else {
                sender.stash_envelope(envelope);
            }
        }
        events
    }

    /// How many queued envelopes ride `group_id`'s route; the queue is put
    /// back untouched.
    fn queued_for(core: &mut ChatCore, group_id: [u8; 32]) -> usize {
        let route = core.route_of_group(group_id).expect("route");
        let pending = core.take_pending_envelopes();
        let n = pending
            .iter()
            .filter(|e| {
                MessageEnvelopeBody::decode(e.body_bytes.as_slice())
                    .map(|b| b.route_id == route)
                    .unwrap_or(false)
            })
            .count();
        for e in pending {
            core.stash_envelope(e);
        }
        n
    }

    /// A finished three-member group: the owner created it, both contacts
    /// took their cards, asked to join, and joined through the Welcome.
    /// Returns (owner, members, group id, owner id, member ids, dm ids).
    #[allow(clippy::type_complexity)] // the six-tuple is the fixture's contract
    fn trio() -> (ChatCore, Vec<ChatCore>, [u8; 32], [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>) {
        trio_from(owner_with_contacts(&[21, 22]))
    }

    /// `trio` over an owner fixture the caller built.
    #[allow(clippy::type_complexity)] // the six-tuple is the fixture's contract
    fn trio_from(
        pair: (ChatCore, Vec<ChatCore>, [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>),
    ) -> (ChatCore, Vec<ChatCore>, [u8; 32], [u8; 32], Vec<[u8; 32]>, Vec<[u8; 32]>) {
        let (mut a, mut members, ua, ids, dms) = pair;
        let (group_id, events) = a.create_group("Plans", &ids, NOW).expect("create");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::GroupCreated { group_id: g } if *g == group_id)));
        for (m, dm) in members.iter_mut().zip(dms.iter()) {
            let dm = *dm;
            let card = deliver_dm(&mut a, m, dm);
            assert!(card.iter().any(|e| matches!(e, ChatEvent::GroupInviteChanged { dm_group_id, target_group_id } if *dm_group_id == dm && *target_group_id == group_id)));
            let _ = m.respond_group_invite(group_id, true, NOW).expect("request");
            let _ = deliver_dm(m, &mut a, dm);
            let joined = deliver_dm(&mut a, m, dm);
            assert!(joined.iter().any(|e| matches!(e, ChatEvent::GroupJoined { group_id: g } if *g == group_id)));
        }
        // The add commits ride the group route; on the wire every current
        // member takes them from the relay push. Here: hand them over here.
        for envelope in a.take_pending_envelopes() {
            for m in members.iter_mut() {
                let _ = m.receive_envelope(&envelope);
            }
        }
        assert_eq!(a.group_members(group_id).expect("members").len(), ids.len() + 1);
        // The add commits ride the group route and are consumed above; the
        // LAST joiner never sees them (its Welcome already carried the
        // tree), while the first one applies the later add as a commit and
        // writes the member_joined line itself. Drop whatever is left so a
        // test starts from an empty queue.
        let _ = a.take_pending_envelopes();
        (a, members, group_id, ua, ids, dms)
    }

    #[test]
    fn create_group_sends_an_invite_card_over_each_dm() {
        let (mut a, contacts, ua, ids, dms) = owner_with_contacts(&[21, 22]);
        let (group_id, events) = a.create_group("Plans", &ids, NOW).expect("create");
        assert_eq!(events.iter().filter(|e| matches!(e, ChatEvent::MessageNew { inbound: false, .. })).count(), 2, "one outbound card per member");
        for (dm, (card_dm, seq)) in dms.iter().zip(events.iter().filter_map(|e| match e {
            ChatEvent::MessageNew { group_id, local_seq, inbound: false } => Some((*group_id, *local_seq)),
            _ => None,
        })) {
            assert_eq!(card_dm, *dm, "the card sits on the member's DM");
            let own = a.timeline(*dm).expect("timeline").into_iter().find(|r| r.local_seq == seq).expect("own card row");
            assert_eq!(own.kind, CHAT_ROW_KIND_GROUP_INVITE);
            assert!(!own.inbound);
            assert_eq!(own.state, crate::state::STATE_R0, "rides the normal R0-R2 send path");
        }
        assert!(a.store().chat_list_group_invites_by_status(GROUP_INVITE_PENDING).expect("invites").is_empty(), "the owner keeps no invite rows");
        let mut members = contacts;
        for (m, (dm, id)) in members.iter_mut().zip(dms.iter().zip(ids.iter())) {
            let dm = *dm;
            assert_eq!(queued_for(&mut a, dm), 1, "the card is the only envelope on this DM");
            let received_at = m.now();
            let card = deliver_dm(&mut a, m, dm);
            let seq = card.iter().find_map(|e| match e { ChatEvent::MessageNew { local_seq, inbound: true, .. } => Some(*local_seq), _ => None }).expect("the card landed");
            assert!(card.iter().any(|e| matches!(e, ChatEvent::GroupInviteChanged { dm_group_id, target_group_id } if *dm_group_id == dm && *target_group_id == group_id)));
            let row = m.timeline(dm).expect("timeline").into_iter().find(|r| r.local_seq == seq).expect("card row");
            assert_eq!(row.kind, CHAT_ROW_KIND_GROUP_INVITE);
            let body = GroupInviteRowBody::decode(row.body.as_slice()).expect("card body");
            assert_eq!(body.target_group_id, group_id.to_vec());
            assert_eq!(body.group_name, "Plans");
            let invite = m.store().chat_get_group_invite(group_id).expect("invite").expect("row");
            assert_eq!(invite.status, GROUP_INVITE_PENDING);
            assert_eq!(invite.dm_group_id, dm);
            assert_eq!(invite.inviter_user_id, ua, "the inviter is the MLS-authenticated sender");
            assert!(invite.received_at_ms >= received_at, "the arrival is stamped with this side's clock");
            assert_eq!(m.invite_status_for(group_id), GROUP_INVITE_PENDING);
            assert_eq!(queued_for(m, dm), 2, "acked like any DM message, plus the first-contact profile pull");
            assert_eq!(id.len(), 32);
            assert!(m.store().chat_get_conversation(group_id).expect("conv").is_none(), "no group row before the join");
        }
    }

    #[test]
    fn invite_to_group_refuses_non_owners_self_and_strangers() {
        let (mut a, members, _group_id, _ua, ids, _dms) = trio();
        // The Welcome-path add commits trio leaves queued ride the group
        // route; only what the refusals below queue may count here.
        let _ = a.take_pending_envelopes();
        let group_id = a.store().chat_list_conversations().expect("rows").into_iter().find(|r| r.kind == "group").expect("group row").group_id;
        assert!(matches!(a.invite_to_group(group_id, a.user_id(), NOW), Err(ChatError::CannotAddSelf)));
        assert!(matches!(a.invite_to_group(group_id, [9u8; 32], NOW), Err(ChatError::NotFound)), "no DM with this user");
        assert!(matches!(a.invite_to_group(group_id, ids[0], NOW), Err(ChatError::AlreadyGroupMember)));
        let mut b = members.into_iter().next().expect("member");
        assert!(matches!(b.invite_to_group(group_id, ids[1], NOW), Err(ChatError::NotGroupOwner)));
        assert_eq!(queued_for(&mut a, group_id), 0);
    }

    #[test]
    fn a_join_request_carries_a_fresh_key_package_and_reshends_every_minute() {
        let (mut a, contacts, _ua, ids, dms) = owner_with_contacts(&[21]);
        let (group_id, _) = a.create_group("Plans", &ids, NOW).expect("create");
        let mut b = contacts.into_iter().next().expect("contact");
        let _ = deliver_dm(&mut a, &mut b, dms[0]);
        let _ = b.take_pending_envelopes();
        let events = b.request_group_join(group_id, NOW).expect("request");
        assert!(matches!(events.as_slice(), [ChatEvent::GroupInviteChanged { dm_group_id, target_group_id }] if *dm_group_id == dms[0] && *target_group_id == group_id));
        let invite = b.store().chat_get_group_invite(group_id).expect("invite").expect("row");
        assert_eq!(invite.status, GROUP_INVITE_REQUESTED);
        assert_eq!(invite.requested_at_ms, NOW);
        assert!(invite.key_package_hash.is_some() && !invite.key_package.is_empty());
        assert_eq!(queued_for(&mut b, dms[0]), 1, "no timeline row, one envelope");
        assert!(b.timeline(dms[0]).expect("timeline").iter().all(|r| r.kind != CHAT_ROW_KIND_CHAT));
        // 59 s later: nothing; at 60 s: the same package again.
        assert!(b.resend_group_join_requests(NOW + 59_999).expect("resend").is_empty());
        assert_eq!(queued_for(&mut b, dms[0]), 1);
        assert!(b.resend_group_join_requests(NOW + 60_000).expect("resend").is_empty(), "a resend is not an event");
        assert_eq!(queued_for(&mut b, dms[0]), 2);
        // Seven days: "unresponsive", the package withdrawn, no more sends.
        let events = b.resend_group_join_requests(NOW + JOIN_REQUEST_GIVE_UP_MS).expect("resend");
        assert!(matches!(events.as_slice(), [ChatEvent::GroupInviteChanged { dm_group_id, target_group_id }] if *dm_group_id == dms[0] && *target_group_id == group_id));
        assert_eq!(b.store().chat_get_group_invite(group_id).expect("invite").expect("row").status, GROUP_INVITE_UNRESPONSIVE);
        assert!(b.resend_group_join_requests(NOW + JOIN_REQUEST_GIVE_UP_MS + JOIN_REQUEST_RETRY_MS).expect("resend").is_empty());
        assert_eq!(queued_for(&mut b, dms[0]), 2);
        // Asking again after that (R15): a fresh package.
        let first = b.store().chat_get_group_invite(group_id).expect("invite").expect("row").key_package_hash;
        let _ = b.request_group_join(group_id, NOW + JOIN_REQUEST_GIVE_UP_MS + 2 * JOIN_REQUEST_RETRY_MS).expect("again");
        let again = b.store().chat_get_group_invite(group_id).expect("invite").expect("row");
        assert_eq!(again.status, GROUP_INVITE_REQUESTED);
        assert_ne!(again.key_package_hash, first, "a fresh KeyPackage each time");
    }

    #[test]
    fn cancelling_stops_the_resend_and_the_package_is_withdrawn() {
        let (mut a, contacts, _ua, ids, dms) = owner_with_contacts(&[21]);
        let (group_id, _) = a.create_group("Plans", &ids, NOW).expect("create");
        let mut b = contacts.into_iter().next().expect("contact");
        let _ = deliver_dm(&mut a, &mut b, dms[0]);
        // The card's ack and the profile pull are not the request's business.
        let _ = b.take_pending_envelopes();
        let _ = b.request_group_join(group_id, NOW).expect("request");
        let hash = b.store().chat_get_group_invite(group_id).expect("invite").expect("row").key_package_hash.expect("hash");
        let events = b.cancel_group_join(group_id, NOW + 1).expect("cancel");
        assert!(matches!(events.as_slice(), [ChatEvent::GroupInviteChanged { dm_group_id, target_group_id }] if *dm_group_id == dms[0] && *target_group_id == group_id));
        assert_eq!(b.store().chat_get_group_invite(group_id).expect("invite").expect("row").status, GROUP_INVITE_DECLINED);
        assert!(b.mls.discard_key_package(hash).is_err(), "withdrawn at cancel: a late Welcome cannot be opened");
        assert!(b.resend_group_join_requests(NOW + 120_000).expect("resend").is_empty());
        assert_eq!(queued_for(&mut b, dms[0]), 1, "only the first request was ever queued");
        // Declining before asking is the same status.
        assert!(matches!(b.cancel_group_join(group_id, NOW), Err(ChatError::NotFound)), "already declined");
    }

    #[test]
    fn the_owner_answers_a_join_request_with_a_welcome_and_the_add_commit() {
        let (a, members, group_id, ua, ids, _dms) = trio();
        let b = &members[0];
        assert_eq!(a.group_members(group_id).expect("members").len(), 3);
        assert_eq!(a.mls.epoch(group_id).expect("epoch"), 2, "two adds on a fresh group: 0 -> 2");
        let (_, claims) = a.effective_ticket(group_id).expect("ticket").expect("ticket");
        assert_eq!(claims.member_user_id, ua.to_vec(), "the owner sends with its own ticket after inviting");
        assert_eq!(claims.issuer_user_id, ua.to_vec());
        assert_eq!(b.group_owner_user_id(group_id).expect("owner"), ua, "the joiner learned the owner from the pack's ticket");
        let invite = b.store().chat_get_group_invite(group_id).expect("invite").expect("row");
        assert_eq!(invite.status, GROUP_INVITE_JOINED);
        assert!(a.store().chat_get_group_request(invite.key_package_hash.expect("hash")).expect("request").is_some(), "the owner remembers who asked");
        let row = b.store().chat_get_conversation(group_id).expect("conv").expect("row");
        assert_eq!(row.kind, "group");
        assert_eq!(row.display_name.as_deref(), Some("Plans"), "the name came with the Welcome");
        assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(0));
        let line = b.timeline(group_id).expect("timeline");
        assert_eq!(line.len(), 2, "joined, then the add commit that named C");
        let body = SystemRowBody::decode(line[0].body.as_slice()).expect("body");
        assert_eq!(body.event, u32::from(SYSTEM_EVENT_JOINED));
        assert_eq!(body.actor_user_id, ids[0].to_vec());
        // The add commit the Welcome did not cover lands later (R17-era
        // handling): B reads it and writes the member_joined line itself.
        let body = SystemRowBody::decode(line[1].body.as_slice()).expect("body");
        assert_eq!(body.event, u32::from(SYSTEM_EVENT_MEMBER_JOINED));
        assert_eq!(body.actor_user_id, ids[1].to_vec());
        assert!(!b.anchors_route(group_id).expect("anchors"), "a member does not anchor the route");
        assert_eq!(b.group_members(group_id).expect("members").len(), 3, "the joiner sees the whole roster");
    }

    #[test]
    fn a_repeated_join_request_gets_the_welcome_again() {
        let (mut a, members, group_id, _ua, ids, dms) = trio();
        let b = &members[0];
        let invite = b.store().chat_get_group_invite(group_id).expect("invite").expect("row");
        let request = GroupJoinRequest { key_package: invite.key_package.clone(), target_group_id: group_id.to_vec() };
        let before = a.group_members(group_id).expect("members").len();
        let _ = a.take_pending_envelopes();
        a.on_group_join_request(dms[0], ids[0], &request).expect("handled");
        assert_eq!(a.group_members(group_id).expect("members").len(), before, "nobody is added twice");
        assert_eq!(queued_for(&mut a, dms[0]), 1, "R20: the Welcome goes out again, on the DM");
        // Somebody already in the group who never asked: silent.
        let _ = a.take_pending_envelopes();
        a.on_group_join_request(dms[0], ids[0], &GroupJoinRequest { key_package: vec![1, 2, 3], target_group_id: group_id.to_vec() }).expect("handled");
        assert_eq!(queued_for(&mut a, dms[0]), 0);
    }

    #[test]
    fn a_join_request_for_a_group_we_do_not_own_is_ignored() {
        let (_a, members, group_id, _ua, ids, dms) = trio();
        let mut b = members.into_iter().next().expect("member");
        let junk = GroupJoinRequest { key_package: vec![1, 2, 3], target_group_id: group_id.to_vec() };
        let _ = b.take_pending_envelopes();
        b.on_group_join_request(dms[0], ids[1], &junk).expect("no error");
        assert_eq!(queued_for(&mut b, dms[0]), 0, "a member is not the owner: nothing happens");
        b.on_group_join_request(dms[0], ids[1], &GroupJoinRequest { key_package: vec![], target_group_id: vec![] }).expect("no error");
        b.on_group_join_request(dms[0], ids[1], &GroupJoinRequest { key_package: vec![1, 2, 3], target_group_id: [9u8; 32].to_vec() }).expect("no error");
        assert_eq!(queued_for(&mut b, dms[0]), 0);
    }

    /// Everything `sender` queued goes to `receiver`, whatever the route.
    fn deliver_all(sender: &mut ChatCore, receiver: &mut ChatCore) -> Vec<ChatEvent> {
        let mut events = Vec::new();
        for envelope in sender.take_pending_envelopes() {
            events.extend(receiver.receive_envelope(&envelope).expect("receive"));
        }
        events
    }

    fn message_type_of(envelope: &MessageEnvelope) -> i32 {
        MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())
            .expect("body")
            .message_type
    }

    /// Owner kicks the member `victim` (by user id) through the composed
    /// MLS operation; the commit and the control wait in the owner's queue.
    fn owner_kicks(a: &mut ChatCore, group_id: [u8; 32], victim: [u8; 32]) {
        let leaf = a
            .group_members(group_id)
            .expect("members")
            .into_iter()
            .find(|m| m.user_id == victim)
            .expect("victim in the roster")
            .leaf_index;
        let signer = OcnSigner::new(&a.identity.device);
        let out = a
            .mls
            .kick_and_rotate(&signer, &a.identity.root, group_id, &[leaf], [0xEE; 32], NOW)
            .expect("kick and rotate");
        if let Some(commit) = out.commit_envelope {
            a.stash_envelope(commit);
        }
        a.stash_envelope(out.control_envelope);
    }

    /// `(event, actor)` of every system line, in timeline order.
    fn system_events(core: &ChatCore, group_id: [u8; 32]) -> Vec<(u32, [u8; 32])> {
        core.timeline(group_id)
            .expect("timeline")
            .into_iter()
            .filter(|r| r.kind == CHAT_ROW_KIND_SYSTEM)
            .map(|r| {
                let body = SystemRowBody::decode(r.body.as_slice()).expect("body");
                let actor = <[u8; 32]>::try_from(body.actor_user_id.as_slice()).expect("actor");
                (body.event, actor)
            })
            .collect()
    }

    /// Whether `wanted` is among `events`. Only the three variants the
    /// group tests need (GroupUpdated, RouteRotated, RemovedFromGroup) are
    /// matched — extend it before using it for anything else.
    fn has(events: &[ChatEvent], wanted: &ChatEvent) -> bool {
        events.iter().any(|e| matches!((e, wanted), (ChatEvent::GroupUpdated { group_id: a }, ChatEvent::GroupUpdated { group_id: b }) if a == b)
            || matches!((e, wanted), (ChatEvent::RouteRotated { group_id: a }, ChatEvent::RouteRotated { group_id: b }) if a == b)
            || matches!((e, wanted), (ChatEvent::RemovedFromGroup { group_id: a, dissolved: x }, ChatEvent::RemovedFromGroup { group_id: b, dissolved: y }) if a == b && x == y))
    }

    /// V1.2 spec §5.1: the retained member reads a `removed` line naming
    /// the remover, installs the rotation, and nothing else moves.
    #[test]
    fn a_retained_member_reads_the_removal_and_installs_the_rotation() {
        let (mut a, members, group_id, ua, ids, _dms) = trio();
        let mut members = members;
        let b = &mut members[0];
        owner_kicks(&mut a, group_id, ids[1]);
        // The commit and the control ride the OLD route, and the owner
        // already installed the rotation, so `route_of_group` (the new
        // route) cannot count them; the queue itself is what counts.
        assert_eq!(a.pending_envelopes.len(), 2, "the commit and the control");
        let events = deliver_all(&mut a, b);
        assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "the control applied");
        assert_eq!(
            system_events(b, group_id),
            vec![
                (u32::from(SYSTEM_EVENT_JOINED), ids[0]),
                // The add commit the Welcome did not cover: B read it in
                // trio and wrote the member_joined line itself.
                (u32::from(SYSTEM_EVENT_MEMBER_JOINED), ids[1]),
                (u32::from(SYSTEM_EVENT_REMOVED), ua),
            ],
            "the actor of a removed line is the remover"
        );
        assert_eq!(b.group_members(group_id).expect("members").len(), 2);
        assert!(matches!(b.mls.route_phase(group_id, NOW).expect("phase"), ocn_client::mls::RoutePhase::DualTrack { .. }));
    }

    /// V1.2 spec §5.1: the removed member learns it from the commit, and
    /// every group command answers `group_removed` from then on.
    #[test]
    fn the_removed_member_is_told_and_refuses_commands() {
        let (mut a, members, group_id, _ua, ids, _dms) = trio();
        let mut members = members;
        let c = &mut members[1];
        owner_kicks(&mut a, group_id, ids[1]);
        let events = deliver_all(&mut a, c);
        assert!(has(&events, &ChatEvent::RemovedFromGroup { group_id, dissolved: false }));
        assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED));
        assert_eq!(system_events(c, group_id).len(), 1, "the removed side writes no line about itself");
        assert!(matches!(c.group_members(group_id), Err(ChatError::GroupRemoved)));
        assert!(matches!(c.request_group_join(group_id, NOW), Err(ChatError::NotFound)), "no way back through a request");
        let row = c.store().chat_get_conversation(group_id).expect("conv").expect("row");
        assert_eq!(row.kind, "group", "the row stays for the history");
    }

    /// Review Focus 1: a control ahead of its commit is buffered, not
    /// dropped, and the drain after the commit installs it.
    #[test]
    fn control_before_commit_is_applied_after_the_commit_lands() {
        let (mut a, members, group_id, _ua, ids, _dms) = trio();
        let mut members = members;
        let b = &mut members[0];
        owner_kicks(&mut a, group_id, ids[1]);
        let pending = a.take_pending_envelopes();
        let control = pending
            .iter()
            .find(|e| message_type_of(e) == MessageType::GroupControl as i32)
            .expect("control")
            .clone();
        let commit = pending
            .iter()
            .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("commit")
            .clone();
        let early = b.receive_envelope(&control).expect("receive");
        assert!(early.is_empty(), "nothing to report yet");
        assert!(matches!(b.mls.route_phase(group_id, NOW).expect("phase"), ocn_client::mls::RoutePhase::OldOnly));
        assert!(!b.mls.has_staged_control(group_id).expect("staged"), "buffered for the next epoch, not staged");
        let events = b.receive_envelope(&commit).expect("receive");
        assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "R17: the drain replayed the control");
        assert!(matches!(b.mls.route_phase(group_id, NOW).expect("phase"), ocn_client::mls::RoutePhase::DualTrack { .. }));
    }

    /// Review Focus 2 (chat half; the MLS half is Task 5's
    /// `rollback_restores_the_active_status`): a rollback puts a removed
    /// member back in — the chat row must not keep saying "removed", while
    /// a member that is really out keeps the flag.
    #[test]
    fn a_rolled_back_removal_clears_the_removed_flag() {
        let (mut a, mut members, group_id, _ua, ids, _dms) = trio();
        let (b_slice, c_slice) = members.split_at_mut(1);
        let b = &mut b_slice[0];
        let c = &mut c_slice[0];
        owner_kicks(&mut a, group_id, ids[1]);
        // A copy for the synthesized `RolledBack` arms (the envelope itself
        // is unused there); the owner's queue stays intact so C below still
        // receives the kick that really removes it.
        let pending = a.take_pending_envelopes();
        let kick = pending
            .iter()
            .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("commit")
            .clone();
        for envelope in pending {
            a.stash_envelope(envelope);
        }
        // B is active with a stale flag (what a rollback leaves behind).
        b.store().chat_set_removed(group_id, REMOVED_KICKED).expect("stale flag");
        assert!(matches!(b.group_members(group_id), Err(ChatError::GroupRemoved)));
        let events = b
            .apply_handled(Handled::RolledBack { group_id, epoch: 4 }, &kick, &a.identity.device.public_key())
            .expect("rolled back");
        assert!(matches!(events.as_slice(), [ChatEvent::GroupUpdated { group_id: g }] if *g == group_id));
        assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_NO), "active again: the flag goes");
        assert_eq!(b.group_members(group_id).expect("members").len(), 3, "and the roster answers again");
        // C is really out: the flag stays.
        let _ = deliver_all(&mut a, c);
        assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED));
        let events = c
            .apply_handled(Handled::RolledBack { group_id, epoch: 4 }, &kick, &a.identity.device.public_key())
            .expect("rolled back");
        assert!(events.is_empty());
        assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED), "still inactive: the flag stays");
    }

    /// N1 / Review Focus 2 with the R27 flag: a rollback rebuilds the
    /// pre-image with the LEAVING leaver still in the tree (Active), which
    /// is exactly the state the Focus-2 reset used to wipe. The leave must
    /// survive it — the `REMOVED_LEAVING` marker stays, the group stays
    /// not-live, and `on_rolled_back` queues one fresh proposal at once.
    #[test]
    fn a_rolled_back_commit_keeps_a_leaver_leaving_and_reproposes() {
        let (mut a, mut members, group_id, _ua, ids, _dms) = trio();
        let (b_slice, c_slice) = members.split_at_mut(1);
        let b = &mut b_slice[0];
        let c = &mut c_slice[0];
        let _ = c.leave_group(group_id, NOW).expect("C leaves");
        let _ = c.take_pending_envelopes();
        // A fresh owner commit races the proposal; the rollback verdict on
        // C lands with the leaver back in the rebuilt tree — Active.
        owner_kicks(&mut a, group_id, ids[0]);
        let pending = a.take_pending_envelopes();
        let kick = pending
            .iter()
            .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("commit")
            .clone();
        for envelope in pending {
            a.stash_envelope(envelope);
        }
        let _ = deliver_all(&mut a, b);
        let events = c
            .apply_handled(Handled::RolledBack { group_id, epoch: 4 }, &kick, &a.identity.device.public_key())
            .expect("rolled back");
        assert!(events.is_empty(), "a leaving group reports nothing on a rollback");
        assert_eq!(
            c.store().chat_removed(group_id).expect("removed"),
            Some(REMOVED_LEAVING),
            "the marker survives the rollback"
        );
        assert!(matches!(c.group_members(group_id), Err(ChatError::GroupRemoved)), "still not live");
        let pending = c.take_pending_envelopes();
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(), 1, "one fresh leave proposal");
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 0, "and no commit");
        assert!(c.leave_last_resend.contains_key(&group_id), "the safety net is armed again");
    }

    /// V1.2 spec §5.4: the chat reaction to a lost arbitration. On a REAL
    /// rollback the pre-commit tree is restored (the MLS half is pinned in
    /// mls.rs's `rollback_restores_the_active_status`), the victim is back
    /// in the tree, and `repropose_pending` rebuilds the removal — so
    /// `on_rolled_back` queues a fresh commit and a rebuilt control. That
    /// post-rollback state needs a forked lineage and is out of reach of
    /// the public API from this crate, so this pins the degraded half:
    /// with the change already standing (the kick merged locally, the
    /// victim gone from the tree), the stale action is consumed, nothing
    /// is re-proposed, and only the armed rotation remains.
    #[test]
    fn a_rolled_back_removal_with_the_change_already_standing_reproposes_nothing() {
        let (mut a, _members, group_id, _ua, ids, _dms) = trio();
        owner_kicks(&mut a, group_id, ids[1]);
        let commit = a
            .take_pending_envelopes()
            .into_iter()
            .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("commit");
        let events = a
            .apply_handled(Handled::RolledBack { group_id, epoch: 3 }, &commit, &a.identity.device.public_key())
            .expect("rolled back");
        assert!(events.is_empty(), "nothing to report: the removal already stands");
        assert!(a.take_pending_envelopes().is_empty(), "no re-proposed commit, no rebuilt control");
        assert!(a.mls.pending_route(group_id).expect("pending route").is_some(), "the rotation stays armed");
        assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), ocn_client::mls::RoutePhase::DualTrack { .. }));
    }

    /// V1.2 spec §5.4: on a REAL rollback the pre-commit tree is restored
    /// (mls.rs `rollback_restores_the_active_status`) — the victim is back
    /// in the tree and the pending action survives — so `on_rolled_back`
    /// re-proposes the removal at the winning epoch and queues a rebuilt
    /// control. The competing commit comes from a peer member (no
    /// ownership gate at the MLS layer) at the same base epoch, and the
    /// arbiter's id ordering is hashed from the wall-clock stamp, so the
    /// fixture is rebuilt until A's kick loses it (about half the runs;
    /// the pin-ordering technique is mls.rs's
    /// `forged_small_id_candidate_leaves_state_untouched`).
    #[test]
    fn a_rolled_back_removal_is_reproposed_with_a_fresh_control() {
        let mut rolled = false;
        for _attempt in 0..8 {
            let (mut a, mut members, group_id, _ua, ids, _dms) = trio();
            let b = &mut members[0];
            // B proposes an add at the same base epoch (the MLS layer has
            // no ownership gate); its commit id is the candidate id.
            let (_, route_key) = a.stored_route(group_id).expect("stored").expect("row");
            let route_ids =
                ocn_core::route::derive_route(&group_id, &route_key, &a.identity.root.public_key());
            let mut racer = fresh_core(199);
            let sr = OcnSigner::new(&racer.identity.device);
            let cred = OcnSigner::credential(&racer.identity.root.user_id(), &racer.identity.device);
            let prepared = racer.mls.prepare_key_package(&sr, &cred).expect("prepare");
            let sb = OcnSigner::new(&b.identity.device);
            b.mls
                .invite(
                    &sb,
                    group_id,
                    &prepared.key_package,
                    &ticket_for(&a.identity.root, &racer.identity, &route_ids),
                )
                .expect("B invites a racer");
            let competing = b.mls.pending_commit(group_id).expect("pending").expect("pinned");
            let _ = a.take_pending_envelopes();
            a.kick_member(group_id, ids[1], NOW).expect("kick");
            // The lost commit never reached a relay (that is why nobody
            // converged on it): drop the stale queue, the re-proposal below
            // replaces it.
            let _ = a.take_pending_envelopes();
            let pin = a
                .mls
                .conversation_row(&group_id)
                .expect("row")
                .expect("exists")
                .applied_commit_id
                .expect("pin");
            // The arbiter (ocn-core §4.1) converges on the SMALLER id: A's
            // kick loses only when its id is the larger one.
            if pin.as_slice() <= competing.message_id.as_slice() {
                continue; // A's kick would win the arbitration: rebuild
            }
            // B's commit wins: A rolls back onto a tree that still has C.
            let events = a.receive_envelope(&competing).expect("rolled back");
            assert!(
                has(&events, &ChatEvent::RouteRotated { group_id }),
                "the re-proposal installed a rebuilt control"
            );
            let pending = a.take_pending_envelopes();
            assert_eq!(
                pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(),
                1,
                "the removal is re-proposed as a fresh commit"
            );
            assert_eq!(
                pending.iter().filter(|e| message_type_of(e) == MessageType::GroupControl as i32).count(),
                1,
                "the control is rebuilt for the winning lineage"
            );
            rolled = true;
            break;
        }
        assert!(rolled, "no run where the peer's commit won the id ordering");
    }

    /// V1.2 spec §5.2: the owner's command rotates, writes the owner-side
    /// line, and the owner's own tick has a commit to re-send until a
    /// relay takes it.
    #[test]
    fn kick_member_rotates_the_route_and_writes_the_owner_side_line() {
        let (mut a, members, group_id, ua, ids, _dms) = trio();
        let mut members = members;
        let b = &mut members[0];
        let events = a.kick_member(group_id, ids[1], NOW).expect("kick");
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }));
        assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
        assert_eq!(
            system_events(&a, group_id).last(),
            Some(&(u32::from(SYSTEM_EVENT_REMOVED), ua)),
            "the command side writes its own line, with itself as actor"
        );
        assert_eq!(a.group_members(group_id).expect("members").len(), 2);
        assert!(a.mls.pending_commit(group_id).expect("pending commit").is_some(), "R5: armed until a relay confirms");
        assert!(a.mls.pending_route(group_id).expect("pending route").is_some());
        // The commit and the control ride the OLD route, and the owner
        // already installed the rotation, so `route_of_group` (the new
        // route) cannot count them; the queue itself is what counts.
        assert_eq!(a.pending_envelopes.len(), 2, "commit and control");
        // One relay echo ends the commit's resend loop; both envelopes go
        // back into the queue so B below receives the commit itself.
        let pending = a.take_pending_envelopes();
        let commit = pending
            .iter()
            .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("commit")
            .clone();
        a.on_envelope_accepted(&commit).expect("accepted");
        assert!(a.mls.pending_commit(group_id).expect("pending commit").is_none());
        for envelope in pending {
            a.stash_envelope(envelope);
        }
        // A second kick of the same person: nothing left to remove.
        assert!(matches!(a.kick_member(group_id, ids[1], NOW), Err(ChatError::NotFound)));
        let _ = deliver_all(&mut a, b);
        assert_eq!(b.group_members(group_id).expect("members").len(), 2, "B applied it");
    }

    /// V1.2 spec §5.2: only the owner kicks, never themselves, never a
    /// stranger.
    #[test]
    fn kick_member_refuses_non_owners_the_owner_and_strangers() {
        let (mut a, members, group_id, ua, _ids, _dms) = trio();
        let mut members = members;
        let b = &mut members[0];
        assert!(matches!(b.kick_member(group_id, ua, NOW), Err(ChatError::NotGroupOwner)));
        assert!(matches!(a.kick_member(group_id, ua, NOW), Err(ChatError::CannotAddSelf)));
        assert!(matches!(a.kick_member(group_id, [0xEE; 32], NOW), Err(ChatError::NotFound)));
        assert!(a.store().chat_get_conversation(group_id).expect("conv").is_some(), "every refusal changed nothing");
    }

    /// V1.2 spec §5.5 / R26 + R27: a member leaves with a signed Remove
    /// proposal (OpenMLS refuses a self-removing commit); the row STAYS
    /// Active and keeps following until the owner's covering commit removes
    /// it — inbound group traffic is dropped meanwhile — and only the
    /// cover takes the row Inactive.
    #[test]
    fn leaving_tells_the_group_and_the_owner_rotates() {
        let (mut a, members, group_id, _ua, ids, _dms) = trio();
        let mut members = members;
        let (b, c) = members.split_at_mut(1);
        let (b, c) = (&mut b[0], &mut c[0]);
        assert!(matches!(a.leave_group(group_id, NOW), Err(ChatError::OwnerCannotLeave)), "the owner dissolves instead");
        let events = c.leave_group(group_id, NOW).expect("leave");
        assert!(matches!(events.as_slice(), [ChatEvent::GroupLeft { group_id: g }] if *g == group_id));
        assert_eq!(
            c.mls.conversation_row(&group_id).expect("row").expect("kept").status,
            MlsConversationStatus::Active,
            "R27: active until the covering commit lands"
        );
        let row = c.store().chat_get_conversation(group_id).expect("conv").expect("row");
        assert!(row.hidden, "off the list");
        assert_eq!(
            c.store().chat_removed(group_id).expect("removed"),
            Some(REMOVED_LEAVING),
            "leave proposed, waiting for the cover"
        );
        assert!(c.timeline(group_id).expect("timeline").is_empty(), "the history went with it");
        assert!(c.route_is_followed(group_id), "the pump keeps following until the commit");
        let pending = c.take_pending_envelopes();
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(), 1, "one leave proposal");
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 0, "a leaver commits nothing");
        assert!(matches!(c.send_message(group_id, b"bye"), Err(ChatError::GroupRemoved)), "nothing left to send");
        assert!(matches!(c.rename_group(group_id, "Mine", NOW), Err(ChatError::GroupRemoved)));
        // And a second leave on a REMOVED_LEAVING group is refused too: the
        // chat layer's live gate, not MLS, is what stops re-entry (R27).
        assert!(matches!(c.leave_group(group_id, NOW), Err(ChatError::GroupRemoved)));
        assert_eq!(
            c.take_pending_envelopes().iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(),
            0,
            "the refused leave queued nothing"
        );
        // Inbound group traffic after leaving lands NO row (the MLS row is
        // still Active, so the chat gate is what drops it).
        let (_seq, envelope, _t) = b.send_message(group_id, b"still there?").expect("B sends");
        let events = c.receive_envelope(&envelope).expect("C receives");
        assert!(!events.iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })), "no MessageNew");
        assert!(c.timeline(group_id).expect("timeline").is_empty(), "no row either");
        // Both retained members queue the proposal; only the owner acts on it.
        let mut events = Vec::new();
        for envelope in &pending {
            events.extend(a.receive_envelope(envelope).expect("A receives"));
            events.extend(b.receive_envelope(envelope).expect("B receives"));
        }
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "the owner rotates when it covers the leave");
        assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
        assert_eq!(system_events(&a, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_LEFT), ids[1])), "the owner reads: C left");
        assert!(
            !system_events(b, group_id).iter().any(|(e, _)| *e == u32::from(SYSTEM_EVENT_LEFT) || *e == u32::from(SYSTEM_EVENT_REMOVED)),
            "B wrote nothing yet"
        );
        assert_eq!(a.group_members(group_id).expect("members").len(), 2);
        // The covering rotation arms its window from the owner's own clock
        // (the proposal arrives at an uncontrolled moment), so the phase is
        // judged against that clock, not the fixture's NOW.
        assert!(matches!(a.mls.route_phase(group_id, a.now()).expect("phase"), RoutePhase::DualTrack { .. }));
        assert!(a.mls.pending_route(group_id).expect("pending route").is_some(), "the rotation is on the row");
        let wire = a.take_pending_envelopes();
        let events: Vec<_> = wire
            .iter()
            .flat_map(|envelope| b.receive_envelope(envelope).expect("B receives"))
            .collect();
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }));
        assert_eq!(system_events(b, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_LEFT), ids[1])), "the retained member reads: C left");
        assert_eq!(b.group_members(group_id).expect("members").len(), 2);
        // The leaver applies the covering commit itself: no events, no
        // rows, and only now does the row go Inactive.
        let events: Vec<_> = wire
            .iter()
            .flat_map(|envelope| c.receive_envelope(envelope).expect("C receives"))
            .collect();
        assert!(events.is_empty(), "the leaver was already gone locally");
        assert!(c.timeline(group_id).expect("timeline").is_empty());
        assert_eq!(
            c.mls.conversation_row(&group_id).expect("row").expect("kept").status,
            MlsConversationStatus::Inactive,
            "inactive only after the cover"
        );
        assert!(!c.route_is_followed(group_id), "now the pump stops");
        assert!(c.take_pending_envelopes().is_empty(), "covered: nothing to re-propose");
    }

    /// Final-review fix 1, the R27 consequence: when the covering commit
    /// lands with post-cover traffic parked behind it, the drain's trailing
    /// flush used to write the MLS row back to Active — so the pump followed
    /// a dead route for good and the safety net re-proposed the leave every
    /// window, for a member that was already out. The row must stay Inactive
    /// and the net must stay disarmed.
    #[test]
    fn a_cover_drained_with_traffic_parked_behind_it_keeps_the_leaver_out() {
        let (mut a, members, group_id, _ua, _ids, _dms) = trio();
        let mut members = members;
        let (b, c) = members.split_at_mut(1);
        let (b, c) = (&mut b[0], &mut c[0]);
        let _ = c.leave_group(group_id, NOW).expect("C leaves");
        let pending = c.take_pending_envelopes();
        for envelope in &pending {
            let _ = a.receive_envelope(envelope).expect("A receives");
            let _ = b.receive_envelope(envelope).expect("B receives");
        }
        let wire = a.take_pending_envelopes();
        assert!(
            wire.iter().any(|e| message_type_of(e) == MessageType::MlsCommit as i32),
            "the owner covered the leave"
        );
        // B applies the commit but not the control yet and talks: its
        // message (new epoch, old route) reaches C ahead of the cover.
        let commit = wire
            .iter()
            .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("commit")
            .clone();
        let _ = b.receive_envelope(&commit).expect("B applies the cover");
        let (_seq, after, _t) = b.send_message(group_id, b"after the cover").expect("B sends");
        assert!(
            !c.receive_envelope(&after).expect("C parks it").iter().any(|e| matches!(e, ChatEvent::MessageNew { .. })),
            "nothing lands for a side that is already gone"
        );
        assert!(
            c.mls.store().mls_list_buffered_decryption(&group_id, 3).expect("buffer").len() == 1,
            "parked for the epoch the cover opens"
        );
        // The cover lands and the drain replays the parked row: no events,
        // no rows, and the MLS row STAYS Inactive.
        for envelope in &wire {
            let events = c.receive_envelope(envelope).expect("C receives");
            assert!(events.is_empty(), "the leaver was already gone locally");
        }
        assert!(c.timeline(group_id).expect("timeline").is_empty());
        assert_eq!(
            c.mls.conversation_row(&group_id).expect("row").expect("kept").status,
            MlsConversationStatus::Inactive,
            "the drain's trailing flush must not revive the row"
        );
        assert!(!c.route_is_followed(group_id), "the pump stops for good");
        assert!(!c.leave_last_resend.contains_key(&group_id), "the safety net is disarmed by the cover");
        let _ = c.maintain_routes(c.now() + JOIN_REQUEST_RETRY_MS).expect("tick");
        assert!(
            c.take_pending_envelopes().iter().all(|e| message_type_of(e) != MessageType::MlsProposal as i32),
            "a covered leaver re-proposes nothing"
        );
    }

    /// R27: an epoch advance that does NOT cover the leaver (any owner
    /// commit racing the proposal) is exactly the case the protocol exists
    /// for — the stale-epoch proposal would read `Ignored` on the owner —
    /// so the commit itself re-proposes at once. No system rows are written
    /// on a leaving group. The tick then re-proposes at most once per retry
    /// window; a "restart" (the marker is persisted in the store, the
    /// in-memory stamp is gone) goes at once.
    #[test]
    fn a_waiting_leave_reproposes_on_a_commit_on_the_tick_and_after_a_restart() {
        let (mut a, members, group_id, _ua, ids, _dms) = trio();
        let mut members = members;
        let (b, c) = members.split_at_mut(1);
        let (_b, c) = (&mut b[0], &mut c[0]);
        let _ = c.leave_group(group_id, NOW).expect("C leaves");
        let _ = c.take_pending_envelopes();
        // The owner advances the epoch over C's head (kicks B): the
        // proposal in flight is stale now.
        let _ = a.kick_member(group_id, ids[0], NOW).expect("A kicks B");
        let events = deliver_all(&mut a, c);
        assert!(
            events.iter().all(|e| !matches!(e, ChatEvent::GroupUpdated { .. })),
            "a leaving group writes no membership rows"
        );
        assert!(c.timeline(group_id).expect("timeline").is_empty(), "no rows either");
        let pending = c.take_pending_envelopes();
        assert_eq!(
            pending.iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(),
            1,
            "the commit itself re-proposes at the new epoch"
        );
        assert_eq!(
            pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(),
            0
        );
        // The tick keeps it going, at most once per retry window.
        let events = c.maintain_routes(c.now() + 30_000).expect("early tick");
        assert!(events.is_empty());
        assert!(c.take_pending_envelopes().is_empty(), "inside the window nothing goes");
        let events = c.maintain_routes(c.now() + JOIN_REQUEST_RETRY_MS).expect("window tick");
        assert!(events.is_empty());
        assert_eq!(
            c.take_pending_envelopes().iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(),
            1,
            "one proposal per window"
        );
        // A "restart": the marker is in the store, the stamp is gone — the
        // first tick goes at once.
        assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_LEAVING), "the marker is persisted");
        c.leave_last_resend.clear();
        let events = c.maintain_routes(c.now() + JOIN_REQUEST_RETRY_MS).expect("first tick after restart");
        assert!(events.is_empty());
        let pending = c.take_pending_envelopes();
        assert_eq!(
            pending.iter().filter(|e| message_type_of(e) == MessageType::MlsProposal as i32).count(),
            1,
            "a restart re-proposes at once"
        );
        // And the re-proposal is coverable: A queues it and covers C for
        // good — the leaving side ends Inactive with no rows, no events.
        let events = a.receive_envelope(&pending[0]).expect("A covers the re-proposal");
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "A covers");
        let wire = a.take_pending_envelopes();
        assert!(wire.iter().any(|e| message_type_of(e) == MessageType::MlsCommit as i32), "the covering commit is on the wire");
        let events: Vec<_> = wire
            .iter()
            .flat_map(|envelope| c.receive_envelope(envelope).expect("C receives the cover"))
            .collect();
        assert!(events.is_empty(), "the group was already gone locally");
        assert!(c.timeline(group_id).expect("timeline").is_empty());
        assert_eq!(
            c.mls.conversation_row(&group_id).expect("row").expect("kept").status,
            MlsConversationStatus::Inactive,
            "the re-proposal got the group covered"
        );
    }

    /// Review round 1 (Important 1): a group that emptied out — everyone
    /// left or was kicked — can still be dissolved: no notice, no removal
    /// commit, straight to the local teardown. Fix 3: the last kick's
    /// commit is still owed to a relay, so the MLS state waits for it like
    /// any pending commit, and goes once a relay took it.
    #[test]
    fn an_owner_alone_can_still_dissolve() {
        let (mut a, _members, group_id, _ua, ids, _dms) = trio();
        let _ = a.kick_member(group_id, ids[1], NOW).expect("kick C");
        let _ = a.kick_member(group_id, ids[0], NOW).expect("kick B");
        let kick_commit = a
            .take_pending_envelopes()
            .into_iter()
            .rfind(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("the last kick's commit: the one commit R5 keeps pending");
        assert_eq!(a.group_members(group_id).expect("members").len(), 1, "the owner alone");
        let events = a.dissolve_group(group_id, a.now()).expect("dissolve");
        assert!(matches!(events.as_slice(), [ChatEvent::GroupLeft { group_id: g }] if *g == group_id));
        assert!(a.take_pending_envelopes().is_empty(), "nobody to notify, nothing to remove");
        assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED));
        assert!(
            matches!(a.mls.pending_commit(group_id), Ok(Some(ref e)) if e.message_id == kick_commit.message_id),
            "the kick's commit is still owed"
        );
        assert!(a.mls.conversation_row(&group_id).expect("row").is_some(), "the MLS state waits for it");
        assert!(!a.route_is_followed(group_id), "but nothing is followed");
        a.on_envelope_accepted(&kick_commit).expect("a relay takes the kick");
        assert!(a.mls.conversation_row(&group_id).expect("row").is_none(), "the MLS state is gone");
        assert!(!a.store().chat_dissolve_pending(group_id).expect("marker"));
        assert!(a.timeline(group_id).expect("timeline").is_empty(), "the history went with it");
        let row = a.store().chat_get_conversation(group_id).expect("conv").expect("row");
        assert!(row.hidden);
    }

    /// The amendment's two-leavers rule (Minor 9) under R27: the first
    /// proposal is covered as it arrives; the second one still carries the
    /// old epoch, so MLS ignores it outright (no second rotation, no
    /// second line, no error) — but the shrugged leaver now STAYS Active
    /// with the `REMOVED_LEAVING` marker, so its tick re-proposes at the
    /// new epoch and the cover lands: the case resolves itself. A proposal
    /// replayed for a leaf the roster no longer holds is noise:
    /// `Ok(vec![])`, no MLS call, no second line; the LEAF is what is
    /// checked (Minor 10).
    #[test]
    fn two_leavers_together_cover_the_first_and_shrug_the_second() {
        let (mut a, members, group_id, _ua, ids, _dms) = trio();
        let mut members = members;
        let (b, c) = members.split_at_mut(1);
        let (b, c) = (&mut b[0], &mut c[0]);
        let leaf_c = a
            .group_members(group_id)
            .expect("members")
            .into_iter()
            .find(|m| m.user_id == ids[1])
            .expect("C")
            .leaf_index;
        let _ = c.leave_group(group_id, NOW).expect("C leaves");
        let _ = b.leave_group(group_id, NOW).expect("B leaves");
        // C's proposal arrives first: the owner covers it at once; B (a
        // retained member) queues it too — the covering commit references
        // it by hash.
        let c_pending = c.take_pending_envelopes();
        let mut events = Vec::new();
        for envelope in &c_pending {
            events.extend(a.receive_envelope(envelope).expect("A covers C"));
        }
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }));
        for envelope in &c_pending {
            let _ = b.receive_envelope(envelope).expect("B queues C's proposal");
        }
        assert_eq!(a.group_members(group_id).expect("members").len(), 2, "C out, B still in");
        assert_eq!(system_events(&a, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_LEFT), ids[1])));
        // B's proposal still carries the old epoch: ignored.
        let mut events = Vec::new();
        for envelope in b.take_pending_envelopes() {
            events.extend(a.receive_envelope(&envelope).expect("B's stale proposal is ignored"));
        }
        assert!(!has(&events, &ChatEvent::RouteRotated { group_id }), "no second rotation");
        assert_eq!(a.group_members(group_id).expect("members").len(), 2);
        assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_LEAVING), "B still waits");
        assert!(b.route_is_followed(group_id), "and keeps following");
        // A proposal for a leaf the roster no longer holds: noise.
        let lines = system_events(&a, group_id).len();
        let events = a.on_leave_proposal(group_id, ids[1], leaf_c).expect("noise");
        assert!(events.is_empty(), "no rotation, no row");
        assert_eq!(a.group_members(group_id).expect("members").len(), 2, "no MLS call happened");
        assert_eq!(system_events(&a, group_id).len(), lines, "no second line");
        // C's covering commit reaches B (the pump follows it): B is still
        // Active under the LEAVING marker, so the commit re-proposes at
        // once, at the new epoch.
        let wire = a.take_pending_envelopes();
        assert!(wire.iter().any(|e| message_type_of(e) == MessageType::MlsCommit as i32));
        let events: Vec<_> = wire
            .iter()
            .flat_map(|envelope| b.receive_envelope(envelope).expect("B follows the cover of C"))
            .collect();
        assert!(events.iter().all(|e| !matches!(e, ChatEvent::GroupUpdated { .. })), "no rows on a leaving group");
        let proposal = b
            .take_pending_envelopes()
            .into_iter()
            .find(|e| message_type_of(e) == MessageType::MlsProposal as i32)
            .expect("the commit re-proposes at the new epoch");
        // A covers it: the case resolves, B is out for good.
        let events = a.receive_envelope(&proposal).expect("A covers B");
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }));
        assert_eq!(system_events(&a, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_LEFT), ids[0])));
        assert_eq!(a.group_members(group_id).expect("members").len(), 1, "the owner alone");
        let wire = a.take_pending_envelopes();
        let events: Vec<_> = wire
            .iter()
            .flat_map(|envelope| b.receive_envelope(envelope).expect("B receives the cover"))
            .collect();
        assert!(events.is_empty(), "the group was already gone locally");
        assert!(b.timeline(group_id).expect("timeline").is_empty());
        assert_eq!(
            b.mls.conversation_row(&group_id).expect("row").expect("kept").status,
            MlsConversationStatus::Inactive,
            "the shrugged leaver is out for good"
        );
        assert!(!b.route_is_followed(group_id));
    }

    /// V1.2 spec §5.6 + R16: the notice goes first, so the member reads
    /// `dissolved` and the removal commit behind it changes nothing shown.
    #[test]
    fn dissolving_tells_the_members_first_then_removes_them() {
        let (mut a, members, group_id, ua, _ids, _dms) = trio();
        let mut members = members;
        let b = &mut members[0];
        // The notice is stamped with the sender's own clock: a NOW-stamped
        // stamp would sit ~44 days ahead of every receiver and be dropped
        // by the future gate (spec §5.6).
        let events = a.dissolve_group(group_id, a.now()).expect("dissolve");
        assert!(matches!(events.as_slice(), [ChatEvent::GroupLeft { group_id: g }] if *g == group_id));
        let row = a.store().chat_get_conversation(group_id).expect("conv").expect("row");
        assert!(row.hidden);
        assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED));
        assert!(
            a.mls.conversation_row(&group_id).expect("row").is_some(),
            "the MLS state waits for a relay to take the commit (fix 3)"
        );
        assert!(a.timeline(group_id).expect("timeline").is_empty(), "the history went with it");
        let pending = a.take_pending_envelopes();
        let types: Vec<i32> = pending.iter().map(message_type_of).collect();
        assert_eq!(types.len(), 3, "notice, commit, control");
        assert_eq!(types[0], MessageType::MlsApplication as i32, "the notice leads");
        assert_eq!(types[1], MessageType::MlsCommit as i32);
        assert_eq!(types[2], MessageType::GroupControl as i32);
        for envelope in pending {
            a.stash_envelope(envelope);
        }
        let events = deliver_all(&mut a, b);
        assert!(has(&events, &ChatEvent::RemovedFromGroup { group_id, dissolved: true }));
        assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED), "not downgraded by the commit");
        assert_eq!(
            b.store().chat_group_meta(group_id).expect("meta").and_then(|(n, _)| n).as_deref(),
            Some("Plans"),
            "the notice keeps the name on the member"
        );
        assert_eq!(
            b.mls.conversation_row(&group_id).expect("row").expect("kept").status,
            MlsConversationStatus::Inactive
        );
        let lines = system_events(b, group_id);
        assert_eq!(lines.last(), Some(&(u32::from(SYSTEM_EVENT_DISSOLVED), ua)));
        assert!(!lines.iter().any(|(e, _)| *e == u32::from(SYSTEM_EVENT_REMOVED)), "no removed line on a dissolved group");
        assert!(matches!(b.group_members(group_id), Err(ChatError::GroupRemoved)));
        assert!(matches!(a.rename_group(group_id, "Again", NOW), Err(ChatError::GroupRemoved)), "the owner has nothing left to command");
    }

    /// Final-review fix 3: the dissolve commit rides the R5 pending-commit
    /// path. The owner's MLS row used to be deleted at once — with it the
    /// pending-commit column — so a relay failure lost the dissolve on both
    /// sides, silently. Now the row waits: the tick re-sends the commit
    /// until a relay takes it, and only then is the group forgotten.
    #[test]
    fn a_dissolve_commit_no_relay_took_is_resent_until_one_does() {
        let (mut a, _members, group_id, _ua, _ids, _dms) = trio();
        let events = a.dissolve_group(group_id, a.now()).expect("dissolve");
        assert!(matches!(events.as_slice(), [ChatEvent::GroupLeft { group_id: g }] if *g == group_id));
        // Off the UI at once: nothing to command, nothing to follow.
        assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED));
        assert!(!a.group_is_live(group_id).expect("live"), "nothing to command");
        assert!(!a.route_is_followed(group_id), "the owner receives nothing more for it");
        assert!(a.store().chat_get_conversation(group_id).expect("conv").expect("row").hidden);
        assert!(a.timeline(group_id).expect("timeline").is_empty());
        // ...but the MLS row and its pending commit stay for the relay.
        let pending = a.take_pending_envelopes();
        let commit = pending
            .iter()
            .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("the removal commit")
            .clone();
        assert!(
            matches!(a.mls.pending_commit(group_id).expect("pending commit"), Some(ref e) if e.message_id == commit.message_id),
            "the commit is on the row"
        );
        assert!(a.mls.conversation_row(&group_id).expect("row").is_some(), "the MLS state waits");
        // The flush reached no relay: the tick sends the same commit again.
        let _ = a.maintain_routes(a.now()).expect("tick");
        let again = a.take_pending_envelopes();
        assert!(matches!(again.as_slice(), [e] if e.message_id == commit.message_id), "the same commit, nothing else: {again:?}");
        // Still untaken on the next window: still resent.
        let _ = a.maintain_routes(a.now() + JOIN_REQUEST_RETRY_MS).expect("tick");
        assert_eq!(a.take_pending_envelopes().len(), 1, "resent while no relay took it");
        assert!(a.mls.conversation_row(&group_id).expect("row").is_some(), "still waiting");
        // A relay takes it: the group is forgotten, once, and the loop ends.
        a.on_envelope_accepted(&commit).expect("accepted");
        assert!(a.mls.conversation_row(&group_id).expect("row").is_none(), "the MLS state is gone");
        assert!(matches!(a.mls.pending_commit(group_id), Ok(None)), "nothing pending on a forgotten group");
        assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED), "the row stays marked");
        assert!(!a.store().chat_dissolve_pending(group_id).expect("marker"), "the marker went with the MLS state");
        let _ = a.maintain_routes(a.now() + 2 * JOIN_REQUEST_RETRY_MS).expect("tick");
        assert!(a.take_pending_envelopes().is_empty(), "nothing left to resend");
        assert!(matches!(a.mls.conversation_row(&group_id), Ok(None)), "forgotten once");
    }

    /// Fix 3, the restart half (T6 persistence): the marker and the pending
    /// commit are in the store, so a core reopened after the dissolve
    /// re-arms the resend on its first tick and still tears down on
    /// acceptance.
    #[test]
    fn a_restart_re_arms_a_dissolve_commit_still_pending() {
        let dir = tempfile::tempdir().expect("dir");
        let db = dir.path().join("owner.db");
        let pair = owner_with_contacts_in(
            &[21],
            MlsService::open(ClientStore::open(&db).expect("store")).expect("service"),
        );
        let (mut a, _members, group_id, _ua, _ids, _dms) = trio_from(pair);
        let _ = a.dissolve_group(group_id, a.now()).expect("dissolve");
        let commit = a
            .take_pending_envelopes()
            .into_iter()
            .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("the removal commit");
        let owner = crate::identity::identity_from_secret([11u8; 32]);
        drop(a);
        // "Restart": the queue is gone with the process, the column is not.
        let mut a = ChatCore::new(MlsService::open(ClientStore::open(&db).expect("reopen")).expect("service"), owner);
        assert!(
            matches!(a.mls.pending_commit(group_id), Ok(Some(ref e)) if e.message_id == commit.message_id),
            "the commit outlives the restart"
        );
        assert!(!a.route_is_followed(group_id), "still nothing to follow");
        assert!(!a.group_is_live(group_id).expect("live"));
        let _ = a.maintain_routes(a.now()).expect("first tick");
        let again = a.take_pending_envelopes();
        assert!(matches!(again.as_slice(), [e] if e.message_id == commit.message_id), "the first tick resends it: {again:?}");
        a.on_envelope_accepted(&commit).expect("accepted");
        assert!(a.mls.conversation_row(&group_id).expect("row").is_none(), "torn down on acceptance after the restart");
        assert!(!a.store().chat_dissolve_pending(group_id).expect("marker"));
        let _ = a.maintain_routes(a.now()).expect("tick");
        assert!(a.take_pending_envelopes().is_empty());
    }

    /// Fix 3: the commit was taken before a crash between the acceptance and
    /// the teardown — the marker is still set with nothing pending, so the
    /// first tick finishes the teardown instead of resending forever.
    #[test]
    fn a_dissolve_whose_commit_was_taken_before_a_crash_is_finished_on_the_tick() {
        let (mut a, _members, group_id, _ua, _ids, _dms) = trio();
        let _ = a.dissolve_group(group_id, a.now()).expect("dissolve");
        let commit = a
            .take_pending_envelopes()
            .into_iter()
            .find(|e| message_type_of(e) == MessageType::MlsCommit as i32)
            .expect("the removal commit");
        // The relay took it (the column clears) but the process died before
        // the teardown ran.
        a.on_envelope_accepted(&commit).expect("accepted");
        a.store().chat_set_dissolve_pending(group_id, true).expect("marker back");
        assert!(a.mls.conversation_row(&group_id).expect("row").is_none(), "the acceptance tore it down; the marker alone is back");
        let _ = a.maintain_routes(a.now()).expect("tick");
        assert!(!a.store().chat_dissolve_pending(group_id).expect("marker"), "the tick cleared it");
        assert!(a.take_pending_envelopes().is_empty(), "nothing to resend");
    }

    /// Spec §6.5 / R8: the executor follows a group's route by this
    /// predicate. A member who just read the dissolve notice is still
    /// followed (MLS Active) so the removal commit lands; from then on
    /// the group is done. The owner, its MLS state parked until a relay
    /// takes the commit (fix 3), has nothing to receive and is done at once.
    #[test]
    fn a_dissolved_group_is_followed_until_the_removal_commit_lands() {
        let (mut a, members, group_id, _ua, _ids, dms) = trio();
        let mut members = members;
        let b = &mut members[0];
        assert!(a.route_is_followed(group_id) && b.route_is_followed(group_id));
        assert!(b.route_is_followed(dms[0]), "a DM is always followed");
        assert!(b.route_is_followed([0xAA; 32]), "a missing row is followed, not hidden");
        let _ = a.dissolve_group(group_id, a.now()).expect("dissolve");
        assert!(!a.route_is_followed(group_id), "the owner has nothing to receive (its MLS row only waits for the commit)");
        // The notice alone (it leads the queue): removed is set, MLS is
        // still Active, so the route stays followed.
        let pending = a.take_pending_envelopes();
        let notice = pending
            .iter()
            .find(|e| message_type_of(e) == MessageType::MlsApplication as i32)
            .expect("notice")
            .clone();
        for envelope in pending {
            a.stash_envelope(envelope);
        }
        let _ = b.receive_envelope(&notice).expect("notice lands");
        assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_DISSOLVED));
        assert!(b.route_is_followed(group_id), "the commit is still on its way");
        assert!(!b.group_is_live(group_id).expect("done with it"), "but nothing may be sent");
        // The commit lands: MLS goes Inactive, the group is done.
        let _ = deliver_all(&mut a, b);
        assert!(!b.route_is_followed(group_id), "done");
    }

    /// Spec §6.5 / Review Focus 5: on a group this side was removed from,
    /// every group command answers `group_removed` at the chat layer —
    /// nothing reaches MLS (which would say `NotActive`), nothing is
    /// queued, and the one `removed` line stays the last line.
    #[test]
    fn commands_on_a_removed_group_answer_group_removed() {
        let (mut a, members, group_id, _ua, ids, _dms) = trio();
        let mut members = members;
        let c = &mut members[1];
        let _ = a.kick_member(group_id, ids[1], NOW).expect("kick");
        let events = deliver_all(&mut a, c);
        assert!(has(&events, &ChatEvent::RemovedFromGroup { group_id, dissolved: false }));
        assert_eq!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED));
        let rows = c.timeline(group_id).expect("timeline").len();
        // Since V1.2 §6.1 a join queues the joiner's profile ask; c's from
        // the fixture is still here. The refusals themselves add nothing.
        let queued = c.take_pending_envelopes();
        let baseline = queued.len();
        for envelope in queued {
            c.stash_envelope(envelope);
        }
        assert!(matches!(c.send_message(group_id, b"anyone?"), Err(ChatError::GroupRemoved)));
        assert!(matches!(c.invite_to_group(group_id, ids[0], NOW), Err(ChatError::GroupRemoved)));
        assert!(matches!(c.kick_member(group_id, ids[0], NOW), Err(ChatError::GroupRemoved)));
        assert!(matches!(c.rename_group(group_id, "Mine", NOW), Err(ChatError::GroupRemoved)));
        assert!(matches!(c.leave_group(group_id, NOW), Err(ChatError::GroupRemoved)));
        assert!(matches!(c.group_members(group_id), Err(ChatError::GroupRemoved)));
        assert_eq!(c.take_pending_envelopes().len(), baseline, "no refusal queued an envelope");
        assert_eq!(c.timeline(group_id).expect("timeline").len(), rows, "no refusal wrote a row");
        // The removed side writes no line about itself: its last line is
        // still its own join.
        let lines = system_events(c, group_id);
        assert_eq!(lines.last(), Some(&(u32::from(SYSTEM_EVENT_JOINED), ids[1])));
        assert!(!lines.iter().any(|(e, _)| *e == u32::from(SYSTEM_EVENT_REMOVED)));
    }

    /// V1.2 spec §5.7: the owner's rename lands everywhere with a `renamed`
    /// line; a member's, a replayed, or a future-stamped meta is dropped.
    #[test]
    fn a_rename_reaches_the_members_and_a_forged_or_stale_one_is_dropped() {
        let (mut a, members, group_id, ua, _ids, _dms) = trio();
        let mut members = members;
        let (b, c) = members.split_at_mut(1);
        let (b, c) = (&mut b[0], &mut c[0]);
        assert!(matches!(a.rename_group(group_id, "   ", NOW), Err(ChatError::InvalidGroupName)));
        assert!(matches!(b.rename_group(group_id, "Mine", NOW), Err(ChatError::NotGroupOwner)));
        // The rename is stamped with the sender's own clock: a NOW-stamped
        // stamp would sit ~44 days ahead of every receiver and be dropped
        // by the future gate (spec §5.7).
        let now = a.now();
        let events = a.rename_group(group_id, "  Weekend plans  ", now).expect("rename");
        assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
        assert_eq!(
            a.store().chat_group_meta(group_id).expect("meta"),
            Some((Some("Weekend plans".to_owned()), now))
        );
        let renamed = a
            .timeline(group_id)
            .expect("timeline")
            .into_iter()
            .find(|r| r.kind == CHAT_ROW_KIND_SYSTEM && SystemRowBody::decode(r.body.as_slice()).expect("body").event == u32::from(SYSTEM_EVENT_RENAMED))
            .expect("renamed line");
        let body = SystemRowBody::decode(renamed.body.as_slice()).expect("body");
        assert_eq!(body.from_name, "Plans", "what it was");
        assert_eq!(body.new_name.as_deref(), Some("Weekend plans"), "and what it is now (fix 2)");
        assert_eq!(body.actor_user_id, ua);
        let view = renamed.system.as_ref().expect("the line decodes for the UI");
        assert_eq!((view.from_name.as_str(), view.new_name.as_str()), ("Plans", "Weekend plans"));
        deliver_all(&mut a, b);
        assert_eq!(b.store().chat_group_meta(group_id).expect("meta"), Some((Some("Weekend plans".to_owned()), now)));
        assert_eq!(system_events(b, group_id).last(), Some(&(u32::from(SYSTEM_EVENT_RENAMED), ua)));
        // The member's line carries both names too: the UI never has to
        // read the new one out of the row's bytes.
        let line = b
            .timeline(group_id)
            .expect("timeline")
            .into_iter()
            .find(|r| r.kind == CHAT_ROW_KIND_SYSTEM && SystemRowBody::decode(r.body.as_slice()).expect("body").event == u32::from(SYSTEM_EVENT_RENAMED))
            .expect("the member's renamed line");
        let view = line.system.as_ref().expect("view");
        assert_eq!((view.from_name.as_str(), view.new_name.as_str()), ("Plans", "Weekend plans"));
        // A member is not the owner. The stamp is the owner's own clock
        // plus one: it passes the monotonic and future gates, so only the
        // owner comparison can drop it.
        assert!(c.queue_payload(group_id, &ChatPayload::group_meta("Hijacked", now + 1, false), "test"));
        let events = deliver_all(c, b);
        assert!(!has(&events, &ChatEvent::GroupUpdated { group_id }));
        // The same forgery declaring the group dissolved: dropped by the
        // owner check too, so nothing is torn down.
        assert!(c.queue_payload(group_id, &ChatPayload::group_meta("Hijacked", now + 1, true), "test"));
        let events = deliver_all(c, b);
        assert!(!has(&events, &ChatEvent::RemovedFromGroup { group_id, dissolved: true }));
        assert_eq!(b.store().chat_removed(group_id).expect("removed"), Some(REMOVED_NO), "the forged dissolve is dropped");
        assert!(!system_events(b, group_id).iter().any(|(e, _)| *e == u32::from(SYSTEM_EVENT_DISSOLVED)));
        // The owner's own stamp, replayed.
        assert!(a.queue_payload(group_id, &ChatPayload::group_meta("Old news", now, false), "test"));
        let events = deliver_all(&mut a, b);
        assert!(!has(&events, &ChatEvent::GroupUpdated { group_id }));
        // The owner, a day and a millisecond ahead.
        assert!(a.queue_payload(group_id, &ChatPayload::group_meta("Tomorrow", NOW + META_FUTURE_SLACK_MS + 1, false), "test"));
        let events = deliver_all(&mut a, b);
        assert!(!has(&events, &ChatEvent::GroupUpdated { group_id }));
        assert_eq!(
            b.store().chat_group_meta(group_id).expect("meta"),
            Some((Some("Weekend plans".to_owned()), now)),
            "four forgeries, one name"
        );
    }

    /// V1.2 spec §5.3: the rotation armed but never installed here is
    /// rebuilt and installed; inside the window the owner re-sends the
    /// control (and an unconfirmed commit) every tick; past the deadline
    /// the old route retires and the row's rotation clears.
    #[test]
    fn maintain_routes_self_heals_resends_and_retires() {
        let (mut a, _members, group_id, _ua, ids, _dms) = trio();
        // The kick landed and the control was built, but the install
        // never ran (a restart in between): OldOnly + armed.
        let leaf = a
            .group_members(group_id)
            .expect("members")
            .into_iter()
            .find(|m| m.user_id == ids[1])
            .expect("victim")
            .leaf_index;
        let signer = OcnSigner::new(&a.identity.device);
        let prepared = a.mls.kick(&signer, &a.identity.root, group_id, &[leaf], [0xEE; 32], NOW).expect("kick");
        let _ = a.mls.group_control_envelope(&signer, &a.identity.root, group_id, NOW).expect("control built, never installed");
        let _ = a.take_pending_envelopes();
        assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::OldOnly), "no window yet");
        assert!(a.mls.pending_route(group_id).expect("pending route").is_some(), "but armed");

        let events = a.maintain_routes(NOW).expect("tick");
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "self-heal");
        let RoutePhase::DualTrack { route_id_old, .. } = a.mls.route_phase(group_id, NOW).expect("phase") else {
            panic!("the window is installed now");
        };
        let pending = a.take_pending_envelopes();
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 1, "the unconfirmed commit rides again");
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::GroupControl as i32).count(), 1, "so does the rebuilt control");

        a.on_envelope_accepted(&prepared.commit_envelope).expect("accepted");
        assert!(a.mls.pending_commit(group_id).expect("pending commit").is_none());
        let events = a.maintain_routes(NOW + 30_000).expect("tick");
        assert!(events.is_empty(), "inside the window nothing is reported");
        let pending = a.take_pending_envelopes();
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 0);
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::GroupControl as i32).count(), 1, "the control still goes every tick");
        assert_eq!(a.old_route_targets(NOW).expect("targets"), vec![(group_id, route_id_old)], "the executor pulls the old route meanwhile");

        let events = a.maintain_routes(NOW + ocn_core::group_control::SWITCH_DEADLINE_MS).expect("tick");
        assert!(
            matches!(events.as_slice(), [ChatEvent::RouteRetired { group_id: g, route_id_old: r }] if *g == group_id && *r == route_id_old)
        );
        assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly));
        assert!(a.mls.pending_route(group_id).expect("pending route").is_none(), "cleared with the retirement");
        assert!(a.old_route_targets(NOW).expect("targets").is_empty());
        assert!(a.maintain_routes(NOW + 90_000).expect("tick").is_empty(), "idempotent afterwards");
    }

    /// Review round 1 (Important 2): R5 is "until a relay takes it", not
    /// "until the window retires" — a commit no relay confirmed within the
    /// 60 s window (the owner kicked offline and restarted, dropping the
    /// in-memory queue) still goes out on every tick afterwards.
    #[test]
    fn a_pending_commit_is_resent_past_the_window() {
        let (mut a, _members, group_id, _ua, ids, _dms) = trio();
        owner_kicks(&mut a, group_id, ids[1]);
        let _ = a.take_pending_envelopes();
        assert!(a.mls.pending_commit(group_id).expect("pending").is_some(), "no relay took it");
        let events = a.maintain_routes(NOW + ocn_core::group_control::SWITCH_DEADLINE_MS).expect("deadline tick");
        assert!(matches!(events.as_slice(), [ChatEvent::RouteRetired { .. }]));
        let pending = a.take_pending_envelopes();
        assert_eq!(
            pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(),
            1,
            "the commit goes out together with the retirement"
        );
        let _ = a.take_pending_envelopes();
        let events = a.maintain_routes(NOW + 90_000).expect("tick");
        assert!(events.is_empty(), "nothing left to report");
        let pending = a.take_pending_envelopes();
        assert_eq!(
            pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(),
            1,
            "R5 keeps it going after the window"
        );
    }

    /// Review round 1 (Important 3): the group has rotated once already, so
    /// its row carries the retired-history marker and every later armed
    /// rotation reads NewOnly, not OldOnly — the NewOnly arm must heal it
    /// all the same.
    #[test]
    fn self_heal_survives_a_retired_rotation() {
        let (mut a, members, group_id, _ua, ids, _dms) = trio();
        let mut members = members;
        let b = &mut members[0];
        // The first rotation: kicked, delivered, and its window retired.
        let _ = a.kick_member(group_id, ids[1], NOW).expect("kick C");
        let _ = deliver_all(&mut a, b);
        let events = a.maintain_routes(NOW + ocn_core::group_control::SWITCH_DEADLINE_MS).expect("retire tick");
        assert!(matches!(events.as_slice(), [ChatEvent::RouteRetired { .. }]));
        assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly));
        // The second rotation is armed but never installed (a restart in
        // between): the marker makes the phase read NewOnly.
        let leaf_b = a
            .group_members(group_id)
            .expect("members")
            .into_iter()
            .find(|m| m.user_id == ids[0])
            .expect("B")
            .leaf_index;
        let signer = OcnSigner::new(&a.identity.device);
        a.mls.kick(&signer, &a.identity.root, group_id, &[leaf_b], [0x11; 32], NOW).expect("arm the second rotation");
        let _ = a.mls.group_control_envelope(&signer, &a.identity.root, group_id, NOW).expect("control built, never installed");
        let _ = a.take_pending_envelopes();
        assert!(
            matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly),
            "a second rotation reads NewOnly, not OldOnly"
        );
        assert!(a.mls.pending_route(group_id).expect("pending route").is_some(), "but armed");

        let events = a.maintain_routes(NOW).expect("tick");
        assert!(has(&events, &ChatEvent::RouteRotated { group_id }), "the NewOnly arm heals it");
        assert!(matches!(a.mls.route_phase(group_id, NOW).expect("phase"), RoutePhase::DualTrack { .. }));
        let pending = a.take_pending_envelopes();
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::MlsCommit as i32).count(), 1, "the unconfirmed commit rides again");
        assert_eq!(pending.iter().filter(|e| message_type_of(e) == MessageType::GroupControl as i32).count(), 1, "so does the rebuilt control");
    }

    /// R4: the old route's pull uses the old route's ticket (the live
    /// ticket is for the new route during a window).
    #[tokio::test]
    async fn resolve_gap_route_syncs_the_old_route_during_a_window() {
        use libp2p::PeerId;
        let (mut a, _members, group_id, _ua, ids, _dms) = trio();
        owner_kicks(&mut a, group_id, ids[1]);
        let RoutePhase::DualTrack { route_id_old, .. } = a.mls.route_phase(group_id, NOW).expect("phase") else {
            panic!("a window is open");
        };
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("old-route.db");
        let (mut svc, _mnemonic) =
            ChatService::open(None, ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false }, &db)
                .await
                .unwrap();
        svc.core = a;
        // No relay answers: the pass pulls nothing and must still not
        // fail — the ticket is what this pins.
        let relay = RelayInfo { peer_id: PeerId::random(), public_key: [0u8; 32], lan: false };
        let (summary, _events) = svc.resolve_gap_route(group_id, route_id_old, &[relay]).await.expect("old route sync");
        assert!(!summary.gaps_remaining);
        assert!(!svc.core.old_route_targets(NOW).expect("targets").is_empty(), "the window is still open");
    }

    /// The relay in one line: everything `sender` queued reaches every
    /// receiver. Look at each receiver afterwards.
    fn broadcast(sender: &mut ChatCore, receivers: &mut [&mut ChatCore]) {
        let pending = sender.take_pending_envelopes();
        for envelope in &pending {
            for receiver in receivers.iter_mut() {
                let _ = receiver.receive_envelope(envelope).expect("receive");
            }
        }
    }

    /// A and B in one group, each with a profile set, and B holding
    /// nothing about A yet — so the group's profile exchange has
    /// something to carry both ways; A's queue empty (the DM push A's
    /// profile set queued is dropped with it). `(a, b, group_id, ua, ub,
    /// dm)`
    fn joined_pair() -> (ChatCore, ChatCore, [u8; 32], [u8; 32], [u8; 32], [u8; 32]) {
        let (mut a, mut contacts, ua, ids, dms) = owner_with_contacts(&[21]);
        let b = &mut contacts[0];
        let dm = dms[0];
        // Wall-clock stamps: a profile stamp is refused past the future
        // slack (spec §3.2), and the fixture clock NOW is far ahead.
        b.set_own_profile(now_ms(), Some("Bea"), None).expect("profile");
        let (group_id, _events) = a.create_group("Plans", &ids, NOW).expect("create");
        let _ = deliver_dm(&mut a, b, dm);
        let _ = b.respond_group_invite(group_id, true, NOW).expect("request");
        let _ = deliver_dm(b, &mut a, dm);
        let joined = deliver_dm(&mut a, b, dm);
        assert!(joined.iter().any(|e| matches!(e, ChatEvent::GroupJoined { group_id: g } if *g == group_id)));
        // After the last delivery towards B: a profile set here would
        // queue a DM push the tests must not have to answer for.
        a.set_own_profile(now_ms(), Some("Ada"), None).expect("profile");
        let b = contacts.pop().expect("b");
        let _ = a.take_pending_envelopes();
        (a, b, group_id, ua, ids[0], dm)
    }

    /// V1.2 spec §6.2: every row names its sender (remark > nickname >
    /// short id), the owner's own rows name the owner, and the system
    /// lines come decoded. Spec §6.3: nothing in a group is acked.
    #[test]
    fn a_group_timeline_names_its_senders_and_words_its_lines() {
        let (mut a, mut b, group_id, ua, ub, dm) = joined_pair();
        // A remarks on B's DM; the synced nickname loses to it.
        let mut row = a
            .store()
            .chat_list_conversations()
            .expect("rows")
            .into_iter()
            .find(|r| r.kind == "dm" && r.peer_user_id == Some(ub))
            .expect("the DM");
        row.display_name = Some("Bea R".to_owned());
        a.store().chat_upsert_conversation(&row).expect("remark");
        // B's join push (profile, then the ask) reaches A over the group,
        // and A's answer rides back over it too.
        deliver_all(&mut b, &mut a);
        assert_eq!(a.store().chat_get_profile(ub).expect("profile").expect("synced").nickname, "Bea");
        deliver_dm(&mut a, &mut b, group_id);
        let (own_seq, own_env, _ticket) = a.send_message(group_id, b"hello").expect("send");
        let _ = b.receive_envelope(&own_env).expect("receive");
        let (_their_seq, their_env, _ticket) = b.send_message(group_id, b"hi there").expect("send");
        // A's answer to the ask rides back with nothing else: no ack.
        deliver_all(&mut b, &mut a);
        let _ = a.receive_envelope(&their_env).expect("receive");
        let items = a.timeline(group_id).expect("timeline");
        let own = items.iter().find(|i| i.local_seq == own_seq).expect("own row");
        assert_eq!(own.sender_user_id, Some(ua));
        assert_eq!(own.sender_name.as_deref(), Some("Ada"), "the own profile names the own rows");
        assert!(!own.inbound);
        // By body, not by seq: the two stores count their rows
        // independently, so B's local_seq is not A's row.
        let theirs = items.iter().find(|i| i.body == b"hi there".to_vec()).expect("their row");
        assert_eq!(theirs.sender_user_id, Some(ub), "the MLS-authenticated sender");
        assert_eq!(theirs.sender_name.as_deref(), Some("Bea R"), "a remark beats a synced nickname");
        assert_eq!(theirs.sender_avatar_updated_at_ms, None, "no picture synced");
        assert_eq!(own.acks, 0, "a group message is never acked (spec §6.3)");
        assert_eq!(theirs.acks, 0);
        let system: Vec<&TimelineItem> = items.iter().filter(|i| i.system.is_some()).collect();
        assert_eq!(system.len(), 1, "the created line");
        let line = system[0].system.as_ref().expect("decoded");
        assert_eq!(line.event, u32::from(SYSTEM_EVENT_CREATED));
        assert_eq!(line.actor_user_id, ua);
        assert_eq!(line.actor_name, "Ada");
        assert!(items.iter().all(|i| i.group_invite.is_none()), "the owner keeps no card in the group");
        // B's side: the card on the DM decodes with its status.
        let dm_items = b.timeline(dm).expect("timeline");
        let cards: Vec<&TimelineItem> = dm_items.iter().filter(|i| i.group_invite.is_some()).collect();
        assert_eq!(cards.len(), 1);
        let card = cards[0].group_invite.as_ref().expect("decoded");
        assert_eq!(card.target_group_id, group_id);
        assert_eq!(card.group_name, "Plans");
        assert_eq!(card.status, GROUP_INVITE_JOINED, "read live from the invite row");
        assert_eq!(card.inviter_name, "Ada");
        assert_eq!(cards[0].sender_user_id, Some(ua), "a card row names the inviter too");
    }

    /// V1.2 spec §6.1: a join pushes the profile and asks for the roster's;
    /// a later change is pushed to the group like to a DM; a profile
    /// heard in a group refreshes it (`GroupUpdated`).
    #[test]
    fn a_group_pushes_its_profile_on_join_and_replies_to_asks_in_the_group() {
        let (mut a, mut b, group_id, ua, ub, _dm) = joined_pair();
        let events = deliver_all(&mut b, &mut a);
        assert!(has(&events, &ChatEvent::GroupUpdated { group_id }), "a profile in a group refreshes it");
        assert_eq!(a.store().chat_get_profile(ub).expect("profile").expect("synced").nickname, "Bea");
        let events = deliver_all(&mut a, &mut b);
        assert!(has(&events, &ChatEvent::GroupUpdated { group_id }));
        assert_eq!(b.store().chat_get_profile(ua).expect("profile").expect("synced").nickname, "Ada");
        let _ = a.set_own_profile(now_ms() + 1_000, Some("Ada II"), None).expect("profile");
        // Only the group route: A's profile change also queued a DM push,
        // and the two carry the same stamp — first write wins, no event.
        let _ = deliver_dm(&mut a, &mut b, group_id);
        assert_eq!(b.store().chat_get_profile(ua).expect("profile").expect("synced").nickname, "Ada II", "the group hears the change");
        // Nothing goes to a group this side is done with (spec §6.1).
        let _ = a.kick_member(group_id, ub, NOW).expect("kick");
        deliver_all(&mut a, &mut b);
        b.store().chat_delete_profile(ua).expect("forget");
        let _ = b.set_own_profile(now_ms() + 2_000, Some("Bea II"), None).expect("profile");
        // B's DM with A still carries a push (that chat is alive); the
        // group this side is done with takes nothing.
        assert_eq!(queued_for(&mut b, group_id), 0, "a removed member pushes nowhere in the group");
    }

    /// V1.2 spec §6.5 + R18: deleting a group conversation hides the row
    /// and keeps the group; one this side is done with takes its dead MLS
    /// state along; `delete_contact` on a group answers `not_a_dm`.
    #[test]
    fn deleting_a_group_conversation_keeps_the_group_unless_this_side_is_done_with_it() {
        let (mut a, members, group_id, _ua, ids, _dms) = trio();
        let mut members = members;
        let (b, c) = members.split_at_mut(1);
        let b = &mut b[0];
        let c = &mut c[0];
        let (flagged, _stats) = a.delete_conversations(std::slice::from_ref(&group_id)).expect("delete");
        assert_eq!(flagged, 1);
        assert!(a.store().chat_get_conversation(group_id).expect("row").expect("kept").hidden);
        assert!(a.timeline(group_id).expect("timeline").is_empty());
        assert!(a.group_is_live(group_id).expect("live"), "the group itself stays");
        assert!(a.mls.conversation_row(&group_id).expect("row").is_some());
        assert!(matches!(a.delete_contact(group_id), Err(ChatError::NotADm)));
        // A removed member's delete drops the Inactive MLS state (R18).
        owner_kicks(&mut a, group_id, ids[1]);
        let _ = deliver_all(&mut a, c);
        assert!(!c.group_is_live(group_id).expect("done with it"));
        let _ = c.delete_conversations(std::slice::from_ref(&group_id)).expect("delete");
        assert!(c.mls.conversation_row(&group_id).expect("row").is_none(), "the dead MLS state went");
        assert!(c.store().chat_get_conversation(group_id).expect("row").expect("kept").hidden);
        assert!(matches!(c.store().chat_removed(group_id).expect("removed"), Some(REMOVED_KICKED)), "the row is only hidden");
        // A live member's delete leaves MLS alone.
        let _ = b.delete_conversations(std::slice::from_ref(&group_id)).expect("delete");
        assert!(b.mls.conversation_row(&group_id).expect("row").is_some());
    }

    /// V1.2 spec §6.5: the deleted-contact tombstone holds on the DM and
    /// only there — a group the two still share, even one down to the two
    /// of them, is not theirs alone.
    #[test]
    fn a_deleted_contact_is_still_heard_in_a_shared_group() {
        let (mut a, members, group_id, _ua, ids, dms) = trio();
        let mut members = members;
        let (b, c) = members.split_at_mut(1);
        let b = &mut b[0];
        let c = &mut c[0];
        let _ = a.delete_contact(dms[0]).expect("delete contact");
        assert!(a.store().chat_is_deleted_contact(ids[0]).expect("tombstone"));
        assert!(matches!(a.established_dm_of(ids[0]), Err(ChatError::NotFound)), "the DM is gone");
        // Down to A and B: `dm_peer_of` would now say B — the row still
        // says group.
        a.kick_member(group_id, ids[1], NOW).expect("kick");
        broadcast(&mut a, &mut [b, c]);
        assert_eq!(a.group_members(group_id).expect("members").len(), 2);
        let (_seq, env, _ticket) = b.send_message(group_id, b"still here").expect("send");
        let events = a.receive_envelope(&env).expect("receive");
        assert!(
            matches!(events.as_slice(), [ChatEvent::MessageNew { group_id: g, inbound: true, .. }] if *g == group_id),
            "a shared group is not theirs alone"
        );
    }

    #[test]
    fn create_group_names_the_group_and_lists_the_owner() {
        let (mut a, _contacts, ua, ids, dms) = owner_with_contacts(&[21, 22]);
        let (group_id, events) = a.create_group("  Plans  ", &[ids[0], ids[0], ids[1]], NOW).expect("create");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::GroupCreated { group_id: g } if *g == group_id)));
        let row = a.store().chat_get_conversation(group_id).expect("conv").expect("row");
        assert_eq!(row.kind, "group");
        assert_eq!(row.display_name.as_deref(), Some("Plans"), "cleaned");
        assert!(row.peer_user_id.is_none());
        assert_eq!(a.store().chat_removed(group_id).expect("removed"), Some(0));
        assert_eq!(a.store().chat_group_meta(group_id).expect("meta"), Some((Some("Plans".into()), NOW)));
        assert_eq!(a.store().chat_get_conversation(dms[0]).expect("dm").expect("row").kind, "dm", "the DM rows are untouched");
        let members = a.group_members(group_id).expect("members");
        assert_eq!(members.len(), 1, "the owner alone until the invites are taken");
        assert!(members[0].is_self);
        assert!(members[0].is_owner);
        assert_eq!(members[0].user_id, ua);
        assert_eq!(members[0].leaf_index, 0);
        assert_eq!(a.group_owner_user_id(group_id).expect("owner"), ua);
        assert!(a.anchors_route(group_id).expect("anchors"));
        let line = a.timeline(group_id).expect("timeline");
        assert_eq!(line.len(), 1, "one system row: created");
        assert_eq!(line[0].kind, CHAT_ROW_KIND_SYSTEM);
        assert!(!line[0].inbound);
        assert_eq!(line[0].state, crate::state::STATE_R4);
        let body = SystemRowBody::decode(line[0].body.as_slice()).expect("body");
        assert_eq!(body.event, u32::from(SYSTEM_EVENT_CREATED));
        assert_eq!(body.actor_user_id, ua.to_vec(), "the actor is always filled, own actions too");
        assert_eq!(a.take_pending_envelopes().len(), 2, "no system row on the wire: one invite card per member");
    }

    #[test]
    fn create_group_rejects_a_bad_name_or_an_unknown_member() {
        let (mut a, _c, _ua, ids, _dms) = owner_with_contacts(&[21]);
        assert!(matches!(a.create_group("   ", &ids, NOW), Err(ChatError::InvalidGroupName)));
        let long = "x".repeat(64);
        assert!(matches!(a.create_group(&long, &ids, NOW), Err(ChatError::InvalidGroupName)));
        assert!(matches!(a.create_group("ok", &[], NOW), Err(ChatError::Malformed)));
        assert!(matches!(a.create_group("ok", &[[9u8; 32]], NOW), Err(ChatError::NotFound)));
        assert!(matches!(a.create_group("ok", &[[21u8; 32], [22u8; 32]], NOW), Err(ChatError::NotFound)), "the second contact does not exist: nothing is created");
        // Nothing half-made survives a refusal.
        assert!(a.store().chat_list_conversations().expect("rows").iter().all(|r| r.kind == "dm"));
    }

    #[test]
    fn deliver_dm_moves_only_the_named_route_and_stashes_the_rest() {
        let (mut a, mut contacts, _ua, _ids, dms) = owner_with_contacts(&[21, 22]);
        // Both contacts chat with the owner: each receive queues an ack and
        // a profile request on its own DM route.
        let (_s0, env0, _t0) = contacts[0].send_message(dms[0], b"hi").expect("send 0");
        let (_s1, env1, _t1) = contacts[1].send_message(dms[1], b"yo").expect("send 1");
        a.receive_envelope(&env0).expect("receive 0");
        a.receive_envelope(&env1).expect("receive 1");
        let events = deliver_dm(&mut a, &mut contacts[0], dms[0]);
        assert!(events.iter().any(|e| matches!(e, ChatEvent::AckCount { acks: 1, .. })));
        assert_eq!(
            a.take_pending_envelopes().len(),
            2,
            "the other DM's ack and profile request stay queued"
        );
    }

    // ---- Ticket renewal and expiry (V1.1-C spec §5-§7). A ticket whose
    // ---- expiry matters is armed explicitly, relative to the wall clock;
    // ---- the dm_pair fixture itself lives a year from the wall clock.

    const DAY: u64 = 86_400_000;

    /// The root that issues the dm_pair tickets (identity_from_secret([11])).
    fn dm_issuer() -> RootIdentity {
        RootIdentity::from_secret([11u8; 32])
    }

    fn dm_route() -> ocn_core::route::RouteIds {
        ocn_core::route::derive_route(&GROUP, &[3u8; 32], &dm_issuer().public_key())
    }

    /// A ticket the DM issuer signs for `identity` on the DM route, valid
    /// from a minute ago for a day, epoch 0..MAX, with `edit` applied.
    fn ticket_with(
        issuer: &RootIdentity,
        identity: &crate::identity::ChatIdentity,
        route_ids: &ocn_core::route::RouteIds,
        edit: impl FnOnce(&mut GroupAdmissionTicketClaims),
    ) -> GroupAdmissionTicket {
        let mut claims = GroupAdmissionTicketClaims {
            ticket_version: 1,
            route_id: route_ids.route_id.to_vec(),
            member_user_id: identity.root.user_id().to_vec(),
            member_device_id: identity.device.public_key().to_vec(),
            member_peer_id: ocn_net_peer_id_bytes(&identity.device.public_key()),
            member_device_public_key: identity.device.public_key().to_vec(),
            role: GroupRole::Member as i32,
            valid_from_ms: now_ms() - 60_000,
            expires_at_ms: now_ms() + DAY,
            epoch_min: 0,
            epoch_max: u64::MAX,
            permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
            route_salt: route_ids.route_salt.to_vec(),
            ..Default::default()
        };
        edit(&mut claims);
        issue_ticket(issuer, claims)
    }

    /// Replace GROUP's cached ticket on `core` with the DM issuer's ticket
    /// that expires at `expires_at_ms` (wall clock).
    fn arm(core: &mut ChatCore, expires_at_ms: u64) {
        let ticket = ticket_with(&dm_issuer(), &core.identity, &dm_route(), |claims| {
            claims.expires_at_ms = expires_at_ms
        });
        core.mls.set_route_ticket(GROUP, ticket).expect("ticket armed");
    }

    fn claims_of(ticket: &GroupAdmissionTicket) -> GroupAdmissionTicketClaims {
        GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice()).expect("claims decode")
    }

    #[test]
    fn a_non_issuer_with_an_expired_ticket_is_refused_and_writes_no_row() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut a, now + 30 * DAY);
        arm(&mut b, now + 1_000);
        let expired = b.mls.current_route_ticket(GROUP).unwrap();
        b.advance_clock(2_000);
        assert!(matches!(b.send_message(GROUP, b"hi"), Err(ChatError::TicketExpired)));
        assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty(), "no row was written");
        assert_eq!(
            b.mls.current_route_ticket(GROUP).unwrap().encode_to_vec(),
            expired.encode_to_vec(),
            "a member never mints"
        );
        assert!(b.ticket_expired(GROUP, b.now()));
    }

    #[test]
    fn an_expired_issuer_self_mints_on_send_and_marks_the_push() {
        let (mut a, _b, _ua, _ub) = established_pair();
        arm(&mut a, now_ms() + 1_000);
        a.advance_clock(2_000);
        let (_seq, _envelope, ticket) = a.send_message(GROUP, b"hi").expect("the issuer self-mints");
        let claims = claims_of(&ticket);
        // The mint stamps with the core's own clock: pin the lifetime, not
        // the expiry against a `now` captured a moment earlier (ruling P12).
        assert_eq!(
            claims.expires_at_ms - claims.valid_from_ms,
            ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS + ocn_core::ticket::MEMBER_TICKET_VALID_FROM_SKEW_MS
        );
        assert_eq!(claims.epoch_max, u64::MAX);
        assert_eq!(a.store().chat_list_outbound(GROUP).unwrap().len(), 1);
        assert!(a.self_minted_expired.contains(&GROUP), "the roster push is pending");
        assert!(!a.ticket_expired(GROUP, a.now()), "an issuer is never shown as expired");
    }

    #[test]
    fn a_ticket_in_the_window_is_returned_as_is() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut a, now + 30 * DAY);
        arm(&mut b, now + 30 * DAY);
        for core in [&mut a, &mut b] {
            let before = core.mls.current_route_ticket(GROUP).unwrap();
            assert_eq!(core.group_route_ticket(GROUP).unwrap().encode_to_vec(), before.encode_to_vec());
            assert_eq!(core.mls.current_route_ticket(GROUP).unwrap().encode_to_vec(), before.encode_to_vec());
            assert!(!core.self_minted_expired.contains(&GROUP), "nothing was marked");
        }
        assert!(!a.ticket_expired(GROUP, now));
        assert!(!b.ticket_expired(GROUP, now));
    }

    // ---- A send no relay took (acceptance 2026-11-28) ----

    fn invalid_code() -> u32 {
        ocn_core::OcnError::InvalidTicket.code()
    }

    fn expired_code() -> u32 {
        ocn_core::OcnError::TicketExpired.code()
    }

    /// Ruling: a table, one row per relay set. `Some(code)` is a relay
    /// that answered with that error, `None` a relay that accepted, gave
    /// no usable receipt, or did not answer.
    #[test]
    fn only_a_round_every_relay_refused_fails_the_row() {
        let (invalid, expired) = (invalid_code(), expired_code());
        assert_eq!(classify_round(&[]), SubmitVerdict::Open, "no relay at all");
        assert_eq!(classify_round(&[None]), SubmitVerdict::Open, "one accepted");
        assert_eq!(classify_round(&[Some(expired), None]), SubmitVerdict::Open, "one accepted, listed last");
        assert_eq!(classify_round(&[Some(invalid), Some(1001)]), SubmitVerdict::Refused);
        assert_eq!(classify_round(&[Some(invalid), Some(expired)]), SubmitVerdict::Refused);
        assert!(ticket_answers_only(&[Some(invalid), Some(expired)]));
        assert!(ticket_answers_only(&[Some(expired)]));
        assert!(!ticket_answers_only(&[Some(invalid), Some(1001)]), "another code in the round");
        assert!(!ticket_answers_only(&[Some(invalid), None]), "not every relay refused");
        assert!(!ticket_answers_only(&[]));
    }

    #[test]
    fn a_rate_limited_answer_is_told_apart_from_a_refusal() {
        let answer = |status: SubmitStatus, code: u32| ocn_proto::v1::MessageSubmitResponse {
            status: status as i32,
            error: Some(ocn_proto::v1::Error { code, ..Default::default() }),
            ..Default::default()
        };
        assert!(rate_limited(&answer(SubmitStatus::Rejected, 3006)), "the relay's \"not now\"");
        assert!(!rate_limited(&answer(SubmitStatus::Rejected, 1001)), "a refusal is a refusal");
        let clean = ocn_proto::v1::MessageSubmitResponse {
            status: SubmitStatus::Accepted as i32,
            ..Default::default()
        };
        assert!(!rate_limited(&clean), "an acceptance carries no error");
    }

    // ---- The 3006 arm on the wire (stability batch, `submit_one_envelope`) ----
    //
    // `ClientHandle::submit` is a real RPC with nothing to stub, so the
    // stub here is the relay itself: a spawned `ocn-relay` node whose
    // per-peer bucket holds one message per second — the same harness
    // shape the relay-path integration tests use (relay_e2e's `dm_world`
    // and `qr_handshake`, kept small).

    const RATE_LIMITED_DM: [u8; 32] = [0x42; 32];
    const RATE_LIMITED_DM_ROUTE_KEY: [u8; 32] = [0x44; 32];

    fn relay_loopback() -> libp2p::Multiaddr {
        "/ip4/127.0.0.1/udp/0/quic-v1".parse().unwrap()
    }

    /// One relay with its own per-peer submit rate; the handle is kept by
    /// the caller — dropping it shuts the relay down.
    async fn spawn_limited_relay(
        secret: [u8; 32],
        peer_rate_per_sec: u32,
        bootstrap: Vec<libp2p::Multiaddr>,
        path: &Path,
    ) -> ocn_relay::RelayHandle {
        ocn_relay::spawn(ocn_relay::RelayConfig {
            secret,
            listen: vec![relay_loopback()],
            bootstrap,
            limits: ocn_relay::ResourceLimits {
                peer_rate_limit_msg_per_sec: peer_rate_per_sec,
                ..Default::default()
            },
            store_path: path.to_path_buf(),
            scheduler: ocn_relay::SchedulerConfig::default(),
            route_idle_timeout: std::time::Duration::from_secs(300),
            maintenance_tick: std::time::Duration::from_secs(30),
            discovery: ocn_relay::DiscoverySettings::default(),
            dead_peer: ocn_relay::DeadPeerConfig::default(),
            blob: Default::default(),
        })
        .await
        .expect("relay")
    }

    /// Two relays (the second bootstrapped from the first) and the two
    /// sides of a DM over them, both having completed discovery. The
    /// first relay runs the tight peer rate so a submit from either
    /// client draws its `3006` once the handshake has spent the token.
    async fn rate_limited_world(
        dir: &Path,
    ) -> (
        ocn_relay::RelayHandle,
        ocn_relay::RelayHandle,
        ChatService,
        ChatService,
        Vec<RelayInfo>,
    ) {
        let relay_a = spawn_limited_relay([31; 32], 1, vec![], &dir.join("relay-a.db")).await;
        let a_addr = relay_a.addresses()[0].clone();
        let relay_b = spawn_limited_relay([32; 32], 20, vec![a_addr.clone()], &dir.join("relay-b.db")).await;
        let (ra, rb) = (relay_a.peer_id(), relay_b.peer_id());
        let (mut svc_a, _mnemonic) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![a_addr.clone()], mdns: false },
            &dir.join("client-a.db"),
        )
        .await
        .expect("client a");
        let (mut svc_b, _mnemonic) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![a_addr], mdns: false },
            &dir.join("client-b.db"),
        )
        .await
        .expect("client b");
        let relays = rate_limited_discover(svc_a.handle(), &[ra, rb]).await;
        let _ = rate_limited_discover(svc_b.handle(), &[ra, rb]).await;
        svc_a.core_mut().set_invite_policy(crate::InvitePolicy::Auto);
        svc_b.core_mut().set_invite_policy(crate::InvitePolicy::Auto);
        (relay_a, relay_b, svc_a, svc_b, relays)
    }

    async fn rate_limited_discover(client: &ClientHandle, expected: &[libp2p::PeerId]) -> Vec<RelayInfo> {
        for _ in 0..60 {
            let found = client.discover_relays().await.expect("discovery");
            if expected.iter().all(|p| found.iter().any(|r| &r.peer_id == p)) {
                return found;
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
        panic!("discovery did not find all expected relays");
    }

    /// The QR handshake closed-loop, small enough for these two tests: A
    /// pre-subscribes its invite route, B scans and submits the Welcome
    /// there (which also teaches both relays the DM route), and A joins
    /// from the relay push.
    async fn rate_limited_handshake(svc_a: &mut ChatService, svc_b: &mut ChatService, relays: &[RelayInfo]) {
        let card = svc_a
            .core_mut()
            .legacy_identity_card(&["relay-a".into(), "relay-b".into()])
            .expect("card");
        svc_a.subscribe_invite_route(relays).await.expect("invite route");
        let (_applied, welcome, _targets) = svc_b
            .core_mut()
            .add_contact_from_qr(&card.encode(), now_ms(), RATE_LIMITED_DM, RATE_LIMITED_DM_ROUTE_KEY)
            .expect("contact");
        svc_b.subscribe_push(RATE_LIMITED_DM, relays).await.expect("push");
        for info in relays {
            let response = svc_b.handle().submit(info.peer_id, &welcome).await.expect("submit");
            assert_ne!(
                response.status,
                SubmitStatus::Rejected as i32,
                "welcome submit rejected on {}: {response:?}",
                info.peer_id
            );
        }
        for _ in 0..40 {
            let events = svc_a.pump_once().await.expect("pump");
            if events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        }
        svc_a.subscribe_push(RATE_LIMITED_DM, relays).await.expect("push");
    }

    /// Spend the relay's per-peer bucket for this client until a submit
    /// comes back with the `3006`: the bucket is provably dry, so the
    /// submit right after — milliseconds later, while a one-per-second
    /// refill cannot have gathered a whole token — is a `3006` too.
    /// Fresh bodies keep the relay's dedup out of the way.
    async fn drain_peer_bucket(svc: &mut ChatService, relay: libp2p::PeerId) {
        for n in 0..20 {
            let (_seq, envelope, _t) = svc
                .core_mut()
                .send_message(RATE_LIMITED_DM, format!("drain the bucket {n}").as_bytes())
                .expect("send");
            let response = svc.handle().submit(relay, &envelope).await.expect("submit");
            if rate_limited(&response) {
                return;
            }
            assert_ne!(
                response.status,
                SubmitStatus::Rejected as i32,
                "unexpected refusal while draining: {response:?}"
            );
        }
        panic!("the relay never said 3006: the bucket never ran dry");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_rate_limited_relay_leaves_a_queued_envelope_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let (_ra, _rb, mut a, mut b, relays) = rate_limited_world(dir.path()).await;
        rate_limited_handshake(&mut a, &mut b, &relays).await;
        // Discovery lists the relays in whatever order it heard them; the
        // tight one is picked by its handle, not by position.
        let tight = relays.iter().find(|r| r.peer_id == _ra.peer_id()).expect("the tight relay").clone();
        // The tight relay's bucket for B is provably dry now.
        drain_peer_bucket(&mut b, tight.peer_id).await;

        // One envelope at the head of the queue; the relay answers 3006.
        let (_seq, envelope, _t) = b.core_mut().send_message(RATE_LIMITED_DM, b"held").expect("send");
        let held_id = envelope.message_id.clone();
        b.core_mut().stash_envelope(envelope);
        let outcome = b.submit_envelope(std::slice::from_ref(&tight)).await;
        assert_eq!(
            outcome.errored,
            vec![tight.peer_id],
            "the rate-limited relay is named for the rest of the round"
        );
        assert!(!outcome.left, "a 3006 is not a verdict: the envelope stays queued");
        let queue = b.core_mut().take_pending_envelopes();
        assert_eq!(queue.len(), 1, "nothing else was queued");
        assert_eq!(queue[0].message_id, held_id, "the same envelope is still at index 0");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_rate_limited_relay_does_not_block_another_relay_from_taking_the_envelope() {
        let dir = tempfile::tempdir().unwrap();
        let (_ra, _rb, mut a, mut b, relays) = rate_limited_world(dir.path()).await;
        rate_limited_handshake(&mut a, &mut b, &relays).await;
        let tight = relays.iter().find(|r| r.peer_id == _ra.peer_id()).expect("the tight relay").clone();
        drain_peer_bucket(&mut b, tight.peer_id).await;

        // The dry relay is asked first, the roomy one second: the answer
        // of the first must not cost the envelope its round.
        let (_seq, envelope, _t) = b.core_mut().send_message(RATE_LIMITED_DM, b"carried").expect("send");
        b.core_mut().stash_envelope(envelope);
        let outcome = b.submit_envelope(&[tight.clone(), relays.iter().find(|r| r.peer_id == _rb.peer_id()).expect("the roomy relay").clone()]).await;
        assert!(outcome.left, "the relay with room in its bucket took it");
        assert_eq!(
            outcome.errored,
            vec![tight.peer_id],
            "the rate-limited relay is named even though the envelope left"
        );
        assert!(b.core_mut().take_pending_envelopes().is_empty(), "the queue is empty");
    }

    #[test]
    fn a_refused_send_reads_as_failed_and_keeps_its_envelope() {
        let (_a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() + 30 * DAY);
        let (seq, env, _t) = b.send_message(GROUP, b"hi").expect("send");
        assert_eq!(
            b.store().chat_get_outbound(seq).unwrap().unwrap().envelope.as_deref(),
            Some(env.encode_to_vec().as_slice()),
            "the sealed envelope is kept beside the row"
        );

        // A refusal that is not about the ticket: failed, and the expired
        // line stays away.
        let events = b.on_submit_round(seq, &[Some(1001), Some(1002)]).expect("round");
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(
            matches!(&events[0], ChatEvent::MessageStateChanged { local_seq, state, .. } if *local_seq == seq && *state == crate::state::STATE_R3),
            "{events:?}"
        );
        assert_eq!(b.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R3);
        assert!(!b.ticket_expired(GROUP, b.now()));
        assert!(
            !b.store().chat_list_sending().unwrap().iter().any(|r| r.local_seq == seq),
            "a failed row is not sent again on its own"
        );
    }

    #[test]
    fn an_unanimous_ticket_refusal_shows_the_line_until_a_ticket_arrives() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 30 * DAY);
        let (seq, _env, _t) = b.send_message(GROUP, b"hi").expect("send");
        let events = b.on_submit_round(seq, &[Some(invalid_code()), Some(expired_code())]).expect("round");
        assert_eq!(events.len(), 2, "the row and the conversation changed: {events:?}");
        assert!(
            events.iter().any(|e| matches!(e, ChatEvent::ConversationUpdated { group_id } if *group_id == GROUP)),
            "{events:?}"
        );
        assert!(b.ticket_expired(GROUP, b.now()), "time-valid, yet the relays agree it is dead");

        // The next refusal of the same conversation is not news.
        let (next, _env, _t) = b.send_message(GROUP, b"again").expect("send");
        let events = b.on_submit_round(next, &[Some(invalid_code())]).expect("round");
        assert_eq!(events.len(), 1, "{events:?}");

        // The issuer's renewal installs a ticket: the line goes.
        let fresh = fresh_ticket(&b, now, |_| {});
        let renewal = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
        let events = b.receive_envelope(&renewal).expect("received");
        assert!(
            events.iter().any(|e| matches!(e, ChatEvent::ConversationUpdated { group_id } if *group_id == GROUP)),
            "the list re-reads: {events:?}"
        );
        assert!(!b.ticket_expired(GROUP, b.now()));
        // ...and the failed row can go again under the ticket in effect.
        b.retry_row(seq, b.now()).expect("retry");
        assert_eq!(b.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R0);
    }

    #[test]
    fn a_legacy_ticket_shows_the_expired_line_at_once() {
        // Conversations created before the route format changed hold a
        // ticket no relay accepts any more: time-valid, dead on arrival.
        let (_a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() + 30 * DAY);
        assert!(!b.ticket_expired(GROUP, b.now()));
        let legacy = ticket_with(&dm_issuer(), &b.identity, &dm_route(), |claims| {
            claims.route_salt = Vec::new()
        });
        b.mls.set_route_ticket(GROUP, legacy).expect("legacy ticket");
        assert!(b.ticket_expired(GROUP, b.now()));
    }

    #[test]
    fn an_issuer_stuck_on_a_legacy_ticket_renews_itself_and_the_roster_on_the_tick() {
        // Neither side can reach the other through a relay with a legacy
        // ticket, so the member cannot even ask: only the issuer's push
        // carries a ticket that verifies.
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        let legacy = |who: &ChatCore| {
            ticket_with(&dm_issuer(), &who.identity, &dm_route(), |claims| claims.route_salt = Vec::new())
        };
        a.mls.set_route_ticket(GROUP, legacy(&a)).expect("legacy ticket");
        a.maintain_tickets(now).expect("the tick");
        let own = claims_of(&a.mls.current_route_ticket(GROUP).unwrap());
        assert_eq!(own.route_salt.len(), 32, "the issuer's own ticket is in the format relays verify");
        assert_eq!(a.pending_envelopes.len(), 1, "one renewal for the roster");

        b.mls.set_route_ticket(GROUP, legacy(&b)).expect("legacy ticket");
        assert!(b.ticket_expired(GROUP, now));
        let events = b.receive_envelope(&a.take_pending_envelopes().remove(0)).expect("received");
        assert!(
            events.iter().any(|e| matches!(e, ChatEvent::ConversationUpdated { group_id } if *group_id == GROUP)),
            "{events:?}"
        );
        assert!(!b.ticket_expired(GROUP, now));

        // Nothing left to do on the next tick.
        a.maintain_tickets(now + 1_000).expect("the tick");
        assert!(a.pending_envelopes.is_empty());
    }

    #[test]
    fn a_send_nobody_took_for_five_minutes_fails_on_the_tick() {
        let (_a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() + 30 * DAY);
        // The row is stamped with the real wall clock somewhere after
        // `sent_after`, so judge the sweep from that capture instead of the
        // advanced test clock: one millisecond short of the window is inside
        // for sure, a minute past the window is outside for sure — the old
        // advance-by-the-window steps only passed when they landed in the
        // same millisecond as the send.
        let sent_after = now_ms();
        let (seq, _env, _t) = b.send_message(GROUP, b"hi").expect("send");
        assert!(b.expire_stale_sends(b.now()).unwrap().is_empty(), "just sent");
        assert!(b.expire_stale_sends(sent_after + SEND_RETRY_WINDOW_MS - 1).unwrap().is_empty(), "inside the window");
        let aged_out = sent_after + SEND_RETRY_WINDOW_MS + 60_000;
        let events = b.expire_stale_sends(aged_out).unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(
            matches!(&events[0], ChatEvent::MessageStateChanged { local_seq, state, .. } if *local_seq == seq && *state == crate::state::STATE_R3),
            "{events:?}"
        );
        assert!(b.expire_stale_sends(aged_out).unwrap().is_empty(), "once");
    }

    #[test]
    fn a_failed_send_is_sent_again_under_its_own_id_while_the_envelope_is_fresh() {
        let (_a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() + 30 * DAY);
        let (seq, env, _t) = b.send_message(GROUP, b"hi").expect("send");
        b.on_submit_round(seq, &[Some(1001)]).expect("round");
        let (group, again, event) = b.retry_row(seq, b.now()).expect("retry");
        assert_eq!(group, GROUP);
        assert_eq!(again.encode_to_vec(), env.encode_to_vec(), "the same envelope: a relay that took it answers Duplicate");
        assert_eq!(b.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R0);
        assert!(
            matches!(&event, ChatEvent::MessageStateChanged { local_seq, state, .. } if *local_seq == seq && *state == crate::state::STATE_R0),
            "{event:?}"
        );
        // A row in flight, an unknown row: nothing to send again.
        assert!(b.retry_row(seq, b.now()).is_err());
        assert!(b.retry_row(seq + 1, b.now()).is_err());
    }

    #[test]
    fn an_old_failed_send_is_sealed_again_with_the_ticket_in_effect() {
        // The relay drops an envelope nine minutes after it was sealed,
        // and a new ticket may be in effect: the message is sealed afresh.
        let (_a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() + 30 * DAY);
        let (seq, env, _t) = b.send_message(GROUP, b"hi").expect("send");
        let created_at = b.store().chat_get_outbound(seq).unwrap().unwrap().created_at_ms;
        b.on_submit_round(seq, &[Some(1001)]).expect("round");
        arm(&mut b, now_ms() + 40 * DAY);
        b.advance_clock(ENVELOPE_FRESH_MS + 1);

        let (_group, again, _event) = b.retry_row(seq, b.now()).expect("retry");
        assert_ne!(again.message_id, env.message_id, "a new wire id");
        assert_eq!(
            again.admission_ticket,
            Some(b.mls.current_route_ticket(GROUP).unwrap()),
            "sealed with the ticket in effect"
        );
        let row = b.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!(Some(row.message_id), envelope_msg_id(&again).ok());
        assert_eq!(row.envelope.as_deref(), Some(again.encode_to_vec().as_slice()));
        assert_eq!((row.state, row.created_at_ms), (crate::state::STATE_R0, created_at), "the message keeps its time");
    }

    #[test]
    fn a_failed_row_from_before_envelopes_were_kept_is_sealed_again_too() {
        let (mut a, _b, _ua, _ub) = established_pair();
        arm(&mut a, now_ms() + 30 * DAY);
        let seq = a
            .store()
            .chat_insert_outbound(GROUP, [77u8; 32], b"stuck since 11-23", crate::state::STATE_R3, now_ms())
            .unwrap();
        let (group, again, _event) = a.retry_row(seq, a.now()).expect("retry");
        assert_eq!(group, GROUP);
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!(Some(row.message_id), envelope_msg_id(&again).ok());
        assert_eq!(row.state, crate::state::STATE_R0);
    }

    #[test]
    fn an_ack_for_a_failed_send_still_delivers_it() {
        // "Failed" means no relay proved it took the message, not that
        // the message is gone: the peer's ack is the proof.
        let (mut a, mut b, _ua, _ub) = established_pair();
        let (seq, env, _t) = a.send_message(GROUP, b"m").expect("send");
        a.on_submit_round(seq, &[Some(1001), Some(1001)]).expect("round");
        assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R3);
        b.receive_envelope(&env).expect("b receives");
        for ack in b.take_pending_envelopes() {
            let _ = a.receive_envelope(&ack).expect("ack");
        }
        assert_eq!(a.store().chat_get_outbound(seq).unwrap().unwrap().state, crate::state::STATE_R4);
    }

    #[test]
    fn clear_history_skips_pending_invites_and_unknown_groups() {
        let (_a, mut b, group_id, _welcome) = pending_pair();
        b.store()
            .chat_insert_outbound(group_id, [1u8; 32], b"nothing to see", 4, NOW)
            .unwrap();

        let (conversations, stats) = b.clear_history(&[group_id, [8u8; 32]]).unwrap();
        assert_eq!((conversations, stats.messages), (0, 0));
        assert_eq!(
            b.store().chat_list_outbound(group_id).unwrap().len(),
            1,
            "a pending invite is skipped"
        );

        // Established now: the same call takes the row, the conversation stays listed.
        b.clear_pending_peer(group_id).unwrap();
        let (conversations, stats) = b.clear_history(&[group_id, group_id, [8u8; 32]]).unwrap();
        assert_eq!((conversations, stats.messages, stats.bytes), (1, 1, 14), "the same id twice is one conversation");
        assert!(b.store().chat_list_outbound(group_id).unwrap().is_empty());
        assert!(!b.store().chat_get_conversation(group_id).unwrap().unwrap().hidden, "a clear keeps the conversation listed");
    }

    #[test]
    fn delete_conversations_clears_flags_and_keeps_the_group() {
        let (_a, mut b, _ua, _ub) = established_pair();
        let epoch = b.mls.epoch(GROUP).expect("epoch");
        b.send_message(GROUP, b"bye").expect("send");

        let (conversations, stats) = b.delete_conversations(&[GROUP, [8u8; 32]]).unwrap();

        assert_eq!((conversations, stats.messages, stats.bytes), (1, 1, 3));
        assert!(b.store().chat_get_conversation(GROUP).unwrap().expect("the row stays").hidden);
        assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty());
        assert_eq!(b.timeline(GROUP).unwrap().len(), 0);
        assert_eq!(b.mls.epoch(GROUP).unwrap(), epoch, "the MLS group is untouched");
        // Back by hand: the flag goes, the history does not come back.
        assert!(b.store().chat_set_hidden(GROUP, false).unwrap());
        assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden);
        assert_eq!(b.timeline(GROUP).unwrap().len(), 0);
    }

    #[test]
    fn a_removed_conversation_comes_back_on_a_chat_only() {
        let (mut a, mut b, ua, _ub) = established_pair();
        b.delete_conversations(&[GROUP]).unwrap();

        // An Ack of a message this side no longer has: stays removed.
        let device_key = a.identity.device.public_key();
        let ack = seal_from(&mut a, &ChatPayload::ack([42u8; 32], device_key).encode());
        assert!(b.receive_envelope(&ack).unwrap().is_empty());
        assert!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "an Ack does not bring it back");

        // A Profile push: stays removed, still silent.
        let stamp = now_ms();
        assert!(b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "image/jpeg", stamp)).unwrap().is_empty());
        assert!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "nor does a Profile");

        // A Chat: back on the list, and it is the same row (not a rebuilt one).
        let events = b.receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"back").encode())).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]));
        let row = b.store().chat_get_conversation(GROUP).unwrap().unwrap();
        assert!(!row.hidden, "a Chat does");
        assert_eq!(row.peer_user_id, Some(ua));

        // A listed conversation changes nothing on a Chat.
        let events = b.receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"again").encode())).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]));
        assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden);
    }

    #[test]
    fn a_removed_expired_conversation_comes_back_still_expired() {
        // Review Focus 4: expiry follows the ticket, never the flag.
        let (mut a, mut b, _ua, _ub) = established_pair();
        arm(&mut a, now_ms() + 30 * DAY);
        arm(&mut b, now_ms() + 1_000);
        b.advance_clock(2_000);
        assert!(b.ticket_expired(GROUP, b.now()));
        b.delete_conversations(&[GROUP]).unwrap();

        let events = b
            .receive_envelope(&seal_from(&mut a, &ChatPayload::chat(b"back").encode()))
            .expect("the Chat lands");
        assert!(matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]));
        assert!(!b.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden, "back on the list");
        assert!(b.ticket_expired(GROUP, b.now()), "and still expired");
    }

    #[test]
    fn a_late_relay_answer_for_a_cleared_row_is_ignored() {
        // Review Focus 1: `send_message` hands the envelope to the relays
        // while a clear can run in between. The answer that comes back for
        // a row that is gone is not an error any more.
        let (mut a, _b, _ua, _ub) = established_pair();
        let (seq, _env, _t) = a.send_message(GROUP, b"gone soon").expect("send");
        assert_eq!(a.clear_history(&[GROUP]).unwrap().1.messages, 1);

        assert!(matches!(a.on_submit_accepted(seq, true), Ok(None)));
        let events = a.on_submit_round(seq, &[None, None]).expect("a round for a row that is gone is not an error");
        assert!(events.is_empty());
    }

    #[test]
    fn an_ack_for_a_cleared_message_lands_without_error() {
        // Review Focus 2: the ack of a row the clear took neither errors
        // the receive loop nor emits. Its row stays behind, orphaned and
        // bounded (ruling P12).
        let (mut a, mut b, _ua, _ub) = established_pair();
        let (seq, env, _t) = a.send_message(GROUP, b"ack me").expect("send");
        let message_id = a.store().chat_get_outbound(seq).unwrap().unwrap().message_id;
        a.clear_history(&[GROUP]).unwrap();

        b.receive_envelope(&env).expect("b gets it");
        let acks = b.take_pending_envelopes();
        assert_eq!(acks.len(), 2, "auto-ack, then the profile request");
        let events = a.receive_envelope(&acks[0]).expect("a takes the late ack");
        assert!(events.is_empty());
        assert_eq!(a.store().chat_count_acks(message_id).unwrap(), 1, "kept, orphaned, harmless");
    }

    /// A profile sealed by `core`'s device for GROUP (the dm_pair group).
    fn sealed_profile(core: &mut ChatCore, nickname: &str, avatar: &[u8], mime: &str, stamp: u64) -> MessageEnvelope {
        seal_from(core, &ChatPayload::profile(nickname, avatar, mime, stamp).encode())
    }

    fn sealed_request(core: &mut ChatCore, known: u64) -> MessageEnvelope {
        seal_from(core, &ChatPayload::profile_request(known).encode())
    }

    #[test]
    fn a_profile_push_reaches_the_peer_and_stays_silent() {
        let (mut a, mut b, ua, ub) = established_pair();
        // A second DM with the same peer is still pending: not a target.
        seed_row(&a, [6u8; 32], "dm", true, Some(ub));
        let stamp = now_ms();

        let events = a.set_own_profile(stamp, Some("Ada"), None).expect("set");

        assert!(
            matches!(events.as_slice(), [ChatEvent::ConversationUpdated { group_id: GROUP }]),
            "each pushed DM is announced, and only those"
        );
        let queue = a.take_pending_envelopes();
        assert_eq!(queue.len(), 1, "one push per established DM");

        let events = b.receive_envelope(&queue[0]).expect("b receives");

        assert!(matches!(events.as_slice(), [ChatEvent::ConversationUpdated { group_id: GROUP }]));
        assert!(b.timeline(GROUP).expect("timeline").is_empty(), "nothing lands in the timeline");
        let row = b.store().chat_get_profile(ua).expect("profile").expect("stored");
        assert_eq!(row.nickname, "Ada");
        assert_eq!(row.updated_at_ms, stamp);
        assert!(row.avatar.is_none());
        assert!(b.take_pending_envelopes().is_empty(), "a Profile is neither acked nor answered");
    }

    #[test]
    fn clearing_the_picture_is_a_newer_profile() {
        let (mut a, mut b, ua, _) = established_pair();
        let picture = crate::profile::fixtures::jpeg(64, 64);
        let stamp = now_ms();
        a.set_own_profile(stamp, Some("Ada"), Some((&picture, "image/jpeg"))).expect("set with picture");
        a.set_own_profile(stamp, Some("Ada"), None).expect("clear picture");

        let own = a.store().chat_get_profile(ua).unwrap().unwrap();
        assert!(own.avatar.is_none());
        assert_eq!(own.updated_at_ms, stamp + 1, "two changes in one millisecond still move forward");
        let queue = a.take_pending_envelopes();
        assert_eq!(queue.len(), 2);
        b.receive_envelope(&queue[0]).unwrap();
        b.receive_envelope(&queue[1]).unwrap();
        let got = b.store().chat_get_profile(ua).unwrap().unwrap();
        assert!(got.avatar.is_none(), "the clear reaches the peer");
        assert_eq!(got.updated_at_ms, stamp + 1);
    }

    #[test]
    fn the_joiner_pushes_their_profile_when_they_join() {
        // b invited and holds the pending row; a joins on the welcome.
        let (mut a, mut b, group_id, welcome) = pending_pair();
        let ua = a.user_id();
        a.set_own_profile(now_ms(), Some("Ada"), None).expect("set");
        assert!(a.take_pending_envelopes().is_empty(), "a pending DM is not pushed to");

        let events = a.receive_envelope(&welcome).expect("a joins");

        assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { .. }]));
        let queue = a.take_pending_envelopes();
        assert_eq!(queue.len(), 2, "joining pushes the joiner's profile, then the invite-accepted notice");
        let events = b.receive_envelope(&queue[0]).expect("b receives");
        assert!(matches!(events.as_slice(), [ChatEvent::ConversationUpdated { .. }]));
        assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada");
        assert!(
            b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer,
            "a Profile alone does not establish the inviter's side"
        );
        let events = b.receive_envelope(&queue[1]).expect("the notice lands");
        assert!(matches!(events.as_slice(), [ChatEvent::InviteAccepted { .. }]));
        assert!(!b.store().chat_get_conversation(group_id).unwrap().unwrap().pending_peer);
    }

    #[test]
    fn the_inviter_pushes_once_the_peer_speaks_first() {
        let (mut a, mut b, ua, ub) = dm_pair();
        // a stands in for the inviter: a pending row, a profile, no sign of b yet.
        seed_row(&a, GROUP, "dm", true, Some(ub));
        seed_row(&b, GROUP, "dm", false, Some(ua));
        a.set_own_profile(now_ms(), Some("Ada"), None).unwrap();
        assert!(a.take_pending_envelopes().is_empty());
        b.set_own_profile(now_ms(), Some("Grace"), None).unwrap();
        let _ = b.take_pending_envelopes();
        let hello = seal_from(&mut b, &ChatPayload::chat(b"hi").encode());

        let events = a.receive_envelope(&hello).expect("a receives");

        assert!(matches!(events.as_slice(), [ChatEvent::MessageNew { inbound: true, .. }]));
        let queue = a.take_pending_envelopes();
        assert_eq!(queue.len(), 3, "profile push on the flip, ack, profile request");
        b.receive_envelope(&queue[0]).unwrap();
        b.receive_envelope(&queue[1]).unwrap();
        b.receive_envelope(&queue[2]).unwrap();
        assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada", "the flip pushed a's profile");
        let reply = b.take_pending_envelopes();
        assert_eq!(reply.len(), 1, "the ack is swallowed silently; only the request is answered");
        let events = a.receive_envelope(&reply[0]).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::ConversationUpdated { .. }]));
        assert_eq!(a.store().chat_get_profile(ub).unwrap().unwrap().nickname, "Grace");
    }

    #[test]
    fn the_first_chat_from_a_peer_asks_for_their_profile_once_a_run() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let first = seal_from(&mut b, &ChatPayload::chat(b"one").encode());
        let second = seal_from(&mut b, &ChatPayload::chat(b"two").encode());

        a.receive_envelope(&first).unwrap();
        assert_eq!(a.take_pending_envelopes().len(), 2, "ack, then the request");
        a.receive_envelope(&second).unwrap();
        assert_eq!(a.take_pending_envelopes().len(), 1, "the second message only gets its ack");
    }

    #[test]
    fn a_first_chat_in_a_group_asks_too_and_the_ask_is_shared_with_the_dm() {
        // The pull runs on groups like on DMs (V1.2 spec §6.1); the one
        // ask of this run is per peer, whichever chat spent it.
        let (mut a, mut b, _ua, ub) = dm_pair();
        seed_row(&a, GROUP, "group", false, Some(ub));
        let hello = seal_from(&mut b, &ChatPayload::chat(b"hi").encode());

        a.receive_envelope(&hello).unwrap();
        assert_eq!(a.take_pending_envelopes().len(), 1, "the request only: a group is not acked (spec §6.3)");

        // The same peer in a DM: the ask of this run is spent.
        seed_row(&a, GROUP, "dm", false, Some(ub));
        let again = seal_from(&mut b, &ChatPayload::chat(b"hi again").encode());
        a.receive_envelope(&again).unwrap();
        assert_eq!(a.take_pending_envelopes().len(), 1, "the ack only");
    }

    #[test]
    fn an_ack_does_not_trigger_a_profile_request() {
        // b has a profile, so a wrongly queued request would come back as a reply.
        let (mut a, mut b, _ua, _ub) = established_pair();
        // A year on the fixture ticket: outside the renewal window (V1.1-C), no ticket request joins in.
        b.set_own_profile(now_ms(), Some("Grace"), None).unwrap();
        let _ = b.take_pending_envelopes();
        let hello = seal_from(&mut b, &ChatPayload::chat(b"hi").encode());
        a.receive_envelope(&hello).unwrap();
        let ack = a.take_pending_envelopes().remove(0);

        b.receive_envelope(&ack).unwrap();

        assert!(b.take_pending_envelopes().is_empty(), "an ack asks nothing");
        let chat = seal_from(&mut a, &ChatPayload::chat(b"hi back").encode());
        b.receive_envelope(&chat).unwrap();
        assert_eq!(b.take_pending_envelopes().len(), 2, "a Chat does");
    }

    #[test]
    fn a_request_is_answered_only_with_something_newer() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let stamp = now_ms();
        a.set_own_profile(stamp, Some("Ada"), None).unwrap();
        b.set_own_profile(stamp, Some("Grace"), None).unwrap();
        let _ = a.take_pending_envelopes();
        let _ = b.take_pending_envelopes();

        // a holds nothing about b.
        b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();
        assert_eq!(b.take_pending_envelopes().len(), 1, "b has something newer than nothing");
        // a holds b's current stamp.
        b.advance_clock(PROFILE_REPLY_COOLDOWN_MS);
        b.receive_envelope(&sealed_request(&mut a, stamp)).unwrap();
        assert!(b.take_pending_envelopes().is_empty(), "nothing newer than the known stamp");
        // a claims a stamp from the future.
        b.advance_clock(PROFILE_REPLY_COOLDOWN_MS);
        b.receive_envelope(&sealed_request(&mut a, stamp + 5)).unwrap();
        assert!(b.take_pending_envelopes().is_empty());
    }

    #[test]
    fn a_request_to_someone_without_a_profile_gets_no_answer() {
        let (mut a, mut b, _ua, _ub) = established_pair();

        b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();

        assert!(b.take_pending_envelopes().is_empty(), "no profile, nothing to push");
    }

    #[test]
    fn a_replayed_or_stale_profile_changes_nothing() {
        let (mut a, mut b, ua, _) = established_pair();
        let stamp = now_ms();
        a.set_own_profile(stamp, Some("Ada"), None).unwrap();
        b.receive_envelope(&a.take_pending_envelopes().remove(0)).unwrap();
        let first = b.store().chat_get_profile(ua).unwrap().unwrap();

        let again = b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "", stamp)).unwrap();
        let older = b.receive_envelope(&sealed_profile(&mut a, "Old", &[], "", stamp - 1)).unwrap();

        assert!(again.is_empty(), "an equal stamp is not newer: no event");
        assert!(older.is_empty(), "nor is an older one");
        let row = b.store().chat_get_profile(ua).unwrap().unwrap();
        assert_eq!(row.nickname, "Ada");
        assert_eq!(row.received_at_ms, first.received_at_ms, "and nothing was written");
    }

    #[test]
    fn a_local_picture_is_set_and_cleared_only_on_a_dm() {
        let (mut a, _b, _ua, _ub) = established_pair();
        seed_row(&a, [6u8; 32], "group", false, None);
        let picture = crate::profile::fixtures::jpeg(64, 64);
        let png = b"\x89PNG\r\n\x1a\n".to_vec();

        a.set_local_avatar(GROUP, Some((&picture, "image/jpeg")), NOW).unwrap();
        let row = a.store().chat_get_conversation(GROUP).unwrap().unwrap();
        assert_eq!(row.local_avatar.as_deref(), Some(picture.as_slice()));
        assert_eq!(row.local_avatar_mime.as_deref(), Some("image/jpeg"));
        assert_eq!(row.local_avatar_updated_at_ms, Some(NOW));
        a.set_local_avatar(GROUP, None, NOW + 1).unwrap();
        let row = a.store().chat_get_conversation(GROUP).unwrap().unwrap();
        assert!(row.local_avatar.is_none(), "cleared");
        assert!(
            matches!(a.set_local_avatar([6u8; 32], Some((&picture, "image/jpeg")), NOW), Err(ChatError::NotFound)),
            "a group has no local picture"
        );
        assert!(
            matches!(a.set_local_avatar([8u8; 32], None, NOW), Err(ChatError::NotFound)),
            "nor an unknown conversation"
        );
        assert!(matches!(
            a.set_local_avatar(GROUP, Some((&png, "image/png")), NOW),
            Err(ChatError::Picture(PictureError::Invalid))
        ));
        assert!(a.store().chat_get_conversation(GROUP).unwrap().unwrap().local_avatar.is_none(), "the refused call changed nothing");
    }

    #[test]
    fn a_profile_for_a_row_without_a_peer_fills_it_in() {
        // The inviter removed the invite; the joiner's push still lands
        // before any message rebuilds the row on the inviter's side.
        let (mut a, mut b, ua, _ub) = dm_pair();
        seed_row(&b, GROUP, "dm", false, None);

        let events = b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "", now_ms())).unwrap();

        assert!(matches!(events.as_slice(), [ChatEvent::ConversationUpdated { group_id: GROUP }]));
        assert_eq!(b.store().chat_get_conversation(GROUP).unwrap().unwrap().peer_user_id, Some(ua));
        assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada");
    }

    #[test]
    fn startup_backfills_peers_and_clears_default_short_ids() {
        let (mut a, _b, ua, ub) = dm_pair();
        let mut named = ChatConversationRow {
            group_id: GROUP,
            kind: "dm".into(),
            display_name: Some(display_name_for(&ub)),
            note: None,
            pending_peer: false,
            created_at_ms: NOW,
            peer_user_id: None,
            local_avatar: None,
            local_avatar_mime: None,
            local_avatar_updated_at_ms: None,
            hidden: false,
        };
        a.store().chat_upsert_conversation(&named).unwrap();
        // A row whose MLS group is gone on this device.
        named.group_id = [8u8; 32];
        named.display_name = Some("Alice".into());
        a.store().chat_upsert_conversation(&named).unwrap();
        // A remark that happens to look like a short id for an unrelated
        // peer stays: the row already knows its peer.
        let mut remarked = named.clone();
        remarked.group_id = [5u8; 32];
        remarked.display_name = Some("0b0b0b0b".into());
        remarked.peer_user_id = Some(ua);
        a.store().chat_upsert_conversation(&remarked).unwrap();

        a.migrate_conversation_peers().unwrap();

        let row = a.store().chat_get_conversation(GROUP).unwrap().unwrap();
        assert_eq!(row.peer_user_id, Some(ub));
        assert_eq!(row.display_name, None, "the default short id was never a remark");
        let row = a.store().chat_get_conversation([8u8; 32]).unwrap().unwrap();
        assert_eq!(row.peer_user_id, None, "no MLS group to read: left for the next start");
        assert_eq!(row.display_name.as_deref(), Some("Alice"));
        let row = a.store().chat_get_conversation([5u8; 32]).unwrap().unwrap();
        assert_eq!(row.display_name.as_deref(), Some("0b0b0b0b"), "a row that already knows its peer is not revisited");
    }

    #[test]
    fn replies_to_the_same_peer_are_at_least_60_seconds_apart() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        b.set_own_profile(now_ms(), Some("Grace"), None).unwrap();
        let _ = b.take_pending_envelopes();

        b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();
        assert_eq!(b.take_pending_envelopes().len(), 1, "the first ask is answered");
        b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();
        assert!(b.take_pending_envelopes().is_empty(), "the second one is inside the cooldown");
        b.advance_clock(PROFILE_REPLY_COOLDOWN_MS);
        b.receive_envelope(&sealed_request(&mut a, 0)).unwrap();
        assert_eq!(b.take_pending_envelopes().len(), 1, "after the cooldown it is answered again");
    }

    #[test]
    fn stamps_outside_the_window_are_dropped() {
        let (mut a, mut b, ua, _) = established_pair();
        let now = now_ms();

        b.receive_envelope(&sealed_profile(&mut a, "Card", &[], "", 0)).unwrap();
        assert!(b.store().chat_get_profile(ua).unwrap().is_none(), "zero is reserved for the identity-card hint");
        b.receive_envelope(&sealed_profile(&mut a, "Early", &[], "", now + PROFILE_FUTURE_SLACK_MS)).unwrap();
        assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Early", "the bound itself is inside");
        b.receive_envelope(&sealed_profile(&mut a, "Late", &[], "", now + PROFILE_FUTURE_SLACK_MS + 60_000)).unwrap();
        assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Early", "past now + 24h is dropped");
    }

    #[test]
    fn an_invalid_picture_drops_the_whole_profile() {
        let (mut a, mut b, ua, _) = established_pair();
        let png = b"\x89PNG\r\n\x1a\n".to_vec();
        let mut oversized = crate::profile::fixtures::jpeg(64, 64);
        oversized.resize(RECEIVE_AVATAR_MAX_BYTES + 1, 0);
        let cases: [(&str, Vec<u8>, &str); 6] = [
            ("PNG bytes called WebP", png.clone(), "image/webp"),
            ("a MIME outside the whitelist", png, "image/png"),
            ("over 16 KB", oversized, "image/jpeg"),
            ("513 pixels wide", crate::profile::fixtures::jpeg(513, 64), "image/jpeg"),
            ("a header that declares nothing", crate::profile::fixtures::jpeg(64, 64)[..8].to_vec(), "image/jpeg"),
            ("bytes with an empty MIME", crate::profile::fixtures::jpeg(64, 64), ""),
        ];
        let mut stamp = now_ms();

        for (label, bytes, mime) in cases {
            let events = b.receive_envelope(&sealed_profile(&mut a, "Mallory", &bytes, mime, stamp)).unwrap();
            assert!(events.is_empty(), "{label}: dropped without an event");
            assert!(b.store().chat_get_profile(ua).unwrap().is_none(), "{label}: nothing stored");
            stamp += 1;
        }

        let picture = crate::profile::fixtures::jpeg(64, 64);
        let events = b.receive_envelope(&sealed_profile(&mut a, "Ada", &picture, "image/jpeg", stamp)).unwrap();
        assert_eq!(events.len(), 1, "a good one right after is stored");
        assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().avatar.as_deref(), Some(picture.as_slice()));
    }

    #[test]
    fn a_nickname_is_cleaned_on_receive() {
        let (mut a, mut b, ua, _) = established_pair();
        let stamp = now_ms();

        b.receive_envelope(&sealed_profile(&mut a, "  Ada\u{202E}lp\u{200B}  ", &[], "", stamp)).unwrap();
        assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Adalp");
        b.receive_envelope(&sealed_profile(&mut a, "\u{200B}\u{202A}", &[], "", stamp + 1)).unwrap();
        assert_eq!(
            b.store().chat_get_profile(ua).unwrap().unwrap().nickname,
            "",
            "what cleans to nothing is stored as no nickname"
        );
    }

    #[test]
    fn a_picture_between_the_own_and_received_limits() {
        let (mut a, mut b, ua, _) = established_pair();
        let mut bytes = crate::profile::fixtures::jpeg(64, 64);
        bytes.resize(OWN_AVATAR_MAX_BYTES + 512, 0); // 15.5 KB

        let err = a.set_own_profile(now_ms(), Some("Ada"), Some((&bytes, "image/jpeg"))).unwrap_err();

        assert!(matches!(err, ChatError::Picture(PictureError::TooLarge)), "{err:?}");
        assert!(a.store().chat_get_profile(ua).unwrap().is_none(), "a refused set stores nothing");
        assert!(a.take_pending_envelopes().is_empty(), "and pushes nothing");
        b.receive_envelope(&sealed_profile(&mut a, "Ada", &bytes, "image/jpeg", now_ms())).unwrap();
        assert_eq!(
            b.store().chat_get_profile(ua).unwrap().unwrap().avatar.as_ref().unwrap().len(),
            OWN_AVATAR_MAX_BYTES + 512,
            "too big to set, legal to receive"
        );
    }

    #[test]
    fn an_invalid_own_picture_is_refused_and_nothing_is_stored() {
        let (mut a, _b, ua, _) = established_pair();
        let png = b"\x89PNG\r\n\x1a\n".to_vec();

        let err = a.set_own_profile(now_ms(), Some("Ada"), Some((&png, "image/png"))).unwrap_err();

        assert!(matches!(err, ChatError::Picture(PictureError::Invalid)), "{err:?}");
        assert!(a.store().chat_get_profile(ua).unwrap().is_none());
        // A nickname that cleans to nothing is no nickname.
        a.set_own_profile(now_ms(), Some("\u{200B}"), None).unwrap();
        assert_eq!(a.store().chat_get_profile(ua).unwrap().unwrap().nickname, "");
    }

    #[test]
    fn a_profile_on_a_group_is_kept_and_refreshes_it() {
        let (mut a, mut b, ua, _) = dm_pair();
        // A row the user has as a group conversation (V1.2 spec §6.1).
        seed_row(&b, GROUP, "group", false, None);

        let events = b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "", now_ms())).unwrap();

        assert!(
            events.iter().any(|e| matches!(e, ChatEvent::GroupUpdated { group_id: g } if *g == GROUP)),
            "{events:?}"
        );
        assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada");
    }

    #[test]
    fn a_profile_on_a_three_member_group_is_dropped() {
        // Fixture as in a_restored_row_for_a_three_member_group_is_a_group.
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let mut c = fresh_core(23);
        let route_ids = ocn_core::route::derive_route(&GROUP, &[8u8; 32], &a.identity.root.public_key());
        let sa = OcnSigner::new(&a.identity.device);
        let cred_a = OcnSigner::credential(&a.identity.root.user_id(), &a.identity.device);
        a.mls
            .create_group(&sa, &cred_a, GROUP, route_ids.route_id, [8u8; 32])
            .expect("create");
        let sc = OcnSigner::new(&c.identity.device);
        let cred_c = OcnSigner::credential(&c.identity.root.user_id(), &c.identity.device);
        let prepared = c.mls.prepare_key_package(&sc, &cred_c).expect("prepare");
        let pack = a
            .mls
            .invite(&sa, GROUP, &prepared.key_package, &ticket_for(&a.identity.root, &c.identity, &route_ids))
            .expect("invite");
        let welcome = welcome_envelope(&a.identity, &route_ids, pack);
        assert!(matches!(
            c.mls.handle_envelope(&welcome, &a.identity.device.public_key()).expect("c joins"),
            Handled::JoinCompleted { .. }
        ));
        let info = a.mls.export_group_info_bytes(&sa, GROUP).expect("export");
        let card = crate::card::build_group_invite_card(&info, &ticket_for(&a.identity.root, &b.identity, &route_ids));
        let (_commit, _group_id) = b.join_group_from_qr(&card.encode()).expect("join");
        // b holds no conversation row for the group: only the member count speaks.
        b.store().chat_discard_pending_invite(GROUP).expect("discard");

        let events = b.receive_envelope(&sealed_profile(&mut a, "Ada", &[], "", now_ms())).unwrap();

        assert!(events.is_empty());
        assert!(b.store().chat_list_profiles().unwrap().is_empty(), "no user row was written for a group");
    }

    #[test]
    fn a_pending_contact_shows_the_signed_card_nickname() {
        let mut a = fresh_core(21);
        let mut b = fresh_core(22);
        let ua = a.user_id();
        a.set_own_profile(now_ms(), Some("  Ada\u{202E}  "), None).unwrap();
        let card = a
            .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
            .expect("card");

        b.add_contact_from_qr(&card.encode(), NOW, [4u8; 32], [5u8; 32])
            .expect("add contact");

        let row = b.store().chat_get_profile(ua).unwrap().expect("hint adopted");
        assert_eq!(row.nickname, "Ada", "cleaned");
        assert_eq!(row.updated_at_ms, 0, "a hint, not a synced profile");

        // A profile already held — from an earlier card or a sync — stays.
        // (The first invite goes first: a second card is otherwise refused
        // as a repeat, see the one-conversation-per-contact tests.)
        b.store().chat_discard_pending_invite([4u8; 32]).expect("discard");
        a.set_own_profile(now_ms(), Some("Ada II"), None).unwrap();
        let card = a
            .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
            .expect("card");
        b.add_contact_from_qr(&card.encode(), NOW, [6u8; 32], [5u8; 32])
            .expect("add contact again");
        assert_eq!(b.store().chat_get_profile(ua).unwrap().unwrap().nickname, "Ada");

        // A card without a usable hint adopts nothing.
        let mut c = fresh_core(23);
        let uc = c.user_id();
        let card = c
            .legacy_identity_card(&["/ip4/127.0.0.1/udp/9000/quic-v1".into()])
            .expect("card");
        b.add_contact_from_qr(&card.encode(), NOW, [7u8; 32], [5u8; 32])
            .expect("add a third");
        assert!(b.store().chat_get_profile(uc).unwrap().is_none());
    }

    // ---- The renewal tick (V1.1-C spec §5). The tick takes its `now` as a
    // ---- parameter and stamps with it, so every assertion below is exact.

    #[test]
    fn nothing_is_pushed_or_requested_outside_the_window() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut a, now + 200 * DAY);
        arm(&mut b, now + 200 * DAY);
        for core in [&mut a, &mut b] {
            let events = core.maintain_tickets(now).expect("tick");
            assert!(events.is_empty(), "the tick itself is silent");
            assert!(core.pending_envelopes.is_empty(), "200 days left: nothing to do");
        }
        assert!(a.renew_pushed.is_empty());
        assert!(b.renew_requested.is_empty());
    }

    /// Review Focus "also pinned": a pending invite and a row whose MLS
    /// group is gone are skipped; the conversation behind them still asks.
    #[test]
    fn conversations_without_a_ticket_are_skipped_without_an_error() {
        let (_a, mut b, _ua, ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 10 * DAY);
        seed_row(&b, [6u8; 32], "dm", true, None);
        seed_row(&b, [8u8; 32], "dm", false, Some(ub));
        let events = b.maintain_tickets(now).expect("a row without a group is not an error");
        assert!(events.is_empty());
        assert_eq!(b.pending_envelopes.len(), 1, "only GROUP asked");
        assert_eq!(b.renew_requested, HashMap::from([(GROUP, now)]));
    }

    #[test]
    fn an_issuer_in_the_window_renews_itself_and_pushes_one_ticket_per_roster_device() {
        let (mut a, _b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut a, now + 30 * DAY);
        let events = a.maintain_tickets(now).expect("tick");
        assert!(events.is_empty(), "a push is silent");
        assert_eq!(a.renew_pushed.get(&GROUP), Some(&now));
        assert_eq!(a.pending_envelopes.len(), 1, "one envelope carries the whole roster");
        let claims = claims_of(&a.mls.current_route_ticket(GROUP).unwrap());
        assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
        assert!(!a.self_minted_expired.contains(&GROUP), "nothing was marked");
        // The payload binds every roster device once, ours included.
        let route = dm_route();
        let ChatPayload { kind: Some(Kind::TicketRenewal(renewal)) } =
            a.build_renewal(GROUP, route.route_id, route.route_salt, now).unwrap()
        else {
            panic!("a renewal");
        };
        let roster: Vec<Vec<u8>> = a
            .mls
            .members(GROUP)
            .unwrap()
            .into_iter()
            .map(|m| m.device_public_key.to_vec())
            .collect();
        assert_eq!(roster.len(), 2, "the dm_pair group has two devices");
        assert_eq!(renewal.tickets.len(), roster.len());
        let epoch = a.mls.epoch(GROUP).unwrap();
        for device in &roster {
            let binding = renewal
                .tickets
                .iter()
                .find(|b| &b.member_device_id == device)
                .unwrap_or_else(|| panic!("a binding for {device:?}"));
            let claims = verify_ticket(&binding.ticket, now, &route.route_id, epoch)
                .expect("a ticket valid on the route at the current epoch");
            assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
            assert_eq!(claims.epoch_max, u64::MAX);
        }
    }

    #[test]
    fn the_push_is_throttled_to_once_a_day() {
        let (mut a, _b, _ua, _ub) = established_pair();
        let t0 = now_ms();
        arm(&mut a, t0 + 30 * DAY);
        a.maintain_tickets(t0).expect("tick");
        assert_eq!(a.pending_envelopes.len(), 1);
        a.take_pending_envelopes();
        // In the window again an hour later: the day's push is spent.
        arm(&mut a, t0 + 3_600_000 + 30 * DAY);
        a.maintain_tickets(t0 + 3_600_000).expect("tick");
        assert!(a.pending_envelopes.is_empty(), "not twice inside a day");
        // A day later: due again.
        arm(&mut a, t0 + 86_400_000 + 30 * DAY);
        a.maintain_tickets(t0 + 86_400_000).expect("tick");
        assert_eq!(a.pending_envelopes.len(), 1);
        assert_eq!(a.renew_pushed.get(&GROUP), Some(&(t0 + 86_400_000)));
    }

    /// Review Focus "also pinned": the mark set by the send-time self-mint
    /// is spent by exactly one push.
    #[test]
    fn an_expired_issuer_that_self_minted_on_send_still_pushes_once() {
        let (mut a, _b, _ua, _ub) = established_pair();
        arm(&mut a, now_ms() + 1_000);
        a.advance_clock(2_000);
        a.send_message(GROUP, b"hi").expect("the issuer self-mints");
        assert!(a.self_minted_expired.contains(&GROUP));
        // A push an hour ago (the throttle would otherwise refuse).
        let hour_ago = a.now() - 3_600_000;
        a.renew_pushed.insert(GROUP, hour_ago);
        let now = a.now();
        a.maintain_tickets(now).expect("tick");
        assert_eq!(a.pending_envelopes.len(), 1, "the roster is told despite the throttle");
        assert!(!a.self_minted_expired.contains(&GROUP), "the mark is spent");
        assert_eq!(a.renew_pushed.get(&GROUP), Some(&now));
        a.take_pending_envelopes();
        a.maintain_tickets(now + 3_600_000).expect("tick");
        assert!(a.pending_envelopes.is_empty(), "not a second time");
    }

    #[test]
    fn a_member_in_the_window_asks_for_a_renewal_once_an_hour() {
        let (_a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 10 * DAY);
        b.maintain_tickets(now).expect("tick");
        assert_eq!(b.pending_envelopes.len(), 1, "one request");
        assert_eq!(b.renew_requested.get(&GROUP), Some(&now));
        assert!(b.renew_pushed.is_empty(), "a member never pushes");
        b.maintain_tickets(now + 3_599_000).expect("tick");
        assert_eq!(b.pending_envelopes.len(), 1, "inside the hour: silent");
        b.maintain_tickets(now + 3_600_000).expect("tick");
        assert_eq!(b.pending_envelopes.len(), 2, "the hour passed: asks again");
        assert_eq!(b.renew_requested.get(&GROUP), Some(&(now + 3_600_000)));
    }

    // ---- The receive side of the renewal (V1.1-C spec §6) ----

    fn sealed_renewal(core: &mut ChatCore, tickets: Vec<MemberTicketBinding>) -> MessageEnvelope {
        seal_from(core, &ChatPayload::ticket_renewal(tickets).encode())
    }

    fn sealed_renew_request(core: &mut ChatCore) -> MessageEnvelope {
        seal_from(core, &ChatPayload::ticket_renew_request().encode())
    }

    fn binding_for(core: &ChatCore, ticket: GroupAdmissionTicket) -> MemberTicketBinding {
        MemberTicketBinding {
            member_device_id: core.identity.device.public_key().to_vec(),
            ticket,
        }
    }

    /// The issuer's fresh ticket for `core`'s device: valid from a minute
    /// before `now` for 364 days, with `edit` applied.
    fn fresh_ticket(
        core: &ChatCore,
        now: u64,
        edit: impl FnOnce(&mut GroupAdmissionTicketClaims),
    ) -> GroupAdmissionTicket {
        ticket_with(&dm_issuer(), &core.identity, &dm_route(), |claims| {
            claims.valid_from_ms = now - 60_000;
            claims.expires_at_ms = now + 364 * DAY;
            edit(claims);
        })
    }

    /// A member with 10 days left receives the issuer's renewal whose
    /// claims `edit` changed: no event, the ticket in effect unchanged.
    fn assert_renewal_ignored(name: &str, edit: impl FnOnce(&mut GroupAdmissionTicketClaims)) {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 10 * DAY);
        let fresh = fresh_ticket(&b, now, edit);
        let env = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
        let before = b.mls.current_route_ticket(GROUP).unwrap();
        let events = b.receive_envelope(&env).expect("an ignored renewal is not an error");
        assert!(events.is_empty(), "{name}: no event");
        assert_eq!(
            b.mls.current_route_ticket(GROUP).unwrap().encode_to_vec(),
            before.encode_to_vec(),
            "{name}: the ticket in effect is unchanged"
        );
    }

    /// The real push end to end: the issuer's tick produces the envelope
    /// the member installs, with nothing in the timeline.
    #[test]
    fn a_valid_renewal_installs_and_says_nothing() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut a, now + 30 * DAY);
        arm(&mut b, now + 30 * DAY);
        a.maintain_tickets(now).expect("the issuer's tick");
        let envelopes = a.take_pending_envelopes();
        assert_eq!(envelopes.len(), 1);
        let events = b.receive_envelope(&envelopes[0]).expect("received");
        assert!(events.is_empty(), "silent: no event while the ticket was still valid");
        let claims = claims_of(&b.mls.current_route_ticket(GROUP).unwrap());
        assert_eq!(claims.route_id, dm_route().route_id);
        assert_eq!(claims.member_device_id, b.identity.device.public_key().to_vec());
        assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
        assert_eq!(b.store().chat_list_outbound(GROUP).unwrap().len(), 0, "no timeline row");
    }

    #[test]
    fn a_binding_for_another_device_is_ignored() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 10 * DAY);
        let mut binding = binding_for(&b, fresh_ticket(&b, now, |_| {}));
        binding.member_device_id = vec![0xEE; 32];
        let env = sealed_renewal(&mut a, vec![binding]);
        assert!(b.receive_envelope(&env).expect("received").is_empty());
        assert_eq!(
            claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
            now + 10 * DAY,
            "the ticket in effect is unchanged"
        );
    }

    /// Review Focus 2: ours is found by device id, not taken first.
    #[test]
    fn the_binding_for_this_device_is_picked_from_many() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 10 * DAY);
        let route = dm_route();
        let ticket = |core: &ChatCore| {
            ocn_core::ticket::member_ticket(
                &dm_issuer(),
                route.route_id,
                route.route_salt,
                &core.identity.root.user_id(),
                &core.identity.device.public_key(),
                &ocn_net_peer_id_bytes(&core.identity.device.public_key()),
                0,
                u64::MAX,
                now,
            )
        };
        // The issuer's own binding sits first.
        let tickets = vec![binding_for(&a, ticket(&a)), binding_for(&b, ticket(&b))];
        let env = sealed_renewal(&mut a, tickets);
        assert!(b.receive_envelope(&env).expect("received").is_empty());
        let claims = claims_of(&b.mls.current_route_ticket(GROUP).unwrap());
        assert_eq!(claims.member_device_id, b.identity.device.public_key().to_vec());
        assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
    }

    #[test]
    fn a_renewal_whose_member_user_id_is_not_ours_is_ignored() {
        assert_renewal_ignored("member user id", |claims| claims.member_user_id = vec![0xEE; 32]);
    }

    #[test]
    fn a_renewal_without_the_full_permissions_is_ignored() {
        assert_renewal_ignored("permissions", |claims| {
            claims.permissions = vec!["submit".into(), "sync".into()];
        });
    }

    #[test]
    fn a_tampered_renewal_is_ignored() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 10 * DAY);
        let mut fresh = fresh_ticket(&b, now, |_| {});
        fresh.signature[0] ^= 1;
        let env = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
        assert!(b.receive_envelope(&env).expect("received").is_empty());
        assert_eq!(
            claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
            now + 10 * DAY
        );
    }

    /// Ruling P7: another route is another salt or another issuer — the
    /// route clause refuses it before the salt and issuer clauses could.
    #[test]
    fn a_renewal_for_another_route_is_ignored() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 10 * DAY);
        let other_route = ocn_core::route::derive_route(&GROUP, &ROUTE, &dm_issuer().public_key());
        let ticket = ticket_with(&dm_issuer(), &b.identity, &other_route, |claims| {
            claims.valid_from_ms = now - 60_000;
            claims.expires_at_ms = now + 364 * DAY;
        });
        let env = sealed_renewal(&mut a, vec![binding_for(&b, ticket)]);
        assert!(b.receive_envelope(&env).expect("received").is_empty());
        assert_eq!(
            claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
            now + 10 * DAY
        );
    }

    /// Ruling P7: a ticket signed by another root names that root as its
    /// issuer, so it is refused as "not our issuer" (the only clause a
    /// forged renewal can reach — its route would be another's too).
    #[test]
    fn a_renewal_signed_by_another_root_is_ignored() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 10 * DAY);
        let other = RootIdentity::from_secret([0xEE; 32]);
        let their_route = ocn_core::route::derive_route(&GROUP, &[3u8; 32], &other.public_key());
        let ticket = ticket_with(&other, &b.identity, &their_route, |claims| {
            claims.valid_from_ms = now - 60_000;
            claims.expires_at_ms = now + 364 * DAY;
        });
        let env = sealed_renewal(&mut a, vec![binding_for(&b, ticket)]);
        assert!(b.receive_envelope(&env).expect("received").is_empty());
        assert_eq!(
            claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
            now + 10 * DAY
        );
    }

    /// Review Focus 1: the issuer's clock more than the skew ahead.
    #[test]
    fn a_renewal_dated_in_the_future_is_ignored() {
        let now = now_ms();
        assert_renewal_ignored("dated in the future", |claims| {
            claims.valid_from_ms = now + 4 * 60_000
        });
    }

    #[test]
    fn a_renewal_that_is_not_newer_is_ignored() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 400 * DAY);
        let fresh = fresh_ticket(&b, now, |_| {});
        let env = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
        assert!(b.receive_envelope(&env).expect("received").is_empty());
        assert_eq!(
            claims_of(&b.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
            now + 400 * DAY,
            "the longer-lived ticket stays"
        );
    }

    #[test]
    fn an_expired_renewal_is_ignored() {
        let now = now_ms();
        assert_renewal_ignored("expired", |claims| claims.expires_at_ms = now - 120_000);
    }

    #[test]
    fn a_renewal_from_a_member_is_ignored() {
        // The receiver anchors the route: a "renewal" from the member is
        // not from the issuer of its ticket.
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut a, now + 10 * DAY);
        let fresh = fresh_ticket(&a, now, |_| {});
        let env = sealed_renewal(&mut b, vec![binding_for(&a, fresh)]);
        assert!(a.receive_envelope(&env).expect("received").is_empty());
        assert_eq!(
            claims_of(&a.mls.current_route_ticket(GROUP).unwrap()).expires_at_ms,
            now + 10 * DAY
        );
    }

    #[test]
    fn a_renewal_without_a_cached_ticket_is_ignored() {
        // A group created but never given a ticket: check 1 refuses before
        // anything is written.
        let ia = crate::identity::identity_from_secret([11u8; 32]);
        let mut a = service();
        let sa = OcnSigner::new(&ia.device);
        let credential = OcnSigner::credential(&ia.root.user_id(), &ia.device);
        let route = dm_route();
        a.create_group(&sa, &credential, GROUP, route.route_id, [3u8; 32])
            .expect("create");
        let mut core = ChatCore::new(a, ia);
        let now = now_ms();
        let own_pk = core.identity.device.public_key();
        let ticket = ocn_core::ticket::member_ticket(
            &dm_issuer(),
            route.route_id,
            route.route_salt,
            &core.identity.root.user_id(),
            &own_pk,
            &ocn_net_peer_id_bytes(&own_pk),
            0,
            u64::MAX,
            now,
        );
        let ChatPayload { kind: Some(Kind::TicketRenewal(renewal)) } =
            ChatPayload::ticket_renewal(vec![binding_for(&core, ticket)])
        else {
            panic!("a renewal");
        };
        let events = core
            .on_ticket_renewal(GROUP, dm_issuer().user_id(), &renewal)
            .expect("ignored, not an error");
        assert!(events.is_empty());
        assert!(core.mls.current_route_ticket(GROUP).is_err(), "nothing was installed");
    }

    #[test]
    fn an_expired_conversation_recovers_when_the_renewal_arrives() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now - 120_000);
        assert!(b.ticket_expired(GROUP, b.now()), "expired before");
        let fresh = fresh_ticket(&b, now, |_| {});
        let env = sealed_renewal(&mut a, vec![binding_for(&b, fresh)]);
        let events = b.receive_envelope(&env).expect("received");
        assert!(
            matches!(events.as_slice(), [ChatEvent::ConversationUpdated { group_id }] if *group_id == GROUP),
            "one event tells the shell the conversation is back: {events:?}"
        );
        assert!(!b.ticket_expired(GROUP, b.now()), "sending again");
        assert_eq!(b.send_message(GROUP, b"hi").map(|(_, _, ticket)| claims_of(&ticket).expires_at_ms).unwrap(), now + 364 * DAY);
    }

    #[test]
    fn an_issuer_answers_a_roster_device_once_a_minute() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let request = sealed_renew_request(&mut b);
        let events = a.receive_envelope(&request).expect("received");
        assert!(events.is_empty(), "a reply is silent");
        assert_eq!(a.pending_envelopes.len(), 1, "one reply");
        let reply = a.take_pending_envelopes().remove(0);
        assert!(b.receive_envelope(&reply).expect("received").is_empty());
        let claims = claims_of(&b.mls.current_route_ticket(GROUP).unwrap());
        assert_eq!(claims.member_device_id, b.identity.device.public_key().to_vec());
        // Ruling P12: the reply path stamps with the core's own clock.
        assert_eq!(
            claims.expires_at_ms - claims.valid_from_ms,
            ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS + ocn_core::ticket::MEMBER_TICKET_VALID_FROM_SKEW_MS
        );
        assert_eq!(claims.epoch_max, u64::MAX);
        // Half a minute later: the cooldown holds.
        for core in [&mut a, &mut b] {
            core.advance_clock(30_000);
        }
        a.receive_envelope(&sealed_renew_request(&mut b)).expect("received");
        assert!(a.pending_envelopes.is_empty(), "inside the minute");
        // A minute after the first reply: answered again.
        for core in [&mut a, &mut b] {
            core.advance_clock(30_000);
        }
        a.receive_envelope(&sealed_renew_request(&mut b)).expect("received");
        assert_eq!(a.pending_envelopes.len(), 1);
    }

    /// Ruling P8: reached by a direct call — a device outside the roster
    /// cannot produce an MLS-authenticated ciphertext.
    #[test]
    fn a_device_outside_the_roster_gets_no_reply() {
        let (mut a, _b, _ua, _ub) = established_pair();
        a.on_ticket_renew_request(GROUP, [0xEE; 32]).expect("ignored, not an error");
        assert!(a.pending_envelopes.is_empty());
        assert!(a.renew_replied.is_empty(), "the cooldown slot is not spent");
    }

    #[test]
    fn a_request_to_a_member_is_ignored() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let request = sealed_renew_request(&mut a);
        assert!(b.receive_envelope(&request).expect("received").is_empty());
        assert!(b.pending_envelopes.is_empty(), "a member issues nothing");
    }

    /// A Chat sealed by `core`'s device for GROUP, for the receive side.
    fn sealed_chat_from(core: &mut ChatCore) -> MessageEnvelope {
        seal_from(core, &ChatPayload::chat(b"hi").encode())
    }

    /// Spec §5.3: a Chat from the issuer asks at once — the wire order is
    /// ack, profile request, ticket request — at most once per 5 minutes.
    #[test]
    fn a_chat_from_the_issuer_triggers_an_immediate_request_once_every_five_minutes() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut b, now + 10 * DAY);
        assert_eq!(b.receive_envelope(&sealed_chat_from(&mut a)).expect("lands").len(), 1, "MessageNew");
        let first = b.take_pending_envelopes();
        assert_eq!(first.len(), 3, "ack, profile request, ticket request");
        for env in &first {
            a.receive_envelope(env).expect("a handles it");
        }
        assert_eq!(a.pending_envelopes.len(), 1, "only the ticket request gets an answer");
        a.take_pending_envelopes();
        // Stamped with the core's own clock a moment after `now`.
        let stamped = *b.renew_requested.get(&GROUP).expect("recorded as asked");
        assert!(stamped >= now && stamped - now < 60_000, "stamped {stamped}, chat at {now}");
        assert_eq!(b.receive_envelope(&sealed_chat_from(&mut a)).expect("lands").len(), 1);
        assert_eq!(b.take_pending_envelopes().len(), 1, "inside five minutes: ack only");
        for core in [&mut a, &mut b] {
            core.advance_clock(RENEW_REQUEST_ON_CHAT_INTERVAL_MS);
        }
        b.receive_envelope(&sealed_chat_from(&mut a)).expect("lands");
        let third = b.take_pending_envelopes();
        assert_eq!(third.len(), 2, "ack and ticket request again");
        for env in &third {
            a.receive_envelope(env).expect("a handles it");
        }
        assert_eq!(a.pending_envelopes.len(), 1, "answered again");
    }

    #[test]
    fn a_chat_from_a_member_triggers_no_request() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut a, now + 10 * DAY);
        let chat = seal_from(&mut b, &ChatPayload::chat(b"hi").encode());
        a.receive_envelope(&chat).expect("lands");
        assert_eq!(a.pending_envelopes.len(), 2, "ack and profile request, nothing more");
        assert!(!a.renew_requested.contains_key(&GROUP));
    }

    /// Review Focus 3: the Chat lands; nothing can be sealed.
    #[test]
    fn an_expired_member_asks_for_nothing_on_a_chat_from_the_issuer() {
        let (mut a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() - 120_000);
        let chat = seal_from(&mut a, &ChatPayload::chat(b"hi").encode());
        let events = b.receive_envelope(&chat).expect("the Chat lands");
        assert_eq!(events.len(), 1, "MessageNew");
        assert!(b.pending_envelopes.is_empty(), "no ack, no profile request, no ticket request");
        assert!(b.renew_requested.is_empty(), "nothing is recorded as asked");
        assert!(b.ticket_expired(GROUP, b.now()));
    }

    // ---- Expiry on the wire (V1.1-C spec §7) ----

    #[tokio::test]
    async fn subscribing_with_an_expired_member_ticket_is_ticket_expired_before_any_network() {
        let (_a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() - 120_000);
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let (mut service, _mnemonic) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &db,
        )
        .await
        .unwrap();
        service.core = b;
        let relays = vec![RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [0u8; 32], lan: false }];
        let err = service.subscribe_push(GROUP, &relays).await.expect_err("refused");
        assert!(matches!(err, ChatError::TicketExpired), "{err:?}");
    }

    /// The batch pass the pump's `subscribe_all_routes` runs (unlock
    /// latency, 2026-12-05): one result per group, in the order asked,
    /// each judged on its own — a group whose ticket is gone fails alone.
    #[tokio::test]
    async fn the_batch_subscribe_answers_per_group_in_the_order_asked() {
        let (_a, mut b, _ua, _ub) = established_pair();
        arm(&mut b, now_ms() - 120_000);
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("store.db");
        let (mut service, _mnemonic) = ChatService::open(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &db,
        )
        .await
        .unwrap();
        service.core = b;
        let relays = vec![RelayInfo { peer_id: libp2p::PeerId::random(), public_key: [0u8; 32], lan: false }];
        let unknown = [5u8; 32];
        let results = service.subscribe_push_many(&[GROUP, unknown, GROUP], &relays).await;
        let order: Vec<[u8; 32]> = results.iter().map(|(group_id, _)| *group_id).collect();
        assert_eq!(order, vec![GROUP, unknown, GROUP]);
        assert!(results.iter().all(|(_, result)| result.is_err()), "no relay was asked");
        assert!(matches!(results[0].1, Err(ChatError::TicketExpired)));
        assert!(matches!(results[2].1, Err(ChatError::TicketExpired)));

        // Nothing to ask, nothing refused: an empty relay list is a pass.
        assert!(service.subscribe_push_many(&[], &relays).await.is_empty());
    }

    // ---- The 72-hour invite and the resend tiers (V1.1-C spec §9) ----

    fn pending_row(group_id: u8, created_at_ms: u64) -> ChatPendingInviteRow {
        ChatPendingInviteRow {
            group_id: [group_id; 32],
            invite_route_id: [9u8; 32],
            peer_user_id: [1u8; 32],
            mls_payload: vec![7u8; 10],
            invite_ticket: Vec::new(),
            created_at_ms,
            sender_card: Vec::new(),
        }
    }

    fn seed_pending(core: &ChatCore, group_id: u8, created_at_ms: u64) {
        core.store()
            .chat_upsert_pending_invite(&pending_row(group_id, created_at_ms))
            .expect("row");
    }

    /// The first byte of each due invite's group id, in list order.
    fn due(core: &mut ChatCore, now: u64) -> Vec<u8> {
        core.invites_due_for_resend(now)
            .expect("list")
            .into_iter()
            .map(|r| r.group_id[0])
            .collect()
    }

    #[test]
    fn resend_intervals_have_three_tiers() {
        assert_eq!(invite_resend_interval(0).as_secs(), 60);
        assert_eq!(invite_resend_interval(599_999).as_secs(), 60);
        assert_eq!(invite_resend_interval(600_000).as_secs(), 900);
        assert_eq!(invite_resend_interval(7_199_999).as_secs(), 900);
        assert_eq!(invite_resend_interval(7_200_000).as_secs(), 7200);
        assert_eq!(invite_resend_interval(u64::MAX - 1).as_secs(), 7200);
    }

    /// Ruling P4: due at `anchor + interval(age at the anchor)`, the
    /// anchor being the last resend or the creation.
    #[test]
    fn an_invite_is_resent_per_tier_and_an_expired_one_never() {
        let mut core = fresh_core(41);
        let created = 10_000_000_000_000;
        seed_pending(&core, 1, created);
        seed_pending(&core, 2, created - INVITE_TTL_MS); // expired on arrival
        assert_eq!(due(&mut core, created + 30_000), Vec::<u8>::new(), "30 s old: not yet");
        assert_eq!(due(&mut core, created + 59_999), Vec::<u8>::new());
        assert_eq!(due(&mut core, created + 60_000), vec![1], "a minute old: first resend");
        assert_eq!(core.invite_last_resend.get(&[1u8; 32]), Some(&(created + 60_000)), "stamped when selected");
        assert_eq!(due(&mut core, created + 119_999), Vec::<u8>::new(), "the minute after a resend: not yet");
        assert_eq!(due(&mut core, created + 120_000), vec![1], "inside the first ten minutes: every minute");
        // The last resend was at ten minutes (age at the anchor 10 min):
        // the quarter-hour tier.
        core.invite_last_resend.insert([1u8; 32], created + 600_000);
        assert_eq!(due(&mut core, created + 1_499_999), Vec::<u8>::new());
        assert_eq!(due(&mut core, created + 1_500_000), vec![1]);
        // The last resend was at two hours ten minutes: the two-hour tier.
        core.invite_last_resend.insert([1u8; 32], created + 7_800_000);
        assert_eq!(due(&mut core, created + 14_999_999), Vec::<u8>::new());
        assert_eq!(due(&mut core, created + 15_000_000), vec![1]);
        // An expired invite is never due — and the manual list skips it too.
        assert!(!core.invite_last_resend.contains_key(&[2u8; 32]));
        let manual: Vec<u8> = pending_invites_due_for_resend(&core, created + 15_000_000)
            .unwrap()
            .into_iter()
            .map(|r| r.group_id[0])
            .collect();
        assert_eq!(manual, vec![1], "the manual path lists only invites inside the TTL");
    }

    #[test]
    fn an_invite_over_a_minute_old_is_resent_right_after_a_restart() {
        // A fresh core has no stamps: the anchor is the creation.
        let mut core = fresh_core(42);
        let now = now_ms();
        seed_pending(&core, 3, now - 30_000);
        seed_pending(&core, 4, now - 30 * 60_000);
        assert_eq!(due(&mut core, now), vec![4], "half an hour old: overdue at once; 30 s old: not yet");
    }

    /// Review Focus 5 (spec §12): a pending invite created before the
    /// upgrade, between ten minutes and three days old, is pending again.
    #[test]
    fn an_invite_between_ten_minutes_and_three_days_is_pending_again() {
        let core = fresh_core(43);
        let now = now_ms();
        seed_pending(&core, 5, now - 30 * 60_000);
        seed_pending(&core, 6, now - 71 * 3_600_000);
        seed_pending(&core, 7, now - 72 * 3_600_000);
        let listed: Vec<u8> = pending_invites_due_for_resend(&core, now)
            .unwrap()
            .into_iter()
            .map(|r| r.group_id[0])
            .collect();
        assert_eq!(listed, vec![6, 5], "inside three days: pending (oldest first); at three days: expired");
    }

    #[test]
    fn invites_last_three_days() {
        assert_eq!(INVITE_TTL_MS, 72 * 3_600_000);
        assert_eq!(WELCOME_TTL_SECONDS, 259_200);
    }

    // ---- Final review pins ----

    /// The dm_pair tickets used to expire on a fixed 2027 date; the send
    /// gate reads that expiry against the wall clock, so the suite would
    /// have turned red on that date. The fixture now lives a year from now.
    #[test]
    fn fixture_tickets_stay_valid_whatever_the_wall_clock_says() {
        let (a, b, _ua, _ub) = established_pair();
        let route = dm_route();
        for core in [&a, &b] {
            let ticket = core.mls.current_route_ticket(GROUP).expect("a cached ticket");
            let far = now_ms() + 364 * DAY;
            verify_ticket(&ticket, far, &route.route_id, 0).expect("valid a year out");
            assert!(!core.ticket_expired(GROUP, far));
            assert!(!core.ticket_expired(GROUP, NOW + 10 * DAY));
        }
    }

    /// Final review: the tick re-minted the issuer's own ticket before the
    /// push, so a push that failed once left a fresh own ticket and no mark
    /// — the roster was never told that cycle. Renewing itself now marks
    /// the roster as not told, and only a queued push spends the mark.
    #[test]
    fn an_issuer_that_renews_itself_keeps_the_roster_marked_until_a_push_goes_out() {
        let (mut a, _b, _ua, _ub) = established_pair();
        let now = now_ms();
        arm(&mut a, now + 30 * DAY);
        let route = dm_route();
        a.renew_own_ticket(GROUP, route.route_id, route.route_salt, now)
            .expect("self-renew");
        assert!(a.self_minted_expired.contains(&GROUP), "the roster is not told yet");
        let claims = claims_of(&a.mls.current_route_ticket(GROUP).unwrap());
        assert_eq!(claims.expires_at_ms, now + ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS);
        // A push a minute ago: the day's throttle alone would refuse.
        a.renew_pushed.insert(GROUP, now - 60_000);
        a.maintain_tickets(now).expect("tick");
        assert_eq!(a.pending_envelopes.len(), 1, "the mark bypasses the throttle");
        assert!(!a.self_minted_expired.contains(&GROUP), "spent by the push");
    }

    #[test]
    fn a_new_card_carries_no_key_package_and_the_legacy_one_still_does() {
        // Spec 2026-11-29 §3: identity_card builds the new format — no
        // KeyPackage, the ticket's lifetime is the tier's.
        let mut a = fresh_core(71);
        let card = a.identity_card(&[], CardValidity::Short).expect("card");
        assert!(card.initial_key_package.is_empty());
        let verified = crate::card::verify_identity_card(&card.encode(), now_ms()).expect("verify");
        assert!(verified.key_package.is_empty());
        assert_eq!(verified.user_id, a.user_id());
        // The legacy card still carries one: the old flow invites with it.
        let legacy = a.legacy_identity_card(&[]).expect("legacy card");
        assert!(!legacy.initial_key_package.is_empty());
    }

    /// b's card the way the desktop shows it (new format, short tier).
    fn new_card(core: &mut ChatCore) -> crate::card::IdentityCard {
        core.identity_card(&[], CardValidity::Short).expect("card")
    }

    /// Two product-default cores (Manual policy); a applies to b.
    /// `(a, b, the request envelope, the clock the application was built at)`.
    /// The wall clock: a card's ticket is minted against it (spec §3).
    #[allow(clippy::type_complexity)]
    fn requested_pair(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore, MessageEnvelope, u64) {
        let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([seed_a; 32]));
        let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([seed_b; 32]));
        let card = new_card(&mut b);
        let now = now_ms();
        let (applied, request, _targets) =
            a.add_contact_from_qr(&card.encode(), now, GROUP, [3u8; 32]).expect("apply");
        assert!(matches!(applied, AppliedContact::Requested { .. }), "a new card applies");
        (a, b, request, now)
    }

    #[test]
    fn scanning_a_new_card_sends_a_contact_request_and_keeps_no_conversation_row() {
        let (a, b, request, now) = requested_pair(81, 82);
        // No group, no conversation, no pending invite on a's side.
        assert!(a.store().chat_list_conversations().unwrap().is_empty());
        assert!(a.store().chat_list_pending_invites().unwrap().is_empty());
        assert!(a.mls.epoch(GROUP).is_err(), "MLS made no group for an application");
        // One outgoing application, holding the KeyPackage for the answer.
        let rows = a.store().chat_list_contact_requests().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].target_user_id, b.user_id());
        assert_eq!(rows[0].target_device_pk, b.identity.device.public_key());
        assert!(!rows[0].key_package.is_empty());
        assert_eq!(rows[0].created_at_ms, now);
        // The envelope is a ContactRequest on b's invite route, signed by a,
        // carrying a's new-format card and the very KeyPackage we stored.
        let body = verify_envelope(&request, &a.identity.device.public_key()).expect("signed by a");
        assert_eq!(body.message_type, MessageType::ContactRequest as i32);
        assert_eq!(body.route_id, b.identity.invite_route_id.to_vec());
        assert_eq!(body.sender_device_id, a.identity.device.public_key().to_vec());
        assert_eq!(body.ttl_seconds, WELCOME_TTL_SECONDS);
        assert!(body.mls_payload.len() + body.sender_card.len() <= CONTACT_REQUEST_MAX_BYTES);
        let parsed = ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap();
        assert_eq!(parsed.key_package, rows[0].key_package);
        let sender_card = verify_identity_card(&body.sender_card, now).unwrap();
        assert_eq!(sender_card.user_id, a.user_id());
        assert!(sender_card.key_package.is_empty(), "a's card on the request is new-format too");
    }

    #[test]
    fn the_same_new_card_twice_while_pending_is_request_already_pending() {
        let (mut a, mut b, _r, _now) = requested_pair(83, 84);
        let card = new_card(&mut b);
        let again = a.add_contact_from_qr(&card.encode(), now_ms() + 60_000, GROUP_B, [5u8; 32]);
        assert!(matches!(again, Err(ChatError::RequestAlreadyPending { target_user_id }) if target_user_id == b.user_id()));
        assert_eq!(a.store().chat_list_contact_requests().unwrap().len(), 1, "one pending application per person");
    }

    #[test]
    fn a_pending_old_invite_to_the_same_person_still_answers_invite_already_pending() {
        // The gate runs before the format split: an unexpired old-flow
        // invite to b is still "already waiting".
        let (mut a, _b, (card, _welcome)) = unanswered_invite(85, 86);
        assert!(!card.initial_key_package.is_empty(), "the fixture card is old-format");
        let mut b = fresh_core(86);
        let new = new_card(&mut b);
        let applied = a.add_contact_from_qr(&new.encode(), now_ms(), GROUP_B, [5u8; 32]);
        assert!(matches!(applied, Err(ChatError::InviteAlreadyPending { group_id }) if group_id == GROUP));
    }

    #[test]
    fn cannot_add_self_applies_to_new_cards() {
        let mut a = fresh_core(87);
        let card = new_card(&mut a);
        assert!(matches!(
            a.add_contact_from_qr(&card.encode(), now_ms(), GROUP, [3u8; 32]),
            Err(ChatError::CannotAddSelf)
        ));
    }

    #[test]
    fn an_old_card_still_invites_and_carries_a_new_format_sender_card() {
        // Review Focus #4: the old flow is untouched, and the Welcome
        // carries our new-format card (no KeyPackage generated for it).
        let mut a = fresh_core(88);
        let mut b = fresh_core(89);
        let card = b.legacy_identity_card(&[]).expect("legacy card");
        let (applied, welcome, _t) =
            a.add_contact_from_qr(&card.encode(), now_ms(), GROUP, [3u8; 32]).expect("old card invites");
        assert!(matches!(applied, AppliedContact::Invited { group_id } if group_id == GROUP));
        assert_eq!(
            a.store().chat_used_card_group(Sha256::digest(&card.initial_key_package).into()).unwrap(),
            Some(GROUP)
        );
        let body = verify_envelope(&welcome, &a.identity.device.public_key()).unwrap();
        assert_eq!(body.message_type, MessageType::MlsWelcome as i32);
        let on_welcome = verify_identity_card(&body.sender_card, now_ms()).unwrap();
        assert!(on_welcome.key_package.is_empty(), "the sender card is new-format");
        assert_eq!(on_welcome.user_id, a.user_id());
        let events = b.receive_envelope(&welcome).expect("b joins");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { group_id } if *group_id == GROUP)));
    }

    #[test]
    fn an_expired_new_card_is_card_expired_and_writes_nothing() {
        let (mut a, mut b, _r, _now) = requested_pair(90, 91);
        a.advance_clock(8 * 86_400_000);
        let card = new_card(&mut b);
        let applied = a.add_contact_from_qr(&card.encode(), a.now(), GROUP_B, [5u8; 32]);
        assert!(matches!(applied, Err(ChatError::CardExpired)));
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 1, "only the first application stands");
    }

    /// A ContactRequest body the way `apply_contact_from_card` builds it:
    /// `from`'s fresh KeyPackage and new-format card, on `to`'s invite
    /// route. Hand-built so the validation drops below can corrupt one
    /// field at a time. The card is the long tier: the silence test moves
    /// `to`'s clock a week, and a short card minted now would be dead by
    /// then (the request fixture's card is short and never moves clocks).
    fn application_body(from: &mut ChatCore, to: &ChatCore) -> MessageEnvelopeBody {
        let signer = OcnSigner::new(&from.identity.device);
        let credential = OcnSigner::credential(&from.identity.root.user_id(), &from.identity.device);
        let prepared = from.mls.prepare_key_package(&signer, &credential).expect("prepare");
        let key_package = prepared.key_package.tls_serialize_detached().expect("kp tls");
        let now = now_ms();
        let sender_card = crate::card::build_identity_card(&from.identity, &[], &[], "", CardValidity::Long.ms());
        MessageEnvelopeBody {
            version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
            route_id: to.identity.invite_route_id.to_vec(),
            sender_peer_id: crate::identity::peer_id_bytes(&from.identity.device.public_key()),
            sender_device_id: from.identity.device.public_key().to_vec(),
            epoch: 0,
            message_type: MessageType::ContactRequest as i32,
            created_at_ms: now,
            ttl_seconds: WELCOME_TTL_SECONDS,
            mls_payload: ContactRequestBody { key_package, greeting: String::new() }.encode_to_vec(),
            sender_card: sender_card.encode(),
        }
    }

    /// `body` sealed by `from`, riding `to`'s card ticket (long tier: the
    /// silence test moves `to`'s clock a week).
    fn request_envelope(from: &ChatCore, to: &ChatCore, body: &MessageEnvelopeBody) -> MessageEnvelope {
        let card = crate::card::build_identity_card(&to.identity, &[], &[], "", CardValidity::Long.ms());
        let verified = verify_identity_card(&card.encode(), now_ms()).expect("to's card");
        build_envelope(&from.identity.device, body, verified.invite_ticket)
    }

    /// `body` with an unknown protobuf field appended (prost skips it), so
    /// `mls_payload + sender_card` is exactly `total` bytes.
    fn padded_to_total(mut body: MessageEnvelopeBody, total: usize) -> MessageEnvelopeBody {
        let overhead = 4; // field tag (2) + two-byte length varint (2)
        let n = total - body.sender_card.len() - body.mls_payload.len() - overhead;
        let mut tail = vec![0xBA, 0x06, (n as u8 & 0x7F) | 0x80, (n >> 7) as u8];
        tail.extend(std::iter::repeat(0u8).take(n));
        body.mls_payload.extend(tail);
        assert_eq!(body.mls_payload.len() + body.sender_card.len(), total);
        body
    }

    #[test]
    fn an_application_lands_in_new_friends_with_its_key_package() {
        let (a, mut b, request, _) = requested_pair(101, 102);
        let sender = a.identity.device.public_key();
        let events = b.receive_envelope(&request).expect("stored");
        assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { sender_device_pk }] if *sender_device_pk == sender));
        let rows = b.list_invite_requests().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, CHAT_REQUEST_KIND_CONTACT);
        assert_eq!(rows[0].inviter_user_id, a.user_id());
        assert_eq!(rows[0].status, CHAT_INVITE_PENDING);
        assert!(!rows[0].key_package.is_empty(), "kept for the Welcome on accept");
        // Nothing joined, nothing created: the group is the holder's call.
        assert!(b.store().chat_get_conversation(GROUP).unwrap().is_none());
        assert!(b.store().chat_list_conversations().unwrap().is_empty());
        // A resend of the same payload asks nobody twice.
        let events = b.receive_envelope(&request).expect("stored again");
        assert!(events.is_empty());
        assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 1);
    }

    /// The KeyPackage bytes an application body carries.
    fn key_package_of(body: &MessageEnvelopeBody) -> Vec<u8> {
        ContactRequestBody::decode(body.mls_payload.as_slice()).expect("body").key_package
    }

    /// `requested_pair`, with a greeting on the application.
    #[allow(clippy::type_complexity)]
    fn greeted_pair(seed_a: u8, seed_b: u8, greeting: &str) -> (ChatCore, ChatCore, MessageEnvelope) {
        let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([seed_a; 32]));
        let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([seed_b; 32]));
        let card = new_card(&mut b);
        let (applied, request, _targets) =
            a.add_contact_from_card(&card.encode(), now_ms(), GROUP, [3u8; 32], Some(greeting)).expect("apply");
        assert!(matches!(applied, AppliedContact::Requested { .. }));
        (a, b, request)
    }

    #[test]
    fn an_application_carries_its_greeting_and_the_holder_sees_it() {
        let (a, mut b, request) = greeted_pair(111, 112, "Hi, it's Ada — we met at the meetup");
        // Kept with the outgoing row, and on the wire as field 2.
        assert_eq!(
            a.store().chat_list_contact_requests().unwrap()[0].greeting.as_deref(),
            Some("Hi, it's Ada — we met at the meetup")
        );
        let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
        assert_eq!(
            ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting,
            "Hi, it's Ada — we met at the meetup"
        );
        let sender = a.identity.device.public_key();
        b.receive_envelope(&request).expect("stored");
        let rows = b.list_invite_requests().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].greeting.as_deref(), Some("Hi, it's Ada — we met at the meetup"));
        // A resend of the same payload keeps the words first seen.
        b.receive_envelope(&request).expect("stored again");
        assert_eq!(b.list_invite_requests().unwrap()[0].greeting, rows[0].greeting);
        // Without one, nothing is sent and nothing is shown.
        let (a, mut b, request, _) = requested_pair(113, 114);
        assert_eq!(a.store().chat_list_contact_requests().unwrap()[0].greeting, None);
        let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
        assert_eq!(ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting, "");
        b.receive_envelope(&request).expect("stored");
        assert_eq!(b.list_invite_requests().unwrap()[0].greeting, None);
    }

    #[test]
    fn a_greeting_is_trimmed_and_control_characters_do_not_travel() {
        let (a, _b, request) = greeted_pair(115, 116, "  hi \u{7}there\u{1F}\n second line  ");
        let expected = Some("hi  there \n second line");
        assert_eq!(a.store().chat_list_contact_requests().unwrap()[0].greeting.as_deref(), expected);
        let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
        assert_eq!(ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting, expected.unwrap());
        // Only whitespace is no greeting.
        let (a, _b, request) = greeted_pair(117, 118, " \n\t ");
        assert_eq!(a.store().chat_list_contact_requests().unwrap()[0].greeting, None);
        let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
        assert_eq!(ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting, "");
    }

    #[test]
    fn a_greeting_over_the_cap_is_refused_before_any_row() {
        let mut a = fresh_core(119);
        let mut b = fresh_core(120);
        let card = new_card(&mut b);
        let long: String = "\u{4E2D}".repeat(107); // 321 bytes of one script
        assert_eq!(long.len(), GREETING_MAX_BYTES + 1);
        let err = a
            .add_contact_from_card(&card.encode(), now_ms(), GROUP, [3u8; 32], Some(&long))
            .expect_err("over the cap");
        assert!(matches!(err, ChatError::GreetingTooLong), "{err:?}");
        assert!(a.store().chat_list_contact_requests().unwrap().is_empty());
        assert!(a.store().chat_list_conversations().unwrap().is_empty());
        // The cap itself passes: 80 characters of any width fit.
        let fits: String = "\u{1F600}".repeat(80);
        assert_eq!(fits.len(), GREETING_MAX_BYTES);
        a.add_contact_from_card(&card.encode(), now_ms(), GROUP, [3u8; 32], Some(&fits))
            .expect("at the cap");
        assert_eq!(a.store().chat_list_contact_requests().unwrap()[0].greeting.as_deref(), Some(fits.as_str()));
    }

    #[test]
    fn a_resend_of_the_application_carries_the_greeting() {
        let (mut a, _b, _request) = greeted_pair(121, 122, "still me");
        let row = a.store().chat_list_contact_requests().unwrap().remove(0);
        let rebuilt = a.rebuild_contact_request_envelope(&row, now_ms()).expect("rebuild");
        let body = verify_envelope(&rebuilt, &a.identity.device.public_key()).unwrap();
        assert_eq!(ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap().greeting, "still me");
    }

    #[test]
    fn a_greeting_from_the_wire_is_bounded_and_malformed_bytes_drop_the_request() {
        // Over the cap from a peer that does not respect it: kept, cut at
        // the cap on a character boundary, control characters replaced.
        let mut a = fresh_core(123);
        let mut b = fresh_core(124);
        let mut body = application_body(&mut a, &b);
        let long = format!("{}\u{1F}!", "\u{4E2D}".repeat(107));
        body.mls_payload = ContactRequestBody { key_package: key_package_of(&body), greeting: long }.encode_to_vec();
        b.receive_envelope(&request_envelope(&a, &b, &body)).expect("stored");
        let greeting = b.list_invite_requests().unwrap().remove(0).greeting.expect("kept");
        // 106 of the 107 characters fit; what came after the cut is gone,
        // and so is the space the control character became.
        assert_eq!(greeting, "\u{4E2D}".repeat(106));
        assert!(greeting.len() <= GREETING_MAX_BYTES);

        // Not UTF-8: the body does not parse, so the request is dropped
        // like any other malformed one, and nothing is written.
        let sender = a.identity.device.public_key();
        b.decline_invite(sender).unwrap();
        b.delete_invite_request(sender).unwrap();
        let mut body = application_body(&mut a, &b);
        let mut payload = body.mls_payload.clone();
        payload.extend_from_slice(&[0x12, 0x02, 0xFF, 0xFE]); // field 2, two invalid bytes
        body.mls_payload = payload;
        assert!(b.receive_envelope(&request_envelope(&a, &b, &body)).unwrap().is_empty());
        assert!(b.list_invite_requests().unwrap().is_empty(), "the malformed one wrote no row");
    }

    #[test]
    fn a_request_at_the_size_limit_lands_and_one_byte_more_is_dropped() {
        // Review Focus #1: the limit is inclusive.
        let (a, mut b, request, _) = requested_pair(103, 104);
        let body = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
        let at_limit = request_envelope(&a, &b, &padded_to_total(body.clone(), CONTACT_REQUEST_MAX_BYTES));
        assert!(matches!(
            b.receive_envelope(&at_limit).unwrap().as_slice(),
            [ChatEvent::InviteReceived { .. }]
        ));
        let over = request_envelope(&a, &b, &padded_to_total(body, CONTACT_REQUEST_MAX_BYTES + 1));
        assert!(b.receive_envelope(&over).unwrap().is_empty());
        assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 1);
        assert_eq!(b.list_invite_requests().unwrap().len(), 1, "the oversized one wrote no row");
    }

    #[test]
    fn a_request_failing_any_check_is_dropped_without_a_row() {
        let mut a = fresh_core(105);
        let mut b = fresh_core(106);
        let mut mallory = fresh_core(107);
        let body = application_body(&mut a, &b);
        let good = request_envelope(&a, &b, &body);
        assert!(matches!(b.receive_envelope(&good).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]),
            "the fixture itself must land");
        b.decline_invite(a.identity.device.public_key()).unwrap();
        b.delete_invite_request(a.identity.device.public_key()).unwrap();
        assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 0);

        // 1. Not signed by the device it names.
        let forged = request_envelope(&mallory, &b, &body);
        // 2. Past the size limit (handled by the test above; here a 9 KB blob).
        let mut huge = body.clone();
        huge.mls_payload = vec![0u8; 9_000];
        let huge = request_envelope(&a, &b, &huge);
        // 3. Not a ContactRequestBody.
        let mut bad_proto = body.clone();
        bad_proto.mls_payload = vec![0xFF; 10];
        let bad_proto = request_envelope(&a, &b, &bad_proto);
        // 4. The sender card does not verify.
        let mut bad_card = body.clone();
        bad_card.sender_card[3] ^= 0xFF;
        let bad_card = request_envelope(&a, &b, &bad_card);
        // 5. A valid card that names another device (Review Focus #2).
        let mut other_device = body.clone();
        other_device.sender_card = new_card(&mut mallory).encode();
        let other_device = request_envelope(&a, &b, &other_device);
        // 6. A KeyPackage that does not parse.
        let mut bad_kp = body.clone();
        let mut parsed = ContactRequestBody::decode(body.mls_payload.as_slice()).unwrap();
        parsed.key_package = vec![9u8; 200];
        bad_kp.mls_payload = parsed.encode_to_vec();
        let bad_kp = request_envelope(&a, &b, &bad_kp);
        // 7. A KeyPackage bound to another identity.
        let signer = OcnSigner::new(&mallory.identity.device);
        let credential = OcnSigner::credential(&mallory.identity.root.user_id(), &mallory.identity.device);
        let foreign = mallory.mls.prepare_key_package(&signer, &credential).expect("prepare");
        let mut foreign_kp = body.clone();
        parsed.key_package = foreign.key_package.tls_serialize_detached().unwrap();
        foreign_kp.mls_payload = parsed.encode_to_vec();
        let foreign_kp = request_envelope(&a, &b, &foreign_kp);

        for (what, envelope) in [
            ("forged signature", forged), ("too large", huge), ("bad proto", bad_proto),
            ("bad card", bad_card), ("card names another device", other_device),
            ("bad key package", bad_kp), ("foreign key package", foreign_kp),
        ] {
            assert!(b.receive_envelope(&envelope).unwrap().is_empty(), "{what}");
            assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 0, "{what}");
            assert!(b.list_invite_requests().unwrap().is_empty(), "{what}: no row in any status");
        }
    }

    #[test]
    fn a_request_whose_card_expired_is_dropped() {
        // Review Focus #5: a short card shown eight days later.
        let (_a, mut b, request, _) = requested_pair(108, 109);
        b.advance_clock(8 * 86_400_000);
        assert!(b.receive_envelope(&request).unwrap().is_empty());
        assert_eq!(b.store().chat_count_pending_invite_requests().unwrap(), 0);
        assert!(b.list_invite_requests().unwrap().is_empty(), "an expired card writes no row");
    }

    #[test]
    fn an_application_from_someone_we_already_chat_with_lands_in_new_friends() {
        // ★3 withdrawn (user review 2026-11-30): an existing chat is no
        // reason to drop an application — it asks like a stranger's.
        let (mut a, mut b, ua, ub) = established_pair();
        assert_eq!(ua, a.user_id());
        assert_eq!(ub, b.user_id());
        let body = application_body(&mut a, &b);
        let request = request_envelope(&a, &b, &body);
        let events = b.receive_envelope(&request).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { .. }]));
        assert_eq!(b.list_invite_requests().unwrap().len(), 1);
    }

    #[test]
    fn a_declined_application_is_silently_dropped_for_seven_days_and_lands_again_after() {
        let (mut a, mut b, request, _) = requested_pair(110, 111);
        let sender = a.identity.device.public_key();
        assert!(matches!(b.receive_envelope(&request).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]));
        let before_decline = b.now();
        b.decline_invite(sender).unwrap();
        let declined = b.list_invite_requests().unwrap().remove(0);
        assert_eq!(declined.status, CHAT_INVITE_DECLINED);
        assert!(declined.key_package.is_empty(), "nothing is sealed to it from a decided row");
        // Bounded, not exact: the stamp and the assertion read the wall
        // clock at two different instants.
        assert!(
            declined.decided_at_ms >= before_decline && declined.decided_at_ms <= b.now(),
            "the decision is stamped when it happens",
        );
        // Inside the week: neither a resend nor a brand-new application asks.
        b.advance_clock(6 * 86_400_000 + 23 * 3_600_000);
        assert!(b.receive_envelope(&request).unwrap().is_empty());
        let fresh = application_body(&mut a, &b);
        let fresh = request_envelope(&a, &b, &fresh);
        assert!(b.receive_envelope(&fresh).unwrap().is_empty());
        assert_eq!(b.list_invite_requests().unwrap().len(), 1, "the declined row stays, for the list");
        // A week after the decline a new application is news again.
        b.advance_clock(2 * 3_600_000);
        let fresh = application_body(&mut a, &b);
        let fresh = request_envelope(&a, &b, &fresh);
        let before_land = b.now();
        assert!(matches!(b.receive_envelope(&fresh).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]));
        let landed = b.list_invite_requests().unwrap().remove(0);
        assert_eq!(landed.status, CHAT_INVITE_PENDING);
        assert!(landed.created_at_ms >= before_land && landed.created_at_ms <= b.now(),
            "the fresh application is dated when it lands");
    }

    #[test]
    fn deleting_the_declined_request_lifts_the_silence() {
        let (a, mut b, request, _) = requested_pair(112, 113);
        let sender = a.identity.device.public_key();
        b.receive_envelope(&request).unwrap();
        b.decline_invite(sender).unwrap();
        b.delete_invite_request(sender).unwrap();
        assert!(matches!(b.receive_envelope(&request).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]),
            "with the row gone the same payload is news again");
    }

    /// a applied to b and b holds the request. `(a, b, a's device key)`.
    fn landed_application(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore, [u8; 32]) {
        let (a, mut b, request, _) = requested_pair(seed_a, seed_b);
        let sender = a.identity.device.public_key();
        assert!(matches!(b.receive_envelope(&request).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]));
        (a, b, sender)
    }

    #[test]
    fn accepting_an_application_creates_the_group_and_queues_a_welcome_to_the_applicants_route() {
        let (a, mut b, sender) = landed_application(121, 122);
        let applicant_kp = b.store().chat_get_invite_request(sender).unwrap().unwrap().key_package.clone();
        let group = match b.accept_invite(sender).unwrap().as_slice() {
            [ChatEvent::ContactInvited { group_id, peer_user_id }] => {
                assert_eq!(*peer_user_id, a.user_id());
                *group_id
            }
            other => panic!("{other:?}"),
        };
        assert_ne!(group, [0u8; 32]);
        // b's side: the pending DM, the request marked accepted, and no
        // used-card record — the KeyPackage came on an application, not a card.
        let pending = b.store().chat_list_pending_invites().unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].group_id, group);
        assert_eq!(pending[0].peer_user_id, a.user_id());
        assert!(b.store().chat_get_conversation(group).unwrap().unwrap().pending_peer);
        assert_eq!(b.store().chat_get_invite_request(sender).unwrap().unwrap().status, CHAT_INVITE_ACCEPTED);
        assert!(b.store().chat_used_card_group(Sha256::digest(&applicant_kp).into()).unwrap().is_none());
        // The Welcome rides a's invite route and carries b's new-format card.
        let queued = b.take_pending_envelopes();
        assert_eq!(queued.len(), 1);
        let body = verify_envelope(&queued[0], &b.identity.device.public_key()).unwrap();
        assert_eq!(body.message_type, MessageType::MlsWelcome as i32);
        assert_eq!(body.route_id, a.identity.invite_route_id.to_vec());
        assert!(verify_identity_card(&body.sender_card, now_ms()).unwrap().key_package.is_empty());
        // A second accept of the same request is not pending any more.
        assert!(matches!(b.accept_invite(sender), Err(ChatError::NotPendingInvite)));
    }

    #[test]
    fn accepting_first_cancels_our_own_application_to_them() {
        // D6: both applied. Whoever accepts first withdraws their own.
        let (mut a, mut b, request, _) = requested_pair(123, 124);
        let sender = a.identity.device.public_key();
        let a_card = new_card(&mut a);
        let (applied, _env, _t) =
            b.add_contact_from_qr(&a_card.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b applies too");
        assert!(matches!(applied, AppliedContact::Requested { .. }));
        b.receive_envelope(&request).unwrap();
        assert_eq!(b.store().chat_contact_request_count().unwrap(), 1);
        b.accept_invite(sender).unwrap();
        // b's application row goes; a's still waits. b's KeyPackage stays
        // in the pool on purpose: a's answering Welcome is sealed to it,
        // and the §7.6 tie-break (Task 9) needs it to open.
        assert_eq!(b.store().chat_contact_request_count().unwrap(), 0);
        assert_eq!(b.store().mls_list_key_package_secrets().unwrap().len(), 1, "kept for a's answering Welcome");
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 1);
    }

    #[test]
    fn accepting_it_hides_the_old_chats_and_keeps_their_history() {
        // ★3 withdrawn: the application lands; accepting it hides the
        // contact's other chats like a fresh invite does.
        let (mut a, mut b, ua, ub) = established_pair();
        assert_eq!(ua, a.user_id());
        assert_eq!(ub, b.user_id());
        let body = application_body(&mut a, &b);
        let request = request_envelope(&a, &b, &body);
        b.receive_envelope(&request).unwrap();
        let events = b.accept_invite(a.identity.device.public_key()).unwrap();
        let group = match events.as_slice() {
            [ChatEvent::ContactInvited { group_id, .. }] => *group_id,
            other => panic!("{other:?}"),
        };
        assert_ne!(group, GROUP);
        let old = b.store().chat_get_conversation(GROUP).unwrap().expect("the old chat stays, with its history");
        assert!(old.hidden);
        assert!(b.store().chat_get_conversation(group).unwrap().unwrap().pending_peer);
    }

    #[test]
    fn accepting_after_the_card_expired_answers_card_expired_and_keeps_the_row() {
        // Review Focus #5: the card may run out while the request waits.
        let (_a, mut b, sender) = landed_application(125, 126);
        b.advance_clock(8 * DAY);
        assert!(matches!(b.accept_invite(sender), Err(ChatError::CardExpired)));
        let row = b.store().chat_get_invite_request(sender).unwrap().expect("still there");
        assert_eq!(row.status, CHAT_INVITE_PENDING);
        assert!(b.store().chat_list_pending_invites().unwrap().is_empty(), "no group was made");
        assert!(b.take_pending_envelopes().is_empty());
    }

    #[test]
    fn withdrawing_an_application_discards_its_key_package() {
        let (mut a, _b, _r, _now) = requested_pair(127, 128);
        let target = a.store().chat_list_contact_requests().unwrap().remove(0).target_device_pk;
        a.cancel_contact_request(target).expect("withdraw");
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 0);
        assert!(a.store().mls_list_key_package_secrets().unwrap().is_empty());
        assert!(matches!(a.cancel_contact_request(target), Err(ChatError::NotFound)));
    }

    #[test]
    fn a_withdrawal_deletes_its_row_even_when_the_package_is_already_gone() {
        // §7.7: withdraw = the row goes, the discard is best-effort. The
        // applicant's KeyPackage may already be consumed (their Welcome
        // opened it), and then the D6 cancel inside an accept must not
        // fail the whole accept either.
        let (mut a, _b, _r, _now) = requested_pair(129, 130);
        let row = a.store().chat_list_contact_requests().unwrap().remove(0);
        a.mls.discard_key_package(row.key_package_hash).unwrap();
        a.cancel_contact_request(row.target_device_pk).expect("withdraw despite the MLS answer");
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 0);
        assert!(matches!(
            a.cancel_contact_request(row.target_device_pk),
            Err(ChatError::NotFound)
        ));
    }

    /// Both applied to each other and both accepted: each side queued a
    /// Welcome. `(a, b, ua, ub, a's Welcome, b's Welcome)`.
    fn cross_accepted(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore, [u8; 32], [u8; 32], MessageEnvelope, MessageEnvelope) {
        let (mut a, mut b, request_a, _) = requested_pair(seed_a, seed_b);
        let a_card = new_card(&mut a);
        let (_applied, request_b, _t) =
            b.add_contact_from_qr(&a_card.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b applies too");
        b.receive_envelope(&request_a).unwrap();
        a.receive_envelope(&request_b).unwrap();
        b.accept_invite(a.identity.device.public_key()).expect("b accepts");
        let welcome_b = b.take_pending_envelopes().remove(0);
        a.accept_invite(b.identity.device.public_key()).expect("a accepts");
        let welcome_a = a.take_pending_envelopes().remove(0);
        let (ua, ub) = (a.user_id(), b.user_id());
        (a, b, ua, ub, welcome_a, welcome_b)
    }

    #[test]
    fn the_applicants_welcome_joins_and_establishes_both_sides() {
        let (mut a, mut b, sender) = landed_application(131, 132);
        b.accept_invite(sender).unwrap();
        let welcome = b.take_pending_envelopes().remove(0);
        let events = a.receive_envelope(&welcome).expect("joins");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })));
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 0, "the application is answered");
        assert!(a.store().chat_list_pending_invites().unwrap().is_empty());
        // b hears the accept: its pending invite becomes a standing chat.
        let notice = a.take_pending_envelopes();
        assert_eq!(notice.len(), 1, "the invite-accepted notice is queued");
        let events = b.receive_envelope(&notice[0]).unwrap();
        assert!(events.iter().any(|e| matches!(e, ChatEvent::InviteAccepted { .. })));
        assert!(b.store().chat_list_pending_invites().unwrap().is_empty());
    }

    #[test]
    fn the_applicant_joins_after_a_restart() {
        // Review Focus #3: the Welcome is sealed before the restart, opened after.
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("a.db");
        let (mut b, request) = {
            let mut a = ChatCore::new(
                MlsService::open(ClientStore::open(&path).unwrap()).unwrap(),
                crate::identity::identity_from_secret([133u8; 32]),
            );
            let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([134u8; 32]));
            let card = new_card(&mut b);
            let (_applied, request, _t) =
                a.add_contact_from_qr(&card.encode(), now_ms(), GROUP, [3u8; 32]).expect("apply");
            (b, request)
        };
        let mut a = ChatCore::new(
            MlsService::open(ClientStore::open(&path).unwrap()).unwrap(),
            crate::identity::identity_from_secret([133u8; 32]),
        );
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 1, "the application survived");
        b.receive_envelope(&request).unwrap();
        b.accept_invite(a.identity.device.public_key()).unwrap();
        let welcome = b.take_pending_envelopes().remove(0);
        let events = a.receive_envelope(&welcome).expect("joins after the restart");
        assert!(events.iter().any(|e| matches!(e, ChatEvent::ContactJoined { .. })));
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 0);
    }

    /// The conversations a core lists (not hidden).
    fn listed(core: &ChatCore) -> Vec<[u8; 32]> {
        core.store()
            .chat_list_conversations()
            .unwrap()
            .into_iter()
            .filter(|row| !row.hidden)
            .map(|row| row.group_id)
            .collect()
    }

    /// The last step of every cross-invite test (spec §13): the joiner's
    /// accept notice reaches the inviter, whose own pending invite becomes
    /// the standing chat. Both then list that one group and nothing else.
    fn assert_converged(joiner: &mut ChatCore, inviter: &mut ChatCore, group_id: [u8; 32]) {
        let notice = joiner.take_pending_envelopes();
        assert_eq!(notice.len(), 1, "the invite-accepted notice is queued");
        let events = inviter.receive_envelope(&notice[0]).expect("the notice lands");
        assert!(
            events.iter().any(|e| matches!(e, ChatEvent::InviteAccepted { group_id: joined, .. } if *joined == group_id)),
            "{events:?}"
        );
        assert!(inviter.store().chat_list_pending_invites().unwrap().is_empty(), "nothing keeps resending");
        assert_eq!(listed(inviter), vec![group_id], "the inviter lists that group alone");
        assert_eq!(listed(joiner), vec![group_id], "and so does the joiner");
    }

    #[test]
    fn both_accepting_at_once_the_lower_user_id_joins_and_the_higher_drops_the_welcome() {
        for (seed_a, seed_b) in [(140u8, 141u8), (141u8, 140u8)] {
            let (mut a, mut b, ua, ub, welcome_a, welcome_b) = cross_accepted(seed_a, seed_b);
            // The lower user id joins the other's Welcome and drops its own
            // invite; the higher ignores the Welcome it gets — its own
            // stands, and the lower's accept notice flips it later.
            let (low, high, welcome_from_high, welcome_from_low) = if ua < ub {
                (&mut a, &mut b, &welcome_b, &welcome_a)
            } else {
                (&mut b, &mut a, &welcome_a, &welcome_b)
            };
            let events = low.receive_envelope(welcome_from_high).unwrap();
            let group_id = match events.as_slice() {
                [ChatEvent::ContactJoined { group_id }] => *group_id,
                other => panic!("{other:?}"),
            };
            assert!(low.store().chat_list_pending_invites().unwrap().is_empty(), "its own invite is dropped");
            assert!(high.receive_envelope(welcome_from_low).unwrap().is_empty(), "the higher drops the Welcome");
            assert_eq!(high.store().chat_list_pending_invites().unwrap().len(), 1, "the higher's own invite stands");
            // The higher's resends of that Welcome stay silent on the lower
            // side: the dropped payload is remembered as declined.
            let own = high.store().chat_list_pending_invites().unwrap().remove(0);
            let resend = high.rebuild_welcome_envelope(&own, now_ms()).unwrap();
            assert!(low.receive_envelope(&resend).unwrap().is_empty());
            assert_eq!(low.store().chat_count_pending_invite_requests().unwrap(), 0);
            assert_converged(low, high, group_id);
        }
    }

    #[test]
    fn an_old_card_cross_invite_converges_the_same_way() {
        // Two old-format cards scanned back to back: the same tie-break,
        // so the old flow's cross invite converges too (user ruling).
        let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([142u8; 32]));
        let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([143u8; 32]));
        let card_a = a.legacy_identity_card(&[]).unwrap();
        let card_b = b.legacy_identity_card(&[]).unwrap();
        let (_i, welcome_to_a, _t) =
            b.add_contact_from_qr(&card_a.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b invites a");
        let (_i, welcome_to_b, _t) =
            a.add_contact_from_qr(&card_b.encode(), now_ms(), GROUP, [3u8; 32]).expect("a invites b");
        let (low, high, to_low, to_high) = if a.user_id() < b.user_id() {
            (&mut a, &mut b, &welcome_to_a, &welcome_to_b)
        } else {
            (&mut b, &mut a, &welcome_to_b, &welcome_to_a)
        };
        let events = low.receive_envelope(to_low).unwrap();
        let group_id = match events.as_slice() {
            [ChatEvent::ContactJoined { group_id }] => *group_id,
            other => panic!("{other:?}"),
        };
        assert!(low.store().chat_list_pending_invites().unwrap().is_empty());
        assert!(high.receive_envelope(to_high).unwrap().is_empty());
        assert_eq!(high.store().chat_list_pending_invites().unwrap().len(), 1);
        assert_converged(low, high, group_id);
    }

    #[test]
    fn a_welcome_from_a_stranger_with_no_pending_row_still_lands_as_a_request() {
        // §7.6 step 2 reaches only a device we invited ourselves: with no
        // pending row to them and no application of ours, a Welcome is a
        // request, whatever the format of the card it carries.
        let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([146u8; 32]));
        let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([147u8; 32]));
        let card_a = a.legacy_identity_card(&[]).unwrap();
        let (_i, welcome, _t) =
            b.add_contact_from_qr(&card_a.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b invites a");
        let body = verify_envelope(&welcome, &b.identity.device.public_key()).unwrap();
        assert!(verify_identity_card(&body.sender_card, now_ms()).unwrap().key_package.is_empty(), "new-format sender card");
        assert!(matches!(a.receive_envelope(&welcome).unwrap().as_slice(), [ChatEvent::InviteReceived { .. }]));
        let row = a.list_invite_requests().unwrap().remove(0);
        assert_eq!(row.kind, CHAT_REQUEST_KIND_WELCOME);
        assert_eq!(row.status, CHAT_INVITE_PENDING);
        assert!(a.store().chat_list_conversations().unwrap().is_empty());
    }

    #[test]
    fn an_application_the_answering_welcome_already_satisfied_is_marked_accepted() {
        // Sequential D6 (spec §13): both applied; L accepts H's application
        // first, and H gets L's answering Welcome before it taps accept. H
        // joins (§7.6 step 1), and the application H still holds from L
        // must not stay pending — accepting it would make a second group
        // and hide the one that already stands.
        let (mut l, mut h, request_l, _) = requested_pair(158, 159);
        let l_card = new_card(&mut l);
        let (_applied, request_h, _t) =
            h.add_contact_from_qr(&l_card.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("h applies too");
        h.receive_envelope(&request_l).unwrap();
        l.receive_envelope(&request_h).unwrap();
        let (l_pk, h_pk) = (l.identity.device.public_key(), h.identity.device.public_key());
        let group = match l.accept_invite(h_pk).unwrap().as_slice() {
            [ChatEvent::ContactInvited { group_id, .. }] => *group_id,
            other => panic!("{other:?}"),
        };
        let welcome = l.take_pending_envelopes().remove(0);
        let events = h.receive_envelope(&welcome).expect("h joins");
        assert!(matches!(events.as_slice(), [ChatEvent::ContactJoined { group_id }] if *group_id == group), "{events:?}");
        let row = h.store().chat_get_invite_request(l_pk).unwrap().expect("the row stays, for the list");
        assert_eq!(row.kind, CHAT_REQUEST_KIND_CONTACT);
        assert_eq!(row.status, CHAT_INVITE_ACCEPTED, "answered by the join, not pending any more");
        assert!(matches!(h.accept_invite(l_pk), Err(ChatError::NotPendingInvite)));
        // L's pending invite is the same group; one conversation each.
        assert_converged(&mut h, &mut l, group);
    }

    #[test]
    fn a_welcome_via_an_old_card_after_the_friend_restored_lands_in_new_friends() {
        // ★3 withdrawn: no pending invite, no application — a plain request.
        // Product-default cores (Manual) with a listed DM row between them.
        let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([144u8; 32]));
        let mut b = ChatCore::new(service(), crate::identity::identity_from_secret([145u8; 32]));
        seed_row(&a, GROUP, "dm", false, Some(b.user_id()));
        a.delete_contact(GROUP).expect("a deletes b");
        let card = a.legacy_identity_card(&[]).unwrap();
        let (_i, welcome, _t) =
            b.add_contact_from_qr(&card.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b invites a again");
        let events = a.receive_envelope(&welcome).unwrap();
        assert!(matches!(events.as_slice(), [ChatEvent::InviteReceived { .. }]));
    }

    #[test]
    fn an_application_nobody_answered_for_three_days_is_cancelled_on_the_tick() {
        let (mut a, _b, _r, created) = requested_pair(150, 151);
        assert!(a.contact_requests_due_for_resend(created).unwrap().is_empty(), "nothing at once");
        assert!(a.contact_requests_due_for_resend(created + 59_999).unwrap().is_empty());
        let due = a.contact_requests_due_for_resend(created + 60_000).unwrap();
        assert_eq!(due.len(), 1, "a minute old: the first resend");
        // Inside the TTL the application is still there; past it, gone with its KeyPackage.
        assert_eq!(a.contact_requests_due_for_resend(created + CONTACT_REQUEST_TTL_MS - 1).unwrap().len(), 1);
        assert!(a.contact_requests_due_for_resend(created + CONTACT_REQUEST_TTL_MS).unwrap().is_empty());
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 0, "expired with the tick");
        assert!(a.store().mls_list_key_package_secrets().unwrap().is_empty(), "its KeyPackage opens nothing");
        // Expiry at start goes through the same door (spec §8).
        let (mut c, _d, _r2, created2) = requested_pair(156, 157);
        assert_eq!(c.expire_contact_requests(created2 + CONTACT_REQUEST_TTL_MS).unwrap(), 1);
        assert_eq!(c.store().chat_contact_request_count().unwrap(), 0);
    }

    #[test]
    fn a_resend_rebuilds_the_envelope_with_a_fresh_created_at() {
        let (mut a, b, request, _) = requested_pair(152, 153);
        let row = a.store().chat_list_contact_requests().unwrap().remove(0);
        let at = now_ms() + 60_000;
        let rebuilt = a.rebuild_contact_request_envelope(&row, at).unwrap();
        let first = verify_envelope(&request, &a.identity.device.public_key()).unwrap();
        let again = verify_envelope(&rebuilt, &a.identity.device.public_key()).unwrap();
        assert_eq!(again.message_type, MessageType::ContactRequest as i32);
        assert_eq!(again.route_id, b.identity.invite_route_id.to_vec());
        assert_eq!(again.mls_payload, first.mls_payload, "the same KeyPackage, so a resend is recognised");
        assert_eq!(again.created_at_ms, at);
    }

    #[test]
    fn delete_contact_withdraws_our_application_to_them() {
        let (mut a, b, _r, created) = requested_pair(154, 155);
        // A chat row beside the application (the D6 window): deleting the
        // contact withdraws the application too, resend and all.
        seed_row(&a, GROUP, "dm", false, Some(b.user_id()));
        a.delete_contact(GROUP).expect("delete");
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 0);
        assert!(a.store().mls_list_key_package_secrets().unwrap().is_empty());
        assert!(a.contact_requests_due_for_resend(created + 120_000).unwrap().is_empty(), "nothing left to resend");
    }

    /// a applied to b under a card with a minute of life: the application
    /// outlives the card, as one scanned from an old QR image does.
    fn application_under_a_dying_card(seed_a: u8, seed_b: u8) -> (ChatCore, ChatCore) {
        let mut a = ChatCore::new(service(), crate::identity::identity_from_secret([seed_a; 32]));
        let b = ChatCore::new(service(), crate::identity::identity_from_secret([seed_b; 32]));
        let brief = crate::card::build_identity_card(&b.identity, &[], &[], "", 60_000);
        let (applied, _request, _t) =
            a.add_contact_from_qr(&brief.encode(), now_ms(), GROUP, [3u8; 32]).expect("apply while the card lives");
        assert!(matches!(applied, AppliedContact::Requested { .. }));
        a.advance_clock(2 * 60_000);
        (a, b)
    }

    #[test]
    fn an_application_whose_card_ran_out_is_cancelled_instead_of_resent() {
        // The card's remaining life at scan time, not its nominal length,
        // must cover the TTL (spec §7.7, ★4). Once it stops verifying no
        // resend can carry it: the tick cancels the row with its
        // KeyPackage instead of skipping it silently for three days —
        // and a fresh scan is not `RequestAlreadyPending` on a dead row.
        let (mut a, _b) = application_under_a_dying_card(160, 161);
        let due = a.contact_requests_due_for_resend(a.now()).unwrap();
        assert!(due.is_empty(), "nothing is resent under a dead card");
        assert_eq!(a.store().chat_contact_request_count().unwrap(), 0, "cancelled, not skipped");
        assert!(a.store().mls_list_key_package_secrets().unwrap().is_empty(), "its KeyPackage opens nothing");
        assert!(a.take_pending_envelopes().is_empty(), "no envelope was built");
    }

    #[test]
    fn scanning_a_fresh_card_over_a_dead_pending_application_applies_again() {
        let (mut a, mut b) = application_under_a_dying_card(162, 163);
        // No tick ran: the dead row still waits, and their fresh card is scanned.
        let fresh = new_card(&mut b);
        let (applied, _request, _t) =
            a.add_contact_from_qr(&fresh.encode(), a.now(), GROUP_B, [5u8; 32]).expect("the dead row gives way");
        assert!(matches!(applied, AppliedContact::Requested { .. }));
        let rows = a.store().chat_list_contact_requests().unwrap();
        assert_eq!(rows.len(), 1, "one application per device");
        assert_eq!(rows[0].card_bytes, fresh.encode(), "the new one, under the new card");
        assert_eq!(a.store().mls_list_key_package_secrets().unwrap().len(), 1, "only the new KeyPackage is left");
        assert_eq!(a.contact_requests_due_for_resend(a.now() + 60_000).unwrap().len(), 1, "and it resends");
    }

    #[test]
    fn accepting_an_application_discards_the_replaced_pending_invite() {
        // The holder still has an unanswered old-flow invite to the
        // applicant. Accepting the application replaces it; hidden alone,
        // that invite kept resending for up to 72h against a hidden row.
        let (mut a, mut b, request, _) = requested_pair(170, 171);
        let card_a = a.legacy_identity_card(&[]).unwrap();
        let (_i, _welcome, _t) =
            b.add_contact_from_qr(&card_a.encode(), now_ms(), GROUP_B, [5u8; 32]).expect("b invites a the old way");
        assert_eq!(b.store().chat_list_pending_invites().unwrap().len(), 1);
        b.receive_envelope(&request).unwrap();
        let group = match b.accept_invite(a.identity.device.public_key()).unwrap().as_slice() {
            [ChatEvent::ContactInvited { group_id, .. }] => *group_id,
            other => panic!("{other:?}"),
        };
        assert_ne!(group, GROUP_B);
        let pending = b.store().chat_list_pending_invites().unwrap();
        assert_eq!(pending.len(), 1, "only the new invite is left");
        assert_eq!(pending[0].group_id, group);
        assert!(b.store().chat_get_conversation(GROUP_B).unwrap().is_none(), "the old invite went with its row");
        let due = b.invites_due_for_resend(now_ms() + 60_000).unwrap();
        assert_eq!(due.len(), 1, "nothing of the old invite is queued for resend");
        assert_eq!(due[0].group_id, group);
    }

    // --- Inline media (V1.3 spec §7) ---

    fn image_media() -> ChatMedia {
        ChatMedia {
            kind: media_kind::IMAGE,
            mime: "image/jpeg".into(),
            data: crate::profile::fixtures::jpeg(64, 64),
            width: Some(64),
            height: Some(64),
            duration_ms: None,
        }
    }

    fn sticker_media() -> ChatMedia {
        ChatMedia {
            kind: media_kind::STICKER,
            mime: "image/webp".into(),
            data: crate::profile::fixtures::webp_lossless(64, 64),
            width: Some(64),
            height: Some(64),
            duration_ms: None,
        }
    }

    fn voice_media() -> ChatMedia {
        let mut data = b"\0\0\0\x18ftypM4A \0\0\0\0M4A mp42isom".to_vec();
        data.resize(4096, 0x55);
        ChatMedia {
            kind: media_kind::VOICE,
            mime: "audio/mp4".into(),
            data,
            width: None,
            height: None,
            duration_ms: Some(2_000),
        }
    }

    /// Seal any payload into this core's group the way a send does,
    /// bypassing the send checks: how a buggy or hostile peer's media
    /// reaches us.
    fn seal(core: &mut ChatCore, payload: &ChatPayload) -> MessageEnvelope {
        let ticket = core.group_route_ticket(GROUP).expect("a route ticket");
        let signer = OcnSigner::new(&core.identity.device);
        core.mls
            .send_envelope(&signer, GROUP, &payload.encode(), &ticket, None)
            .expect("seal")
    }

    fn message_new(events: &[ChatEvent]) -> Option<u64> {
        events.iter().find_map(|e| match e {
            ChatEvent::MessageNew { local_seq, .. } => Some(*local_seq),
            _ => None,
        })
    }

    #[test]
    fn send_media_keeps_the_bytes_beside_an_r0_row() {
        let (mut a, _b, _ua, _ub) = dm_pair();
        let media = image_media();
        let (seq, envelope, _ticket) = a.send_media(GROUP, media.clone()).expect("send");
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!((row.state, row.kind, row.body.len()), (crate::state::STATE_R0, CHAT_ROW_KIND_CHAT, 0));
        assert_eq!(envelope.message_id.as_slice(), row.message_id);
        assert_eq!(a.store().chat_get_media(seq).unwrap().unwrap().bytes, media.data);
        assert_eq!(row.envelope.as_deref(), Some(envelope.encode_to_vec().as_slice()));
    }

    #[test]
    fn invalid_media_is_refused_before_any_row_exists() {
        let (mut a, _b, _ua, _ub) = dm_pair();
        let mut bad = image_media();
        bad.mime = "image/png".into();
        assert!(matches!(a.send_media(GROUP, bad), Err(ChatError::Media(MediaError::Invalid))));
        let mut big = voice_media();
        big.data.resize(crate::media::VOICE_MAX_BYTES + 1, 0);
        assert!(matches!(a.send_media(GROUP, big), Err(ChatError::Media(MediaError::TooLarge))));
        assert!(a.store().chat_list_outbound(GROUP).unwrap().is_empty());
    }

    #[test]
    fn received_media_lands_with_its_bytes_meta_and_event() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        for media in [image_media(), sticker_media(), voice_media()] {
            let (_seq, envelope, _ticket) = a.send_media(GROUP, media.clone()).expect("send");
            let events = b.receive_envelope(&envelope).expect("receive");
            let inbound_seq = message_new(&events).expect("MessageNew");
            let row = b.store().chat_get_outbound(inbound_seq).unwrap().unwrap();
            assert_eq!((row.state, row.body.len(), row.sender_device_pk.is_some()), (crate::state::STATE_R4, 0, true));
            assert_eq!(b.store().chat_get_media(inbound_seq).unwrap().unwrap().bytes, media.data);
            let item = b.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == inbound_seq).expect("on the timeline");
            let meta = item.media.as_ref().expect("the timeline carries the meta");
            assert_eq!((meta.kind, meta.mime.as_str()), (media.kind, media.mime.as_str()));
            assert_eq!(meta.duration_ms, media.duration_ms);
        }
        assert_eq!(b.timeline(GROUP).unwrap().len(), 3);
    }

    #[test]
    fn an_invalid_media_message_is_dropped_whole() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let mut bad = voice_media();
        bad.duration_ms = Some(60_001);
        let envelope = seal(&mut a, &ChatPayload::media(bad));
        let events = b.receive_envelope(&envelope).expect("a drop is not an error");
        assert!(events.is_empty(), "no event");
        assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty(), "no row, no placeholder");
        assert!(b.take_pending_envelopes().is_empty(), "no auto-ack");
    }

    fn attachment_meta() -> AttachmentMeta {
        AttachmentMeta {
            version: ATTACHMENT_VERSION,
            name: "report.pdf".into(),
            mime: "application/pdf".into(),
            plain_size: 300_000,
            cipher_size: attachment::cipher_size_of(300_000),
            cipher_hash: vec![0x11; 32],
            decrypt_key: vec![0x22; 32],
            nonce_salt: vec![0x33; 8],
            chunk_size: ATTACHMENT_CHUNK_BYTES as u32,
            chunk_count: attachment::chunk_count_of(300_000),
            kind: attachment_kind::FILE,
            thumb: Some(vec![0xff, 0xd8, 0xff]),
            thumb_mime: "image/jpeg".into(),
            locations: vec![attachment::blob_location(&libp2p::PeerId::random(), &[0x11; 32])],
            expires_at_ms: NOW + 86_400_000,
        }
    }

    #[test]
    fn a_received_attachment_lands_remote_on_the_timeline() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
        let events = b.receive_envelope(&envelope).expect("receive");
        let seq = message_new(&events).expect("MessageNew");
        let row = b.store().chat_get_attachment(seq).unwrap().expect("the attachment row");
        assert_eq!((row.transfer_state, row.plain_size, row.file_id.len()), (ATTACHMENT_REMOTE, 300_000, 64));
        let message = b.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!((message.state, message.body.len(), message.sender_device_pk.is_some()), (crate::state::STATE_R4, 0, true));
        assert_eq!(b.store().chat_get_media(seq).unwrap(), None, "not inline media");
        let item = b.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == seq).expect("on the timeline");
        let view = item.attachment.as_ref().expect("the timeline carries it");
        assert_eq!(
            (view.name.as_str(), view.mime.as_str(), view.state, view.expired, view.thumb.as_deref()),
            ("report.pdf", "application/pdf", ATTACHMENT_REMOTE, false, Some(&[0xffu8, 0xd8, 0xff][..]))
        );
    }

    #[test]
    fn a_broken_attachment_is_dropped_whole() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let mut bad = attachment_meta();
        bad.chunk_count += 1;
        let envelope = seal(&mut a, &ChatPayload::attachment(bad));
        let events = b.receive_envelope(&envelope).expect("a drop is not an error");
        assert!(events.is_empty(), "no event");
        assert!(b.store().chat_list_outbound(GROUP).unwrap().is_empty(), "no row, no placeholder");
        assert!(b.take_pending_envelopes().is_empty(), "no auto-ack");
    }

    #[test]
    fn an_attachment_with_foreign_locations_is_kept_and_its_text_cleaned() {
        // The gate does not look at the location scheme (docs/15 §5): an
        // address this build cannot fetch still lands.
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let mut meta = attachment_meta();
        meta.locations = vec!["https://example.com/a".to_string()];
        meta.name = "ab\u{7}cd".to_string();
        meta.mime = "text/plain\u{7f}".to_string();
        let envelope = seal(&mut a, &ChatPayload::attachment(meta));
        let events = b.receive_envelope(&envelope).expect("receive");
        let seq = message_new(&events).expect("MessageNew");
        let stored = b.store().chat_get_attachment(seq).unwrap().expect("the attachment row");
        let meta = AttachmentMeta::decode(stored.meta.as_slice()).expect("the cleaned meta is stored");
        assert_eq!((meta.name.as_str(), meta.mime.as_str()), ("abcd", "application/octet-stream"));
        let item = b.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == seq).expect("on the timeline");
        assert_eq!(item.attachment.as_ref().expect("carried").name, "abcd");
    }

    #[test]
    fn an_attachment_past_its_expiry_reads_as_expired() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let mut meta = attachment_meta();
        meta.expires_at_ms = 1;
        let envelope = seal(&mut a, &ChatPayload::attachment(meta));
        let events = b.receive_envelope(&envelope).expect("receive");
        let seq = message_new(&events).expect("MessageNew");
        let item = b.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == seq).expect("on the timeline");
        let view = item.attachment.as_ref().expect("carried");
        assert_eq!((view.state, view.expired), (ATTACHMENT_REMOTE, true), "expired is computed at read time, the state is kept");
    }

    /// `attachment_meta()` as a staged send starts: nothing is uploaded
    /// yet, so there is no location and no expiry.
    fn staged_meta() -> AttachmentMeta {
        let mut meta = attachment_meta();
        meta.locations.clear();
        meta.expires_at_ms = 0;
        meta
    }

    /// A core with an attachments directory holding the kept file of one
    /// staged attachment. Answers the core and the row's `local_seq`.
    /// `dm_pair` alone writes no conversation row; one is seeded so the
    /// history-clearing calls find the group (`established_pair`'s way).
    fn staged(dir: &std::path::Path) -> (ChatCore, u64) {
        let (mut a, _b, _ua, ub) = dm_pair();
        a.set_attachment_dir(Some(dir.to_path_buf()));
        seed_row(&a, GROUP, "dm", false, Some(ub));
        let file_id = "0a".repeat(32);
        std::fs::write(dir.join(&file_id), b"kept").unwrap();
        let seq = a.stage_attachment(GROUP, staged_meta(), file_id).expect("stage");
        (a, seq)
    }

    #[test]
    fn a_staged_attachment_lands_uploading_and_sends_once_the_upload_is_done() {
        let dir = tempfile::tempdir().unwrap();
        let file_id = "0a".repeat(32);
        let (mut a, mut b, _ua, _ub) = dm_pair();
        a.set_attachment_dir(Some(dir.path().to_path_buf()));
        std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
        let meta = staged_meta();

        let seq = a.stage_attachment(GROUP, meta.clone(), file_id.clone()).expect("stage");
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        let att = a.store().chat_get_attachment(seq).unwrap().expect("the attachment row");
        assert_eq!((row.state, att.transfer_state, att.file_id.as_str()), (crate::state::STATE_R0, ATTACHMENT_UPLOADING, file_id.as_str()));
        assert!(a.sending_rows().unwrap().is_empty(), "nothing to send while it uploads");
        assert!(!a.retryable(seq).unwrap(), "no retry while it uploads");

        let target = a.attachment_upload_target(seq).unwrap().expect("the upload target");
        assert_eq!((target.local_seq, target.group_id, target.file_id.as_str()), (seq, GROUP, file_id.as_str()));
        assert_eq!(target.kept_path, dir.path().join(&file_id));
        let claims = GroupAdmissionTicketClaims::decode(target.ticket.claims_bytes.as_slice()).unwrap();
        assert_eq!(claims.route_id, target.route_id.to_vec(), "the route the ticket is for");
        assert!(target.meta.locations.is_empty(), "the upload writes them");

        let location = attachment::blob_location(&libp2p::PeerId::random(), &[0x11; 32]);
        let (envelope, _ticket, _ready) = a
            .finish_attachment(seq, vec![location.clone()], NOW + 86_400_000)
            .unwrap()
            .expect("sealed and sent");
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!((row.state, row.envelope.is_some()), (crate::state::STATE_R0, true));
        assert_eq!(row.message_id.as_slice(), envelope.message_id.as_slice(), "the placeholder id gave way to the envelope's");
        let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
        assert_eq!((att.transfer_state, att.transferred_bytes), (ATTACHMENT_READY, meta.plain_size));
        assert_eq!(a.sending_rows().unwrap().len(), 1, "now it sends like any other row");
        assert_eq!(a.attachment_kept_path(seq).unwrap(), Some(dir.path().join(&file_id)));

        let events = b.receive_envelope(&envelope).expect("the peer takes it as an attachment");
        let inbound = message_new(&events).expect("MessageNew");
        let got = b.store().chat_get_attachment(inbound).unwrap().unwrap();
        assert_eq!(got.transfer_state, ATTACHMENT_REMOTE);
        let sent = AttachmentMeta::decode(got.meta.as_slice()).unwrap();
        assert_eq!((sent.locations, sent.expires_at_ms), (vec![location], NOW + 86_400_000));
    }

    #[test]
    fn a_finished_upload_emits_the_ready_state_event_like_a_download_does() {
        let dir = tempfile::tempdir().unwrap();
        let (mut a, seq) = staged(dir.path());

        let location = attachment::blob_location(&libp2p::PeerId::random(), &[0x22; 32]);
        let (_envelope, _ticket, event) = a
            .finish_attachment(seq, vec![location], NOW + 86_400_000)
            .unwrap()
            .expect("sealed and sent");
        assert!(matches!(
            &event,
            Some(ChatEvent::AttachmentState { local_seq, state, transferred_bytes, fail_code: 0, .. })
                if *local_seq == seq
                    && *state == ATTACHMENT_READY
                    && *transferred_bytes == 300_000
        ), "the upload must report READY on the live event stream, not only on the next timeline read");
    }

    #[test]
    fn a_failed_upload_reads_as_a_failed_send_and_retries_from_the_kept_file() {
        let dir = tempfile::tempdir().unwrap();
        let (mut a, seq) = staged(dir.path());

        let events = a.fail_attachment(seq, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
        assert_eq!(events.len(), 2, "the row and the attachment both report");
        assert!(matches!(&events[0], ChatEvent::MessageStateChanged { state, .. } if *state == crate::state::STATE_R3));
        assert!(matches!(
            &events[1],
            ChatEvent::AttachmentState { local_seq, state, fail_code, .. }
                if *local_seq == seq && *state == ATTACHMENT_FAILED && *fail_code == ATTACHMENT_FAIL_ALL_RELAYS
        ));
        let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
        assert_eq!((att.transfer_state, att.fail_code), (ATTACHMENT_FAILED, ATTACHMENT_FAIL_ALL_RELAYS));
        assert!(a.retryable(seq).unwrap());
        assert_eq!(a.plan_retry(seq).unwrap(), Some(RetryPlan::Upload));
        assert_eq!(a.attachment_kept_path(seq).unwrap(), None, "not ready while failed");

        let target = a.retry_attachment_upload(seq).unwrap().expect("the upload starts again");
        assert_eq!(target.local_seq, seq);
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!((row.state, row.envelope.is_some()), (crate::state::STATE_R0, false));
        let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
        assert_eq!((att.transfer_state, att.fail_code), (ATTACHMENT_UPLOADING, 0));
        assert!(matches!(a.retry_attachment_upload(seq), Err(ChatError::Malformed)), "not twice");
    }

    #[test]
    fn a_failed_send_without_an_expiry_does_not_read_as_expired() {
        // A staged send never wrote an expiry (0): there is nothing on
        // the relays to be past its time, so the card must not read as
        // expired, or the failed card would offer no way back.
        let dir = tempfile::tempdir().unwrap();
        let (mut a, seq) = staged(dir.path());

        a.fail_attachment(seq, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
        let item = a.timeline(GROUP).unwrap().into_iter().find(|i| i.local_seq == seq).expect("on the timeline");
        let view = item.attachment.as_ref().expect("carried");
        assert_eq!(view.state, ATTACHMENT_FAILED);
        assert!(!view.expired, "no expiry was ever written: it cannot be expired");
    }

    #[test]
    fn an_inbound_row_without_an_expiry_fails_as_unfetchable() {
        // A finished upload always seals an expiry into its meta, so an
        // inbound row without one is hostile or half-written: no clock
        // would ever fetch it, and it must not sit REMOTE forever or be
        // handed to the download job — it fails like a row with no
        // address.
        let dir = tempfile::tempdir().unwrap();
        let (mut a, mut b, _ua, _ub) = dm_pair();
        b.set_attachment_dir(Some(dir.path().to_path_buf()));
        let mut hostile = attachment_meta();
        hostile.expires_at_ms = 0;
        let envelope = seal(&mut a, &ChatPayload::attachment(hostile));
        let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        assert_eq!(
            b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state,
            ATTACHMENT_REMOTE,
            "the receive gate takes the row; the download queue judges it"
        );

        let (target, events) = b.next_attachment_download().unwrap();
        assert!(target.is_none(), "no download for a meta no clock can fetch");
        assert!(matches!(
            &events[..],
            [ChatEvent::AttachmentState { local_seq, state, transferred_bytes: 0, fail_code, .. }]
                if *local_seq == seq && *state == ATTACHMENT_FAILED && *fail_code == ATTACHMENT_FAIL_NO_LOCATION
        ), "{events:?}");
        assert_eq!(
            b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state,
            ATTACHMENT_FAILED
        );
        assert!(!b.retryable(seq).unwrap(), "no clock to fetch it under, nothing to retry");
    }

    #[test]
    fn an_attachment_whose_file_is_gone_uploads_no_more() {
        let dir = tempfile::tempdir().unwrap();
        let (mut a, seq) = staged(dir.path());
        let file_id = a.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
        std::fs::remove_file(dir.path().join(&file_id)).unwrap();
        // Still uploading: the job cannot even start.
        assert!(matches!(a.attachment_upload_target(seq), Err(ChatError::AttachmentFileGone)));

        a.fail_attachment(seq, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
        assert_eq!(a.plan_retry(seq).unwrap(), Some(RetryPlan::FileGone), "nothing was uploaded");
        assert!(a.retryable(seq).unwrap(), "retryable only asks plan_retry, which still answers FileGone");

        // Uploaded once, the message out, the file lost: the relays have
        // it, so the way back is a download (docs/15 §6.3).
        let locations = vec![attachment::blob_location(&libp2p::PeerId::random(), &[0x11; 32])];
        a.finish_attachment(seq, locations, NOW + 86_400_000).unwrap().expect("sent");
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!(row.state, crate::state::STATE_R0, "sent, in flight");
        a.store().chat_set_outbound_state(seq, crate::state::STATE_R4, NOW).unwrap();
        assert_eq!(a.plan_retry(seq).unwrap(), Some(RetryPlan::Download));
    }

    #[test]
    fn an_attachment_with_only_foreign_locations_fails_with_9001_and_is_not_retryable() {
        // Review Focus 5: the message landed, but nothing this build can
        // fetch is left to try — the retry button must not come back.
        let dir = tempfile::tempdir().unwrap();
        let (mut a, mut b, _ua, _ub) = dm_pair();
        b.set_attachment_dir(Some(dir.path().to_path_buf()));
        let mut meta = attachment_meta();
        meta.locations = vec!["https://example.com/a".to_string()];
        let envelope = seal(&mut a, &ChatPayload::attachment(meta));
        let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        b.store()
            .chat_set_attachment_state(seq, ATTACHMENT_FAILED, 0, ATTACHMENT_FAIL_NO_LOCATION, NOW)
            .unwrap();
        assert_eq!(b.plan_retry(seq).unwrap(), None);
        assert!(!b.retryable(seq).unwrap(), "no address to try again");
    }

    #[test]
    fn an_expired_attachment_is_not_retried() {
        let dir = tempfile::tempdir().unwrap();
        let (mut a, mut b, _ua, _ub) = dm_pair();
        b.set_attachment_dir(Some(dir.path().to_path_buf()));
        let mut meta = attachment_meta();
        meta.expires_at_ms = 1;
        let envelope = seal(&mut a, &ChatPayload::attachment(meta));
        let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        b.store()
            .chat_set_attachment_state(seq, ATTACHMENT_FAILED, 0, ATTACHMENT_FAIL_ALL_RELAYS, NOW)
            .unwrap();
        assert_eq!(b.plan_retry(seq).unwrap(), None, "the relays are done with it");

        let mut live = attachment_meta();
        live.expires_at_ms = NOW + 3_600_000;
        let envelope = seal(&mut a, &ChatPayload::attachment(live));
        let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        b.store()
            .chat_set_attachment_state(seq, ATTACHMENT_FAILED, 0, ATTACHMENT_FAIL_ALL_RELAYS, NOW)
            .unwrap();
        assert_eq!(b.plan_retry(seq).unwrap(), Some(RetryPlan::Download), "a failed download goes again while it is out there");
    }

    #[test]
    fn a_resent_attachment_row_carries_its_meta() {
        // A fresh seal of a file row must not go out as empty text.
        let dir = tempfile::tempdir().unwrap();
        let (mut a, mut b, _ua, _ub) = dm_pair();
        a.set_attachment_dir(Some(dir.path().to_path_buf()));
        let file_id = "0a".repeat(32);
        std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
        let seq = a.stage_attachment(GROUP, staged_meta(), file_id).unwrap();
        let location = attachment::blob_location(&libp2p::PeerId::random(), &[0x11; 32]);
        a.finish_attachment(seq, vec![location.clone()], NOW + 86_400_000).unwrap().expect("sent");
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        let resent = a.resend_envelope(&row, NOW + ENVELOPE_FRESH_MS + 1).expect("sealed afresh once stale");
        let events = b.receive_envelope(&resent).expect("receive");
        let inbound = message_new(&events).expect("MessageNew");
        let att = b.store().chat_get_attachment(inbound).unwrap().expect("still an attachment");
        let meta = AttachmentMeta::decode(att.meta.as_slice()).unwrap();
        assert_eq!(meta.locations, vec![location]);
    }

    #[test]
    fn clearing_history_removes_the_attachment_files() {
        let dir = tempfile::tempdir().unwrap();
        let (a, seq) = staged(dir.path());
        let file_id = a.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
        std::fs::write(dir.path().join(format!("{file_id}.part")), b"half").unwrap();

        a.clear_history(&[GROUP]).unwrap();
        assert!(!dir.path().join(&file_id).exists(), "the file went with its row");
        assert!(!dir.path().join(format!("{file_id}.part")).exists(), "and a half download with it");
        assert_eq!(a.store().chat_get_attachment(seq).unwrap(), None);
    }

    /// A core that received one file message, with an attachments
    /// directory. Answers the core and the row's `local_seq`. The
    /// conversation row is seeded (`dm_pair` alone writes none), so the
    /// history-clearing calls find the group.
    fn received(dir: &std::path::Path) -> (ChatCore, u64) {
        let (mut a, mut b, ua, _ub) = dm_pair();
        b.set_attachment_dir(Some(dir.to_path_buf()));
        seed_row(&b, GROUP, "dm", false, Some(ua));
        let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
        let seq = message_new(&b.receive_envelope(&envelope).expect("receive")).expect("MessageNew");
        (b, seq)
    }

    #[test]
    fn a_downloaded_file_becomes_ready_and_its_half_file_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let (mut b, seq) = received(dir.path());
        let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;

        let (target, events) = b.next_attachment_download().unwrap();
        let target = target.expect("queued at once");
        assert_eq!((target.local_seq, target.file_id.as_str()), (seq, file_id.as_str()));
        assert_eq!(target.part_path, dir.path().join(format!("{file_id}.part")));
        assert_eq!(target.meta.locations.len(), 1);
        let claims = GroupAdmissionTicketClaims::decode(target.ticket.claims_bytes.as_slice()).unwrap();
        assert_eq!(claims.route_id, target.route_id.to_vec(), "the route the ticket is for");
        assert!(matches!(
            &events[..],
            [ChatEvent::AttachmentState { local_seq, state, transferred_bytes: 0, fail_code: 0, .. }]
                if *local_seq == seq && *state == ATTACHMENT_DOWNLOADING
        ), "{events:?}");
        let att = b.store().chat_get_attachment(seq).unwrap().unwrap();
        assert_eq!((att.transfer_state, att.transferred_bytes), (ATTACHMENT_DOWNLOADING, 0));
        // The core no longer serializes downloads on its own: the service
        // asks for the next one only while none runs, so the row this
        // "job" holds reads as fetchable again, from zero.
        let (again, _events) = b.next_attachment_download().unwrap();
        assert_eq!(again.expect("re-offered behind the same gates").local_seq, seq);
        assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transferred_bytes, 0);

        // The job's byte count lands on the row while it goes.
        assert!(matches!(
            b.set_attachment_progress(seq, 262_144).unwrap(),
            Some(ChatEvent::AttachmentState { transferred_bytes: 262_144, .. })
        ));
        assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transferred_bytes, 262_144);

        // The job wrote the whole file into the half file: the core moves
        // it into place.
        std::fs::write(&target.part_path, vec![7u8; 300_000]).unwrap();
        let event = b.attachment_downloaded(seq, &file_id).unwrap().expect("READY");
        assert!(matches!(
            event,
            ChatEvent::AttachmentState { local_seq, state, transferred_bytes, fail_code: 0, .. }
                if local_seq == seq && state == ATTACHMENT_READY && transferred_bytes == 300_000
        ));
        let att = b.store().chat_get_attachment(seq).unwrap().unwrap();
        assert_eq!((att.transfer_state, att.transferred_bytes), (ATTACHMENT_READY, 300_000));
        assert_eq!(std::fs::read(dir.path().join(&file_id)).unwrap().len(), 300_000);
        assert!(!target.part_path.exists());
        // A count that comes after the state changed is nobody's.
        assert!(b.set_attachment_progress(seq, 1).unwrap().is_none());
    }

    #[test]
    fn a_download_finishing_after_its_rows_were_cleared_removes_the_file() {
        // Review Focus 4: the job's last report lands after the user
        // cleared the chat. No row is left to own the file, so nothing of
        // it stays.
        let dir = tempfile::tempdir().unwrap();
        let (mut b, seq) = received(dir.path());
        let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
        let (target, _events) = b.next_attachment_download().unwrap();
        let target = target.expect("queued");

        b.clear_history(&[GROUP]).unwrap();
        assert!(!dir.path().join(&file_id).exists() && !target.part_path.exists());

        std::fs::write(&target.part_path, b"late").unwrap();
        assert!(b.attachment_downloaded(seq, &file_id).unwrap().is_none(), "no row, no event");
        assert!(!dir.path().join(&file_id).exists() && !target.part_path.exists(), "what the job left goes with the row");

        std::fs::write(&target.part_path, b"late").unwrap();
        assert!(b.attachment_download_failed(seq, &file_id, ATTACHMENT_FAIL_ALL_RELAYS).unwrap().is_empty());
        assert!(!target.part_path.exists());
    }

    #[test]
    fn the_next_download_skips_what_cannot_be_fetched_and_fails_it_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let (mut a, mut b, _ua, _ub) = dm_pair();
        b.set_attachment_dir(Some(dir.path().to_path_buf()));
        let mut foreign = attachment_meta();
        foreign.locations = vec!["https://example.com/f".to_string()];
        let envelope = seal(&mut a, &ChatPayload::attachment(foreign));
        let foreign = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        let mut expired = attachment_meta();
        expired.expires_at_ms = 1;
        let envelope = seal(&mut a, &ChatPayload::attachment(expired));
        let expired = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
        let plain = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");

        let (target, events) = b.next_attachment_download().unwrap();
        assert_eq!(target.expect("the one with an address").local_seq, plain);
        assert_eq!(events.len(), 2, "the addressless one failed on the way: {events:?}");
        assert!(matches!(
            &events[0],
            ChatEvent::AttachmentState { local_seq, state, fail_code, .. }
                if *local_seq == foreign && *state == ATTACHMENT_FAILED && *fail_code == ATTACHMENT_FAIL_NO_LOCATION
        ));
        assert!(!b.retryable(foreign).unwrap(), "no address, nothing to retry");
        assert_eq!(
            b.store().chat_get_attachment(expired).unwrap().unwrap().transfer_state,
            ATTACHMENT_REMOTE,
            "past its expiry: left alone, not queued and not failed"
        );
        let (again, _events) = b.next_attachment_download().unwrap();
        assert_eq!(
            again.expect("a DOWNLOADING row goes again").local_seq,
            plain,
            "the expired one is still left alone; only the live row comes back"
        );
    }

    #[test]
    fn a_download_whose_job_died_is_taken_again_behind_the_same_gates() {
        let dir = tempfile::tempdir().unwrap();
        let (mut a, mut b, _ua, _ub) = dm_pair();
        b.set_attachment_dir(Some(dir.path().to_path_buf()));
        let mut undated = attachment_meta();
        undated.expires_at_ms = 0;
        let envelope = seal(&mut a, &ChatPayload::attachment(undated));
        let undated = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        let mut expired = attachment_meta();
        expired.expires_at_ms = 1;
        let envelope = seal(&mut a, &ChatPayload::attachment(expired));
        let expired = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
        let live = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        // Three rows a dead job could have been holding.
        for seq in [undated, expired, live] {
            b.store()
                .chat_set_attachment_state(seq, ATTACHMENT_DOWNLOADING, 262_144, 0, NOW)
                .unwrap();
        }

        let (target, events) = b.next_attachment_download().unwrap();
        let target = target.expect("the live row is taken again");
        assert_eq!(target.local_seq, live, "the oldest fetchable one");
        assert_eq!(target.part_path, dir.path().join(format!("{}.part", target.file_id)));
        assert_eq!(events.len(), 2, "{events:?}");
        assert!(matches!(
            &events[0],
            ChatEvent::AttachmentState { local_seq, state, fail_code, .. }
                if *local_seq == undated && *state == ATTACHMENT_FAILED
                    && *fail_code == ATTACHMENT_FAIL_NO_LOCATION
        ), "{events:?}");
        assert!(matches!(
            &events[1],
            ChatEvent::AttachmentState { local_seq, state, transferred_bytes: 0, fail_code: 0, .. }
                if *local_seq == live && *state == ATTACHMENT_DOWNLOADING
        ), "{events:?}");
        let row = b.store().chat_get_attachment(live).unwrap().unwrap();
        assert_eq!(
            (row.transfer_state, row.transferred_bytes),
            (ATTACHMENT_DOWNLOADING, 0),
            "from zero: the old count is nobody's"
        );
        assert_eq!(
            b.store().chat_get_attachment(expired).unwrap().unwrap().transfer_state,
            ATTACHMENT_DOWNLOADING,
            "past its expiry: left alone, not queued again and not failed (the card reads it as expired)"
        );
    }

    #[test]
    fn startup_recovery_fails_cut_off_uploads_and_queues_what_waited() {
        // Docs/15 §6.6: no job survived the last run.
        let dir = tempfile::tempdir().unwrap();
        let (mut a, mut b, _ua, _ub) = dm_pair();
        a.set_attachment_dir(Some(dir.path().to_path_buf()));
        b.set_attachment_dir(Some(dir.path().to_path_buf()));
        let seq = a.stage_attachment(GROUP, staged_meta(), "0a".repeat(32)).expect("stage");
        let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
        let inbound = message_new(&b.receive_envelope(&envelope).expect("receive")).expect("MessageNew");
        let inbound_file = b.store().chat_get_attachment(inbound).unwrap().unwrap().file_id;
        b.store()
            .chat_set_attachment_state(inbound, ATTACHMENT_DOWNLOADING, 100_000, 0, NOW)
            .unwrap();
        std::fs::write(dir.path().join(format!("{inbound_file}.part")), b"half").unwrap();
        std::fs::write(dir.path().join("be".repeat(32)), b"orphan").unwrap();
        std::fs::write(dir.path().join("cafe".repeat(16)), b"stray").unwrap();
        std::fs::write(dir.path().join("notes.txt"), b"not ours").unwrap();

        let events = b.recover_attachments().unwrap();
        assert!(matches!(
            &events[..],
            [ChatEvent::AttachmentState { local_seq, state, transferred_bytes: 0, fail_code: 0, .. }]
                if *local_seq == inbound && *state == ATTACHMENT_REMOTE
        ), "{events:?}");
        assert_eq!(b.store().chat_get_attachment(inbound).unwrap().unwrap().transfer_state, ATTACHMENT_REMOTE);
        assert!(!dir.path().join(format!("{inbound_file}.part")).exists(), "the half file went with the job");
        assert!(!dir.path().join("be".repeat(32)).exists(), "no row names it");
        assert!(!dir.path().join("cafe".repeat(16)).exists(), "no job is running: every half file is dead");
        assert!(dir.path().join("notes.txt").exists(), "a name that is not a file id is not ours to delete");
        assert_eq!(b.next_attachment_download().unwrap().0.expect("queued again").local_seq, inbound);

        let events = a.recover_attachments().unwrap();
        assert_eq!(events.len(), 2, "the row and its attachment report: {events:?}");
        let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
        assert_eq!(row.state, crate::state::STATE_R3, "a send nobody finished reads as failed");
        let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
        assert_eq!((att.transfer_state, att.fail_code), (ATTACHMENT_FAILED, ATTACHMENT_FAIL_ALL_RELAYS));
        assert_eq!(a.plan_retry(seq).unwrap(), Some(RetryPlan::FileGone), "nothing was uploaded and the kept file is gone");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1, "only notes.txt is left");
    }

    #[test]
    fn a_finished_file_that_is_gone_is_fetched_again() {
        // Docs/15 §6.6: a READY row whose file is not on disk — a backup
        // restored without its files — goes back to the relays for it.
        let dir = tempfile::tempdir().unwrap();
        let (mut b, seq) = received(dir.path());
        let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
        std::fs::write(dir.path().join(&file_id), b"finished").unwrap();
        b.store().chat_set_attachment_state(seq, ATTACHMENT_READY, 300_000, 0, NOW).unwrap();
        assert!(b.recover_attachments().unwrap().is_empty(), "the file is there: nothing to do");
        assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state, ATTACHMENT_READY);

        std::fs::remove_file(dir.path().join(&file_id)).unwrap();
        let events = b.recover_attachments().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state, ATTACHMENT_REMOTE);
        assert_eq!(b.next_attachment_download().unwrap().0.expect("queued").file_id, file_id);

        // An own row whose kept copy is lost goes back for it too (docs/15 §6.4).
        let kept = "0b".repeat(32);
        let (mut a, _b, _ua, _ub) = dm_pair();
        a.set_attachment_dir(Some(dir.path().to_path_buf()));
        let own = a.stage_attachment(GROUP, staged_meta(), kept.clone()).unwrap();
        std::fs::write(dir.path().join(&kept), b"kept").unwrap();
        a.finish_attachment(own, attachment_meta().locations, NOW + 86_400_000).unwrap().expect("sent");
        assert!(a.recover_attachments().unwrap().is_empty(), "the kept file is there");
        std::fs::remove_file(dir.path().join(&kept)).unwrap();
        assert_eq!(a.recover_attachments().unwrap().len(), 1);
        assert_eq!(a.plan_retry(own).unwrap(), Some(RetryPlan::Download));
    }

    #[test]
    fn retrying_a_failed_download_queues_it_again() {
        let dir = tempfile::tempdir().unwrap();
        let (mut b, seq) = received(dir.path());
        let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
        let (target, _events) = b.next_attachment_download().unwrap();
        let target = target.expect("queued");
        std::fs::write(&target.part_path, b"half").unwrap();

        let events = b.attachment_download_failed(seq, &file_id, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
        assert!(matches!(
            &events[..],
            [ChatEvent::AttachmentState { state, fail_code, .. }]
                if *state == ATTACHMENT_FAILED && *fail_code == ATTACHMENT_FAIL_ALL_RELAYS
        ));
        assert!(!target.part_path.exists(), "no half file stays behind a failed attempt");
        assert!(b.next_attachment_download().unwrap().0.is_none(), "not again by itself");
        assert_eq!(b.plan_retry(seq).unwrap(), Some(RetryPlan::Download));

        let target = b.retry_attachment_download(seq).unwrap().expect("queued again");
        assert_eq!((target.local_seq, target.file_id.as_str()), (seq, file_id.as_str()));
        let att = b.store().chat_get_attachment(seq).unwrap().unwrap();
        assert_eq!((att.transfer_state, att.transferred_bytes, att.fail_code), (ATTACHMENT_DOWNLOADING, 0, 0));
        assert!(matches!(b.retry_attachment_download(seq), Err(ChatError::Malformed)), "not while it downloads");

        // Past its expiry the relays are done with it.
        let events = b.attachment_download_failed(seq, &file_id, ATTACHMENT_FAIL_ALL_RELAYS).unwrap();
        assert_eq!(events.len(), 1);
        let mut meta = attachment_meta();
        meta.expires_at_ms = 1;
        b.store().chat_set_attachment_meta(seq, &meta.encode_to_vec(), NOW).unwrap();
        assert!(matches!(b.retry_attachment_download(seq), Err(ChatError::Malformed)));
        assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state, ATTACHMENT_FAILED);
    }

    #[test]
    fn the_next_upload_fails_one_whose_file_is_gone_and_takes_the_one_after() {
        let dir = tempfile::tempdir().unwrap();
        let (mut a, seq) = staged(dir.path());
        let gone = a.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
        let kept = "0b".repeat(32);
        std::fs::write(dir.path().join(&kept), b"kept").unwrap();
        let after = a.stage_attachment(GROUP, staged_meta(), kept).unwrap();
        std::fs::remove_file(dir.path().join(&gone)).unwrap();

        let (target, events) = a.next_attachment_upload().unwrap();
        assert_eq!(
            events.len(),
            3,
            "two events for the failed row plus one for the row taken: {events:?}"
        );
        assert_eq!(target.expect("the next one").local_seq, after);
        let att = a.store().chat_get_attachment(seq).unwrap().unwrap();
        assert_eq!((att.transfer_state, att.fail_code), (ATTACHMENT_FAILED, ATTACHMENT_FAIL_ALL_RELAYS));
        assert_eq!(
            a.plan_retry(seq).unwrap(),
            Some(RetryPlan::FileGone),
            "nothing left to upload it from"
        );
        assert_eq!(
            a.next_attachment_upload().unwrap().0.map(|t| t.local_seq),
            Some(after),
            "the taken row stays UPLOADING: one job at a time is the caller's business"
        );
    }

    #[test]
    fn a_core_without_an_attachments_directory_downloads_nothing() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let envelope = seal(&mut a, &ChatPayload::attachment(attachment_meta()));
        let seq = message_new(&b.receive_envelope(&envelope).unwrap()).expect("MessageNew");
        assert!(b.next_attachment_download().unwrap().0.is_none());
        assert!(b.recover_attachments().unwrap().is_empty());
        assert_eq!(b.store().chat_get_attachment(seq).unwrap().unwrap().transfer_state, ATTACHMENT_REMOTE);
    }

    #[test]
    fn an_upload_that_cannot_be_sealed_leaves_a_failed_send_whose_file_is_out_there() {
        let dir = tempfile::tempdir().unwrap();
        // The conversation row is seeded (`dm_pair` alone writes none), so
        // the history-clearing call finds the group.
        let (mut a, _b, _ua, ub) = dm_pair();
        seed_row(&a, GROUP, "dm", false, Some(ub));
        a.set_attachment_dir(Some(dir.path().to_path_buf()));
        let file_id = attachment::hex_lower(&[9u8; 32]);
        std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
        let seq = a.stage_attachment(GROUP, attachment_meta(), file_id.clone()).unwrap();
        let now = a.now();
        a.store().chat_set_attachment_state(seq, ATTACHMENT_READY, 300_000, 0, now).unwrap();

        let event = a.attachment_send_failed(seq).unwrap().expect("the row is there");
        assert!(
            matches!(event, ChatEvent::MessageStateChanged { local_seq, state, .. } if local_seq == seq && state == crate::state::STATE_R3),
            "{event:?}"
        );
        assert_eq!(
            a.plan_retry(seq).unwrap(),
            Some(RetryPlan::Send),
            "the file is on the relays: only the message goes again"
        );
        assert!(a.next_attachment_upload().unwrap().0.is_none(), "nothing is uploaded twice");

        a.clear_history(&[GROUP]).unwrap();
        assert!(a.attachment_send_failed(seq).unwrap().is_none(), "no row, no event");
    }

    #[tokio::test]
    async fn a_retry_while_an_upload_holds_the_slot_waits_for_the_next_poll() {
        // Review I1: `start_upload` must not take a slot a transfer still
        // holds — two jobs on one row would deliver it twice. The refused
        // retry keeps the dirty mark, so the next poll offers the row.
        let dir = tempfile::tempdir().unwrap();
        let att = dir.path().join("att");
        let (mut svc, _mnemonic) = ChatService::open_with_attachments(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.path().join("a.db"),
            Some(att.clone()),
        )
        .await
        .unwrap();
        // A group with a route ticket, the way `dm_pair` builds one.
        let core = svc.core_mut();
        let signer = OcnSigner::new(&core.identity.device);
        let credential =
            OcnSigner::credential(&core.identity.root.user_id(), &core.identity.device);
        let route_ids =
            ocn_core::route::derive_route(&GROUP, &[3u8; 32], &core.identity.root.public_key());
        core.mls
            .create_group(&signer, &credential, GROUP, route_ids.route_id, [3u8; 32])
            .expect("create");
        let ticket = ticket_for(&core.identity.root, &core.identity, &route_ids);
        core.mls.set_route_ticket(GROUP, ticket).expect("own ticket");
        seed_row(core, GROUP, "dm", false, None);

        // Row A's upload starts and ends at once (no relays to hand it
        // to), but its slot stays taken until the reports are polled:
        // `upload_running` is what a retry must respect.
        std::fs::write(att.join("0a".repeat(32)), b"kept").unwrap();
        let a_seq = svc
            .core_mut()
            .stage_attachment(GROUP, staged_meta(), "0a".repeat(32))
            .unwrap();
        let (target, _found) = svc.core_mut().next_attachment_upload().unwrap();
        let target = target.expect("the only upload so far");
        svc.transfers.start_upload(svc.handle().sender(), target, vec![]);
        assert!(svc.transfers.upload_running(), "A takes the slot");

        // Row B failed earlier; its retry goes while A holds the slot.
        std::fs::write(att.join("0b".repeat(32)), b"kept b").unwrap();
        let b_seq = svc
            .core_mut()
            .stage_attachment(GROUP, staged_meta(), "0b".repeat(32))
            .unwrap();
        let now = svc.core().now();
        svc.core_mut()
            .store()
            .chat_set_attachment_state(b_seq, ATTACHMENT_FAILED, 0, ATTACHMENT_FAIL_ALL_RELAYS, now)
            .unwrap();
        let relays = vec![RelayInfo {
            peer_id: libp2p::PeerId::random(),
            public_key: [9u8; 32],
            lan: false,
        }];
        let events = svc.retry_message(b_seq, &relays, now).await.expect("retry");
        assert!(
            matches!(
                &events[..],
                [ChatEvent::AttachmentState {
                    local_seq, state, transferred_bytes: 0, fail_code: 0, ..
                }] if *local_seq == b_seq && *state == ATTACHMENT_UPLOADING
            ),
            "{events:?}"
        );
        assert!(svc.transfers.take_dirty(), "the refused row waits for the next poll");
        assert!(svc.transfers.upload_running(), "A keeps the slot");

        // No second job: the only report is A's own failure.
        let mut a_report = None;
        for _ in 0..50 {
            if let Some(report) = svc.transfers.take_report() {
                a_report = Some(report);
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(
            matches!(
                a_report,
                Some(TransferReport::UploadFailed { local_seq, .. }) if local_seq == a_seq
            ),
            "{a_report:?}"
        );
        for _ in 0..10 {
            assert!(
                svc.transfers.take_report().is_none(),
                "B must not run while A holds the slot"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }

        // The slot lets go, and the failed row is queued for a later poll.
        for _ in 0..20 {
            svc.transfers.settle();
            if !svc.transfers.upload_running() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(!svc.transfers.upload_running());
        assert!(
            svc.core_mut()
                .attachment_upload_target(b_seq)
                .unwrap()
                .is_some(),
            "the row goes again on the next poll"
        );
    }

    /// A service over a fresh store with one group that owns a route
    /// ticket and a conversation row — what the attachment calls look up.
    async fn group_service(dir: &std::path::Path) -> ChatService {
        let (mut svc, _phrase) = ChatService::open_with_attachments(
            None,
            ClientConfig { secret: [0; 32], bootstrap: vec![], mdns: false },
            &dir.join("service.db"),
            Some(dir.join("attachments")),
        )
        .await
        .unwrap();
        let core = svc.core_mut();
        let signer = OcnSigner::new(&core.identity.device);
        let credential = OcnSigner::credential(&core.identity.root.user_id(), &core.identity.device);
        let route_ids =
            ocn_core::route::derive_route(&GROUP, &[3u8; 32], &core.identity.root.public_key());
        core.mls
            .create_group(&signer, &credential, GROUP, route_ids.route_id, [3u8; 32])
            .expect("create");
        let ticket = ticket_for(&core.identity.root, &core.identity, &route_ids);
        core.mls.set_route_ticket(GROUP, ticket).expect("own ticket");
        seed_row(core, GROUP, "dm", false, None);
        svc
    }

    /// A SQLite trigger that refuses every state write on one attachment
    /// row, the way a failing disk would.
    fn refuse_writes_on(svc: &ChatService, local_seq: u64) {
        svc.core()
            .store()
            .with_conn(|conn| {
                conn.execute_batch(&format!(
                    "CREATE TRIGGER refuse_the_write BEFORE UPDATE OF transfer_state ON chat_attachments WHEN NEW.local_seq = {local_seq} BEGIN SELECT RAISE(ABORT, 'injected failure'); END;"
                ))
                .map_err(Into::into)
            })
            .unwrap();
    }

    fn drop_refusal(svc: &ChatService) {
        svc.core()
            .store()
            .with_conn(|conn| conn.execute_batch("DROP TRIGGER refuse_the_write;").map_err(Into::into))
            .unwrap();
    }

    fn attachment_state(svc: &ChatService, local_seq: u64) -> i32 {
        svc.core()
            .store()
            .chat_get_attachment(local_seq)
            .unwrap()
            .expect("the attachment row")
            .transfer_state
    }

    #[tokio::test]
    async fn a_progress_report_the_store_refuses_does_not_hide_the_other_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut svc = group_service(dir.path()).await;
        let att = dir.path().join("attachments");
        std::fs::write(att.join("0a".repeat(32)), b"kept a").unwrap();
        std::fs::write(att.join("0b".repeat(32)), b"kept b").unwrap();
        let first = svc
            .core_mut()
            .stage_attachment(GROUP, staged_meta(), "0a".repeat(32))
            .unwrap();
        let second = svc
            .core_mut()
            .stage_attachment(GROUP, staged_meta(), "0b".repeat(32))
            .unwrap();
        // Opening the service marks the rows dirty (the restart recovery's
        // way). Take the mark, so this poll is about the two reports only.
        assert!(svc.transfers.take_dirty());

        // The first row's write fails at the store; the second row's
        // report is queued behind it.
        refuse_writes_on(&svc, first);
        svc.transfers
            .report_for_test(TransferReport::Progress { local_seq: first, transferred_bytes: 100 });
        svc.transfers
            .report_for_test(TransferReport::Progress { local_seq: second, transferred_bytes: 200 });

        // One poll: no error to answer, and the second row's event is in it.
        let events = svc.poll_transfers().await;
        assert!(
            matches!(
                &events[..],
                [ChatEvent::AttachmentState {
                    local_seq,
                    state: ATTACHMENT_UPLOADING,
                    transferred_bytes: 200,
                    fail_code: 0,
                    ..
                }] if *local_seq == second
            ),
            "{events:?}"
        );
        let second_row = svc.core().store().chat_get_attachment(second).unwrap().unwrap();
        assert_eq!(
            (second_row.transfer_state, second_row.transferred_bytes),
            (ATTACHMENT_UPLOADING, 200),
            "the report behind the refused one landed"
        );
        assert_eq!(attachment_state(&svc, first), ATTACHMENT_UPLOADING, "the refused row stays as it was");

        // The refused report is dropped with its warning: the next poll
        // has nothing more to say about either row.
        assert!(svc.poll_transfers().await.is_empty(), "the refused report is not offered again");
        drop_refusal(&svc);
    }

    #[tokio::test]
    async fn a_download_pick_the_store_refuses_stays_waiting_for_the_next_poll() {
        let dir = tempfile::tempdir().unwrap();
        let mut svc = group_service(dir.path()).await;
        // An inbound row waiting in REMOTE, with a fetchable address.
        let meta = attachment_meta();
        let seq = svc
            .core()
            .store()
            .chat_insert_inbound_attachment(
                GROUP,
                [0x21; 32],
                &"0c".repeat(32),
                &meta.encode_to_vec(),
                meta.plain_size,
                &[0x31; 32],
                svc.core().now(),
            )
            .unwrap();
        assert_eq!(attachment_state(&svc, seq), ATTACHMENT_REMOTE);

        // The pick's write — REMOTE -> DOWNLOADING — fails at the store.
        refuse_writes_on(&svc, seq);
        svc.wake_transfers();
        let events = svc.poll_transfers().await;
        assert!(events.is_empty(), "no event comes out of a refused pick: {events:?}");
        assert!(!svc.transfers.download_running(), "no job was started");
        assert_eq!(
            attachment_state(&svc, seq),
            ATTACHMENT_REMOTE,
            "the row is not read as failed while the store refuses it"
        );
        assert!(
            svc.transfers.take_dirty(),
            "the refused pick keeps the dirty mark: the next poll looks again"
        );

        // Still refused: still waiting, still remembered.
        svc.wake_transfers();
        assert!(
            svc.poll_transfers().await.is_empty(),
            "nothing to report while the store still refuses"
        );
        assert_eq!(
            attachment_state(&svc, seq),
            ATTACHMENT_REMOTE,
            "a refused pick leaves the row waiting"
        );

        // The store takes writes again: the next poll picks the row and
        // starts the download, with nothing reported in between.
        drop_refusal(&svc);
        assert!(svc.transfers.take_dirty(), "the refused poll left the mark");
        svc.wake_transfers();
        let events = svc.poll_transfers().await;
        assert!(
            matches!(
                &events[..],
                [ChatEvent::AttachmentState {
                    local_seq,
                    state: ATTACHMENT_DOWNLOADING,
                    transferred_bytes: 0,
                    fail_code: 0,
                    ..
                }] if *local_seq == seq
            ),
            "{events:?}"
        );
        assert!(svc.transfers.download_running(), "the download was started");
        assert_eq!(
            attachment_state(&svc, seq),
            ATTACHMENT_DOWNLOADING,
            "the next poll picks the row once the store takes writes again"
        );
    }

    #[test]
    fn a_resealed_media_row_carries_the_same_bytes() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        for media in [image_media(), sticker_media(), voice_media()] {
            let (seq, _envelope, _ticket) = a.send_media(GROUP, media.clone()).expect("send");
            let row = a.store().chat_get_outbound(seq).unwrap().unwrap();
            let resent = a
                .resend_envelope(&row, NOW + ENVELOPE_FRESH_MS + 1)
                .expect("sealed afresh once stale");
            assert_ne!(resent.message_id, row.message_id, "a fresh seal is a new message");
            let events = b.receive_envelope(&resent).expect("receive");
            let inbound_seq = message_new(&events).expect("MessageNew");
            assert_eq!(b.store().chat_get_media(inbound_seq).unwrap().unwrap().bytes, media.data);
        }
    }

    #[test]
    fn stickers_live_in_their_own_library() {
        let (mut a, mut b, _ua, _ub) = dm_pair();
        let bytes = crate::profile::fixtures::jpeg(200, 120);
        let oversized = crate::profile::fixtures::jpeg(257, 10);
        assert!(
            matches!(
                a.sticker_add("image/jpeg", &oversized, 257, 10),
                Err(ChatError::Media(MediaError::Invalid))
            ),
            "a sticker is at most 256 px"
        );
        let (id, added) = a.sticker_add("image/jpeg", &bytes, 200, 120).unwrap();
        assert!(added);
        let (again, added_again) = a.sticker_add("image/jpeg", &bytes, 200, 120).unwrap();
        assert_eq!((again, added_again), (id, false), "deduplicated by digest");
        assert_eq!(a.sticker_list().unwrap().len(), 1);
        assert_eq!(a.sticker_data(id).unwrap(), Some((bytes.clone(), "image/jpeg".into())));

        let (seq, envelope, _ticket) = a.send_sticker(GROUP, id).expect("send");
        assert_eq!(a.store().chat_get_media(seq).unwrap().unwrap().kind, media_kind::STICKER);
        let events = b.receive_envelope(&envelope).unwrap();
        let inbound_seq = message_new(&events).expect("MessageNew");
        assert_eq!(b.store().chat_get_media(inbound_seq).unwrap().unwrap().bytes, bytes);

        assert!(a.sticker_remove(id).unwrap());
        assert!(!a.sticker_remove(id).unwrap());
        assert!(matches!(a.send_sticker(GROUP, id), Err(ChatError::NotFound)));
        assert!(a.media_data(seq).unwrap().is_some(), "the sent sticker message keeps its bytes");
    }

    #[test]
    fn media_data_answers_an_attachment_thumb_and_only_a_ready_original_reads_as_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let (b, seq) = received(dir.path());
        let file_id = b.store().chat_get_attachment(seq).unwrap().unwrap().file_id;
        std::fs::write(dir.path().join(&file_id), b"finished").unwrap();
        b.store()
            .chat_set_attachment_state(seq, ATTACHMENT_READY, 9, 0, NOW)
            .unwrap();
        // docs/15 §7.1 `media_data`: the thumb rides whatever the transfer state.
        assert_eq!(
            b.media_data(seq).unwrap(),
            Some((vec![0xff, 0xd8, 0xff], "image/jpeg".into()))
        );
        assert_eq!(
            b.attachment_original(seq).unwrap(),
            None,
            "a plain file has no original to view"
        );
        assert_eq!(b.media_data(seq + 9).unwrap(), None, "no such row");

        let (mut a, _b, _ua, _ub) = dm_pair();
        let dir = tempfile::tempdir().unwrap();
        a.set_attachment_dir(Some(dir.path().to_path_buf()));
        let mut meta = staged_meta();
        meta.kind = attachment_kind::ORIGINAL;
        let file_id = "0c".repeat(32);
        std::fs::write(dir.path().join(&file_id), b"kept").unwrap();
        let own = a.stage_attachment(GROUP, meta, file_id.clone()).unwrap();
        assert_eq!(a.attachment_original(own).unwrap(), None, "not READY yet");
        a.store()
            .chat_set_attachment_state(own, ATTACHMENT_READY, 4, 0, NOW)
            .unwrap();
        assert_eq!(a.attachment_original(own).unwrap(), Some(b"kept".to_vec()));

        std::fs::remove_file(dir.path().join(&file_id)).unwrap();
        let err = a.attachment_original(own).unwrap_err();
        assert!(
            matches!(err, ChatError::AttachmentFileGone),
            "READY but off the disk: {err:?}"
        );
    }
}
