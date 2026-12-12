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
mod tests;
