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

    /// R5: our commit no relay confirmed yet goes out again.
    fn resend_pending_commit(&mut self, group_id: [u8; 32]) {
        match self.mls.pending_commit(group_id) {
            Ok(Some(commit)) => self.pending_envelopes.push(commit),
            Ok(None) => {}
            Err(err) => tracing::warn!(group_id = %hex_preview(&group_id), error = ?err, "the pending commit was not re-sent this tick"),
        }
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
            .finish()
    }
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

mod attachments;
mod error;
mod inbound;
mod routes;
mod send;
mod service;
mod service_send;
mod service_sync;
mod tickets;
mod timeline;

pub use error::{ContactDeleted, ChatError};
use send::{hex_preview, payload_hash};
pub use service::{RelayView};
use service::{invite_resend_interval};
pub use service_send::{SubmitVerdict, classify_round, ticket_answers_only, SubmitOutcome};
pub use service_sync::{RelayPull, GapResolveSummary};
pub use timeline::{session_fingerprint_of, AttachmentView, TimelineItem, GroupInviteView, SystemView, display_name_for};
use timeline::{attachment_row_view, credential_owner};

#[cfg(test)]
mod tests;
