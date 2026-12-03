//! MlsService — conversation orchestration over `ClientStore` (spec §3.2-§3.3).
//!
//! Owns one live `MlsConversation` per group, persists a snapshot after every
//! mutation, and dispatches inbound envelopes per message type with
//! future-epoch buffering. Wire content is always checked: every decode of
//! attacker-reachable bytes is `Err` or `Handled::Ignored`, never a panic.

use std::collections::HashMap;

use ocn_core::envelope::{build_envelope, verify_envelope};
use ocn_core::mls::{
    key_package_hash, key_package_init_key, open_welcome_pack, seal_welcome_pack, snapshot,
    arbiter::{decide as arbiter_decide, CommitCandidate, Verdict},
    ConversationError, ConversationEvent, CredentialWithKey, KeyPackage, MlsConversation,
    MlsProvider, OcnSigner, PreparedKeyPackage,
};
use ocn_proto::v1::MessageEnvelopeBody;
use ocn_proto::v1::{
    GroupAdmissionTicket, GroupAdmissionTicketClaims, MessageEnvelope, MessageType, ProtocolVersion,
};
use ocn_core::group_control::{parse_group_control, GroupControlPayload, MemberTicketBinding};
use ocn_core::identity::RootIdentity;
use ocn_core::ticket::member_ticket;
use prost::Message as _;

use crate::store::{
    BusinessMessageRecord, ClientStore, ClientStoreError, DedupRecord, MlsConversationRecord,
    MlsConversationStatus, MlsPendingRecord,
};

/// TTL for dedup rows written by this service (7 days, matching relay-side
/// replay windows).
const DEDUP_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// `current_route_ticket`'s error when the group has no cached ticket at
/// all — matched where a caller tolerates the absence.
const NO_CACHED_TICKET: &str = "no cached route ticket for the commit envelope";

/// Which pending table a buffered envelope belongs in. Commits are the 4.3
/// arbiter's candidate source; drain replays decryption rows only.
enum BufferTable {
    Commits,
    Decryption,
}

pub struct MlsService {
    store: ClientStore,
    groups: HashMap<[u8; 32], LiveGroup>,
    /// This device's Welcome-pack decryption keys, one per pre-generated
    /// KeyPackage, each with its package hash. Restored from the store on
    /// open (2026-11-29 §7.8), so a pending application survives a
    /// restart; a pack names its package only inside the ciphertext, so
    /// opening tries each key.
    init_sks: Vec<([u8; 32], Vec<u8>)>,
    /// Test-only fault injection: a countdown — the N-th snapshot flush on
    /// this service fails with an injected store error (`set(1)` fails the
    /// very next flush; `set(3)` lets two flushes through and fails the
    /// third). Compiles away in release builds; per-instance so parallel
    /// tests cannot interfere.
    #[cfg(test)]
    flush_failpoint: std::cell::Cell<u32>,
}

/// A membership change this device proposed whose commit may need
/// re-proposal after losing an arbitration (spec §4.2). Stored per group
/// with the base epoch of the commit that carried it, so a stale action is
/// dropped once the group advances past that generation. RemoveMembers and
/// SelfUpdate re-proposal lands with task 4.4 (the underlying conversation
/// APIs do not exist yet).
#[derive(Debug, Clone, PartialEq)]
pub enum PendingAdminAction {
    AddMembers(Vec<KeyPackage>),
    RemoveMembers(Vec<u32>),
    SelfUpdate,
}

struct LiveGroup {
    provider: MlsProvider,
    conversation: MlsConversation,
    route_id: [u8; 32],
    group_route_key: [u8; 32],
    /// Encoded commit bytes of our own latest membership mutation, for
    /// broadcast to members that missed it.
    last_commit_payload: Option<Vec<u8>>,
    /// Full envelope of this device's latest commit — the caller broadcasts
    /// it, and its message_id is the arbiter pin (spec §4.1).
    last_commit_envelope: Option<MessageEnvelope>,
    /// Ticket used for the latest membership mutation (re-proposal reuses
    /// it — the service never holds a signer, but a ticket is plain data).
    last_ticket: Option<GroupAdmissionTicket>,
    /// The pending admin action with the base epoch of the commit carrying
    /// it. Cleared when consumed by a re-proposal, or stale-dropped when the
    /// group advances past its generation (spec §4.2).
    pending_action: Option<(u64, PendingAdminAction)>,
    /// Welcome packs produced by the latest re-proposal as (key package
    /// hash, pack); drained via [`MlsService::take_pending_welcome_packs`].
    pending_packs: Vec<([u8; 32], Vec<u8>)>,
    /// Dual-track transition state persisted on the conversation row
    /// (canonical live-value semantics: route_id/group_route_key above are
    /// ALREADY the new values while a transition is active).
    route_id_old: [u8; 32],
    route_ticket_new: Option<Vec<u8>>,
    transition_deadline_ms: u64,
    /// Set while route_id_old is non-empty: the dual-track window state.
    transition: Option<RouteTransition>,
    /// GROUP_CONTROL plaintext decrypted but not yet installed
    /// (memory-only — a restart loses it; recovery is a control re-send).
    staged_control: Option<GroupControlPayload>,
    /// Rotation armed by `kick`, consumed by `group_control_envelope`
    /// (memory-only — see the struct doc).
    pending_rotation: Option<PendingRotation>,
}

/// Persisted dual-track window (spec §5.2); canonical live-value semantics:
/// while `Some`, the live route/key columns already hold the NEW values.
#[derive(Debug, Clone, PartialEq)]
struct RouteTransition {
    route_id_old: [u8; 32],
    deadline_ms: u64,
}

/// Result of `apply_group_control` (spec §5.1 step 4 install).
#[derive(Debug, Clone, PartialEq)]
pub struct RouteTransitionState {
    pub route_id_old: [u8; 32],
    pub route_id_new: [u8; 32],
    pub switch_deadline_ms: u64,
}

/// Which route(s) resolve a group right now (spec §5.2 dual track).
/// Judgment is LAZY: the caller passes `now_ms`; no internal timers. A
/// window past its deadline reports `NewOnly` even before
/// `retire_old_route` runs — resolution itself still honors the old route
/// until retirement actually clears it.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutePhase {
    /// No transition installed; only the live route resolves.
    OldOnly,
    /// Dual-track window: both routes resolve until the deadline.
    DualTrack {
        route_id_old: [u8; 32],
        route_id_new: [u8; 32],
        switch_deadline_ms: u64,
    },
    /// Transition installed and retired (or past deadline): only the new
    /// route resolves.
    NewOnly,
}

/// Result of `kick`: the commit to broadcast plus the rotation parameters
/// the caller needs for the follow-up `group_control_envelope` call.
#[derive(Debug, Clone)]
pub struct KickPrepared {
    /// Base-epoch commit, pinned by this device.
    pub commit_envelope: MessageEnvelope,
    pub route_id_new: [u8; 32],
    pub switch_deadline_ms: u64,
}

/// Result of `kick_and_rotate` / `rotate_route` (V1.2 spec §5.2 / §5.4):
/// what the caller broadcasts, and the window this device installed.
#[derive(Debug, Clone)]
pub struct RotationOutcome {
    /// The removal commit, to broadcast on the LIVE route. None for a
    /// rotation without a removal.
    pub commit_envelope: Option<MessageEnvelope>,
    /// GROUP_CONTROL at the current epoch, to broadcast on the OLD route.
    pub control_envelope: MessageEnvelope,
    /// The window this device has already installed locally: `route_id_new`
    /// is this device's live route from now on, `route_id_old` keeps
    /// resolving until `switch_deadline_ms` (`retire_old_route` closes it).
    pub transition: RouteTransitionState,
}

/// Where a removal commit's Remove proposals come from (V1.2 spec §5.1 /
/// R26): a kick adds its own Remove proposals; a covering commit consumes
/// the leave proposals already queued in the proposal store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RemovalKind {
    /// `remove_members`: this device's own Remove proposals.
    Own,
    /// `commit_pending_removals`: covers queued leave proposals; every
    /// victim leaf must have one queued, or this fails before any state
    /// changes.
    Covering,
}

/// Memory-only rotation state between `kick` and `group_control_envelope`
/// (ruling: the old group keeps WORKING on the old route if the admin
/// restarts before sending; a re-kick re-rotates).
#[derive(Debug, Clone)]
struct PendingRotation {
    route_key_new: [u8; 32],
    deadline_ms: u64,
    /// Draft bindings captured at kick time; refreshed at control build
    /// time. May be empty after a restart rebuild.
    tickets: Vec<MemberTicketBinding>,
    epoch_min: u64,
}

/// Outcome of decrypting + parsing a GROUP_CONTROL ciphertext.
enum ControlStage {
    /// Parsed and held in `staged_control`.
    Staged,
    /// State advanced (ratchet consumed) but nothing staged (garbage).
    Consumed,
    /// Decrypt failed (the victim): no state change.
    Rejected,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DeliveredMessage {
    pub sender: ocn_core::mls::OcnMember,
    pub payload: Vec<u8>,
}

/// What one applied commit did to the membership (V1.2 spec §5.1).
#[derive(Debug, Clone, PartialEq)]
pub struct CommitEffect {
    pub epoch: u64,
    pub joined: Vec<ocn_core::mls::OcnMember>,
    pub removed: Vec<ocn_core::mls::OcnMember>,
    /// The leaf that signed the commit, looked up in the PRE-commit tree.
    pub author: Option<ocn_core::mls::OcnMember>,
    /// The removed members whose own proposal the commit covered — a leave,
    /// not a kick (R26).
    pub left: Vec<ocn_core::mls::OcnMember>,
}

/// What one `drain_tracked` pass replayed (V1.2 spec §5.3).
#[derive(Debug, Default, PartialEq)]
pub struct DrainOutcome {
    /// Application messages replayed, with their outer envelopes: the
    /// chat layer needs `message_id` to land the row.
    pub delivered: Vec<(MessageEnvelope, DeliveredMessage)>,
    /// Commits applied by this pass (the caller owes each a system row).
    pub commits: Vec<CommitEffect>,
    /// GROUP_CONTROL rows that decrypted and were staged.
    pub controls: usize,
    /// A buffered commit with a smaller id overwrote ours (spec §4.1).
    pub rolled_back: bool,
}

/// TTL of MLS handshake envelopes (V1.2 spec §5.0, ruling D1): commits,
/// external joins and route controls stay a week on the relays so a member
/// offline for a day still finds the epoch it missed. Application
/// messages keep their 600 s.
pub const HANDSHAKE_TTL_SECONDS: u32 = 604_800;

#[derive(Debug, Clone, PartialEq)]
pub enum Handled {
    Delivered {
        group_id: [u8; 32],
        message: DeliveredMessage,
    },
    CommitApplied {
        group_id: [u8; 32],
        epoch: u64,
        joined: Vec<ocn_core::mls::OcnMember>,
        removed: Vec<ocn_core::mls::OcnMember>,
        author: Option<ocn_core::mls::OcnMember>,
        left: Vec<ocn_core::mls::OcnMember>,
    },
    /// A member-authored proposal was validated and queued; it will be
    /// consumed by the next commit. `removes_self` marks a Remove proposal
    /// on the proposer's own leaf — the MLS way of leaving a group (R26).
    ProposalQueued {
        group_id: [u8; 32],
        proposer: ocn_core::mls::OcnMember,
        removes_self: bool,
    },
    /// A conflicting commit with a smaller id overwrote ours (spec §4.1 +
    /// §2.5): the group rolled back to E and re-applied the winner, now at
    /// E+1. If a PendingAdminAction was consumed, the caller MUST invoke
    /// `repropose_pending` to re-commit the change at E+1 -> E+2.
    RolledBack {
        group_id: [u8; 32],
        epoch: u64,
    },
    /// Future-epoch message parked in the buffer; the caller should sync and
    /// drain after the missing commit lands.
    Buffered,
    JoinCompleted {
        group_id: [u8; 32],
        epoch: u64,
    },
    /// GROUP_CONTROL received and STAGED (payload held in memory); the
    /// caller installs it with `apply_group_control`.
    GroupControl {
        group_id: [u8; 32],
        epoch: u64,
    },
    /// Stale epoch, duplicate envelope, or unhandled type.
    Ignored,
}

#[derive(Debug)]
pub enum ServiceError {
    UnknownGroup,
    NotActive,
    Store(ClientStoreError),
    Mls(ConversationError),
    Proto(prost::DecodeError),
    /// Envelope failed signature/message_id verification.
    BadEnvelope,
    /// The group's route key was never received (external joiner) — the
    /// operation needs it (e.g. inviting seals it into the Welcome pack).
    NoRouteKey,
}

impl From<ClientStoreError> for ServiceError {
    fn from(e: ClientStoreError) -> Self {
        Self::Store(e)
    }
}

impl From<ConversationError> for ServiceError {
    fn from(e: ConversationError) -> Self {
        Self::Mls(e)
    }
}

impl From<prost::DecodeError> for ServiceError {
    fn from(e: prost::DecodeError) -> Self {
        Self::Proto(e)
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

impl MlsService {
    pub fn open(store: ClientStore) -> Result<Self, ServiceError> {
        // Welcome-pack keys of pre-generated packages (2026-11-29 §7.8):
        // restored before any Welcome can arrive.
        let init_sks = store
            .mls_list_key_package_secrets()?
            .into_iter()
            .map(|(hash, sk)| {
                Ok((
                    <[u8; 32]>::try_from(hash.as_slice())
                        .map_err(|_| ClientStoreError::InvalidIdentifier)?,
                    sk,
                ))
            })
            .collect::<Result<Vec<_>, ClientStoreError>>()?;
        let mut service = Self {
            store,
            groups: HashMap::new(),
            init_sks,
            #[cfg(test)]
            flush_failpoint: std::cell::Cell::new(0),
        };
        service.clear_undecodable_pending_commits()?;
        service.reload_active()?;
        Ok(service)
    }

    /// Task 6 review minor: a group listed by `groups_with_pending_commit`
    /// whose stored envelope no longer decodes would be skipped by the
    /// resend tick forever — clear such columns at reopen instead.
    fn clear_undecodable_pending_commits(&mut self) -> Result<(), ServiceError> {
        for group_id in self.store.mls_list_pending_commit_groups()? {
            if let Some(bytes) = self.store.mls_pending_commit_envelope(group_id)? {
                if MessageEnvelope::decode(bytes.as_slice()).is_err() {
                    self.store.mls_set_pending_commit_envelope(group_id, None)?;
                }
            }
        }
        Ok(())
    }

    /// Borrow of the store this service owns (spec M5.1 Ruling 2, a' form).
    /// Chat-domain tables live in the SAME store; ChatService reads chat
    /// rows through this borrow. Write transactions for MLS state still
    /// flow through `flush`; chat-table writes go through the ChatService
    /// layer using the same connection.
    pub fn store(&self) -> &ClientStore {
        &self.store
    }

    /// Apply a CacheSyncResponse into the owned store (spec M5.3 R9): the
    /// mutable borrow stays inside ocn-client; callers never see
    /// &mut ClientStore. merge_sync_response does the cursor + page work.
    pub fn apply_sync(
        &mut self,
        relay_id: &[u8; 32],
        route_id: &[u8; 32],
        response: &ocn_proto::v1::CacheSyncResponse,
        now_ms: u64,
    ) -> Result<crate::merge::MergeSummary, ServiceError> {
        crate::merge::merge_sync_response(&mut self.store, relay_id, route_id, response, now_ms)
            .map_err(ServiceError::Store)
    }

    /// Restart path with the Welcome-pack keys the caller persisted
    /// alongside the store. Tests only: the product reloads them in `open`.
    pub fn new_with_secrets(
        store: ClientStore,
        init_sks: Vec<([u8; 32], Vec<u8>)>,
    ) -> Result<Self, ServiceError> {
        let mut service = Self {
            store,
            groups: HashMap::new(),
            init_sks,
            #[cfg(test)]
            flush_failpoint: std::cell::Cell::new(0),
        };
        service.clear_undecodable_pending_commits()?;
        service.reload_active()?;
        Ok(service)
    }

    /// Reload every active conversation from its latest snapshot row.
    fn reload_active(&mut self) -> Result<(), ServiceError> {
        for record in self.store.mls_list_conversations()? {
            if record.status != MlsConversationStatus::Active {
                continue;
            }
            let Some((_epoch, bytes)) = self.store.mls_load_latest_snapshot(&record.group_id)? else {
                // Row without a snapshot cannot be reloaded; skip rather than
                // fail the whole service (it was never fully landed).
                continue;
            };
            let provider = provider_from_snapshot(&bytes)?;
            let conversation =
                MlsConversation::load(&provider, conv_id(&record.group_id)?).map_err(ServiceError::from)?;
            // Canonical live-value semantics: non-empty route_id_old marks a
            // dual-track window; the live columns already hold the NEW values.
            let route_id_old_restored: [u8; 32] =
                record.route_id_old.as_slice().try_into().unwrap_or([0u8; 32]);
            let transition_restored = if record.route_id_old.is_empty() {
                None
            } else {
                Some(RouteTransition {
                    route_id_old: route_id_old_restored,
                    deadline_ms: record.transition_deadline_ms,
                })
            };
            let group_id: [u8; 32] = record.group_id.as_slice().try_into().unwrap_or([0u8; 32]);
            self.groups.insert(group_id, LiveGroup {
                provider,
                conversation,
                route_id: record.route_id.try_into().unwrap_or([0u8; 32]),
                group_route_key: record.group_route_key.try_into().unwrap_or([0u8; 32]),
                last_commit_payload: None,
                // R5: an unconfirmed own commit outlives a restart — the
                // tick resends it until `note_accepted` clears the column.
                last_commit_envelope: self
                    .store
                    .mls_pending_commit_envelope(group_id)
                    .ok()
                    .flatten()
                    .and_then(|bytes| MessageEnvelope::decode(bytes.as_slice()).ok()),
                pending_action: None,
                pending_packs: Vec::new(),
                route_ticket_new: record.route_ticket_new.clone(),
                transition_deadline_ms: record.transition_deadline_ms,
                route_id_old: route_id_old_restored,
                transition: transition_restored,
                // Encoded ticket column (restart fix, acceptance ③): a
                // service reopen must be able to send immediately.
                last_ticket: record
                    .last_ticket
                    .as_deref()
                    .and_then(|bytes| GroupAdmissionTicket::decode(bytes).ok()),
                staged_control: None,
                pending_rotation: None,
            });
        }
        Ok(())
    }

    // --- read accessors (tests + callers) ---

    pub fn epoch(&self, group_id: [u8; 32]) -> Result<u64, ServiceError> {
        Ok(self.live(group_id)?.conversation.epoch())
    }

    pub fn conversation_row(
        &self,
        group_id: &[u8; 32],
    ) -> Result<Option<MlsConversationRecord>, ServiceError> {
        Ok(self.store.mls_get_conversation(group_id)?)
    }

    pub fn conversation_rows(&self) -> Result<Vec<MlsConversationRecord>, ServiceError> {
        Ok(self.store.mls_list_conversations()?)
    }

    pub fn latest_snapshot_bytes(&self, group_id: [u8; 32]) -> Result<Option<Vec<u8>>, ServiceError> {
        Ok(self.store.mls_load_latest_snapshot(&group_id)?.map(|(_, b)| b))
    }

    pub fn business_row_count(&self, message_id: &[u8; 32]) -> Result<i64, ServiceError> {
        Ok(self.store.count_business_messages(message_id)?)
    }

    /// Export the group's GroupInfo (with ratchet tree) for external joins.
    pub fn export_group_info_bytes(
        &self,
        signer: &OcnSigner<'_>,
        group_id: [u8; 32],
    ) -> Result<Vec<u8>, ServiceError> {
        let live = self.live(group_id)?;
        Ok(live
            .conversation
            .export_group_info_bytes(&live.provider, signer)?)
    }

    /// Encoded commit bytes of our own latest membership mutation (invite or
    /// external join), for broadcast to members that missed it.
    pub fn last_commit_payload(&self, group_id: [u8; 32]) -> Result<Vec<u8>, ServiceError> {
        self.live(group_id)?
            .last_commit_payload
            .clone()
            .ok_or(ServiceError::UnknownGroup)
    }

    /// Full envelope of this device's latest commit, for members that missed
    /// it. `None` before the first own commit (its message_id is the pin).
    pub fn last_commit_envelope(
        &self,
        group_id: [u8; 32],
    ) -> Result<Option<MessageEnvelope>, ServiceError> {
        Ok(self.live(group_id)?.last_commit_envelope.clone())
    }

    /// Re-propose the pending admin action at the current epoch (spec §4.2):
    /// after a lost arbitration the caller invokes this with its signer
    /// (the service never holds one). Generates ONE commit advancing
    /// E -> E+1 with all pending members, pins it, and stores the sealed
    /// Welcome packs (drain via [`MlsService::take_pending_welcome_packs`]).
    /// `Ok(None)` when nothing is pending.
    pub fn repropose_pending(
        &mut self,
        signer: &OcnSigner<'_>,
        group_id: [u8; 32],
    ) -> Result<Option<MessageEnvelope>, ServiceError> {
        let (_action_base, action) = match self.live(group_id)?.pending_action.clone() {
            Some(pending) => pending,
            None => return Ok(None),
        };
        // The re-proposed commit envelope rides the LIVE route; the ticket
        // must match (relay route-vs-ticket gate).
        let ticket = self.current_route_ticket(group_id)?;
        if self.live(group_id)?.group_route_key == [0u8; 32] {
            return Err(ServiceError::NoRouteKey);
        }
        let base = self.live(group_id)?.conversation.epoch();
        enum Repro {
            Add(Vec<KeyPackage>),
            Commit(Vec<u8>),
        }
        let repro = match action {
            PendingAdminAction::AddMembers(kps) => {
                // Only re-add members the rollback actually removed; a
                // package whose owner is already in the tree would fail
                // OpenMLS validation. If nothing is absent, the change
                // already stands — consume the stale action and no-op
                // (spec §4.2 lifecycle).
                let kps = {
                    let live = self.live(group_id)?;
                    live.conversation.filter_absent_key_packages(&kps)
                };
                if kps.is_empty() {
                    self.live_mut(group_id)?.pending_action = None;
                    return Ok(None);
                }
                Repro::Add(kps)
            }
            PendingAdminAction::RemoveMembers(victims) => {
                // Drop victims the tree no longer contains (already
                // re-landed or never landed); if none remain, the change
                // already stands — consume and no-op.
                let present: Vec<u32> = {
                    let in_tree: Vec<u32> = self
                        .live(group_id)?
                        .conversation
                        .members()?
                        .into_iter()
                        .map(|m| m.leaf_index)
                        .collect();
                    victims.into_iter().filter(|v| in_tree.contains(v)).collect()
                };
                if present.is_empty() {
                    self.live_mut(group_id)?.pending_action = None;
                    return Ok(None);
                }
                let leaves: Vec<ocn_core::mls::LeafNodeIndex> = present
                    .iter()
                    .map(|v| ocn_core::mls::LeafNodeIndex::new(*v))
                    .collect();
                let (commit, _tree) = {
                    let live = self.live_mut(group_id)?;
                    live.conversation
                        .remove_members(&live.provider, signer, &leaves)?
                };
                // The rotation rides the re-proposal: its target epoch moves
                // to the re-proposed commit's epoch (group_control_envelope
                // must be callable on the converged lineage, spec §5.4).
                if let Some(rot) = self
                    .live_mut(group_id)?
                    .pending_rotation
                    .as_mut()
                {
                    rot.epoch_min = base + 1;
                }
                Repro::Commit(commit)
            }
            PendingAdminAction::SelfUpdate => {
                let commit = {
                    let live = self.live_mut(group_id)?;
                    live.conversation
                        .self_update_commit(&live.provider, signer)?
                };
                Repro::Commit(commit)
            }
        };
        match repro {
            Repro::Add(key_packages) => {
                let (commit, welcome, tree) = {
                    let live = self.live_mut(group_id)?;
                    let pack = live
                        .conversation
                        .add_members(&live.provider, signer, &key_packages)?;
                    live.last_commit_payload = Some(pack.0.clone());
                    pack
                };
                // One HPKE-sealed pack per re-invited member (same Welcome,
                // per-key seal).
                let mut packs: Vec<([u8; 32], Vec<u8>)> = Vec::with_capacity(key_packages.len());
                {
                    let live = self.live(group_id)?;
                    for kp in &key_packages {
                        let recipient = key_package_init_key(kp)?;
                        let hash = key_package_hash(&live.provider, kp)?;
                        packs.push((hash, seal_welcome_pack(
                            &live.provider,
                            &welcome,
                            &tree,
                            &recipient,
                            live.group_route_key,
                            hash,
                            &ticket,
                        )?));
                    }
                }
                let envelope = self.handshake_envelope(signer, group_id, base, commit, MessageType::MlsCommit, &ticket)?;
                {
                    let live = self.live_mut(group_id)?;
                    live.last_commit_envelope = Some(envelope.clone());
                    live.pending_action = None;
                    live.pending_packs = packs;
                }
                self.flush(group_id, Some(&envelope.message_id), None)?;
                Ok(Some(envelope))
            }
            Repro::Commit(commit) => {
                let envelope = self.handshake_envelope(signer, group_id, base, commit, MessageType::MlsCommit, &ticket)?;
                {
                    let live = self.live_mut(group_id)?;
                    live.last_commit_envelope = Some(envelope.clone());
                    live.pending_action = None;
                }
                self.flush(group_id, Some(&envelope.message_id), None)?;
                Ok(Some(envelope))
            }
        }
    }

    /// Drain the Welcome packs produced by the latest re-proposal.
    pub fn take_pending_welcome_packs(
        &mut self,
        group_id: [u8; 32],
    ) -> Result<Vec<Vec<u8>>, ServiceError> {
        Ok(self
            .take_pending_welcome_packs_with_hash(group_id)?
            .into_iter()
            .map(|(_, pack)| pack)
            .collect())
    }

    /// As `take_pending_welcome_packs`, keeping each pack's key package
    /// hash: the chat layer finds the applicant by it (V1.2 spec §5.4,
    /// ruling R11).
    #[allow(clippy::type_complexity)]
    pub fn take_pending_welcome_packs_with_hash(
        &mut self,
        group_id: [u8; 32],
    ) -> Result<Vec<([u8; 32], Vec<u8>)>, ServiceError> {
        Ok(std::mem::take(&mut self.live_mut(group_id)?.pending_packs))
    }

    /// Read-only epoch authenticator (spec §4.4): members that applied the
    /// same commits share it byte-for-byte.
    pub fn epoch_authenticator(&self, group_id: [u8; 32]) -> Result<Vec<u8>, ServiceError> {
        Ok(self.live(group_id)?.conversation.epoch_authenticator()?)
    }

    /// The group's members as OCN identity pairs (user id and device
    /// key). Read-only; a group this service does not hold is
    /// `UnknownGroup`.
    pub fn members(
        &self,
        group_id: [u8; 32],
    ) -> Result<Vec<ocn_core::mls::OcnMember>, ServiceError> {
        Ok(self.live(group_id)?.conversation.members()?)
    }

    fn live(&self, group_id: [u8; 32]) -> Result<&LiveGroup, ServiceError> {
        self.groups.get(&group_id).ok_or(ServiceError::UnknownGroup)
    }

    fn live_mut(&mut self, group_id: [u8; 32]) -> Result<&mut LiveGroup, ServiceError> {
        self.groups.get_mut(&group_id).ok_or(ServiceError::UnknownGroup)
    }

    // --- send path (spec §3.2 top) ---

    pub fn create_group(
        &mut self,
        signer: &OcnSigner<'_>,
        credential: &CredentialWithKey,
        group_id: [u8; 32],
        route_id: [u8; 32],
        group_route_key: [u8; 32],
    ) -> Result<(), ServiceError> {
        let provider = MlsProvider::new();
        let conversation = MlsConversation::create(&provider, signer, credential, group_id)?;
        let snapshot_bytes = snapshot::serialize(provider.storage());
        let record = MlsConversationRecord {
            group_id: group_id.to_vec(),
            route_id: route_id.to_vec(),
            group_route_key: group_route_key.to_vec(),
            current_epoch: conversation.epoch(),
            applied_commit_id: None,
            status: MlsConversationStatus::Active,
            created_at_ms: now_ms(),
    route_id_old: Vec::new(),
            route_ticket_new: None,
            transition_deadline_ms: 0,
            last_ticket: None,
        };
        self.store
            .mls_open_conversation(&record, conversation.epoch(), &snapshot_bytes)?;
        self.groups.insert(group_id, LiveGroup {
            provider,
            conversation,
            route_id,
            group_route_key,
            last_commit_payload: None,
            last_commit_envelope: None,
            last_ticket: None,
            pending_action: None,
            pending_packs: Vec::new(),
            route_id_old: [0u8; 32],
            route_ticket_new: None,
            transition_deadline_ms: 0,
            transition: None,
            staged_control: None,
            pending_rotation: None,
        });
        Ok(())
    }

    /// Encrypt + flush snapshot (+ optional business row) in one store txn.
    /// Returns the mls_payload; the caller builds the envelope or uses
    /// [`MlsService::send_envelope`].
    pub fn send_application(
        &mut self,
        signer: &OcnSigner<'_>,
        group_id: [u8; 32],
        payload: &[u8],
        business: Option<&BusinessMessageRecord>,
    ) -> Result<Vec<u8>, ServiceError> {
        let mls_payload = {
            let live = self.live_mut(group_id)?;
            live.conversation
                .encrypt_application(&live.provider, signer, payload)?
        };
        self.flush(group_id, None, business)?;
        Ok(mls_payload)
    }

    /// Full sender path: encrypt, flush, and wrap in a signed envelope.
    pub fn send_envelope(
        &mut self,
        signer: &OcnSigner<'_>,
        group_id: [u8; 32],
        payload: &[u8],
        ticket: &GroupAdmissionTicket,
        business: Option<&BusinessMessageRecord>,
    ) -> Result<MessageEnvelope, ServiceError> {
        let mls_payload = self.send_application(signer, group_id, payload, business)?;
        let epoch = self.epoch(group_id)?;
        let body = self.application_body(signer, group_id, epoch, mls_payload)?;
        Ok(build_envelope(signer.device(), &body, ticket.clone()))
    }

    fn application_body(
        &self,
        signer: &OcnSigner<'_>,
        group_id: [u8; 32],
        epoch: u64,
        mls_payload: Vec<u8>,
    ) -> Result<ocn_proto::v1::MessageEnvelopeBody, ServiceError> {
        let live = self.live(group_id)?;
        Ok(ocn_proto::v1::MessageEnvelopeBody {
            version: Some(ProtocolVersion {
                major: 1,
                minor: 0,
                patch: 0,
            }),
            route_id: live.route_id.to_vec(),
            sender_peer_id: peer_id_bytes(&signer.device().public_key()),
            sender_device_id: signer.device().public_key().to_vec(),
            epoch,
            message_type: MessageType::MlsApplication as i32,
            created_at_ms: now_ms(),
            ttl_seconds: 600,
            mls_payload,
            sender_card: Vec::new(),
        })
    }

    // --- invite plumbing (spec §3.3) ---

    pub fn prepare_key_package(
        &mut self,
        signer: &OcnSigner<'_>,
        credential: &CredentialWithKey,
    ) -> Result<PreparedKeyPackage, ServiceError> {
        let prepared = ocn_core::mls::generate_key_package(signer, credential)?;
        self.store
            .mls_put_key_package(&prepared.hash, &prepared.snapshot, now_ms())?;
        // The init secret goes to disk with the package (2026-11-29 §7.8):
        // every pre-generated package answers a Welcome after a restart.
        self.store
            .mls_put_key_package_secret(&prepared.hash, &prepared.init_sk)?;
        self.init_sks.push((prepared.hash, prepared.init_sk.clone()));
        Ok(prepared)
    }

    /// Withdraw a pre-generated KeyPackage (spec 2026-11-29 §7.7): its
    /// Welcome can no longer be opened, and neither row remains. A hash
    /// that is not a prepared package is refused with a store error.
    pub fn discard_key_package(&mut self, key_package_hash: [u8; 32]) -> Result<(), ServiceError> {
        if let Some(idx) = self
            .init_sks
            .iter()
            .position(|(hash, _)| *hash == key_package_hash)
        {
            self.init_sks.swap_remove(idx);
        }
        match self.store.mls_take_key_package(&key_package_hash)? {
            Some(_) => Ok(()),
            None => {
                // The package row is gone; the secret must not outlive it.
                self.store.mls_delete_key_package_secret(&key_package_hash)?;
                Err(ServiceError::Store(ClientStoreError::InvalidIdentifier))
            }
        }
    }

    /// Inviter side: add the member, seal the Welcome pack
    /// `{welcome, tree, group_route_key, key_package_hash, ticket}` to the
    /// invitee's init key, and flush the membership commit. Returns the pack
    /// bytes for an `MLS_WELCOME` envelope; the commit bytes are retrievable
    /// via [`MlsService::last_commit_payload`] for members that missed it.
    pub fn invite(
        &mut self,
        signer: &OcnSigner<'_>,
        group_id: [u8; 32],
        key_package: &KeyPackage,
        ticket: &GroupAdmissionTicket,
    ) -> Result<Vec<u8>, ServiceError> {
        // An external joiner never received the route key (it travels only
        // inside Welcome packs). Inviting from that state would silently
        // seal a zero key that downstream consumers (4.4 kick/rotation
        // derive the route from it) cannot use — refuse loudly instead.
        if self.live(group_id)?.group_route_key == [0u8; 32] {
            return Err(ServiceError::NoRouteKey);
        }
        // Capture the pre-merge epoch: the commit envelope carries the BASE
        // epoch (4.2 convention) and its message_id becomes the arbiter pin.
        let base = self.live(group_id)?.conversation.epoch();
        let (commit, welcome, tree) = {
            let live = self.live_mut(group_id)?;
            let pack = live
                .conversation
                .invite_with_key_package(&live.provider, signer, key_package.clone())?;
            live.last_commit_payload = Some(pack.0.clone());
            pack
        };
        let pack = {
            let live = self.live(group_id)?;
            let recipient = key_package_init_key(key_package)?;
            let hash = key_package_hash(&live.provider, key_package)?;
            seal_welcome_pack(
                &live.provider,
                &welcome,
                &tree,
                &recipient,
                live.group_route_key,
                hash,
                ticket,
            )?
        };
        // The commit envelope must carry a ticket that matches THIS device
        // on the live route (review I1): the relay's submit gate binds
        // `sender_peer_id` to the ticket's `member_peer_id`, and `ticket`
        // here is the INVITEE's — it belongs inside the sealed Welcome pack,
        // not on an envelope the inviter submits. The inviter's own ticket
        // is whatever the cache holds (`create_group` founders cache it via
        // `set_route_ticket` right after creating, and `kick_and_rotate`'s
        // commit picks the cache the same way). A group founded moments ago
        // with no cache at all has its commit never broadcast in practice
        // (the two-member DM converges on the Welcome alone), so that path
        // keeps the historical envelope.
        let commit_ticket = match self.current_route_ticket(group_id) {
            Ok(own) => own,
            Err(ServiceError::Mls(ConversationError::Mls(NO_CACHED_TICKET))) => ticket.clone(),
            Err(err) => return Err(err),
        };
        let envelope = self.handshake_envelope(signer, group_id, base, commit, MessageType::MlsCommit, &commit_ticket)?;
        {
            let live = self.live_mut(group_id)?;
            live.last_commit_envelope = Some(envelope.clone());
            if live.transition.is_none() {
                live.last_ticket = Some(ticket.clone());
            }
            // During an installed transition `last_ticket` must stay the OLD
            // route's ticket (review N1): `group_control_envelope` broadcasts
            // on `route_id_old` paired with `last_ticket`, and the relay
            // rejects an envelope whose ticket claims a different route. The
            // invitee's ticket cached here was never usable for the owner's
            // own sends anyway; while the window is live those carry
            // `route_ticket_new` (`current_route_ticket`).
            live.pending_action =
                Some((base, PendingAdminAction::AddMembers(vec![key_package.clone()])));
        }
        self.flush(group_id, Some(&envelope.message_id), None)?;
        Ok(pack)
    }

    /// Build the envelope for an MLS handshake payload this device just
    /// merged locally (a commit, or a leave proposal it authored — R26).
    /// `base_epoch` is the epoch the payload applies to (4.2 envelope
    /// convention); a commit's message_id pins `applied_commit_id`
    /// (spec §4.1). Both classes ride the handshake TTL.
    fn handshake_envelope(
        &self,
        signer: &OcnSigner<'_>,
        group_id: [u8; 32],
        base_epoch: u64,
        payload: Vec<u8>,
        message_type: MessageType,
        ticket: &GroupAdmissionTicket,
    ) -> Result<MessageEnvelope, ServiceError> {
        let live = self.live(group_id)?;
        let body = ocn_proto::v1::MessageEnvelopeBody {
            version: Some(ProtocolVersion {
                major: 1,
                minor: 0,
                patch: 0,
            }),
            route_id: live.route_id.to_vec(),
            sender_peer_id: peer_id_bytes(&signer.device().public_key()),
            sender_device_id: signer.device().public_key().to_vec(),
            epoch: base_epoch,
            message_type: message_type as i32,
            created_at_ms: now_ms(),
            ttl_seconds: HANDSHAKE_TTL_SECONDS,
            mls_payload: payload,
            sender_card: Vec::new(),
        };
        Ok(build_envelope(signer.device(), &body, ticket.clone()))
    }

    /// External join (spec §3.3): consume an exported GroupInfo, land the
    /// conversation row with `route_id` from the ticket, and return the
    /// commit envelope to broadcast. The envelope carries the BASE epoch
    /// (the epoch the commit applies to) so members that are current accept
    /// it immediately; `finalize` has already merged it locally.
    pub fn external_join(
        &mut self,
        signer: &OcnSigner<'_>,
        credential: &CredentialWithKey,
        group_info_bytes: &[u8],
        ticket: &GroupAdmissionTicket,
    ) -> Result<MessageEnvelope, ServiceError> {
        let route_id = conv_route(&ticket_route(ticket)?)?;
        let provider = MlsProvider::new();
        let (conversation, commit) =
            MlsConversation::join_external(&provider, signer, credential, group_info_bytes)?;
        let group_id = conversation.group_id()?;
        let snapshot_bytes = snapshot::serialize(provider.storage());
        // The joiner's own commit is the winning commit of its generation —
        // build its envelope first so the row lands with its pin (spec §4.1).
        let epoch = conversation.epoch();
        let body = ocn_proto::v1::MessageEnvelopeBody {
            version: Some(ProtocolVersion {
                major: 1,
                minor: 0,
                patch: 0,
            }),
            route_id: route_id.to_vec(),
            sender_peer_id: peer_id_bytes(&signer.device().public_key()),
            sender_device_id: signer.device().public_key().to_vec(),
            epoch: epoch.saturating_sub(1),
            message_type: MessageType::MlsExternalJoin as i32,
            created_at_ms: now_ms(),
            ttl_seconds: HANDSHAKE_TTL_SECONDS,
            mls_payload: commit.clone(),
            sender_card: Vec::new(),
        };
        let envelope = build_envelope(signer.device(), &body, ticket.clone());
        let record = MlsConversationRecord {
            group_id: group_id.to_vec(),
            route_id: route_id.to_vec(),
            group_route_key: [0u8; 32].to_vec(),
            current_epoch: epoch,
            applied_commit_id: Some(envelope.message_id.clone()),
            status: MlsConversationStatus::Active,
            created_at_ms: now_ms(),
    route_id_old: Vec::new(),
            route_ticket_new: None,
            transition_deadline_ms: 0,
            last_ticket: Some(ticket.encode_to_vec()),
        };
        self.store
            .mls_open_conversation(&record, epoch, &snapshot_bytes)?;
        self.groups.insert(group_id, LiveGroup {
            provider,
            conversation,
            route_id,
            group_route_key: [0u8; 32],
            last_commit_payload: Some(commit.clone()),
            last_commit_envelope: Some(envelope.clone()),
            last_ticket: Some(ticket.clone()),
            pending_action: None,
            pending_packs: Vec::new(),
            route_id_old: [0u8; 32],
            route_ticket_new: None,
            transition_deadline_ms: 0,
            transition: None,
            staged_control: None,
            pending_rotation: None,
        });
        // Members are at the base epoch; they apply this as a normal commit.
        Ok(envelope)
    }

    // --- receive path (spec §3.2) ---

    pub fn handle_envelope(
        &mut self,
        envelope: &MessageEnvelope,
        sender_device_pk: &[u8; 32],
    ) -> Result<Handled, ServiceError> {
        let body = verify_envelope(envelope, sender_device_pk).map_err(|_| ServiceError::BadEnvelope)?;
        let message_type = MessageType::try_from(body.message_type).ok();
        let now = now_ms();
        // Dedup before dispatch: any second delivery of the same envelope is
        // a no-op (Review Focus #5), including Welcome replays.
        // V1 has no relay identity at this layer yet; the placeholder keeps
        // the 4.1 schema (first_relay_id NOT NULL) until relay wiring lands.
        let fresh = self.store.insert_dedup(&DedupRecord {
            message_id: envelope.message_id.clone(),
            route_id: body.route_id.clone(),
            first_relay_id: vec![0u8; 8],
            processed_at_ms: now,
            expires_at_ms: now + DEDUP_TTL_MS,
        })?;
        if !fresh {
            return Ok(Handled::Ignored);
        }
        let dispatched = match message_type {
            Some(MessageType::MlsWelcome) => self.handle_welcome(envelope, &body),
            Some(MessageType::MlsApplication) => {
                self.handle_application(envelope, &body)
            }
            Some(MessageType::MlsProposal) => self.handle_proposal(envelope, &body),
            Some(MessageType::MlsCommit) | Some(MessageType::MlsExternalJoin) => {
                self.handle_commit(envelope, &body)
            }
            Some(MessageType::GroupControl) => self.handle_group_control(envelope, &body),
            // UNSPECIFIED is noise.
            _ => Ok(Handled::Ignored),
        };
        if dispatched.is_err() {
            // Un-burn the dedup id: a failed envelope must stay replayable
            // (spec §2.4 recovers by re-pulling from the relay cache), not
            // ignored for the whole TTL.
            let _ = self.store.delete_dedup(&envelope.message_id);
        }
        dispatched
    }

    fn handle_welcome(
        &mut self,
        _envelope: &MessageEnvelope,
        body: &MessageEnvelopeBody,
    ) -> Result<Handled, ServiceError> {
        let (group_id, epoch) = self.open_welcome_pack(&body.mls_payload)?;
        Ok(Handled::JoinCompleted { group_id, epoch })
    }

    /// V1.2 spec §4.6: open a Welcome pack received inside a DM payload and
    /// land the group. Same checks as the envelope path (`handle_welcome`
    /// delegates here).
    pub fn join_from_welcome_pack(&mut self, pack: &[u8]) -> Result<([u8; 32], u64), ServiceError> {
        self.open_welcome_pack(pack)
    }

    fn open_welcome_pack(&mut self, pack: &[u8]) -> Result<([u8; 32], u64), ServiceError> {
        // The route is unknown until the pack opens — the ticket inside
        // carries it — so route matching happens after the join. The pack
        // names its KeyPackage only inside the ciphertext, so try every
        // pre-generated key.
        let provider = MlsProvider::new();
        let mut opened = None;
        let mut matched_idx = None;
        for (idx, (_, init_sk)) in self.init_sks.iter().enumerate() {
            if let Ok(pack) = open_welcome_pack(&provider, pack, init_sk) {
                opened = Some(pack);
                matched_idx = Some(idx);
                break;
            }
        }
        let opened = opened.ok_or(ServiceError::NotActive)?;
        // Validate before consuming. Taking the KeyPackage deletes its row
        // and the init key is dropped with it, so the join and the ticket
        // checks below run against a plain read first: a Welcome that fails
        // any of them leaves the card's package in place for a real invite.
        let snapshot = self
            .store
            .mls_get_key_package(&opened.key_package_hash)?
            .ok_or(ServiceError::Store(ClientStoreError::InvalidIdentifier))?;
        let joined_provider = provider_from_snapshot(&snapshot)?;
        let conversation = MlsConversation::join_from_welcome(
            &joined_provider,
            &opened.welcome,
            &opened.ratchet_tree,
        )?;
        let group_id = conversation.group_id()?;
        let ticket_claims = ocn_core::ticket::verify_ticket_cryptographic(&opened.ticket)
            .map_err(|_| ServiceError::Mls(ConversationError::Malformed))?;
        let expected_salt = ocn_core::route::derive_route_salt(&group_id, &opened.group_route_key);
        if ticket_claims.route_salt.as_slice() != expected_salt.as_slice() {
            return Err(ServiceError::Mls(ConversationError::Malformed));
        }
        let route_id = conv_route(&ticket_claims.route_id)?;
        // Every fallible check has passed — now the package is spent.
        self.store
            .mls_take_key_package(&opened.key_package_hash)?
            .ok_or(ServiceError::Store(ClientStoreError::InvalidIdentifier))?;
        if let Some(idx) = matched_idx {
            self.init_sks.swap_remove(idx);
        }
        let snapshot_bytes = snapshot::serialize(joined_provider.storage());
        let record = MlsConversationRecord {
            group_id: group_id.to_vec(),
            route_id: route_id.to_vec(),
            group_route_key: opened.group_route_key.to_vec(),
            current_epoch: conversation.epoch(),
            applied_commit_id: None,
            status: MlsConversationStatus::Active,
            created_at_ms: now_ms(),
    route_id_old: Vec::new(),
            route_ticket_new: None,
            transition_deadline_ms: 0,
            last_ticket: Some(opened.ticket.encode_to_vec()),
        };
        self.store
            .mls_open_conversation(&record, conversation.epoch(), &snapshot_bytes)?;
        let epoch = conversation.epoch();
        self.groups.insert(group_id, LiveGroup {
            provider: joined_provider,
            conversation,
            route_id,
            group_route_key: opened.group_route_key,
            last_commit_payload: None,
            last_commit_envelope: None,
            // The pack carries THIS member's admission ticket — cache it so
            // the joiner can send immediately (M5.1 chat auto-ack relies on
            // current_route_ticket post-join).
            last_ticket: Some(opened.ticket.clone()),
            pending_action: None,
            pending_packs: Vec::new(),
            route_id_old: [0u8; 32],
            route_ticket_new: None,
            transition_deadline_ms: 0,
            transition: None,
            staged_control: None,
            pending_rotation: None,
        });
        Ok((group_id, epoch))
    }

    fn resolve_group(&self, route_id: &[u8]) -> Result<[u8; 32], ServiceError> {
        let target = conv_route(route_id)?;
        self.groups
            .iter()
            .find(|(_, g)| g.route_id == target || g.route_id_old == target)
            .map(|(id, _)| *id)
            .ok_or(ServiceError::UnknownGroup)
    }

    /// The ticket the NEXT commit envelope must carry: while a dual-track
    /// window is live the commits ride the NEW route (canonical
    /// live-value semantics), so the pre-rotation cached ticket would be
    /// rejected by the relay's route-vs-ticket gate — use the ticket this
    /// device received in the control binding instead. Otherwise fall
    /// back to the last membership-mutation ticket.
    /// Cache the ticket future sends on this group should carry (M5.1 chat
    /// layer). invite() leaves the invitee's ticket cached — the inviter
    /// must override it with its own or its submits fail the relay's peer
    /// binding gate.
    pub fn set_route_ticket(
        &mut self,
        group_id: [u8; 32],
        ticket: GroupAdmissionTicket,
    ) -> Result<(), ServiceError> {
        // While a transition is installed `last_ticket` must stay the OLD
        // route's ticket (review N1): control envelopes broadcast on
        // `route_id_old` paired with `last_ticket`, and the relay rejects an
        // envelope whose ticket claims a different route. The new ticket is
        // not lost: sends carry `route_ticket_new` while the window is live
        // (`current_route_ticket`), and `retire_old_route` promotes it.
        if self.live(group_id)?.transition.is_some() {
            return Ok(());
        }
        let bytes = ticket.encode_to_vec();
        {
            let live = self.live_mut(group_id)?;
            live.last_ticket = Some(ticket);
        }
        // Persist for the restart path (see reload_active): the receive
        // hot path never flushes, so the column update rides here.
        self.store.mls_set_last_ticket(&group_id, &bytes)?;
        Ok(())
    }

    pub fn current_route_ticket(
        &self,
        group_id: [u8; 32],
    ) -> Result<GroupAdmissionTicket, ServiceError> {
        let live = self.live(group_id)?;
        if live.transition.is_some() {
            if let Some(bytes) = live.route_ticket_new.as_ref() {
                return GroupAdmissionTicket::decode(bytes.as_slice())
                    .map_err(ServiceError::Proto);
            }
        }
        live.last_ticket.clone().ok_or(ServiceError::Mls(
            ConversationError::Mls(NO_CACHED_TICKET),
        ))
    }

    /// Write the ticket future sends on this group carry into the slot in
    /// effect (V1.1-C spec §6.3): `route_ticket_new` while a transition is
    /// installed, else `last_ticket`. Persisted.
    pub fn install_route_ticket(
        &mut self,
        group_id: [u8; 32],
        ticket: GroupAdmissionTicket,
    ) -> Result<(), ServiceError> {
        if self.live(group_id)?.transition.is_none() {
            return self.set_route_ticket(group_id, ticket);
        }
        let bytes = ticket.encode_to_vec();
        self.live_mut(group_id)?.route_ticket_new = Some(bytes);
        self.flush(group_id, None, None)?;
        Ok(())
    }

    /// Lazy phase judgment (spec §5.2): read-only, never mutates. A window
    /// whose deadline has passed reports `NewOnly` even though the old
    /// route still resolves until `retire_old_route` actually clears it.
    pub fn route_phase(&self, group_id: [u8; 32], now_ms: u64) -> Result<RoutePhase, ServiceError> {
        let live = self.live(group_id)?;
        Ok(match live.transition.as_ref() {
            // No active window: non-zero deadline column marks a RETIRED
            // rotation (persisted history => NewOnly across restart).
            None if live.transition_deadline_ms != 0 => RoutePhase::NewOnly,
            None => RoutePhase::OldOnly,
            Some(t) => {
                if now_ms < t.deadline_ms {
                    RoutePhase::DualTrack {
                        route_id_old: t.route_id_old,
                        route_id_new: live.route_id,
                        switch_deadline_ms: t.deadline_ms,
                    }
                } else {
                    RoutePhase::NewOnly
                }
            }
        })
    }

    /// Retire the old route once `now_ms` has passed the switch deadline.
    /// Clears the transition marker and resets `route_id_old` so old-route
    /// traffic stops resolving; the live route/key columns are untouched
    /// (canonical semantics: they already hold the NEW values). The
    /// deadline column KEEPS the window's deadline as the rotated-history
    /// marker, so `route_phase` still reports `NewOnly` after a restart.
    /// Returns `true` if THIS call retired the window, `false` if it was
    /// already retired (idempotent).
    pub fn retire_old_route(
        &mut self,
        group_id: [u8; 32],
        now_ms: u64,
    ) -> Result<bool, ServiceError> {
        let deadline = {
            let live = self.live(group_id)?;
            match live.transition.as_ref() {
                Some(t) => t.deadline_ms,
                None => return Ok(false),
            }
        };
        if now_ms < deadline {
            return Err(ServiceError::Mls(ConversationError::Mls(
                "old route retired before switch deadline",
            )));
        }
        let live = self.live_mut(group_id)?;
        // V1.1-C spec §8.2 (★1): the transition ticket becomes the last
        // ticket unless it is older than a last ticket that is for the
        // live route. Dropping it here left a member who received a
        // renewal during the window with nothing for the route they now
        // send on.
        let fresh = live
            .route_ticket_new
            .as_deref()
            .and_then(|bytes| GroupAdmissionTicket::decode(bytes).ok());
        let promote = match fresh.as_ref().and_then(ticket_claims) {
            None => false,
            Some(fresh_claims) => match live.last_ticket.as_ref().and_then(ticket_claims) {
                None => true,
                Some(last_claims) => {
                    last_claims.route_id != live.route_id
                        || fresh_claims.expires_at_ms >= last_claims.expires_at_ms
                }
            },
        };
        if promote {
            live.last_ticket = fresh;
            live.route_ticket_new = None;
        }
        live.transition = None;
        live.route_id_old = [0u8; 32];
        live.route_ticket_new = None;
        live.pending_rotation = None;
        // transition_deadline_ms stays = deadline: retired-history marker.
        self.store.mls_set_pending_route(group_id, None, 0)?;
        self.flush(group_id, None, None)?;
        Ok(true)
    }

    /// Decrypt + parse one control ciphertext. Shared by the dispatch path
    /// and the drain's message-type replay.
    fn stage_group_control(
        &mut self,
        group_id: [u8; 32],
        mls_payload: &[u8],
    ) -> Result<ControlStage, ServiceError> {
        let outcome = {
            let live = self.live_mut(group_id)?;
            live.conversation.process(&live.provider, mls_payload)
        };
        let (sender, payload) = match outcome {
            Err(_) => return Ok(ControlStage::Rejected),
            Ok(ConversationEvent::Application { sender, payload }) => (sender, payload),
            Ok(_) => return Ok(ControlStage::Consumed),
        };
        // Admin authorization: only the current route issuer (from the group's
        // admission ticket) may initiate a GROUP_CONTROL route rotation. No
        // cached ticket, or claims that no longer decode, leaves no issuer to
        // compare the sender against: fail closed.
        let issuer = self
            .live(group_id)?
            .last_ticket
            .as_ref()
            .and_then(|ticket| {
                GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice()).ok()
            })
            .filter(|claims| claims.issuer_user_id.len() == 32);
        let authorized = match issuer.as_ref() {
            None => false,
            Some(claims) => sender.user_id.as_slice() == claims.issuer_user_id.as_slice(),
        };
        if !authorized {
            let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
            tracing::warn!(
                group_id = %hex(&group_id),
                sender_user_id = %hex(&sender.user_id),
                "GROUP_CONTROL rejected: sender is not the route issuer, or no usable ticket is cached"
            );
            return Ok(ControlStage::Rejected);
        }
        match parse_group_control(&payload) {
            Ok(parsed) => {
                self.live_mut(group_id)?.staged_control = Some(parsed);
                Ok(ControlStage::Staged)
            }
            Err(_) => Ok(ControlStage::Consumed),
        }
    }

    fn handle_application(
        &mut self,
        envelope: &MessageEnvelope,
        body: &ocn_proto::v1::MessageEnvelopeBody,
    ) -> Result<Handled, ServiceError> {
        let group_id = self.resolve_group(&body.route_id)?;
        let local = self.epoch(group_id)?;
        if body.epoch < local {
            return Ok(Handled::Ignored);
        }
        if body.epoch > local {
            // Same reorder window as commits (spec §4.3); further rows
            // would never be drained.
            if body.epoch - local > 2 {
                return Ok(Handled::Ignored);
            }
            self.buffer(&group_id, envelope, body, BufferTable::Decryption)?;
            return Ok(Handled::Buffered);
        }
        let event = {
            let live = self.live_mut(group_id)?;
            live.conversation.process(&live.provider, &body.mls_payload)?
        };
        let ConversationEvent::Application { sender, payload } = event else {
            return Err(ServiceError::Mls(ConversationError::Mls(
                "unexpected event on application dispatch",
            )));
        };
        self.flush(group_id, None, None)?;
        Ok(Handled::Delivered {
            group_id,
            message: DeliveredMessage { sender, payload },
        })
    }

    /// Admin removes victims and rotates the route key (spec §5.1 steps
    /// 1-2). `route_key_new` is generated BY THE CALLER (V1 pattern:
    /// `create_group` also takes its key from the caller; keeps ocn-core
    /// entropy surface unchanged). Registers
    /// `PendingAdminAction::RemoveMembers(victims)`, optimistically applies,
    /// pins its own commit id. GROUP_CONTROL is NOT built here — see
    /// [`MlsService::group_control_envelope`]. Since the one-call
    /// [`MlsService::kick_and_rotate`] (spec §5.2) the control follows
    /// immediately on this device's own merged lineage; `kick` alone (or a
    /// crash in between) leaves the rotation armed and the self-heal path
    /// (`ensure_pending_rotation` + `group_control_envelope`) completes it.
    pub fn kick(
        &mut self,
        signer: &OcnSigner<'_>,
        issuer: &RootIdentity,
        group_id: [u8; 32],
        victims: &[u32],
        route_key_new: [u8; 32],
        now_ms: u64,
    ) -> Result<KickPrepared, ServiceError> {
        self.removal_kick(
            signer,
            issuer,
            group_id,
            victims,
            route_key_new,
            now_ms,
            RemovalKind::Own,
        )
    }

    /// The `kick` machinery over both removal kinds (`RemovalKind`): only
    /// where the commit's Remove proposals come from differs — everything
    /// else (ticket bindings, armed rotation, pinned commit) is shared.
    // The argument list mirrors `kick` plus the removal kind.
    #[allow(clippy::too_many_arguments)]
    fn removal_kick(
        &mut self,
        signer: &OcnSigner<'_>,
        issuer: &RootIdentity,
        group_id: [u8; 32],
        victims: &[u32],
        route_key_new: [u8; 32],
        now_ms: u64,
        kind: RemovalKind,
    ) -> Result<KickPrepared, ServiceError> {
        if victims.is_empty() {
            return Err(ServiceError::Mls(ConversationError::Mls("empty removal")));
        }
        let base = self.live(group_id)?.conversation.epoch();
        let route_ids = ocn_core::route::derive_route(&group_id, &route_key_new, &issuer.public_key());
        let deadline_ms = now_ms.saturating_add(ocn_core::group_control::SWITCH_DEADLINE_MS);
        // The commit envelope rides the LIVE route: after an installed
        // transition that is the NEW route (chained rotations), otherwise
        // the original route. The ticket must match or the relay's
        // route-vs-ticket gate rejects the commit.
        let ticket = self.current_route_ticket(group_id)?;
        let leaf_victims: Vec<ocn_core::mls::LeafNodeIndex> = victims
            .iter()
            .map(|v| ocn_core::mls::LeafNodeIndex::new(*v))
            .collect();
        let (commit, _tree) = {
            let live = self.live_mut(group_id)?;
            match kind {
                RemovalKind::Own => live
                    .conversation
                    .remove_members(&live.provider, signer, &leaf_victims)?,
                RemovalKind::Covering => live
                    .conversation
                    .commit_pending_removals(&live.provider, signer, &leaf_victims)?,
            }
        };
        let envelope = self.handshake_envelope(signer, group_id, base, commit, MessageType::MlsCommit, &ticket)?;
        // Ticket bindings for the RETAINED member devices (captured now —
        // the tree no longer contains the victims).
        let retained = {
            let live = self.live(group_id)?;
            live.conversation
                .members()?
                .into_iter()
                .filter(|m| !victims.contains(&m.leaf_index))
                .collect::<Vec<_>>()
        };
        let tickets = retained
            .iter()
            .map(|m| MemberTicketBinding {
                member_device_id: m.device_public_key.to_vec(),
                ticket: member_ticket(
                    issuer,
                    route_ids.route_id,
                    route_ids.route_salt,
                    &m.user_id,
                    &m.device_public_key,
                    &peer_id_bytes(&m.device_public_key),
                    base + 1,
                    u64::MAX,
                    now_ms,
                ),
            })
            .collect();
        {
            let live = self.live_mut(group_id)?;
            live.last_commit_payload = None;
            live.last_commit_envelope = Some(envelope.clone());
            if live.transition.is_none() {
                live.last_ticket = Some(ticket);
            }
            // During an installed transition `last_ticket` must stay the OLD
            // route's ticket (review N1): `group_control_envelope` broadcasts
            // on `route_id_old` paired with `last_ticket`, and the relay
            // rejects an envelope whose ticket claims a different route than
            // its body (`RouteMismatch`). The commit's ticket — the NEW
            // route's — is already cached in `route_ticket_new`, which
            // `current_route_ticket` prefers while the window is live.
            live.pending_action = Some((base, PendingAdminAction::RemoveMembers(victims.to_vec())));
            live.pending_rotation = Some(PendingRotation {
                route_key_new,
                deadline_ms,
                tickets,
                epoch_min: base + 1,
            });
        }
        // R5: the rotation outlives a restart (spec §5.3 self-heal) — the
        // key and deadline live on the row until `retire_old_route`.
        self.store
            .mls_set_pending_route(group_id, Some(&route_key_new), deadline_ms)?;
        // NOTE: kick does NOT install the admin's own transition — the
        // admin installs via `apply_group_control` after
        // `group_control_envelope` (one code path for everyone).
        self.flush(group_id, Some(&envelope.message_id), None)?;
        Ok(KickPrepared {
            commit_envelope: envelope,
            route_id_new: route_ids.route_id,
            switch_deadline_ms: deadline_ms,
        })
    }

    /// V1.2 spec §5.2: removal + rotation in one synchronous call — the
    /// kick commit, the GROUP_CONTROL built on the post-kick lineage, and
    /// this device's own install. Either all three land or the group is
    /// rebuilt from the pre-kick snapshot (ruling R6) and the error comes
    /// back with nothing of the attempt left behind.
    pub fn kick_and_rotate(
        &mut self,
        signer: &OcnSigner<'_>,
        issuer: &RootIdentity,
        group_id: [u8; 32],
        victims: &[u32],
        route_key_new: [u8; 32],
        now_ms: u64,
    ) -> Result<RotationOutcome, ServiceError> {
        self.rotate_with_removal(
            signer,
            issuer,
            group_id,
            victims,
            route_key_new,
            now_ms,
            RemovalKind::Own,
        )
    }

    /// As `kick_and_rotate`, but the commit covers the leave proposals the
    /// victims signed themselves (R26) instead of carrying Remove proposals
    /// of our own: a later Remove would outrank the leaver's own and the
    /// commit would read as a kick. Every victim leaf must have a queued
    /// leave proposal, or this fails with nothing left behind.
    pub fn kick_and_rotate_covering(
        &mut self,
        signer: &OcnSigner<'_>,
        issuer: &RootIdentity,
        group_id: [u8; 32],
        victims: &[u32],
        route_key_new: [u8; 32],
        now_ms: u64,
    ) -> Result<RotationOutcome, ServiceError> {
        self.rotate_with_removal(
            signer,
            issuer,
            group_id,
            victims,
            route_key_new,
            now_ms,
            RemovalKind::Covering,
        )
    }

    /// The composed removal + rotation over both removal kinds — the R6
    /// undo path is written once, here. Routine rejections (empty victims,
    /// an inactive group, a covering call with a victim leaf that has no
    /// queued leave proposal) are settled by a read-only pre-flight so they
    /// NEVER reach the undo: the undo clears `pending_*` / `staged_control`
    /// / `last_commit_*`, which may hold state from before the attempt.
    // The argument list mirrors `kick_and_rotate` plus the removal kind.
    #[allow(clippy::too_many_arguments)]
    fn rotate_with_removal(
        &mut self,
        signer: &OcnSigner<'_>,
        issuer: &RootIdentity,
        group_id: [u8; 32],
        victims: &[u32],
        route_key_new: [u8; 32],
        now_ms: u64,
        kind: RemovalKind,
    ) -> Result<RotationOutcome, ServiceError> {
        // Read-only pre-flight (review fix 3): the same rejections the MLS
        // layer would raise later, settled before anything is mutated.
        if victims.is_empty() {
            return Err(ServiceError::Mls(ConversationError::Mls("empty removal")));
        }
        let leaf_victims: Vec<ocn_core::mls::LeafNodeIndex> = victims
            .iter()
            .map(|v| ocn_core::mls::LeafNodeIndex::new(*v))
            .collect();
        {
            let live = self.live(group_id)?;
            if !live.conversation.is_active() {
                return Err(ServiceError::from(ConversationError::NotActive));
            }
            // Own-path CannotRemoveSelf is likewise a pre-mutation rejection:
            // OpenMLS fails the commit build before staging anything, but the
            // undo would still wipe pre-attempt pending state (review round 2
            // residual).
            if victims.contains(&live.conversation.own_leaf_index()) {
                return Err(ServiceError::Mls(ConversationError::Mls(
                    "cannot remove own leaf",
                )));
            }
            if kind == RemovalKind::Covering
                && !live.conversation.owns_leave_proposals(&leaf_victims)
            {
                return Err(ServiceError::Mls(ConversationError::Mls("leave proposal not queued")));
            }
        }
        let base = self.epoch(group_id)?;
        let pre_row = self.conversation_row(&group_id)?;
        let attempt = (|| {
            let prepared = self.removal_kick(signer, issuer, group_id, victims, route_key_new, now_ms, kind)?;
            let control_envelope = self.group_control_envelope(signer, issuer, group_id, now_ms)?;
            let transition = self.apply_group_control(group_id, &signer.device().public_key())?;
            Ok(RotationOutcome {
                commit_envelope: Some(prepared.commit_envelope),
                control_envelope,
                transition,
            })
        })();
        attempt.inspect_err(|_| {
            if let Err(undo) = self.undo_failed_mutation(group_id, base, pre_row.as_ref()) {
                tracing::error!(
                    group_id = %group_id.iter().map(|b| format!("{b:02x}")).collect::<String>(),
                    ?undo,
                    "kick_and_rotate: the pre-kick state could not be restored"
                );
            }
        })
    }

    /// V1.2 spec §5.4: rotate the route without a membership change (a
    /// member left by itself). Tickets are minted for the current members
    /// at the current epoch; this device installs its own window.
    ///
    /// No R6 undo here: a failure after `mls_set_pending_route` leaves an
    /// armed rotation with no control — the same benign state as a crash
    /// between `kick` and the control build. The old route keeps working and
    /// `ensure_pending_rotation` + `group_control_envelope` (or
    /// `retire_old_route`) heal it on the next attempt.
    pub fn rotate_route(
        &mut self,
        signer: &OcnSigner<'_>,
        issuer: &RootIdentity,
        group_id: [u8; 32],
        route_key_new: [u8; 32],
        now_ms: u64,
    ) -> Result<RotationOutcome, ServiceError> {
        let epoch = self.epoch(group_id)?;
        let deadline_ms = now_ms.saturating_add(ocn_core::group_control::SWITCH_DEADLINE_MS);
        {
            let live = self.live_mut(group_id)?;
            live.pending_rotation = Some(PendingRotation {
                route_key_new,
                deadline_ms,
                tickets: Vec::new(),
                epoch_min: epoch,
            });
        }
        self.store
            .mls_set_pending_route(group_id, Some(&route_key_new), deadline_ms)?;
        let control_envelope = self.group_control_envelope(signer, issuer, group_id, now_ms)?;
        let transition = self.apply_group_control(group_id, &signer.device().public_key())?;
        Ok(RotationOutcome {
            commit_envelope: None,
            control_envelope,
            transition,
        })
    }

    /// V1.2 spec §5.5, rulings R26 + R27: leave the group with a signed
    /// Remove proposal on our own leaf — OpenMLS 0.9.2 refuses a commit
    /// that removes its own author, so another member must cover this
    /// proposal with a commit. The envelope rides the live route at the
    /// current epoch (`MlsProposal`, handshake TTL); nothing is pinned as
    /// a pending commit.
    /// R27: the row STAYS Active — a member that remains in the tree is
    /// still cryptographically a member, so the pump keeps following the
    /// route and the leaver keeps hearing commits until the owner's
    /// covering commit removes it (mls's own identity check then sets the
    /// row Inactive). A stale-epoch proposal is `Ignored` on the owner; the
    /// caller's re-proposal at the current epoch is what gets covered.
    pub fn leave_proposal(
        &mut self,
        signer: &OcnSigner<'_>,
        group_id: [u8; 32],
    ) -> Result<MessageEnvelope, ServiceError> {
        // Fail-closed on the row (review fix Minor 4): a covered or kicked
        // member must not emit further Remove proposals.
        if self.conversation_row(&group_id)?.map(|r| r.status)
            != Some(MlsConversationStatus::Active)
        {
            return Err(ServiceError::from(ConversationError::NotActive));
        }
        let base = self.epoch(group_id)?;
        let ticket = self.current_route_ticket(group_id)?;
        let payload = {
            let live = self.live_mut(group_id)?;
            live.conversation.leave_proposal(&live.provider, signer)?
        };
        let envelope =
            self.handshake_envelope(signer, group_id, base, payload, MessageType::MlsProposal, &ticket)?;
        self.flush(group_id, None, None)?;
        Ok(envelope)
    }

    /// The ticket for the route that is being retired (R4): during a
    /// window `last_ticket` is still the OLD route's — `install_route_ticket`
    /// writes `route_ticket_new` until `retire_old_route` promotes it.
    pub fn old_route_ticket(&self, group_id: [u8; 32]) -> Result<GroupAdmissionTicket, ServiceError> {
        self.live(group_id)?
            .last_ticket
            .clone()
            .ok_or(ServiceError::Mls(ConversationError::Mls(
                "no cached ticket for the old route",
            )))
    }

    /// Drop a group this device no longer tracks (left or dissolved):
    /// memory and every MLS row. False when it was already gone.
    pub fn forget_group(&mut self, group_id: [u8; 32]) -> Result<bool, ServiceError> {
        // Store first (review fix Minor 3): if the delete fails, the group
        // stays reachable in memory instead of vanishing for the session
        // while its rows survive on disk.
        let gone = self.store.mls_delete_conversation(group_id)?;
        self.groups.remove(&group_id);
        Ok(gone)
    }

    /// R6: put the group back on the `base`-epoch snapshot after a failed
    /// composed mutation — with `pre_row`'s pin as the arbiter pin and its
    /// route/transition columns as the route state — and clear what the
    /// attempt staged in memory or on the row. `mls_rollback_apply` prunes
    /// the snapshots the attempt flushed above `base`, so a reopen cannot
    /// resurrect the discarded lineage (review fix 1).
    fn undo_failed_mutation(
        &mut self,
        group_id: [u8; 32],
        base: u64,
        pre_row: Option<&MlsConversationRecord>,
    ) -> Result<(), ServiceError> {
        let snapshot = self
            .store
            .mls_load_epoch_snapshot(&group_id, base)?
            .ok_or(ServiceError::Store(ClientStoreError::InvalidIdentifier))?;
        let provider = provider_from_snapshot(&snapshot)?;
        let conversation = MlsConversation::load(&provider, group_id)?;
        let post = snapshot::serialize(provider.storage());
        let pin = pre_row
            .and_then(|r| r.applied_commit_id.as_deref())
            .ok_or(ServiceError::Mls(ConversationError::Mls(
                "no pin to restore after a failed mutation",
            )))?;
        self.store
            .mls_rollback_apply(&group_id, base, &post, pin, now_ms(), None)?;
        self.store.mls_set_pending_route(group_id, None, 0)?;
        self.store
            .mls_set_pending_commit_envelope(group_id, None)?;
        {
            let live = self.live_mut(group_id)?;
            live.provider = provider;
            live.conversation = conversation;
            if let Some(pre) = pre_row {
                // Review fix 2: the route/transition columns are part of the
                // pre-attempt state — an install that failed at its flush
                // must not leave the rotation half-installed on the row.
                live.route_id = pre.route_id.as_slice().try_into().unwrap_or([0u8; 32]);
                live.group_route_key = pre
                    .group_route_key
                    .as_slice()
                    .try_into()
                    .unwrap_or([0u8; 32]);
                live.route_id_old = pre.route_id_old.as_slice().try_into().unwrap_or([0u8; 32]);
                live.route_ticket_new = pre.route_ticket_new.clone();
                live.transition_deadline_ms = pre.transition_deadline_ms;
                live.transition = if pre.route_id_old.is_empty() {
                    None
                } else {
                    Some(RouteTransition {
                        route_id_old: live.route_id_old,
                        deadline_ms: pre.transition_deadline_ms,
                    })
                };
                live.last_ticket = pre
                    .last_ticket
                    .as_deref()
                    .and_then(|bytes| GroupAdmissionTicket::decode(bytes).ok());
            }
            live.last_commit_payload = None;
            live.last_commit_envelope = None;
            live.pending_action = None;
            live.pending_rotation = None;
            live.staged_control = None;
        }
        self.flush(group_id, Some(pin), None)
    }

    /// §5.1 step 4: build the GROUP_CONTROL envelope at the CURRENT epoch
    /// (must equal the post-kick E+1 on the confirmed lineage), encrypted
    /// as an MLS application message, OUTER type
    /// [`MessageType::GroupControl`], broadcast route = the OLD route.
    /// Tickets: one per RETAINED member device (captured at `kick` time),
    /// epoch_min = E+1. Also stages the payload for the admin's own
    /// `apply_group_control(own pk)`. Consumes `pending_rotation`
    /// (None => Err).
    ///
    /// CALLER CONTRACT (spec §5.2, as of the one-call `kick_and_rotate`):
    /// the control is built on THIS device's own merged kick lineage and
    /// broadcast immediately. Receivers stage the control on arrival and
    /// apply it only after the removal commit lands (their arbitration
    /// buffering), so a control that arrives ahead of its commit is held,
    /// not applied. If this device's lineage LOSES arbitration later, the
    /// retained pending rotation + re-proposal repair the divergence — the
    /// eager-construction hazard the old contract guarded against is
    /// handled on the receive side.
    pub fn group_control_envelope(
        &mut self,
        signer: &OcnSigner<'_>,
        issuer: &RootIdentity,
        group_id: [u8; 32],
        build_now_ms: u64,
    ) -> Result<MessageEnvelope, ServiceError> {
        let rot = self
            .live(group_id)?
            .pending_rotation
            .clone()
            .ok_or(ServiceError::Mls(ConversationError::Mls("no pending rotation")))?;
        let epoch = self.epoch(group_id)?;
        // The lineage may have ADVANCED past the rotation's target epoch
        // (arbitration re-proposal: kick lost, re-proposed at base+1) — the
        // control ciphertext is built at whatever the converged epoch is,
        // and the tickets stay valid (epoch_min is the rotation's, epoch_max
        // is open). Only a lineage BEHIND the rotation is an error.
        if epoch < rot.epoch_min {
            return Err(ServiceError::Mls(ConversationError::Mls(
                "rotation epoch is ahead of the current lineage",
            )));
        }
        // Bindings are refreshed at BUILD time for the CURRENT retained
        // membership (members invited between the kick and this build get
        // a ticket; removed members are gone from this lineage's tree) —
        // the kick-time capture is only the initial draft.
        let route_id_new = ocn_core::route::derive_route(&group_id, &rot.route_key_new, &issuer.public_key());
        let refreshed: Vec<MemberTicketBinding> = {
            let live = self.live(group_id)?;
            live.conversation
                .members()?
                .into_iter()
                .map(|m| MemberTicketBinding {
                    member_device_id: m.device_public_key.to_vec(),
                    ticket: member_ticket(
                        issuer,
                        route_id_new.route_id,
                        route_id_new.route_salt,
                        &m.user_id,
                        &m.device_public_key,
                        &peer_id_bytes(&m.device_public_key),
                        rot.epoch_min,
                        u64::MAX,
                        build_now_ms,
                    ),
                })
                .collect()
        };
        let payload = GroupControlPayload {
            group_route_key: rot.route_key_new.to_vec(),
            tickets: refreshed.clone(),
            switch_deadline_ms: rot.deadline_ms,
        };
        let mls_payload = self.send_application(signer, group_id, &payload.encode_to_vec(), None)?;
        // Broadcast route: the OLD route (in transition that is
        // route_id_old; before any install the live route IS the old one).
        let (broadcast_route, ticket) = {
            let live = self.live(group_id)?;
            let route = match live.transition.as_ref() {
                Some(t) => t.route_id_old,
                None => live.route_id,
            };
            let ticket = live.last_ticket.clone().ok_or(ServiceError::Mls(
                ConversationError::Mls("no cached route ticket for the control envelope"),
            ))?;
            (route, ticket)
        };
        let body = ocn_proto::v1::MessageEnvelopeBody {
            version: Some(ProtocolVersion {
                major: 1,
                minor: 0,
                patch: 0,
            }),
            route_id: broadcast_route.to_vec(),
            sender_peer_id: peer_id_bytes(&signer.device().public_key()),
            sender_device_id: signer.device().public_key().to_vec(),
            epoch,
            message_type: MessageType::GroupControl as i32,
            created_at_ms: now_ms(),
            ttl_seconds: HANDSHAKE_TTL_SECONDS,
            mls_payload,
            sender_card: Vec::new(),
        };
        let envelope = build_envelope(signer.device(), &body, ticket);
        // Stage the payload for the admin's own install and REFRESH the
        // rotation's bindings. The rotation itself is NOT consumed here:
        // a conflict arriving after this broadcast (4.3 arbitration is
        // reactive — no confirmed-win observation exists) rolls the
        // lineage back, and the retained rotation lets the admin re-send
        // the control on the re-proposed lineage instead of stranding the
        // group with a dead rotation. `retire_old_route` closes it.
        {
            let live = self.live_mut(group_id)?;
            live.staged_control = Some(payload);
            if let Some(rot) = live.pending_rotation.as_mut() {
                rot.tickets = refreshed;
            }
        }
        Ok(envelope)
    }

    /// GROUP_CONTROL (spec §5.1 step 4): an E+1 MLS application ciphertext
    /// on the OLD route. Arrival before its commit parks it in the
    /// decryption buffer (Review Focus 1); decrypt failure (the victim) and
    /// garbage never error the receive path (Review Focus 2).
    fn handle_group_control(
        &mut self,
        envelope: &MessageEnvelope,
        body: &ocn_proto::v1::MessageEnvelopeBody,
    ) -> Result<Handled, ServiceError> {
        let group_id = self.resolve_group(&body.route_id)?;
        let local = self.epoch(group_id)?;
        if body.epoch < local {
            return Ok(Handled::Ignored);
        }
        if body.epoch > local {
            // Same reorder window as application messages.
            if body.epoch - local > 2 {
                return Ok(Handled::Ignored);
            }
            self.buffer(&group_id, envelope, body, BufferTable::Decryption)?;
            return Ok(Handled::Buffered);
        }
        match self.stage_group_control(group_id, &body.mls_payload)? {
            ControlStage::Staged => {
                self.flush(group_id, None, None)?;
                Ok(Handled::GroupControl {
                    group_id,
                    epoch: body.epoch,
                })
            }
            // State advanced (ratchet consumed) but nothing staged —
            // snapshot flush keeps the store consistent.
            ControlStage::Consumed => {
                self.flush(group_id, None, None)?;
                Ok(Handled::Ignored)
            }
            // Decrypt failure (the victim): no state change, no flush.
            ControlStage::Rejected => Ok(Handled::Ignored),
        }
    }

    /// Pick the receiver's own ticket binding, switch live route/key to NEW,
    /// persist the transition (canonical live-value semantics: the live
    /// columns take the NEW values, route_id_old is the marker). Fail-closed:
    /// nothing staged or no binding for `own_device_pk` installs NOTHING.
    pub fn apply_group_control(
        &mut self,
        group_id: [u8; 32],
        own_device_pk: &[u8; 32],
    ) -> Result<RouteTransitionState, ServiceError> {
        let staged = self
            .live(group_id)?
            .staged_control
            .clone()
            .ok_or(ServiceError::Mls(ConversationError::Mls("no staged group control")))?;
        // Idempotent against a second install (e.g. the control re-broadcast
        // on the re-proposed lineage): re-deriving from the ALREADY-live
        // route would rotate the window onto itself and kill old-route
        // resolution mid-transition. Only when the staged control is for the
        // key already live, though — a DIFFERENT key is a chained rotation
        // (review fix 4): the second install must go through with
        // `old = live.route_id`, or the admin stays a key behind and stops
        // resolving members' sends.
        {
            let live = self.live(group_id)?;
            if staged.group_route_key.as_slice() == live.group_route_key.as_slice() {
                if let Some(t) = live.transition.as_ref() {
                    return Ok(RouteTransitionState {
                        route_id_old: t.route_id_old,
                        route_id_new: live.route_id,
                        switch_deadline_ms: t.deadline_ms,
                    });
                }
            }
        }
        let binding = staged
            .tickets
            .iter()
            .find(|b| b.member_device_id.as_slice() == own_device_pk)
            .ok_or(ServiceError::Mls(ConversationError::Mls(
                "no ticket binding for this device",
            )))?;
        let key: [u8; 32] = staged
            .group_route_key
            .as_slice()
            .try_into()
            .map_err(|_| ServiceError::Mls(ConversationError::Malformed))?;
        let ticket_claims = ocn_core::ticket::verify_ticket_cryptographic(&binding.ticket)
            .map_err(|_| ServiceError::Mls(ConversationError::Malformed))?;
        let issuer_pk: [u8; 32] = ticket_claims
            .issuer_public_key
            .as_slice()
            .try_into()
            .map_err(|_| ServiceError::Mls(ConversationError::Malformed))?;
        let route_ids = ocn_core::route::derive_route(&group_id, &key, &issuer_pk);
        if ticket_claims.route_salt.as_slice() != route_ids.route_salt.as_slice()
            || ticket_claims.route_id.as_slice() != route_ids.route_id.as_slice()
        {
            return Err(ServiceError::Mls(ConversationError::Malformed));
        }
        let old = {
            let live = self.live_mut(group_id)?;
            let old = live.route_id;
            live.route_id = route_ids.route_id;
            live.group_route_key = key;
            live.route_id_old = old;
            live.route_ticket_new = Some(binding.ticket.encode_to_vec());
            live.transition = Some(RouteTransition {
                route_id_old: old,
                deadline_ms: staged.switch_deadline_ms,
            });
            live.transition_deadline_ms = staged.switch_deadline_ms;
            live.staged_control = None;
            old
        };
        self.flush(group_id, None, None)?;
        Ok(RouteTransitionState {
            route_id_old: old,
            route_id_new: route_ids.route_id,
            switch_deadline_ms: staged.switch_deadline_ms,
        })
    }

    fn handle_proposal(
        &mut self,
        _envelope: &MessageEnvelope,
        body: &ocn_proto::v1::MessageEnvelopeBody,
    ) -> Result<Handled, ServiceError> {
        let group_id = self.resolve_group(&body.route_id)?;
        if body.epoch != self.epoch(group_id)? {
            return Ok(Handled::Ignored);
        }
        let event = {
            let live = self.live_mut(group_id)?;
            live.conversation.process(&live.provider, &body.mls_payload)?
        };
        let (proposer, removes_self) = match event {
            ConversationEvent::ProposalQueued { proposer, removes_self } => (proposer, removes_self),
            _ => {
                return Err(ServiceError::Mls(ConversationError::Mls(
                    "unexpected event on proposal dispatch",
                )))
            }
        };
        self.flush(group_id, None, None)?;
        Ok(Handled::ProposalQueued { group_id, proposer, removes_self })
    }

    fn handle_commit(
        &mut self,
        envelope: &MessageEnvelope,
        body: &ocn_proto::v1::MessageEnvelopeBody,
    ) -> Result<Handled, ServiceError> {
        let group_id = self.resolve_group(&body.route_id)?;
        let local = self.epoch(group_id)?;
        if body.epoch > local {
            // Reorder window: park at most two epochs ahead. The drain
            // cascade lists exact epochs only, so a further row could
            // never be reached — buffering it is pure amplification.
            // TTL/count cleanup lands with the relay work (task 4.4).
            if body.epoch - local > 2 {
                return Ok(Handled::Ignored);
            }
            self.buffer(&group_id, envelope, body, BufferTable::Commits)?;
            return Ok(Handled::Buffered);
        }
        // gap = local - base: 0 -> optimistic apply (spec §4.1 R5), 1 ->
        // concurrent commit against our last advance — arbitrate by id,
        // >= 2 -> pre-image pruned, expired (deterministic drop). The
        // difference form avoids `base + 1` arithmetic on attacker input.
        match local - body.epoch {
            0 => self.apply_commit(envelope, body, group_id),
            1 => self.arbitrate(envelope, body, group_id, local),
            _ => Ok(Handled::Ignored),
        }
    }

    /// gap == 0: optimistic immediate apply with the envelope id as pin
    /// (spec §4.1 R5). Extracted so the 4.3 cascade drains through the
    /// same code path (DRY: one apply implementation).
    fn apply_commit(
        &mut self,
        envelope: &MessageEnvelope,
        body: &ocn_proto::v1::MessageEnvelopeBody,
        group_id: [u8; 32],
    ) -> Result<Handled, ServiceError> {
        self.process_commit_payload(group_id, body, &envelope.message_id)
    }

    /// Validate and apply a commit payload at the local epoch, pinning
    /// `pin_id` as the winning commit. Shared by `handle_commit` (gap 0)
    /// and the drain cascade — one apply implementation (spec §4.1 R5).
    fn process_commit_payload(
        &mut self,
        group_id: [u8; 32],
        body: &ocn_proto::v1::MessageEnvelopeBody,
        pin_id: &[u8],
    ) -> Result<Handled, ServiceError> {
        // Commit envelopes carry the BASE epoch (the epoch the commit
        // applies to); the merge advances the group beyond it. The tree is
        // read on both sides of the merge for the member diff (V1.2 spec
        // §5.1), and the author is looked up in the PRE-commit tree: a
        // remover is no longer in the post-commit one.
        let (before, own_leaf, event) = {
            let live = self.live_mut(group_id)?;
            let before = live.conversation.members()?;
            let own_leaf = live.conversation.own_leaf_index();
            let event = live.conversation.process(&live.provider, &body.mls_payload)?;
            (before, own_leaf, event)
        };
        let (epoch, author_leaf, left_leaves) = match event {
            ConversationEvent::CommitApplied { epoch, author_leaf, left } => {
                (epoch, author_leaf, left)
            }
            ConversationEvent::ExternalJoinProposal => return Ok(Handled::Ignored),
            _ => {
                return Err(ServiceError::Mls(ConversationError::Mls(
                    "unexpected event on commit dispatch",
                )))
            }
        };
        let after = self.live(group_id)?.conversation.members()?;
        let same = |a: &ocn_core::mls::OcnMember, b: &ocn_core::mls::OcnMember| {
            a.user_id == b.user_id && a.device_public_key == b.device_public_key
        };
        let joined = after
            .iter()
            .filter(|m| !before.iter().any(|b| same(m, b)))
            .cloned()
            .collect::<Vec<_>>();
        let removed = before
            .iter()
            .filter(|m| !after.iter().any(|a| same(m, a)))
            .cloned()
            .collect::<Vec<_>>();
        let author = author_leaf.and_then(|leaf| before.iter().find(|m| m.leaf_index == leaf).cloned());
        let left: Vec<ocn_core::mls::OcnMember> = removed
            .iter()
            .filter(|m| left_leaves.contains(&m.leaf_index))
            .cloned()
            .collect();
        // Self-removal is identity-based, never leaf-based: OpenMLS may
        // reuse the freed leaf index for an Add riding in the same commit,
        // and a leaf check would then keep a kicked victim Active for good
        // (review round 1). Our identity comes from the PRE-commit roster;
        // if the own leaf is not in it we were not a member before this
        // commit, so this commit did not remove us.
        let own = before.iter().find(|m| m.leaf_index == own_leaf).cloned();
        let self_removed = own
            .as_ref()
            .is_some_and(|me| !after.iter().any(|m| same(m, me)));
        // Stale pending actions (spec §4.2 lifecycle): an action whose
        // generation is fully past already stood at its E+1 — re-proposing
        // it would re-add present members.
        {
            let live = self.live_mut(group_id)?;
            if let Some((action_base, _)) = live.pending_action.as_ref() {
                if *action_base + 1 < epoch {
                    live.pending_action = None;
                }
            }
        }
        self.flush(group_id, Some(pin_id), None)?;
        if self_removed {
            // V1.2 spec §5.1: the row says Inactive from here on. The live
            // entry stays in the map so a rollback (probe P1) can still
            // rebuild from the pre-epoch snapshot.
            self.store
                .mls_set_status(group_id, MlsConversationStatus::Inactive)?;
        }
        Ok(Handled::CommitApplied { group_id, epoch, joined, removed, author, left })
    }

    /// gap == 1: a concurrent commit from the same pre-image (spec §4.1).
    /// The pinned applied id decides; a smaller candidate wins and triggers
    /// the transactional rollback of §2.5.
    fn arbitrate(
        &mut self,
        envelope: &MessageEnvelope,
        body: &ocn_proto::v1::MessageEnvelopeBody,
        group_id: [u8; 32],
        local: u64,
    ) -> Result<Handled, ServiceError> {
        let applied = self
            .conversation_row(&group_id)?
            .and_then(|row| row.applied_commit_id)
            .map(|id| conv_id(&id))
            .transpose()?;
        let candidate = CommitCandidate {
            message_id: conv_id(&envelope.message_id)?,
            base_epoch: body.epoch,
        };
        match arbiter_decide(local, applied, candidate) {
            Verdict::RollbackAndApply => self.rollback_and_apply(envelope, body, group_id),
            // Loser / duplicate / unpinned local state: keep local (§4.1).
            _ => Ok(Handled::Ignored),
        }
    }

    /// §2.5: rebuild the epoch-E copy, apply the candidate there; on ANY
    /// failure discard the copy and return the error — the live group and
    /// SQLite are untouched. On success atomically swap in the copy.
    fn rollback_and_apply(
        &mut self,
        envelope: &MessageEnvelope,
        body: &ocn_proto::v1::MessageEnvelopeBody,
        group_id: [u8; 32],
    ) -> Result<Handled, ServiceError> {
        let pre_epoch = body.epoch;
        let pre = self
            .store
            .mls_load_epoch_snapshot(&group_id, pre_epoch)?
            .ok_or(ServiceError::Store(ClientStoreError::InvalidIdentifier))?;
        let copy_provider = provider_from_snapshot(&pre)?;
        let mut copy_conv = MlsConversation::load(&copy_provider, group_id)?;
        // Validation step (spec §2.5 step 3): must merge cleanly on the
        // pre-image. A forged/illegal candidate errors here and the copy
        // is simply dropped — no rollback ever happened anywhere.
        let event = copy_conv.process(&copy_provider, &body.mls_payload)?;
        let new_epoch = match event {
            ConversationEvent::CommitApplied { epoch, .. } => epoch,
            _ => {
                return Err(ServiceError::Mls(ConversationError::Mls(
                    "candidate did not yield a commit on the pre-image",
                )))
            }
        };
        let post = snapshot::serialize(copy_provider.storage());
        self.store.mls_rollback_apply(
            &group_id,
            new_epoch,
            &post,
            &envelope.message_id,
            now_ms(),
            None,
        )?;
        // R7: the rebuilt copy's activity decides the status column — a
        // victim rolled back onto a lineage where it is still a member
        // must not stay Inactive (probe P1).
        let rebuilt_active = copy_conv.is_active();
        // Swap the live state to the rebuilt copy (R3: rollback goes
        // through load). Keep the pending action ONLY if the winner
        // overwrote exactly the generation the action targets — otherwise
        // it is obsolete and re-propose must not fire (spec §4.2).
        {
            let live = self.live_mut(group_id)?;
            live.provider = copy_provider;
            live.conversation = copy_conv;
            // Our overwritten commit is no longer broadcast-worthy.
            live.last_commit_envelope = None;
            live.last_commit_payload = None;
            if let Some((action_base, _)) = live.pending_action.as_ref() {
                if *action_base != pre_epoch {
                    live.pending_action = None;
                }
            }
        }
        // Our overwritten commit is off the air: nothing to resend.
        self.store.mls_set_pending_commit_envelope(group_id, None)?;
        self.store.mls_set_status(
            group_id,
            if rebuilt_active {
                MlsConversationStatus::Active
            } else {
                MlsConversationStatus::Inactive
            },
        )?;
        Ok(Handled::RolledBack { group_id, epoch: new_epoch })
    }

    fn buffer(
        &mut self,
        group_id: &[u8; 32],
        envelope: &MessageEnvelope,
        body: &ocn_proto::v1::MessageEnvelopeBody,
        table: BufferTable,
    ) -> Result<(), ServiceError> {
        let record = MlsPendingRecord {
            message_id: envelope.message_id.clone(),
            epoch: body.epoch,
            // V1 has no relay sequence here yet (ordering wired with the
            // relay integration); 0 keeps the schema, drain order within an
            // epoch falls back to insertion order.
            relay_sequence: 0,
            envelope: envelope.encode_to_vec(),
            created_at_ms: now_ms(),
        };
        match table {
            BufferTable::Commits => {
                self.store.mls_buffer_commit(group_id, &record)?;
            }
            BufferTable::Decryption => {
                self.store.mls_buffer_decryption(group_id, &record)?;
            }
        }
        Ok(())
    }

    /// Post-mutation snapshot flush (spec §2.4). Cross-epoch advances prune
    /// history inside `mls_flush_after_mutation`; same-epoch refreshes stay
    /// in place. `applied_commit_id` pins the winning commit envelope id on
    /// the advance path.
    fn flush(
        &mut self,
        group_id: [u8; 32],
        applied_commit_id: Option<&[u8]>,
        business: Option<&BusinessMessageRecord>,
    ) -> Result<(), ServiceError> {
        #[cfg(test)]
        {
            let countdown = self.flush_failpoint.get();
            if countdown > 0 {
                self.flush_failpoint.set(countdown - 1);
                if countdown == 1 {
                    return Err(ServiceError::Store(
                        crate::store::ClientStoreError::InjectedFailure(
                            "test: injected flush failure",
                        ),
                    ));
                }
            }
        }
        let live = self.live_mut(group_id)?;
        let snapshot_bytes = snapshot::serialize(live.provider.storage());
        // Canonical semantics: the transition columns exist ONLY while a
        // dual-track window is active; empty route_id_old is the no-marker.
        // The deadline column doubles as the ROTATED-HISTORY marker: after
        // retirement it keeps the window's deadline (non-zero deadline +
        // empty route_id_old = rotated & retired => NewOnly across restart),
        // while groups that never rotated carry 0.
        let (old_route_col, ticket_col) = match live.transition.as_ref() {
            Some(t) => (t.route_id_old.to_vec(), live.route_ticket_new.clone()),
            None => (Vec::new(), None),
        };
        let deadline_col = live.transition_deadline_ms;
        // R5: our own freshly pinned commit is "pending" until a relay
        // takes it (spec §3.2 `pending_commit_envelope`); the caller
        // resends it from the tick until `note_accepted` clears it.
        let own_pending: Option<Vec<u8>> = live
            .last_commit_envelope
            .as_ref()
            .filter(|env| applied_commit_id == Some(env.message_id.as_slice()))
            .map(|env| env.encode_to_vec());
        let record = MlsConversationRecord {
            group_id: group_id.to_vec(),
            route_id: live.route_id.to_vec(),
            group_route_key: live.group_route_key.to_vec(),
            current_epoch: live.conversation.epoch(),
            applied_commit_id: applied_commit_id.map(|id| id.to_vec()),
            // The upsert rewrites the whole row: the status column follows
            // the live conversation, never a constant. A self-removing commit
            // sets Inactive right after its own flush; the drain's trailing
            // flush (post-cover traffic buffered behind the kick) used to
            // write `Active` here and revive a member that was out.
            status: if live.conversation.is_active() {
                MlsConversationStatus::Active
            } else {
                MlsConversationStatus::Inactive
            },
            created_at_ms: now_ms(),
            route_id_old: old_route_col,
            route_ticket_new: ticket_col,
            transition_deadline_ms: deadline_col,
            last_ticket: live
                .last_ticket
                .as_ref()
                .map(|t| t.encode_to_vec()),
        };
        self.store
            .mls_flush_after_mutation(&record, &snapshot_bytes, business)?;
        if let Some(bytes) = own_pending {
            self.store
                .mls_set_pending_commit_envelope(group_id, Some(&bytes))?;
        }
        Ok(())
    }

    /// Drain buffered messages for a group (spec §4.3 replay). Each loop
    /// iteration first drains the buffered application messages for the
    /// CURRENT epoch — an app message parked for E can never be decrypted
    /// once E -> E+1 has applied — then runs the commit cascade for that
    /// epoch: buffered commits whose base epoch equals local are tried in
    /// ascending message_id order — the FIRST one that validates and
    /// applies is the lexicographically smallest legal winner (a corrupt
    /// minimum can never suppress a real commit: it is deleted and the
    /// next candidate tried). Each advance may unlock the next generation,
    /// so the loop runs to exhaustion.
    pub fn drain(&mut self, group_id: [u8; 32]) -> Result<Vec<DeliveredMessage>, ServiceError> {
        Ok(self
            .drain_tracked(group_id)?
            .delivered
            .into_iter()
            .map(|(_, message)| message)
            .collect())
    }

    /// Replay what the buffer holds for the group's current epoch and
    /// cascade commits (spec §4.3). Unlike `drain`, reports every effect
    /// the chat layer owes a row or an event for (V1.2 spec §5.1/§5.3,
    /// ruling R3).
    pub fn drain_tracked(&mut self, group_id: [u8; 32]) -> Result<DrainOutcome, ServiceError> {
        let mut outcome = DrainOutcome::default();
        loop {
            let (replayed, controls) = self.drain_decryption(group_id)?;
            outcome.delivered.extend(replayed);
            outcome.controls += controls;
            let local = self.epoch(group_id)?;
            let mut pending = self.store.mls_list_buffered_commits(&group_id, local)?;
            if pending.is_empty() {
                break;
            }
            pending.sort_by(|a, b| a.message_id.cmp(&b.message_id));
            let mut applied_any = false;
            for row in &pending {
                match self.decode_and_process_commit(group_id, row, local) {
                    Ok(Handled::CommitApplied { epoch, joined, removed, author, left, .. }) => {
                        outcome.commits.push(CommitEffect { epoch, joined, removed, author, left });
                        applied_any = true;
                        break; // winner found; sweep the rest of this generation
                    }
                    Ok(Handled::RolledBack { .. }) => {
                        outcome.rolled_back = true;
                        applied_any = true;
                        break;
                    }
                    // Poisoned (decode / MLS validation / bad envelope):
                    // the sweep below deletes it and the next candidate is
                    // tried. Store and state errors abort the drain with
                    // every row intact — deleting on a transient failure
                    // could destroy the winning commit while the live
                    // group has already merged it.
                    Err(ServiceError::Proto(_) | ServiceError::Mls(_) | ServiceError::BadEnvelope) => {}
                    Err(e) => return Err(e),
                    Ok(_) => {}
                }
            }
            // One stroke: the winner's row AND every loser/poisoned row of
            // this epoch leave the buffer — a wedged buffer cannot loop.
            for row in &pending {
                self.store
                    .mls_delete_buffered_commit(&group_id, &row.message_id)?;
            }
            if !applied_any {
                break;
            }
        }
        Ok(outcome)
    }

    /// Whether a GROUP_CONTROL is staged and waiting for
    /// `apply_group_control` (V1.2 spec §5.3).
    pub fn has_staged_control(&self, group_id: [u8; 32]) -> Result<bool, ServiceError> {
        Ok(self.live(group_id)?.staged_control.is_some())
    }

    /// The rotation armed on the row (R5): (route key, switch deadline).
    pub fn pending_route(&self, group_id: [u8; 32]) -> Result<Option<([u8; 32], u64)>, ServiceError> {
        Ok(self.store.mls_pending_route(group_id)?)
    }

    /// Our latest commit that no relay has confirmed yet (R5).
    pub fn pending_commit(&self, group_id: [u8; 32]) -> Result<Option<MessageEnvelope>, ServiceError> {
        Ok(self
            .store
            .mls_pending_commit_envelope(group_id)?
            .and_then(|bytes| MessageEnvelope::decode(bytes.as_slice()).ok()))
    }

    /// Every active group with an unconfirmed commit of ours (R5): the
    /// tick resends each.
    pub fn groups_with_pending_commit(&self) -> Result<Vec<[u8; 32]>, ServiceError> {
        Ok(self.store.mls_list_pending_commit_groups()?)
    }

    /// A relay took (or already held) `message_id` (R5): if it is our
    /// pending commit for `group_id`, the resend loop ends.
    pub fn note_accepted(&mut self, group_id: [u8; 32], message_id: &[u8]) -> Result<(), ServiceError> {
        if let Some(env) = self.pending_commit(group_id)? {
            if env.message_id.as_slice() == message_id {
                self.store.mls_set_pending_commit_envelope(group_id, None)?;
            }
        }
        Ok(())
    }

    /// Rebuild the in-memory rotation from the row after a restart
    /// (spec §5.3 self-heal). Tickets are minted at control build time,
    /// so only the key, the deadline and the minimum epoch are needed.
    pub fn ensure_pending_rotation(&mut self, group_id: [u8; 32]) -> Result<(), ServiceError> {
        let Some((key, deadline_ms)) = self.store.mls_pending_route(group_id)? else {
            return Ok(());
        };
        // Task 6 review minor: an Inactive row (deposed admin / leaver)
        // must not arm a rotation — and after a restart it has no live
        // entry at all, so this answers `Ok(())` rather than `UnknownGroup`.
        if self.conversation_row(&group_id)?.map(|r| r.status) != Some(MlsConversationStatus::Active) {
            return Ok(());
        }
        let live = self.live_mut(group_id)?;
        if live.pending_rotation.is_none() {
            live.pending_rotation = Some(PendingRotation {
                route_key_new: key,
                deadline_ms,
                tickets: Vec::new(),
                epoch_min: live.conversation.epoch(),
            });
        }
        Ok(())
    }

    /// Decode one buffered commit row and process it if its base epoch is
    /// still current. Decode errors count as poisoned (the caller deletes
    /// the row either way).
    fn decode_and_process_commit(
        &mut self,
        group_id: [u8; 32],
        row: &MlsPendingRecord,
        local: u64,
    ) -> Result<Handled, ServiceError> {
        let envelope = MessageEnvelope::decode(row.envelope.as_slice())?;
        let body = ocn_proto::v1::MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())?;
        if body.epoch != local {
            // Stale generation: parked for an epoch that arrived another way.
            return Ok(Handled::Ignored);
        }
        self.process_commit_payload(group_id, &body, &row.message_id)
    }

    /// Drain buffered application messages for the current epoch. Buffered
    /// envelopes were signature-verified and deduped when parked, so they
    /// are processed directly — re-entering `handle_envelope` would
    /// self-ignore on dedup.
    fn drain_decryption(
        &mut self,
        group_id: [u8; 32],
    ) -> Result<(Vec<(MessageEnvelope, DeliveredMessage)>, usize), ServiceError> {
        let epoch = self.epoch(group_id)?;
        let pending = self.store.mls_list_buffered_decryption(&group_id, epoch)?;
        let had_pending = !pending.is_empty();
        let mut delivered = Vec::new();
        let mut controls = 0usize;
        for record in pending {
            let envelope = MessageEnvelope::decode(record.envelope.as_slice())?;
            let body = ocn_proto::v1::MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())?;
            if body.epoch != epoch {
                // Stale row (parked for an epoch that arrived via another
                // commit); drop it.
                self.store
                    .mls_delete_buffered_decryption(&group_id, &record.message_id)?;
                continue;
            }
            // Per-row error isolation: one poisoned row (its ratchet
            // generation is consumed for good) must not abort the loop,
            // skip the trailing snapshot flush, or wedge the buffer —
            // spec §2.4 recovery re-pushes via relay resync, not this row.
            // GROUP_CONTROL rows take the FULL control path — never a
            // business delivery (the payload is a protobuf control message,
            // and apply_group_control needs it staged).
            if MessageType::try_from(body.message_type) == Ok(MessageType::GroupControl) {
                if let ControlStage::Rejected = self.stage_group_control(group_id, &body.mls_payload)? {
                    self.store
                        .mls_delete_buffered_decryption(&group_id, &record.message_id)?;
                    continue;
                }
                controls += 1;
            } else {
                let outcome = {
                    let live = self.live_mut(group_id)?;
                    live.conversation
                        .process(&live.provider, &body.mls_payload)
                };
                match outcome {
                    Ok(event) => {
                        if let ConversationEvent::Application { sender, payload } = event {
                            delivered.push((envelope, DeliveredMessage { sender, payload }));
                        }
                    }
                    Err(_) => {
                        self.store
                            .mls_delete_buffered_decryption(&group_id, &record.message_id)?;
                        continue;
                    }
                }
            }
            self.store
                .mls_delete_buffered_decryption(&group_id, &record.message_id)?;
        }
        if had_pending {
            self.flush(group_id, None, None)?;
        }
        Ok((delivered, controls))
    }
}

fn conv_id(bytes: &[u8]) -> Result<[u8; 32], ServiceError> {
    bytes
        .try_into()
        .map_err(|_| ServiceError::Mls(ConversationError::Malformed))
}

/// Relay member-binding gate form: the multihash PeerId bytes of a device
/// key (the relay compares this against both ticket claims.member_peer_id
/// and body.sender_peer_id). Always succeeds for a 32-byte key — identity
/// multihash encoding is length-checked only, so no panic on
/// attacker-influenced keys.
fn peer_id_bytes(device_pk: &[u8; 32]) -> Vec<u8> {
    ocn_net::peer_id_from_ed25519(device_pk)
        .expect("32-byte ed25519 key always yields a PeerId")
        .to_bytes()
        .to_vec()
}

/// A ticket's claims, or None when they do not decode.
fn ticket_claims(ticket: &GroupAdmissionTicket) -> Option<GroupAdmissionTicketClaims> {
    GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice()).ok()
}

fn conv_route(bytes: &[u8]) -> Result<[u8; 32], ServiceError> {
    bytes
        .try_into()
        .map_err(|_| ServiceError::Mls(ConversationError::Malformed))
}

/// Route id from an admission ticket's claims. V1 decodes the claims without
/// issuer verification here — envelope/ticket signature checking stays with
/// the relay admission layer; the length check keeps it bounded.
fn ticket_route(ticket: &GroupAdmissionTicket) -> Result<Vec<u8>, ServiceError> {
    let claims = GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice())?;
    Ok(claims.route_id)
}

fn provider_from_snapshot(bytes: &[u8]) -> Result<MlsProvider, ServiceError> {
    let storage =
        snapshot::restore(bytes).map_err(|_| ServiceError::Mls(ConversationError::Malformed))?;
    Ok(MlsProvider::from_storage(storage))
}

#[cfg(test)]
mod tests {
    use crate::mls::{Handled, PendingAdminAction, RoutePhase, ServiceError};
    use crate::store::{BusinessMessageRecord, ClientStore, ClientStoreError, MlsConversationStatus};
    use ocn_proto::wire_sign::{domain_sha256, DOMAIN_MSG_ID};
    use prost::Message as _;
    use ocn_core::envelope::{build_envelope, verify_envelope};
    use ocn_core::identity::{DeviceIdentity, RootIdentity};
    use ocn_core::mls::OcnSigner;
    use ocn_core::mls::{
        key_package_hash, key_package_init_key, seal_welcome_pack, KeyPackage, MlsProvider,
    };
    use ocn_proto::v1::{
        GroupAdmissionTicket, GroupAdmissionTicketClaims, GroupRole, MessageEnvelope,
        MessageEnvelopeBody, MessageType, ProtocolVersion,
    };
    use ocn_core::ticket::issue_ticket;

    const NOW: u64 = 1_800_000_000_000;

    struct Member {
        device: &'static DeviceIdentity,
        user_id: [u8; 32],
        credential: ocn_core::mls::CredentialWithKey,
    }

    fn member(user: u8, device: u8) -> Member {
        let device: &'static DeviceIdentity =
            Box::leak(Box::new(DeviceIdentity::from_secret([device; 32])));
        let user_id = RootIdentity::from_secret([user; 32]).user_id();
        let credential = OcnSigner::credential(&user_id, device);
        Member {
            device,
            user_id,
            credential,
        }
    }

    fn service() -> crate::mls::MlsService {
        crate::mls::MlsService::open(ClientStore::open_in_memory().expect("store"))
            .expect("service")
    }

    #[test]
    fn last_ticket_survives_service_reopen() {
        // Acceptance ③ (2026-11-23): a restarted desktop could not send —
        // "no cached route ticket for the commit envelope". last_ticket
        // lived only in the in-memory LiveGroup; the reload path restored
        // None. It must round-trip through the store.
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("mls.db");
        let group_id = [7u8; 32];
        let route_id = default_route_id();
        let key = [3u8; 32];
        {
            let ma = member(1, 1);
            let sa = OcnSigner::new(ma.device);
            let mut mls = crate::mls::MlsService::open(
                ClientStore::open(&path).expect("store"),
            )
            .expect("service");
            mls.create_group(&sa, &ma.credential, group_id, route_id, key)
                .expect("create");
            mls.set_route_ticket(group_id, ticket_for(&ma, route_id))
                .expect("set ticket");
        }
        let reopened = crate::mls::MlsService::open(
            ClientStore::open(&path).expect("store reopen"),
        )
        .expect("service reopen");
        let ticket = reopened
            .current_route_ticket(group_id)
            .expect("ticket must survive a service reopen");
        let claims = GroupAdmissionTicketClaims::decode(
            ticket.claims_bytes.as_slice(),
        )
        .expect("persisted ticket decodes");
        assert_eq!(claims.route_id.as_slice(), route_id);
    }

    #[test]
    fn store_accessor_exposes_the_owned_store() {
        let mls = service();
        // Compiles + returns a borrow of the same store the service owns;
        // behavior is covered by the chat CRUD tests in store.rs.
        let _: &ClientStore = mls.store();
    }

    fn default_route_id() -> [u8; 32] {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        ocn_core::route::derive_route(&[7u8; 32], &[3u8; 32], &issuer.public_key()).route_id
    }

    fn ticket_for(m: &Member, route_id: [u8; 32]) -> GroupAdmissionTicket {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        issue_ticket(
            &issuer,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: route_id.to_vec(),
                member_user_id: m.user_id.to_vec(),
                member_device_id: m.device.public_key().to_vec(),
                member_peer_id: m.device.public_key().to_vec(),
                member_device_public_key: m.device.public_key().to_vec(),
                role: GroupRole::Member as i32,
                valid_from_ms: NOW - 1_000,
                expires_at_ms: NOW + 1_000_000,
                epoch_min: 0,
                epoch_max: 100,
                permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
                issuer_user_id: vec![],
                issuer_public_key: vec![],
                route_salt: ocn_core::route::derive_route_salt(&[7u8; 32], &[3u8; 32]).to_vec(),
            },
        )
    }

    /// Wrap arbitrary mls_payload bytes into a signed envelope from `sender`.
    fn envelope_from(
        sender: &Member,
        route_id: [u8; 32],
        epoch: u64,
        message_type: MessageType,
        mls_payload: Vec<u8>,
        ticket: GroupAdmissionTicket,
    ) -> MessageEnvelope {
        envelope_from_at(sender, route_id, epoch, message_type, mls_payload, ticket, NOW)
    }

    fn envelope_from_at(
        sender: &Member,
        route_id: [u8; 32],
        epoch: u64,
        message_type: MessageType,
        mls_payload: Vec<u8>,
        ticket: GroupAdmissionTicket,
        created_at_ms: u64,
    ) -> MessageEnvelope {
        let body = MessageEnvelopeBody {
            version: Some(ProtocolVersion {
                major: 1,
                minor: 0,
                patch: 0,
            }),
            route_id: route_id.to_vec(),
            sender_peer_id: sender.device.public_key().to_vec(),
            sender_device_id: sender.device.public_key().to_vec(),
            epoch,
            message_type: message_type as i32,
            created_at_ms,
            ttl_seconds: 600,
            mls_payload,
            sender_card: Vec::new(),
        };
        build_envelope(sender.device, &body, ticket)
    }

    fn business(id: u8) -> BusinessMessageRecord {
        BusinessMessageRecord {
            message_id: vec![id; 32],
            route_id: vec![9; 32],
            envelope_bytes: vec![id; 16],
            created_at_ms: NOW,
            stored_at_ms: NOW,
        }
    }

    /// A creates a group and invites B via the full pack flow; B has
    /// pre-generated a KeyPackage through its own service.
    fn group_with_b(
        a: &mut crate::mls::MlsService,
        sa: &OcnSigner<'static>,
        ma: &Member,
        b: &mut crate::mls::MlsService,
        sb: &OcnSigner<'static>,
        mb: &Member,
    ) -> ([u8; 32], [u8; 32], MessageEnvelope) {
        let group_id = [7u8; 32];
        let route_id = default_route_id();
        let key = [3u8; 32];
        a.create_group(sa, &ma.credential, group_id, route_id, key)
            .expect("A creates");
        let prepared = b
            .prepare_key_package(sb, &mb.credential)
            .expect("B prepares");
        let pack = a
            .invite(sa, group_id, &prepared.key_package, &ticket_for(mb, route_id))
            .expect("A invites");
        let welcome = envelope_from(
            ma,
            route_id,
            1,
            MessageType::MlsWelcome,
            pack,
            ticket_for(ma, route_id),
        );
        (group_id, route_id, welcome)
    }

    #[test]
    fn send_receive_round_trip_between_services() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);

        let handled = b
            .handle_envelope(&welcome, &ma.device.public_key())
            .expect("B handles welcome");
        assert!(matches!(
            handled,
            crate::mls::Handled::JoinCompleted { group_id: g, epoch: 1 } if g == group_id
        ));

        let ticket = ticket_for(&ma, route_id);
        let env = a
            .send_envelope(&sa, group_id, b"hello-b", &ticket, None)
            .expect("A sends");
        let delivered = b
            .handle_envelope(&env, &ma.device.public_key())
            .expect("B receives");
        match delivered {
            crate::mls::Handled::Delivered { group_id: g, message } => {
                assert_eq!(g, group_id);
                assert_eq!(message.payload, b"hello-b");
                assert_eq!(message.sender.device_public_key, ma.device.public_key());
            }
            other => panic!("expected Delivered, got {other:?}"),
        }
    }

    #[test]
    fn external_join_converges_all_members() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        let handled_b = b
            .handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        assert!(matches!(
            handled_b,
            crate::mls::Handled::JoinCompleted { .. }
        ));

        // C joins externally off A's exported GroupInfo.
        let group_info = a
            .export_group_info_bytes(&sa, group_id)
            .expect("A exports");
        let c_ticket = ticket_for(&mc, route_id);
        let commit_env = c
            .external_join(&sc, &mc.credential, &group_info, &c_ticket)
            .expect("C external joins");

        let applied_a = a
            .handle_envelope(&commit_env, &mc.device.public_key())
            .expect("A applies C's commit");
        let applied_b = b
            .handle_envelope(&commit_env, &mc.device.public_key())
            .expect("B applies C's commit");
        assert!(matches!(
            applied_a,
            crate::mls::Handled::CommitApplied { .. }
        ));
        assert!(matches!(
            applied_b,
            crate::mls::Handled::CommitApplied { .. }
        ));

        // A's message now reaches both B and C.
        let ticket = ticket_for(&ma, route_id);
        let env = a
            .send_envelope(&sa, group_id, b"all-here", &ticket, None)
            .expect("A sends");
        for svc in [&mut b, &mut c] {
            match svc
                .handle_envelope(&env, &ma.device.public_key())
                .expect("peer receives")
            {
                crate::mls::Handled::Delivered { message, .. } => {
                    assert_eq!(message.payload, b"all-here");
                }
                other => panic!("expected Delivered, got {other:?}"),
            }
        }
        // C's landed row carries the ticket's route_id and is Active.
        let row = c
            .conversation_row(&group_id)
            .expect("row")
            .expect("present");
        assert_eq!(row.route_id, route_id.to_vec());
        assert_eq!(row.status, MlsConversationStatus::Active);
    }

    #[test]
    fn future_epoch_messages_buffer_then_drain() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // A invites C; only C receives the commit envelope (B misses it).
        let prepared_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares");
        a.invite(&sa, group_id, &prepared_c.key_package, &ticket_for(&mc, route_id))
            .expect("A invites C");
        // A's next application message flies at the new epoch; B sees it first.
        let ticket = ticket_for(&ma, route_id);
        let app_env = a
            .send_envelope(&sa, group_id, b"post-commit", &ticket, None)
            .expect("A sends");
        let buffered = b
            .handle_envelope(&app_env, &ma.device.public_key())
            .expect("B buffers");
        assert!(matches!(buffered, crate::mls::Handled::Buffered));

        // Now the commit envelope reaches B.
        let commit_env = envelope_from(
            &ma,
            route_id,
            a.epoch(group_id).expect("epoch") - 1,
            MessageType::MlsCommit,
            a.last_commit_payload(group_id).expect("commit payload"),
            ticket.clone(),
        );
        let applied = b
            .handle_envelope(&commit_env, &ma.device.public_key())
            .expect("B applies");
        assert!(matches!(
            applied,
            crate::mls::Handled::CommitApplied { .. }
        ));
        let drained = b.drain(group_id).expect("B drains");
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].payload, b"post-commit");
    }

    /// Review Focus #4: a consumed Welcome must never land the group twice.
    #[test]
    fn welcome_consumed_twice_fails_cleanly() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        assert!(matches!(
            b.handle_envelope(&welcome, &ma.device.public_key()).expect("first join"),
            crate::mls::Handled::JoinCompleted { .. }
        ));
        // Identical envelope replay: dedup swallows it.
        assert!(matches!(
            b.handle_envelope(&welcome, &ma.device.public_key()).expect("replay"),
            crate::mls::Handled::Ignored
        ));
        // A re-signed envelope carrying the same pack: the KeyPackage row is
        // already consumed -> clean store error, no state change.
        let forged = envelope_from_at(
            &ma,
            route_id,
            1,
            MessageType::MlsWelcome,
            verify_envelope(&welcome, &ma.device.public_key())
                .expect("body")
                .mls_payload
                .clone(),
            ticket_for(&ma, route_id),
            NOW + 1,
        );
        assert!(b.handle_envelope(&forged, &ma.device.public_key()).is_err());
        let row = b.conversation_row(&group_id).expect("row").expect("present");
        assert_eq!(row.current_epoch, 1);
    }

    /// Security fix (acceptance 2026-11-23): a Welcome that opens against a
    /// pre-generated KeyPackage but then fails validation must leave the
    /// package and its init key in place. Consuming them first let a single
    /// forged Welcome burn the card — every later legitimate invite found
    /// no key to open with.
    #[test]
    fn welcome_with_forged_ticket_does_not_burn_the_key_package() {
        rejected_welcome_leaves_key_package_usable(|key_package| {
            let route = forged_route_id();
            let mut ticket = ticket_for(&member(2, 2), route);
            ticket.signature[0] ^= 0xff;
            forged_welcome(key_package, ticket, false)
        });
    }

    #[test]
    fn welcome_with_foreign_route_salt_does_not_burn_the_key_package() {
        rejected_welcome_leaves_key_package_usable(|key_package| {
            // A cryptographically valid ticket, but issued for another
            // group: its route_salt does not match the pack's route key.
            let ticket = ticket_for(&member(2, 2), default_route_id());
            forged_welcome(key_package, ticket, false)
        });
    }

    #[test]
    fn welcome_with_malformed_mls_payload_does_not_burn_the_key_package() {
        rejected_welcome_leaves_key_package_usable(|key_package| {
            let route = forged_route_id();
            let ticket = ticket_for(&member(2, 2), route);
            forged_welcome(key_package, ticket, true)
        });
    }

    fn forged_route_id() -> [u8; 32] {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        ocn_core::route::derive_route(&[8u8; 32], &[3u8; 32], &issuer.public_key()).route_id
    }

    /// Run `forge` against a pre-generated KeyPackage, feed the forged
    /// Welcome to its owner and demand a rejection that leaves the package
    /// usable: A's legitimate invite with the same package must still join.
    fn rejected_welcome_leaves_key_package_usable(
        forge: impl FnOnce(&KeyPackage) -> (Member, MessageEnvelope),
    ) {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut b = service();
        let prepared = b
            .prepare_key_package(&sb, &mb.credential)
            .expect("B prepares");

        let (attacker, forged) = forge(&prepared.key_package);
        assert!(
            b.handle_envelope(&forged, &attacker.device.public_key())
                .is_err(),
            "the forged Welcome must be rejected"
        );
        assert!(
            b.conversation_row(&[8u8; 32])
                .expect("rows")
                .is_none(),
            "the forged group must not land"
        );
        assert_eq!(
            b.store()
                .mls_get_key_package(&prepared.hash)
                .expect("read package"),
            Some(prepared.snapshot),
            "a rejected Welcome must not consume the KeyPackage"
        );

        // The same package still joins a legitimate group.
        let mut a = service();
        let group_id = [7u8; 32];
        let route_id = default_route_id();
        a.create_group(&sa, &ma.credential, group_id, route_id, [3u8; 32])
            .expect("A creates");
        let pack = a
            .invite(&sa, group_id, &prepared.key_package, &ticket_for(&mb, route_id))
            .expect("A invites with the SAME package");
        let welcome = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsWelcome,
            pack,
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&welcome, &ma.device.public_key())
            .expect("the legitimate Welcome must still join");
        assert!(matches!(
            handled,
            crate::mls::Handled::JoinCompleted { epoch: 1, .. }
        ));
    }

    /// M (member 3) seals a Welcome pack to B's KeyPackage around `ticket`
    /// — or around bytes that are not an MLS Welcome at all when
    /// `garbage_welcome` is set — and signs the MLS_WELCOME envelope.
    fn forged_welcome(
        key_package: &KeyPackage,
        ticket: GroupAdmissionTicket,
        garbage_welcome: bool,
    ) -> (Member, MessageEnvelope) {
        let mm = member(3, 3);
        let sm = OcnSigner::new(mm.device);
        let mut m = service();
        let group_id = [8u8; 32];
        let key = [3u8; 32];
        let route_id = forged_route_id();
        m.create_group(&sm, &mm.credential, group_id, route_id, key)
            .expect("M creates");
        let pack = if garbage_welcome {
            let provider = MlsProvider::new();
            let hash = key_package_hash(&provider, key_package).expect("hash");
            let init_key = key_package_init_key(key_package).expect("init key");
            seal_welcome_pack(
                &provider,
                b"not an mls welcome",
                &[],
                &init_key,
                key,
                hash,
                &ticket,
            )
            .expect("M seals a garbage pack")
        } else {
            m.invite(&sm, group_id, key_package, &ticket)
                .expect("M seals a pack")
        };
        let envelope = envelope_from(
            &mm,
            route_id,
            1,
            MessageType::MlsWelcome,
            pack,
            ticket_for(&mm, route_id),
        );
        (mm, envelope)
    }

    /// Review Focus #2: forged GroupInfo invite errs, leaves no rows.
    #[test]
    fn forged_group_info_is_rejected_and_leaves_no_state() {
        let ma = member(1, 1);
        let mc = member(3, 3);
        let sa = OcnSigner::new(ma.device);
        let sc = OcnSigner::new(mc.device);
        let mut a = service();
        let mut c = service();
        let route_id = default_route_id();
        a.create_group(&sa, &ma.credential, [7u8; 32], route_id, [3u8; 32])
            .expect("A creates");
        let group_info = a.export_group_info_bytes(&sa, [7u8; 32]).expect("export");
        let mut forged = group_info.clone();
        let last = forged.len() - 1;
        forged[last] ^= 0xff;
        assert!(
            c.external_join(&sc, &mc.credential, &forged, &ticket_for(&mc, route_id))
                .is_err(),
            "forged group info must be rejected"
        );
        assert!(
            c.conversation_rows().expect("list").is_empty(),
            "no conversation row may exist after a forged join"
        );
        let _ = sa;
    }

    /// Review Focus #1 at the service layer: garbage payloads signed by a
    /// member must Err or Ignore without panic, and the service keeps working.
    #[test]
    fn handle_envelope_survives_fuzzed_payloads() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        let ticket = ticket_for(&ma, route_id);
        for payload in [
            Vec::new(),
            vec![0xff; 10],
            vec![0x17, 0x42, 0x00, 0x01],
        ] {
            let env = envelope_from(&ma, route_id, 1, MessageType::MlsApplication, payload, ticket.clone());
            let result = b.handle_envelope(&env, &ma.device.public_key());
            assert!(
                matches!(result, Ok(crate::mls::Handled::Ignored)) || result.is_err(),
                "fuzzed payload must Err or Ignore, never panic: {result:?}"
            );
        }
        // The service still processes a good message afterwards.
        let env = a
            .send_envelope(&sa, group_id, b"still-alive", &ticket, None)
            .expect("A sends after fuzz");
        match b
            .handle_envelope(&env, &ma.device.public_key())
            .expect("good message after fuzz")
        {
            crate::mls::Handled::Delivered { message, .. } => {
                assert_eq!(message.payload, b"still-alive");
            }
            other => panic!("expected Delivered, got {other:?}"),
        }
    }

    /// Review Focus #3: every send flushes the snapshot; the optional
    /// business row lands in the same transaction.
    #[test]
    fn send_flushes_snapshot_with_business_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("client.db");
        let ma = member(1, 1);
        let sa = OcnSigner::new(ma.device);
        let mut a =
            crate::mls::MlsService::open(ClientStore::open(&path).expect("store")).expect("service");
        let route_id = default_route_id();
        a.create_group(&sa, &ma.credential, [7u8; 32], route_id, [3u8; 32])
            .expect("A creates");
        let pre_send = a.latest_snapshot_bytes([7u8; 32]).expect("snapshot read");
        let env = a
            .send_envelope(&sa, [7u8; 32], b"flush-me", &ticket_for(&ma, route_id), Some(&business(5)))
            .expect("A sends");
        // Reopen the store: both the refreshed snapshot and the business row
        // survived — they only both exist if the single transaction committed.
        let reopened =
            crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen")).expect("service");
        let post_send = reopened.latest_snapshot_bytes([7u8; 32]).expect("snapshot read");
        assert_ne!(pre_send, post_send, "send must refresh the snapshot");
        let count = reopened.business_row_count(&[5u8; 32]).expect("business read");
        assert_eq!(count, 1);
        assert_eq!(verify_envelope(&env, &ma.device.public_key()).expect("body").epoch, 0);
    }

    /// Review fix: a future-epoch commit must land in the commits table, not
    /// the decryption table — the 4.3 arbiter reads commits, and drain must
    /// never merge a commit through the application path.
    #[test]
    fn future_epoch_commit_buffers_into_commits_table() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let md = member(4, 4);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let sd = OcnSigner::new(md.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let mut d = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // A invites C and D; B receives nothing and stays at the old epoch.
        let prepared_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares");
        a.invite(&sa, group_id, &prepared_c.key_package, &ticket_for(&mc, route_id))
            .expect("A invites C");
        let prepared_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("D prepares");
        a.invite(&sa, group_id, &prepared_d.key_package, &ticket_for(&md, route_id))
            .expect("A invites D");

        // D's add commit carries the BASE epoch (A's epoch - 1) — future for B.
        let base_epoch = a.epoch(group_id).expect("epoch") - 1;
        let commit_env = envelope_from(
            &ma,
            route_id,
            base_epoch,
            MessageType::MlsCommit,
            a.last_commit_payload(group_id).expect("commit payload"),
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&commit_env, &ma.device.public_key())
            .expect("B buffers");
        assert!(matches!(handled, crate::mls::Handled::Buffered));
        assert_eq!(
            b.store
                .mls_list_buffered_commits(&group_id, base_epoch)
                .expect("commits")
                .len(),
            1,
            "future commit must land in the commits table"
        );
        assert!(
            b.store
                .mls_list_buffered_decryption(&group_id, base_epoch)
                .expect("decryption")
                .is_empty(),
            "a commit must never pollute the decryption table"
        );
        assert!(
            b.drain(group_id).expect("drain").is_empty(),
            "drain must not merge commits"
        );
    }

    /// Review fix: an ordinary flush must preserve the pinned
    /// applied_commit_id — the 4.1 arbiter contract depends on it.
    #[test]
    fn applied_commit_id_survives_subsequent_flush() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // A invites C; B receives the commit and pins its id.
        let prepared_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares");
        a.invite(&sa, group_id, &prepared_c.key_package, &ticket_for(&mc, route_id))
            .expect("A invites C");
        let commit_env = envelope_from(
            &ma,
            route_id,
            a.epoch(group_id).expect("epoch") - 1,
            MessageType::MlsCommit,
            a.last_commit_payload(group_id).expect("commit payload"),
            ticket_for(&ma, route_id),
        );
        assert!(matches!(
            b.handle_envelope(&commit_env, &ma.device.public_key())
                .expect("B applies"),
            crate::mls::Handled::CommitApplied { .. }
        ));
        let pinned = b
            .conversation_row(&group_id)
            .expect("row read")
            .expect("row exists")
            .applied_commit_id;
        assert!(pinned.is_some(), "commit application pins the commit id");

        // The next ordinary application message must not wipe the pin.
        let app = a
            .send_envelope(&sa, group_id, b"after", &ticket_for(&ma, route_id), None)
            .expect("A sends");
        b.handle_envelope(&app, &ma.device.public_key())
            .expect("B receives");
        let after = b
            .conversation_row(&group_id)
            .expect("row read")
            .expect("row exists")
            .applied_commit_id;
        assert_eq!(
            after, pinned,
            "ordinary flush must preserve the pinned commit id"
        );
    }

    /// Review fix: a poisoned buffered row must not abort the drain mid-loop
    /// (skipping the snapshot flush) nor wedge the buffer forever.
    #[test]
    fn drain_survives_a_poisoned_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("b.db");
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let mut a = service();
        // B runs on disk so the post-drain flush is proven across a restart.
        let mut b = crate::mls::MlsService::open(ClientStore::open(&path).expect("store"))
            .expect("B service");
        let mut c = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // A invites C; B receives nothing (stays at epoch 1).
        let prepared_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares");
        a.invite(&sa, group_id, &prepared_c.key_package, &ticket_for(&mc, route_id))
            .expect("A invites C");
        let new_epoch = a.epoch(group_id).expect("epoch");

        // B parks a poisoned application envelope at the future epoch.
        let poisoned = envelope_from(
            &ma,
            route_id,
            new_epoch,
            MessageType::MlsApplication,
            vec![0xff; 64],
            ticket_for(&ma, route_id),
        );
        assert!(matches!(
            b.handle_envelope(&poisoned, &ma.device.public_key())
                .expect("poisoned row buffers"),
            crate::mls::Handled::Buffered
        ));
        // A's real message at the new epoch, also parked at B.
        let good_env = a
            .send_envelope(&sa, group_id, b"good", &ticket_for(&ma, route_id), None)
            .expect("A sends");
        assert!(matches!(
            b.handle_envelope(&good_env, &ma.device.public_key())
                .expect("good row buffers"),
            crate::mls::Handled::Buffered
        ));

        // C's join commit brings B to the new epoch; drain replays the buffer.
        let commit_env = envelope_from(
            &ma,
            route_id,
            new_epoch - 1,
            MessageType::MlsCommit,
            a.last_commit_payload(group_id).expect("commit payload"),
            ticket_for(&ma, route_id),
        );
        assert!(matches!(
            b.handle_envelope(&commit_env, &ma.device.public_key())
                .expect("commit applies"),
            crate::mls::Handled::CommitApplied { .. }
        ));
        let drained = b
            .drain(group_id)
            .expect("drain survives the poisoned row");
        assert_eq!(drained.len(), 1, "the good message must still deliver");
        assert_eq!(drained[0].payload, b"good");
        assert!(
            b.drain(group_id).expect("drain again").is_empty(),
            "the poisoned row must not wedge the buffer"
        );

        // The post-drain flush survived: a restart still receives.
        drop(b);
        let mut b = crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen"))
            .expect("B after restart");
        let next = a
            .send_envelope(&sa, group_id, b"next", &ticket_for(&ma, route_id), None)
            .expect("A sends");
        assert!(matches!(
            b.handle_envelope(&next, &ma.device.public_key())
                .expect("post-restart receive"),
            crate::mls::Handled::Delivered { .. }
        ));
    }

    /// Review fix: a failed envelope must stay replayable — processing may
    /// not burn the dedup id for the TTL (spec §2.4 sync re-push path).
    #[test]
    fn failed_processing_does_not_burn_dedup() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // Valid envelope shape, garbage MLS payload: process fails.
        let bad = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsApplication,
            vec![0xde, 0xad, 0xbe, 0xef],
            ticket_for(&ma, route_id),
        );
        assert!(
            b.handle_envelope(&bad, &ma.device.public_key()).is_err(),
            "garbage payload must fail"
        );
        assert!(
            b.handle_envelope(&bad, &ma.device.public_key()).is_err(),
            "re-delivery must retry (Err again), not dedup-ignore (Ok(Ignored))"
        );
        let _ = group_id;
    }

    /// Review fix: pre-generating a second KeyPackage must not orphan the
    /// first — packs sealed to either package must still open.
    #[test]
    fn second_prepared_package_does_not_orphan_the_first() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let group_id = [7u8; 32];
        let route_id = default_route_id();
        let kp1 = b
            .prepare_key_package(&sb, &mb.credential)
            .expect("first package");
        let _kp2 = b
            .prepare_key_package(&sb, &mb.credential)
            .expect("second package");
        a.create_group(&sa, &ma.credential, group_id, route_id, [3u8; 32])
            .expect("A creates");
        let pack = a
            .invite(&sa, group_id, &kp1.key_package, &ticket_for(&mb, route_id))
            .expect("A invites with the FIRST package");
        let welcome = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsWelcome,
            pack,
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins with the first package");
        assert!(matches!(
            handled,
            crate::mls::Handled::JoinCompleted { .. }
        ));
    }

    /// Review fix: an external joiner holds no route key — inviting from
    /// that state must fail loudly, not silently seal a zero key.
    #[test]
    fn external_joiner_cannot_invite_with_zero_route_key() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let md = member(4, 4);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let sd = OcnSigner::new(md.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let mut d = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // C external-joins; the members converge.
        let group_info = a
            .export_group_info_bytes(&sa, group_id)
            .expect("A exports GroupInfo");
        let join_commit = c
            .external_join(&sc, &mc.credential, &group_info, &ticket_for(&mc, route_id))
            .expect("C external join");
        a.handle_envelope(&join_commit, &mc.device.public_key())
            .expect("A applies");
        b.handle_envelope(&join_commit, &mc.device.public_key())
            .expect("B applies");

        // C has no route key (it never travelled through a Welcome pack to
        // C): inviting must Err, not seal a zero key.
        let prepared_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("D prepares");
        assert!(
            c.invite(&sc, group_id, &prepared_d.key_package, &ticket_for(&md, route_id))
                .is_err(),
            "external joiner must not invite with a zero route key"
        );
    }

    // ---- Task 4.3: service pins its own commit id (spec §4.1) ----

    /// Integration Point 1: the admin's own commit envelope pins
    /// applied_commit_id at mutation time — arbitration needs it later.
    #[test]
    fn admin_pins_own_commit_id_at_invite() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        let mc = member(3, 3);
        let sc = OcnSigner::new(mc.device);
        let mut c = service();
        let prepared = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares");
        a.invite(&sa, group_id, &prepared.key_package, &ticket_for(&mc, route_id))
            .expect("A invites");

        // The service built its own commit envelope; its message_id is the pin.
        let env = a
            .last_commit_envelope(group_id)
            .expect("read")
            .expect("invite produced a commit envelope");
        assert_eq!(env.message_id.len(), 32);
        let pinned = a
            .conversation_row(&group_id)
            .expect("row")
            .expect("exists")
            .applied_commit_id
            .expect("pin must be set at invite time");
        assert_eq!(pinned, env.message_id, "pin == own commit envelope id");
    }

    /// Review I1: the add commit `invite()` builds must pass the relay's
    /// submit gate — its admission ticket must name the INVITER's peer id
    /// (equal to the envelope's `sender_peer_id`, else `InvalidPeerId`) and
    /// the body's own route, or existing members never see the join. The
    /// invitee's ticket travels inside the Welcome pack instead. The
    /// no-cache fallback (a group founded moments ago has no ticket cached;
    /// the two-member DM converges on the Welcome alone and never
    /// broadcasts the commit) keeps the historical envelope.
    #[test]
    fn invite_commit_envelope_carries_the_inviters_ticket() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let md = member(4, 4);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let sd = OcnSigner::new(md.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let mut d = service();

        // Multi-member shape: the founder's own ticket is cached (the chat
        // layer does this right after `create_group`), so the commit
        // envelope carries it.
        let group_id = [7u8; 32];
        let route_id = default_route_id();
        a.create_group(&sa, &ma.credential, group_id, route_id, [3u8; 32])
            .expect("A creates");
        a.set_route_ticket(group_id, ticket_for(&ma, route_id))
            .expect("own ticket");
        let prepared = b
            .prepare_key_package(&sb, &mb.credential)
            .expect("B prepares");
        let pack = a
            .invite(&sa, group_id, &prepared.key_package, &ticket_for(&mb, route_id))
            .expect("A invites");
        let commit = a
            .last_commit_envelope(group_id)
            .expect("read")
            .expect("commit envelope");
        let body = MessageEnvelopeBody::decode(commit.body_bytes.as_slice()).expect("body");
        let claims = GroupAdmissionTicketClaims::decode(
            commit
                .admission_ticket
                .as_ref()
                .expect("admission ticket")
                .claims_bytes
                .as_slice(),
        )
        .expect("claims");
        // The relay gate binds `body.sender_peer_id` (multihash PeerId bytes,
        // as `handshake_envelope` writes it) to `claims.member_peer_id`; the
        // `ticket_for` helper stamps claims with the raw device key, so pin
        // each side to the inviter in its own encoding.
        assert_eq!(
            body.sender_peer_id,
            peer_id_bytes(&ma.device.public_key()),
            "the envelope is the inviter's"
        );
        assert_eq!(
            claims.member_peer_id,
            ma.device.public_key().to_vec(),
            "the commit ticket names the inviter, not the invitee"
        );
        assert_eq!(claims.route_id, body.route_id, "ticket route matches the body route");
        // The invitee's ticket went into the pack instead: B joins through
        // it (the pack only opens with B's init key and its embedded ticket
        // is root-verified), so the Welcome path is untouched.
        let welcome = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsWelcome,
            pack,
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        assert!(matches!(
            handled,
            Handled::JoinCompleted { group_id: g, epoch: 1 } if g == group_id
        ), "the pack with the invitee's ticket still joins");

        // Fallback: no cached own ticket at all (a fresh two-member DM) —
        // the commit keeps the pack's ticket, unchanged.
        let (dm_group, dm_route, _welcome) = group_with_b(&mut c, &sc, &mc, &mut d, &sd, &md);
        let dm_commit = c
            .last_commit_envelope(dm_group)
            .expect("read")
            .expect("commit envelope");
        let dm_claims = GroupAdmissionTicketClaims::decode(
            dm_commit
                .admission_ticket
                .as_ref()
                .expect("admission ticket")
                .claims_bytes
                .as_slice(),
        )
        .expect("claims");
        assert_eq!(
            dm_claims.member_user_id,
            md.user_id.to_vec(),
            "without a cache the commit still carries the pack's ticket"
        );
        assert_eq!(dm_claims.route_id, dm_route);
    }

    /// The external joiner's own commit is the winning commit of its epoch —
    /// it must land the row with its own pin (Integration Point 1, site 2).
    #[test]
    fn external_joiner_pins_own_commit_id() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        let gi = a
            .export_group_info_bytes(&sa, group_id)
            .expect("export");
        let join = c
            .external_join(&sc, &mc.credential, &gi, &ticket_for(&mc, route_id))
            .expect("C external join");
        let pinned = c
            .conversation_row(&group_id)
            .expect("row")
            .expect("exists")
            .applied_commit_id
            .expect("joiner pins its own commit");
        assert_eq!(pinned, join.message_id);
    }

    /// invite registers the action with its base epoch; repropose consumes
    /// it into one commit that advances one epoch and re-adds the members.
    #[test]
    fn repropose_consumes_pending_action_into_one_commit() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, _route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // group_with_b left A's AddMembers(B) action registered — but B is
        // already in the tree, so re-proposal is a no-op that consumes the
        // stale action (nothing a rollback could have removed).
        assert!(a
            .repropose_pending(&sa, group_id)
            .expect("no-op")
            .is_none());
        assert!(a
            .take_pending_welcome_packs(group_id)
            .expect("packs")
            .is_empty());

        // Simulate the post-rollback state (Task 5 builds it for real):
        // the pending action names an ABSENT member.
        let md = member(4, 4);
        let sd = OcnSigner::new(md.device);
        let mut d = service();
        let prepared_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("D prepares");
        a.groups
            .get_mut(&group_id)
            .expect("live")
            .pending_action =
            Some((0, PendingAdminAction::AddMembers(vec![prepared_d.key_package.clone()])));

        // Re-proposal: one commit, one epoch advance, pin set, packs produced.
        let base = a.epoch(group_id).expect("epoch");
        let env = a
            .repropose_pending(&sa, group_id)
            .expect("repropose")
            .expect("action pending");
        assert_eq!(env.message_id.len(), 32);
        assert_eq!(a.epoch(group_id).expect("epoch"), base + 1);
        let pinned = a
            .conversation_row(&group_id)
            .expect("row")
            .expect("exists")
            .applied_commit_id
            .expect("re-proposal pins its commit");
        assert_eq!(pinned, env.message_id);
        let packs = a
            .take_pending_welcome_packs(group_id)
            .expect("packs");
        assert_eq!(packs.len(), 1, "one sealed Welcome pack per re-invited member");
        // Consumed: a second call is a no-op.
        assert!(a
            .repropose_pending(&sa, group_id)
            .expect("consumed")
            .is_none());
    }

    /// Both admins commit concurrently from the same base epoch; each sees
    /// the other's envelope. min(message_id) wins unconditionally (spec
    /// §4.1): the loser rolls back, re-proposes, and everyone converges at
    /// E3 with all four members and live traffic.
    #[test]
    fn concurrent_conflicting_commits_converge_on_min_id() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let md = member(4, 4);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let sd = OcnSigner::new(md.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let mut d = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // Both admins commit concurrently from E1, each inviting one member.
        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares")
            .key_package;
        let kp_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("D prepares")
            .key_package;
        let pack_c = a
            .invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("A invites C");
        let pack_d = b
            .invite(&sb, group_id, &kp_d, &ticket_for(&md, route_id))
            .expect("B invites D");
        let m_a = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("A's commit");
        let m_b = b
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("B's commit");
        // message_id is a domain hash: which of the two honest commits is
        // smaller is not known at authoring time — drive both branches.
        let a_won = m_a.message_id < m_b.message_id;

        let (m2, repro_packs) = if a_won {
            // Loser B receives the winner's commit: rollback + re-apply.
            let verdict = b
                .handle_envelope(&m_a, &ma.device.public_key())
                .expect("loser arbitrates");
            let rolled = match verdict {
                crate::mls::Handled::RolledBack { group_id: g, epoch } => {
                    assert_eq!(g, group_id);
                    assert_eq!(epoch, 2, "loser lands at the winner's E+1");
                    (g, epoch)
                }
                other => panic!("expected RolledBack, got {other:?}"),
            };
            let _ = rolled;
            // Loser re-proposes its invitee at the winner's E2 -> E3.
            let m2 = b
                .repropose_pending(&sb, group_id)
                .expect("repropose")
                .expect("action pending");
            // Winner A sees the loser's original commit: id larger -> Ignore.
            let verdict = a
                .handle_envelope(&m_b, &mb.device.public_key())
                .expect("winner arbitrates");
            assert!(
                matches!(verdict, crate::mls::Handled::Ignored),
                "loser commit must be ignored, got {verdict:?}"
            );
            // Winner applies the re-proposal (base E2 == local) -> E3.
            let verdict = a
                .handle_envelope(&m2, &mb.device.public_key())
                .expect("winner applies re-proposal");
            assert!(
                matches!(verdict, crate::mls::Handled::CommitApplied { epoch: 3, .. }),
                "got {verdict:?}"
            );
            let packs = b.take_pending_welcome_packs(group_id).expect("packs");
            (m2, packs)
        } else {
            let verdict = a
                .handle_envelope(&m_b, &mb.device.public_key())
                .expect("loser arbitrates");
            match verdict {
                crate::mls::Handled::RolledBack { group_id: g, epoch } => {
                    assert_eq!(g, group_id);
                    assert_eq!(epoch, 2);
                }
                other => panic!("expected RolledBack, got {other:?}"),
            }
            let m2 = a
                .repropose_pending(&sa, group_id)
                .expect("repropose")
                .expect("action pending");
            let verdict = b
                .handle_envelope(&m_a, &ma.device.public_key())
                .expect("winner arbitrates");
            assert!(matches!(verdict, crate::mls::Handled::Ignored));
            let verdict = b
                .handle_envelope(&m2, &ma.device.public_key())
                .expect("winner applies re-proposal");
            assert!(matches!(
                verdict,
                crate::mls::Handled::CommitApplied { epoch: 3, .. }
            ));
            let packs = a.take_pending_welcome_packs(group_id).expect("packs");
            (m2, packs)
        };

        // Each invitee joins from ITS admin's winning-lineage pack: the
        // winner's invitee uses the ORIGINAL pack then applies the
        // re-proposal commit; the loser's invitee uses the re-proposal pack
        // (sealed directly at E3). Loser-lineage Welcomes are never handed
        // out — their KeyPackages were consumed on the dead tree.
        let repro_sender = if a_won { &mb } else { &ma };
        let repro_signer_pk = if a_won {
            mb.device.public_key()
        } else {
            ma.device.public_key()
        };
        if a_won {
            // A's original winner-lineage pack travels in an envelope signed
            // by A (the admin who sealed it).
            let env = envelope_from(
                &ma, route_id, 2, MessageType::MlsWelcome, pack_c, ticket_for(&ma, route_id),
            );
            let handled = c
                .handle_envelope(&env, &ma.device.public_key())
                .expect("C joins winner lineage");
            assert!(matches!(handled, crate::mls::Handled::JoinCompleted { epoch: 2, .. }));
            let verdict = c
                .handle_envelope(&m2, &repro_signer_pk)
                .expect("C applies re-proposal");
            assert!(matches!(verdict, crate::mls::Handled::CommitApplied { epoch: 3, .. }));
            // B's re-proposal pack travels signed by B.
            let env = envelope_from(
                &mb, route_id, 3, MessageType::MlsWelcome,
                repro_packs[0].clone(), ticket_for(&ma, route_id),
            );
            let handled = d
                .handle_envelope(&env, &repro_sender.device.public_key())
                .expect("D joins re-proposal lineage");
            assert!(matches!(handled, crate::mls::Handled::JoinCompleted { epoch: 3, .. }));
        } else {
            let env = envelope_from(
                &mb, route_id, 2, MessageType::MlsWelcome, pack_d, ticket_for(&ma, route_id),
            );
            let handled = d
                .handle_envelope(&env, &mb.device.public_key())
                .expect("D joins winner lineage");
            assert!(matches!(handled, crate::mls::Handled::JoinCompleted { epoch: 2, .. }));
            let verdict = d
                .handle_envelope(&m2, &repro_signer_pk)
                .expect("D applies re-proposal");
            assert!(matches!(verdict, crate::mls::Handled::CommitApplied { epoch: 3, .. }));
            let env = envelope_from(
                &ma, route_id, 3, MessageType::MlsWelcome,
                repro_packs[0].clone(), ticket_for(&ma, route_id),
            );
            let handled = c
                .handle_envelope(&env, &repro_sender.device.public_key())
                .expect("C joins re-proposal lineage");
            assert!(matches!(handled, crate::mls::Handled::JoinCompleted { epoch: 3, .. }));
        }

        // Convergence (spec §4.4): same epoch, same winning pin, all traffic.
        assert_eq!(a.epoch(group_id).expect("A epoch"), 3);
        assert_eq!(b.epoch(group_id).expect("B epoch"), 3);
        assert_eq!(c.epoch(group_id).expect("C epoch"), 3);
        assert_eq!(d.epoch(group_id).expect("D epoch"), 3);
        let pin_a = a
            .conversation_row(&group_id)
            .expect("row")
            .expect("exists")
            .applied_commit_id;
        let pin_b = b
            .conversation_row(&group_id)
            .expect("row")
            .expect("exists")
            .applied_commit_id;
        assert_eq!(pin_a, pin_b, "both pinned the same winning id");
        let env = a
            .send_envelope(&sa, group_id, b"after-conflict", &ticket_for(&ma, route_id), None)
            .expect("A sends at E3");
        for svc in [&mut b, &mut c, &mut d] {
            let delivered = svc
                .handle_envelope(&env, &ma.device.public_key())
                .expect("member decrypts at E3");
            match delivered {
                crate::mls::Handled::Delivered { message, .. } => {
                    assert_eq!(message.payload, b"after-conflict");
                }
                other => panic!("expected Delivered, got {other:?}"),
            }
        }
    }

    /// Integration Point 2 / Review Focus 2: a validly signed envelope whose
    /// commit payload is garbage, with its id forced below the pin, must
    /// fail CLOSED: no rollback, no state change anywhere.
    #[test]
    fn forged_small_id_candidate_leaves_state_untouched() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares")
            .key_package;
        a.invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("A invites C");
        let pinned = a
            .conversation_row(&group_id)
            .expect("row")
            .expect("exists")
            .applied_commit_id
            .expect("pin set");
        let before_row = a.conversation_row(&group_id).expect("row").expect("e");
        let before_snapshot = a.latest_snapshot_bytes(group_id).expect("snapshot");

        // Search created_at_ms until the forged body's id lands below the
        // pin, so the arbiter routes it to RollbackAndApply.
        let mut forged = None;
        for ts in NOW..NOW + 5_000 {
            let body = MessageEnvelopeBody {
                version: Some(ProtocolVersion { major: 1, minor: 0, patch: 0 }),
                route_id: route_id.to_vec(),
                sender_peer_id: ma.device.public_key().to_vec(),
                sender_device_id: ma.device.public_key().to_vec(),
                epoch: 1, // base epoch of A's invite commit
                message_type: MessageType::MlsCommit as i32,
                created_at_ms: ts,
                ttl_seconds: 600,
                mls_payload: vec![0xff; 64], // garbage: OpenMLS must reject it
                sender_card: Vec::new(),
            };
            let id = domain_sha256(DOMAIN_MSG_ID, &body.encode_to_vec());
            if id.as_slice() < pinned.as_slice() {
                forged = Some(build_envelope(ma.device, &body, ticket_for(&ma, route_id)));
                break;
            }
        }
        let forged = forged.expect("hash search must find a smaller id within 5000 tries");
        assert!(
            a.handle_envelope(&forged, &ma.device.public_key()).is_err(),
            "forged commit payload must fail validation on the E-copy"
        );
        let after_row = a.conversation_row(&group_id).expect("row").expect("e");
        assert_eq!(before_row.current_epoch, after_row.current_epoch, "epoch untouched");
        assert_eq!(before_row.applied_commit_id, after_row.applied_commit_id, "pin untouched");
        assert_eq!(
            before_snapshot,
            a.latest_snapshot_bytes(group_id).expect("snapshot"),
            "snapshot rows untouched"
        );
        assert_eq!(a.epoch(group_id).expect("epoch"), 2);
    }

    /// Buffered future commits replay in order when the local epoch catches
    /// up; buffered application messages drain after each advance; the
    /// cascade runs to exhaustion (spec §4.3).
    #[test]
    fn cascade_applies_buffered_commits_then_drains() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let md = member(4, 4);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let sd = OcnSigner::new(md.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let mut d = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // A builds a chain: invite C (Mc, base E1) then invite D (Md, base
        // E2) — and an app message at E3. B receives them out of order:
        // Md first (buffered), Mc second (applies), app last (buffered).
        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares")
            .key_package;
        a.invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("A invites C");
        let m_c = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("C commit");
        let kp_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("D prepares")
            .key_package;
        a.invite(&sa, group_id, &kp_d, &ticket_for(&md, route_id))
            .expect("A invites D");
        let m_d = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("D commit");
        let app_env = a
            .send_envelope(&sa, group_id, b"late", &ticket_for(&ma, route_id), None)
            .expect("A sends at E3");

        // Out-of-order delivery at B.
        let handled = b
            .handle_envelope(&m_d, &ma.device.public_key())
            .expect("B buffers Md");
        assert!(matches!(handled, crate::mls::Handled::Buffered));
        let handled = b
            .handle_envelope(&m_c, &ma.device.public_key())
            .expect("B applies Mc");
        assert!(matches!(
            handled,
            crate::mls::Handled::CommitApplied { epoch: 2, .. }
        ));
        let handled = b
            .handle_envelope(&app_env, &ma.device.public_key())
            .expect("B buffers the app");
        assert!(matches!(handled, crate::mls::Handled::Buffered));

        // The cascade drains the buffered commit (Md, base E2 == local),
        // advancing to E3, then the buffered application message.
        let drained = b.drain(group_id).expect("drain");
        assert_eq!(drained.len(), 1, "the buffered app is delivered");
        assert_eq!(drained[0].payload, b"late");
        assert_eq!(b.epoch(group_id).expect("epoch"), 3, "cascade advanced E1 -> E3");
        // Idempotent: nothing is left in either buffer.
        let second = b.drain(group_id).expect("second drain");
        assert!(second.is_empty());
    }

    /// Final-review fix 1: an application message parked at an epoch the
    /// cascade PASSES THROUGH is delivered — drain decrypts at every epoch
    /// it visits, not only the final one. Scenario: Md (base E2) buffered,
    /// app@E2 buffered, Mc (base E1) applies at arrival; the single drain
    /// crosses E2 (where the app is decryptable) on its way to E3.
    #[test]
    fn cascade_drain_delivers_app_buffered_at_intermediate_epoch() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let md = member(4, 4);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let sd = OcnSigner::new(md.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let mut d = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // A invites C (Mc, base E1 -> A at E2), sends the app message at
        // E2, then invites D (Md, base E2 -> A at E3).
        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares")
            .key_package;
        a.invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("A invites C");
        let m_c = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("C commit");
        let app_env = a
            .send_envelope(&sa, group_id, b"early", &ticket_for(&ma, route_id), None)
            .expect("A sends at E2");
        let kp_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("D prepares")
            .key_package;
        a.invite(&sa, group_id, &kp_d, &ticket_for(&md, route_id))
            .expect("A invites D");
        let m_d = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("D commit");

        // Out-of-order delivery at B: Md buffered, app@E2 buffered, Mc
        // applies at arrival (B at E2). The drain must decrypt the app at
        // E2 BEFORE the cascade advances to E3.
        let handled = b
            .handle_envelope(&m_d, &ma.device.public_key())
            .expect("B buffers Md");
        assert!(matches!(handled, crate::mls::Handled::Buffered));
        let handled = b
            .handle_envelope(&app_env, &ma.device.public_key())
            .expect("B buffers the app");
        assert!(matches!(handled, crate::mls::Handled::Buffered));
        let handled = b
            .handle_envelope(&m_c, &ma.device.public_key())
            .expect("B applies Mc");
        assert!(matches!(
            handled,
            crate::mls::Handled::CommitApplied { epoch: 2, .. }
        ));

        let drained = b.drain(group_id).expect("drain");
        assert_eq!(
            drained.len(),
            1,
            "the app parked at the intermediate epoch must be delivered"
        );
        assert_eq!(drained[0].payload, b"early");
        assert_eq!(b.epoch(group_id).expect("epoch"), 3);
    }

    /// Final-review fix 2: a transient STORE failure inside the cascade
    /// aborts the drain with the rows intact — only validation failures
    /// delete. Deleting on a store error could destroy the winning commit
    /// while the live group has already merged it.
    #[test]
    fn drain_store_error_keeps_buffered_row() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let md = member(4, 4);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let sd = OcnSigner::new(md.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let mut d = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares")
            .key_package;
        a.invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("A invites C");
        let m_c = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("C commit");
        let kp_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("D prepares")
            .key_package;
        a.invite(&sa, group_id, &kp_d, &ticket_for(&md, route_id))
            .expect("A invites D");
        let m_d = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("D commit");

        // B: Md buffered (base E2, ahead of local E1), Mc applies (B@E2).
        let handled = b
            .handle_envelope(&m_d, &ma.device.public_key())
            .expect("B buffers Md");
        assert!(matches!(handled, crate::mls::Handled::Buffered));
        let handled = b
            .handle_envelope(&m_c, &ma.device.public_key())
            .expect("B applies Mc");
        assert!(matches!(
            handled,
            crate::mls::Handled::CommitApplied { epoch: 2, .. }
        ));

        // The cascade reaches Md and its post-merge flush fails.
        b.flush_failpoint.set(1);
        assert!(
            b.drain(group_id).is_err(),
            "drain must surface the store error instead of deleting the row"
        );
        let rows = b
            .store
            .mls_list_buffered_commits(&group_id, 2)
            .expect("rows");
        assert_eq!(
            rows.len(),
            1,
            "the winning commit's row must survive a transient store failure"
        );
    }

    /// Final-review fix 3: a commit parked more than two epochs ahead is
    /// never buffered — the drain cascade lists exact epochs only, so a
    /// far-future row could never be reached and is pure buffer
    /// amplification for any group member.
    #[test]
    fn far_future_commit_is_not_buffered() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        let forged = envelope_from(
            &ma,
            route_id,
            5,
            MessageType::MlsCommit,
            vec![0xff; 64],
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&forged, &ma.device.public_key())
            .expect("envelope verifies");
        assert!(
            matches!(handled, crate::mls::Handled::Ignored),
            "got {handled:?}"
        );
        assert!(
            b.store
                .mls_list_buffered_commits(&group_id, 1)
                .expect("rows")
                .is_empty(),
            "nothing may enter the commit buffer outside the reorder window"
        );
    }

    /// Review Focus 3: a buffered commit that fails validation is deleted at
    /// cascade time — the buffer never wedges and the group keeps advancing.
    #[test]
    fn poisoned_buffered_commit_is_dropped_not_wedged() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let md = member(4, 4);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let sd = OcnSigner::new(md.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let mut d = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // A poisoned commit-shaped envelope (validly signed, garbage payload)
        // parked for a FUTURE epoch, so it lands in the commits buffer.
        let poisoned = envelope_from(
            &ma,
            route_id,
            2,
            MessageType::MlsCommit,
            vec![0xde; 64],
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&poisoned, &ma.device.public_key())
            .expect("B buffers the poisoned commit");
        assert!(matches!(handled, crate::mls::Handled::Buffered));

        // A invites C; B applies the good commit normally.
        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("C prepares")
            .key_package;
        a.invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("A invites C");
        let m_c = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("C commit");
        let handled = b
            .handle_envelope(&m_c, &ma.device.public_key())
            .expect("B applies the good commit");
        assert!(matches!(
            handled,
            crate::mls::Handled::CommitApplied { epoch: 2, .. }
        ));

        // The cascade meets the poisoned row (its base now equals local):
        // the row is deleted, the drain completes cleanly, and the group
        // still advances afterwards — never wedged.
        let drained = b.drain(group_id).expect("drain survives the poisoned row");
        assert!(drained.is_empty());
        assert_eq!(b.epoch(group_id).expect("epoch"), 2);
        let leftover = b
            .store
            .mls_list_buffered_commits(&group_id, 2)
            .expect("list buffered commits");
        assert!(leftover.is_empty(), "the poisoned row is deleted at cascade time");
        let second = b.drain(group_id).expect("second drain");
        assert!(second.is_empty(), "the poisoned row is gone, not retried");

        let kp_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("D prepares")
            .key_package;
        a.invite(&sa, group_id, &kp_d, &ticket_for(&md, route_id))
            .expect("A invites D");
        let m_d = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("D commit");
        let handled = b
            .handle_envelope(&m_d, &ma.device.public_key())
            .expect("B keeps advancing after the poisoned row");
        assert!(matches!(
            handled,
            crate::mls::Handled::CommitApplied { epoch: 3, .. }
        ));
    }

    /// §4.4: the read-only authenticator passthrough matches across members
    /// that applied the same commits.
    #[test]
    fn epoch_authenticator_passthrough_matches() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, _route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        let ea = a.epoch_authenticator(group_id).expect("authenticator a");
        let eb = b.epoch_authenticator(group_id).expect("authenticator b");
        assert_eq!(ea, eb);
    }

    // ---- Task 4.4: GROUP_CONTROL receive + RouteTransition install ----

    /// A ticket for `m` on `route`, valid from NOW-1 s until `expires_at_ms`.
    fn ticket_until(
        m: &Member,
        route: &ocn_core::route::RouteIds,
        epoch_min: u64,
        expires_at_ms: u64,
    ) -> GroupAdmissionTicket {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        issue_ticket(
            &issuer,
            GroupAdmissionTicketClaims {
                ticket_version: 1,
                route_id: route.route_id.to_vec(),
                member_user_id: m.user_id.to_vec(),
                member_device_id: m.device.public_key().to_vec(),
                member_peer_id: m.device.public_key().to_vec(),
                member_device_public_key: m.device.public_key().to_vec(),
                role: GroupRole::Member as i32,
                valid_from_ms: NOW - 1_000,
                expires_at_ms,
                epoch_min,
                epoch_max: epoch_min + 100,
                permissions: vec!["submit".into(), "sync".into(), "subscribe".into()],
                issuer_user_id: vec![],
                issuer_public_key: vec![],
                route_salt: route.route_salt.to_vec(),
            },
        )
    }

    fn ticket_for_epoch(
        m: &Member,
        route: &ocn_core::route::RouteIds,
        epoch_min: u64,
    ) -> GroupAdmissionTicket {
        ticket_until(m, route, epoch_min, NOW + 1_000_000)
    }

    fn env_body_route(env: &MessageEnvelope) -> [u8; 32] {
        let body = ocn_proto::v1::MessageEnvelopeBody::decode(env.body_bytes.as_slice())
            .expect("body decodes");
        body.route_id.try_into().expect("32B route id")
    }

    /// A invites C (a real E1->E2 commit), builds the E2 GROUP_CONTROL
    /// ciphertext, and B receives it BEFORE the commit (Review Focus 1):
    /// buffered, then staged by the drain's message-type dispatch —
    /// never delivered as business traffic (blocking defect A pin).
    #[test]
    fn control_before_commit_is_buffered_then_installed() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");

        // A invites C: a real base-E1 commit advancing A to E2.
        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("kp")
            .key_package;
        a.invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("invite C");
        let m_c = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("commit");
        let route_key_new = [4u8; 32];
        let route_ids = ocn_core::route::derive_route(&group_id, &route_key_new, &RootIdentity::from_secret([1u8; 32]).public_key());
        let binding = ocn_core::group_control::MemberTicketBinding {
            member_device_id: mb.device.public_key().to_vec(),
            ticket: ticket_for_epoch(&mb, &route_ids, 2),
        };
        let payload = ocn_core::group_control::build_group_control(route_key_new, vec![binding], NOW);
        // Encrypt as an E2 MLS application message from A; the OUTER
        // envelope carries the control type on the OLD route.
        let ciphertext = a
            .send_application(&sa, group_id, &payload.encode_to_vec(), None)
            .expect("encrypt control");
        let control_env = envelope_from(
            &ma,
            route_id,
            2,
            MessageType::GroupControl,
            ciphertext,
            ticket_for(&ma, route_id),
        );

        // B receives control BEFORE the commit: future epoch => Buffered.
        let handled = b
            .handle_envelope(&control_env, &ma.device.public_key())
            .expect("control buffered");
        assert!(matches!(handled, crate::mls::Handled::Buffered));
        // Commit lands: B at E2. The drain re-plays the buffered control
        // envelope through the CONTROL path — apply_group_control must see
        // a staged payload (it fails with "no staged group control" on the
        // un-dispatched implementation).
        b.handle_envelope(&m_c, &ma.device.public_key())
            .expect("commit applies");
        assert_eq!(b.epoch(group_id).expect("epoch"), 2);
        b.drain(group_id).expect("drain");
        let state = b
            .apply_group_control(group_id, &mb.device.public_key())
            .expect("install");
        assert_eq!(state.route_id_old, route_id);
        assert_eq!(state.route_id_new, route_ids.route_id);
        assert_eq!(
            state.switch_deadline_ms,
            NOW + ocn_core::group_control::SWITCH_DEADLINE_MS
        );
        // Send path flipped to single-track NEW (R7).
        let env = b
            .send_envelope(&sb, group_id, b"post", &ticket_for_epoch(&mb, &route_ids, 2), None)
            .expect("send");
        assert_eq!(env_body_route(&env), route_ids.route_id);
        // Old route still resolves during DualTrack (no UnknownGroup).
        let old_payload = a
            .send_application(&sa, group_id, b"old", None)
            .expect("enc");
        let old_env = envelope_from(
            &ma,
            route_id,
            2,
            MessageType::MlsApplication,
            old_payload,
            ticket_for(&ma, route_id),
        );
        assert!(b
            .handle_envelope(&old_env, &ma.device.public_key())
            .is_ok());
    }

    /// Review Focus 2: control envelopes that decrypt to garbage (or park
    /// for a future epoch) never error the receive path, never change state.
    #[test]
    fn forged_control_leaves_state_untouched() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        let epoch_before = b.epoch(group_id).expect("epoch");
        let pin_before = b.conversation_row(&group_id).expect("row").expect("exists").applied_commit_id;

        // Current-epoch garbage mls_payload: process fails => Ignored.
        let garbage_now = envelope_from(
            &ma, route_id, 1, MessageType::GroupControl, vec![0xDE, 0xAD, 0xBE, 0xEF],
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&garbage_now, &ma.device.public_key())
            .expect("garbage does not error");
        assert!(matches!(handled, crate::mls::Handled::Ignored));
        assert_eq!(b.epoch(group_id).expect("epoch"), epoch_before);
        assert_eq!(
            b.conversation_row(&group_id).expect("row").expect("exists").applied_commit_id,
            pin_before
        );

        // Future-epoch garbage control => Buffered, drains harmlessly.
        let garbage_future = envelope_from(
            &ma, route_id, 2, MessageType::GroupControl, vec![0xCA, 0xFE, 0x01, 0x02],
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&garbage_future, &ma.device.public_key())
            .expect("future garbage buffered");
        assert!(matches!(handled, crate::mls::Handled::Buffered));
        b.drain(group_id).expect("drain over garbage");
        assert_eq!(b.epoch(group_id).expect("epoch"), epoch_before);
        assert!(b.apply_group_control(group_id, &mb.device.public_key()).is_err());
    }

    /// Review Focus 3: a payload with no binding for the receiver's device
    /// installs NOTHING — apply fails and the live route stays old.
    #[test]
    fn missing_binding_fails_closed() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        let route_key_new = [4u8; 32];
        let route_ids = ocn_core::route::derive_route(&group_id, &route_key_new, &RootIdentity::from_secret([1u8; 32]).public_key());
        // Only A's binding — nothing for B.
        let payload = ocn_core::group_control::build_group_control(
            route_key_new,
            vec![ocn_core::group_control::MemberTicketBinding {
                member_device_id: ma.device.public_key().to_vec(),
                ticket: ticket_for_epoch(&ma, &route_ids, 1),
            }],
            NOW,
        );
        let ciphertext = a
            .send_application(&sa, group_id, &payload.encode_to_vec(), None)
            .expect("encrypt control");
        let control_env = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::GroupControl,
            ciphertext,
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&control_env, &ma.device.public_key())
            .expect("control stages (B can decrypt it)");
        assert!(matches!(handled, crate::mls::Handled::GroupControl { .. }));
        let err = b
            .apply_group_control(group_id, &mb.device.public_key())
            .expect_err("no binding for B");
        assert!(matches!(err, crate::mls::ServiceError::Mls(_)));
        // Row untouched: route_id still the OLD route, no transition fields.
        let row = b.conversation_row(&group_id).expect("row").expect("exists");
        assert_eq!(row.route_id, route_id.to_vec());
        assert!(row.route_id_old.is_empty());
        assert_eq!(row.transition_deadline_ms, 0);
    }

    /// After install, sends go single-track on the NEW route and are
    /// resolvable + decryptable by an installed member (DualTrack:
    /// resolve matches route_id_old; install changed routing columns only,
    /// so the MLS ratchet state is untouched).
    #[test]
    fn install_switches_send_route() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        // A invites C so the control ciphertext can be E2 traffic both
        // retained members decrypt.
        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("kp")
            .key_package;
        let pack_c = a
            .invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("invite C");
        let m_c = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("commit");
        b.handle_envelope(&m_c, &ma.device.public_key())
            .expect("B applies commit");
        let welcome_c = envelope_from(
            &ma,
            route_id,
            2,
            MessageType::MlsWelcome,
            pack_c,
            ticket_for(&ma, route_id),
        );
        c.handle_envelope(&welcome_c, &ma.device.public_key())
            .expect("C joins");

        let route_key_new = [5u8; 32];
        let route_ids = ocn_core::route::derive_route(&group_id, &route_key_new, &RootIdentity::from_secret([1u8; 32]).public_key());
        // Bindings for B and C (both will install).
        let payload = ocn_core::group_control::build_group_control(
            route_key_new,
            vec![
                ocn_core::group_control::MemberTicketBinding {
                    member_device_id: mb.device.public_key().to_vec(),
                    ticket: ticket_for_epoch(&mb, &route_ids, 2),
                },
                ocn_core::group_control::MemberTicketBinding {
                    member_device_id: mc.device.public_key().to_vec(),
                    ticket: ticket_for_epoch(&mc, &route_ids, 2),
                },
            ],
            NOW,
        );
        let ciphertext = a
            .send_application(&sa, group_id, &payload.encode_to_vec(), None)
            .expect("encrypt control");
        let control_env = envelope_from(
            &ma,
            route_id,
            2,
            MessageType::GroupControl,
            ciphertext,
            ticket_for(&ma, route_id),
        );
        for (name, svc, m) in [("B", &mut b, &mb), ("C", &mut c, &mc)] {
            let handled = svc
                .handle_envelope(&control_env, &ma.device.public_key())
                .unwrap_or_else(|e| panic!("{name} stages control: {e:?}"));
            assert!(matches!(handled, crate::mls::Handled::GroupControl { .. }));
            svc.apply_group_control(group_id, &m.device.public_key())
                .unwrap_or_else(|e| panic!("{name} installs: {e:?}"));
        }
        let env = b
            .send_envelope(&sb, group_id, b"on-new", &ticket_for_epoch(&mb, &route_ids, 2), None)
            .expect("B sends on new route");
        assert_eq!(env_body_route(&env), route_ids.route_id);
        // C (in transition) resolves + decrypts B's new-route envelope.
        let handled = c
            .handle_envelope(&env, &mb.device.public_key())
            .expect("C resolves B's new-route envelope");
        match handled {
            crate::mls::Handled::Delivered { message, .. } => {
                assert_eq!(message.payload, b"on-new")
            }
            other => panic!("expected Delivered, got {other:?}"),
        }
        // A never installed: no transition marker, the new route does NOT
        // resolve (documented design — only installed members ride the new
        // route; the admin's own install path is Task 5).
        let err = a
            .handle_envelope(&env, &mb.device.public_key())
            .expect_err("A has no transition");
        assert!(matches!(err, crate::mls::ServiceError::UnknownGroup));
    }

    // ---- Task 4.4: admin kick flow ----

    /// A, B, C, D fully delivered: every member at E3, leaf order A=0 B=1
    /// C=2 D=3.
    #[allow(clippy::type_complexity)]
    fn four_member_group() -> (
        Member,
        Member,
        Member,
        Member,
        OcnSigner<'static>,
        OcnSigner<'static>,
        OcnSigner<'static>,
        OcnSigner<'static>,
        crate::mls::MlsService,
        crate::mls::MlsService,
        crate::mls::MlsService,
        crate::mls::MlsService,
        [u8; 32],
        [u8; 32],
    ) {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let mc = member(3, 3);
        let md = member(4, 4);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let sc = OcnSigner::new(mc.device);
        let sd = OcnSigner::new(md.device);
        let mut a = service();
        let mut b = service();
        let mut c = service();
        let mut d = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        // A invites C, then D; every earlier member applies each commit.
        let kp_c = c
            .prepare_key_package(&sc, &mc.credential)
            .expect("kp")
            .key_package;
        let pack_c = a
            .invite(&sa, group_id, &kp_c, &ticket_for(&mc, route_id))
            .expect("invite C");
        let m_c = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("C commit");
        b.handle_envelope(&m_c, &ma.device.public_key())
            .expect("B applies C commit");
        let welcome_c = envelope_from(
            &ma,
            route_id,
            2,
            MessageType::MlsWelcome,
            pack_c,
            ticket_for(&ma, route_id),
        );
        c.handle_envelope(&welcome_c, &ma.device.public_key())
            .expect("C joins");
        let kp_d = d
            .prepare_key_package(&sd, &md.credential)
            .expect("kp")
            .key_package;
        let pack_d = a
            .invite(&sa, group_id, &kp_d, &ticket_for(&md, route_id))
            .expect("invite D");
        let m_d = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("D commit");
        b.handle_envelope(&m_d, &ma.device.public_key())
            .expect("B applies D commit");
        c.handle_envelope(&m_d, &ma.device.public_key())
            .expect("C applies D commit");
        let welcome_d = envelope_from(
            &ma,
            route_id,
            3,
            MessageType::MlsWelcome,
            pack_d,
            ticket_for(&ma, route_id),
        );
        d.handle_envelope(&welcome_d, &ma.device.public_key())
            .expect("D joins");
        assert_eq!(a.epoch(group_id).expect("epoch"), 3);
        assert_eq!(b.epoch(group_id).expect("epoch"), 3);
        assert_eq!(c.epoch(group_id).expect("epoch"), 3);
        assert_eq!(d.epoch(group_id).expect("epoch"), 3);
        (
            ma, mb, mc, md, sa, sb, sc, sd, a, b, c, d, group_id, route_id,
        )
    }

    #[test]
    fn kick_advances_epoch_and_pins_own_commit() {
        let (_ma, _mb, _mc, md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route_key_new = [6u8; 32];
        let prepared = a
            .kick(&sa, &issuer, group_id, &[3], route_key_new, NOW)
            .expect("kick");
        assert_eq!(a.epoch(group_id).expect("epoch"), 4);
        assert_eq!(
            a.conversation_row(&group_id)
                .expect("row")
                .expect("exists")
                .applied_commit_id,
            Some(prepared.commit_envelope.message_id.clone())
        );
        assert_eq!(
            a.last_commit_envelope(group_id)
                .expect("env")
                .expect("commit")
                .message_id,
            prepared.commit_envelope.message_id
        );
        assert_eq!(
            a.groups[&group_id].pending_action,
            Some((3, PendingAdminAction::RemoveMembers(vec![3])))
        );
        assert_eq!(
            prepared.route_id_new,
            ocn_core::route::derive_route(&group_id, &route_key_new, &RootIdentity::from_secret([1u8; 32]).public_key()).route_id
        );
        assert_eq!(
            prepared.switch_deadline_ms,
            NOW + ocn_core::group_control::SWITCH_DEADLINE_MS
        );
        // Sanity: D's membership row is gone from A's view.
        let members = a.groups[&group_id]
            .conversation
            .members()
            .expect("members");
        assert_eq!(members.len(), 3);
        let _ = md;
    }

    /// The `message_type` field of an envelope's body (kick tests read it
    /// to tell a proposal from a commit).
    fn message_type_of(envelope: &MessageEnvelope) -> i32 {
        MessageEnvelopeBody::decode(envelope.body_bytes.as_slice())
            .expect("body")
            .message_type
    }

    /// V1.2 spec §5.2: removal, control and the admin's own install land
    /// together; the row keeps the route and the unconfirmed commit.
    #[test]
    fn kick_and_rotate_lands_all_three_and_persists_the_route() {
        let (ma, mb, _mc, _md, sa, _sb, _sc, _sd, mut a, mut b, _c, _d, group_id, route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let out = a
            .kick_and_rotate(&sa, &issuer, group_id, &[3], [0x77; 32], NOW)
            .expect("kick and rotate");
        assert_eq!(a.epoch(group_id).expect("epoch"), 4);
        assert_eq!(out.transition.route_id_old, route_id);
        assert_eq!(
            out.transition.route_id_new,
            ocn_core::route::derive_route(&group_id, &[0x77; 32], &issuer.public_key()).route_id
        );
        assert_eq!(
            a.route_phase(group_id, NOW + 1).expect("phase"),
            RoutePhase::DualTrack {
                route_id_old: route_id,
                route_id_new: out.transition.route_id_new,
                switch_deadline_ms: out.transition.switch_deadline_ms,
            }
        );
        assert!(a.pending_route(group_id).expect("pending route").is_some());
        let commit = out.commit_envelope.expect("commit");
        assert_eq!(
            a.pending_commit(group_id).expect("pending commit").map(|e| e.message_id),
            Some(commit.message_id.clone())
        );
        // A retained member: commit, then control, then the install.
        let Handled::CommitApplied { removed, .. } = b
            .handle_envelope(&commit, &ma.device.public_key())
            .expect("B applies the kick")
        else {
            panic!("expected CommitApplied")
        };
        assert_eq!(removed.len(), 1);
        assert!(matches!(
            b.handle_envelope(&out.control_envelope, &ma.device.public_key()),
            Ok(Handled::GroupControl { .. })
        ));
        assert!(b.has_staged_control(group_id).expect("staged"));
        // Fail-closed: a device pk with no binding installs nothing.
        assert!(b.apply_group_control(group_id, &[0u8; 32]).is_err());
        assert!(b.has_staged_control(group_id).expect("still staged"));
        let transition = b
            .apply_group_control(group_id, &mb.device.public_key())
            .expect("B installs");
        assert_eq!(transition.route_id_new, out.transition.route_id_new);
        assert!(!b.has_staged_control(group_id).expect("consumed by the install"));
    }

    /// R6: a failure between the kick and the install leaves the group as
    /// it was — same epoch, same members, same pin, nothing pending.
    #[test]
    fn kick_and_rotate_failure_leaves_nothing_behind() {
        let (_ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let pin_before = a
            .conversation_row(&group_id)
            .expect("row")
            .expect("exists")
            .applied_commit_id
            .clone();
        // The kick's flush fails after the removal merged: the one spot
        // every composed mutation can break at.
        a.flush_failpoint.set(1);
        let err = a
            .kick_and_rotate(&sa, &issuer, group_id, &[3], [0x77; 32], NOW)
            .expect_err("the kick's flush fails");
        assert!(matches!(err, ServiceError::Store(ClientStoreError::InjectedFailure(_))));
        let row = a.conversation_row(&group_id).expect("row").expect("exists");
        assert_eq!(row.current_epoch, 3, "back on the pre-kick epoch");
        assert_eq!(row.status, MlsConversationStatus::Active);
        assert_eq!(row.applied_commit_id, pin_before, "the pin is the one from before");
        assert_eq!(a.members(group_id).expect("members").len(), 4);
        assert_eq!(a.pending_route(group_id).expect("pending route"), None);
        assert!(a.pending_commit(group_id).expect("pending commit").is_none());
        assert_eq!(a.route_phase(group_id, NOW + 1).expect("phase"), RoutePhase::OldOnly);
        assert!(a.groups[&group_id].pending_action.is_none());
        assert!(a.groups[&group_id].pending_rotation.is_none());
        // The group still works: A can kick again on the restored lineage.
        let again = a.kick_and_rotate(&sa, &issuer, group_id, &[3], [0x78; 32], NOW);
        assert!(again.is_ok(), "the undo left a usable group: {again:?}");
    }

    /// Review fix 1+2: a failure at the INSTALL flush (the third one — the
    /// kick's and the control's flushes already advanced the store to
    /// base+1) must leave nothing above `base` on disk either. Otherwise a
    /// reopen loads the POST-kick snapshot (`ORDER BY epoch DESC`) and the
    /// admin comes back alone on the discarded lineage. The undo must also
    /// restore the route/transition columns the install had already
    /// switched, or the row persists a rotation nobody else follows.
    #[test]
    fn an_undo_after_the_install_flush_reopens_on_the_pre_kick_state() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("mls.db");
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let group_id;
        {
            let mut a = crate::mls::MlsService::open(ClientStore::open(&path).expect("store"))
                .expect("service");
            let mut b = service();
            let (gid, _route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
            group_id = gid;
            b.handle_envelope(&welcome, &ma.device.public_key())
                .expect("B joins");
            // The three flushes of kick_and_rotate: the kick's, the
            // control send's, the install's. Failing the third is the
            // spot where the store already holds base+1 AND the install
            // has already switched the route columns in memory.
            a.flush_failpoint.set(3);
            let err = a
                .kick_and_rotate(&sa, &issuer, gid, &[1], [0x77; 32], NOW)
                .expect_err("the install flush fails");
            assert!(matches!(err, ServiceError::Store(ClientStoreError::InjectedFailure(_))));
            // In memory: the pre-kick state, route columns included.
            assert_eq!(a.epoch(gid).expect("epoch"), 1);
            assert_eq!(a.members(gid).expect("members").len(), 2);
            assert_eq!(a.route_phase(gid, NOW + 1).expect("phase"), RoutePhase::OldOnly);
            assert!(a.pending_route(gid).expect("pending route").is_none());
        }
        let reopened = crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen"))
            .expect("reopen");
        assert_eq!(
            reopened.epoch(group_id).expect("epoch"),
            1,
            "the base+1 snapshot must not survive the undo"
        );
        assert_eq!(
            reopened.members(group_id).expect("members").len(),
            2,
            "the kicked lineage must not be resurrected"
        );
        assert!(reopened.pending_route(group_id).expect("pending route").is_none());
        assert_eq!(
            reopened.route_phase(group_id, NOW + 1).expect("phase"),
            RoutePhase::OldOnly
        );
        let row = reopened
            .conversation_row(&group_id)
            .expect("row")
            .expect("exists");
        assert!(row.route_id_old.is_empty(), "no half-installed transition on the row");
        assert_eq!(row.current_epoch, 1);
    }

    /// Review fix 3: the covering variant's "nothing queued" rejection is
    /// settled by the read-only pre-flight BEFORE the undo scope — a
    /// rotation the admin had already armed (the crash self-heal state)
    /// must not be wiped by a routine rejection.
    #[test]
    fn a_covering_rejection_does_not_wipe_state_that_predates_the_call() {
        let (_ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        // Arm a rotation: A kicks D (leaf 3) and stops before the control.
        let kicked = a
            .kick(&sa, &issuer, group_id, &[3], [0x66; 32], NOW)
            .expect("kick");
        assert!(a.pending_route(group_id).expect("pending route").is_some());
        // A covering call for leaf 2 (C) with no leave proposal queued is
        // rejected up front.
        assert!(
            a.kick_and_rotate_covering(&sa, &issuer, group_id, &[2], [9u8; 32], NOW).is_err(),
            "nothing queued on leaf 2"
        );
        // Everything the earlier kick armed survives the rejected call.
        let pending = a
            .pending_commit(group_id)
            .expect("pending commit")
            .expect("the kick's commit is still pending");
        assert_eq!(pending.message_id, kicked.commit_envelope.message_id);
        assert!(a.pending_route(group_id).expect("pending route").is_some());
        assert!(a.groups[&group_id].pending_rotation.is_some());
        assert_eq!(a.epoch(group_id).expect("epoch"), 4);
        assert_eq!(a.members(group_id).expect("members").len(), 3);
    }

    /// Review round 2 residual: kicking the admin's OWN leaf is a
    /// pre-mutation rejection (OpenMLS CannotRemoveSelf) — the pre-flight
    /// settles it before the undo scope, so armed state survives.
    #[test]
    fn a_self_kick_is_rejected_before_the_undo_scope() {
        let (_ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let kicked = a
            .kick(&sa, &issuer, group_id, &[3], [0x66; 32], NOW)
            .expect("kick");
        // A is leaf 0.
        assert!(a
            .kick_and_rotate(&sa, &issuer, group_id, &[0], [0x79; 32], NOW)
            .is_err(), "a self kick is refused");
        let pending = a
            .pending_commit(group_id)
            .expect("pending commit")
            .expect("the earlier kick's commit is still pending");
        assert_eq!(pending.message_id, kicked.commit_envelope.message_id);
        assert!(a.pending_route(group_id).expect("pending route").is_some());
        assert_eq!(a.epoch(group_id).expect("epoch"), 4);
        assert_eq!(a.members(group_id).expect("members").len(), 3);
    }

    /// Review fix 4: two rotations inside one SWITCH_DEADLINE_MS window
    /// chain — the second control's key differs from the live one, so the
    /// admin must install it too (`old` = the first rotation's route) and
    /// end where the members end. The old early-return left the admin on
    /// the previous key, deaf to members' sends.
    #[test]
    fn a_second_rotation_inside_the_window_chains_the_install() {
        let (ma, mb, _mc, _md, sa, _sb, _sc, _sd, mut a, mut b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let out1 = a
            .kick_and_rotate(&sa, &issuer, group_id, &[3], [0x77; 32], NOW)
            .expect("first rotation");
        let (commit1, control1) = (
            out1.commit_envelope.expect("commit 1"),
            out1.control_envelope,
        );
        let out2 = a
            .kick_and_rotate(&sa, &issuer, group_id, &[2], [0x78; 32], NOW)
            .expect("second rotation");
        let (commit2, control2) = (
            out2.commit_envelope.expect("commit 2"),
            out2.control_envelope,
        );

        // Wire-level self-consistency (review N1): the relay pairs an
        // envelope's admission ticket with its OWN body route — a control
        // broadcast on the old route carrying the new route's ticket is a
        // RouteMismatch drop before any member sees it.
        let body_route = |env: &MessageEnvelope| {
            MessageEnvelopeBody::decode(env.body_bytes.as_slice())
                .expect("body")
                .route_id
        };
        let ticket_route = |env: &MessageEnvelope| {
            GroupAdmissionTicketClaims::decode(
                env.admission_ticket
                    .as_ref()
                    .expect("admission ticket")
                    .claims_bytes
                    .as_slice(),
            )
            .expect("claims")
            .route_id
        };
        assert_eq!(
            ticket_route(&control1),
            body_route(&control1),
            "control1: ticket route matches its body route"
        );
        assert_eq!(
            ticket_route(&control2),
            body_route(&control2),
            "control2: the old-route broadcast must carry the OLD route's ticket"
        );
        assert_eq!(
            ticket_route(&commit2),
            body_route(&commit2),
            "commit2 rides the live (K1) route with K1's ticket"
        );

        b.handle_envelope(&commit1, &ma.device.public_key())
            .expect("B applies kick 1");
        b.handle_envelope(&control1, &ma.device.public_key())
            .expect("B stages control 1");
        let t1 = b
            .apply_group_control(group_id, &mb.device.public_key())
            .expect("B installs K1");
        b.handle_envelope(&commit2, &ma.device.public_key())
            .expect("B applies kick 2");
        b.handle_envelope(&control2, &ma.device.public_key())
            .expect("B stages control 2");
        let t2 = b
            .apply_group_control(group_id, &mb.device.public_key())
            .expect("B installs K2");

        // The admin chained: its second window runs from K1's route to K2's.
        assert_eq!(out2.transition.route_id_new, t2.route_id_new);
        assert_eq!(out2.transition.route_id_old, t1.route_id_new);
        assert!(!a.has_staged_control(group_id).expect("staged control"));
        assert_eq!(a.epoch(group_id).expect("epoch"), 5);
        assert_eq!(b.epoch(group_id).expect("epoch"), 5);
        assert_eq!(
            a.epoch_authenticator(group_id).expect("auth"),
            b.epoch_authenticator(group_id).expect("auth"),
            "admin and member converge on the same lineage"
        );
        let dual = RoutePhase::DualTrack {
            route_id_old: t1.route_id_new,
            route_id_new: t2.route_id_new,
            switch_deadline_ms: t2.switch_deadline_ms,
        };
        assert_eq!(a.route_phase(group_id, NOW + 1).expect("phase"), dual);
        assert_eq!(b.route_phase(group_id, NOW + 1).expect("phase"), dual);
    }

    /// V1.2 spec §5.4: a rotation without a removal (a member left by
    /// itself): no commit, the control and the install only.
    #[test]
    fn rotate_route_installs_without_a_commit() {
        let (_ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let out = a
            .rotate_route(&sa, &issuer, group_id, [0x31; 32], NOW)
            .expect("rotate");
        assert!(out.commit_envelope.is_none());
        assert_eq!(a.epoch(group_id).expect("epoch"), 3, "no membership change");
        assert_eq!(out.transition.route_id_old, route_id);
        assert_eq!(
            a.route_phase(group_id, NOW + 1).expect("phase"),
            RoutePhase::DualTrack {
                route_id_old: route_id,
                route_id_new: out.transition.route_id_new,
                switch_deadline_ms: out.transition.switch_deadline_ms,
            }
        );
        assert!(a.pending_route(group_id).expect("pending route").is_some());
    }

    /// V1.2 spec §5.5 / R26 + R27: the leaver signs a Remove proposal on
    /// its own leaf and STAYS Active (a member that remains in the tree is
    /// still cryptographically a member) until the owner's covering commit
    /// — which carries no Remove of its own, so the retained side reads the
    /// leaver in `left`, not `removed` — removes it; only then is the row
    /// Inactive.
    #[test]
    fn a_leave_proposal_is_covered_by_the_owner_and_reads_as_left() {
        let (ma, _mb, _mc, md, sa, _sb, _sc, sd, mut a, mut b, _c, mut d, group_id, _route_id) =
            four_member_group();
        let leaf_d = d
            .members(group_id)
            .expect("roster")
            .into_iter()
            .find(|m| m.user_id == md.user_id)
            .expect("D")
            .leaf_index;
        assert!(
            a.kick_and_rotate_covering(&sa, &RootIdentity::from_secret([1u8; 32]), group_id, &[leaf_d], [9u8; 32], NOW)
                .is_err(),
            "nothing queued to cover"
        );
        let proposal = d.leave_proposal(&sd, group_id).expect("leave proposal");
        assert_eq!(message_type_of(&proposal), MessageType::MlsProposal as i32);
        let row = d.conversation_row(&group_id).expect("row").expect("exists");
        assert_eq!(row.status, MlsConversationStatus::Active, "R27: active until covered");
        assert_eq!(row.current_epoch, 3, "a proposal advances nothing");
        assert!(
            d.pending_commit(group_id).expect("pending commit").is_none(),
            "nothing to confirm"
        );
        let Handled::ProposalQueued { proposer, removes_self: true, .. } =
            a.handle_envelope(&proposal, &md.device.public_key()).expect("A queues the leave")
        else {
            panic!("expected ProposalQueued")
        };
        assert_eq!(proposer.user_id, md.user_id);
        // The commit references the leaver's proposal by hash, so every
        // retained member must hold the proposal before the commit lands.
        let Handled::ProposalQueued { removes_self: true, .. } =
            b.handle_envelope(&proposal, &md.device.public_key()).expect("B queues the leave")
        else {
            panic!("expected ProposalQueued")
        };
        let out = a
            .kick_and_rotate_covering(&sa, &RootIdentity::from_secret([1u8; 32]), group_id, &[proposer.leaf_index], [9u8; 32], NOW)
            .expect("A covers the leave");
        let commit = out.commit_envelope.expect("commit");
        let Handled::CommitApplied { epoch, removed, author, left, .. } =
            b.handle_envelope(&commit, &ma.device.public_key()).expect("B applies the covering commit")
        else {
            panic!("expected CommitApplied")
        };
        assert_eq!(epoch, 4);
        assert_eq!(removed.len(), 1);
        assert_eq!(author.map(|m| m.leaf_index), Some(0), "the owner committed");
        assert_eq!(
            left.iter().map(|m| m.user_id).collect::<Vec<_>>(),
            vec![md.user_id],
            "by the leaver's own proposal"
        );
        assert_eq!(a.members(group_id).expect("roster").len(), 3);
        // R27: the leaver applies the covering commit itself; the identity
        // check reads it in `removed` and the row goes Inactive only then.
        let Handled::CommitApplied { removed, .. } =
            d.handle_envelope(&commit, &ma.device.public_key()).expect("D applies the covering commit")
        else {
            panic!("expected CommitApplied")
        };
        assert!(
            removed.iter().any(|m| m.user_id == md.user_id),
            "D is the one removed"
        );
        let row = d.conversation_row(&group_id).expect("row").expect("kept");
        assert_eq!(row.status, MlsConversationStatus::Inactive, "inactive only after the cover");
    }

    /// Final-review fix 1: the trailing flush of the drain runs AFTER the
    /// identity check set the row Inactive, and it wrote `Active` hard-coded
    /// — a leaver behind the kick with post-cover traffic buffered flipped
    /// back to Active on disk, so the pump followed a dead route for good and
    /// the chat layer re-proposed the leave every window. The status column
    /// must follow the live conversation.
    #[test]
    fn the_drain_after_a_cover_keeps_the_leaver_inactive() {
        let (ma, mb, _mc, md, sa, sb, _sc, sd, mut a, mut b, _c, mut d, group_id, route_id) =
            four_member_group();
        let proposal = d.leave_proposal(&sd, group_id).expect("leave proposal");
        let Handled::ProposalQueued { proposer, removes_self: true, .. } =
            a.handle_envelope(&proposal, &md.device.public_key()).expect("A queues the leave")
        else {
            panic!("expected ProposalQueued")
        };
        let Handled::ProposalQueued { removes_self: true, .. } =
            b.handle_envelope(&proposal, &md.device.public_key()).expect("B queues the leave")
        else {
            panic!("expected ProposalQueued")
        };
        let out = a
            .kick_and_rotate_covering(&sa, &RootIdentity::from_secret([1u8; 32]), group_id, &[proposer.leaf_index], [9u8; 32], NOW)
            .expect("A covers the leave");
        let commit = out.commit_envelope.expect("commit");
        assert!(matches!(
            b.handle_envelope(&commit, &ma.device.public_key()).expect("B applies the cover"),
            crate::mls::Handled::CommitApplied { .. }
        ));
        // Traffic from the new epoch reaches the leaver BEFORE the commit
        // that takes it out: parked, undecryptable until the cover applies
        // (B is still on the old route, so D resolves the envelope).
        let after = b
            .send_envelope(&sb, group_id, b"after the cover", &ticket_for(&mb, route_id), None)
            .expect("B sends at E4");
        assert!(matches!(
            d.handle_envelope(&after, &mb.device.public_key()).expect("D buffers"),
            crate::mls::Handled::Buffered
        ));
        let Handled::CommitApplied { epoch, removed, .. } =
            d.handle_envelope(&commit, &ma.device.public_key()).expect("D applies the covering commit")
        else {
            panic!("expected CommitApplied")
        };
        assert_eq!(epoch, 4);
        assert!(removed.iter().any(|m| m.user_id == md.user_id), "D is the one removed");
        assert!(
            d.store().mls_list_buffered_decryption(&group_id, 4).expect("buffer").len() == 1,
            "the post-cover row is still parked for the drain"
        );
        let drained = d.drain(group_id).expect("drain");
        assert!(drained.is_empty(), "a removed member decrypts nothing");
        assert!(
            d.store().mls_list_buffered_decryption(&group_id, 4).expect("buffer").is_empty(),
            "the poisoned row left the buffer"
        );
        let row = d.conversation_row(&group_id).expect("row").expect("kept");
        assert_eq!(
            row.status,
            MlsConversationStatus::Inactive,
            "the drain's trailing flush must not revive the row"
        );
        assert_eq!(row.current_epoch, 4, "the flush still wrote the epoch");
    }

    /// V1.2 spec §4.6: the Welcome join is callable with the pack bytes
    /// alone (the chat layer receives it inside a DM payload).
    #[test]
    fn join_from_welcome_pack_lands_the_group() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, _route, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        let body = MessageEnvelopeBody::decode(welcome.body_bytes.as_slice()).expect("body");
        let (joined, epoch) = b.join_from_welcome_pack(&body.mls_payload).expect("join");
        assert_eq!(joined, group_id);
        assert_eq!(epoch, 1);
        assert_eq!(b.members(group_id).expect("members").len(), 2);
        assert!(b.current_route_ticket(group_id).is_ok(), "the pack's ticket is cached");
        assert!(b.forget_group(group_id).expect("forget"));
        assert!(
            matches!(b.members(group_id), Err(ServiceError::UnknownGroup)),
            "the group is gone from memory"
        );
        assert!(!b.forget_group(group_id).expect("forget again"), "idempotent");
    }

    /// Task 6 review minor: an Inactive row (a leaver) must not arm a
    /// rotation again — `ensure_pending_rotation` answers `Ok(())` and
    /// leaves memory empty instead of erroring on a group that no longer
    /// reloads.
    #[test]
    fn an_inactive_row_does_not_rearm_a_pending_rotation() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("mls.db");
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let group_id;
        {
            let mut a =
                crate::mls::MlsService::open(ClientStore::open(&path).expect("store")).expect("service");
            let mut b = service();
            let (gid, _old, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
            group_id = gid;
            b.handle_envelope(&welcome, &ma.device.public_key())
                .expect("B joins");
            // A arms a rotation: the pending route lands on A's row.
            let kicked = a
                .kick(&sa, &issuer, group_id, &[1], [0x66; 32], NOW)
                .expect("A kicks");
            b.handle_envelope(&kicked.commit_envelope, &ma.device.public_key())
                .expect("B applies the kick");
            // A then leaves with a proposal (R26); under R27 the proposal
            // alone leaves the row Active, so the covered-leaver end state
            // (Inactive row, pending-route column still set) is written
            // directly — what this pins is that such a row neither reloads
            // nor rearms.
            a.leave_proposal(&sa, group_id).expect("A leaves");
            a.store.mls_set_status(group_id, MlsConversationStatus::Inactive).expect("covered-leaver state");
            let row = a.conversation_row(&group_id).expect("row").expect("exists");
            assert_eq!(row.status, MlsConversationStatus::Inactive);
        }
        let mut reopened =
            crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen")).expect("reopen");
        assert!(
            reopened.pending_route(group_id).expect("pending route").is_some(),
            "the rotation column survives the leave"
        );
        reopened
            .ensure_pending_rotation(group_id)
            .expect("ok on an inactive row");
        assert!(
            reopened.groups.keys().next().is_none(),
            "an inactive row is not live and nothing was armed"
        );
    }

    /// Task 6 review minor: a group listed by `groups_with_pending_commit`
    /// whose stored envelope no longer decodes must be cleared on reopen,
    /// not skipped by the resend tick forever.
    #[test]
    fn an_undecodable_pending_commit_is_cleared_on_reopen() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("mls.db");
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let group_id;
        {
            let mut a =
                crate::mls::MlsService::open(ClientStore::open(&path).expect("store")).expect("service");
            let mut b = service();
            let (gid, _old, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
            group_id = gid;
            b.handle_envelope(&welcome, &ma.device.public_key())
                .expect("B joins");
            a.kick(&sa, &issuer, group_id, &[1], [0x66; 32], NOW).expect("kick");
            assert!(a.pending_commit(group_id).expect("pending").is_some());
            // Corrupt the column behind the service's back.
            let store = ClientStore::open(&path).expect("store corrupt");
            store
                .mls_set_pending_commit_envelope(group_id, Some(&[0xff_u8; 16]))
                .expect("corrupt");
        }
        let reopened =
            crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen")).expect("reopen");
        assert!(reopened.pending_commit(group_id).expect("pending").is_none());
        assert!(
            reopened.groups_with_pending_commit().expect("groups").is_empty(),
            "cleared, not skipped forever"
        );
    }

    /// Review Focus 3 (mls half): a rotation armed before a restart is
    /// still armed after it — the pending route and the un-accepted commit
    /// live in the store; the reopen rebuilds memory from them; retirement
    /// and a relay acceptance clear them for good.
    #[test]
    fn reopen_with_a_pending_route_keeps_the_rotation_armed() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("mls.db");
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let key_new = [0x5A; 32];
        let (group_id, old_route, deadline, commit_id, route_new) = {
            let mut a = crate::mls::MlsService::open(ClientStore::open(&path).expect("store"))
                .expect("service");
            let mut b = service();
            let (gid, old, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
            b.handle_envelope(&welcome, &ma.device.public_key())
                .expect("B joins");
            let prepared = a.kick(&sa, &issuer, gid, &[1], key_new, NOW).expect("kick");
            let _control = a.group_control_envelope(&sa, &issuer, gid, NOW).expect("control");
            let transition = a
                .apply_group_control(gid, &ma.device.public_key())
                .expect("apply own");
            let route_new = ocn_core::route::derive_route(&gid, &key_new, &issuer.public_key()).route_id;
            assert_eq!(transition.route_id_new, route_new);
            (gid, old, transition.switch_deadline_ms, prepared.commit_envelope.message_id.clone(), route_new)
        };
        let mut reopened = crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen"))
            .expect("service reopen");
        assert_eq!(reopened.pending_route(group_id).expect("pending route"), Some((key_new, deadline)));
        assert_eq!(
            reopened.route_phase(group_id, NOW + 1).expect("phase"),
            RoutePhase::DualTrack { route_id_old: old_route, route_id_new: route_new, switch_deadline_ms: deadline }
        );
        // R5: the commit no relay confirmed yet came back with us.
        let pending = reopened.pending_commit(group_id).expect("pending commit").expect("restored");
        assert_eq!(pending.message_id, commit_id);
        assert_eq!(reopened.groups_with_pending_commit().expect("groups"), vec![group_id]);
        assert_eq!(
            reopened.last_commit_envelope(group_id).expect("env").expect("restored").message_id,
            commit_id,
            "the in-memory copy is rebuilt from the column"
        );
        reopened.ensure_pending_rotation(group_id).expect("arm");
        assert!(reopened.groups[&group_id].pending_rotation.is_some(), "the rotation is armed again");
        reopened.note_accepted(group_id, &commit_id).expect("accepted");
        assert!(reopened.pending_commit(group_id).expect("pending commit").is_none());
        assert!(reopened.retire_old_route(group_id, deadline).expect("retire"));
        assert_eq!(reopened.pending_route(group_id).expect("pending route"), None);
        let again = crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen 2"))
            .expect("service reopen 2");
        assert_eq!(again.pending_route(group_id).expect("pending route"), None, "cleared in the store");
        assert!(again.pending_commit(group_id).expect("pending commit").is_none(), "acceptance cleared the column");
        assert!(again.groups_with_pending_commit().expect("groups").is_empty());
    }

    /// The tick must not resend an inactive row's pending commit: a member
    /// who pinned its own commit and was then kicked stays out of
    /// `groups_with_pending_commit` (covers the inactive branch of
    /// `mls_list_pending_commit_groups`).
    #[test]
    fn groups_with_pending_commit_skips_inactive_rows() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("mls.db");
        {
            let store = ClientStore::open(&path).expect("store");
            store
                .mls_set_pending_commit_envelope([7u8; 32], Some(&[9u8; 8]))
                .expect("arm commit");
            let svc = crate::mls::MlsService::open(store).expect("service");
            // No row exists yet: the column write hit nothing, so nothing
            // is pending either.
            assert!(svc.groups_with_pending_commit().expect("groups").is_empty());
        }
        let ma = member(1, 1);
        let sa = OcnSigner::new(ma.device);
        let group_id = [7u8; 32];
        let mut a = crate::mls::MlsService::open(ClientStore::open(&path).expect("store 2"))
            .expect("service 2");
        a.create_group(
            &sa,
            &ma.credential,
            group_id,
            default_route_id(),
            [3u8; 32],
        )
        .expect("A creates");
        let raw = ClientStore::open(&path).expect("raw store");
        raw.mls_set_pending_commit_envelope(group_id, Some(&[9u8; 8]))
            .expect("arm commit");
        assert_eq!(
            a.groups_with_pending_commit().expect("groups"),
            vec![group_id],
            "an active row with an unconfirmed commit is listed"
        );
        raw.mls_set_status(group_id, MlsConversationStatus::Inactive)
            .expect("deactivate");
        assert!(
            a.groups_with_pending_commit().expect("groups").is_empty(),
            "an inactive row is never resent"
        );
    }

    #[test]
    fn group_control_envelope_binds_tickets_for_retained_members_only() {
        let (ma, mb, mc, md, sa, _sb, _sc, _sd, mut a, mut b, mut c, mut d, group_id, route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let route_key_new = [6u8; 32];
        let prepared = a
            .kick(&sa, &issuer, group_id, &[3], route_key_new, NOW)
            .expect("kick");
        let env = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope");
        // OUTER envelope: GroupControl type on the OLD route at the
        // post-kick epoch.
        let body = ocn_proto::v1::MessageEnvelopeBody::decode(env.body_bytes.as_slice())
            .expect("body decodes");
        assert_eq!(body.message_type, MessageType::GroupControl as i32);
        assert_eq!(body.route_id, route_id.to_vec());
        assert_eq!(body.epoch, 4);
        // A retained member who applies the kick commit first decrypts and
        // installs; the payload binds exactly the three retained devices.
        b.handle_envelope(&prepared.commit_envelope, &ma.device.public_key())
            .expect("B applies kick commit");
        let handled = b
            .handle_envelope(&env, &ma.device.public_key())
            .expect("B stages control");
        assert!(matches!(handled, crate::mls::Handled::GroupControl { .. }));
        let state = b
            .apply_group_control(group_id, &mb.device.public_key())
            .expect("B installs");
        assert_eq!(state.route_id_old, route_id);
        assert_eq!(state.route_id_new, prepared.route_id_new);
        let row = b.conversation_row(&group_id).expect("row").expect("exists");
        assert_eq!(row.route_id, prepared.route_id_new.to_vec());
        assert_eq!(row.route_id_old, route_id.to_vec());
        // C installs too.
        c.handle_envelope(&prepared.commit_envelope, &ma.device.public_key())
            .expect("C applies kick commit");
        c.handle_envelope(&env, &ma.device.public_key())
            .expect("C stages control");
        c.apply_group_control(group_id, &mc.device.public_key())
            .expect("C installs");
        // The victim: merges its own removal, then CANNOT decrypt the
        // control (E4 secrets) — Ignored, no staged payload, no install.
        d.handle_envelope(&prepared.commit_envelope, &ma.device.public_key())
            .expect("D merges own removal");
        let handled = d
            .handle_envelope(&env, &ma.device.public_key())
            .expect("victim never errors the path");
        assert!(matches!(handled, crate::mls::Handled::Ignored));
        assert!(d
            .apply_group_control(group_id, &md.device.public_key())
            .is_err());
    }

    // ---- Task 5: member diffs, Inactive on own removal, tracked drain ----

    /// V1.2 spec §5.1: a processed commit reports who joined, who left and
    /// who authored it, read from the tree on both sides of the merge.
    #[test]
    fn commit_applied_reports_the_member_diff_and_the_author() {
        let (ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, mut b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        // A (owner, leaf 0) kicks D (leaf 3): a plain kick, not a leave.
        let prepared = a
            .kick(&sa, &issuer, group_id, &[3], [0xEE; 32], NOW)
            .expect("kick");
        let Handled::CommitApplied { epoch, joined, removed, author, left, .. } = b
            .handle_envelope(&prepared.commit_envelope, &ma.device.public_key())
            .expect("B handles the removal")
        else {
            panic!("expected CommitApplied")
        };
        assert_eq!(epoch, 4);
        assert!(joined.is_empty());
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].leaf_index, 3, "D was leaf 3");
        assert_eq!(author.as_ref().map(|a| a.leaf_index), Some(0), "the owner authored the removal");
        assert!(left.is_empty(), "a kick is not a leave");
        assert_eq!(b.members(group_id).expect("members").len(), 3);
    }

    /// V1.2 spec §5.1: the removed member's own row goes Inactive, and the
    /// live entry stays reachable (lookups keep working for the drain).
    #[test]
    fn own_removal_marks_the_row_inactive() {
        let (ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, mut b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let prepared = a
            .kick(&sa, &issuer, group_id, &[1], [0xEE; 32], NOW)
            .expect("kick");
        assert!(matches!(
            b.handle_envelope(&prepared.commit_envelope, &ma.device.public_key()),
            Ok(Handled::CommitApplied { .. })
        ));
        let row = b.conversation_row(&group_id).expect("row").expect("exists");
        assert_eq!(row.status, MlsConversationStatus::Inactive);
        assert_eq!(row.current_epoch, 4, "the row still records the epoch");
        // A stays Active: it authored the removal, it is still a member.
        assert_eq!(
            a.conversation_row(&group_id).expect("row").expect("exists").status,
            MlsConversationStatus::Active
        );
    }

    /// Review Focus 2 (probe P1): a victim that processed its own removal
    /// and then rolled back onto a lineage where it is still a member must
    /// not stay Inactive.
    #[test]
    fn rollback_restores_the_active_status() {
        let (ma, _mb, mc, _md, sa, _sb, sc, _sd, mut a, mut b, mut c, _d, group_id, route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        // A kicks B (leaf 1) at base 3; concurrently C self-updates at base 3.
        let kick = a
            .kick(&sa, &issuer, group_id, &[1], [0xEE; 32], NOW)
            .expect("kick");
        let commit_c = {
            let live = c.groups.get_mut(&group_id).expect("C live");
            live.conversation
                .self_update_commit(&live.provider, &sc)
                .expect("self update")
        };
        let m_c = envelope_from(
            &mc,
            route_id,
            3,
            MessageType::MlsCommit,
            commit_c,
            ticket_for(&mc, route_id),
        );
        // B applies the kick first: it is out, and the row says so.
        assert!(matches!(
            b.handle_envelope(&kick.commit_envelope, &ma.device.public_key()),
            Ok(Handled::CommitApplied { .. })
        ));
        assert_eq!(
            b.conversation_row(&group_id).expect("row").expect("exists").status,
            MlsConversationStatus::Inactive
        );
        // Which honest commit has the smaller id is not known at authoring
        // time (message_id is a domain hash) — drive both branches.
        if m_c.message_id < kick.commit_envelope.message_id {
            let Handled::RolledBack { epoch, .. } = b
                .handle_envelope(&m_c, &mc.device.public_key())
                .expect("B rolls back")
            else {
                panic!("expected RolledBack")
            };
            assert_eq!(epoch, 4);
            assert_eq!(
                b.conversation_row(&group_id).expect("row").expect("exists").status,
                MlsConversationStatus::Active,
                "rollback put B back in"
            );
            assert_eq!(b.members(group_id).expect("members").len(), 4);
        } else {
            assert!(matches!(
                b.handle_envelope(&m_c, &mc.device.public_key()),
                Ok(Handled::Ignored)
            ));
            assert_eq!(
                b.conversation_row(&group_id).expect("row").expect("exists").status,
                MlsConversationStatus::Inactive,
                "B stays out on the winning lineage"
            );
        }
    }

    /// V1.2 spec §5.0 (ruling D1): commits and controls outlive the 600 s
    /// application TTL by a week.
    #[test]
    fn handshake_envelopes_live_seven_days() {
        let (_ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let prepared = a
            .kick(&sa, &issuer, group_id, &[3], [0xCD; 32], NOW)
            .expect("kick");
        let body = MessageEnvelopeBody::decode(prepared.commit_envelope.body_bytes.as_slice())
            .expect("body");
        assert_eq!(body.ttl_seconds, 7 * 86_400);
        let control = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control");
        let body = MessageEnvelopeBody::decode(control.body_bytes.as_slice()).expect("body");
        assert_eq!(body.ttl_seconds, 7 * 86_400);
    }

    /// Review Focus 1 (mls half): a control parked for a future epoch is
    /// staged by the drain once the commit lands, and the drain says so.
    #[test]
    fn control_staged_by_the_drain_is_reported() {
        let (_ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, mut b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        // A kicks D and builds the control at E=4; B (retained) sees the
        // control first — it parks for the epoch it belongs to.
        let prepared = a
            .kick(&sa, &issuer, group_id, &[3], [0xAB; 32], NOW)
            .expect("kick");
        let control = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control");
        assert!(matches!(
            b.handle_envelope(&control, &ma_pk(&sa)),
            Ok(Handled::Buffered)
        ));
        let Handled::CommitApplied { removed, .. } = b
            .handle_envelope(&prepared.commit_envelope, &ma_pk(&sa))
            .expect("B applies the kick")
        else {
            panic!("expected CommitApplied")
        };
        assert_eq!(removed.len(), 1);
        let outcome = b.drain_tracked(group_id).expect("drain");
        assert_eq!(outcome.controls, 1, "the parked control was staged");
        assert_eq!(outcome.commits.len(), 0, "the commit was applied live, not by the drain");
        assert!(!outcome.rolled_back);
        assert!(b.has_staged_control(group_id).expect("staged"));
    }

    fn ma_pk(sa: &OcnSigner<'_>) -> [u8; 32] {
        sa.device().public_key()
    }

    // ---- Fix pass (review findings 1/2/3/4) ----

    fn peer_id_bytes(pk: &[u8; 32]) -> Vec<u8> {
        ocn_net::peer_id_from_ed25519(pk)
            .expect("peer id derives")
            .to_bytes()
            .to_vec()
    }

    /// Review Critical 1: kick-issued tickets must bind the multihash
    /// PeerId (what the relay's member-binding gate compares), not the raw
    /// device key — and every envelope body this service builds carries the
    /// PeerId form in sender_peer_id for the same gate.
    #[test]
    fn kick_tickets_and_envelope_bodies_use_peer_ids() {
        let (ma, _mb, _mc, md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        a.kick(&sa, &issuer, group_id, &[3], [6u8; 32], NOW)
            .expect("kick");
        let live = a.groups.get(&group_id).expect("live");
        let rot = live.pending_rotation.as_ref().expect("rotation pending");
        assert_eq!(rot.tickets.len(), 3, "one binding per retained member");
        for binding in &rot.tickets {
            let claims = GroupAdmissionTicketClaims::decode(
                binding.ticket.claims_bytes.as_slice(),
            )
            .expect("claims decode");
            assert_eq!(
                claims.member_peer_id,
                peer_id_bytes(claims.member_device_public_key.as_slice().try_into().expect("32B")),
                "ticket peer binding must be the multihash PeerId"
            );
        }
        let _ = md;
        // Application bodies carry the PeerId form too.
        let app = a
            .send_envelope(&sa, group_id, b"x", &ticket_for(&ma, route_id), None)
            .expect("send");
        let body = ocn_proto::v1::MessageEnvelopeBody::decode(app.body_bytes.as_slice())
            .expect("body decodes");
        assert_eq!(body.sender_peer_id, peer_id_bytes(&ma.device.public_key()));
    }

    /// Review Important 2+3: the rotation survives its own broadcast (a
    /// post-broadcast conflict can still re-send), and the control payload
    /// is rebuilt with bindings for the CURRENT retained membership — a
    /// member invited after the kick is not stranded on the old route.
    #[test]
    fn control_envelope_refreshes_bindings_and_survives_rebuild() {
        let (ma, _mb, _mc, md, sa, _sb, _sc, sd, mut a, mut b, _c, d, group_id, route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let me = member(5, 5);
        let se = OcnSigner::new(me.device);
        let mut e = service();
        let prepared = a
            .kick(&sa, &issuer, group_id, &[3], [6u8; 32], NOW)
            .expect("kick");
        b.handle_envelope(&prepared.commit_envelope, &ma.device.public_key())
            .expect("B applies kick commit");
        // A member invited AFTER the kick (post-removal lineage).
        let kp_e = e
            .prepare_key_package(&se, &me.credential)
            .expect("E prepares");
        a.invite(&sa, group_id, &kp_e.key_package, &ticket_for(&me, route_id))
            .expect("A invites E");
        let m_e = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("E commit");
        b.handle_envelope(&m_e, &ma.device.public_key())
            .expect("B applies E commit");
        let _env = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope");
        // The staged payload binds every CURRENT member, E included.
        let staged = a
            .groups
            .get(&group_id)
            .expect("live")
            .staged_control
            .clone()
            .expect("staged");
        let e_pk = me.device.public_key().to_vec();
        assert!(
            staged.tickets.iter().any(|b| b.member_device_id == e_pk),
            "post-kick member E must have a fresh binding"
        );
        // The victim stays out (removed from A's lineage tree).
        let d_pk = md.device.public_key().to_vec();
        assert!(!staged.tickets.iter().any(|b| b.member_device_id == d_pk));
        let _ = (sd, d);
        // The rotation is NOT consumed by broadcasting: a second build
        // (e.g. after a post-broadcast conflict re-propose) succeeds. The
        // message ids differ (MLS ciphertext is randomized per encryption
        // and the body timestamp is wall-clock) — what must hold is that
        // the rotation is still pending and the staging refreshed.
        let _env2 = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("rotation survives its own broadcast");
        let live = a.groups.get(&group_id).expect("live");
        assert!(live.pending_rotation.is_some(), "rotation must survive its own broadcast");
        assert!(live.staged_control.is_some(), "second build must re-stage the payload");
    }

    /// Review Important 2 (idempotence companion): re-delivering the SAME
    /// control (R5 resend / arbitration re-proposal) and installing twice
    /// must not re-derive the transition from the (already-live) new
    /// route — the second install is a no-op preserving the ORIGINAL old
    /// route. A DIFFERENT key chains instead
    /// (`a_second_rotation_inside_the_window_chains_the_install`).
    #[test]
    fn apply_group_control_is_idempotent_after_install() {
        let (ma, mb, _mc, _md, sa, _sb, _sc, _sd, mut a, mut b, _c, _d, group_id, route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let prepared = a
            .kick(&sa, &issuer, group_id, &[3], [6u8; 32], NOW)
            .expect("kick");
        let env = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope");
        b.handle_envelope(&prepared.commit_envelope, &ma.device.public_key())
            .expect("B applies kick commit");
        b.handle_envelope(&env, &ma.device.public_key())
            .expect("B stages control");
        b.apply_group_control(group_id, &mb.device.public_key())
            .expect("install");
        // The re-broadcast is a re-BUILD (a re-proposal after a conflict):
        // the same ciphertext cannot be re-processed, so the admin sends a
        // fresh envelope for the SAME key.
        let env2 = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("re-broadcast control");
        b.handle_envelope(&env2, &ma.device.public_key())
            .expect("B stages the re-broadcast control");
        let again = b
            .apply_group_control(group_id, &mb.device.public_key())
            .expect("second install is a no-op");
        assert_eq!(again.route_id_old, route_id, "old route must not rotate onto itself");
        assert_eq!(
            b.route_phase(group_id, NOW).expect("phase"),
            RoutePhase::DualTrack {
                route_id_old: route_id,
                route_id_new: prepared.route_id_new,
                switch_deadline_ms: prepared.switch_deadline_ms,
            }
        );
    }

    /// Authorization of a GROUP_CONTROL rests on the group's cached
    /// admission ticket: it names the only sender allowed to rotate the
    /// route. With no ticket cached there is nobody to compare the sender
    /// against, so the control must be rejected, not waved through.
    #[test]
    fn group_control_without_cached_ticket_is_rejected() {
        let (ma, mb, _mc, _md, sa, _sb, _sc, _sd, mut a, mut b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let prepared = a
            .kick(&sa, &issuer, group_id, &[3], [6u8; 32], NOW)
            .expect("kick");
        let env = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope");
        b.handle_envelope(&prepared.commit_envelope, &ma.device.public_key())
            .expect("B applies kick commit");
        b.live_mut(group_id).expect("live").last_ticket = None;

        assert_eq!(
            b.handle_envelope(&env, &ma.device.public_key())
                .expect("handled"),
            Handled::Ignored,
            "no cached ticket: the control must not be staged"
        );
        assert!(b.apply_group_control(group_id, &mb.device.public_key()).is_err());
        assert!(
            b.live(group_id).expect("live").transition.is_none(),
            "no transition may be installed"
        );
    }

    /// Same rule when the cached ticket's claims no longer decode: the
    /// issuer cannot be read, so the sender cannot be authorized.
    #[test]
    fn group_control_with_undecodable_cached_ticket_is_rejected() {
        let (ma, mb, _mc, _md, sa, _sb, _sc, _sd, mut a, mut b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let prepared = a
            .kick(&sa, &issuer, group_id, &[3], [6u8; 32], NOW)
            .expect("kick");
        let env = a
            .group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope");
        b.handle_envelope(&prepared.commit_envelope, &ma.device.public_key())
            .expect("B applies kick commit");
        b.live_mut(group_id)
            .expect("live")
            .last_ticket
            .as_mut()
            .expect("B holds its member ticket")
            .claims_bytes = vec![0xff, 0xff, 0xff];

        assert_eq!(
            b.handle_envelope(&env, &ma.device.public_key())
                .expect("handled"),
            Handled::Ignored,
            "unreadable ticket: the control must not be staged"
        );
        assert!(b.apply_group_control(group_id, &mb.device.public_key()).is_err());
        assert!(
            b.live(group_id).expect("live").transition.is_none(),
            "no transition may be installed"
        );
    }

    /// Review Important 4: a chained kick AFTER installing a transition
    /// must stamp the commit envelope with the LIVE route in BOTH the body
    /// and the ticket — the relay rejects a route/ticket pair mismatch.
    #[test]
    fn chained_kick_after_install_uses_new_route_ticket() {
        let (ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let prepared1 = a
            .kick(&sa, &issuer, group_id, &[3], [6u8; 32], NOW)
            .expect("first kick");
        a.group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope");
        a.apply_group_control(group_id, &ma.device.public_key())
            .expect("A installs");
        let second = a
            .kick(&sa, &issuer, group_id, &[1], [7u8; 32], NOW)
            .expect("chained kick");
        let body = ocn_proto::v1::MessageEnvelopeBody::decode(
            second.commit_envelope.body_bytes.as_slice(),
        )
        .expect("body decodes");
        assert_eq!(body.route_id, prepared1.route_id_new.to_vec(), "body rides the live route");
        let claims = GroupAdmissionTicketClaims::decode(
            second
                .commit_envelope
                .admission_ticket
                .as_ref()
                .expect("ticket attached")
                .claims_bytes
                .as_slice(),
        )
        .expect("claims decode");
        assert_eq!(claims.route_id, body.route_id, "ticket must match the body route");
    }

    // ---- Task 4.4: re-proposal for RemoveMembers / SelfUpdate ----

    /// Kick re-proposal after a (simulated) rollback: the pending
    /// RemoveMembers action re-removes the victim at the CURRENT epoch; a
    /// retained member applies it and the victim stays out.
    #[test]
    fn repropose_remove_members_after_rollback() {
        let (ma, mb, _mc, md, sa, sb, _sc, sd, mut a, mut b, _c, mut d, group_id, route_id) =
            four_member_group();
        // Inject the pending action at the current epoch (rollback-
        // simulation; see ledger ruling — hash ordering is not testable
        // deterministically here).
        let base = a.epoch(group_id).expect("epoch");
        a.groups
            .get_mut(&group_id)
            .expect("live")
            .pending_action = Some((base, PendingAdminAction::RemoveMembers(vec![3])));
        let env = a
            .repropose_pending(&sa, group_id)
            .expect("repropose")
            .expect("action pending");
        assert_eq!(a.epoch(group_id).expect("epoch"), base + 1);
        assert_eq!(
            a.conversation_row(&group_id)
                .expect("row")
                .expect("exists")
                .applied_commit_id,
            Some(env.message_id.clone())
        );
        // Retained members apply; the victim is removed and stays out.
        b.handle_envelope(&env, &ma.device.public_key())
            .expect("retained applies re-proposal");
        d.handle_envelope(&env, &ma.device.public_key())
            .expect("victim merges own removal");
        assert!(d
            .send_envelope(&sd, group_id, b"nope", &ticket_for(&md, route_id), None)
            .is_err());
        assert!(b
            .send_envelope(&sb, group_id, b"still-in", &ticket_for(&mb, route_id), None)
            .is_ok());
    }

    /// SelfUpdate re-proposal: the commit applies at the rebased epoch.
    #[test]
    fn repropose_self_update_after_rollback() {
        let (ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, mut b, _c, _d, group_id, _route_id) =
            four_member_group();
        let base = a.epoch(group_id).expect("epoch");
        a.groups
            .get_mut(&group_id)
            .expect("live")
            .pending_action = Some((base, PendingAdminAction::SelfUpdate));
        let env = a
            .repropose_pending(&sa, group_id)
            .expect("repropose")
            .expect("action pending");
        assert_eq!(a.epoch(group_id).expect("epoch"), base + 1);
        b.handle_envelope(&env, &ma.device.public_key())
            .expect("retained applies self-update re-proposal");
        assert_eq!(b.epoch(group_id).expect("epoch"), base + 1);
    }

    /// All victims already absent: consume the action, Ok(None).
    #[test]
    fn stale_victim_list_consumes_action() {
        let (_ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, _route_id) =
            four_member_group();
        // Remove leaf 3 outside the pending machinery so BOTH injected
        // victims (3, 9) are absent.
        let victims = [ocn_core::mls::LeafNodeIndex::new(3)];
        {
            let live = a.groups.get_mut(&group_id).expect("live");
            live.conversation
                .remove_members(&live.provider, &sa, &victims)
                .expect("remove");
        }
        a.groups
            .get_mut(&group_id)
            .expect("live")
            .pending_action = Some((
            a.epoch(group_id).expect("epoch"),
            PendingAdminAction::RemoveMembers(vec![3, 9]),
        ));
        let none = a.repropose_pending(&sa, group_id).expect("repropose call");
        assert!(none.is_none(), "all victims absent => Ok(None)");
        assert!(
            a.groups
                .get(&group_id)
                .expect("live")
                .pending_action
                .is_none(),
            "action consumed"
        );
    }

    // ---- Task 4.4: lazy phase judgment + retire + restart + harvest ----

    fn disk_service(tag: u8) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join(format!("{tag}.db"));
        (dir, path)
    }

    /// Install a transition on `svc` at the CURRENT epoch: A broadcasts a
    /// control payload bound to this member; helper returns the new ids.
    fn install_transition(
        a: &mut crate::mls::MlsService,
        sa: &OcnSigner<'static>,
        ma: &Member,
        svc: &mut crate::mls::MlsService,
        own: &Member,
        group_id: [u8; 32],
        route_key_new: [u8; 32],
    ) -> ocn_core::route::RouteIds {
        install_transition_until(a, sa, ma, svc, own, group_id, route_key_new, NOW + 1_000_000)
    }

    /// `install_transition` with the transition ticket's expiry chosen by
    /// the test.
    #[allow(clippy::too_many_arguments)]
    fn install_transition_until(
        a: &mut crate::mls::MlsService,
        sa: &OcnSigner<'static>,
        ma: &Member,
        svc: &mut crate::mls::MlsService,
        own: &Member,
        group_id: [u8; 32],
        route_key_new: [u8; 32],
        transition_expires_at_ms: u64,
    ) -> ocn_core::route::RouteIds {
        let route_ids = ocn_core::route::derive_route(&group_id, &route_key_new, &RootIdentity::from_secret([1u8; 32]).public_key());
        let route_id_old = {
            let row = svc.conversation_row(&group_id).expect("row").expect("exists");
            row.route_id.try_into().expect("32B old route")
        };
        let binding = ocn_core::group_control::MemberTicketBinding {
            member_device_id: own.device.public_key().to_vec(),
            ticket: ticket_until(own, &route_ids, 1, transition_expires_at_ms),
        };
        let payload = ocn_core::group_control::build_group_control(
            route_key_new,
            vec![binding],
            NOW,
        );
        let ciphertext = a
            .send_application(sa, group_id, &payload.encode_to_vec(), None)
            .expect("encrypt control");
        let env = envelope_from(
            ma,
            route_id_old,
            svc.epoch(group_id).expect("epoch"),
            MessageType::GroupControl,
            ciphertext,
            ticket_for(ma, route_id_old),
        );
        svc.handle_envelope(&env, &ma.device.public_key())
            .expect("stage control");
        svc.apply_group_control(group_id, &own.device.public_key())
            .expect("install");
        route_ids
    }

    /// Review Focus 4: the transition (old route, deadline) persists; after
    /// restart the phase is judged lazily and the old route still resolves.
    #[test]
    fn restart_mid_dual_track_keeps_phase_and_old_route() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let (_dir, path) = disk_service(1);
        let group_id = [7u8; 32];
        let route_id = default_route_id();
        let route_key_new = [8u8; 32];
        let mut a;
        {
            let mut b = crate::mls::MlsService::open(ClientStore::open(&path).expect("store"))
                .expect("B service");
            a = Some(service());
            let a_mut = a.as_mut().expect("a");
            let (_gid, _rid, welcome) =
                group_with_b(a_mut, &sa, &ma, &mut b, &sb, &mb);
            b.handle_envelope(&welcome, &ma.device.public_key())
                .expect("B joins");
            let route_ids = install_transition(a_mut, &sa, &ma, &mut b, &mb, group_id, route_key_new);
            assert_eq!(b.route_phase(group_id, NOW).expect("phase"), RoutePhase::DualTrack {
                route_id_old: route_id,
                route_id_new: route_ids.route_id,
                switch_deadline_ms: NOW + ocn_core::group_control::SWITCH_DEADLINE_MS,
            });
            // B restarts mid-DualTrack.
        }
        let mut b = crate::mls::MlsService::open(ClientStore::open(&path).expect("store reopen"))
            .expect("B restarted");
        // Phase judged lazily from the persisted row.
        assert_eq!(b.route_phase(group_id, NOW).expect("phase"), RoutePhase::DualTrack {
            route_id_old: route_id,
            route_id_new: ocn_core::route::derive_route(&group_id, &route_key_new, &RootIdentity::from_secret([1u8; 32]).public_key()).route_id,
            switch_deadline_ms: NOW + ocn_core::group_control::SWITCH_DEADLINE_MS,
        });
        // The OLD route still resolves: A sends an app message on the old
        // route and B receives it.
        let old_payload = a
            .expect("a")
            .send_application(&sa, group_id, b"old-route", None)
            .expect("enc");
        let old_env = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsApplication,
            old_payload,
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&old_env, &ma.device.public_key())
            .expect("old route resolves after restart");
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"old-route"),
            other => panic!("expected Delivered, got {other:?}"),
        }
        // Retire; restart; phase is NewOnly and the old route no longer
        // resolves.
        assert!(b
            .retire_old_route(group_id, NOW + ocn_core::group_control::SWITCH_DEADLINE_MS + 1)
            .expect("retire"));
        drop(b);
        let mut b = crate::mls::MlsService::open(ClientStore::open(&path).expect("store reopen 2"))
            .expect("B restarted post-retire");
        assert_eq!(
            b.route_phase(group_id, NOW).expect("phase"),
            RoutePhase::NewOnly
        );
        let old_env2 = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsApplication,
            vec![0u8; 8],
            ticket_for(&ma, route_id),
        );
        let err = b
            .handle_envelope(&old_env2, &ma.device.public_key())
            .expect_err("old route retired");
        assert!(matches!(err, ServiceError::UnknownGroup));
    }

    /// Review Focus 5: business traffic on old AND new routes during the
    /// window lands exactly once per payload, and retirement is idempotent.
    #[test]
    fn dual_track_harvest_is_lossless_and_dedup_free() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        // A installs the transition FIRST; B stays on the old route for a
        // while. But A cannot receive its own control — so instead install
        // via a helper payload bound to A? A is the builder... For harvest
        // purposes make B the late party: B must install first. Use a
        // two-step: A builds control bound to B and A delivers to B; B
        // installs; B then sends on NEW while A... A cannot install.
        // Simplest lossless harvest: B installs, sends on NEW; A also sends
        // on OLD pre-install (A's live route is still old); B harvests both.
        let route_key_new = [8u8; 32];
        let route_ids = install_transition(&mut a, &sa, &ma, &mut b, &mb, group_id, route_key_new);
        // B (installed, DualTrack) receives A's OLD-route app message.
        let old_payload = a
            .send_application(&sa, group_id, b"old-1", None)
            .expect("enc");
        let old_env = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsApplication,
            old_payload,
            ticket_for(&ma, route_id),
        );
        let handled = b
            .handle_envelope(&old_env, &ma.device.public_key())
            .expect("old-route harvest");
        match handled {
            Handled::Delivered { message, .. } => assert_eq!(message.payload, b"old-1"),
            other => panic!("expected Delivered, got {other:?}"),
        }
        // Replay of the SAME envelope dedups (no second delivery).
        let handled = b
            .handle_envelope(&old_env, &ma.device.public_key())
            .expect("dedup");
        assert!(matches!(handled, Handled::Ignored));
        // New-route traffic from B; A (still uninstalled) cannot resolve it,
        // but B CAN send and a second installed member would resolve — here
        // assert B's send is bound to NEW exactly once (R7).
        let new_env = b
            .send_envelope(&sb, group_id, b"new-1", &ticket_for_epoch(&mb, &route_ids, 1), None)
            .expect("B sends on new");
        assert_eq!(env_body_route(&new_env), route_ids.route_id);
        // Retire past the deadline; old route stops resolving; second call
        // returns false (idempotent).
        let later = NOW + ocn_core::group_control::SWITCH_DEADLINE_MS + 1;
        assert!(b.retire_old_route(group_id, later).expect("retire"));
        assert!(!b.retire_old_route(group_id, later).expect("retire again"));
        assert_eq!(b.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly);
        // A FRESH old-route envelope (new message_id) now fails resolution;
        // the replayed one above would only ever dedup to Ignored.
        let old_env2 = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsApplication,
            a.send_application(&sa, group_id, b"old-2", None).expect("enc"),
            ticket_for(&ma, route_id),
        );
        let err = b
            .handle_envelope(&old_env2, &ma.device.public_key())
            .expect_err("old route retired");
        assert!(matches!(err, ServiceError::UnknownGroup));
        // Row cleared.
        let row = b.conversation_row(&group_id).expect("row").expect("exists");
        assert!(row.route_id_old.is_empty());
        assert_eq!(row.transition_deadline_ms, NOW + ocn_core::group_control::SWITCH_DEADLINE_MS);
        assert_eq!(row.route_id, route_ids.route_id.to_vec());
    }

    /// Read-only lazy judgment: now > deadline reports NewOnly even before
    /// retire runs.
    #[test]
    fn deadline_lazily_flips_to_new_only() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        let route_key_new = [8u8; 32];
        install_transition(&mut a, &sa, &ma, &mut b, &mb, group_id, route_key_new);
        let deadline = NOW + ocn_core::group_control::SWITCH_DEADLINE_MS;
        assert_eq!(
            b.route_phase(group_id, deadline).expect("phase at deadline"),
            RoutePhase::NewOnly
        );
        // But resolution STILL works for old-route traffic until retire:
        // route_phase is read-only.
        let old_env = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsApplication,
            a.send_application(&sa, group_id, b"still-old", None).expect("enc"),
            ticket_for(&ma, route_id),
        );
        assert!(b.handle_envelope(&old_env, &ma.device.public_key()).is_ok());
        // No transition => OldOnly.
        assert_eq!(
            a.route_phase(group_id, NOW).expect("phase"),
            RoutePhase::OldOnly
        );
    }

    /// A control envelope replayed on the NEW route during DualTrack dedups
    /// via message_id — no second install, no error.
    #[test]
    fn control_arriving_on_new_route_resolves() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key())
            .expect("B joins");
        let route_key_new = [8u8; 32];
        let route_ids = ocn_core::route::derive_route(&group_id, &route_key_new, &RootIdentity::from_secret([1u8; 32]).public_key());
        let binding = ocn_core::group_control::MemberTicketBinding {
            member_device_id: mb.device.public_key().to_vec(),
            ticket: ticket_for_epoch(&mb, &route_ids, 1),
        };
        let payload = ocn_core::group_control::build_group_control(route_key_new, vec![binding], NOW);
        let ciphertext = a
            .send_application(&sa, group_id, &payload.encode_to_vec(), None)
            .expect("encrypt control");
        let env_old = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::GroupControl,
            ciphertext.clone(),
            ticket_for(&ma, route_id),
        );
        // Same payload re-bound to the NEW route = DIFFERENT message_id
        // (route_id is a body field) — a rogue double-binding. It resolves
        // (new route is live), decrypts, and re-stages; a second INSTALL
        // would be idempotent at worst. Assert no error and phase stable.
        let env_new = envelope_from(
            &ma,
            route_ids.route_id,
            1,
            MessageType::GroupControl,
            ciphertext,
            ticket_for_epoch(&ma, &route_ids, 1),
        );
        b.handle_envelope(&env_old, &ma.device.public_key())
            .expect("stages on old route");
        b.apply_group_control(group_id, &mb.device.public_key())
            .expect("install");
        let phase = b.route_phase(group_id, NOW).expect("phase");
        // Replay on the new route: message_id differs, so it is processed —
        // it re-stages (memory) but must NOT error or corrupt state.
        let handled = b
            .handle_envelope(&env_new, &ma.device.public_key())
            .expect("new-route control resolves during DualTrack");
        assert!(matches!(handled, Handled::GroupControl { .. } | Handled::Ignored));
        assert_eq!(b.route_phase(group_id, NOW).expect("phase"), phase);
        assert!(b.retire_old_route(group_id, NOW + ocn_core::group_control::SWITCH_DEADLINE_MS + 1).expect("retire"));
        assert_eq!(b.route_phase(group_id, NOW).expect("phase"), RoutePhase::NewOnly);
    }

    // ---- V1.1-C: ticket install slot, one-year kick tickets, retire ----

    fn claims_of(ticket: &GroupAdmissionTicket) -> GroupAdmissionTicketClaims {
        GroupAdmissionTicketClaims::decode(ticket.claims_bytes.as_slice()).expect("claims decode")
    }

    /// V1.1-C spec §6.3: the install goes to the slot in effect and
    /// survives a restart, with and without a transition.
    #[test]
    fn install_route_ticket_writes_the_slot_in_effect_and_persists() {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("mls.db");
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let mut b = crate::mls::MlsService::open(ClientStore::open(&path).expect("store"))
            .expect("service");
        let (group_id, _route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key()).expect("B joins");
        // No transition: the install is the last ticket.
        let old_ids = ocn_core::route::derive_route(&[7u8; 32], &[3u8; 32], &issuer.public_key());
        let fresh = ticket_until(&mb, &old_ids, 0, NOW + 5_000_000);
        b.install_route_ticket(group_id, fresh.clone()).expect("install");
        assert_eq!(b.current_route_ticket(group_id).unwrap().encode_to_vec(), fresh.encode_to_vec());
        drop(b);
        let mut b = crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen"))
            .expect("service reopen");
        assert_eq!(
            b.current_route_ticket(group_id).unwrap().encode_to_vec(),
            fresh.encode_to_vec(),
            "persisted"
        );
        // A transition: the install is the transition ticket, also persisted.
        let new_ids = ocn_core::route::derive_route(&[7u8; 32], &[8u8; 32], &issuer.public_key());
        install_transition(&mut a, &sa, &ma, &mut b, &mb, group_id, [8u8; 32]);
        let newer = ticket_until(&mb, &new_ids, 1, NOW + 9_000_000);
        b.install_route_ticket(group_id, newer.clone()).expect("install during a transition");
        assert_eq!(b.current_route_ticket(group_id).unwrap().encode_to_vec(), newer.encode_to_vec());
        drop(b);
        let b = crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen again"))
            .expect("service reopen");
        assert_eq!(
            b.current_route_ticket(group_id).unwrap().encode_to_vec(),
            newer.encode_to_vec(),
            "the transition ticket survived the reopen"
        );
    }

    /// V1.1-C spec §8.1: after a kick the retained members hold one-year
    /// tickets with an open epoch range; epoch_min keeps its E+1 meaning.
    #[test]
    fn kick_and_control_tickets_last_a_year_with_an_open_epoch_range() {
        let (_ma, _mb, _mc, _md, sa, _sb, _sc, _sd, mut a, _b, _c, _d, group_id, _route_id) =
            four_member_group();
        let issuer = RootIdentity::from_secret([1u8; 32]);
        a.kick(&sa, &issuer, group_id, &[3], [6u8; 32], NOW).expect("kick");
        let year = ocn_core::ticket::MEMBER_TICKET_LIFETIME_MS
            + ocn_core::ticket::MEMBER_TICKET_VALID_FROM_SKEW_MS;
        let rot = a
            .groups
            .get(&group_id)
            .expect("live")
            .pending_rotation
            .clone()
            .expect("rotation pending");
        assert!(!rot.tickets.is_empty());
        for binding in &rot.tickets {
            let claims = claims_of(&binding.ticket);
            assert_eq!(claims.expires_at_ms - claims.valid_from_ms, year);
            assert_eq!(claims.epoch_min, rot.epoch_min, "E+1 is kept");
            assert_eq!(claims.epoch_max, u64::MAX);
        }
        a.group_control_envelope(&sa, &issuer, group_id, NOW)
            .expect("control envelope");
        let staged = a
            .groups
            .get(&group_id)
            .expect("live")
            .staged_control
            .clone()
            .expect("staged");
        assert!(!staged.tickets.is_empty());
        for binding in &staged.tickets {
            let claims = claims_of(&binding.ticket);
            assert_eq!(claims.expires_at_ms - claims.valid_from_ms, year);
            assert_eq!(claims.epoch_min, rot.epoch_min);
            assert_eq!(claims.epoch_max, u64::MAX);
        }
    }

    /// Retire with a transition ticket chosen by the test; returns the
    /// claims of the ticket in effect afterwards.
    fn retire_and_read(
        last: Option<GroupAdmissionTicket>,
        transition_expires_at_ms: u64,
    ) -> GroupAdmissionTicketClaims {
        let ma = member(1, 1);
        let mb = member(2, 2);
        let sa = OcnSigner::new(ma.device);
        let sb = OcnSigner::new(mb.device);
        let mut a = service();
        let mut b = service();
        let (group_id, _route_id, welcome) = group_with_b(&mut a, &sa, &ma, &mut b, &sb, &mb);
        b.handle_envelope(&welcome, &ma.device.public_key()).expect("B joins");
        if let Some(last) = last {
            b.set_route_ticket(group_id, last).expect("last ticket");
        }
        install_transition_until(&mut a, &sa, &ma, &mut b, &mb, group_id, [8u8; 32], transition_expires_at_ms);
        assert!(b
            .retire_old_route(group_id, NOW + ocn_core::group_control::SWITCH_DEADLINE_MS + 1)
            .expect("retire"));
        claims_of(&b.current_route_ticket(group_id).expect("a ticket remains"))
    }

    /// V1.1-C spec §8.2 (★1): retiring promotes the transition ticket
    /// unless it is older than a last ticket that is for the live route.
    #[test]
    fn retire_promotes_the_transition_ticket_unless_it_is_older() {
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let mb = member(2, 2);
        let new_ids = ocn_core::route::derive_route(&[7u8; 32], &[8u8; 32], &issuer.public_key());
        // 1. The last ticket is the Welcome's, for the OLD route, and the
        //    transition ticket is shorter: still promoted — it is the only
        //    one the live route accepts.
        let claims = retire_and_read(None, NOW + 500_000);
        assert_eq!(claims.route_id, new_ids.route_id);
        assert_eq!(claims.expires_at_ms, NOW + 500_000);
        // 2. The last ticket is for the live route and lives longer: the
        // older transition ticket does not overwrite it.
        let last = ticket_until(&mb, &new_ids, 1, NOW + 1_000_000);
        let claims = retire_and_read(Some(last), NOW + 500_000);
        assert_eq!(claims.expires_at_ms, NOW + 1_000_000, "the newer last ticket stays");
        // 3. The transition ticket is the newer one: promoted.
        let last = ticket_until(&mb, &new_ids, 1, NOW + 1_000_000);
        let claims = retire_and_read(Some(last), NOW + 2_000_000);
        assert_eq!(claims.expires_at_ms, NOW + 2_000_000);
    }

    #[test]
    fn a_prepared_key_package_survives_a_service_reopen() {
        // Spec 2026-11-29 §7.8: the init secret is on disk, so a Welcome
        // sealed before a restart opens after it.
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("mls.db");
        let ma = member(1, 1);
        let sa = OcnSigner::new(ma.device);
        let mb = member(2, 2);
        let sb = OcnSigner::new(mb.device);
        let route_id = default_route_id();
        let pack = {
            let mut b = crate::mls::MlsService::open(ClientStore::open(&path).expect("store"))
                .expect("service");
            let prepared = b.prepare_key_package(&sb, &mb.credential).expect("prepare");
            let mut a = service();
            a.create_group(&sa, &ma.credential, [7u8; 32], route_id, [3u8; 32])
                .expect("create");
            a.invite(&sa, [7u8; 32], &prepared.key_package, &ticket_for(&mb, route_id))
        }
        .expect("welcome pack");
        let mut b = crate::mls::MlsService::open(ClientStore::open(&path).expect("reopen"))
            .expect("service after the restart");
        let welcome = envelope_from(
            &ma,
            route_id,
            1,
            MessageType::MlsWelcome,
            pack,
            ticket_for(&ma, route_id),
        );
        assert!(matches!(
            b.handle_envelope(&welcome, &ma.device.public_key()).expect("joins after the restart"),
            crate::mls::Handled::JoinCompleted { .. }
        ));
    }

    #[test]
    fn discarding_a_key_package_makes_its_welcome_unopenable_and_leaves_no_rows() {
        let ma = member(1, 1);
        let sa = OcnSigner::new(ma.device);
        let mb = member(2, 2);
        let sb = OcnSigner::new(mb.device);
        let route_id = default_route_id();
        let mut b = service();
        let prepared = b.prepare_key_package(&sb, &mb.credential).expect("prepare");
        let mut a = service();
        a.create_group(&sa, &ma.credential, [7u8; 32], route_id, [3u8; 32])
            .expect("create");
        let pack = a
            .invite(&sa, [7u8; 32], &prepared.key_package, &ticket_for(&mb, route_id))
            .expect("invite");

        b.discard_key_package(prepared.hash).expect("discard");

        assert!(b.store().mls_get_key_package(&prepared.hash).expect("read").is_none());
        assert!(b.store().mls_list_key_package_secrets().expect("secrets").is_empty());
        let welcome = envelope_from(&ma, route_id, 1, MessageType::MlsWelcome, pack, ticket_for(&ma, route_id));
        assert!(matches!(
            b.handle_envelope(&welcome, &ma.device.public_key()),
            Err(ServiceError::NotActive)
        ));
        // Twice is a clean "no such package", not a panic.
        assert!(matches!(
            b.discard_key_package(prepared.hash),
            Err(ServiceError::Store(ClientStoreError::InvalidIdentifier))
        ));
    }

    /// V1.2 spec §5.5 / R26 + R27 at the composed-operation level: D signs
    /// a Remove proposal on its own leaf and stays Active until covered; A,
    /// B, C queue it; the owner's covering commit (no own Remove — a later
    /// Remove would outrank the leaver's own) reads D in `left` on the
    /// retained side and in `removed` on the leaver's — the row goes
    /// Inactive only then. A second, removal-free rotation follows and the
    /// leaver is out of the loop for it.
    #[test]
    fn a_leave_proposal_is_covered_and_reads_as_left() {
        let (ma, mb, mc, md, sa, _sb, _sc, sd, mut a, mut b, mut c, mut d, group_id, route_id) =
            four_member_group();
        let e0 = a.epoch(group_id).expect("epoch");
        let leaf_d = d
            .members(group_id)
            .expect("roster")
            .into_iter()
            .find(|m| m.user_id == md.user_id)
            .expect("D")
            .leaf_index;
        // R27: the proposal alone leaves the row Active, epoch unchanged,
        // nothing pinned as a pending commit.
        let proposal = d.leave_proposal(&sd, group_id).expect("leave proposal");
        assert_eq!(message_type_of(&proposal), MessageType::MlsProposal as i32);
        let row = d.conversation_row(&group_id).expect("row").expect("exists");
        assert_eq!(row.status, MlsConversationStatus::Active, "R27: active until covered");
        assert_eq!(row.current_epoch, e0, "a proposal advances nothing");
        assert!(
            d.pending_commit(group_id).expect("pending commit").is_none(),
            "nothing to confirm"
        );
        // The commit references the leaver's proposal by hash, so every
        // retained member must hold the proposal before the commit lands.
        for svc in [&mut a, &mut b, &mut c] {
            let Handled::ProposalQueued { proposer, removes_self: true, .. } = svc
                .handle_envelope(&proposal, &md.device.public_key())
                .expect("retained member queues the leave")
            else {
                panic!("expected ProposalQueued")
            };
            assert_eq!(proposer.user_id, md.user_id);
        }
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let out = a
            .kick_and_rotate_covering(&sa, &issuer, group_id, &[leaf_d], [9u8; 32], NOW)
            .expect("A covers the leave");
        let commit = out.commit_envelope.expect("commit");
        for svc in [&mut b, &mut c] {
            let Handled::CommitApplied { epoch, removed, author, left, .. } = svc
                .handle_envelope(&commit, &ma.device.public_key())
                .expect("retained member applies the covering commit")
            else {
                panic!("expected CommitApplied")
            };
            assert_eq!(epoch, e0 + 1);
            assert_eq!(removed.len(), 1);
            assert_eq!(author.map(|m| m.user_id), Some(ma.user_id), "the owner committed");
            assert_eq!(
                left.iter().map(|m| m.user_id).collect::<Vec<_>>(),
                vec![md.user_id],
                "by the leaver's own proposal"
            );
        }
        assert_eq!(a.members(group_id).expect("roster").len(), 3);
        // R27: the leaver applies the covering commit itself; the identity
        // check reads it in `removed` and the row goes Inactive only then.
        let Handled::CommitApplied { removed, .. } = d
            .handle_envelope(&commit, &ma.device.public_key())
            .expect("D applies the covering commit")
        else {
            panic!("expected CommitApplied")
        };
        assert!(
            removed.iter().any(|m| m.user_id == md.user_id),
            "D is the one removed"
        );
        let row = d.conversation_row(&group_id).expect("row").expect("kept");
        assert_eq!(row.status, MlsConversationStatus::Inactive, "inactive only after the cover");
        // The retained members install the covering rotation ...
        b.handle_envelope(&out.control_envelope, &ma.device.public_key())
            .expect("B stages the covering control");
        b.apply_group_control(group_id, &mb.device.public_key())
            .expect("B installs the covering rotation");
        c.handle_envelope(&out.control_envelope, &ma.device.public_key())
            .expect("C stages the covering control");
        c.apply_group_control(group_id, &mc.device.public_key())
            .expect("C installs the covering rotation");
        // ... and then a second, removal-free one: no commit, no epoch
        // advance, DualTrack from the covering route to the fresh one.
        let out2 = a
            .rotate_route(&sa, &issuer, group_id, [0x31; 32], NOW)
            .expect("a second, removal-free rotation");
        assert!(out2.commit_envelope.is_none(), "no removal, no commit");
        assert_eq!(a.epoch(group_id).expect("epoch"), e0 + 1, "a rotation advances nothing");
        assert!(matches!(
            a.route_phase(group_id, NOW + 1).expect("phase"),
            RoutePhase::DualTrack { .. }
        ));
        b.handle_envelope(&out2.control_envelope, &ma.device.public_key())
            .expect("B stages the second control");
        b.apply_group_control(group_id, &mb.device.public_key())
            .expect("B installs the second rotation");
        c.handle_envelope(&out2.control_envelope, &ma.device.public_key())
            .expect("C stages the second control");
        c.apply_group_control(group_id, &mc.device.public_key())
            .expect("C installs the second rotation");
        // The leaver is out of the loop: the control decrypts nothing for
        // it (fail-closed `Ignored`, never an error on the receive path),
        // nothing stages, and an evicted member cannot speak.
        assert!(
            matches!(
                d.handle_envelope(&out2.control_envelope, &ma.device.public_key()),
                Ok(Handled::Ignored)
            ),
            "the control has nothing for the leaver"
        );
        assert!(
            d.apply_group_control(group_id, &md.device.public_key()).is_err(),
            "no binding installs nothing for the leaver"
        );
        assert!(
            d.send_envelope(&sd, group_id, b"let me in", &ticket_for(&md, route_id), None).is_err(),
            "nothing to send"
        );
    }

    /// V1.2 spec §5.4 + R26/R27: an add and a leave land back to back —
    /// D leaves on top of A's add, the owner covers the proposal with a
    /// rotation, and the Welcome sealed before any of it still opens for
    /// the invitee, which follows the covering commit to the converged
    /// lineage and speaks on its Welcome ticket inside the DualTrack
    /// window.
    #[test]
    fn a_leave_covered_behind_a_pending_add_still_opens_for_the_invitee() {
        let (ma, _mb, _mc, md, sa, _sb, _sc, sd, mut a, mut b, mut c, mut d, group_id, route_id) =
            four_member_group();
        let me = member(5, 5);
        let se = OcnSigner::new(me.device);
        let mut e = service();
        let e0 = a.epoch(group_id).expect("epoch");
        // A invites E: the add commit lands (A at e0+1) and the Welcome is
        // sealed at once — before anyone leaves.
        let kp_e = e
            .prepare_key_package(&se, &me.credential)
            .expect("E prepares")
            .key_package;
        let pack_e = a
            .invite(&sa, group_id, &kp_e, &ticket_for(&me, route_id))
            .expect("A invites E");
        let m_a = a
            .last_commit_envelope(group_id)
            .expect("env")
            .expect("A's add commit");
        // The add reaches B, C, D; every current view holds five members.
        for svc in [&mut b, &mut c, &mut d] {
            let Handled::CommitApplied { epoch, joined, .. } = svc
                .handle_envelope(&m_a, &ma.device.public_key())
                .expect("applies A's add")
            else {
                panic!("expected CommitApplied")
            };
            assert_eq!(epoch, e0 + 1);
            assert_eq!(joined.len(), 1, "E joined");
        }
        // D leaves on top of the add (R26): the proposal rides the route at
        // the add's epoch, so nobody answers it `Ignored`.
        let proposal = d.leave_proposal(&sd, group_id).expect("leave proposal");
        for svc in [&mut a, &mut b, &mut c] {
            assert!(matches!(
                svc.handle_envelope(&proposal, &md.device.public_key()),
                Ok(Handled::ProposalQueued { removes_self: true, .. })
            ));
        }
        // The owner covers the leave with a rotation: no own Remove, the
        // leaver's own proposal does the removal.
        let issuer = RootIdentity::from_secret([1u8; 32]);
        let leaf_d = a
            .members(group_id)
            .expect("roster")
            .into_iter()
            .find(|m| m.user_id == md.user_id)
            .expect("D")
            .leaf_index;
        let out = a
            .kick_and_rotate_covering(&sa, &issuer, group_id, &[leaf_d], [9u8; 32], NOW)
            .expect("A covers the leave");
        let m2 = out.commit_envelope.expect("covering commit");
        for svc in [&mut b, &mut c] {
            let Handled::CommitApplied { epoch, left, .. } = svc
                .handle_envelope(&m2, &ma.device.public_key())
                .expect("applies the covering commit")
            else {
                panic!("expected CommitApplied")
            };
            assert_eq!(epoch, e0 + 2);
            assert_eq!(
                left.iter().map(|m| m.user_id).collect::<Vec<_>>(),
                vec![md.user_id],
                "the add kept E, the leave took D"
            );
        }
        // The leaver applies the covering commit and goes Inactive only then.
        let _ = d
            .handle_envelope(&m2, &ma.device.public_key())
            .expect("D applies the covering commit");
        let row = d.conversation_row(&group_id).expect("row").expect("kept");
        assert_eq!(row.status, MlsConversationStatus::Inactive);
        // The Welcome sealed before all of it still opens — at the add's
        // epoch — and the covering commit brings the invitee along: it
        // commits the leaver's proposal by hash, so E must hold the
        // proposal first, like every retained member.
        let (joined, epoch) = e.join_from_welcome_pack(&pack_e).expect("E opens the Welcome");
        assert_eq!(joined, group_id);
        assert_eq!(epoch, e0 + 1);
        assert!(matches!(
            e.handle_envelope(&proposal, &md.device.public_key()),
            Ok(Handled::ProposalQueued { removes_self: true, .. })
        ));
        let Handled::CommitApplied { epoch, .. } = e
            .handle_envelope(&m2, &ma.device.public_key())
            .expect("E applies the covering commit")
        else {
            panic!("expected CommitApplied")
        };
        assert_eq!(epoch, e0 + 2);
        assert_eq!(a.epoch(group_id).expect("epoch"), e0 + 2);
        assert_eq!(b.epoch(group_id).expect("epoch"), e0 + 2);
        assert_eq!(c.epoch(group_id).expect("epoch"), e0 + 2);
        assert_eq!(a.members(group_id).expect("roster").len(), 4, "A, B, C, E");
        // The invitee speaks on its Welcome ticket inside the DualTrack
        // window the covering rotation opened.
        let ticket = e.current_route_ticket(group_id).expect("ticket from the Welcome");
        e.send_envelope(&se, group_id, b"hello", &ticket, None)
            .expect("E speaks on the group");
    }
}
