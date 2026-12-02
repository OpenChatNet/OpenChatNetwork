//! Unified MLS conversation wrapper (spec §3.1). MLS-pure: bytes in, typed
//! events out; the provider is passed per call so persistence (ocn-client)
//! owns the snapshot lifecycle. Every mutating method notes the snapshot
//! obligation in its doc comment.

use openmls::prelude::*;
use openmls::prelude::tls_codec::{Deserialize as _, Serialize as _};

use crate::mls::provider::MlsProvider;
use crate::mls::signer::OcnSigner;

/// The one ciphersuite OCN groups use (spec §3.1, fixed).
pub const SUITE: Ciphersuite = Ciphersuite::MLS_128_DHKEMX25519_AES128GCM_SHA256_Ed25519;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OcnMember {
    pub user_id: [u8; 32],
    pub device_public_key: [u8; 32],
    pub leaf_index: u32,
}

#[derive(Debug, PartialEq)]
pub enum ConversationError {
    /// Wire bytes failed to decode (attacker-controlled input; never panics).
    Malformed,
    /// OpenMLS rejected the operation (diagnostic string only, no secrets).
    Mls(&'static str),
    /// The group is inactive (e.g. removed by an eviction commit).
    NotActive,
}

impl core::fmt::Display for ConversationError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ConversationError::Malformed => write!(f, "malformed MLS payload"),
            ConversationError::Mls(msg) => write!(f, "MLS rejected: {msg}"),
            ConversationError::NotActive => write!(f, "conversation is not active"),
        }
    }
}

impl std::error::Error for ConversationError {}

/// Wire-byte triple returned by [`MlsConversation::invite_with_key_package`]:
/// (commit broadcast, Welcome, ratchet tree).
pub type InvitePack = (Vec<u8>, Vec<u8>, Vec<u8>);

/// Type returned by `remove_members`: (commit_bytes, ratchet_tree_bytes).
/// A removal commit carries NO Welcome (nothing is added).
pub type RemovalPack = (Vec<u8>, Vec<u8>);

pub struct MlsConversation {
    group: MlsGroup,
}

/// The leaf that `proposal` removes, when it is a Remove proposal signed by
/// the removed leaf itself (a leave, R26).
fn own_removal_leaf(proposal: &QueuedProposal) -> Option<u32> {
    match (proposal.proposal(), proposal.sender()) {
        (Proposal::Remove(remove), Sender::Member(leaf)) if remove.removed() == *leaf => Some(leaf.u32()),
        _ => None,
    }
}

/// The leaves a commit removes on their own signed proposal (R26).
fn self_removed_leaves(queue: &ProposalQueue) -> Vec<u32> {
    queue.into_iter().filter_map(own_removal_leaf).collect()
}

impl MlsConversation {
    /// Path 1 of spec §3.1: create a group with the fixed ciphersuite and
    /// MIXED wire format policy (public external commits stay acceptable).
    pub fn create(
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
        credential: &CredentialWithKey,
        group_id: [u8; 32],
    ) -> Result<Self, ConversationError> {
        MlsGroup::builder()
            .with_group_id(GroupId::from_slice(&group_id))
            .ciphersuite(SUITE)
            .with_wire_format_policy(MIXED_CIPHERTEXT_WIRE_FORMAT_POLICY)
            .build(provider, signer, credential.clone())
            .map(|group| Self { group })
            .map_err(|_| ConversationError::Mls("group creation failed"))
    }

    /// Restart path (spec §2.4): rebuild the conversation from a restored
    /// provider. The caller loaded the latest snapshot bytes into the provider
    /// first.
    pub fn load(
        provider: &MlsProvider,
        group_id: [u8; 32],
    ) -> Result<Self, ConversationError> {
        MlsGroup::load(provider.storage(), &GroupId::from_slice(&group_id))
            .map_err(|_| ConversationError::Mls("group load failed"))?
            .map(|group| Self { group })
            .ok_or(ConversationError::NotActive)
    }

    /// The group id. Foreign ids (Welcome/GroupInfo paths) are
    /// attacker-controlled and may be any length — reject instead of panic
    /// or truncate.
    pub fn group_id(&self) -> Result<[u8; 32], ConversationError> {
        let id = self.group.group_id().to_vec();
        if id.len() != 32 {
            return Err(ConversationError::Malformed);
        }
        let mut out = [0u8; 32];
        out.copy_from_slice(&id);
        Ok(out)
    }

    pub fn epoch(&self) -> u64 {
        self.group.epoch().as_u64()
    }

    pub fn is_active(&self) -> bool {
        self.group.is_active()
    }

    /// Enumerate members, restoring the OCN identity pair from the 64B
    /// credential identity (`user_id ‖ device_public_key`). Leaves with a
    /// foreign credential length are skipped — they cannot occur in an
    /// OCN-only group and skipping is fail-soft.
    pub fn members(&self) -> Result<Vec<OcnMember>, ConversationError> {
        Ok(self
            .group
            .members()
            .filter_map(|member| {
                let identity = member.credential.serialized_content();
                if identity.len() != 64 {
                    return None;
                }
                let (user, device) = identity.split_at(32);
                Some(OcnMember {
                    user_id: user.try_into().expect("32 bytes checked above"),
                    device_public_key: device.try_into().expect("32 bytes checked above"),
                    leaf_index: member.index.u32(),
                })
            })
            .collect())
    }

    /// Encrypt an application payload (PrivateMessage wire bytes).
    /// Advances the sender ratchet — the caller MUST flush a snapshot
    /// afterwards (spec §2.4).
    pub fn encrypt_application(
        &mut self,
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
        payload: &[u8],
    ) -> Result<Vec<u8>, ConversationError> {
        if !self.group.is_active() {
            return Err(ConversationError::NotActive);
        }
        let msg = self
            .group
            .create_message(provider, signer, payload)
            .map_err(|_| ConversationError::Mls("message encryption failed"))?;
        msg.to_bytes()
            .map_err(|_| ConversationError::Mls("message encode failed"))
    }
}


/// One inbound MLS payload, dispatched per spec §3.2.
#[derive(Debug, PartialEq)]
pub enum ConversationEvent {
    /// An application payload was decrypted; sender resolved from the leaf
    /// credential.
    Application { sender: OcnMember, payload: Vec<u8> },
    /// A member-authored proposal was validated and queued; it will be
    /// consumed by the next commit. `removes_self` marks a Remove proposal
    /// on the proposer's own leaf — the MLS way of leaving a group (V1.2
    /// spec §5.5, ruling R26).
    ProposalQueued { proposer: OcnMember, removes_self: bool },
    /// A commit passed full OpenMLS validation and was merged. `author_leaf`
    /// is the leaf that signed it (V1.2 spec §5.1); None for a commit that
    /// OpenMLS attributes to `Sender::NewMemberProposal` (external join,
    /// not on OCN's path this round). `left` lists the leaves this commit
    /// removed on a Remove proposal they signed themselves (R26).
    CommitApplied { epoch: u64, author_leaf: Option<u32>, left: Vec<u32> },
    /// An external-join proposal from a non-member. 4.2 does not act on it:
    /// admission happens only via an admin-authored add commit.
    ExternalJoinProposal,
}

impl MlsConversation {
    /// Decode wire bytes, validate, and apply. Mutating on every Ok outcome —
    /// the caller MUST flush a snapshot afterwards (spec §2.4).
    pub fn process(
        &mut self,
        provider: &MlsProvider,
        mls_payload: &[u8],
    ) -> Result<ConversationEvent, ConversationError> {
        if !self.group.is_active() {
            return Err(ConversationError::NotActive);
        }
        let mut cur = mls_payload;
        let protocol_message = MlsMessageIn::tls_deserialize(&mut cur)
            .map_err(|_| ConversationError::Malformed)?
            .try_into_protocol_message()
            .map_err(|_| ConversationError::Malformed)?;
        let processed = self
            .group
            .process_message(provider, protocol_message)
            .map_err(|_| ConversationError::Mls("message validation failed"))?;
        let sender = processed.sender().clone();
        match processed.into_content() {
            ProcessedMessageContent::ApplicationMessage(app) => {
                let sender = match sender {
                    Sender::Member(idx) => self
                        .member_at(idx.u32())
                        .ok_or(ConversationError::Mls("unknown sender"))?,
                    _ => return Err(ConversationError::Mls("non-member application sender")),
                };
                Ok(ConversationEvent::Application { sender, payload: app.into_bytes() })
            }
            ProcessedMessageContent::ProposalMessage(proposal) => {
                let removes_self = own_removal_leaf(&proposal).is_some();
                let proposer = match sender {
                    Sender::Member(idx) => self
                        .member_at(idx.u32())
                        .ok_or(ConversationError::Mls("unknown proposer"))?,
                    _ => return Err(ConversationError::Mls("non-member proposal sender")),
                };
                self.group
                    .store_pending_proposal(provider.storage(), *proposal)
                    .map_err(|_| ConversationError::Mls("proposal store failed"))?;
                Ok(ConversationEvent::ProposalQueued { proposer, removes_self })
            }
            ProcessedMessageContent::StagedCommitMessage(staged) => {
                // Read the covered proposals before the merge consumes them.
                let left = self_removed_leaves(&staged.staged_proposal_queue);
                self.group
                    .merge_staged_commit(provider, *staged)
                    .map_err(|_| ConversationError::Mls("commit merge failed"))?;
                let author_leaf = match sender {
                    Sender::Member(idx) => Some(idx.u32()),
                    _ => None,
                };
                Ok(ConversationEvent::CommitApplied {
                    epoch: self.group.epoch().as_u64(),
                    author_leaf,
                    left,
                })
            }
            ProcessedMessageContent::ExternalJoinProposalMessage(_) => {
                Ok(ConversationEvent::ExternalJoinProposal)
            }
            // Our own messages fanned back to us; OCN routing never loops a
            // sender's own envelope back, so this is unreachable in practice
            // and treated as a rejection rather than state change.
            ProcessedMessageContent::OwnPrivateMessage
            | ProcessedMessageContent::OwnPendingCommit => {
                Err(ConversationError::Mls("own message fanned back"))
            }
        }
    }

    fn member_at(&self, leaf_index: u32) -> Option<OcnMember> {
        self.members().ok()?.into_iter().find(|m| m.leaf_index == leaf_index)
    }

    /// This device's leaf index in the tree (V1.2 spec §5.5).
    pub fn own_leaf_index(&self) -> u32 {
        self.group.own_leaf_index().u32()
    }
}


impl MlsConversation {
    /// Inviter-side half of the Welcome path (spec §3.1 path 2 prep): add the
    /// member, merge the add-commit, and return everything the Welcome pack
    /// needs — (commit broadcast bytes, Welcome bytes, ratchet-tree bytes).
    /// The tree travels with the pack because `add_members`' Welcome does not
    /// embed it (`StagedWelcome::new_from_welcome(.., None)` fails with
    /// `MissingRatchetTree`).
    pub fn invite_with_key_package(
        &mut self,
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
        key_package: KeyPackage,
    ) -> Result<InvitePack, ConversationError> {
        self.add_members(provider, signer, &[key_package])
    }

    /// Add one or more members in a single commit (spec §4.2 re-proposal
    /// needs this: one commit for all pending members, one epoch advance).
    /// Returns the same wire triple as `invite_with_key_package`:
    /// (commit broadcast bytes, Welcome bytes, ratchet-tree bytes) — the
    /// single Welcome carries secrets for every added member.
    pub fn add_members(
        &mut self,
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
        key_packages: &[KeyPackage],
    ) -> Result<InvitePack, ConversationError> {
        if !self.group.is_active() {
            return Err(ConversationError::NotActive);
        }
        let (commit, welcome, _group_info) = self
            .group
            .add_members(provider, signer, key_packages)
            .map_err(|_| ConversationError::Mls("add members failed"))?;
        self.group
            .merge_pending_commit(provider)
            .map_err(|_| ConversationError::Mls("add commit merge failed"))?;
        let commit_bytes = commit
            .to_bytes()
            .map_err(|_| ConversationError::Mls("commit encode failed"))?;
        let welcome_bytes = welcome
            .to_bytes()
            .map_err(|_| ConversationError::Mls("welcome encode failed"))?;
        let tree_bytes = self
            .group
            .export_ratchet_tree()
            .tls_serialize_detached()
            .map_err(|_| ConversationError::Mls("ratchet tree encode failed"))?;
        Ok((commit_bytes, welcome_bytes, tree_bytes))
    }

    /// Remove members by leaf index (spec §5.1 step 2). Advances one epoch;
    /// the removed member processes this commit into `MlsGroupState::Inactive`
    /// (OpenMLS native; later victim APIs return `UseAfterEviction`).
    /// Returns (commit_bytes, ratchet_tree_bytes) — a removal commit carries
    /// NO Welcome (nothing is added).
    pub fn remove_members(
        &mut self,
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
        victims: &[LeafNodeIndex],
    ) -> Result<RemovalPack, ConversationError> {
        if !self.group.is_active() {
            return Err(ConversationError::NotActive);
        }
        if victims.is_empty() {
            return Err(ConversationError::Mls("empty removal"));
        }
        let (commit, _welcome, _group_info) = self
            .group
            .remove_members(provider, signer, victims)
            .map_err(|_| ConversationError::Mls("remove members failed"))?;
        self.group
            .merge_pending_commit(provider)
            .map_err(|_| ConversationError::Mls("removal commit merge failed"))?;
        let commit_bytes = commit
            .to_bytes()
            .map_err(|_| ConversationError::Mls("commit encode failed"))?;
        let tree_bytes = self
            .group
            .export_ratchet_tree()
            .tls_serialize_detached()
            .map_err(|_| ConversationError::Mls("ratchet tree encode failed"))?;
        Ok((commit_bytes, tree_bytes))
    }

    /// Rotate this device's leaf key material in a one-member commit (spec
    /// §5.1 re-proposal arm). Returns commit_bytes.
    pub fn self_update_commit(
        &mut self,
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
    ) -> Result<Vec<u8>, ConversationError> {
        if !self.group.is_active() {
            return Err(ConversationError::NotActive);
        }
        let bundle = self
            .group
            .self_update(provider, signer, LeafNodeParameters::default())
            .map_err(|_| ConversationError::Mls("self update failed"))?;
        self.group
            .merge_pending_commit(provider)
            .map_err(|_| ConversationError::Mls("self update merge failed"))?;
        let (commit, _welcome, _group_info) = bundle.into_contents();
        commit
            .to_bytes()
            .map_err(|_| ConversationError::Mls("commit encode failed"))
    }

    /// Ask the group to remove this device (V1.2 spec §5.5, ruling R26): a
    /// Remove proposal on our own leaf, to be covered by a commit from
    /// another member — OpenMLS 0.9.2 refuses a commit that removes its
    /// author (`CreateCommitError::CannotRemoveSelf`). Returns the proposal
    /// TLS bytes; the group stays active here until the covering commit
    /// lands. The caller MUST flush a snapshot afterwards (the proposal is
    /// queued in the provider storage).
    pub fn leave_proposal(
        &mut self,
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
    ) -> Result<Vec<u8>, ConversationError> {
        if !self.group.is_active() {
            return Err(ConversationError::NotActive);
        }
        self.group
            .leave_group(provider, signer)
            .map_err(|_| ConversationError::Mls("leave proposal failed"))?
            .to_bytes()
            .map_err(|_| ConversationError::Mls("leave proposal encode failed"))
    }

    /// Cover queued leave proposals with a commit (R26). Every leaf in
    /// `leaves` must have a Remove proposal signed by itself in the proposal
    /// store — checked before anything is built — and no own proposal is
    /// added: a later Remove would outrank the leaver's own and the commit
    /// would read as a kick. Returns (commit_bytes, ratchet_tree_bytes) like
    /// `remove_members`; the caller MUST flush afterwards.
    pub fn commit_pending_removals(
        &mut self,
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
        leaves: &[LeafNodeIndex],
    ) -> Result<RemovalPack, ConversationError> {
        if !self.group.is_active() {
            return Err(ConversationError::NotActive);
        }
        if leaves.is_empty() {
            return Err(ConversationError::Mls("empty removal"));
        }
        let queued: Vec<u32> = self.group.pending_proposals().filter_map(own_removal_leaf).collect();
        if !leaves.iter().all(|leaf| queued.contains(&leaf.u32())) {
            return Err(ConversationError::Mls("leave proposal not queued"));
        }
        let bundle = self
            .group
            .commit_builder()
            .load_psks(provider.storage())
            .map_err(|_| ConversationError::Mls("removal commit failed"))?
            .build(provider.rand(), provider.crypto(), signer, |_| true)
            .map_err(|_| ConversationError::Mls("removal commit failed"))?
            .stage_commit(provider)
            .map_err(|_| ConversationError::Mls("removal commit failed"))?;
        self.group
            .merge_pending_commit(provider)
            .map_err(|_| ConversationError::Mls("removal commit merge failed"))?;
        let (commit, _welcome, _group_info) = bundle.into_contents();
        let commit_bytes = commit
            .to_bytes()
            .map_err(|_| ConversationError::Mls("commit encode failed"))?;
        let tree_bytes = self
            .group
            .export_ratchet_tree()
            .tls_serialize_detached()
            .map_err(|_| ConversationError::Mls("ratchet tree encode failed"))?;
        Ok((commit_bytes, tree_bytes))
    }

    /// Read-only pre-flight for `commit_pending_removals` (R26): every leaf
    /// in `leaves` already has a Remove proposal signed by itself queued in
    /// the proposal store. Lets a caller reject a covering kick BEFORE any
    /// state changes instead of after.
    pub fn owns_leave_proposals(&self, leaves: &[LeafNodeIndex]) -> bool {
        let queued: Vec<u32> = self
            .group
            .pending_proposals()
            .filter_map(own_removal_leaf)
            .collect();
        !leaves.is_empty() && leaves.iter().all(|leaf| queued.contains(&leaf.u32()))
    }

    /// Read-only epoch authenticator (spec §4.4): members that applied the
    /// same commits share it byte-for-byte — the cheap cryptographic
    /// state-equality check.
    pub fn epoch_authenticator(&self) -> Result<Vec<u8>, ConversationError> {
        Ok(self.group.epoch_authenticator().as_slice().to_vec())
    }

    /// KeyPackages among `key_packages` whose 64B credential identity is NOT
    /// already in the tree. Re-proposal (spec §4.2) must only re-add members
    /// the rollback actually removed — re-adding a present member is an
    /// OpenMLS error, so the service filters before proposing.
    pub fn filter_absent_key_packages(&self, key_packages: &[KeyPackage]) -> Vec<KeyPackage> {
        let present: Vec<Vec<u8>> = self
            .group
            .members()
            .map(|m| m.credential.serialized_content().to_vec())
            .collect();
        key_packages
            .iter()
            .filter(|kp| {
                let identity = kp.leaf_node().credential().serialized_content();
                identity.len() == 64 && !present.iter().any(|p| p.as_slice() == identity)
            })
            .cloned()
            .collect()
    }

    /// Path 2 of spec §3.1: consume Welcome wire bytes plus the ratchet-tree
    /// bytes carried alongside. The provider must be the one restored from
    /// `mls_key_packages` (spec §2.6) — it holds the invitee's KeyPackage
    /// private material.
    pub fn join_from_welcome(
        provider: &MlsProvider,
        welcome_bytes: &[u8],
        ratchet_tree_bytes: &[u8],
    ) -> Result<Self, ConversationError> {
        let mut cur = welcome_bytes;
        let welcome = match MlsMessageIn::tls_deserialize(&mut cur)
            .map_err(|_| ConversationError::Malformed)?
            .extract()
        {
            MlsMessageBodyIn::Welcome(w) => w,
            _ => return Err(ConversationError::Malformed),
        };
        let tree = RatchetTreeIn::tls_deserialize(&mut &ratchet_tree_bytes[..])
            .map_err(|_| ConversationError::Malformed)?;
        StagedWelcome::new_from_welcome(
            provider,
            &MlsGroupJoinConfig::builder()
                .wire_format_policy(MIXED_CIPHERTEXT_WIRE_FORMAT_POLICY)
                .build(),
            welcome,
            Some(tree),
        )
        .map_err(|_| ConversationError::Mls("welcome staging failed"))?
        .into_group(provider)
        .map(|group| Self { group })
        .map_err(|_| ConversationError::Mls("welcome join failed"))
    }

    /// Path 3 of spec §3.1: external join from exported GroupInfo bytes.
    /// Returns the conversation and the commit wire bytes to broadcast as a
    /// MESSAGE_TYPE_MLS_EXTERNAL_JOIN envelope. GroupInfo signature
    /// verification happens inside OpenMLS (`PublicGroup::from_ratchet_tree`
    /// verifies against the signer leaf's key from the tree), and finalize
    /// merges internally, so the returned conversation is already active at
    /// the new epoch.
    pub fn join_external(
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
        credential: &CredentialWithKey,
        group_info_bytes: &[u8],
    ) -> Result<(Self, Vec<u8>), ConversationError> {
        let mut cur = group_info_bytes;
        let vgi = match MlsMessageIn::tls_deserialize(&mut cur)
            .map_err(|_| ConversationError::Malformed)?
            .extract()
        {
            MlsMessageBodyIn::GroupInfo(vgi) => vgi,
            _ => return Err(ConversationError::Malformed),
        };
        let (group, bundle) = MlsGroup::external_commit_builder()
            .build_group(provider, vgi, credential.clone())
            .map_err(|_| ConversationError::Mls("group info rejected"))?
            .load_psks(provider.storage())
            .map_err(|_| ConversationError::Mls("psk load failed"))?
            .build(provider.rand(), provider.crypto(), signer, |_| true)
            .map_err(|_| ConversationError::Mls("external commit build failed"))?
            .finalize(provider)
            .map_err(|_| ConversationError::Mls("external commit finalize failed"))?;
        let commit = bundle
            .commit()
            .to_bytes()
            .map_err(|_| ConversationError::Mls("commit encode failed"))?;
        Ok((Self { group }, commit))
    }

    /// Invite pack ingredient (spec §3.3): GroupInfo bytes with the ratchet
    /// tree extension included.
    pub fn export_group_info_bytes(
        &self,
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
    ) -> Result<Vec<u8>, ConversationError> {
        self.group
            .export_group_info(provider.crypto(), signer, true)
            .map_err(|_| ConversationError::Mls("group info export failed"))?
            .to_bytes()
            .map_err(|_| ConversationError::Mls("group info encode failed"))
    }
}

#[cfg(all(test, feature = "mls"))]
mod tests {
    use super::*;
    use crate::identity::{DeviceIdentity, RootIdentity};

    fn fixture(
        user: u8,
        device: u8,
    ) -> (
        MlsProvider,
        OcnSigner<'static>,
        CredentialWithKey,
        &'static DeviceIdentity,
    ) {
        let provider = MlsProvider::new();
        let device: &'static DeviceIdentity =
            Box::leak(Box::new(DeviceIdentity::from_secret([device; 32])));
        let signer = OcnSigner::new(device);
        let user_id = RootIdentity::from_secret([user; 32]).user_id();
        let credential = OcnSigner::credential(&user_id, device);
        (provider, signer, credential, device)
    }

    #[test]
    fn create_uses_fixed_suite_and_mixed_policy() {
        let (provider, signer, credential, _device) = fixture(1, 1);
        let conv = MlsConversation::create(&provider, &signer, &credential, [7u8; 32]).expect("create");
        assert_eq!(conv.group_id().expect("group id"), [7u8; 32]);
        assert_eq!(conv.epoch(), 0);
        assert!(conv.is_active());
        let group = MlsGroup::load(provider.storage(), &GroupId::from_slice(&[7u8; 32]))
            .expect("load")
            .expect("group");
        assert_eq!(group.ciphersuite(), SUITE);
        assert_eq!(
            group.configuration().wire_format_policy(),
            MIXED_CIPHERTEXT_WIRE_FORMAT_POLICY
        );
    }

    #[test]
    fn members_restores_ocn_identity_from_credential() {
        let (provider, signer, credential, device) = fixture(1, 1);
        let conv = MlsConversation::create(&provider, &signer, &credential, [7u8; 32]).expect("create");
        let members = conv.members().expect("members");
        assert_eq!(members.len(), 1);
        let user_id = RootIdentity::from_secret([1u8; 32]).user_id();
        assert_eq!(members[0].user_id, user_id);
        assert_eq!(members[0].device_public_key, device.public_key());
        assert_eq!(members[0].leaf_index, 0);
    }

    #[test]
    fn encrypt_application_produces_private_message_and_advances_ratchet() {
        let (provider, signer, credential, _device) = fixture(1, 1);
        let mut conv = MlsConversation::create(&provider, &signer, &credential, [7u8; 32]).expect("create");
        let first = conv.encrypt_application(&provider, &signer, b"hello").expect("encrypt");
        let second = conv.encrypt_application(&provider, &signer, b"world").expect("encrypt");
        assert_ne!(first, second, "ratchet must advance between messages");
        let mut cur = first.as_slice();
        let msg_in = MlsMessageIn::tls_deserialize(&mut cur).expect("parses");
        assert!(matches!(msg_in.wire_format(), WireFormat::PrivateMessage));
    }

    // ---- Task 3: process dispatch ----

    /// Builds a 2-party group sharing group id [7u8;32]. Uses in-module field
    /// access for the invite/join mechanics (public wrappers arrive in Task 4).
    fn two_party_fixture() -> (
        MlsProvider,
        OcnSigner<'static>,
        MlsConversation,
        MlsProvider,
        OcnSigner<'static>,
        MlsConversation,
    ) {
        let (pa, sa, ca, _da) = fixture(1, 1);
        let (pb, sb, cb, _db) = fixture(2, 2);
        let mut conv_a = MlsConversation::create(&pa, &sa, &ca, [7u8; 32]).expect("create");
        let kp = KeyPackage::builder().build(SUITE, &pb, &sb, cb.clone()).expect("kp");
        let (_commit, welcome, _gi) = conv_a
            .group
            .add_members(&pa, &sa, &[kp.key_package().clone()])
            .expect("add member");
        conv_a.group.merge_pending_commit(&pa).expect("merge add commit");
        let tree = conv_a.group.export_ratchet_tree();
        let welcome_bytes = welcome.to_bytes().expect("welcome bytes");
        let mut cur = welcome_bytes.as_slice();
        let welcome = match MlsMessageIn::tls_deserialize(&mut cur).expect("welcome parses").extract() {
            MlsMessageBodyIn::Welcome(w) => w,
            other => panic!("expected welcome, got {other:?}"),
        };
        let group_b = StagedWelcome::new_from_welcome(
            &pb,
            &MlsGroupJoinConfig::builder()
                .wire_format_policy(MIXED_CIPHERTEXT_WIRE_FORMAT_POLICY)
                .build(),
            welcome,
            Some(tree.into()),
        )
        .expect("stage welcome")
        .into_group(&pb)
        .expect("join");
        (pa, sa, conv_a, pb, sb, MlsConversation { group: group_b })
    }

    /// §4.4 convergence: members that applied the same commits share the
    /// epoch authenticator byte-for-byte.
    #[test]
    fn epoch_authenticator_matches_across_members() {
        let (_pa, _sa, conv_a, _pb, _sb, conv_b) = two_party_fixture();
        let ea = conv_a.epoch_authenticator().expect("authenticator a");
        let eb = conv_b.epoch_authenticator().expect("authenticator b");
        assert_eq!(ea.len(), 32);
        assert_eq!(ea, eb, "same-group members share the authenticator");
    }

    /// Re-proposal filtering: present members' packages are dropped, absent
    /// members' packages are kept (spec §4.2 — rollback re-adds only what
    /// the overwrite removed).
    #[test]
    fn filter_keeps_only_absent_members_packages() {
        let (_pa, _sa, conv_a, pb, sb, _conv_b) = two_party_fixture();
        let (p1, s1, c1, _d1) = fixture(5, 5);
        let kp_new = KeyPackage::builder()
            .build(SUITE, &p1, &s1, c1.clone())
            .expect("kp new")
            .into_key_package();
        // Reconstruct B's credential (deterministic from secrets) — same
        // identity bytes as the member already in the tree.
        let device_b: &'static DeviceIdentity =
            Box::leak(Box::new(DeviceIdentity::from_secret([2u8; 32])));
        let user_b = RootIdentity::from_secret([2u8; 32]).user_id();
        let cred_b = OcnSigner::credential(&user_b, device_b);
        let kp_present = KeyPackage::builder()
            .build(SUITE, &pb, &sb, cred_b.clone())
            .expect("kp present")
            .into_key_package();
        let kept = conv_a.filter_absent_key_packages(&[kp_present.clone(), kp_new.clone()]);
        assert_eq!(kept.len(), 1, "only the absent member's package survives");
        assert_eq!(
            kept[0].leaf_node().credential().serialized_content(),
            kp_new.leaf_node().credential().serialized_content()
        );
    }

    /// Re-proposal (spec §4.2) adds several pending members with ONE commit.
    #[test]
    fn multi_member_add_advances_one_epoch_with_all_members() {
        let (pa, sa, mut conv_a, _pb, _sb, _conv_b) = two_party_fixture();
        let (p1, s1, c1, _d1) = fixture(5, 5);
        let (p2, s2, c2, _d2) = fixture(6, 6);
        let kp1 = KeyPackage::builder()
            .build(SUITE, &p1, &s1, c1.clone())
            .expect("kp1")
            .into_key_package();
        let kp2 = KeyPackage::builder()
            .build(SUITE, &p2, &s2, c2.clone())
            .expect("kp2")
            .into_key_package();
        let before = conv_a.epoch();
        let (commit, _welcome, _tree) = conv_a
            .add_members(&pa, &sa, &[kp1, kp2])
            .expect("multi add");
        assert_eq!(conv_a.epoch(), before + 1, "one commit, one epoch advance");
        assert_eq!(conv_a.members().expect("members").len(), 4);
        let _ = commit;
    }

    #[test]
    fn application_payload_dispatches_with_sender_identity() {
        let (pa, sa, mut conv_a, pb, _sb, mut conv_b) = two_party_fixture();
        let bytes = conv_a.encrypt_application(&pa, &sa, b"ping").expect("encrypt");
        match conv_b.process(&pb, &bytes).expect("B processes") {
            ConversationEvent::Application { sender, payload } => {
                assert_eq!(payload, b"ping");
                assert_eq!(sender.user_id, RootIdentity::from_secret([1u8; 32]).user_id());
            }
            other => panic!("expected application, got {other:?}"),
        }
        // Processing the same bytes again must fail: the ratchet generation
        // was consumed by the first decryption.
        assert!(
            matches!(
                conv_b.process(&pb, &bytes),
                Err(ConversationError::Mls(_))
            ),
            "replayed ciphertext must be rejected"
        );
    }

    #[test]
    fn commit_payload_merges_and_advances_epoch() {
        let (pa, sa, mut conv_a, pb, _sb, mut conv_b) = two_party_fixture();
        // A authors a self-update commit: stage to get the wire bytes, then
        // merge on the sender side.
        let bundle = conv_a
            .group
            .self_update(&pa, &sa, LeafNodeParameters::default())
            .expect("self update stages");
        let commit_bytes = bundle.commit().to_bytes().expect("commit bytes");
        conv_a.group.merge_pending_commit(&pa).expect("A merges own commit");
        assert_eq!(conv_a.epoch(), 2, "add commit (1) then self-update (2)");
        match conv_b.process(&pb, &commit_bytes).expect("B applies commit") {
            ConversationEvent::CommitApplied { epoch, author_leaf: Some(_), .. } => assert_eq!(epoch, 2),
            other => panic!("expected commit, got {other:?}"),
        }
        assert_eq!(conv_b.epoch(), 2);
    }

    /// V1.2 spec §5.1: the commit event names the authoring leaf so the
    /// chat layer can tell "left" from "removed" and write a system row.
    #[test]
    fn commit_event_names_the_authoring_leaf() {
        let (pa, sa, mut conv_a, pb, _sb, mut conv_b) = two_party_fixture();
        let commit = conv_a.self_update_commit(&pa, &sa).expect("self update");
        let author_leaf = conv_a.own_leaf_index();
        assert_eq!(author_leaf, 0, "A created the group: leaf 0");
        match conv_b.process(&pb, &commit).expect("B applies commit") {
            ConversationEvent::CommitApplied { epoch, author_leaf: Some(leaf), .. } => {
                assert_eq!(epoch, 2, "create (0), add B (1), this self-update (2)");
                assert_eq!(leaf, author_leaf, "the author is A's own leaf");
            }
            other => panic!("expected commit with an author, got {other:?}"),
        }
    }

    /// V1.2 spec §5.5 / R26: leaving is a signed Remove proposal on the
    /// leaver's own leaf; the recipient queues it, and the commit that
    /// covers it reports the leaf in `left` — the evidence the chat layer
    /// uses to tell "left" from "removed".
    #[test]
    fn a_leave_proposal_is_queued_and_its_removal_reads_as_left() {
        let (pa, sa, mut conv_a, pb, sb, mut conv_b) = two_party_fixture();
        assert!(
            conv_b.commit_pending_removals(&pb, &sb, &[LeafNodeIndex::new(0)]).is_err(),
            "nothing queued to cover"
        );
        let proposal = conv_a.leave_proposal(&pa, &sa).expect("leave proposal");
        assert!(conv_a.is_active(), "still a member until the group commits");
        assert!(matches!(
            conv_b.process(&pb, &proposal).expect("B queues the proposal"),
            ConversationEvent::ProposalQueued { removes_self: true, .. }
        ));
        let (commit, _tree) =
            conv_b.commit_pending_removals(&pb, &sb, &[LeafNodeIndex::new(0)]).expect("B covers the leave");
        match conv_a.process(&pa, &commit).expect("A applies the covering commit") {
            ConversationEvent::CommitApplied { epoch: 2, author_leaf: Some(1), left } => {
                assert_eq!(left, vec![0], "leaf 0 left by its own proposal");
            }
            other => panic!("unexpected event: {other:?}"),
        }
        assert!(!conv_a.is_active());
    }

    /// Review Focus #1: attacker-controlled bytes must Err, never panic.
    #[test]
    fn garbage_payloads_error_not_panic() {
        let (pa, sa, mut conv_a, pb, _sb, mut conv_b) = two_party_fixture();
        assert_eq!(conv_b.process(&pb, &[]), Err(ConversationError::Malformed));
        let mut truncated = conv_a.encrypt_application(&pa, &sa, b"x").expect("encrypt");
        truncated.truncate(truncated.len() / 2);
        assert!(matches!(
            conv_b.process(&pb, &truncated),
            Err(ConversationError::Malformed | ConversationError::Mls(_))
        ));
        let mut flipped = conv_a.encrypt_application(&pa, &sa, b"x").expect("encrypt");
        let last = flipped.len() - 1;
        flipped[last] ^= 0xff;
        assert!(
            conv_b.process(&pb, &flipped).is_err(),
            "bit-flipped ciphertext must not decrypt"
        );
        // The conversation must still work after all that garbage.
        let good = conv_a.encrypt_application(&pa, &sa, b"still alive").expect("encrypt");
        assert!(matches!(
            conv_b.process(&pb, &good),
            Ok(ConversationEvent::Application { .. })
        ));
    }

    // ---- Task 4: join paths ----

    #[test]
    fn welcome_join_produces_synced_conversation() {
        let (pa, sa, ca, _da) = fixture(1, 1);
        let (pb, sb, cb, _db) = fixture(2, 2);
        let mut conv_a = MlsConversation::create(&pa, &sa, &ca, [7u8; 32]).expect("create");
        let kp = KeyPackage::builder().build(SUITE, &pb, &sb, cb.clone()).expect("kp");
        let (commit_bytes, welcome_bytes, tree_bytes) = conv_a
            .invite_with_key_package(&pa, &sa, kp.key_package().clone())
            .expect("invite");
        let mut conv_b = MlsConversation::join_from_welcome(&pb, &welcome_bytes, &tree_bytes)
            .expect("B joins");
        assert_eq!(conv_a.epoch(), 1);
        assert_eq!(conv_b.epoch(), conv_a.epoch());
        assert_eq!(conv_b.members().expect("members").len(), 2);
        assert_eq!(conv_b.group_id().expect("group id"), [7u8; 32]);
        let msg = conv_a.encrypt_application(&pa, &sa, b"hi b").expect("encrypt");
        assert!(matches!(
            conv_b.process(&pb, &msg),
            Ok(ConversationEvent::Application { .. })
        ));
        let _ = commit_bytes;
    }

    #[test]
    fn external_join_produces_broadcast_commit_and_members_converge() {
        let (pa, sa, mut conv_a, pb, _sb, mut conv_b) = two_party_fixture();
        let (pc, sc, cc, _dc) = fixture(3, 3);
        let gi_bytes = conv_a.export_group_info_bytes(&pa, &sa).expect("export");
        let (mut conv_c, commit_bytes) = MlsConversation::join_external(&pc, &sc, &cc, &gi_bytes)
            .expect("C external join");
        assert_eq!(conv_c.epoch(), conv_a.epoch() + 1, "finalize merges internally");
        assert_eq!(conv_c.group_id().expect("group id"), [7u8; 32]);
        for (conv, p) in [(&mut conv_a, &pa), (&mut conv_b, &pb)] {
            match conv.process(p, &commit_bytes).expect("member applies external commit") {
                ConversationEvent::CommitApplied { epoch, .. } => assert_eq!(epoch, conv_c.epoch()),
                other => panic!("expected commit, got {other:?}"),
            }
        }
        assert_eq!(conv_a.epoch(), conv_b.epoch());
        assert_eq!(conv_a.members().expect("members").len(), 3);
        let msg = conv_a.encrypt_application(&pa, &sa, b"welcome c").expect("encrypt");
        assert!(matches!(
            conv_c.process(&pc, &msg),
            Ok(ConversationEvent::Application { .. })
        ));
        assert!(matches!(
            conv_b.process(&pb, &msg),
            Ok(ConversationEvent::Application { .. })
        ));
    }

    /// Review Focus #2 (core layer): a tampered GroupInfo must be rejected by
    /// OpenMLS signature verification inside join_external.
    #[test]
    fn forged_group_info_is_rejected() {
        let (pa, sa, conv_a, _pb, _sb, _conv_b) = two_party_fixture();
        let (pc, sc, cc, _dc) = fixture(3, 3);
        let mut gi = conv_a.export_group_info_bytes(&pa, &sa).expect("export");
        let last = gi.len() - 1;
        gi[last] ^= 0x01;
        assert!(
            matches!(
                MlsConversation::join_external(&pc, &sc, &cc, &gi),
                Err(ConversationError::Malformed | ConversationError::Mls(_))
            ),
            "tampered GroupInfo must not produce a group"
        );
    }

    /// Review Focus #1 (join paths): a foreign group id of any length must be
    /// rejected, never panic or truncate — attacker-crafted Welcomes reach
    /// this path with arbitrary ids (openmls GroupId is variable-length).
    #[test]
    fn foreign_group_id_is_rejected_not_panics() {
        let (pa, sa, ca, _da) = fixture(1, 1);
        let (pb, sb, cb, _db) = fixture(2, 2);
        // An attacker-controlled group with a 16-byte id (the openmls
        // GroupId::random length class), built straight on openmls.
        let mut group = MlsGroup::builder()
            .with_group_id(GroupId::from_slice(&[9u8; 16]))
            .with_wire_format_policy(MIXED_CIPHERTEXT_WIRE_FORMAT_POLICY)
            .build(&pa, &sa, ca.clone())
            .expect("attacker group");
        let bundle = KeyPackage::builder()
            .build(SUITE, &pb, &sb, cb.clone())
            .expect("victim key package");
        let (_commit, welcome, _) = group
            .add_members(&pa, &sa, &[bundle.key_package().clone()])
            .expect("add victim");
        group.merge_pending_commit(&pa).expect("merge");
        let welcome_bytes = welcome.to_bytes().expect("welcome bytes");
        let tree_bytes = group
            .export_ratchet_tree()
            .tls_serialize_detached()
            .expect("tree bytes");
        let conv_b = MlsConversation::join_from_welcome(&pb, &welcome_bytes, &tree_bytes)
            .expect("openmls accepts the welcome");
        assert!(
            matches!(conv_b.group_id(), Err(ConversationError::Malformed)),
            "short foreign group id must Err, not panic or truncate"
        );
    }

    // ---- Task 4.4: removal + self-update commits ----

    /// Spec §5.1: removal advances one epoch and cryptographically blinds
    /// the victim (its later operations fail with UseAfterEviction).
    #[test]
    fn remove_member_advances_epoch_and_blinds_victim() {
        let (pa, sa, mut conv_a, pb, sb, mut conv_b) = two_party_fixture();
        let before = conv_a.epoch();
        let victims = [LeafNodeIndex::new(1)]; // B is the second leaf
        let (commit, _tree) = conv_a.remove_members(&pa, &sa, &victims).expect("remove");
        assert_eq!(conv_a.epoch(), before + 1);
        assert_eq!(conv_a.members().expect("members").len(), 1);
        // Victim processes the removal commit, then is blinded.
        let event = conv_b.process(&pb, &commit).expect("victim merges own removal");
        assert!(matches!(event, ConversationEvent::CommitApplied { .. }));
        let err = conv_b
            .self_update_commit(&pb, &sb)
            .expect_err("victim must be Inactive");
        // The merged own-removal makes the group Inactive; the is_active()
        // guard rejects (NotActive) — OpenMLS UseAfterEviction equivalent.
        assert!(matches!(
            err,
            ConversationError::Mls(_) | ConversationError::NotActive
        ));
        let _ = LeafNodeIndex::new(0);
    }

    /// Re-proposal arm §4.2/§5.1: a self-update commit at the current epoch.
    #[test]
    fn self_update_commit_advances_epoch_without_welcome() {
        let (pa, sa, mut conv_a, _pb, _sb, _conv_b) = two_party_fixture();
        let before = conv_a.epoch();
        let commit = conv_a.self_update_commit(&pa, &sa).expect("self update");
        assert_eq!(conv_a.epoch(), before + 1);
        assert!(!commit.is_empty());
    }

    /// Empty victim list fails in our error type before OpenMLS sees it.
    #[test]
    fn remove_members_rejects_empty_slice() {
        let (pa, sa, mut conv_a, _pb, _sb, _conv_b) = two_party_fixture();
        let err = conv_a
            .remove_members(&pa, &sa, &[])
            .expect_err("empty removal");
        assert!(matches!(err, ConversationError::Mls(m) if m.contains("empty removal")));
    }
}
