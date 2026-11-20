//! Unified MLS conversation wrapper (spec §3.1). MLS-pure: bytes in, typed
//! events out; the provider is passed per call so persistence (ocn-client)
//! owns the snapshot lifecycle. Every mutating method notes the snapshot
//! obligation in its doc comment.

use openmls::prelude::*;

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

pub struct MlsConversation {
    group: MlsGroup,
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

    pub fn group_id(&self) -> [u8; 32] {
        let id = self.group.group_id().to_vec();
        let mut out = [0u8; 32];
        out.copy_from_slice(&id[..32]); // group ids are always created as 32B
        out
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

#[cfg(all(test, feature = "mls"))]
mod tests {
    use super::*;
    use crate::identity::{DeviceIdentity, RootIdentity};
    use openmls::prelude::tls_codec::Deserialize as _;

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
        assert_eq!(conv.group_id(), [7u8; 32]);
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
}
