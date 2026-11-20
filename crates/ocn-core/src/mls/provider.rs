//! OCN MLS provider: rust crypto + a per-conversation in-memory store.
//!
//! `OpenMlsRustCrypto` hard-codes its own `MemoryStorage` key store and a
//! private `crypto` field (rust_crypto-0.6.0 lib.rs:20-23), so it cannot be
//! reused wholesale or injected into. This provider composes the parts
//! instead: crypto/rand come from a conversation-owned `RustCrypto`,
//! storage is the conversation-owned `MemoryStorage` that `snapshot`
//! (spec §2.3) serializes into SQLite.

use openmls_rust_crypto::{MemoryStorage, RustCrypto};
use openmls_traits::OpenMlsProvider;

pub struct MlsProvider {
    crypto: RustCrypto,
    storage: MemoryStorage,
}

impl MlsProvider {
    pub fn new() -> Self {
        Self::from_storage(MemoryStorage::default())
    }

    /// The backing memory storage, for snapshot serialization (spec §2.4).
    pub fn storage(&self) -> &MemoryStorage {
        &self.storage
    }

    /// Wrap a storage restored from snapshot bytes (spec §2.3 / §2.5).
    /// Task 4.2 uses this for KeyPackage-handover joins and task 4.3 for
    /// rollback-to-E rebuilds, so neither has to modify provider.rs later.
    pub fn from_storage(storage: MemoryStorage) -> Self {
        Self {
            crypto: RustCrypto::default(),
            storage,
        }
    }
}

impl Default for MlsProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenMlsProvider for MlsProvider {
    type CryptoProvider = RustCrypto;
    type RandProvider = RustCrypto;
    type StorageProvider = MemoryStorage;

    fn storage(&self) -> &Self::StorageProvider {
        &self.storage
    }

    fn crypto(&self) -> &Self::CryptoProvider {
        &self.crypto
    }

    fn rand(&self) -> &Self::RandProvider {
        &self.crypto
    }
}

#[cfg(all(test, feature = "mls"))]
mod tests {
    use super::*;
    use crate::identity::{DeviceIdentity, RootIdentity};
    use crate::mls::signer::OcnSigner;
    use openmls::prelude::*;

    fn probe_fixture() -> (MlsProvider, OcnSigner<'static>, CredentialWithKey) {
        let provider = MlsProvider::new();
        // Leak the device identity so the signer can hold a 'static borrow.
        let device: &'static DeviceIdentity =
            Box::leak(Box::new(DeviceIdentity::from_secret([2u8; 32])));
        let signer = OcnSigner::new(device);
        let user_id = RootIdentity::from_secret([1u8; 32]).user_id();
        let credential = OcnSigner::credential(&user_id, device);
        (provider, signer, credential)
    }

    fn new_group(
        provider: &MlsProvider,
        signer: &OcnSigner<'_>,
        credential: &CredentialWithKey,
    ) -> MlsGroup {
        MlsGroup::builder()
            .with_group_id(GroupId::from_slice(&[7u8; 32]))
            .with_wire_format_policy(MIXED_CIPHERTEXT_WIRE_FORMAT_POLICY)
            .build(provider, signer, credential.clone())
            .expect("group creation with default ciphersuite must succeed")
    }

    /// Spec §8 P6: OpenMLS must not require a stored SignatureKeyPair.
    /// We never call `SignatureKeyPair::store`; after creating a group,
    /// sending a message, and rebuilding the group purely from storage via
    /// `MlsGroup::load`, message creation must still work (fresh ratchet
    /// generation), and the loaded group must match the original epoch.
    #[test]
    fn signer_is_not_persisted_and_storage_rebuild_works() {
        let (provider, signer, credential) = probe_fixture();
        let mut group = new_group(&provider, &signer, &credential);
        assert_eq!(group.epoch().as_u64(), 0);

        let first = group
            .create_message(&provider, &signer, b"hello")
            .expect("first message must sign and encrypt via the provided signer");

        let group_id = group.group_id().clone();
        drop(group); // prove nothing but storage carries the state

        let mut reloaded = MlsGroup::load(provider.storage(), &group_id)
            .expect("storage read must not fail")
            .expect("group must load from storage alone");
        assert_eq!(reloaded.epoch().as_u64(), 0);
        assert!(reloaded.is_active());

        let second = reloaded
            .create_message(&provider, &signer, b"world")
            .expect("reloaded group must create messages without stored signer material");
        // The two ciphertexts must differ: the sender ratchet advanced.
        assert_ne!(
            first.to_bytes().unwrap(),
            second.to_bytes().unwrap(),
            "ratchet generation must advance between messages"
        );
    }

    /// The wire format policy must survive persistence: a reloaded group
    /// keeps MIXED policy (outgoing AlwaysCiphertext / incoming Mixed),
    /// which later task 4.2 relies on for external commits (spec §3.1).
    #[test]
    fn reloaded_group_keeps_join_config() {
        let (provider, signer, credential) = probe_fixture();
        let group = new_group(&provider, &signer, &credential);
        let wire_policy = group.configuration().wire_format_policy();
        let ciphersuite = group.ciphersuite();
        let group_id = group.group_id().clone();
        drop(group);
        let reloaded = MlsGroup::load(provider.storage(), &group_id)
            .expect("storage read must not fail")
            .expect("group must load from storage alone");
        assert_eq!(
            reloaded.configuration().wire_format_policy(),
            wire_policy,
            "MIXED wire format policy must survive persistence"
        );
        assert_eq!(reloaded.ciphersuite(), ciphersuite);
    }
}
