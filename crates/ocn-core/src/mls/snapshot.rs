//! Snapshot codec for a conversation's `MemoryStorage` map (spec §2.3).
//!
//! Format: 1 version byte, then (count: u64be) followed by per entry
//! (k_len: u64be, v_len: u64be, key, value). All values are opaque serde
//! blobs owned by OpenMLS; this layer copies them verbatim.

use openmls_rust_crypto::MemoryStorage;
use std::collections::HashMap;
use std::sync::RwLock;

/// Snapshot format version. Bump on any format change; `restore` rejects
/// foreign versions so a stale row can never be silently misread.
pub const SNAPSHOT_VERSION: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotError {
    /// Snapshot was written by a different codec version.
    BadVersion(u8),
    /// Buffer ended in the middle of the declared structure.
    Truncated,
}

impl core::fmt::Display for SnapshotError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            SnapshotError::BadVersion(v) => write!(f, "snapshot version {v} not supported"),
            SnapshotError::Truncated => write!(f, "snapshot buffer truncated"),
        }
    }
}

impl std::error::Error for SnapshotError {}

/// Serialize the full storage map. Entry order follows the HashMap
/// iteration order and is deliberately unspecified; `restore` rebuilds a
/// HashMap, so round-trips never depend on ordering.
pub fn serialize(storage: &MemoryStorage) -> Vec<u8> {
    let values = storage.values.read().expect("storage lock poisoned");
    let mut out = Vec::with_capacity(9 + values.len() * 32);
    out.push(SNAPSHOT_VERSION);
    out.extend_from_slice(&(values.len() as u64).to_be_bytes());
    for (key, value) in values.iter() {
        out.extend_from_slice(&(key.len() as u64).to_be_bytes());
        out.extend_from_slice(&(value.len() as u64).to_be_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(value);
    }
    out
}

/// Rebuild a storage from snapshot bytes. Rejects foreign versions and
/// truncated buffers; never panics on attacker-controlled input.
pub fn restore(bytes: &[u8]) -> Result<MemoryStorage, SnapshotError> {
    let (version, rest) = bytes.split_first().ok_or(SnapshotError::Truncated)?;
    if *version != SNAPSHOT_VERSION {
        return Err(SnapshotError::BadVersion(*version));
    }
    let (count_bytes, rest) = rest.split_at_checked(8).ok_or(SnapshotError::Truncated)?;
    let count = u64::from_be_bytes(count_bytes.try_into().expect("8 bytes"));

    let mut cursor = rest;
    let mut map = HashMap::with_capacity(count.min(4096) as usize);
    for _ in 0..count {
        let (k_len_bytes, rest) = cursor.split_at_checked(8).ok_or(SnapshotError::Truncated)?;
        let k_len = u64::from_be_bytes(k_len_bytes.try_into().expect("8 bytes")) as usize;
        cursor = rest;
        let (v_len_bytes, rest) = cursor.split_at_checked(8).ok_or(SnapshotError::Truncated)?;
        let v_len = u64::from_be_bytes(v_len_bytes.try_into().expect("8 bytes")) as usize;
        cursor = rest;
        // saturating_add guards against corrupt length fields overflowing
        // the addition (debug builds panic on overflow — Review Focus #1:
        // never panic on attacker-controlled input). An overflow saturates
        // to usize::MAX, which always trips the truncation check.
        if cursor.len() < k_len.saturating_add(v_len) {
            return Err(SnapshotError::Truncated);
        }
        let (key, rest) = cursor.split_at(k_len);
        let (value, rest) = rest.split_at(v_len);
        map.insert(key.to_vec(), value.to_vec());
        cursor = rest;
    }
    if !cursor.is_empty() {
        return Err(SnapshotError::Truncated);
    }
    Ok(MemoryStorage {
        values: RwLock::new(map),
    })
}

#[cfg(all(test, feature = "mls"))]
mod tests {
    use super::*;
    use crate::identity::{DeviceIdentity, RootIdentity};
    use crate::mls::provider::MlsProvider;
    use crate::mls::signer::OcnSigner;
    use openmls::prelude::*;
    use std::collections::BTreeMap;

    fn group_fixture() -> (MlsProvider, DeviceIdentity) {
        let provider = MlsProvider::new();
        let device_secret: &'static [u8; 32] = Box::leak(Box::new([2u8; 32]));
        let device = DeviceIdentity::from_secret(*device_secret);
        let signer = OcnSigner::new(&device);
        let user_id = RootIdentity::from_secret([1u8; 32]).user_id();
        let credential = OcnSigner::credential(&user_id, &device);
        let mut group = MlsGroup::builder()
            .with_group_id(GroupId::from_slice(&[7u8; 32]))
            .with_wire_format_policy(MIXED_CIPHERTEXT_WIRE_FORMAT_POLICY)
            .build(&provider, &signer, credential)
            .expect("group creation must succeed");
        group
            .create_message(&provider, &signer, b"payload")
            .expect("message creation must advance the ratchet");
        (provider, device)
    }

    fn map(storage: &MemoryStorage) -> BTreeMap<Vec<u8>, Vec<u8>> {
        storage
            .values
            .read()
            .expect("storage lock")
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// Review Focus #4: round-trip must be order-independent — compare the
    /// restored map, never re-serialize-and-compare-bytes.
    #[test]
    fn serialize_restore_round_trips_the_full_map() {
        let (provider, _device) = group_fixture();
        let original = map(provider.storage());
        assert!(!original.is_empty(), "fixture must have produced state");

        let restored = restore(&serialize(provider.storage())).expect("valid snapshot restores");
        assert_eq!(map(&restored), original);
    }

    #[test]
    fn round_trip_preserves_pending_commit_state() {
        let (provider, device) = group_fixture();
        let signer = OcnSigner::new(&device);
        let mut group = MlsGroup::load(provider.storage(), &GroupId::from_slice(&[7u8; 32]))
            .expect("storage read must not fail")
            .expect("group must load");
        group
            .self_update(&provider, &signer, LeafNodeParameters::default())
            .expect("self_update stages a pending commit");
        assert!(
            group.pending_commit().is_some(),
            "fixture must be in pending-commit state"
        );

        let restored = restore(&serialize(provider.storage())).expect("valid snapshot restores");
        let group_id = group.group_id().clone();
        drop(group);
        let reloaded = MlsGroup::load(&restored, &group_id)
            .expect("storage read must not fail")
            .expect("group must load from restored snapshot");
        assert!(
            reloaded.pending_commit().is_some(),
            "pending commit must survive snapshot restore"
        );
    }

    #[test]
    fn bad_version_byte_is_rejected() {
        let mut bytes = vec![SNAPSHOT_VERSION + 1];
        bytes.extend_from_slice(&0u64.to_be_bytes());
        assert!(matches!(restore(&bytes), Err(SnapshotError::BadVersion(_))));
    }

    /// Review Focus #1: truncation at every boundary must error, not panic.
    #[test]
    fn truncated_snapshots_are_rejected() {
        let (provider, _device) = group_fixture();
        let bytes = serialize(provider.storage());
        for cut in 0..bytes.len() {
            assert!(
                restore(&bytes[..cut]).is_err(),
                "truncation at byte {cut} must be rejected"
            );
        }
    }

    #[test]
    fn overrun_length_fields_are_rejected() {
        let mut bytes = vec![SNAPSHOT_VERSION];
        bytes.extend_from_slice(&1u64.to_be_bytes()); // claims 1 entry
        bytes.extend_from_slice(&u64::MAX.to_be_bytes()); // k_len overruns
        assert!(matches!(restore(&bytes), Err(SnapshotError::Truncated)));
    }

    #[test]
    fn empty_map_round_trips() {
        let storage = MemoryStorage::default();
        let restored = restore(&serialize(&storage)).expect("empty snapshot restores");
        assert!(map(&restored).is_empty());
    }
}
