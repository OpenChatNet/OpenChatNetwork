//! Store-identity binding (final-review I3): a small fingerprint file
//! next to the SQLite store pins the store to the identity that owns it,
//! so `ChatService::open` with a wrong-but-valid phrase over an EXISTING
//! store fails typed instead of silently re-keying it.
//!
//! The fingerprint is the identity `user_id` — public material (it rides
//! QR identity cards), never the mnemonic, the root secret, or any
//! signing key (R12 red line: those must never touch disk in the clear).

use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};

/// Suffix appended to the store file name (kept alongside the db like the
/// WAL files; `store.db` -> `store.db.idfp`).
const SUFFIX: &str = ".idfp";

/// Fingerprint file domain: separates this hash from every other
/// user_id-shaped value in the file format.
const FINGERPRINT_DOMAIN: &[u8] = b"OCN-IDFP-V1";

/// Where the fingerprint for `store_path` lives.
pub fn fingerprint_path(store_path: &Path) -> PathBuf {
    let mut name = std::ffi::OsString::from(store_path.file_name().unwrap_or_default());
    name.push(SUFFIX);
    store_path.with_file_name(name)
}

/// The stored fingerprint for a store owner's `user_id`.
pub fn fingerprint_of(user_id: &[u8; 32]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(FINGERPRINT_DOMAIN);
    h.update(user_id);
    h.finalize().into()
}

/// Whether opening `store_path` as `user_id` is allowed. True when no
/// fingerprint exists yet (fresh or pre-binding store, or a corrupt file:
/// self-healing re-binds on the next open); false only on a positive
/// mismatch with a stored fingerprint.
pub(crate) fn verify(store_path: &Path, user_id: &[u8; 32]) -> bool {
    let Ok(bytes) = std::fs::read(fingerprint_path(store_path)) else {
        return true; // no fingerprint on record: nothing to contradict
    };
    let Ok(stored) = <[u8; 32]>::try_from(bytes.as_slice()) else {
        return true; // corrupt length: treat as absent, re-bind on open
    };
    stored == fingerprint_of(user_id)
}

/// Pin `store_path` to `user_id` (atomic tmp+rename). Called after a
/// successful open; import_backup writes it for the imported identity.
pub(crate) fn persist(store_path: &Path, user_id: &[u8; 32]) -> std::io::Result<()> {
    let path = fingerprint_path(store_path);
    let tmp = path.with_extension("idfp-tmp");
    std::fs::write(&tmp, fingerprint_of(user_id))?;
    std::fs::rename(&tmp, &path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprint_path_sits_beside_the_store() {
        assert_eq!(
            fingerprint_path(Path::new("/data/store.db")),
            PathBuf::from("/data/store.db.idfp")
        );
    }

    #[test]
    fn fingerprint_is_domain_separated_from_user_id() {
        let id = [7u8; 32];
        assert_ne!(fingerprint_of(&id), id, "never the raw user id");
        assert_eq!(fingerprint_of(&id), fingerprint_of(&id), "deterministic");
        assert_ne!(fingerprint_of(&id), fingerprint_of(&[8u8; 32]));
    }
}
