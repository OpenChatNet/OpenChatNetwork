//! Encrypted whole-store backup (spec M5.1 §7, format OCNBK001): a
//! checkpointed snapshot of the single SQLite file sealed with
//! AES-256-GCM under a key derived from the mnemonic root secret. The
//! mnemonic itself never enters the backup, the logs, or an error.

use std::path::Path;

use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, Key, KeyInit, Nonce};
use ocn_client::store::ClientStore;
use sha2::{Digest, Sha256};

pub const BACKUP_MAGIC: &[u8; 8] = b"OCNBK001";
pub const BACKUP_KEY_DOMAIN: &[u8] = b"OCN-BACKUP-V1";
pub const AAD_VERSION: u32 = 1;

/// Minimum file size: magic(8) + version(4) + nonce(12) + tag(16).
const MIN_LEN: usize = 8 + 4 + 12 + 16;

/// SHA-256(BACKUP_KEY_DOMAIN || root_secret) — domain-separated so the
/// backup key is never the root secret or the device secret.
pub fn backup_key_from(root_secret: &[u8; 32]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(BACKUP_KEY_DOMAIN);
    h.update(root_secret);
    h.finalize().into()
}

/// Pure-function backup surface (spec §7.3): export checkpoints the WAL
/// and seals the whole database file; import decrypts into a fresh path.
pub struct BackupService;

fn seal(key: &[u8; 32], plaintext: &[u8], aad: &[u8]) -> Result<Vec<u8>, BackupError> {
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    let mut nonce_bytes = [0u8; 12];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut nonce_bytes);
    let sealed = cipher
        .encrypt(Nonce::from_slice(&nonce_bytes), Payload { msg: plaintext, aad })
        .map_err(|_| std::io::Error::other("seal failed"))?;
    let mut out = Vec::with_capacity(MIN_LEN + sealed.len());
    out.extend_from_slice(BACKUP_MAGIC.as_slice());
    out.extend_from_slice(&AAD_VERSION.to_be_bytes());
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&sealed);
    Ok(out)
}

fn open_(key: &[u8; 32], file: &[u8]) -> Result<Vec<u8>, BackupError> {
    if file.len() < MIN_LEN || &file[0..8] != BACKUP_MAGIC.as_slice() {
        return Err(BackupError::BadFormat);
    }
    let version = u32::from_be_bytes(file[8..12].try_into().expect("8..12 is 4 bytes"));
    if version != AAD_VERSION {
        return Err(BackupError::BadFormat);
    }
    let cipher = Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(key));
    cipher
        .decrypt(
            Nonce::from_slice(&file[12..24]),
            Payload { msg: &file[24..], aad: &file[0..12] },
        )
        .map_err(|_| BackupError::DecryptFailed)
}

/// `export_backup`: wal_checkpoint(TRUNCATE) → read the database file →
/// AES-256-GCM (random 12-byte nonce, aad = magic||version) → write out.
/// Returns the plaintext (database) size in bytes. A checkpoint that
/// cannot complete because another connection pins the WAL returns
/// `Busy` — the caller retries once the service is quiet.
fn zeroize_bytes(bytes: &mut [u8]) {
    for b in bytes.iter_mut() {
        // SAFETY: `b` is a valid mutable reference to an initialized byte.
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    std::sync::atomic::compiler_fence(std::sync::atomic::Ordering::SeqCst);
}

#[cfg(unix)]
fn set_owner_only(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
}

#[cfg(not(unix))]
fn set_owner_only(_path: &Path) {}

pub fn export_backup(key: &[u8; 32], store_path: &Path, out_path: &Path) -> Result<u64, BackupError> {
    let store = ClientStore::open(store_path)?;
    let busy: i64 = store.with_conn(|conn| {
        Ok(conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |row| row.get(0))?)
    })?;
    drop(store);
    if busy != 0 {
        return Err(BackupError::Busy);
    }
    let mut plaintext = std::fs::read(store_path)?;
    let size = plaintext.len() as u64;
    let sealed = seal(key, &plaintext, &aad_bytes());
    zeroize_bytes(&mut plaintext);
    std::fs::write(out_path, sealed?)?;
    set_owner_only(out_path);
    Ok(size)
}

/// magic || version — the AAD binds the file header to the ciphertext.
fn aad_bytes() -> Vec<u8> {
    let mut aad = Vec::with_capacity(12);
    aad.extend_from_slice(BACKUP_MAGIC.as_slice());
    aad.extend_from_slice(&AAD_VERSION.to_be_bytes());
    aad
}

/// `import_backup`: parse the mnemonic, derive the key, decrypt, and
/// atomically write the database file. `store_path` must not exist —
/// restoring into an empty directory is the caller's contract; the only
/// way back into a restored store is `ChatService::open(mnemonic = Some)`.
pub fn import_backup(
    mnemonic: &str,
    backup_path: &Path,
    store_path: &Path,
) -> Result<(), BackupError> {
    let mut root =
        crate::identity::root_secret_from_mnemonic(mnemonic).map_err(|_| BackupError::BadMnemonic)?;
    let file = std::fs::read(backup_path)?;
    let mut bkey = backup_key_from(&root);
    let opened = open_(&bkey, &file);
    zeroize_bytes(&mut bkey);
    let mut plaintext = opened?;
    if store_path.try_exists()? {
        zeroize_bytes(&mut plaintext);
        zeroize_bytes(&mut root);
        return Err(BackupError::Io(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "restore target already exists",
        )));
    }
    let tmp = store_path.with_extension("ocnbk-tmp");
    let write_res = std::fs::write(&tmp, &plaintext);
    zeroize_bytes(&mut plaintext);
    write_res?;
    set_owner_only(&tmp);
    std::fs::rename(&tmp, store_path)?;
    // Pin the imported store to the backup's identity (final-review I3):
    // the phrase that sealed the backup is the only one that may reopen
    // it, and a stale fingerprint from a previous occupant of this path
    // must not survive the import.
    let identity = crate::identity::identity_from_secret(root);
    zeroize_bytes(&mut root);
    crate::fingerprint::persist(store_path, &identity.root.user_id())?;
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum BackupError {
    #[error("invalid mnemonic")]
    BadMnemonic,
    #[error("backup decrypt failed")]
    DecryptFailed,
    #[error("backup format invalid")]
    BadFormat,
    #[error("store busy, retry when service is quiet")]
    Busy,
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("store: {0}")]
    Store(#[from] ocn_client::store::ClientStoreError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_client::mls::MlsService;
    use ocn_client::store::{ChatConversationRow, ClientStore, CursorRecord};
    use ocn_core::mls::OcnSigner;

    const GROUP: [u8; 32] = [0x52; 32];
    const ROUTE: [u8; 32] = [0x53; 32];
    const ROUTE_KEY: [u8; 32] = [0x54; 32];
    const NOW: u64 = 1_800_000_000_000;

    fn sample_cursor() -> CursorRecord {
        CursorRecord {
            relay_id: vec![1; 32],
            route_id: ROUTE.to_vec(),
            sync_id: vec![2; 16],
            high_watermark: 77,
            scan_sequence: 5,
            sync_complete: true,
            cache_gap: false,
            gap_through_sequence: None,
            updated_at_ms: NOW,
        }
    }

    /// Seed a disk-backed store with an MLS group, a chat conversation, an
    /// outbound message row, and a sync cursor. Returns the group epoch.
    fn seed_store(path: &Path, root_secret: [u8; 32]) -> u64 {
        let identity = crate::identity::identity_from_secret(root_secret);
        let mut store = ClientStore::open(path).unwrap();
        store.upsert_cursor(&sample_cursor()).unwrap();
        let mut mls = MlsService::open(store).unwrap();
        let signer = OcnSigner::new(&identity.device);
        let credential = OcnSigner::credential(&identity.root.user_id(), &identity.device);
        mls.create_group(&signer, &credential, GROUP, ROUTE, ROUTE_KEY)
            .unwrap();
        mls.store()
            .chat_upsert_conversation(&ChatConversationRow {
                group_id: GROUP,
                kind: "dm".into(),
                display_name: Some("ab12".into()),
                note: None,
                pending_peer: false,
                created_at_ms: NOW,
            })
            .unwrap();
        mls.store()
            .chat_insert_outbound(GROUP, [7; 32], b"hello", crate::state::STATE_R1, NOW)
            .unwrap();
        mls.epoch(GROUP).unwrap()
    }

    #[test]
    fn backup_roundtrip_recovers_groups_sessions_history_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let phrase = crate::identity::generate_mnemonic().to_string();
        let root = crate::identity::root_secret_from_mnemonic(&phrase).unwrap();
        let store_path = dir.path().join("store.db");
        let epoch = seed_store(&store_path, root);

        let backup_path = dir.path().join("backup.ocn");
        let key = backup_key_from(&root);
        let size = export_backup(&key, &store_path, &backup_path).unwrap();
        assert_eq!(
            size,
            std::fs::metadata(&store_path).unwrap().len(),
            "returned size is the plaintext database size"
        );

        let restore_dir = tempfile::tempdir().unwrap();
        let restored = restore_dir.path().join("store.db");
        import_backup(&phrase, &backup_path, &restored).unwrap();

        let store = ClientStore::open(&restored).unwrap();
        let mls = MlsService::open(store).unwrap();
        assert_eq!(mls.epoch(GROUP).unwrap(), epoch, "MLS group + epoch survive");
        let conv = mls.store().chat_get_conversation(GROUP).unwrap().unwrap();
        assert_eq!(conv.kind, "dm");
        assert_eq!(conv.display_name.as_deref(), Some("ab12"));
        let rows = mls.store().chat_list_outbound(GROUP).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].body, b"hello");
        assert_eq!(rows[0].state, crate::state::STATE_R1);
        let cursor = mls
            .store()
            .get_cursor(&[1; 32], &ROUTE)
            .unwrap()
            .expect("cursor survives");
        assert_eq!(cursor, sample_cursor());
    }

    #[test]
    fn wrong_mnemonic_cannot_decrypt() {
        let dir = tempfile::tempdir().unwrap();
        let phrase_a = crate::identity::generate_mnemonic().to_string();
        let phrase_b = crate::identity::generate_mnemonic().to_string();
        let root_a = crate::identity::root_secret_from_mnemonic(&phrase_a).unwrap();
        let store_path = dir.path().join("store.db");
        seed_store(&store_path, root_a);

        let backup_path = dir.path().join("backup.ocn");
        export_backup(&backup_key_from(&root_a), &store_path, &backup_path).unwrap();

        let restore_dir = tempfile::tempdir().unwrap();
        let err = import_backup(&phrase_b, &backup_path, &restore_dir.path().join("s.db"))
            .unwrap_err();
        assert!(matches!(err, BackupError::DecryptFailed), "got {err:?}");
    }

    #[test]
    fn tampered_backup_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let phrase = crate::identity::generate_mnemonic().to_string();
        let root = crate::identity::root_secret_from_mnemonic(&phrase).unwrap();
        let store_path = dir.path().join("store.db");
        seed_store(&store_path, root);
        let backup_path = dir.path().join("backup.ocn");
        export_backup(&backup_key_from(&root), &store_path, &backup_path).unwrap();

        // Flip a ciphertext byte (GCM tag region) -> DecryptFailed.
        let mut bytes = std::fs::read(&backup_path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        let tampered = dir.path().join("tampered.ocn");
        std::fs::write(&tampered, &bytes).unwrap();
        let restore_dir = tempfile::tempdir().unwrap();
        let err =
            import_backup(&phrase, &tampered, &restore_dir.path().join("s.db")).unwrap_err();
        assert!(matches!(err, BackupError::DecryptFailed), "got {err:?}");

        // Corrupt the magic -> BadFormat before any crypto runs.
        let mut bytes = std::fs::read(&backup_path).unwrap();
        bytes[0] ^= 0xff;
        let bad_magic = dir.path().join("bad-magic.ocn");
        std::fs::write(&bad_magic, &bytes).unwrap();
        let restore_dir2 = tempfile::tempdir().unwrap();
        let err =
            import_backup(&phrase, &bad_magic, &restore_dir2.path().join("s.db")).unwrap_err();
        assert!(matches!(err, BackupError::BadFormat), "got {err:?}");
    }

    #[test]
    fn bad_format_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let phrase = crate::identity::generate_mnemonic().to_string();
        let short = dir.path().join("short.ocn");
        std::fs::write(&short, [0u8; 20]).unwrap();
        let restore_dir = tempfile::tempdir().unwrap();
        let err = import_backup(&phrase, &short, &restore_dir.path().join("s.db")).unwrap_err();
        assert!(matches!(err, BackupError::BadFormat), "got {err:?}");

        // Right length, wrong version.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(BACKUP_MAGIC);
        bytes.extend_from_slice(&99u32.to_be_bytes());
        bytes.extend_from_slice(&[0u8; 12 + 16 + 32]);
        let bad_version = dir.path().join("bad-version.ocn");
        std::fs::write(&bad_version, &bytes).unwrap();
        let restore_dir2 = tempfile::tempdir().unwrap();
        let err =
            import_backup(&phrase, &bad_version, &restore_dir2.path().join("s.db")).unwrap_err();
        assert!(matches!(err, BackupError::BadFormat), "got {err:?}");
    }

    #[test]
    fn wal_checkpoint_before_export() {
        let dir = tempfile::tempdir().unwrap();
        let phrase = crate::identity::generate_mnemonic().to_string();
        let root = crate::identity::root_secret_from_mnemonic(&phrase).unwrap();
        let store_path = dir.path().join("store.db");
        seed_store(&store_path, root);

        // Dirty the WAL from a *fresh* connection and drop it: the newest
        // row lives only in -wal until the export's TRUNCATE checkpoint
        // folds it into the main database file.
        {
            let store = ClientStore::open(&store_path).unwrap();
            store
                .chat_insert_outbound(GROUP, [8; 32], b"wal-only", crate::state::STATE_R0, NOW + 1)
                .unwrap();
        }
        let backup_path = dir.path().join("backup.ocn");
        export_backup(&backup_key_from(&root), &store_path, &backup_path).unwrap();

        let restore_dir = tempfile::tempdir().unwrap();
        let restored = restore_dir.path().join("store.db");
        import_backup(&phrase, &backup_path, &restored).unwrap();
        let store = ClientStore::open(&restored).unwrap();
        let bodies: Vec<Vec<u8>> = store
            .chat_list_outbound(GROUP)
            .unwrap()
            .into_iter()
            .map(|r| r.body)
            .collect();
        assert!(bodies.iter().any(|b| b == b"wal-only"), "rows: {bodies:?}");
    }

    #[test]
    fn export_with_concurrent_wal_reader_is_busy() {
        let dir = tempfile::tempdir().unwrap();
        let phrase = crate::identity::generate_mnemonic().to_string();
        let root = crate::identity::root_secret_from_mnemonic(&phrase).unwrap();
        let store_path = dir.path().join("store.db");
        seed_store(&store_path, root);

        // A second live connection holding an open read transaction pins
        // the WAL: a TRUNCATE checkpoint cannot complete. The writer first
        // leaves frames in the WAL (an empty WAL truncates trivially, e.g.
        // right after the last connection closes).
        let reader = ClientStore::open(&store_path).unwrap();
        reader
            .chat_insert_outbound(GROUP, [9; 32], b"pin", crate::state::STATE_R0, NOW + 2)
            .unwrap();
        reader
            .with_conn(|conn| {
                conn.execute_batch("BEGIN")?;
                conn.query_row("SELECT count(*) FROM sync_cursors", [], |_| Ok(()))?;
                Ok(())
            })
            .unwrap();
        let backup_path = dir.path().join("backup.ocn");
        let result = export_backup(&backup_key_from(&root), &store_path, &backup_path);
        match result {
            Err(BackupError::Busy) => {}
            Err(e) => panic!("expected Busy, got {e:?}"),
            Ok(_) => panic!("expected Busy, export completed with an open WAL reader"),
        }
    }

    #[test]
    fn backup_error_variants_carry_no_key_material() {
        let err = BackupError::DecryptFailed;
        let text = format!("{err:?} {err}");
        assert!(!text.contains("OCN-BACKUP-V1"));
        let key = [0xabu8; 32];
        let io = BackupError::Io(std::io::Error::other("disk full"));
        let text = format!("{io:?} {io} {key:02x?}");
        assert!(!text.contains("seed") && !text.contains("mnemonic"));
    }
}
