//! Encrypted backup (spec M5.1 §7, format OCNBK001): a checkpointed
//! snapshot of the single SQLite file — whole, or with the chat history
//! stripped — sealed with AES-256-GCM under a key derived from the
//! mnemonic root secret. The mnemonic itself never enters the backup, the
//! logs, or an error.

use std::path::{Path, PathBuf};

use aes_gcm::aead::{Aead, Payload};
use aes_gcm::{Aes256Gcm, Key, KeyInit, Nonce};
use ocn_client::store::ClientStore;
use sha2::{Digest, Sha256};

pub const BACKUP_MAGIC: &[u8; 8] = b"OCNBK001";
pub const BACKUP_KEY_DOMAIN: &[u8] = b"OCN-BACKUP-V1";
pub const AAD_VERSION: u32 = 1;

/// Minimum file size: magic(8) + version(4) + nonce(12) + tag(16).
const MIN_LEN: usize = 8 + 4 + 12 + 16;

/// What an export carries (approved design, 2026-11-26).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupScope {
    /// The whole store, chat history included.
    Full,
    /// Contacts and encrypted sessions only: every message and receipt
    /// is removed before sealing, unsent messages included.
    ContactsOnly,
}

/// Where an export landed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupExport {
    /// Plaintext (database) size in bytes.
    pub bytes: u64,
    /// The file actually written: `out_path`, or a numbered sibling.
    pub path: PathBuf,
}

/// Tables a `ContactsOnly` export empties. `message_dedup` is left alone
/// on purpose: without it a relay's redelivery would be processed a
/// second time. `mls_pending_decryption` and `mls_pending_commits` stay
/// too — they are session state, even though they hold late ciphertexts.
// and the pending invite requests (spec 2026-11-29 ★3: not identity,
// re-delivered by the inviter's resend); the group invitation cards and
// answered join requests (V1.2 spec §3.2) travel with the history.
// The inline media goes with its rows (V1.3), and so do the attachment rows (docs/15 §6.2), and the sticker library stays
// home too.
const CONTACTS_ONLY_DROP: [&str; 11] = [
    "chat_outbound",
    "chat_acks",
    "business_messages",
    "event_outbox",
    "chat_invite_requests",
    "chat_group_invites",
    "chat_group_requests",
    "chat_media",
    "chat_attachments",
    "chat_attachment_receivers",
    "chat_stickers",
];

/// Sidecars SQLite may leave next to the private copy.
const SQLITE_SIDECARS: [&str; 3] = ["-wal", "-shm", "-journal"];

/// Same-name exports are numbered up to this many; past it the export
/// refuses instead of going on.
pub const MAX_SAME_NAME_COPIES: usize = 99;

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

/// `export_backup`: wal_checkpoint(TRUNCATE) → read the database file,
/// whole or with the history stripped from a private copy → AES-256-GCM
/// (random 12-byte nonce, aad = magic||version) → a new file. Returns the
/// plaintext (database) size and the file written. A checkpoint that
/// cannot complete because another connection pins the WAL returns
/// `Busy` — the caller retries once the service is quiet.
pub fn export_backup(
    key: &[u8; 32],
    store_path: &Path,
    out_path: &Path,
    scope: BackupScope,
) -> Result<BackupExport, BackupError> {
    checkpoint(store_path)?;
    let mut plaintext = match scope {
        BackupScope::Full => std::fs::read(store_path)?,
        BackupScope::ContactsOnly => contacts_only_copy(store_path)?,
    };
    let bytes = plaintext.len() as u64;
    // Seal before a name is claimed: a failed seal leaves no file behind.
    let sealed = seal(key, &plaintext, &aad_bytes());
    zeroize_bytes(&mut plaintext);
    let sealed = sealed?;
    let (path, file) = claim_target(out_path)?;
    write_claimed(&path, file, &sealed)?;
    set_owner_only(&path);
    Ok(BackupExport { bytes, path })
}

/// `PRAGMA wal_checkpoint(TRUNCATE)` so the main file holds every row.
fn checkpoint(store_path: &Path) -> Result<(), BackupError> {
    let store = ClientStore::open(store_path)?;
    let busy: i64 = store.with_conn(|conn| {
        Ok(conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |row| row.get(0))?)
    })?;
    drop(store);
    if busy != 0 {
        return Err(BackupError::Busy);
    }
    Ok(())
}

/// The store as a database file with the history gone. A private copy is
/// made beside the store — owner-only, it holds keys in plaintext — the
/// history tables are emptied in it, and it is compacted: `DELETE` alone
/// leaves the bodies in free pages. The copy and its sidecars are removed
/// on every path.
fn contacts_only_copy(store_path: &Path) -> Result<Vec<u8>, BackupError> {
    let copy_path = store_path.with_extension("ocnbk-lite");
    // A sidecar left by an earlier run would be replayed into the copy.
    for path in sidecars(&copy_path) {
        let _ = std::fs::remove_file(path);
    }
    std::fs::copy(store_path, &copy_path)?;
    set_owner_only(&copy_path);
    let stripped = match strip_history(&copy_path) {
        Ok(()) => std::fs::read(&copy_path).map_err(BackupError::from),
        Err(err) => Err(err),
    };
    for path in sidecars(&copy_path) {
        let _ = std::fs::remove_file(path);
    }
    let _ = std::fs::remove_file(&copy_path);
    stripped
}

/// Empty the history tables of the copy and compact it. Rollback-journal
/// mode leaves no `-wal` behind, so the sealed file is one clean file.
fn strip_history(copy_path: &Path) -> Result<(), BackupError> {
    let store = ClientStore::open(copy_path)?;
    // A pragma through `with_conn` on a private copy; the live store's
    // pragma sites are `ClientStore::compact` and this module's pre-export
    // `checkpoint`.
    store.with_conn(|conn| {
        let mode: String =
            conn.query_row("PRAGMA journal_mode = DELETE;", [], |row| row.get(0))?;
        if mode != "delete" {
            return Err(std::io::Error::other("the copy would not leave WAL mode").into());
        }
        // Built from the list, so the two cannot drift.
        let deletes: Vec<String> =
            CONTACTS_ONLY_DROP.iter().map(|table| format!("DELETE FROM {table};")).collect();
        conn.execute_batch(&format!("BEGIN; {} COMMIT; VACUUM;", deletes.join(" ")))?;
        Ok(())
    })?;
    drop(store);
    Ok(())
}

/// `path` and the sidecars SQLite may create next to it.
fn sidecars(path: &Path) -> Vec<PathBuf> {
    let mut paths = vec![path.to_path_buf()];
    for suffix in SQLITE_SIDECARS {
        let mut name = path.file_name().unwrap_or_default().to_os_string();
        name.push(suffix);
        paths.push(path.with_file_name(name));
    }
    paths
}

/// `out_path` itself, or `name-1.ext`, `name-2.ext`… while earlier
/// exports hold the name. `create_new` makes the check and the creation
/// one step, so two exports racing for a name never overwrite each other.
/// The file is owner-only from the moment it exists.
fn claim_target(out_path: &Path) -> Result<(PathBuf, std::fs::File), BackupError> {
    for n in 0..=MAX_SAME_NAME_COPIES {
        let candidate = numbered(out_path, n);
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        match options.open(&candidate) {
            Ok(file) => return Ok((candidate, file)),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(err.into()),
        }
    }
    Err(BackupError::TooManyCopies)
}

fn numbered(out_path: &Path, n: usize) -> PathBuf {
    if n == 0 {
        return out_path.to_path_buf();
    }
    let mut name = out_path.file_stem().unwrap_or_default().to_os_string();
    name.push(format!("-{n}"));
    if let Some(extension) = out_path.extension() {
        name.push(".");
        name.push(extension);
    }
    out_path.with_file_name(name)
}

/// Write the sealed bytes into the claimed file. A write that fails
/// removes that file first: the name is the user's, and `create_new` would
/// send the retry to `-1`, leaving a broken file beside the good one. The
/// handle is dropped before the removal (Windows requires it).
fn write_claimed(path: &Path, file: std::fs::File, bytes: &[u8]) -> Result<(), BackupError> {
    use std::io::Write;
    let mut file = file;
    let written = file.write_all(bytes);
    drop(file);
    if let Err(err) = written {
        let _ = std::fs::remove_file(path);
        return Err(err.into());
    }
    Ok(())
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
    #[error("too many backups already share this name")]
    TooManyCopies,
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("store: {0}")]
    Store(#[from] ocn_client::store::ClientStoreError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use ocn_client::mls::MlsService;
    use ocn_client::store::{
        BusinessMessageRecord, ChatConversationRow, ChatGroupInviteRow, ChatGroupRequestRow,
        ChatInviteRequestRow, ChatMediaRow, ChatPendingInviteRow, ClientStore, CursorRecord,
        DedupRecord, OutboxEventRecord, CHAT_INVITE_PENDING, CHAT_REQUEST_KIND_WELCOME,
        GROUP_INVITE_PENDING,
    };
    use ocn_core::mls::OcnSigner;

    use ocn_client::store::ATTACHMENT_UPLOADING;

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
                peer_user_id: None,
                local_avatar: None,
                local_avatar_mime: None,
                local_avatar_updated_at_ms: None,
                hidden: false,
            })
            .unwrap();
        mls.store()
            .chat_insert_outbound(GROUP, [7; 32], b"hello", crate::state::STATE_R1, NOW)
            .unwrap();
        mls.store()
            .chat_set_local_avatar(GROUP, Some((&[0xFF, 0xD8, 0xFF], "image/jpeg")), NOW)
            .unwrap();
        mls.store()
            .chat_put_profile_if_newer(&ocn_client::store::ChatProfileRow {
                user_id: [9u8; 32],
                nickname: "Ada".into(),
                avatar: None,
                avatar_mime: None,
                updated_at_ms: 5,
                received_at_ms: NOW,
            })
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
        let exported =
            export_backup(&key, &store_path, &backup_path, BackupScope::Full).unwrap();
        assert_eq!(
            exported.bytes,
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
        assert_eq!(conv.local_avatar.as_deref(), Some(&[0xFF, 0xD8, 0xFF][..]), "the local picture rides the backup");
        assert_eq!(
            mls.store().chat_get_profile([9u8; 32]).unwrap().unwrap().nickname,
            "Ada",
            "profiles ride the backup"
        );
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
    fn a_full_backup_carries_the_attachment_rows() {
        // The backup carries the rows, never the files (docs/15 §6.6):
        // startup recovery finds the row and its missing file.
        let dir = tempfile::tempdir().unwrap();
        let phrase = crate::identity::generate_mnemonic().to_string();
        let root = crate::identity::root_secret_from_mnemonic(&phrase).unwrap();
        let store_path = dir.path().join("store.db");
        let _epoch = seed_store(&store_path, root);
        seed_history_tables(&store_path);

        let backup_path = dir.path().join("backup.ocn");
        let key = backup_key_from(&root);
        export_backup(&key, &store_path, &backup_path, BackupScope::Full).unwrap();

        let restored_dir = tempfile::tempdir().unwrap();
        let restored = restored_dir.path().join("store.db");
        import_backup(&phrase, &backup_path, &restored).unwrap();
        let store = ClientStore::open(&restored).unwrap();
        let rows = store.chat_list_attachments_in_state(ATTACHMENT_UPLOADING).unwrap();
        assert_eq!(rows.len(), 1, "the row rode the backup");
        assert_eq!((rows[0].file_id.as_str(), rows[0].plain_size), ("ab".repeat(32).as_str(), 12));
    }

    /// Rows per table for every table in the store, by name.
    fn table_counts(store_path: &Path) -> std::collections::BTreeMap<String, i64> {
        let store = ClientStore::open(store_path).unwrap();
        let names: Vec<String> = store
            .with_conn(|conn| {
                let mut stmt = conn
                    .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")?;
                let rows = stmt
                    .query_map([], |row| row.get(0))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .unwrap();
        names
            .into_iter()
            .map(|name| {
                let sql = format!("SELECT COUNT(*) FROM \"{name}\"");
                let n = store
                    .with_conn(|conn| Ok(conn.query_row(&sql, [], |row| row.get(0))?))
                    .unwrap();
                (name, n)
            })
            .collect()
    }

    /// One row in every table a contacts-only export must keep or drop, on
    /// top of `seed_store`, so the test proves both sides of the list.
    fn seed_history_tables(store_path: &Path) {
        let mut store = ClientStore::open(store_path).unwrap();
        store.chat_add_ack([7u8; 32], [9u8; 32]).unwrap();
        store
            .insert_dedup(&DedupRecord {
                message_id: vec![7; 32],
                route_id: ROUTE.to_vec(),
                first_relay_id: vec![1; 32],
                processed_at_ms: NOW,
                expires_at_ms: NOW + 1,
            })
            .unwrap();
        store
            .insert_business_message(&BusinessMessageRecord {
                message_id: vec![7; 32],
                route_id: ROUTE.to_vec(),
                envelope_bytes: b"secret body".to_vec(),
                created_at_ms: NOW,
                stored_at_ms: NOW,
            })
            .unwrap();
        store
            .enqueue_event(&OutboxEventRecord {
                event_id: None,
                message_id: vec![7; 32],
                event_type: 1,
                payload: vec![1, 2],
                created_at_ms: NOW,
                published_at_ms: None,
            })
            .unwrap();
        store.relay_pref_upsert([3u8; 32], Some("relay-a"), false, NOW).unwrap();
        store
            .chat_upsert_pending_invite(&ChatPendingInviteRow {
                group_id: [6u8; 32],
                invite_route_id: ROUTE,
                peer_user_id: [4u8; 32],
                mls_payload: vec![3, 4],
                invite_ticket: vec![5, 6],
                created_at_ms: NOW,
                sender_card: Vec::new(),
            })
            .unwrap();
        store
            .chat_upsert_invite_request(&ChatInviteRequestRow {
                sender_device_pk: [8u8; 32],
                payload_hash: [1; 32],
                envelope: vec![9, 9],
                inviter_user_id: [4u8; 32],
                nickname: None,
                created_at_ms: NOW,
                updated_at_ms: NOW,
                status: CHAT_INVITE_PENDING,
                kind: CHAT_REQUEST_KIND_WELCOME,
                key_package: Vec::new(),
                decided_at_ms: 0,
                greeting: None,
            })
            .unwrap();
        store
            .chat_upsert_group_invite(&ChatGroupInviteRow {
                target_group_id: [7u8; 32],
                dm_group_id: [1u8; 32],
                inviter_user_id: [4u8; 32],
                group_name: "Ops".into(),
                status: GROUP_INVITE_PENDING,
                requested_at_ms: 0,
                key_package_hash: None,
                key_package: Vec::new(),
                received_at_ms: NOW,
            })
            .unwrap();
        store
            .chat_put_group_request(&ChatGroupRequestRow {
                key_package_hash: [5u8; 32],
                group_id: GROUP,
                requester_user_id: [4u8; 32],
                dm_group_id: [1u8; 32],
                handled_at_ms: NOW,
                welcome_pack: vec![7, 7],
            })
            .unwrap();
        store
            .chat_insert_outbound_media(
                [7u8; 32],
                [9u8; 32],
                &ChatMediaRow {
                    kind: 1,
                    mime: "image/jpeg".into(),
                    width: 8,
                    height: 8,
                    duration_ms: 0,
                    bytes: vec![7; 64],
                },
                crate::state::STATE_R1,
                NOW + 1,
            )
            .unwrap();
        let attachment_seq = store
            .chat_insert_outbound_attachment([7u8; 32], [10u8; 32], &"ab".repeat(32), &[], 12, NOW + 1)
            .unwrap();
        store.chat_attachment_add_receiver(attachment_seq, &[6u8; 32], NOW + 2).unwrap();
        store.sticker_add(&[8u8; 32], "image/webp", 8, 8, &[9; 32], NOW + 1).unwrap();
    }

    #[test]
    fn contacts_only_export_restores_contacts_sessions_and_cursors_without_history() {
        // The lite scope keeps every table except the four history ones
        // and the invite requests, and the import path does not change:
        // the restored store differs from the source only by empty
        // history tables.
        let dir = tempfile::tempdir().unwrap();
        let phrase = crate::identity::generate_mnemonic().to_string();
        let root = crate::identity::root_secret_from_mnemonic(&phrase).unwrap();
        let store_path = dir.path().join("store.db");
        let epoch = seed_store(&store_path, root);
        seed_history_tables(&store_path);
        let before = table_counts(&store_path);
        // Spec 2026-11-28 §10: the lite scope keeps the conversation rows,
        // so a conversation taken off the chats list stays off after a restore.
        ClientStore::open(&store_path).unwrap().chat_set_hidden(GROUP, true).unwrap();
        for table in CONTACTS_ONLY_DROP {
            assert!(before[table] > 0, "{table} is seeded");
        }
        for table in [
            "message_dedup",
            "sync_cursors",
            "chat_conversations",
            "chat_profiles",
            "mls_conversations",
            "chat_pending_invites",
            "relay_prefs",
        ] {
            assert!(before[table] > 0, "{table} is seeded");
        }

        let backup_path = dir.path().join("backup.ocnbk");
        let key = backup_key_from(&root);
        let exported =
            export_backup(&key, &store_path, &backup_path, BackupScope::ContactsOnly).unwrap();

        let restored_dir = tempfile::tempdir().unwrap();
        let restored = restored_dir.path().join("store.db");
        import_backup(&phrase, &backup_path, &restored).unwrap();
        let after = table_counts(&restored);
        let expected: std::collections::BTreeMap<String, i64> = before
            .iter()
            .map(|(table, rows)| {
                let rows = if CONTACTS_ONLY_DROP.contains(&table.as_str()) { 0 } else { *rows };
                (table.clone(), rows)
            })
            .collect();
        assert_eq!(after, expected);
        let mls = MlsService::open(ClientStore::open(&restored).unwrap()).unwrap();
        assert!(
            mls.store().chat_get_conversation(GROUP).unwrap().unwrap().hidden,
            "the hidden flag rides a contacts-only backup"
        );
        assert_eq!(mls.epoch(GROUP).unwrap(), epoch, "the session survives");
        assert_eq!(
            mls.store().chat_get_profile([9u8; 32]).unwrap().unwrap().nickname,
            "Ada",
            "profiles ride a contacts-only backup"
        );
        assert!(exported.bytes > 0);
        let leftovers: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("store.ocnbk-lite"))
            .collect();
        assert!(leftovers.is_empty(), "copy left behind: {leftovers:?}");
    }

    #[test]
    fn contacts_only_copy_holds_no_message_bytes() {
        // DELETE alone leaves the bodies in free pages: the copy is
        // compacted, so the sealed file carries no conversation content.
        let dir = tempfile::tempdir().unwrap();
        let root = [5u8; 32];
        let store_path = dir.path().join("store.db");
        seed_store(&store_path, root);
        let store = ClientStore::open(&store_path).unwrap();
        let body: Vec<u8> = b"TOP-SECRET-BODY".iter().copied().cycle().take(50_000).collect();
        store
            .chat_insert_outbound(GROUP, [8; 32], &body, crate::state::STATE_R1, NOW + 1)
            .unwrap();
        drop(store);
        checkpoint(&store_path).unwrap();
        let marker = &b"TOP-SECRET-BODY"[..];
        assert!(
            std::fs::read(&store_path).unwrap().windows(marker.len()).any(|w| w == marker),
            "the body is in the store file before the export"
        );

        let plaintext = contacts_only_copy(&store_path).unwrap();

        assert!(
            !plaintext.windows(marker.len()).any(|w| w == marker),
            "message body still in the file"
        );
    }

    #[test]
    fn contacts_only_copy_is_removed_even_when_stripping_fails() {
        // A trigger copied with the store makes the strip fail. The copy
        // is an unsealed database: nothing may stay behind either way.
        let dir = tempfile::tempdir().unwrap();
        let root = [5u8; 32];
        let store_path = dir.path().join("store.db");
        seed_store(&store_path, root);
        ClientStore::open(&store_path)
            .unwrap()
            .with_conn(|conn| {
                conn.execute_batch(
                    "CREATE TRIGGER keep_history BEFORE DELETE ON chat_outbound
                     BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
                )
                .map_err(Into::into)
            })
            .unwrap();
        std::fs::write(dir.path().join("store.ocnbk-lite-wal"), b"stale").unwrap();

        let result = contacts_only_copy(&store_path);

        assert!(result.is_err());
        let leftovers: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("store.ocnbk-lite"))
            .collect();
        assert!(leftovers.is_empty(), "left behind: {leftovers:?}");
    }

    #[test]
    fn an_existing_target_is_never_overwritten() {
        // Two exports of one day: the second lands beside the first and
        // says so; the first file is not touched.
        let dir = tempfile::tempdir().unwrap();
        let phrase = crate::identity::generate_mnemonic().to_string();
        let root = crate::identity::root_secret_from_mnemonic(&phrase).unwrap();
        let store_path = dir.path().join("store.db");
        seed_store(&store_path, root);
        let key = backup_key_from(&root);
        let backup_path = dir.path().join("backup.ocnbk");

        let first = export_backup(&key, &store_path, &backup_path, BackupScope::Full).unwrap();
        assert_eq!(first.path, backup_path, "a free name is taken as is");
        let earlier = b"an earlier export".to_vec();
        std::fs::write(&backup_path, &earlier).unwrap();

        let second = export_backup(&key, &store_path, &backup_path, BackupScope::Full).unwrap();

        assert_eq!(second.path, dir.path().join("backup-1.ocnbk"));
        assert_eq!(std::fs::read(&backup_path).unwrap(), earlier, "the earlier file is intact");
        let restored_dir = tempfile::tempdir().unwrap();
        let restored = restored_dir.path().join("store.db");
        import_backup(&phrase, &second.path, &restored).unwrap();
        assert!(
            ClientStore::open(&restored).unwrap().chat_get_conversation(GROUP).unwrap().is_some()
        );
    }

    #[test]
    fn numbering_stops_at_the_cap() {
        let dir = tempfile::tempdir().unwrap();
        let root = [5u8; 32];
        let store_path = dir.path().join("store.db");
        seed_store(&store_path, root);
        let backup_path = dir.path().join("backup.ocnbk");
        std::fs::write(&backup_path, b"x").unwrap();
        for n in 1..=MAX_SAME_NAME_COPIES {
            std::fs::write(dir.path().join(format!("backup-{n}.ocnbk")), b"x").unwrap();
        }

        let err =
            export_backup(&backup_key_from(&root), &store_path, &backup_path, BackupScope::Full)
                .unwrap_err();

        assert!(matches!(err, BackupError::TooManyCopies), "{err:?}");
    }

    #[test]
    fn a_numbered_name_keeps_the_whole_stem() {
        assert_eq!(
            numbered(Path::new("/tmp/ocn-backup.v2.ocnbk"), 3),
            PathBuf::from("/tmp/ocn-backup.v2-3.ocnbk")
        );
        assert_eq!(numbered(Path::new("/tmp/backup"), 2), PathBuf::from("/tmp/backup-2"));
        assert_eq!(numbered(Path::new("/tmp/backup.ocnbk"), 0), PathBuf::from("/tmp/backup.ocnbk"));
    }

    #[test]
    fn a_failed_write_removes_the_claimed_file() {
        // A write that fails must not leave an empty or partial file under
        // the name the user chose: the retry would land on `-1`, and the
        // broken file would sit beside the good one. A read-only handle
        // fails every write (EBADF) — the cheapest real failing write.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("backup.ocnbk");
        std::fs::write(&path, b"").unwrap();
        let read_only = std::fs::File::open(&path).unwrap();

        let err = write_claimed(&path, read_only, b"sealed bytes").unwrap_err();

        assert!(matches!(err, BackupError::Io(_)), "{err:?}");
        assert!(!path.exists(), "a broken file stayed under the chosen name");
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
        export_backup(&backup_key_from(&root_a), &store_path, &backup_path, BackupScope::Full)
            .unwrap();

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
        export_backup(&backup_key_from(&root), &store_path, &backup_path, BackupScope::Full)
            .unwrap();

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
        export_backup(&backup_key_from(&root), &store_path, &backup_path, BackupScope::Full)
            .unwrap();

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
        let result =
            export_backup(&backup_key_from(&root), &store_path, &backup_path, BackupScope::Full);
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

    #[test]
    fn a_lite_backup_leaves_the_group_tables_out() {
        assert!(CONTACTS_ONLY_DROP.contains(&"chat_group_invites"));
        assert!(CONTACTS_ONLY_DROP.contains(&"chat_group_requests"));
    }
}
