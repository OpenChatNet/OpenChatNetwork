//! The relay's temporary encrypted blob store (spec §3.3–§3.6).
//!
//! One SQLite index (`index.db`) behind a mutex and two directory trees,
//! `staging/` and `ready/`. Only index reads and writes run under the
//! lock; chunk files, the promotion rename and the whole-blob hash run
//! outside it. Every method blocks: the relay calls them on
//! `spawn_blocking`, never on its event loop.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use ocn_core::error::OcnError;
use ocn_proto::v1::Error as ProtoError;
use rusqlite::{params, Connection, OptionalExtension};
use sha2::{Digest, Sha256};

/// One chunk on the wire and on disk, in bytes.
pub const BLOB_CHUNK_BYTES: u32 = 262_144;
/// A staging record nobody wrote to for this long is swept (spec §3.6).
pub const BLOB_STAGING_IDLE_MS: u64 = 60 * 60 * 1000;
/// `ttl_seconds` must lie in here, bounds included (spec §3.7).
pub const BLOB_TTL_RANGE_SECONDS: (u64, u64) = (3_600, 604_800);
/// `max_file_size_mb` must lie in `1..=this` (spec §3.7).
pub const BLOB_MAX_FILE_SIZE_MB_LIMIT: u64 = 1_024;

const STAGING: u8 = 0;
const READY: u8 = 1;

/// How many chunks a ciphertext of `cipher_size` bytes takes.
pub fn chunk_count_of(cipher_size: u64) -> u32 {
    (cipher_size.div_ceil(BLOB_CHUNK_BYTES as u64)) as u32
}

/// The length of chunk `index` of a ciphertext of `cipher_size` bytes.
pub fn chunk_len_of(cipher_size: u64, index: u32) -> u64 {
    let full = BLOB_CHUNK_BYTES as u64;
    (cipher_size - index as u64 * full).min(full)
}

/// Spec §3.2 step 3, before anything is written. A ciphertext past the
/// relay's file limit is `TooLarge`; every other fault is `InvalidRequest`.
pub fn check_put_params(
    cipher_hash: &[u8],
    cipher_size: u64,
    chunk_size: u32,
    chunk_index: u32,
    chunk_count: u32,
    chunk_len: usize,
    max_file_bytes: u64,
) -> Result<(), BlobError> {
    if cipher_size > max_file_bytes {
        return Err(BlobError::TooLarge);
    }
    if cipher_hash.len() != 32
        || chunk_size != BLOB_CHUNK_BYTES
        || cipher_size == 0
        || chunk_count != chunk_count_of(cipher_size)
        || chunk_index >= chunk_count
        || chunk_len as u64 != chunk_len_of(cipher_size, chunk_index)
    {
        return Err(BlobError::InvalidRequest);
    }
    Ok(())
}

/// The limits a store works with, in bytes and milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlobLimits {
    pub max_file_bytes: u64,
    pub max_total_bytes: u64,
    pub max_route_bytes: u64,
    pub ttl_ms: u64,
}

/// Runtime blob settings (spec §3.7); `config::BlobSection` is what the
/// config file holds.
#[derive(Debug, Clone)]
pub struct BlobConfig {
    pub enabled: bool,
    /// Where `index.db`, `staging/` and `ready/` live; empty means
    /// `<store_path>.blobs`.
    pub dir: PathBuf,
    pub max_file_size_mb: u64,
    pub max_total_size_mb: u64,
    pub max_route_size_mb: u64,
    pub ttl_seconds: u64,
}

impl Default for BlobConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            dir: PathBuf::new(),
            max_file_size_mb: 50,
            max_total_size_mb: 2048,
            max_route_size_mb: 200,
            ttl_seconds: 86_400,
        }
    }
}

impl BlobConfig {
    /// The directory to use next to a message database at `store_path`.
    pub fn resolve_dir(&self, store_path: &Path) -> PathBuf {
        if self.dir.as_os_str().is_empty() {
            let mut dir = store_path.as_os_str().to_owned();
            dir.push(".blobs");
            PathBuf::from(dir)
        } else {
            self.dir.clone()
        }
    }

    pub fn limits(&self) -> BlobLimits {
        let mb = 1024 * 1024;
        BlobLimits {
            max_file_bytes: self.max_file_size_mb * mb,
            max_total_bytes: self.max_total_size_mb * mb,
            max_route_bytes: self.max_route_size_mb * mb,
            ttl_ms: self.ttl_seconds * 1000,
        }
    }
}

/// Why a blob request was refused (spec §3.9).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobError {
    Disabled,
    NotFound,
    Expired,
    QuotaExceeded,
    TooLarge,
    InvalidRequest,
    Busy,
    HashMismatch,
}

impl BlobError {
    pub const ALL: [BlobError; 8] = [
        BlobError::Disabled,
        BlobError::NotFound,
        BlobError::Expired,
        BlobError::QuotaExceeded,
        BlobError::TooLarge,
        BlobError::InvalidRequest,
        BlobError::Busy,
        BlobError::HashMismatch,
    ];

    pub fn code(self) -> u32 {
        match self {
            BlobError::Disabled => 5001,
            BlobError::NotFound => 5002,
            BlobError::Expired => 5003,
            BlobError::QuotaExceeded => 5004,
            BlobError::TooLarge => 5005,
            BlobError::InvalidRequest => 5006,
            BlobError::Busy => 5007,
            BlobError::HashMismatch => 5008,
        }
    }

    /// The part of the wire name after the code.
    pub fn label(self) -> &'static str {
        match self {
            BlobError::Disabled => "BLOB_DISABLED",
            BlobError::NotFound => "BLOB_NOT_FOUND",
            BlobError::Expired => "BLOB_EXPIRED",
            BlobError::QuotaExceeded => "BLOB_QUOTA_EXCEEDED",
            BlobError::TooLarge => "BLOB_TOO_LARGE",
            BlobError::InvalidRequest => "BLOB_INVALID_REQUEST",
            BlobError::Busy => "BLOB_BUSY",
            BlobError::HashMismatch => "BLOB_HASH_MISMATCH",
        }
    }

    /// The wire name, shaped like every other code's Display.
    pub fn name(self) -> String {
        format!("OCN_{}_{}", self.code(), self.label())
    }

    pub fn retryable(self) -> bool {
        matches!(self, BlobError::QuotaExceeded | BlobError::Busy)
    }

    pub fn retry_after_ms(self) -> u32 {
        if self == BlobError::Busy {
            500
        } else {
            0
        }
    }
}

/// What a blob operation returns its caller: a refusal the protocol
/// names, or a failure on this relay's own disk (ruling P3).
#[derive(Debug, PartialEq, Eq)]
pub enum BlobFailure {
    Refused(BlobError),
    Local(String),
}

impl From<BlobError> for BlobFailure {
    fn from(err: BlobError) -> Self {
        BlobFailure::Refused(err)
    }
}

impl From<rusqlite::Error> for BlobFailure {
    fn from(err: rusqlite::Error) -> Self {
        BlobFailure::Local(format!("blob index: {err}"))
    }
}

impl BlobFailure {
    /// The `Error` the client gets. A disk failure does not say so on the
    /// wire: the path stays in the relay's log.
    pub fn proto(&self) -> ProtoError {
        match self {
            BlobFailure::Refused(err) => ProtoError {
                code: err.code(),
                message: err.name(),
                retryable: err.retryable(),
                retry_after_ms: err.retry_after_ms(),
                request_id: 0,
            },
            BlobFailure::Local(_) => ProtoError {
                code: OcnError::RelayUnavailable.code(),
                message: "OCN_3001 RelayUnavailable".to_string(),
                retryable: false,
                retry_after_ms: 0,
                request_id: 0,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PutOutcome {
    /// How many chunks the relay holds now (the wire field `received`).
    pub received: u32,
    pub complete: bool,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadOutcome {
    pub found: bool,
    pub complete: bool,
    pub cipher_size: u64,
    pub chunk_size: u32,
    pub chunk_count: u32,
    pub missing: Vec<u32>,
    pub expires_at_ms: u64,
}

/// What the admin endpoints read. Atomics only: a snapshot never waits
/// for the index lock, so the event loop may call it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BlobSnapshot {
    pub enabled: bool,
    pub bytes: u64,
    pub limit_bytes: u64,
    pub ready_count: u64,
    pub staging_count: u64,
    pub puts_total: u64,
    pub gets_total: u64,
    pub rejected_quota_total: u64,
    pub rejected_auth_total: u64,
    pub hash_mismatch_total: u64,
    pub expired_deleted_total: u64,
    pub expired_bytes_total: u64,
}

#[derive(Debug, Default)]
struct Counters {
    bytes: AtomicU64,
    ready_count: AtomicU64,
    staging_count: AtomicU64,
    puts_total: AtomicU64,
    gets_total: AtomicU64,
    rejected_quota_total: AtomicU64,
    rejected_auth_total: AtomicU64,
    hash_mismatch_total: AtomicU64,
    expired_deleted_total: AtomicU64,
    expired_bytes_total: AtomicU64,
}

/// One index row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Record {
    state: u8,
    cipher_size: u64,
    chunk_size: u32,
    chunk_count: u32,
    received: u32,
    expires_at_ms: u64,
}

pub struct BlobStore {
    index: Mutex<Connection>,
    staging_dir: PathBuf,
    ready_dir: PathBuf,
    limits: BlobLimits,
    counters: Counters,
}

/// The name of chunk `index` inside a blob directory.
fn chunk_file(index: u32) -> String {
    format!("{index:08}")
}

/// Write one chunk where nobody sees it half done.
fn write_chunk(dir: &Path, chunk_index: u32, chunk: &[u8]) -> Result<(), BlobFailure> {
    std::fs::create_dir_all(dir)
        .map_err(|err| BlobFailure::Local(format!("{}: {err}", dir.display())))?;
    let part = dir.join(format!("{}.part", chunk_file(chunk_index)));
    std::fs::write(&part, chunk)
        .map_err(|err| BlobFailure::Local(format!("{}: {err}", part.display())))?;
    std::fs::rename(&part, dir.join(chunk_file(chunk_index)))
        .map_err(|err| BlobFailure::Local(format!("{}: {err}", part.display())))
}

/// A gone directory is fine here. So is a path that cannot be one:
/// a file where the directory should be leaves nothing to remove.
fn remove_dir(dir: &Path) -> Result<(), BlobFailure> {
    match std::fs::remove_dir_all(dir) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) if !dir.is_dir() => Ok(()),
        Err(err) => Err(BlobFailure::Local(format!("{}: {err}", dir.display()))),
    }
}

/// The entries of `dir`, whatever their type; an absent directory is empty.
fn entries(dir: &Path) -> Result<Vec<PathBuf>, BlobFailure> {
    let found = match std::fs::read_dir(dir) {
        Ok(found) => found,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(err) => return Err(BlobFailure::Local(format!("{}: {err}", dir.display()))),
    };
    found
        .map(|entry| {
            entry
                .map(|entry| entry.path())
                .map_err(|err| BlobFailure::Local(format!("{}: {err}", dir.display())))
        })
        .collect()
}

/// The `(route_id, cipher_hash)` a blob directory is named by, if it is.
fn key_of(dir: &Path) -> Option<[u8; 32]> {
    let name = dir.file_name()?.to_str()?;
    hex::decode(name).ok()?.try_into().ok()
}

/// Whether `dir` holds exactly `count` entries.
fn holds_chunks(dir: &Path, count: u32) -> bool {
    match std::fs::read_dir(dir) {
        Ok(found) => found.count() == count as usize,
        Err(_) => false,
    }
}

impl BlobStore {
    /// Open the store next to the message database at `store_path`, or
    /// answer `None` when blob is switched off (spec §3.7). A directory or
    /// index that cannot be opened fails the relay's start (ruling P4).
    pub fn open(
        config: &BlobConfig,
        store_path: &Path,
    ) -> Result<Option<Arc<Self>>, Box<dyn std::error::Error + Send + Sync>> {
        if !config.enabled {
            return Ok(None);
        }
        let store = Self::at(config.resolve_dir(store_path), config.limits())?;
        // Crash consistency (spec §3.4): deletes and releases only, before
        // the first request.
        store
            .reconcile()
            .map_err(|err| -> Box<dyn std::error::Error + Send + Sync> {
                format!("blob store reconcile failed: {err:?}").into()
            })?;
        Ok(Some(Arc::new(store)))
    }

    /// The store at `dir`, creating what is missing.
    fn at(
        dir: PathBuf,
        limits: BlobLimits,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let staging_dir = dir.join("staging");
        let ready_dir = dir.join("ready");
        std::fs::create_dir_all(&staging_dir)?;
        std::fs::create_dir_all(&ready_dir)?;
        let index = Connection::open(dir.join("index.db"))?;
        index.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             CREATE TABLE IF NOT EXISTS blobs (
                 route_id       BLOB NOT NULL,
                 cipher_hash    BLOB NOT NULL,
                 state          INTEGER NOT NULL,
                 cipher_size    INTEGER NOT NULL,
                 chunk_size     INTEGER NOT NULL,
                 chunk_count    INTEGER NOT NULL,
                 received       INTEGER NOT NULL,
                 received_mask  BLOB NOT NULL,
                 created_at_ms  INTEGER NOT NULL,
                 updated_at_ms  INTEGER NOT NULL,
                 expires_at_ms  INTEGER NOT NULL,
                 PRIMARY KEY (route_id, cipher_hash)
             );
             CREATE TABLE IF NOT EXISTS blob_quota (route_id BLOB PRIMARY KEY, bytes INTEGER NOT NULL);",
        )?;
        let (bytes, ready, staging): (i64, i64, i64) = index.query_row(
            "SELECT COALESCE((SELECT SUM(bytes) FROM blob_quota), 0),
                    (SELECT COUNT(*) FROM blobs WHERE state = 1),
                    (SELECT COUNT(*) FROM blobs WHERE state = 0)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        let counters = Counters {
            bytes: AtomicU64::new(bytes as u64),
            ready_count: AtomicU64::new(ready as u64),
            staging_count: AtomicU64::new(staging as u64),
            ..Counters::default()
        };
        Ok(Self {
            index: Mutex::new(index),
            staging_dir,
            ready_dir,
            limits,
            counters,
        })
    }

    pub fn max_file_bytes(&self) -> u64 {
        self.limits.max_file_bytes
    }

    pub fn snapshot(&self) -> BlobSnapshot {
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        let counters = &self.counters;
        BlobSnapshot {
            enabled: true,
            bytes: load(&counters.bytes),
            limit_bytes: self.limits.max_total_bytes,
            ready_count: load(&counters.ready_count),
            staging_count: load(&counters.staging_count),
            puts_total: load(&counters.puts_total),
            gets_total: load(&counters.gets_total),
            rejected_quota_total: load(&counters.rejected_quota_total),
            rejected_auth_total: load(&counters.rejected_auth_total),
            hash_mismatch_total: load(&counters.hash_mismatch_total),
            expired_deleted_total: load(&counters.expired_deleted_total),
            expired_bytes_total: load(&counters.expired_bytes_total),
        }
    }

    /// Count a request the ticket gate refused (2002–2006).
    pub fn count_rejected_auth(&self) {
        self.counters
            .rejected_auth_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// The index, taken for the short stretch an index step needs.
    fn lock(&self) -> Result<MutexGuard<'_, Connection>, BlobFailure> {
        self.index
            .lock()
            .map_err(|_| BlobFailure::Local("blob index lock poisoned".to_string()))
    }

    fn with_index<T>(
        &self,
        step: impl FnOnce(&Connection) -> Result<T, BlobFailure>,
    ) -> Result<T, BlobFailure> {
        let index = self.lock()?;
        step(&index)
    }

    fn staging_path(&self, route_id: &[u8; 32], cipher_hash: &[u8; 32]) -> PathBuf {
        self.staging_dir
            .join(hex::encode(route_id))
            .join(hex::encode(cipher_hash))
    }

    fn ready_path(&self, route_id: &[u8; 32], cipher_hash: &[u8; 32]) -> PathBuf {
        let route = hex::encode(route_id);
        self.ready_dir
            .join(&route[..2])
            .join(route)
            .join(hex::encode(cipher_hash))
    }

    fn record(
        index: &Connection,
        route_id: &[u8; 32],
        cipher_hash: &[u8; 32],
    ) -> Result<Option<Record>, BlobFailure> {
        Ok(index
            .query_row(
                "SELECT state, cipher_size, chunk_size, chunk_count, received, expires_at_ms
                 FROM blobs WHERE route_id = ?1 AND cipher_hash = ?2",
                params![route_id.as_slice(), cipher_hash.as_slice()],
                |row| {
                    Ok(Record {
                        state: row.get::<_, i64>(0)? as u8,
                        cipher_size: row.get::<_, i64>(1)? as u64,
                        chunk_size: row.get::<_, i64>(2)? as u32,
                        chunk_count: row.get::<_, i64>(3)? as u32,
                        received: row.get::<_, i64>(4)? as u32,
                        expires_at_ms: row.get::<_, i64>(5)? as u64,
                    })
                },
            )
            .optional()?)
    }

    /// One byte per chunk: 1 where the chunk is on disk.
    fn mask(
        index: &Connection,
        route_id: &[u8; 32],
        cipher_hash: &[u8; 32],
    ) -> Result<Vec<u8>, BlobFailure> {
        Ok(index.query_row(
            "SELECT received_mask FROM blobs WHERE route_id = ?1 AND cipher_hash = ?2",
            params![route_id.as_slice(), cipher_hash.as_slice()],
            |row| row.get(0),
        )?)
    }

    /// The first chunk of a blob: its record and its size on both quotas
    /// (spec §3.5). The one place the quota is checked.
    #[allow(clippy::too_many_arguments)]
    fn start_staging(
        &self,
        index: &mut Connection,
        now_ms: u64,
        route_id: &[u8; 32],
        cipher_hash: &[u8; 32],
        cipher_size: u64,
        chunk_size: u32,
        chunk_count: u32,
    ) -> Result<(), BlobFailure> {
        let tx = index.transaction()?;
        let (route_bytes, total_bytes): (u64, u64) = tx.query_row(
            "SELECT COALESCE((SELECT bytes FROM blob_quota WHERE route_id = ?1), 0),
                    COALESCE((SELECT SUM(bytes) FROM blob_quota), 0)",
            params![route_id.as_slice()],
            |row| Ok((row.get::<_, i64>(0)? as u64, row.get::<_, i64>(1)? as u64)),
        )?;
        if route_bytes.saturating_add(cipher_size) > self.limits.max_route_bytes
            || total_bytes.saturating_add(cipher_size) > self.limits.max_total_bytes
        {
            self.counters
                .rejected_quota_total
                .fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                route = %hex::encode(&route_id[..4]),
                bytes = cipher_size,
                route_bytes,
                total_bytes,
                "blob rejected: quota"
            );
            return Err(BlobError::QuotaExceeded.into());
        }
        tx.execute(
            "INSERT INTO blobs (route_id, cipher_hash, state, cipher_size, chunk_size, chunk_count, received,
                                received_mask, created_at_ms, updated_at_ms, expires_at_ms)
             VALUES (?1, ?2, 0, ?3, ?4, ?5, 0, ?6, ?7, ?7, 0)",
            params![
                route_id.as_slice(),
                cipher_hash.as_slice(),
                cipher_size as i64,
                chunk_size,
                chunk_count,
                vec![0u8; chunk_count as usize],
                now_ms
            ],
        )?;
        tx.execute(
            "INSERT INTO blob_quota (route_id, bytes) VALUES (?1, ?2)
             ON CONFLICT(route_id) DO UPDATE SET bytes = bytes + excluded.bytes",
            params![route_id.as_slice(), cipher_size as i64],
        )?;
        tx.commit()?;
        self.counters
            .bytes
            .fetch_add(cipher_size, Ordering::Relaxed);
        self.counters.staging_count.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Remove the index row and give the reservation back. Answers what
    /// was removed, for the caller's counters.
    fn drop_record(
        &self,
        route_id: &[u8; 32],
        cipher_hash: &[u8; 32],
    ) -> Result<Option<Record>, BlobFailure> {
        let mut index = self.lock()?;
        let tx = index.transaction()?;
        let record = Self::record(&tx, route_id, cipher_hash)?;
        if let Some(record) = record {
            tx.execute(
                "DELETE FROM blobs WHERE route_id = ?1 AND cipher_hash = ?2",
                params![route_id.as_slice(), cipher_hash.as_slice()],
            )?;
            tx.execute(
                "UPDATE blob_quota SET bytes = MAX(0, bytes - ?2) WHERE route_id = ?1",
                params![route_id.as_slice(), record.cipher_size as i64],
            )?;
        }
        tx.execute("DELETE FROM blob_quota WHERE bytes <= 0", [])?;
        tx.commit()?;
        if let Some(record) = record {
            let counters = &self.counters;
            counters
                .bytes
                .fetch_sub(record.cipher_size, Ordering::Relaxed);
            if record.state == READY {
                counters.ready_count.fetch_sub(1, Ordering::Relaxed);
            } else {
                counters.staging_count.fetch_sub(1, Ordering::Relaxed);
            }
        }
        Ok(record)
    }

    /// Take one blob away: directories first, then the row, so a pass cut
    /// short is finished by the next one.
    fn remove(
        &self,
        route_id: &[u8; 32],
        cipher_hash: &[u8; 32],
        expired: bool,
    ) -> Result<(), BlobFailure> {
        for dir in [
            self.ready_path(route_id, cipher_hash),
            self.staging_path(route_id, cipher_hash),
        ] {
            remove_dir(&dir)?;
        }
        let removed = self.drop_record(route_id, cipher_hash)?;
        if expired {
            if let Some(record) = removed {
                if record.state == READY {
                    self.counters
                        .expired_deleted_total
                        .fetch_add(1, Ordering::Relaxed);
                    self.counters
                        .expired_bytes_total
                        .fetch_add(record.cipher_size, Ordering::Relaxed);
                }
            }
        }
        Ok(())
    }

    /// One chunk of a blob (spec §3.4). Idempotent, any order, re-entrant:
    /// the request that lands the last chunk promotes the blob before it
    /// answers.
    #[allow(clippy::too_many_arguments)]
    pub fn put(
        &self,
        now_ms: u64,
        route_id: &[u8; 32],
        cipher_hash: &[u8; 32],
        cipher_size: u64,
        chunk_size: u32,
        chunk_index: u32,
        chunk_count: u32,
        chunk: &[u8],
    ) -> Result<PutOutcome, BlobFailure> {
        check_put_params(
            cipher_hash,
            cipher_size,
            chunk_size,
            chunk_index,
            chunk_count,
            chunk.len(),
            self.limits.max_file_bytes,
        )?;
        self.counters.puts_total.fetch_add(1, Ordering::Relaxed);
        enum Step {
            /// This chunk is new: write it, then count it.
            Write,
            /// Every chunk is in but the record still says staging: the
            /// promotion was cut short. Take it up again.
            Promote,
        }
        let step = {
            let mut index = self.lock()?;
            match Self::record(&index, route_id, cipher_hash)? {
                Some(record) => {
                    if (record.cipher_size, record.chunk_size, record.chunk_count)
                        != (cipher_size, chunk_size, chunk_count)
                    {
                        return Err(BlobError::InvalidRequest.into());
                    }
                    if record.state == READY {
                        return Ok(PutOutcome {
                            received: record.received,
                            complete: true,
                            expires_at_ms: record.expires_at_ms,
                        });
                    }
                    let mask = Self::mask(&index, route_id, cipher_hash)?;
                    let held = mask[chunk_index as usize] == 1;
                    if held && record.received < record.chunk_count {
                        return Ok(PutOutcome {
                            received: record.received,
                            complete: false,
                            expires_at_ms: 0,
                        });
                    }
                    if held {
                        Step::Promote
                    } else {
                        Step::Write
                    }
                }
                None => {
                    self.start_staging(
                        &mut index,
                        now_ms,
                        route_id,
                        cipher_hash,
                        cipher_size,
                        chunk_size,
                        chunk_count,
                    )?;
                    Step::Write
                }
            }
        };
        let mut received = 0;
        let promote = match step {
            Step::Promote => true,
            Step::Write => {
                // The file is written outside the lock (spec §3.3).
                write_chunk(
                    &self.staging_path(route_id, cipher_hash),
                    chunk_index,
                    chunk,
                )?;
                let index = self.lock()?;
                let Some(record) = Self::record(&index, route_id, cipher_hash)? else {
                    // Swept between the two locks; the caller starts over with a Head.
                    return Err(BlobError::NotFound.into());
                };
                let mut mask = Self::mask(&index, route_id, cipher_hash)?;
                // Check-and-set: a concurrent duplicate Put must not
                // count its chunk again toward `received`, or the blob
                // would promote before every bit in the mask is set.
                let fresh = mask[chunk_index as usize] == 0;
                mask[chunk_index as usize] = 1;
                received = record.received + u32::from(fresh);
                index.execute(
                    "UPDATE blobs SET received = ?3, received_mask = ?4, updated_at_ms = ?5
                     WHERE route_id = ?1 AND cipher_hash = ?2",
                    params![
                        route_id.as_slice(),
                        cipher_hash.as_slice(),
                        received,
                        mask,
                        now_ms
                    ],
                )?;
                received == chunk_count
            }
        };
        if promote {
            let expires_at_ms = self.promote(now_ms, route_id, cipher_hash)?;
            return Ok(PutOutcome {
                received: chunk_count,
                complete: true,
                expires_at_ms,
            });
        }
        Ok(PutOutcome {
            received,
            complete: false,
            expires_at_ms: 0,
        })
    }

    /// The last chunk is in. Hash the whole ciphertext, then record the
    /// promotion, then move the directory — in that order (spec §3.4): a
    /// crash between the last two is closed by `reconcile`. Answers the
    /// expiry.
    fn promote(
        &self,
        now_ms: u64,
        route_id: &[u8; 32],
        cipher_hash: &[u8; 32],
    ) -> Result<u64, BlobFailure> {
        let cipher_size = self
            .with_index(|index| {
                Ok(Self::record(index, route_id, cipher_hash)?.map(|record| record.cipher_size))
            })?
            .ok_or(BlobError::NotFound)?;
        let staging = self.staging_path(route_id, cipher_hash);
        let count = chunk_count_of(cipher_size);
        // Outside the lock: hashing 50 MB would hold it for a while.
        let mut digest = Sha256::new();
        for n in 0..count {
            let path = staging.join(chunk_file(n));
            let bytes = std::fs::read(&path)
                .map_err(|err| BlobFailure::Local(format!("{}: {err}", path.display())))?;
            digest.update(&bytes);
        }
        let actual: [u8; 32] = digest.finalize().into();
        if &actual != cipher_hash {
            self.counters
                .hash_mismatch_total
                .fetch_add(1, Ordering::Relaxed);
            remove_dir(&staging)?;
            self.drop_record(route_id, cipher_hash)?;
            tracing::warn!(
                route = %hex::encode(&route_id[..4]),
                hash = %hex::encode(&cipher_hash[..4]),
                "blob hash mismatch: the record was removed and its quota released"
            );
            return Err(BlobError::HashMismatch.into());
        }
        let expires_at_ms = now_ms + self.limits.ttl_ms;
        {
            let index = self.lock()?;
            index.execute(
                "UPDATE blobs SET state = 1, expires_at_ms = ?3, updated_at_ms = ?4
                 WHERE route_id = ?1 AND cipher_hash = ?2",
                params![
                    route_id.as_slice(),
                    cipher_hash.as_slice(),
                    expires_at_ms as i64,
                    now_ms
                ],
            )?;
            self.counters.ready_count.fetch_add(1, Ordering::Relaxed);
            self.counters.staging_count.fetch_sub(1, Ordering::Relaxed);
        }
        let ready = self.ready_path(route_id, cipher_hash);
        if let Some(parent) = ready.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|err| BlobFailure::Local(format!("{}: {err}", parent.display())))?;
        }
        std::fs::rename(&staging, &ready)
            .map_err(|err| BlobFailure::Local(format!("{}: {err}", ready.display())))?;
        tracing::info!(
            route = %hex::encode(&route_id[..4]),
            hash = %hex::encode(&cipher_hash[..4]),
            bytes = cipher_size,
            chunks = count,
            "blob promoted"
        );
        Ok(expires_at_ms)
    }

    /// What a client asks before it uploads: is the blob here, whole, and
    /// which chunks does it still lack (spec §3.1). An expired blob that
    /// the sweep has not taken yet answers `Expired`, like `get`.
    pub fn head(
        &self,
        now_ms: u64,
        route_id: &[u8; 32],
        cipher_hash: &[u8; 32],
    ) -> Result<HeadOutcome, BlobFailure> {
        self.with_index(|index| {
            let Some(record) = Self::record(index, route_id, cipher_hash)? else {
                return Ok(HeadOutcome {
                    found: false,
                    complete: false,
                    cipher_size: 0,
                    chunk_size: 0,
                    chunk_count: 0,
                    missing: Vec::new(),
                    expires_at_ms: 0,
                });
            };
            if record.state == READY && record.expires_at_ms <= now_ms {
                return Err(BlobError::Expired.into());
            }
            let missing = if record.state == READY {
                Vec::new()
            } else {
                Self::mask(index, route_id, cipher_hash)?
                    .iter()
                    .enumerate()
                    .filter(|(_, held)| **held == 0)
                    .map(|(n, _)| n as u32)
                    .collect()
            };
            Ok(HeadOutcome {
                found: true,
                complete: record.state == READY,
                cipher_size: record.cipher_size,
                chunk_size: record.chunk_size,
                chunk_count: record.chunk_count,
                missing,
                expires_at_ms: record.expires_at_ms,
            })
        })
    }

    /// One chunk of a promoted blob. A staging blob is `NotFound`, an
    /// expired one `Expired` (spec §3.1, §3.6).
    pub fn get(
        &self,
        now_ms: u64,
        route_id: &[u8; 32],
        cipher_hash: &[u8; 32],
        chunk_index: u32,
    ) -> Result<Vec<u8>, BlobFailure> {
        let path = {
            let index = self.lock()?;
            let record = Self::record(&index, route_id, cipher_hash)?.ok_or(BlobError::NotFound)?;
            if record.state != READY {
                return Err(BlobError::NotFound.into());
            }
            if record.expires_at_ms <= now_ms {
                return Err(BlobError::Expired.into());
            }
            if chunk_index >= record.chunk_count {
                return Err(BlobError::InvalidRequest.into());
            }
            self.ready_path(route_id, cipher_hash)
                .join(chunk_file(chunk_index))
        };
        self.counters.gets_total.fetch_add(1, Ordering::Relaxed);
        std::fs::read(&path).map_err(|err| BlobFailure::Local(format!("{}: {err}", path.display())))
    }

    /// The TTL and idle sweep (spec §3.6). A blob that cannot be removed
    /// is logged with its path and left for the next tick.
    pub fn purge(&self, now_ms: u64) {
        let due: Vec<([u8; 32], [u8; 32])> = match self.with_index(|index| {
            let mut stmt = index.prepare(
                "SELECT route_id, cipher_hash FROM blobs
                 WHERE (state = 1 AND expires_at_ms <= ?1) OR (state = 0 AND updated_at_ms <= ?2)",
            )?;
            let rows = stmt
                .query_map(
                    params![
                        now_ms as i64,
                        now_ms.saturating_sub(BLOB_STAGING_IDLE_MS) as i64
                    ],
                    |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?)),
                )?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows
                .into_iter()
                .filter_map(|(route_id, cipher_hash)| {
                    Some((route_id.try_into().ok()?, cipher_hash.try_into().ok()?))
                })
                .collect())
        }) {
            Ok(due) => due,
            Err(err) => {
                tracing::warn!(error = ?err, "blob purge could not read the index; retried at the next tick");
                return;
            }
        };
        for (route_id, cipher_hash) in due {
            if let Err(err) = self.remove(&route_id, &cipher_hash, true) {
                tracing::warn!(error = ?err, "blob purge failed for one blob; retried at the next tick");
            }
        }
    }

    /// Close what a crash left open (spec §3.4): deletes and releases
    /// only, never a repair.
    pub fn reconcile(&self) -> Result<(), BlobFailure> {
        // staging/<route>/<hash>: a directory the index does not hold as a
        // staging record goes, whatever else is in it.
        for route in entries(&self.staging_dir)? {
            for blob in entries(&route)? {
                let keep = match (key_of(&route), key_of(&blob)) {
                    (Some(route_id), Some(cipher_hash)) => self.with_index(|index| {
                        Ok(Self::record(index, &route_id, &cipher_hash)?
                            .is_some_and(|record| record.state == STAGING))
                    }),
                    _ => Ok(false),
                };
                if keep != Ok(true) {
                    remove_dir(&blob)?;
                }
            }
        }
        // The index against the directories.
        let rows: Vec<([u8; 32], [u8; 32], u8, u32)> = self.with_index(|index| {
            let mut stmt =
                index.prepare("SELECT route_id, cipher_hash, state, chunk_count FROM blobs")?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, Vec<u8>>(0)?,
                        row.get::<_, Vec<u8>>(1)?,
                        row.get::<_, i64>(2)? as u8,
                        row.get::<_, i64>(3)? as u32,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows
                .into_iter()
                .filter_map(|(route_id, cipher_hash, state, chunk_count)| {
                    Some((
                        route_id.try_into().ok()?,
                        cipher_hash.try_into().ok()?,
                        state,
                        chunk_count,
                    ))
                })
                .collect())
        })?;
        for (route_id, cipher_hash, state, chunk_count) in rows {
            let stale = if state == READY {
                !holds_chunks(&self.ready_path(&route_id, &cipher_hash), chunk_count)
            } else {
                !self.staging_path(&route_id, &cipher_hash).is_dir()
            };
            if stale {
                tracing::warn!(
                    route = %hex::encode(&route_id[..4]),
                    hash = %hex::encode(&cipher_hash[..4]),
                    "blob index and directory disagree after a crash: the record was removed"
                );
                self.remove(&route_id, &cipher_hash, false)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROUTE: [u8; 32] = [0x42; 32];
    const OTHER_ROUTE: [u8; 32] = [0x43; 32];
    const NOW: u64 = 1_800_000_000_000;
    const KIB: usize = 1024;
    const MAX_FILE: u64 = 50 * 1024 * 1024;

    struct World {
        _dir: tempfile::TempDir,
        store: BlobStore,
    }

    /// A store on a temporary directory with the two quotas and the TTL given.
    fn world(route_mb: u64, total_mb: u64, ttl_seconds: u64) -> World {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = BlobConfig {
            max_route_size_mb: route_mb,
            max_total_size_mb: total_mb,
            ttl_seconds,
            ..BlobConfig::default()
        };
        let store = BlobStore::at(dir.path().to_path_buf(), config.limits()).expect("store");
        World { _dir: dir, store }
    }

    /// A ciphertext of `len` bytes and its hash.
    fn cipher(len: usize, seed: u8) -> (Vec<u8>, [u8; 32]) {
        let bytes: Vec<u8> = (0..len)
            .map(|n| (n as u8).wrapping_add(seed).wrapping_mul(37))
            .collect();
        (bytes.clone(), Sha256::digest(&bytes).into())
    }

    fn chunk_of(cipher: &[u8], index: u32) -> Vec<u8> {
        let start = index as usize * BLOB_CHUNK_BYTES as usize;
        cipher[start..(start + BLOB_CHUNK_BYTES as usize).min(cipher.len())].to_vec()
    }

    fn put(
        store: &BlobStore,
        now_ms: u64,
        route: &[u8; 32],
        cipher: &[u8],
        hash: &[u8; 32],
        index: u32,
    ) -> Result<PutOutcome, BlobFailure> {
        store.put(
            now_ms,
            route,
            hash,
            cipher.len() as u64,
            BLOB_CHUNK_BYTES,
            index,
            chunk_count_of(cipher.len() as u64),
            &chunk_of(cipher, index),
        )
    }

    /// Every chunk in order; answers the last outcome.
    fn put_all(
        store: &BlobStore,
        now_ms: u64,
        route: &[u8; 32],
        cipher: &[u8],
        hash: &[u8; 32],
    ) -> Result<PutOutcome, BlobFailure> {
        let mut last = None;
        for index in 0..chunk_count_of(cipher.len() as u64) {
            last = Some(put(store, now_ms, route, cipher, hash, index)?);
        }
        Ok(last.expect("at least one chunk"))
    }

    #[test]
    fn chunks_land_out_of_order_and_the_last_one_promotes() {
        let world = world(200, 2048, 86_400);
        let store = &world.store;
        let (cipher, hash) = cipher(2 * BLOB_CHUNK_BYTES as usize + 1000, 1);
        assert_eq!(chunk_count_of(cipher.len() as u64), 3);
        let late = put(store, NOW, &ROUTE, &cipher, &hash, 2).expect("put");
        assert_eq!(
            (late.received, late.complete, late.expires_at_ms),
            (1, false, 0)
        );
        let head = store.head(NOW, &ROUTE, &hash).expect("head");
        assert_eq!(
            (head.found, head.complete, head.missing.clone()),
            (true, false, vec![0, 1])
        );
        assert_eq!(
            store.get(NOW, &ROUTE, &hash, 2),
            Err(BlobError::NotFound.into()),
            "a staging blob cannot be read yet"
        );
        put(store, NOW, &ROUTE, &cipher, &hash, 0).expect("put");
        let last = put(store, NOW + 5, &ROUTE, &cipher, &hash, 1).expect("put");
        assert_eq!(
            last,
            PutOutcome {
                received: 3,
                complete: true,
                expires_at_ms: NOW + 5 + 86_400_000
            }
        );
        for index in 0..3 {
            assert_eq!(
                store.get(NOW, &ROUTE, &hash, index).expect("get"),
                chunk_of(&cipher, index),
                "chunk {index}"
            );
        }
        assert!(
            !store.staging_path(&ROUTE, &hash).exists(),
            "the directory left staging"
        );
        assert!(store.ready_path(&ROUTE, &hash).is_dir());
        let snap = store.snapshot();
        assert_eq!(
            (snap.bytes, snap.ready_count, snap.staging_count),
            (cipher.len() as u64, 1, 0)
        );
        assert_eq!((snap.puts_total, snap.gets_total), (3, 3));
    }

    /// Review Focus 3.
    #[test]
    fn a_replayed_put_on_a_promoted_blob_answers_complete_without_writing() {
        let world = world(200, 2048, 86_400);
        let store = &world.store;
        let (cipher, hash) = cipher(1000, 2);
        assert!(
            put(store, NOW, &ROUTE, &cipher, &hash, 0)
                .expect("put")
                .complete
        );
        // What is on disk now must stay: a replay does not touch it.
        let on_disk = store.ready_path(&ROUTE, &hash).join(chunk_file(0));
        std::fs::write(&on_disk, b"replaced after promotion").expect("write");
        let replay = put(store, NOW + 1, &ROUTE, &cipher, &hash, 0).expect("replay");
        assert_eq!(
            (replay.received, replay.complete, replay.expires_at_ms),
            (1, true, NOW + 86_400_000)
        );
        assert_eq!(
            std::fs::read_to_string(&on_disk).expect("read"),
            "replaced after promotion",
            "the chunk was not written again"
        );
    }

    #[test]
    fn a_hash_mismatch_removes_the_record_and_releases_the_quota() {
        let world = world(1, 1, 86_400);
        let store = &world.store;
        let (payload, _real) = cipher(600 * KIB, 3);
        let wrong: [u8; 32] = [9; 32];
        assert_eq!(
            put_all(store, NOW, &ROUTE, &payload, &wrong),
            Err(BlobError::HashMismatch.into())
        );
        assert!(!store.head(NOW, &ROUTE, &wrong).expect("head").found);
        assert!(!store.staging_path(&ROUTE, &wrong).exists());
        assert_eq!(store.snapshot().bytes, 0, "the reservation went back");
        assert_eq!(store.snapshot().hash_mismatch_total, 1);
        // The same route now fits what the leftover would have refused.
        let (fits, hash) = cipher(900 * KIB, 4);
        assert!(
            put_all(store, NOW, &ROUTE, &fits, &hash)
                .expect("put")
                .complete
        );
    }

    #[test]
    fn the_route_and_the_total_quota_are_reserved_by_the_first_chunk() {
        let world = world(1, 1, 86_400);
        let store = &world.store;
        let (first, first_hash) = cipher(600 * KIB, 5);
        put(store, NOW, &ROUTE, &first, &first_hash, 0).expect("first chunk");
        let (second, second_hash) = cipher(600 * KIB, 6);
        assert_eq!(
            put(store, NOW, &ROUTE, &second, &second_hash, 0),
            Err(BlobError::QuotaExceeded.into()),
            "the route holds 1 MB"
        );
        assert_eq!(
            put(store, NOW, &OTHER_ROUTE, &second, &second_hash, 0),
            Err(BlobError::QuotaExceeded.into()),
            "the relay holds 1 MB in total"
        );
        assert_eq!(BlobError::QuotaExceeded.code(), 5004);
        assert!(BlobError::QuotaExceeded.retryable());
        let snap = store.snapshot();
        assert_eq!(
            (snap.rejected_quota_total, snap.bytes),
            (2, 600 * KIB as u64)
        );
    }

    #[test]
    fn a_put_that_disagrees_with_the_record_is_invalid() {
        let world = world(200, 2048, 86_400);
        let store = &world.store;
        let (cipher, hash) = cipher(300 * KIB, 7);
        put(store, NOW, &ROUTE, &cipher, &hash, 0).expect("put");
        let result = store.put(
            NOW,
            &ROUTE,
            &hash,
            400 * KIB as u64,
            BLOB_CHUNK_BYTES,
            0,
            2,
            &chunk_of(&cipher, 0),
        );
        assert_eq!(
            result,
            Err(BlobError::InvalidRequest.into()),
            "cipher_size changed mid-upload"
        );
    }

    /// One `check_put_params` case: hash, size, chunk size, index, count, len, answer.
    type PutParamsCase<'a> = (&'a [u8], u64, u32, u32, u32, usize, BlobError);

    #[test]
    fn put_parameters_are_checked_before_anything_is_written() {
        let (_cipher, hash) = cipher(1000, 8);
        let ok = check_put_params(&hash, 1000, BLOB_CHUNK_BYTES, 0, 1, 1000, MAX_FILE);
        assert_eq!(ok, Ok(()));
        let cases: [PutParamsCase<'_>; 7] = [
            (
                &hash[..31],
                1000,
                BLOB_CHUNK_BYTES,
                0,
                1,
                1000,
                BlobError::InvalidRequest,
            ),
            (&hash, 1000, 1000, 0, 1, 1000, BlobError::InvalidRequest),
            (
                &hash,
                0,
                BLOB_CHUNK_BYTES,
                0,
                0,
                0,
                BlobError::InvalidRequest,
            ),
            (
                &hash,
                MAX_FILE + 1,
                BLOB_CHUNK_BYTES,
                0,
                chunk_count_of(MAX_FILE + 1),
                BLOB_CHUNK_BYTES as usize,
                BlobError::TooLarge,
            ),
            (
                &hash,
                1000,
                BLOB_CHUNK_BYTES,
                0,
                2,
                1000,
                BlobError::InvalidRequest,
            ),
            (
                &hash,
                1000,
                BLOB_CHUNK_BYTES,
                1,
                1,
                1000,
                BlobError::InvalidRequest,
            ),
            (
                &hash,
                1000,
                BLOB_CHUNK_BYTES,
                0,
                1,
                999,
                BlobError::InvalidRequest,
            ),
        ];
        for (cipher_hash, cipher_size, chunk_size, chunk_index, chunk_count, chunk_len, want) in
            cases
        {
            assert_eq!(
                check_put_params(cipher_hash, cipher_size, chunk_size, chunk_index, chunk_count, chunk_len, MAX_FILE),
                Err(want),
                "hash {} bytes, size {cipher_size}, chunk_size {chunk_size}, index {chunk_index}, count {chunk_count}, len {chunk_len}",
                cipher_hash.len()
            );
        }
    }

    #[test]
    fn expired_ready_and_idle_staging_blobs_are_swept() {
        let world = world(200, 2048, 3600);
        let store = &world.store;
        let (ready, ready_hash) = cipher(300 * KIB, 9);
        put_all(store, NOW, &ROUTE, &ready, &ready_hash).expect("put");
        let (stale, stale_hash) = cipher(300 * KIB, 10);
        put(store, NOW, &ROUTE, &stale, &stale_hash, 0).expect("put");
        let hour = NOW + 3_600_000;
        assert_eq!(
            store.get(hour, &ROUTE, &ready_hash, 0),
            Err(BlobError::Expired.into()),
            "expired, not swept yet"
        );
        store.purge(hour);
        assert!(!store.head(hour, &ROUTE, &ready_hash).expect("head").found);
        assert!(
            !store.head(hour, &ROUTE, &stale_hash).expect("head").found,
            "idle for an hour"
        );
        assert!(!store.ready_path(&ROUTE, &ready_hash).exists());
        let snap = store.snapshot();
        assert_eq!(
            (
                snap.bytes,
                snap.expired_deleted_total,
                snap.expired_bytes_total
            ),
            (0, 1, 300 * KIB as u64)
        );
    }

    #[test]
    fn reconcile_removes_what_the_index_and_the_directories_disagree_on() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store =
            BlobStore::at(dir.path().to_path_buf(), BlobConfig::default().limits()).expect("store");
        let (kept, hash) = cipher(300 * KIB, 11);
        put_all(&store, NOW, &ROUTE, &kept, &hash).expect("put");
        // A promotion cut between the record and the rename.
        let (ready, ready_hash) = cipher(300 * KIB, 12);
        put_all(&store, NOW, &OTHER_ROUTE, &ready, &ready_hash).expect("put");
        std::fs::remove_dir_all(store.ready_path(&OTHER_ROUTE, &ready_hash)).expect("remove");
        // A staging record whose directory never got written.
        let (lost, lost_hash) = cipher(300 * KIB, 13);
        put(&store, NOW, &ROUTE, &lost, &lost_hash, 0).expect("put");
        std::fs::remove_dir_all(store.staging_path(&ROUTE, &lost_hash)).expect("remove");
        // A directory the index knows nothing about.
        let orphan = store.staging_dir.join("ab").join("cd");
        std::fs::create_dir_all(&orphan).expect("mkdir");
        std::fs::write(orphan.join("00000000"), b"stray").expect("write");
        assert_eq!(store.snapshot().bytes, 900 * KIB as u64);

        store.reconcile().expect("reconcile");

        assert!(
            store.ready_path(&ROUTE, &hash).is_dir(),
            "an intact blob stays"
        );
        assert!(store.head(NOW, &ROUTE, &hash).expect("head").found);
        assert!(
            !store
                .head(NOW, &OTHER_ROUTE, &ready_hash)
                .expect("head")
                .found,
            "a ready record without its directory goes"
        );
        assert!(
            !store.head(NOW, &ROUTE, &lost_hash).expect("head").found,
            "a staging record without its directory goes"
        );
        assert!(!orphan.exists(), "a directory without a record goes");
        assert_eq!(store.snapshot().bytes, 300 * KIB as u64);
    }

    #[test]
    fn a_ready_directory_missing_a_chunk_takes_its_record_along() {
        let world = world(200, 2048, 86_400);
        let store = &world.store;
        let (cipher, hash) = cipher(300 * KIB, 14);
        put_all(store, NOW, &ROUTE, &cipher, &hash).expect("put");
        std::fs::remove_file(store.ready_path(&ROUTE, &hash).join(chunk_file(1))).expect("remove");

        store.reconcile().expect("reconcile");

        assert!(!store.head(NOW, &ROUTE, &hash).expect("head").found);
        assert_eq!(store.snapshot().bytes, 0);
    }

    #[test]
    fn a_failed_first_chunk_leaves_a_record_the_idle_sweep_removes() {
        let world = world(1, 1, 86_400);
        let store = &world.store;
        let (cipher, hash) = cipher(300 * KIB, 15);
        // A file where the route's staging directory should be.
        std::fs::write(
            store.staging_dir.join(hex::encode(ROUTE)),
            b"not a directory",
        )
        .expect("write");
        let result = put(store, NOW, &ROUTE, &cipher, &hash, 0);
        assert!(
            matches!(result, Err(BlobFailure::Local(_))),
            "a disk failure is not a protocol refusal: {result:?}"
        );
        assert_eq!(
            store.snapshot().bytes,
            300 * KIB as u64,
            "the first chunk reserved the size"
        );
        let hour = NOW + BLOB_STAGING_IDLE_MS;
        store.purge(hour);
        assert_eq!(
            store.snapshot().bytes,
            0,
            "the idle staging sweep gives it back"
        );
    }

    #[test]
    fn blob_errors_carry_the_codes_and_names_of_the_spec() {
        let table = [
            (BlobError::Disabled, 5001, "OCN_5001_BLOB_DISABLED", false),
            (BlobError::NotFound, 5002, "OCN_5002_BLOB_NOT_FOUND", false),
            (BlobError::Expired, 5003, "OCN_5003_BLOB_EXPIRED", false),
            (
                BlobError::QuotaExceeded,
                5004,
                "OCN_5004_BLOB_QUOTA_EXCEEDED",
                true,
            ),
            (BlobError::TooLarge, 5005, "OCN_5005_BLOB_TOO_LARGE", false),
            (
                BlobError::InvalidRequest,
                5006,
                "OCN_5006_BLOB_INVALID_REQUEST",
                false,
            ),
            (BlobError::Busy, 5007, "OCN_5007_BLOB_BUSY", true),
            (
                BlobError::HashMismatch,
                5008,
                "OCN_5008_BLOB_HASH_MISMATCH",
                false,
            ),
        ];
        assert_eq!(table.len(), BlobError::ALL.len());
        for (err, code, name, retryable) in table {
            assert_eq!(err.code(), code);
            assert_eq!(err.name(), name);
            assert_eq!(err.retryable(), retryable);
            if err != BlobError::Busy {
                assert_eq!(err.retry_after_ms(), 0, "only Busy asks for a pause");
            }
        }
        assert_eq!(BlobError::Busy.retry_after_ms(), 500);
    }

    /// Ruling P3: a disk failure is answered, under a code the client does not retry.
    #[test]
    fn a_local_disk_failure_answers_a_code_the_client_does_not_retry() {
        let err = BlobFailure::Local("/data/blobs/ready: permission denied".to_string()).proto();
        assert_eq!(
            (err.code, err.retryable, err.retry_after_ms),
            (3001, false, 0)
        );
        assert!(
            !err.message.contains("permission"),
            "the path stays out of the wire message"
        );
        let busy = BlobFailure::from(BlobError::Busy).proto();
        assert_eq!(
            (busy.code, busy.retryable, busy.retry_after_ms),
            (5007, true, 500)
        );
    }
}
