use std::collections::HashMap;
use std::collections::HashSet;
use std::fs::OpenOptions;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use crate::schema;
use crate::StoreError;

/// M3.6.4 cache quota caps (spec §3.2, docs/03 §3.1). Plain bytes; the
/// config layer converts its MB fields via `limits_config`.
#[derive(Debug, Clone, Copy)]
pub struct QuotaCaps {
    pub max_route_bytes: u64,
    pub max_total_bytes: u64,
}

/// Cross-thread eviction counters (M3.6.4 §6 observability): the store
/// writer thread increments; the admin snapshot reads. Shared as Arc pair
/// so a store rebuilt on restart can keep accumulating on the same totals.
#[derive(Clone)]
pub struct EvictionCounters {
    pub messages: Arc<AtomicU64>,
    pub bytes: Arc<AtomicU64>,
    /// M3.6.5 spec §4.1: live cache size in bytes. Recomputed (not
    /// incremented) at the write-transaction close point, after purge,
    /// and seeded from disk at quota install — increments would drift
    /// across the three paths that change the total.
    pub cached_bytes_total: Arc<AtomicU64>,
}

impl EvictionCounters {
    pub fn new() -> Self {
        EvictionCounters {
            messages: Arc::new(AtomicU64::new(0)),
            bytes: Arc::new(AtomicU64::new(0)),
            cached_bytes_total: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl Default for EvictionCounters {
    fn default() -> Self {
        Self::new()
    }
}

pub const MAX_SYNC_MESSAGES: u32 = 100;
pub const MAX_SYNC_BYTES: u32 = 1_048_576;
const SYNC_SCAN_BUDGET_ROWS: usize = 1_000;
const SYNC_SCAN_BUDGET_BYTES: usize = 4 * 1_048_576;

pub const MAX_RANGE_SYNC_BREAKPOINTS: usize = 1024;
pub const RANGE_SYNC_BREAKPOINT_TTL_MS: u64 = 86_400_000;

/// Requester-side Range Sync breakpoint (docs/09 §2.1). `peer_id` is the
/// stable PeerId of the peer's Relay; both H and next_scan_sequence are
/// **responder**-local sequence numbers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeSyncBreakpoint {
    pub peer_id: Vec<u8>,
    pub route_id: [u8; 32],
    pub sync_id: [u8; 16],
    pub high_watermark: u64,
    pub next_scan_sequence: u64,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewMessage {
    pub message_id: [u8; 32],
    pub route_id: [u8; 32],
    pub topic_id: String,
    pub sender_peer_id: Vec<u8>,
    pub epoch: u64,
    pub message_type: i32,
    pub envelope_bytes: Vec<u8>,
    pub created_at_ms: u64,
    pub received_at_ms: u64,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InsertOutcome {
    Inserted { local_sequence: u64 },
    /// `local_sequence` is `None` only if the stored row cannot be read back (UNKNOWN_SEQUENCE).
    Duplicate { local_sequence: Option<u64> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredMessage {
    pub local_sequence: u64,
    pub message_id: [u8; 32],
    pub envelope_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncPage {
    pub items: Vec<StoredMessage>,
    pub next_local_sequence: u64,
    pub has_more: bool,
    pub cache_gap: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncSnapshot {
    pub high_watermark: u64,
    pub purged_max_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreSyncPage {
    pub items: Vec<StoredMessage>,
    pub next_scan_sequence: u64,
    pub high_watermark: u64,
    pub has_more: bool,
    pub cache_gap: bool,
    pub gap_through_sequence: Option<u64>,
    pub sync_complete: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RouteStats {
    pub cached_msg_count: u64,
    pub cached_bytes: u64,
    pub purged_max_seq: u64,
}

pub struct RelayStore {
    conn: Connection,
    /// `None` (the default) disables quota eviction entirely: every
    /// pre-M3.6.4 caller and test keeps its exact behavior. Set once via
    /// `set_quota_caps` before `StoreWriter::spawn`.
    quota: Option<(QuotaCaps, EvictionCounters)>,
}

#[cfg(unix)]
fn ensure_owner_only_file(path: &Path) -> Result<(), StoreError> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    if !path.exists() {
        OpenOptions::new().create_new(true).write(true).mode(0o600).open(path)?;
    }
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(not(unix))]
fn ensure_owner_only_file(path: &Path) -> Result<(), StoreError> {
    if !path.exists() {
        OpenOptions::new().create_new(true).write(true).open(path)?;
    }
    Ok(())
}

fn blob32(value: Vec<u8>, column: usize) -> rusqlite::Result<[u8; 32]> {
    value.as_slice().try_into().map_err(|_| {
        rusqlite::Error::InvalidColumnType(column, "message_id".into(), rusqlite::types::Type::Blob)
    })
}

impl RelayStore {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        ensure_owner_only_file(path)?;
        let conn = Connection::open(path)?;
        schema::init(&conn)?;
        Ok(Self { conn, quota: None })
    }

    /// Open an already-initialized relay database for read-only Sync / RangeSync
    /// queries: skips `chmod`, DDL, and the `relay_meta` write transaction so
    /// concurrent reads never contend with `StoreWriter`'s WAL write lock.
    pub fn open_readonly(path: &Path) -> Result<Self, StoreError> {
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path, flags)?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        Ok(Self { conn, quota: None })
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        schema::init(&conn)?;
        Ok(Self { conn, quota: None })
    }

    /// Install the quota caps and eviction counters. Call once before
    /// `StoreWriter::spawn`; afterwards every insert transaction ends with a
    /// quota enforcement pass. `None` until then = no eviction.
    ///
    /// M3.6.5 spec §4.1: seeds `cached_bytes_total` from the on-disk SUM so
    /// a restart on an existing relay.db reports the true cache size before
    /// the first write transaction.
    pub fn set_quota_caps(&mut self, caps: QuotaCaps, counters: EvictionCounters) -> Result<(), StoreError> {
        let total: u64 = self.conn.query_row(
            "SELECT COALESCE(SUM(cached_bytes), 0) FROM routes",
            [],
            |row| row.get(0),
        )?;
        counters.cached_bytes_total.store(total, Ordering::Relaxed);
        self.quota = Some((caps, counters));
        Ok(())
    }

    pub fn journal_mode(&self) -> Result<String, StoreError> {
        Ok(self.conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?)
    }

    pub fn current_high_watermark(&self) -> Result<u64, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT u64_value FROM relay_meta WHERE key = 'max_local_sequence'",
                [],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0))
    }


    pub fn begin_sync_snapshot(
        &self,
        route_id: &[u8; 32],
        _now_ms: u64,
    ) -> Result<SyncSnapshot, StoreError> {
        let high_watermark = self.current_high_watermark()?;
        let purged_max_seq = self.route_stats(route_id)?.purged_max_seq;
        Ok(SyncSnapshot {
            high_watermark,
            purged_max_seq,
        })
    }

    pub fn read_sync_page(
        &self,
        route_id: &[u8; 32],
        after_sequence: u64,
        high_watermark: u64,
        max_messages: u32,
        max_bytes: u32,
        now_ms: u64,
    ) -> Result<StoreSyncPage, StoreError> {
        let current_high_watermark = self.current_high_watermark()?;
        if high_watermark > current_high_watermark || after_sequence > high_watermark || max_bytes == 0 {
            return Err(StoreError::InvalidCursor);
        }
        let limit = max_messages.clamp(1, MAX_SYNC_MESSAGES) as usize;
        let byte_limit = u64::from(max_bytes.min(MAX_SYNC_BYTES));
        let tx = self.conn.unchecked_transaction()?;
        let purged_max_seq: u64 = tx
            .query_row(
                "SELECT COALESCE(purged_max_seq, 0) FROM routes WHERE route_id = ?1",
                params![route_id.as_slice()],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0);
        let cache_gap = purged_max_seq > after_sequence && purged_max_seq <= high_watermark;
        let gap_through_sequence = cache_gap.then_some(purged_max_seq);

        let mut stmt = tx.prepare(
            "SELECT local_sequence, message_id, envelope_bytes, expires_at_ms
             FROM messages
             WHERE route_id = ?1 AND local_sequence > ?2 AND local_sequence <= ?3
             ORDER BY local_sequence ASC
             LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            route_id.as_slice(),
            after_sequence,
            high_watermark,
            (SYNC_SCAN_BUDGET_ROWS + 1) as i64,
        ])?;

        let mut items = Vec::new();
        let mut next_scan_sequence = after_sequence;
        let mut returned_bytes = 0u64;
        let mut scanned_rows = 0usize;
        let mut scanned_bytes = 0usize;
        let mut has_more = false;

        while let Some(row) = rows.next()? {
            if scanned_rows >= SYNC_SCAN_BUDGET_ROWS {
                has_more = true;
                break;
            }
            let sequence = row.get::<_, u64>(0)?;
            let message_id = blob32(row.get(1)?, 1)?;
            let envelope_bytes = row.get::<_, Vec<u8>>(2)?;
            let expires_at_ms = row.get::<_, u64>(3)?;
            if scanned_bytes.saturating_add(envelope_bytes.len()) > SYNC_SCAN_BUDGET_BYTES {
                has_more = true;
                break;
            }
            scanned_rows += 1;
            scanned_bytes = scanned_bytes.saturating_add(envelope_bytes.len());

            if expires_at_ms <= now_ms {
                next_scan_sequence = sequence;
                continue;
            }

            let item_bytes = envelope_bytes.len() as u64;
            let exceeds_count = items.len() >= limit;
            let exceeds_bytes = returned_bytes.saturating_add(item_bytes) > byte_limit;
            // Limit checks happen BEFORE cursor advancement. Only filtered or
            // successfully returned rows may move next_scan_sequence, otherwise
            // the first message of the following page is silently skipped.
            if exceeds_count || exceeds_bytes {
                if items.is_empty() {
                    return Err(StoreError::InvalidCursor);
                }
                has_more = true;
                break;
            }

            returned_bytes = returned_bytes.saturating_add(item_bytes);
            next_scan_sequence = sequence;
            items.push(StoredMessage {
                local_sequence: sequence,
                message_id,
                envelope_bytes,
            });
        }
        drop(rows);
        drop(stmt);

        if !has_more {
            next_scan_sequence = high_watermark;
        }
        let sync_complete = !has_more && next_scan_sequence >= high_watermark;
        tx.commit()?;
        Ok(StoreSyncPage {
            items,
            next_scan_sequence,
            high_watermark,
            has_more,
            cache_gap,
            gap_through_sequence,
            sync_complete,
        })
    }


    pub fn read_range_sync_page(
        &self,
        route_id: &[u8; 32],
        window_start_ms: u64,
        window_end_ms: u64,
        known_message_ids: &[[u8; 32]],
        after_sequence: u64,
        high_watermark: u64,
        max_messages: u32,
        max_bytes: u32,
        now_ms: u64,
    ) -> Result<StoreSyncPage, StoreError> {
        // A too-large MessageID set is a resource-limit violation (OCN_4006),
        // not a cursor violation (OCN_4004).
        if known_message_ids.len() > 256 {
            return Err(StoreError::SyncLimitExceeded);
        }
        if window_start_ms > window_end_ms
            || max_bytes == 0
            || high_watermark > self.current_high_watermark()?
            || after_sequence > high_watermark
        {
            return Err(StoreError::InvalidCursor);
        }
        let known: HashSet<[u8; 32]> = known_message_ids.iter().copied().collect();
        let limit = max_messages.clamp(1, MAX_SYNC_MESSAGES) as usize;
        let byte_limit = u64::from(max_bytes.min(MAX_SYNC_BYTES));
        let tx = self.conn.unchecked_transaction()?;
        let purged_max_seq: u64 = tx
            .query_row(
                "SELECT COALESCE(purged_max_seq, 0) FROM routes WHERE route_id = ?1",
                params![route_id.as_slice()],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0);
        let cache_gap = purged_max_seq > after_sequence && purged_max_seq <= high_watermark;
        let gap_through_sequence = cache_gap.then_some(purged_max_seq);
        let mut stmt = tx.prepare(
            "SELECT local_sequence, message_id, envelope_bytes, created_at_ms, expires_at_ms
             FROM messages
             WHERE route_id = ?1 AND local_sequence > ?2 AND local_sequence <= ?3
               AND created_at_ms >= ?4 AND created_at_ms <= ?5
             ORDER BY local_sequence ASC
             LIMIT ?6",
        )?;
        let mut rows = stmt.query(params![
            route_id.as_slice(), after_sequence, high_watermark,
            window_start_ms, window_end_ms, (SYNC_SCAN_BUDGET_ROWS + 1) as i64,
        ])?;
        let mut items = Vec::new();
        let mut next_scan_sequence = after_sequence;
        let mut returned_bytes = 0u64;
        let mut scanned_rows = 0usize;
        let mut scanned_bytes = 0usize;
        let mut has_more = false;
        while let Some(row) = rows.next()? {
            if scanned_rows >= SYNC_SCAN_BUDGET_ROWS {
                has_more = true;
                break;
            }
            let sequence = row.get::<_, u64>(0)?;
            let message_id = blob32(row.get(1)?, 1)?;
            let envelope_bytes = row.get::<_, Vec<u8>>(2)?;
            let _created_at_ms = row.get::<_, u64>(3)?;
            let expires_at_ms = row.get::<_, u64>(4)?;
            if scanned_bytes.saturating_add(envelope_bytes.len()) > SYNC_SCAN_BUDGET_BYTES {
                has_more = true;
                break;
            }
            scanned_rows += 1;
            scanned_bytes = scanned_bytes.saturating_add(envelope_bytes.len());
            if expires_at_ms <= now_ms || known.contains(&message_id) {
                // Filtered rows are consumed: advancing here is safe.
                next_scan_sequence = sequence;
                continue;
            }
            let item_bytes = envelope_bytes.len() as u64;
            if items.len() >= limit || returned_bytes.saturating_add(item_bytes) > byte_limit {
                // Do NOT advance the cursor for a row that was never returned.
                // Advancing here used to skip the first message of the next page.
                if items.is_empty() {
                    // A single oversized message cannot fit any page: reject instead
                    // of returning an empty page that the requester would retry forever.
                    return Err(StoreError::SyncLimitExceeded);
                }
                has_more = true;
                break;
            }
            returned_bytes += item_bytes;
            next_scan_sequence = sequence;
            items.push(StoredMessage { local_sequence: sequence, message_id, envelope_bytes });
        }
        drop(rows);
        drop(stmt);
        if !has_more {
            next_scan_sequence = high_watermark;
        }
        let sync_complete = !has_more && next_scan_sequence >= high_watermark;
        tx.commit()?;
        Ok(StoreSyncPage {
            items,
            next_scan_sequence,
            high_watermark,
            has_more,
            cache_gap,
            gap_through_sequence,
            sync_complete,
        })
    }

    pub fn insert_batch(&mut self, msgs: &[NewMessage]) -> Result<Vec<InsertOutcome>, StoreError> {
        // Copy out before the tx borrow: the quota pair rides along as a
        // plain parameter so both insert entry points share one choke point.
        let quota = self.quota.clone();
        let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let outcomes = Self::insert_batch_tx(&tx, msgs, quota.as_ref())?;
        tx.commit()?;
        Ok(outcomes)
    }

    /// The original insert_batch loop body moved verbatim (INSERT OR
    /// IGNORE + Duplicate read-back + relay_meta watermark + routes
    /// aggregation), no behavior change. M3.6.4: quota enforcement runs
    /// as the LAST statement, inside the same transaction.
    fn insert_batch_tx(
        tx: &rusqlite::Transaction,
        msgs: &[NewMessage],
        quota: Option<&(QuotaCaps, EvictionCounters)>,
    ) -> Result<Vec<InsertOutcome>, StoreError> {
        let mut outcomes = Vec::with_capacity(msgs.len());

        for msg in msgs {
            let payload_size = msg.envelope_bytes.len() as u64;
            let changed = tx.execute(
                "INSERT OR IGNORE INTO messages
                    (message_id, route_id, sender_peer_id, epoch, message_type, envelope_bytes,
                     payload_size, created_at_ms, received_at_ms, expires_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    msg.message_id.as_slice(),
                    msg.route_id.as_slice(),
                    msg.sender_peer_id.as_slice(),
                    msg.epoch,
                    msg.message_type,
                    msg.envelope_bytes.as_slice(),
                    payload_size,
                    msg.created_at_ms,
                    msg.received_at_ms,
                    msg.expires_at_ms,
                ],
            )?;

            if changed == 0 {
                let local_sequence = tx
                    .query_row(
                        "SELECT local_sequence FROM messages WHERE message_id = ?1",
                        params![msg.message_id.as_slice()],
                        |row| row.get::<_, u64>(0),
                    )
                    .optional()?;
                outcomes.push(InsertOutcome::Duplicate { local_sequence });
                continue;
            }

            let local_sequence = tx.last_insert_rowid() as u64;
            tx.execute(
                "INSERT INTO relay_meta(key, u64_value) VALUES ('max_local_sequence', ?1)
                 ON CONFLICT(key) DO UPDATE SET u64_value = MAX(u64_value, excluded.u64_value)",
                params![local_sequence],
            )?;
            tx.execute(
                "INSERT INTO routes
                    (route_id, topic_id, status, cached_bytes, cached_msg_count, purged_max_seq,
                     last_activity_ms, expires_at_ms)
                 VALUES (?1, ?2, 1, ?3, 1, 0, ?4, ?5)
                 ON CONFLICT(route_id) DO UPDATE SET
                    cached_bytes = cached_bytes + excluded.cached_bytes,
                    cached_msg_count = cached_msg_count + 1,
                    last_activity_ms = MAX(last_activity_ms, excluded.last_activity_ms),
                    expires_at_ms = MAX(expires_at_ms, excluded.expires_at_ms),
                    status = 1",
                params![
                    msg.route_id.as_slice(),
                    msg.topic_id,
                    payload_size,
                    msg.received_at_ms,
                    msg.expires_at_ms,
                ],
            )?;
            outcomes.push(InsertOutcome::Inserted { local_sequence });
        }

        if let Some((caps, counters)) = quota {
            Self::enforce_quotas_tx(tx, *caps, counters)?;
        }
        // M3.6.5 spec §4.1: recompute (never increment) the shared cache-size
        // gauge after quota enforcement, inside the same transaction — TTL
        // purge, quota eviction and inserts all move the total.
        if let Some((_, counters)) = quota {
            let total: u64 = tx.query_row(
                "SELECT COALESCE(SUM(cached_bytes), 0) FROM routes",
                [],
                |row| row.get(0),
            )?;
            counters.cached_bytes_total.store(total, Ordering::Relaxed);
        }
        Ok(outcomes)
    }

    /// M3.6.4 quota enforcement (spec §3.2–3.3). Runs inside the insert
    /// transaction so outcomes and eviction commit atomically: a page under
    /// quota pressure completes with per-row outcomes and the eviction is
    /// visible only together with its rows (freeze boundary: never reject a
    /// whole page — OCN_4003 interception happens earlier, in on_submit).
    ///
    /// Keep-newest invariant: both candidate queries bound with
    /// `local_sequence < MAX(local_sequence)`, so the newest message of any
    /// route is never an eviction candidate and a just-inserted row always
    /// survives its own transaction (R2 receipt integrity).
    fn enforce_quotas_tx(
        tx: &rusqlite::Transaction,
        caps: QuotaCaps,
        counters: &EvictionCounters,
    ) -> Result<(), StoreError> {
        // Route-level: only routes already over cap enter the loop; no
        // full-table messages scan.
        let mut stmt = tx.prepare(
            "SELECT route_id, cached_bytes FROM routes WHERE cached_bytes > ?1",
        )?;
        let over_routes = stmt
            .query_map(params![caps.max_route_bytes], |row| {
                let route_id: Vec<u8> = row.get(0)?;
                let cached_bytes: u64 = row.get(1)?;
                Ok((route_id, cached_bytes))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        for (route_id, cached_bytes) in over_routes {
            let excess = cached_bytes.saturating_sub(caps.max_route_bytes);
            let (count, bytes) = Self::evict_route_bytes(tx, &route_id, excess)?;
            counters.messages.fetch_add(count, Ordering::Relaxed);
            counters.bytes.fetch_add(bytes, Ordering::Relaxed);
        }

        // Global-level: oldest-first ACROSS routes until SUM(cached_bytes)
        // fits. The global keep-newest bound keeps the newest row of the
        // store; per-route bookkeeping stays exact via the shared helper.
        let total: u64 = tx.query_row(
            "SELECT COALESCE(SUM(cached_bytes), 0) FROM routes",
            [],
            |row| row.get(0),
        )?;
        if total > caps.max_total_bytes {
            let excess = total - caps.max_total_bytes;
            let (count, bytes) = Self::evict_global_bytes(tx, excess)?;
            counters.messages.fetch_add(count, Ordering::Relaxed);
            counters.bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Evict the oldest non-newest rows of one route until at least
    /// `excess_bytes` of payload_size is removed. Returns (count, bytes).
    fn evict_route_bytes(
        tx: &rusqlite::Transaction,
        route_id: &[u8],
        excess_bytes: u64,
    ) -> Result<(u64, u64), StoreError> {
        let mut stmt = tx.prepare(
            "SELECT local_sequence, message_id, payload_size FROM messages
             WHERE route_id = ?1
               AND local_sequence < (SELECT MAX(local_sequence) FROM messages WHERE route_id = ?1)
             ORDER BY local_sequence ASC",
        )?;
        let mut rows = stmt.query(params![route_id])?;
        let mut selected: Vec<(u64, Vec<u8>, u64)> = Vec::new();
        let mut accumulated = 0u64;
        while let Some(row) = rows.next()? {
            let sequence: u64 = row.get(0)?;
            let message_id: Vec<u8> = row.get(1)?;
            let size: u64 = row.get(2)?;
            selected.push((sequence, message_id, size));
            accumulated += size;
            if accumulated >= excess_bytes {
                break;
            }
        }
        drop(rows);
        drop(stmt);
        Self::delete_selected_rows(tx, route_id, &selected)
    }

    /// Global eviction: walk all rows except the store-wide newest,
    /// oldest-first across routes, until `excess_bytes` is covered; group
    /// per route so bookkeeping stays exact.
    fn evict_global_bytes(
        tx: &rusqlite::Transaction,
        excess_bytes: u64,
    ) -> Result<(u64, u64), StoreError> {
        let mut stmt = tx.prepare(
            "SELECT route_id, local_sequence, message_id, payload_size FROM messages
             WHERE local_sequence < (SELECT MAX(local_sequence) FROM messages)
             ORDER BY local_sequence ASC",
        )?;
        let mut rows = stmt.query([])?;
        let mut per_route: HashMap<Vec<u8>, Vec<(u64, Vec<u8>, u64)>> = HashMap::new();
        let mut accumulated = 0u64;
        while let Some(row) = rows.next()? {
            let route_id: Vec<u8> = row.get(0)?;
            let sequence: u64 = row.get(1)?;
            let message_id: Vec<u8> = row.get(2)?;
            let size: u64 = row.get(3)?;
            per_route.entry(route_id.clone()).or_default().push((sequence, message_id, size));
            accumulated += size;
            if accumulated >= excess_bytes {
                break;
            }
        }
        drop(rows);
        drop(stmt);
        let mut total_count = 0u64;
        let mut total_bytes = 0u64;
        for (route_id, selected) in per_route {
            let (count, bytes) = Self::delete_selected_rows(tx, &route_id, &selected)?;
            total_count += count;
            total_bytes += bytes;
        }
        Ok((total_count, total_bytes))
    }

    /// Delete the selected rows plus their receipts and roll the route row
    /// (purged_max_seq forward, cached_bytes/count down). Shared by the
    /// route-level and global-level passes.
    fn delete_selected_rows(
        tx: &rusqlite::Transaction,
        route_id: &[u8],
        selected: &[(u64, Vec<u8>, u64)],
    ) -> Result<(u64, u64), StoreError> {
        let mut count = 0u64;
        let mut bytes = 0u64;
        let mut max_deleted_seq = 0u64;
        for (sequence, message_id, size) in selected {
            tx.execute(
                "DELETE FROM messages WHERE local_sequence = ?1 AND message_id = ?2",
                params![sequence, message_id],
            )?;
            tx.execute(
                "DELETE FROM receipts WHERE message_id = ?1",
                params![message_id],
            )?;
            count += 1;
            bytes += size;
            max_deleted_seq = max_deleted_seq.max(*sequence);
        }
        if count > 0 {
            tx.execute(
                "UPDATE routes SET
                    purged_max_seq = MAX(purged_max_seq, ?2),
                    cached_bytes = MAX(0, cached_bytes - ?3),
                    cached_msg_count = MAX(0, cached_msg_count - ?4)
                 WHERE route_id = ?1",
                params![route_id, max_deleted_seq, bytes, count],
            )?;
        }
        Ok((count, bytes))
    }

    fn upsert_breakpoint_tx(
        tx: &rusqlite::Transaction,
        bp: &RangeSyncBreakpoint,
    ) -> Result<(), StoreError> {
        tx.execute(
            "INSERT INTO range_sync_breakpoints
                 (peer_id, route_id, sync_id, high_watermark, next_scan_sequence, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(peer_id, route_id) DO UPDATE SET
                 sync_id = excluded.sync_id,
                 high_watermark = excluded.high_watermark,
                 next_scan_sequence = excluded.next_scan_sequence,
                 updated_at_ms = excluded.updated_at_ms",
            params![
                bp.peer_id,
                bp.route_id.as_slice(),
                bp.sync_id.as_slice(),
                bp.high_watermark,
                bp.next_scan_sequence,
                bp.updated_at_ms
            ],
        )?;
        // The cap is enforced at the SQLite layer (docs/09 §2.3): no reliance
        // on in-memory counting, so neither reload after restart nor
        // concurrent writes can exceed it. The rowid tiebreaker makes
        // eviction deterministic when updated_at_ms values tie.
        tx.execute(
            "DELETE FROM range_sync_breakpoints WHERE rowid NOT IN (
                 SELECT rowid FROM range_sync_breakpoints
                 ORDER BY updated_at_ms DESC, rowid ASC LIMIT ?1)",
            params![MAX_RANGE_SYNC_BREAKPOINTS as i64],
        )?;
        Ok(())
    }

    /// Full page of messages plus breakpoint advance, in a single transaction
    /// (docs/09 §2.2): any insert failure rolls the whole thing back and the
    /// old breakpoint is kept. For a `sync_complete` page the breakpoint row
    /// is deleted in the same transaction rather than upserted (there is no
    /// intermediate window of "advanced first, deleted later").
    pub fn insert_batch_with_breakpoint(
        &mut self,
        msgs: &[NewMessage],
        breakpoint: &RangeSyncBreakpoint,
        sync_complete: bool,
    ) -> Result<Vec<InsertOutcome>, StoreError> {
        let quota = self.quota.clone();
        let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let outcomes = Self::insert_batch_tx(&tx, msgs, quota.as_ref())?;
        if sync_complete {
            tx.execute(
                "DELETE FROM range_sync_breakpoints WHERE peer_id = ?1 AND route_id = ?2",
                params![breakpoint.peer_id, breakpoint.route_id.as_slice()],
            )?;
        } else {
            Self::upsert_breakpoint_tx(&tx, breakpoint)?;
        }
        tx.commit()?;
        Ok(outcomes)
    }

    /// Breakpoint advance for an empty accepted page (all duplicates/expired/invalid): no messages, upsert only.
    pub fn upsert_range_sync_breakpoint(&mut self, bp: &RangeSyncBreakpoint) -> Result<(), StoreError> {
        let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::upsert_breakpoint_tx(&tx, bp)?;
        tx.commit()?;
        Ok(())
    }

    /// Startup load: filters out expired rows (expired = the old breakpoint is abandoned, not a sign that sync completed; docs/09 §2.3).
    pub fn load_range_sync_breakpoints(&self, now_ms: u64) -> Result<Vec<RangeSyncBreakpoint>, StoreError> {
        let cutoff = now_ms.saturating_sub(RANGE_SYNC_BREAKPOINT_TTL_MS);
        let mut stmt = self.conn.prepare(
            "SELECT peer_id, route_id, sync_id, high_watermark, next_scan_sequence, updated_at_ms
             FROM range_sync_breakpoints
             WHERE updated_at_ms > ?1
             ORDER BY updated_at_ms ASC",
        )?;
        let rows = stmt.query_map(params![cutoff], |row| {
            let peer_id: Vec<u8> = row.get(0)?;
            let route_id: Vec<u8> = row.get(1)?;
            let sync_id: Vec<u8> = row.get(2)?;
            Ok((peer_id, route_id, sync_id, row.get::<_, u64>(3)?, row.get::<_, u64>(4)?, row.get::<_, u64>(5)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (peer_id, route_id, sync_id, high_watermark, next_scan_sequence, updated_at_ms) = row?;
            let route_id: [u8; 32] = route_id.try_into().map_err(|_| {
                rusqlite::Error::InvalidColumnType(1, "route_id".into(), rusqlite::types::Type::Blob)
            })?;
            let sync_id: [u8; 16] = sync_id.try_into().map_err(|_| {
                rusqlite::Error::InvalidColumnType(2, "sync_id".into(), rusqlite::types::Type::Blob)
            })?;
            out.push(RangeSyncBreakpoint {
                peer_id, route_id, sync_id, high_watermark, next_scan_sequence, updated_at_ms,
            });
        }
        Ok(out)
    }

    pub fn delete_range_sync_breakpoint(&mut self, peer_id: &[u8], route_id: &[u8; 32]) -> Result<(), StoreError> {
        self.conn.execute(
            "DELETE FROM range_sync_breakpoints WHERE peer_id = ?1 AND route_id = ?2",
            params![peer_id, route_id.as_slice()],
        )?;
        Ok(())
    }

    /// Deletes all of a Peer's breakpoints after a formal Unauthorized eviction (docs/09 §2.3).
    pub fn delete_peer_range_sync_breakpoints(&mut self, peer_id: &[u8]) -> Result<u64, StoreError> {
        let changed = self.conn.execute(
            "DELETE FROM range_sync_breakpoints WHERE peer_id = ?1",
            params![peer_id],
        )? as u64;
        Ok(changed)
    }

    pub fn expire_range_sync_breakpoints(&mut self, now_ms: u64) -> Result<u64, StoreError> {
        let cutoff = now_ms.saturating_sub(RANGE_SYNC_BREAKPOINT_TTL_MS);
        let changed = self.conn.execute(
            "DELETE FROM range_sync_breakpoints WHERE updated_at_ms <= ?1",
            params![cutoff],
        )? as u64;
        Ok(changed)
    }

    pub fn run_breakpoint_op(&mut self, op: &crate::writer::BreakpointOp) -> Result<u64, StoreError> {
        match op {
            crate::writer::BreakpointOp::Delete { peer_id, route_id } => {
                self.delete_range_sync_breakpoint(peer_id, route_id)?;
                Ok(1)
            }
            crate::writer::BreakpointOp::DeletePeer { peer_id } => {
                self.delete_peer_range_sync_breakpoints(peer_id)
            }
            crate::writer::BreakpointOp::Expire { now_ms } => self.expire_range_sync_breakpoints(*now_ms),
        }
    }

    pub fn read_page(
        &self,
        route_id: &[u8; 32],
        after_seq: u64,
        max_messages: u32,
        max_bytes: u32,
    ) -> Result<SyncPage, StoreError> {
        let limit = max_messages.clamp(1, MAX_SYNC_MESSAGES) as usize;
        let max_bytes = max_bytes.min(MAX_SYNC_BYTES) as u64;

        let mut stmt = self.conn.prepare_cached(
            "SELECT local_sequence, message_id, envelope_bytes FROM messages
             WHERE route_id = ?1 AND local_sequence > ?2
             ORDER BY local_sequence ASC LIMIT ?3",
        )?;
        let rows = stmt
            .query_map(params![route_id.as_slice(), after_seq, (limit + 1) as i64], |row| {
                Ok((
                    row.get::<_, u64>(0)?,
                    blob32(row.get(1)?, 1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut items = Vec::new();
        let mut total_bytes = 0u64;
        let mut has_more = false;
        for (local_sequence, message_id, envelope_bytes) in rows {
            let size = envelope_bytes.len() as u64;
            let over_count = items.len() >= limit;
            let over_bytes = !items.is_empty() && total_bytes + size > max_bytes;
            if over_count || over_bytes {
                has_more = true;
                break;
            }
            total_bytes += size;
            items.push(StoredMessage {
                local_sequence,
                message_id,
                envelope_bytes,
            });
        }

        let next_local_sequence = items.last().map_or(after_seq, |item| item.local_sequence);
        let purged_max_seq = self.route_stats(route_id)?.purged_max_seq;

        Ok(SyncPage {
            items,
            next_local_sequence,
            has_more,
            cache_gap: purged_max_seq > after_seq,
        })
    }

    pub fn purge_expired(&mut self, now_ms: u64) -> Result<u64, StoreError> {
        let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let groups = {
            let mut stmt = tx.prepare(
                "SELECT route_id, MAX(local_sequence), SUM(payload_size), COUNT(*)
                 FROM messages WHERE expires_at_ms <= ?1 GROUP BY route_id",
            )?;
            let groups = stmt
                .query_map(params![now_ms], |row| {
                    Ok((
                        blob32(row.get(0)?, 0)?,
                        row.get::<_, u64>(1)?,
                        row.get::<_, u64>(2)?,
                        row.get::<_, u64>(3)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            groups
        };

        let mut purged = 0u64;
        for (route_id, max_seq, bytes, count) in &groups {
            tx.execute(
                "UPDATE routes SET
                    purged_max_seq = MAX(purged_max_seq, ?2),
                    cached_bytes = MAX(0, cached_bytes - ?3),
                    cached_msg_count = MAX(0, cached_msg_count - ?4)
                 WHERE route_id = ?1",
                params![route_id.as_slice(), max_seq, bytes, count],
            )?;
            purged += count;
        }

        tx.execute("DELETE FROM messages WHERE expires_at_ms <= ?1", params![now_ms])?;
        tx.execute("DELETE FROM receipts WHERE expires_at_ms < ?1", params![now_ms])?;
        tx.commit()?;
        // M3.6.5 spec §4.1: purge moves the total outside the insert path;
        // refresh the shared gauge with a read-only recompute.
        if let Some((_, counters)) = &self.quota {
            let total: u64 = self.conn.query_row(
                "SELECT COALESCE(SUM(cached_bytes), 0) FROM routes",
                [],
                |row| row.get(0),
            )?;
            counters.cached_bytes_total.store(total, Ordering::Relaxed);
        }
        Ok(purged)
    }

    pub fn route_stats(&self, route_id: &[u8; 32]) -> Result<RouteStats, StoreError> {
        let stats = self
            .conn
            .query_row(
                "SELECT cached_msg_count, cached_bytes, purged_max_seq FROM routes WHERE route_id = ?1",
                params![route_id.as_slice()],
                |row| {
                    Ok(RouteStats {
                        cached_msg_count: row.get(0)?,
                        cached_bytes: row.get(1)?,
                        purged_max_seq: row.get(2)?,
                    })
                },
            )
            .optional()?;
        Ok(stats.unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_000;
    const FAR_FUTURE: u64 = 1_000_000_000;

    fn msg(seed: u8, route: u8, payload_len: usize, expires_at_ms: u64) -> NewMessage {
        NewMessage {
            message_id: [seed; 32],
            route_id: [route; 32],
            topic_id: "ocn/topic/v1/test".into(),
            sender_peer_id: b"peer".to_vec(),
            epoch: 1,
            message_type: 1,
            envelope_bytes: vec![seed; payload_len],
            created_at_ms: NOW,
            received_at_ms: NOW,
            expires_at_ms,
        }
    }

    fn out_seq_first(out: &[InsertOutcome]) -> u64 {
        match out[0] {
            InsertOutcome::Inserted { local_sequence } => local_sequence,
            InsertOutcome::Duplicate { .. } => panic!("first insert expected"),
        }
    }

    fn seq_of(outcome: InsertOutcome) -> u64 {
        match outcome {
            InsertOutcome::Inserted { local_sequence } => local_sequence,
            InsertOutcome::Duplicate { .. } => panic!("expected insert"),
        }
    }

    #[test]
    fn insert_batch_assigns_increasing_sequences() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let out = store
            .insert_batch(&[msg(1, 9, 10, FAR_FUTURE), msg(2, 9, 10, FAR_FUTURE), msg(3, 9, 10, FAR_FUTURE)])
            .unwrap();
        let seqs: Vec<u64> = out.into_iter().map(seq_of).collect();
        assert_eq!(seqs, vec![1, 2, 3]);
    }

    #[test]
    fn duplicate_message_id_is_not_stored_twice() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 9, 10, FAR_FUTURE)]).unwrap();
        let second = store.insert_batch(&[msg(1, 9, 10, FAR_FUTURE)]).unwrap();
        assert_eq!(second, vec![InsertOutcome::Duplicate { local_sequence: Some(1) }]);
        assert_eq!(store.route_stats(&[9; 32]).unwrap().cached_msg_count, 1);
    }

    #[test]
    fn duplicate_inside_same_batch_is_detected() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let out = store
            .insert_batch(&[msg(1, 9, 10, FAR_FUTURE), msg(1, 9, 10, FAR_FUTURE)])
            .unwrap();
        assert!(matches!(out[0], InsertOutcome::Inserted { .. }));
        assert_eq!(out[1], InsertOutcome::Duplicate { local_sequence: Some(out_seq_first(&out)) });
    }

    #[test]
    fn read_page_returns_only_requested_route_in_order() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let out = store
            .insert_batch(&[
                msg(1, 0xA, 10, FAR_FUTURE),
                msg(2, 0xB, 10, FAR_FUTURE),
                msg(3, 0xA, 10, FAR_FUTURE),
                msg(4, 0xA, 10, FAR_FUTURE),
            ])
            .unwrap();
        let seqs: Vec<u64> = out.into_iter().map(seq_of).collect();

        let page = store.read_page(&[0xA; 32], 0, 100, MAX_SYNC_BYTES).unwrap();
        let ids: Vec<[u8; 32]> = page.items.iter().map(|i| i.message_id).collect();
        assert_eq!(ids, vec![[1; 32], [3; 32], [4; 32]]);
        assert!(!page.has_more);
        assert!(!page.cache_gap);
        assert_eq!(page.next_local_sequence, seqs[3]);

        let after_first = store.read_page(&[0xA; 32], seqs[0], 100, MAX_SYNC_BYTES).unwrap();
        assert_eq!(after_first.items.len(), 2);
    }

    #[test]
    fn read_page_respects_message_limit_and_pages_forward() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let batch: Vec<NewMessage> = (1..=5).map(|i| msg(i, 0xA, 10, FAR_FUTURE)).collect();
        store.insert_batch(&batch).unwrap();

        let first = store.read_page(&[0xA; 32], 0, 2, MAX_SYNC_BYTES).unwrap();
        assert_eq!(first.items.len(), 2);
        assert!(first.has_more);

        let second = store.read_page(&[0xA; 32], first.next_local_sequence, 2, MAX_SYNC_BYTES).unwrap();
        assert_eq!(second.items.len(), 2);
        assert!(second.has_more);

        let last = store.read_page(&[0xA; 32], second.next_local_sequence, 2, MAX_SYNC_BYTES).unwrap();
        assert_eq!(last.items.len(), 1);
        assert!(!last.has_more);
    }

    #[test]
    fn read_page_respects_byte_limit_but_always_returns_one_item() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store
            .insert_batch(&[
                msg(1, 0xA, 1000, FAR_FUTURE),
                msg(2, 0xA, 1000, FAR_FUTURE),
                msg(3, 0xA, 1000, FAR_FUTURE),
            ])
            .unwrap();

        let tight = store.read_page(&[0xA; 32], 0, 100, 1500).unwrap();
        assert_eq!(tight.items.len(), 1);
        assert!(tight.has_more);

        let roomy = store.read_page(&[0xA; 32], 0, 100, 2500).unwrap();
        assert_eq!(roomy.items.len(), 2);
    }

    #[test]
    fn read_page_clamps_message_limit_to_protocol_maximum() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let batch: Vec<NewMessage> = (0..101u8).map(|i| msg(i + 1, 0xA, 10, FAR_FUTURE)).collect();
        store.insert_batch(&batch).unwrap();

        let page = store.read_page(&[0xA; 32], 0, 1000, MAX_SYNC_BYTES).unwrap();
        assert_eq!(page.items.len(), MAX_SYNC_MESSAGES as usize);
        assert!(page.has_more);
    }

    #[test]
    fn purge_removes_only_expired_messages_and_updates_stats() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let out = store
            .insert_batch(&[
                msg(1, 0xA, 100, 5_000),
                msg(2, 0xA, 200, FAR_FUTURE),
                msg(3, 0xB, 50, 5_000),
            ])
            .unwrap();
        let expired_a = seq_of(out[0]);
        let expired_b = seq_of(out[2]);

        let purged = store.purge_expired(6_000).unwrap();
        assert_eq!(purged, 2);

        let a = store.route_stats(&[0xA; 32]).unwrap();
        assert_eq!(a.cached_msg_count, 1);
        assert_eq!(a.cached_bytes, 200);
        assert_eq!(a.purged_max_seq, expired_a);

        let b = store.route_stats(&[0xB; 32]).unwrap();
        assert_eq!(b.cached_msg_count, 0);
        assert_eq!(b.purged_max_seq, expired_b);
    }

    #[test]
    fn cache_gap_is_reported_when_purged_messages_follow_the_cursor() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let out = store
            .insert_batch(&[msg(1, 0xA, 100, 5_000), msg(2, 0xA, 100, FAR_FUTURE)])
            .unwrap();
        let purged_seq = seq_of(out[0]);
        store.purge_expired(6_000).unwrap();

        assert!(store.read_page(&[0xA; 32], 0, 100, MAX_SYNC_BYTES).unwrap().cache_gap);
        assert!(!store.read_page(&[0xA; 32], purged_seq, 100, MAX_SYNC_BYTES).unwrap().cache_gap);
    }

    #[test]
    fn untouched_route_never_reports_cache_gap() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store
            .insert_batch(&[msg(1, 0xA, 100, 5_000), msg(2, 0xC, 100, FAR_FUTURE)])
            .unwrap();
        store.purge_expired(6_000).unwrap();
        assert!(!store.read_page(&[0xC; 32], 0, 100, MAX_SYNC_BYTES).unwrap().cache_gap);
    }

    #[test]
    fn file_store_uses_wal_and_persists_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        {
            let mut store = RelayStore::open(&path).unwrap();
            assert_eq!(store.journal_mode().unwrap(), "wal");
            store.insert_batch(&[msg(1, 0xA, 10, FAR_FUTURE)]).unwrap();
        }
        let reopened = RelayStore::open(&path).unwrap();
        let page = reopened.read_page(&[0xA; 32], 0, 100, MAX_SYNC_BYTES).unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].message_id, [1; 32]);
    }

    #[test]
    fn duplicate_reports_the_original_sequence_not_a_new_one() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let first = seq_of(store.insert_batch(&[msg(1, 9, 10, FAR_FUTURE)]).unwrap()[0]);
        store.insert_batch(&[msg(2, 9, 10, FAR_FUTURE)]).unwrap();
        let again = store.insert_batch(&[msg(1, 9, 10, FAR_FUTURE)]).unwrap();
        assert_eq!(again, vec![InsertOutcome::Duplicate { local_sequence: Some(first) }]);
    }

    #[test]
    fn file_store_files_are_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        let mut store = RelayStore::open(&path).unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, FAR_FUTURE)]).unwrap();
        for file in [path.clone(), dir.path().join("relay.db-wal")] {
            let mode = std::fs::metadata(&file).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "{} must be owner-only", file.display());
        }
    }

    #[test]
    fn file_store_uses_full_synchronous_so_commits_survive_power_loss() {
        let dir = tempfile::tempdir().unwrap();
        let store = RelayStore::open(&dir.path().join("relay.db")).unwrap();
        let level: i64 = store
            .conn
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .unwrap();
        assert_eq!(level, 2, "2 = FULL");
    }


    #[test]
    fn high_watermark_starts_at_zero_for_new_store() {
        let store = RelayStore::open_in_memory().unwrap();
        assert_eq!(store.current_high_watermark().unwrap(), 0);
    }

    #[test]
    fn high_watermark_advances_for_each_successful_insert() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, FAR_FUTURE)]).unwrap();
        assert_eq!(store.current_high_watermark().unwrap(), 1);
        store.insert_batch(&[msg(2, 0xA, 10, FAR_FUTURE)]).unwrap();
        assert_eq!(store.current_high_watermark().unwrap(), 2);
    }

    #[test]
    fn duplicate_insert_does_not_advance_high_watermark() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, FAR_FUTURE)]).unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, FAR_FUTURE)]).unwrap();
        assert_eq!(store.current_high_watermark().unwrap(), 1);
    }

    #[test]
    fn high_watermark_survives_message_deletion_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        {
            let mut store = RelayStore::open(&path).unwrap();
            store.insert_batch(&[msg(1, 0xA, 10, 5_000)]).unwrap();
            store.purge_expired(6_000).unwrap();
            assert_eq!(store.current_high_watermark().unwrap(), 1);
        }
        let reopened = RelayStore::open(&path).unwrap();
        assert_eq!(reopened.current_high_watermark().unwrap(), 1);
    }


    #[test]
    fn sync_snapshot_captures_global_high_watermark() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, FAR_FUTURE)]).unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        store.insert_batch(&[msg(2, 0xA, 10, FAR_FUTURE)]).unwrap();
        let page = store
            .read_sync_page(&[0xA; 32], 0, snapshot.high_watermark, 100, MAX_SYNC_BYTES, NOW)
            .unwrap();
        assert_eq!(snapshot.high_watermark, 1);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].message_id, [1; 32]);
        assert!(page.sync_complete);
    }

    #[test]
    fn sync_page_excludes_expired_messages() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, NOW - 1), msg(2, 0xA, 10, FAR_FUTURE)]).unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        let page = store
            .read_sync_page(&[0xA; 32], 0, snapshot.high_watermark, 100, MAX_SYNC_BYTES, NOW)
            .unwrap();
        assert_eq!(page.items.iter().map(|i| i.message_id).collect::<Vec<_>>(), vec![[2; 32]]);
    }

    #[test]
    fn sync_page_with_only_expired_rows_advances_to_high_watermark() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, NOW - 1)]).unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        let page = store
            .read_sync_page(&[0xA; 32], 0, snapshot.high_watermark, 100, MAX_SYNC_BYTES, NOW)
            .unwrap();
        assert!(page.items.is_empty());
        assert_eq!(page.next_scan_sequence, snapshot.high_watermark);
        assert!(page.sync_complete);
        assert!(!page.has_more);
    }

    #[test]
    fn sync_page_paginates_by_global_sequence_for_one_route() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[
            msg(1, 0xA, 10, FAR_FUTURE),
            msg(2, 0xB, 10, FAR_FUTURE),
            msg(3, 0xA, 10, FAR_FUTURE),
        ]).unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        let page = store
            .read_sync_page(&[0xA; 32], 0, snapshot.high_watermark, 100, MAX_SYNC_BYTES, NOW)
            .unwrap();
        assert_eq!(page.items.iter().map(|i| i.local_sequence).collect::<Vec<_>>(), vec![1, 3]);
        assert_eq!(page.next_scan_sequence, 3);
    }

    #[test]
    fn sync_page_respects_message_and_byte_limits() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[
            msg(1, 0xA, 1000, FAR_FUTURE),
            msg(2, 0xA, 1000, FAR_FUTURE),
        ]).unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        let first = store
            .read_sync_page(&[0xA; 32], 0, snapshot.high_watermark, 100, 1500, NOW)
            .unwrap();
        assert_eq!(first.items.len(), 1);
        assert!(first.has_more);
        let second = store
            .read_sync_page(&[0xA; 32], first.next_scan_sequence, snapshot.high_watermark, 100, 1500, NOW)
            .unwrap();
        assert_eq!(second.items.len(), 1);
        assert!(second.sync_complete);
    }

    /// The same cursor invariant on the M3.2 client Sync read path, which was
    /// fixed together with the Range Sync reader.
    #[test]
    fn sync_page_pagination_never_skips_the_first_message_of_the_next_page() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&(1..=5).map(|id| msg(id, 0xA, 10, FAR_FUTURE)).collect::<Vec<_>>()).unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        let mut after = 0;
        let mut seen = Vec::new();
        for _ in 0..5 {
            let page = store
                .read_sync_page(&[0xA; 32], after, snapshot.high_watermark, 2, MAX_SYNC_BYTES, NOW)
                .unwrap();
            for item in &page.items {
                assert!(item.local_sequence > after, "cursor moved past a returned row");
                seen.push(item.message_id);
            }
            if page.sync_complete {
                break;
            }
            after = page.next_scan_sequence;
        }
        assert_eq!(seen, vec![[1; 32], [2; 32], [3; 32], [4; 32], [5; 32]]);
    }

    #[test]
    fn sync_page_reports_sparse_purged_gap_without_contiguous_claim() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let mut batch = Vec::new();
        for i in 1..=18u8 {
            batch.push(msg(i, 0xA, 10, if matches!(i, 10 | 12 | 18) { NOW - 1 } else { FAR_FUTURE }));
        }
        store.insert_batch(&batch).unwrap();
        store.purge_expired(NOW).unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        let page = store
            .read_sync_page(&[0xA; 32], 0, snapshot.high_watermark, 100, MAX_SYNC_BYTES, NOW)
            .unwrap();
        assert!(page.cache_gap);
        assert_eq!(page.gap_through_sequence, Some(18));
    }

    #[test]
    fn sync_page_does_not_report_old_gap_after_cursor_passes_it() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, NOW - 1), msg(2, 0xA, 10, FAR_FUTURE)]).unwrap();
        store.purge_expired(NOW).unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        let page = store
            .read_sync_page(&[0xA; 32], 1, snapshot.high_watermark, 100, MAX_SYNC_BYTES, NOW)
            .unwrap();
        assert!(!page.cache_gap);
    }

    #[test]
    fn sync_page_handles_empty_route() {
        let store = RelayStore::open_in_memory().unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        let page = store
            .read_sync_page(&[0xA; 32], 0, snapshot.high_watermark, 100, MAX_SYNC_BYTES, NOW)
            .unwrap();
        assert!(page.items.is_empty());
        assert_eq!(page.next_scan_sequence, snapshot.high_watermark);
        assert!(page.sync_complete);
    }

    #[test]
    fn sync_page_scan_budget_advances_without_returning_unbounded_expired_rows() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let batch: Vec<NewMessage> = (0..1001u64).map(|i| {
            let mut id = [0u8; 32];
            id[..8].copy_from_slice(&i.to_be_bytes());
            NewMessage {
                message_id: id,
                route_id: [0xA; 32],
                topic_id: "ocn/topic/v1/test".into(),
                sender_peer_id: b"peer".to_vec(),
                epoch: 1,
                message_type: 1,
                envelope_bytes: vec![0u8; 64],
                created_at_ms: NOW - 10,
                received_at_ms: NOW - 10,
                expires_at_ms: NOW - 1,
            }
        }).collect();
        store.insert_batch(&batch).unwrap();
        let snapshot = store.begin_sync_snapshot(&[0xA; 32], NOW).unwrap();
        let page = store
            .read_sync_page(&[0xA; 32], 0, snapshot.high_watermark, 100, MAX_SYNC_BYTES, NOW)
            .unwrap();
        assert!(page.items.is_empty());
        assert!(page.has_more);
        assert!(page.next_scan_sequence < snapshot.high_watermark);
    }


    #[test]
    fn schema_migration_seeds_high_watermark_from_existing_messages() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.db");
        let conn = rusqlite::Connection::open(&path).unwrap();
        conn.execute_batch("CREATE TABLE messages (local_sequence INTEGER PRIMARY KEY AUTOINCREMENT, message_id BLOB NOT NULL UNIQUE, route_id BLOB NOT NULL, sender_peer_id BLOB NOT NULL, epoch INTEGER NOT NULL, message_type INTEGER NOT NULL, envelope_bytes BLOB NOT NULL, payload_size INTEGER NOT NULL, created_at_ms INTEGER NOT NULL, received_at_ms INTEGER NOT NULL, expires_at_ms INTEGER NOT NULL); INSERT INTO messages(local_sequence, message_id, route_id, sender_peer_id, epoch, message_type, envelope_bytes, payload_size, created_at_ms, received_at_ms, expires_at_ms) VALUES (42, zeroblob(32), zeroblob(32), zeroblob(1), 1, 1, zeroblob(1), 1, 1, 1, 999999999);").unwrap();
        crate::schema::init(&conn).unwrap();
        let store = RelayStore::open(&path).unwrap();
        assert_eq!(store.current_high_watermark().unwrap(), 42);
    }

    #[test]
    fn purge_treats_exact_expiry_as_expired() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, NOW)]).unwrap();
        assert_eq!(store.purge_expired(NOW).unwrap(), 1);
        assert_eq!(store.route_stats(&[0xA; 32]).unwrap().purged_max_seq, 1);
    }

    #[test]
    fn sync_rejects_a_high_watermark_above_the_current_snapshot() {
        let store = RelayStore::open_in_memory().unwrap();
        assert!(matches!(
            store.read_sync_page(&[0xA; 32], 0, 1, 100, MAX_SYNC_BYTES, NOW),
            Err(StoreError::InvalidCursor)
        ));
    }

    #[test]
    fn sync_rejects_a_cursor_above_its_high_watermark() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 0xA, 10, FAR_FUTURE)]).unwrap();
        assert!(matches!(
            store.read_sync_page(&[0xA; 32], 2, 1, 100, MAX_SYNC_BYTES, NOW),
            Err(StoreError::InvalidCursor)
        ));
    }

    #[test]
    fn sync_rejects_zero_byte_limit() {
        let store = RelayStore::open_in_memory().unwrap();
        assert!(matches!(
            store.read_sync_page(&[0xA; 32], 0, 0, 100, 0, NOW),
            Err(StoreError::InvalidCursor)
        ));
    }

    #[test]
    fn sync_rejects_a_first_item_larger_than_the_requested_byte_limit() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[msg(1, 0xA, 1000, FAR_FUTURE)]).unwrap();
        assert!(matches!(
            store.read_sync_page(&[0xA; 32], 0, 1, 100, 512, NOW),
            Err(StoreError::InvalidCursor)
        ));
    }

    // ---- M3.5.5: range_sync_breakpoints ----

    fn bp(peer: u8, route: [u8; 32], sync: u64, next: u64, updated: u64) -> RangeSyncBreakpoint {
        let mut sync_id = [0u8; 16];
        sync_id[..8].copy_from_slice(&sync.to_be_bytes());
        RangeSyncBreakpoint {
            peer_id: vec![peer],
            route_id: route,
            sync_id,
            high_watermark: 100,
            next_scan_sequence: next,
            updated_at_ms: updated,
        }
    }

    #[test]
    fn breakpoint_upsert_load_roundtrip_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        let row = bp(7, [1; 32], 42, 55, 1_000);
        {
            let mut store = RelayStore::open(&path).unwrap();
            store.upsert_range_sync_breakpoint(&row).unwrap();
        } // drop = simulated restart
        let store = RelayStore::open(&path).unwrap();
        let loaded = store.load_range_sync_breakpoints(1_000).unwrap();
        assert_eq!(loaded, vec![row]);
    }

    #[test]
    fn page_and_breakpoint_commit_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        let mut store = RelayStore::open(&path).unwrap();
        // Induce a write failure: drop the messages table.
        let fault = rusqlite::Connection::open(&path).unwrap();
        fault.execute_batch("DROP TABLE messages;").unwrap();
        let result = store.insert_batch_with_breakpoint(
            &[crate::writer_test_msg([9; 32])],
            &bp(7, [1; 32], 42, 10, 1_000),
            false,
        );
        assert!(result.is_err(), "page write must fail without the messages table");
        crate::schema::init(&fault).unwrap();
        let store = RelayStore::open(&path).unwrap();
        assert!(
            store.load_range_sync_breakpoints(1_000).unwrap().is_empty(),
            "failed page must not leave a breakpoint behind"
        );
    }

    #[test]
    fn empty_page_still_advances_breakpoint() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let first = bp(7, [1; 32], 42, 10, 1_000);
        store.upsert_range_sync_breakpoint(&first).unwrap();
        let advanced = bp(7, [1; 32], 42, 30, 2_000);
        store.insert_batch_with_breakpoint(&[], &advanced, false).unwrap();
        let loaded = store.load_range_sync_breakpoints(2_000).unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].next_scan_sequence, 30);
        assert_eq!(loaded[0].updated_at_ms, 2_000);
    }

    #[test]
    fn sync_complete_deletes_breakpoint_in_same_transaction() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.upsert_range_sync_breakpoint(&bp(7, [1; 32], 42, 10, 1_000)).unwrap();
        store
            .insert_batch_with_breakpoint(&[crate::writer_test_msg([9; 32])], &bp(7, [1; 32], 42, 100, 2_000), true)
            .unwrap();
        assert!(store.load_range_sync_breakpoints(2_000).unwrap().is_empty());
    }

    #[test]
    fn cap_1024_evicts_oldest_at_sqlite_layer() {
        let mut store = RelayStore::open_in_memory().unwrap();
        // updated = 1..=1025: every row is fresh, so the TTL filter would not
        // delete any of them — only the SQLite-layer cap eviction can squeeze
        // 1025 rows back down to 1024.
        for index in 0..=MAX_RANGE_SYNC_BREAKPOINTS as u64 {
            let updated = index + 1;
            store.upsert_range_sync_breakpoint(&bp((index % 250) as u8, [index as u8; 32], index, index, updated)).unwrap();
        }
        // now is taken to be exactly the TTL instant (cutoff = 0, so WHERE
        // updated_at_ms > 0 has no filtering power over this fixture;
        // u64::MAX would instead judge every row expired).
        let loaded = store.load_range_sync_breakpoints(RANGE_SYNC_BREAKPOINT_TTL_MS).unwrap();
        assert_eq!(loaded.len(), MAX_RANGE_SYNC_BREAKPOINTS);
        assert!(loaded.iter().all(|row| row.updated_at_ms > 1), "oldest-updated row must be evicted");
    }

    #[test]
    fn expiry_filters_on_load_and_purges_on_expire() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.upsert_range_sync_breakpoint(&bp(1, [1; 32], 1, 1, 100)).unwrap();
        store.upsert_range_sync_breakpoint(&bp(2, [2; 32], 2, 2, 100 + RANGE_SYNC_BREAKPOINT_TTL_MS + 1)).unwrap();
        let now = 100 + RANGE_SYNC_BREAKPOINT_TTL_MS + 2;
        assert_eq!(store.load_range_sync_breakpoints(now).unwrap().len(), 1, "expired row filtered on load");
        assert_eq!(store.expire_range_sync_breakpoints(now).unwrap(), 1);
        assert_eq!(store.load_range_sync_breakpoints(now).unwrap().len(), 1, "fresh row survives the purge");
        let later = now + RANGE_SYNC_BREAKPOINT_TTL_MS + 1;
        assert_eq!(store.expire_range_sync_breakpoints(later).unwrap(), 1);
        assert!(store.load_range_sync_breakpoints(later).unwrap().is_empty());
    }

    #[test]
    fn delete_peer_breakpoints_removes_only_that_peer() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.upsert_range_sync_breakpoint(&bp(1, [1; 32], 1, 1, 100)).unwrap();
        store.upsert_range_sync_breakpoint(&bp(1, [2; 32], 2, 2, 100)).unwrap();
        store.upsert_range_sync_breakpoint(&bp(2, [1; 32], 3, 3, 100)).unwrap();
        assert_eq!(store.delete_peer_range_sync_breakpoints(&[1]).unwrap(), 2);
        store.delete_range_sync_breakpoint(&[2], &[1; 32]).unwrap();
        assert!(store.load_range_sync_breakpoints(1_000).unwrap().is_empty());
    }

    // ---- M3.6.4: transactional quota eviction ----

    /// Distinct message_id per (route, index), sized envelope.
    fn msg_at(route: [u8; 32], index: u64) -> NewMessage {
        let mut id = [0u8; 32];
        id[..16].copy_from_slice(&route[..16]);
        id[16..24].copy_from_slice(&index.to_be_bytes());
        NewMessage {
            message_id: id,
            route_id: route,
            topic_id: "ocn/topic/v1/test".into(),
            sender_peer_id: b"peer".to_vec(),
            epoch: 1,
            message_type: 1,
            envelope_bytes: Vec::new(),
            created_at_ms: NOW,
            received_at_ms: NOW,
            expires_at_ms: FAR_FUTURE,
        }
    }

    #[test]
    fn route_quota_evicts_oldest_first_and_advances_purged_max_seq() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.set_quota_caps(
            QuotaCaps { max_route_bytes: 2_000, max_total_bytes: 1_000_000 },
            EvictionCounters::new(),
        ).unwrap();
        let route = [7u8; 32];
        // Three 900-byte messages: inserting the third pushes cached_bytes
        // to 2700 > 2000, so eviction must remove message 1 (oldest).
        for i in 1..=3u64 {
            let mut m = msg_at(route, i);
            m.envelope_bytes = vec![0u8; 900];
            store.insert_batch(&[m]).unwrap();
        }
        let stats = store.route_stats(&route).unwrap();
        assert_eq!(stats.cached_msg_count, 2, "oldest evicted, two newest kept");
        assert_eq!(stats.cached_bytes, 1_800);
        assert_eq!(stats.purged_max_seq, 1, "purged_max_seq advanced to the evicted seq");
        // CacheSync from before the evicted seq must report the gap.
        let page = store.read_page(&route, 0, 10, 1_048_576).unwrap();
        assert!(page.cache_gap, "eviction must be visible as cache_gap");
    }

    #[test]
    fn eviction_never_removes_the_newest_message() {
        // Spec §3.3: with a brutally small cap and a batch that itself
        // exceeds it, the newest row of the route survives its own tx.
        let mut store = RelayStore::open_in_memory().unwrap();
        store.set_quota_caps(
            QuotaCaps { max_route_bytes: 100, max_total_bytes: 1_000_000 },
            EvictionCounters::new(),
        ).unwrap();
        let route = [8u8; 32];
        let mut batch = Vec::new();
        for i in 1..=5u64 {
            let mut m = msg_at(route, i);
            m.envelope_bytes = vec![0u8; 300];
            batch.push(m);
        }
        let outcomes = store.insert_batch(&batch).unwrap();
        let newest = match outcomes.last().unwrap() {
            InsertOutcome::Inserted { local_sequence } => *local_sequence,
            other => panic!("expected Inserted, got {other:?}"),
        };
        let remaining = store.route_stats(&route).unwrap();
        assert_eq!(remaining.cached_msg_count, 1, "only the newest survives");
        assert_eq!(remaining.purged_max_seq, newest - 1);
        // The surviving row is exactly the newest one.
        let page = store.read_page(&route, newest - 1, 10, 1_048_576).unwrap();
        assert_eq!(page.items.len(), 1, "the newest message is still readable");
    }

    #[test]
    fn global_quota_evicts_across_routes_oldest_first() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.set_quota_caps(
            QuotaCaps { max_route_bytes: 1_000_000, max_total_bytes: 1_500 },
            EvictionCounters::new(),
        ).unwrap();
        let route_a = [9u8; 32];
        let route_b = [10u8; 32];
        let mut m = msg_at(route_a, 1);
        m.envelope_bytes = vec![0u8; 800];
        let mut n = msg_at(route_b, 1);
        n.envelope_bytes = vec![0u8; 800];
        store.insert_batch(&[m]).unwrap();
        store.insert_batch(&[n]).unwrap();
        // 1600 > 1500: the globally oldest message (route_a's) goes first.
        let mut o = msg_at(route_b, 2);
        o.envelope_bytes = vec![0u8; 100];
        store.insert_batch(&[o]).unwrap();
        let a = store.route_stats(&route_a).unwrap();
        assert_eq!(a.cached_msg_count, 0, "route_a's lone message is the global oldest");
        let b = store.route_stats(&route_b).unwrap();
        assert!(b.cached_bytes <= 1_500);
    }

    #[test]
    fn eviction_counters_accumulate_on_the_atomic_arcs() {
        let counters = EvictionCounters::new();
        let mut store = RelayStore::open_in_memory().unwrap();
        store.set_quota_caps(
            QuotaCaps { max_route_bytes: 500, max_total_bytes: 1_000_000 },
            counters.clone(),
        ).unwrap();
        let route = [11u8; 32];
        for i in 1..=3u64 {
            let mut m = msg_at(route, i);
            m.envelope_bytes = vec![0u8; 300];
            store.insert_batch(&[m]).unwrap();
        }
        assert_eq!(counters.messages.load(std::sync::atomic::Ordering::SeqCst), 2,
            "insert 2 evicts seq1 (600>500), insert 3 evicts seq2 (600>500 again)");
        assert_eq!(counters.bytes.load(std::sync::atomic::Ordering::SeqCst), 600);
    }

    #[test]
    fn apply_page_evicts_instead_of_rejecting() {
        // Freeze boundary (spec §1): a range-sync page under quota pressure
        // completes; its outcomes are per-row, the breakpoint still advances.
        let mut store = RelayStore::open_in_memory().unwrap();
        store.set_quota_caps(
            QuotaCaps { max_route_bytes: 400, max_total_bytes: 1_000_000 },
            EvictionCounters::new(),
        ).unwrap();
        let route = [12u8; 32];
        let mut batch = Vec::new();
        for i in 1..=3u64 {
            let mut m = msg_at(route, i);
            m.envelope_bytes = vec![0u8; 300];
            batch.push(m);
        }
        let bp_row = RangeSyncBreakpoint {
            peer_id: vec![1u8; 32],
            route_id: route,
            sync_id: [2u8; 16],
            high_watermark: 3,
            next_scan_sequence: 3,
            updated_at_ms: 1,
        };
        let outcomes = store.insert_batch_with_breakpoint(&batch, &bp_row, true).unwrap();
        assert_eq!(outcomes.len(), 3, "page completes: every row gets an outcome");
        assert!(outcomes.iter().all(|o| matches!(o, InsertOutcome::Inserted { .. })));
        let stats = store.route_stats(&route).unwrap();
        assert!(stats.cached_bytes <= 400, "quota holds after the page");
    }

    fn disk_cached_bytes(store: &RelayStore) -> u64 {
        store
            .conn
            .query_row("SELECT COALESCE(SUM(cached_bytes), 0) FROM routes", [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn cached_bytes_seeded_from_disk_on_quota_install() {
        // Spec §4.1: restart on an existing relay.db must report the on-disk
        // total before the first write transaction happens.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        {
            let mut store = RelayStore::open(&path).unwrap();
            let counters = EvictionCounters::new();
            store.set_quota_caps(QuotaCaps { max_route_bytes: 1 << 20, max_total_bytes: 1 << 20 }, counters.clone()).unwrap();
            store.insert_batch(&[
                msg(1, 1, 100, FAR_FUTURE),
                msg(2, 1, 200, FAR_FUTURE),
                msg(3, 2, 50, FAR_FUTURE),
            ]).unwrap();
            let expected = disk_cached_bytes(&store);
            assert_eq!(expected, 350);
            assert_eq!(counters.cached_bytes_total.load(Ordering::Relaxed), 350);
        }
        // Fresh process: quota install (before any write) must seed from disk.
        let reseeded = EvictionCounters::new();
        let mut store = RelayStore::open(&path).unwrap();
        assert_eq!(reseeded.cached_bytes_total.load(Ordering::Relaxed), 0);
        store.set_quota_caps(QuotaCaps { max_route_bytes: 1 << 20, max_total_bytes: 1 << 20 }, reseeded.clone()).unwrap();
        assert_eq!(
            reseeded.cached_bytes_total.load(Ordering::Relaxed),
            350,
            "seed must match the on-disk SUM before the first write"
        );
    }

    #[test]
    fn cached_bytes_tracks_inserts_and_purges() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let counters = EvictionCounters::new();
        store.set_quota_caps(QuotaCaps { max_route_bytes: 1 << 20, max_total_bytes: 1 << 20 }, counters.clone()).unwrap();

        store.insert_batch(&[msg(1, 1, 100, FAR_FUTURE), msg(2, 1, 200, FAR_FUTURE)]).unwrap();
        assert_eq!(counters.cached_bytes_total.load(Ordering::Relaxed), disk_cached_bytes(&store));

        // TTL purge changes the total outside the insert path — the purge
        // must refresh the shared atomic too (spec §4.1 recompute rule).
        let stale = msg(3, 1, 300, NOW - 1);
        store.insert_batch(&[stale]).unwrap();
        let before = counters.cached_bytes_total.load(Ordering::Relaxed);
        let purged = store.purge_expired(NOW).unwrap();
        assert_eq!(purged, 1);
        let after = counters.cached_bytes_total.load(Ordering::Relaxed);
        assert_eq!(after, disk_cached_bytes(&store));
        assert_eq!(before - after, 300, "purge must shrink the gauge by the purged bytes");
    }

    #[test]
    fn cached_bytes_reflects_quota_eviction_within_the_write_transaction() {
        let mut store = RelayStore::open_in_memory().unwrap();
        let counters = EvictionCounters::new();
        // Route cap of 250 bytes: the third 100-byte insert forces eviction
        // of the two oldest rows; the atomic must land on the post-eviction SUM.
        store.set_quota_caps(QuotaCaps { max_route_bytes: 250, max_total_bytes: 1 << 20 }, counters.clone()).unwrap();
        store.insert_batch(&[msg(1, 1, 100, FAR_FUTURE), msg(2, 1, 100, FAR_FUTURE), msg(3, 1, 100, FAR_FUTURE)]).unwrap();
        assert_eq!(
            counters.cached_bytes_total.load(Ordering::Relaxed),
            disk_cached_bytes(&store),
            "atomic must be recomputed AFTER quota enforcement, inside the tx"
        );
    }
}

#[cfg(test)]
mod range_sync_tests {
    use super::*;

    const NOW: u64 = 1000;
    const FUTURE: u64 = 1_000_000;

    fn message(id: u8, route: u8, created: u64, expires: u64) -> NewMessage {
        NewMessage { message_id: [id; 32], route_id: [route; 32], topic_id: "topic".into(), sender_peer_id: vec![1], epoch: 1, message_type: 1, envelope_bytes: vec![id; 10], created_at_ms: created, received_at_ms: created, expires_at_ms: expires }
    }

    #[test]
    fn range_sync_filters_known_ids_and_time_window() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[
            message(1, 7, 100, FUTURE), message(2, 7, 200, FUTURE), message(3, 7, 300, FUTURE),
            message(4, 8, 200, FUTURE),
        ]).unwrap();
        let page = store.read_range_sync_page(&[7; 32], 150, 250, &[[2; 32]], 0, 4, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert!(page.items.is_empty());
        assert!(page.sync_complete);
        assert_eq!(page.next_scan_sequence, 4);
    }

    #[test]
    fn range_sync_returns_missing_messages_only() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[message(1, 7, 100, FUTURE), message(2, 7, 200, FUTURE)]).unwrap();
        let page = store.read_range_sync_page(&[7; 32], 0, 500, &[[1; 32]], 0, 2, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].message_id, [2; 32]);
    }

    #[test]
    fn range_sync_filters_expired_messages() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[message(1, 7, 100, NOW), message(2, 7, 200, FUTURE)]).unwrap();
        let page = store.read_range_sync_page(&[7; 32], 0, 500, &[], 0, 2, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(page.items.iter().map(|item| item.message_id).collect::<Vec<_>>(), vec![[2; 32]]);
    }

    #[test]
    fn range_sync_rejects_invalid_window_and_known_id_limit() {
        let store = RelayStore::open_in_memory().unwrap();
        // Malformed window / cursor / zero byte budget -> OCN_4004 InvalidCursor.
        assert!(matches!(store.read_range_sync_page(&[7; 32], 10, 1, &[], 0, 0, 100, MAX_SYNC_BYTES, NOW), Err(StoreError::InvalidCursor)));
        assert!(matches!(store.read_range_sync_page(&[7; 32], 0, 10, &[], 0, 0, 100, 0, NOW), Err(StoreError::InvalidCursor)));
        // Too many known MessageIDs -> OCN_4006 SyncLimitExceeded.
        assert!(matches!(store.read_range_sync_page(&[7; 32], 0, 10, &[[1; 32]; 257], 0, 0, 100, MAX_SYNC_BYTES, NOW), Err(StoreError::SyncLimitExceeded)));
        // Exactly 256 IDs is still allowed.
        assert!(store.read_range_sync_page(&[7; 32], 0, 10, &[[1; 32]; 256], 0, 0, 100, MAX_SYNC_BYTES, NOW).is_ok());
    }
}

#[cfg(test)]
mod range_sync_acceptance_tests {
    use super::*;

    const NOW: u64 = 1000;
    const FUTURE: u64 = 1_000_000;

    fn message(id: u8, created: u64, size: usize, expires: u64) -> NewMessage {
        NewMessage { message_id: [id; 32], route_id: [7; 32], topic_id: "topic".into(), sender_peer_id: vec![1], epoch: 1, message_type: 1, envelope_bytes: vec![id; size], created_at_ms: created, received_at_ms: created, expires_at_ms: expires }
    }

    #[test]
    fn fixed_h_multi_page_scan_completes() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&(1..=5).map(|id| message(id, id as u64, 10, FUTURE)).collect::<Vec<_>>()).unwrap();
        let h = store.current_high_watermark().unwrap();
        let first = store.read_range_sync_page(&[7; 32], 0, 100, &[], 0, h, 2, MAX_SYNC_BYTES, NOW).unwrap();
        let second = store.read_range_sync_page(&[7; 32], 0, 100, &[], first.next_scan_sequence, h, 2, MAX_SYNC_BYTES, NOW).unwrap();
        let third = store.read_range_sync_page(&[7; 32], 0, 100, &[], second.next_scan_sequence, h, 2, MAX_SYNC_BYTES, NOW).unwrap();
        assert!(first.has_more && second.has_more);
        assert!(third.sync_complete);
        assert_eq!(first.items.len() + second.items.len() + third.items.len(), 5);
    }

    /// Regression guard for the real paging defect found in M3.5.2: the page
    /// limit check used to advance `next_scan_sequence` for the *unreturned*
    /// row, which silently skipped the first message of the following page.
    #[test]
    fn pagination_never_skips_the_first_message_of_the_next_page() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&(1..=5).map(|id| message(id, id as u64, 10, FUTURE)).collect::<Vec<_>>()).unwrap();
        let h = store.current_high_watermark().unwrap();
        let mut after = 0;
        let mut seen = Vec::new();
        for _ in 0..5 {
            let page = store.read_range_sync_page(&[7; 32], 0, 100, &[], after, h, 2, MAX_SYNC_BYTES, NOW).unwrap();
            assert!(!page.items.is_empty(), "empty page before sync_complete at cursor {after}");
            for item in &page.items {
                assert!(item.local_sequence > after, "cursor moved past a returned row");
                seen.push(item.message_id);
            }
            assert!(page.next_scan_sequence > after, "cursor did not advance");
            if page.sync_complete {
                break;
            }
            after = page.next_scan_sequence;
        }
        assert_eq!(seen, vec![[1; 32], [2; 32], [3; 32], [4; 32], [5; 32]]);
    }

    /// Same invariant when a page mixes filtered rows (expired / known IDs)
    /// with a row that trips the page limit.
    #[test]
    fn pagination_with_filtered_rows_never_skips_next_page_first_message() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[
            message(1, 1, 10, FUTURE),
            message(2, 2, 10, NOW), // expired
            message(3, 3, 10, FUTURE), // known to requester
            message(4, 4, 10, FUTURE),
            message(5, 5, 10, FUTURE),
            message(6, 6, 10, FUTURE),
        ]).unwrap();
        let h = store.current_high_watermark().unwrap();
        let known = [[3; 32]];
        let first = store.read_range_sync_page(&[7; 32], 0, 100, &known, 0, h, 2, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(first.items.iter().map(|i| i.message_id).collect::<Vec<_>>(), vec![[1; 32], [4; 32]]);
        assert!(first.has_more);
        assert_eq!(first.next_scan_sequence, 4, "cursor must stop at the last returned row");
        let second = store.read_range_sync_page(&[7; 32], 0, 100, &known, first.next_scan_sequence, h, 2, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(second.items.iter().map(|i| i.message_id).collect::<Vec<_>>(), vec![[5; 32], [6; 32]]);
        assert!(second.sync_complete);
    }

    #[test]
    fn new_message_after_h_is_excluded() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[message(1, 1, 10, FUTURE)]).unwrap();
        let h = store.current_high_watermark().unwrap();
        store.insert_batch(&[message(2, 2, 10, FUTURE)]).unwrap();
        let page = store.read_range_sync_page(&[7; 32], 0, 100, &[], 0, h, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(page.items.iter().map(|item| item.message_id).collect::<Vec<_>>(), vec![[1; 32]]);
    }

    #[test]
    fn expired_message_is_skipped_and_scan_advances() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[message(1, 1, 10, NOW), message(2, 2, 10, FUTURE)]).unwrap();
        let h = store.current_high_watermark().unwrap();
        let page = store.read_range_sync_page(&[7; 32], 0, 100, &[], 0, h, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.next_scan_sequence, h);
        assert!(page.sync_complete);
    }

    #[test]
    fn empty_range_advances_to_h() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[message(1, 1, 10, FUTURE)]).unwrap();
        let h = store.current_high_watermark().unwrap();
        let page = store.read_range_sync_page(&[7; 32], 0, 0, &[], 0, h, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert!(page.items.is_empty());
        assert_eq!(page.next_scan_sequence, h);
        assert!(page.sync_complete);
    }

    #[test]
    fn message_limit_is_enforced() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&(1..=3).map(|id| message(id, id as u64, 10, FUTURE)).collect::<Vec<_>>()).unwrap();
        let h = store.current_high_watermark().unwrap();
        let page = store.read_range_sync_page(&[7; 32], 0, 100, &[], 0, h, 2, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(page.items.len(), 2);
        assert!(page.has_more);
    }

    #[test]
    fn byte_limit_is_enforced() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[message(1, 1, 100, FUTURE), message(2, 2, 100, FUTURE)]).unwrap();
        let h = store.current_high_watermark().unwrap();
        let page = store.read_range_sync_page(&[7; 32], 0, 100, &[], 0, h, 100, 150, NOW).unwrap();
        assert_eq!(page.items.len(), 1);
        assert!(page.has_more);
    }

    #[test]
    fn oversized_single_message_is_rejected_without_retry_loop() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[message(1, 1, 100, FUTURE)]).unwrap();
        let h = store.current_high_watermark().unwrap();
        let read = || store.read_range_sync_page(&[7; 32], 0, 100, &[], 0, h, 100, 50, NOW);
        // Deterministic rejection: retries neither advance the cursor nor spin.
        for _ in 0..3 {
            assert!(matches!(read(), Err(StoreError::SyncLimitExceeded)));
        }
        // The row is untouched and a sufficient budget still returns it.
        let page = store.read_range_sync_page(&[7; 32], 0, 100, &[], 0, h, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(page.items.len(), 1);
        assert!(page.sync_complete);
    }

    #[test]
    fn known_message_ids_support_batch_and_duplicate_entries() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&(1..=4).map(|id| message(id, id as u64, 10, FUTURE)).collect::<Vec<_>>()).unwrap();
        let h = store.current_high_watermark().unwrap();
        let known = [[1; 32], [1; 32], [3; 32]];
        let page = store.read_range_sync_page(&[7; 32], 0, 100, &known, 0, h, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(page.items.iter().map(|item| item.message_id).collect::<Vec<_>>(), vec![[2; 32], [4; 32]]);
    }

    #[test]
    fn purged_max_sequence_reports_potential_cache_gap() {
        let mut store = RelayStore::open_in_memory().unwrap();
        store.insert_batch(&[message(1, 1, 10, NOW), message(2, 2, 10, FUTURE), message(3, 3, 10, FUTURE)]).unwrap();
        store.purge_expired(NOW).unwrap();
        let h = store.current_high_watermark().unwrap();
        let page = store.read_range_sync_page(&[7; 32], 0, 100, &[], 0, h, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert!(page.cache_gap);
        assert_eq!(page.gap_through_sequence, Some(1));
    }

    #[test]
    fn range_query_survives_store_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("relay.db");
        let h;
        {
            let mut store = RelayStore::open(&path).unwrap();
            store.insert_batch(&[message(1, 1, 10, FUTURE)]).unwrap();
            h = store.current_high_watermark().unwrap();
        }
        let reopened = RelayStore::open(&path).unwrap();
        let page = reopened.read_range_sync_page(&[7; 32], 0, 100, &[], 0, h, 100, MAX_SYNC_BYTES, NOW).unwrap();
        assert_eq!(page.items.len(), 1);
        assert!(page.sync_complete);
    }
}
