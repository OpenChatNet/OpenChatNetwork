use std::collections::HashSet;
use std::fs::OpenOptions;
use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use crate::schema;
use crate::StoreError;

pub const MAX_SYNC_MESSAGES: u32 = 100;
pub const MAX_SYNC_BYTES: u32 = 1_048_576;
const SYNC_SCAN_BUDGET_ROWS: usize = 1_000;
const SYNC_SCAN_BUDGET_BYTES: usize = 4 * 1_048_576;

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
        Ok(Self { conn })
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory()?;
        schema::init(&conn)?;
        Ok(Self { conn })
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
        let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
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

        tx.commit()?;
        Ok(outcomes)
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
