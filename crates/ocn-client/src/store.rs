use std::path::Path;

use rusqlite::{params, Connection, OptionalExtension};

#[derive(Debug, thiserror::Error)]
pub enum ClientStoreError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("invalid identifier")]
    InvalidIdentifier,
    #[error("sync failed with protocol code {0}")]
    SyncFailed(u32),
    #[error("injected crash failpoint: {0}")]
    InjectedFailure(&'static str),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CursorRecord {
    pub relay_id: Vec<u8>,
    pub route_id: Vec<u8>,
    pub sync_id: Vec<u8>,
    pub high_watermark: u64,
    pub scan_sequence: u64,
    pub sync_complete: bool,
    pub cache_gap: bool,
    pub gap_through_sequence: Option<u64>,
    pub updated_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DedupRecord {
    pub message_id: Vec<u8>,
    pub route_id: Vec<u8>,
    pub first_relay_id: Vec<u8>,
    pub processed_at_ms: u64,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BusinessMessageRecord {
    pub message_id: Vec<u8>,
    pub route_id: Vec<u8>,
    pub envelope_bytes: Vec<u8>,
    pub created_at_ms: u64,
    pub stored_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxEventRecord {
    pub event_id: Option<u64>,
    pub message_id: Vec<u8>,
    pub event_type: i32,
    pub payload: Vec<u8>,
    pub created_at_ms: u64,
    pub published_at_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncPageMessage {
    pub message_id: Vec<u8>,
    pub route_id: Vec<u8>,
    pub relay_id: Vec<u8>,
    pub envelope_bytes: Vec<u8>,
    pub created_at_ms: u64,
    pub stored_at_ms: u64,
    pub dedup_expires_at_ms: u64,
    pub event_type: i32,
    pub event_payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ApplyPageResult {
    pub inserted_messages: u32,
    pub duplicate_messages: u32,
    pub queued_events: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyFailpoint {
    BeforeMessageWrite,
    BeforeCursorWrite,
    BeforeCommit,
}

pub struct ClientStore {
    conn: Connection,
}

impl ClientStore {
    pub fn open(path: &Path) -> Result<Self, ClientStoreError> {
        let conn = Connection::open(path)?;
        Self::init(&conn)?;
        Ok(Self { conn })
    }

    pub fn open_in_memory() -> Result<Self, ClientStoreError> {
        let conn = Connection::open_in_memory()?;
        Self::init(&conn)?;
        Ok(Self { conn })
    }

    fn init(conn: &Connection) -> Result<(), ClientStoreError> {
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS sync_cursors (
                relay_id BLOB NOT NULL,
                route_id BLOB NOT NULL,
                sync_id BLOB NOT NULL,
                high_watermark INTEGER NOT NULL,
                scan_sequence INTEGER NOT NULL,
                sync_complete INTEGER NOT NULL,
                cache_gap INTEGER NOT NULL,
                gap_through_sequence INTEGER,
                updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY(relay_id, route_id)
            );
            CREATE TABLE IF NOT EXISTS message_dedup (
                message_id BLOB PRIMARY KEY,
                route_id BLOB NOT NULL,
                first_relay_id BLOB NOT NULL,
                processed_at_ms INTEGER NOT NULL,
                expires_at_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS business_messages (
                message_id BLOB PRIMARY KEY,
                route_id BLOB NOT NULL,
                envelope_bytes BLOB NOT NULL,
                created_at_ms INTEGER NOT NULL,
                stored_at_ms INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS event_outbox (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id BLOB NOT NULL,
                event_type INTEGER NOT NULL,
                payload BLOB NOT NULL,
                created_at_ms INTEGER NOT NULL,
                published_at_ms INTEGER,
                UNIQUE(message_id, event_type)
            );
            CREATE INDEX IF NOT EXISTS idx_outbox_pending
                ON event_outbox(published_at_ms, event_id);
            ",
        )?;
        Ok(())
    }

    fn validate_ids(ids: &[&[u8]]) -> Result<(), ClientStoreError> {
        if ids.iter().any(|id| id.is_empty()) {
            return Err(ClientStoreError::InvalidIdentifier);
        }
        Ok(())
    }

    pub fn get_cursor(&self, relay_id: &[u8], route_id: &[u8]) -> Result<Option<CursorRecord>, ClientStoreError> {
        Self::validate_ids(&[relay_id, route_id])?;
        Ok(self.conn.query_row(
            "SELECT relay_id, route_id, sync_id, high_watermark, scan_sequence,
                    sync_complete, cache_gap, gap_through_sequence, updated_at_ms
             FROM sync_cursors WHERE relay_id = ?1 AND route_id = ?2",
            params![relay_id, route_id],
            |row| Ok(CursorRecord {
                relay_id: row.get(0)?, route_id: row.get(1)?, sync_id: row.get(2)?,
                high_watermark: row.get(3)?, scan_sequence: row.get(4)?,
                sync_complete: row.get::<_, i64>(5)? != 0,
                cache_gap: row.get::<_, i64>(6)? != 0,
                gap_through_sequence: row.get(7)?, updated_at_ms: row.get(8)?,
            }),
        ).optional()?)
    }

    pub fn upsert_cursor(&mut self, cursor: &CursorRecord) -> Result<(), ClientStoreError> {
        Self::validate_ids(&[&cursor.relay_id, &cursor.route_id, &cursor.sync_id])?;
        self.conn.execute(
            "INSERT INTO sync_cursors
                (relay_id, route_id, sync_id, high_watermark, scan_sequence, sync_complete,
                 cache_gap, gap_through_sequence, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(relay_id, route_id) DO UPDATE SET
                sync_id=excluded.sync_id, high_watermark=excluded.high_watermark,
                scan_sequence=excluded.scan_sequence, sync_complete=excluded.sync_complete,
                cache_gap=excluded.cache_gap, gap_through_sequence=excluded.gap_through_sequence,
                updated_at_ms=excluded.updated_at_ms",
            params![cursor.relay_id, cursor.route_id, cursor.sync_id, cursor.high_watermark,
                cursor.scan_sequence, cursor.sync_complete as i64, cursor.cache_gap as i64,
                cursor.gap_through_sequence, cursor.updated_at_ms],
        )?;
        Ok(())
    }

    pub fn insert_dedup(&mut self, record: &DedupRecord) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&record.message_id, &record.route_id, &record.first_relay_id])?;
        Ok(self.conn.execute(
            "INSERT OR IGNORE INTO message_dedup
                (message_id, route_id, first_relay_id, processed_at_ms, expires_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![record.message_id, record.route_id, record.first_relay_id,
                record.processed_at_ms, record.expires_at_ms],
        )? == 1)
    }

    pub fn insert_business_message(&mut self, record: &BusinessMessageRecord) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&record.message_id, &record.route_id])?;
        Ok(self.conn.execute(
            "INSERT OR IGNORE INTO business_messages
                (message_id, route_id, envelope_bytes, created_at_ms, stored_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![record.message_id, record.route_id, record.envelope_bytes,
                record.created_at_ms, record.stored_at_ms],
        )? == 1)
    }

    pub fn enqueue_event(&mut self, event: &OutboxEventRecord) -> Result<bool, ClientStoreError> {
        Self::validate_ids(&[&event.message_id])?;
        Ok(self.conn.execute(
            "INSERT OR IGNORE INTO event_outbox
                (message_id, event_type, payload, created_at_ms, published_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![event.message_id, event.event_type, event.payload,
                event.created_at_ms, event.published_at_ms],
        )? == 1)
    }

    pub fn apply_sync_page(
        &mut self,
        cursor: &CursorRecord,
        messages: &[SyncPageMessage],
    ) -> Result<ApplyPageResult, ClientStoreError> {
        self.apply_sync_page_with_failpoint(cursor, messages, None)
    }

    pub fn apply_sync_page_with_failpoint(
        &mut self,
        cursor: &CursorRecord,
        messages: &[SyncPageMessage],
        failpoint: Option<ApplyFailpoint>,
    ) -> Result<ApplyPageResult, ClientStoreError> {
        Self::validate_ids(&[&cursor.relay_id, &cursor.route_id, &cursor.sync_id])?;
        for message in messages {
            Self::validate_ids(&[&message.message_id, &message.route_id, &message.relay_id])?;
            if message.route_id != cursor.route_id {
                return Err(ClientStoreError::InvalidIdentifier);
            }
        }

        if matches!(failpoint, Some(ApplyFailpoint::BeforeMessageWrite)) {
            return Err(ClientStoreError::InjectedFailure("before-message-write"));
        }
        let tx = self.conn.transaction()?;
        let mut result = ApplyPageResult::default();
        for message in messages {
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO message_dedup
                    (message_id, route_id, first_relay_id, processed_at_ms, expires_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![message.message_id, message.route_id, message.relay_id,
                    message.stored_at_ms, message.dedup_expires_at_ms],
            )? == 1;
            if !inserted {
                result.duplicate_messages += 1;
                continue;
            }
            result.inserted_messages += 1;
            tx.execute(
                "INSERT OR IGNORE INTO business_messages
                    (message_id, route_id, envelope_bytes, created_at_ms, stored_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![message.message_id, message.route_id, message.envelope_bytes,
                    message.created_at_ms, message.stored_at_ms],
            )?;
            result.queued_events += tx.execute(
                "INSERT OR IGNORE INTO event_outbox
                    (message_id, event_type, payload, created_at_ms, published_at_ms)
                 VALUES (?1, ?2, ?3, ?4, NULL)",
                params![message.message_id, message.event_type, message.event_payload, message.stored_at_ms],
            )? as u32;
        }

        if matches!(failpoint, Some(ApplyFailpoint::BeforeCursorWrite)) {
            return Err(ClientStoreError::InjectedFailure("before-cursor-write"));
        }
        tx.execute(
            "INSERT INTO sync_cursors
                (relay_id, route_id, sync_id, high_watermark, scan_sequence, sync_complete,
                 cache_gap, gap_through_sequence, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
             ON CONFLICT(relay_id, route_id) DO UPDATE SET
                sync_id=excluded.sync_id, high_watermark=excluded.high_watermark,
                scan_sequence=excluded.scan_sequence, sync_complete=excluded.sync_complete,
                cache_gap=excluded.cache_gap, gap_through_sequence=excluded.gap_through_sequence,
                updated_at_ms=excluded.updated_at_ms",
            params![cursor.relay_id, cursor.route_id, cursor.sync_id, cursor.high_watermark,
                cursor.scan_sequence, cursor.sync_complete as i64, cursor.cache_gap as i64,
                cursor.gap_through_sequence, cursor.updated_at_ms],
        )?;
        if matches!(failpoint, Some(ApplyFailpoint::BeforeCommit)) {
            return Err(ClientStoreError::InjectedFailure("before-commit"));
        }
        tx.commit()?;
        Ok(result)
    }

    pub fn pending_events(&self, limit: u32) -> Result<Vec<OutboxEventRecord>, ClientStoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT event_id, message_id, event_type, payload, created_at_ms, published_at_ms
             FROM event_outbox WHERE published_at_ms IS NULL ORDER BY event_id LIMIT ?1",
        )?;
        let rows = stmt.query_map(params![limit.min(1000)], |row| Ok(OutboxEventRecord {
            event_id: row.get(0)?, message_id: row.get(1)?, event_type: row.get(2)?,
            payload: row.get(3)?, created_at_ms: row.get(4)?, published_at_ms: row.get(5)?,
        }))?.collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursor(relay: u8, route: u8) -> CursorRecord {
        CursorRecord {
            relay_id: vec![relay; 8], route_id: vec![route; 32], sync_id: vec![9; 16],
            high_watermark: 100, scan_sequence: 42, sync_complete: true, cache_gap: true,
            gap_through_sequence: Some(12), updated_at_ms: 1000,
        }
    }

    fn dedup(id: u8) -> DedupRecord {
        DedupRecord { message_id: vec![id; 32], route_id: vec![7; 32], first_relay_id: vec![1; 8], processed_at_ms: 1, expires_at_ms: 2 }
    }

    #[test]
    fn cursor_round_trips_all_fields() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let expected = cursor(1, 2);
        store.upsert_cursor(&expected).unwrap();
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap(), Some(expected));
    }

    #[test]
    fn relay_route_cursors_are_independent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.upsert_cursor(&cursor(1, 2)).unwrap();
        store.upsert_cursor(&cursor(3, 2)).unwrap();
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().relay_id, vec![1; 8]);
        assert_eq!(store.get_cursor(&[3; 8], &[2; 32]).unwrap().unwrap().relay_id, vec![3; 8]);
    }

    #[test]
    fn duplicate_message_id_is_idempotent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        assert!(store.insert_dedup(&dedup(1)).unwrap());
        assert!(!store.insert_dedup(&dedup(1)).unwrap());
    }

    #[test]
    fn duplicate_business_message_is_idempotent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let record = BusinessMessageRecord { message_id: vec![1; 32], route_id: vec![2; 32], envelope_bytes: vec![3], created_at_ms: 1, stored_at_ms: 2 };
        assert!(store.insert_business_message(&record).unwrap());
        assert!(!store.insert_business_message(&record).unwrap());
    }

    #[test]
    fn duplicate_event_type_for_message_is_idempotent() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let event = OutboxEventRecord { event_id: None, message_id: vec![1; 32], event_type: 1, payload: vec![2], created_at_ms: 1, published_at_ms: None };
        assert!(store.enqueue_event(&event).unwrap());
        assert!(!store.enqueue_event(&event).unwrap());
    }

    #[test]
    fn pending_outbox_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.db");
        let event = OutboxEventRecord { event_id: None, message_id: vec![1; 32], event_type: 1, payload: vec![2], created_at_ms: 1, published_at_ms: None };
        {
            let mut store = ClientStore::open(&path).unwrap();
            store.enqueue_event(&event).unwrap();
        }
        let store = ClientStore::open(&path).unwrap();
        assert_eq!(store.pending_events(10).unwrap().len(), 1);
    }

    #[test]
    fn empty_identifiers_are_rejected() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let mut record = cursor(1, 2);
        record.route_id.clear();
        assert!(matches!(store.upsert_cursor(&record), Err(ClientStoreError::InvalidIdentifier)));
    }
}

#[cfg(test)]
mod atomic_tests {
    use super::*;

    fn cursor() -> CursorRecord {
        CursorRecord {
            relay_id: vec![1; 8], route_id: vec![2; 32], sync_id: vec![3; 16],
            high_watermark: 10, scan_sequence: 10, sync_complete: true, cache_gap: false,
            gap_through_sequence: None, updated_at_ms: 100,
        }
    }

    fn item(id: u8) -> SyncPageMessage {
        SyncPageMessage {
            message_id: vec![id; 32], route_id: vec![2; 32], relay_id: vec![1; 8],
            envelope_bytes: vec![id], created_at_ms: 1, stored_at_ms: 2,
            dedup_expires_at_ms: 1000, event_type: 1, event_payload: vec![id],
        }
    }

    #[test]
    fn atomic_page_writes_all_four_data_classes() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let result = store.apply_sync_page(&cursor(), &[item(1)]).unwrap();
        assert_eq!(result.inserted_messages, 1);
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 10);
        assert_eq!(store.pending_events(10).unwrap().len(), 1);
    }

    #[test]
    fn duplicate_page_advances_cursor_without_duplicate_event() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.apply_sync_page(&cursor(), &[item(1)]).unwrap();
        let mut next = cursor(); next.scan_sequence = 20; next.high_watermark = 20;
        let result = store.apply_sync_page(&next, &[item(1)]).unwrap();
        assert_eq!(result.duplicate_messages, 1);
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 20);
        assert_eq!(store.pending_events(10).unwrap().len(), 1);
    }

    #[test]
    fn empty_page_advances_cursor_without_business_or_event_rows() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.apply_sync_page(&cursor(), &[]).unwrap();
        assert!(store.pending_events(10).unwrap().is_empty());
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 10);
    }

    #[test]
    fn route_mismatch_is_rejected_before_mutation() {
        let mut store = ClientStore::open_in_memory().unwrap();
        let mut wrong = item(1); wrong.route_id = vec![9; 32];
        assert!(matches!(store.apply_sync_page(&cursor(), &[wrong]), Err(ClientStoreError::InvalidIdentifier)));
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
    }

    #[test]
    fn different_relay_route_cursor_is_not_overwritten() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.apply_sync_page(&cursor(), &[]).unwrap();
        let mut other = cursor(); other.relay_id = vec![8; 8]; other.scan_sequence = 99;
        store.apply_sync_page(&other, &[]).unwrap();
        assert_eq!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 10);
        assert_eq!(store.get_cursor(&[8; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 99);
    }

    #[test]
    fn mid_transaction_failure_rolls_back_message_and_cursor() {
        let mut store = ClientStore::open_in_memory().unwrap();
        store.conn.execute_batch(
            "CREATE TRIGGER fail_second_business BEFORE INSERT ON business_messages
             WHEN NEW.message_id = zeroblob(32) + 2
             BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        ).unwrap();
        let mut second = item(2);
        second.message_id = vec![2; 32];
        // The trigger is replaced below with a deterministic message-id check.
        store.conn.execute_batch("DROP TRIGGER fail_second_business;").unwrap();
        store.conn.execute_batch(
            "CREATE TRIGGER fail_second_business BEFORE INSERT ON business_messages
             WHEN hex(NEW.message_id) = '0202020202020202020202020202020202020202020202020202020202020202'
             BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        ).unwrap();
        assert!(store.apply_sync_page(&cursor(), &[item(1), second]).is_err());
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
        assert!(store.pending_events(10).unwrap().is_empty());
    }
}

#[cfg(test)]
mod crash_tests {
    use super::*;

    fn cursor() -> CursorRecord {
        CursorRecord {
            relay_id: vec![1; 8], route_id: vec![2; 32], sync_id: vec![3; 16],
            high_watermark: 10, scan_sequence: 10, sync_complete: true, cache_gap: false,
            gap_through_sequence: None, updated_at_ms: 100,
        }
    }

    fn item(id: u8) -> SyncPageMessage {
        SyncPageMessage {
            message_id: vec![id; 32], route_id: vec![2; 32], relay_id: vec![1; 8],
            envelope_bytes: vec![id], created_at_ms: 1, stored_at_ms: 2,
            dedup_expires_at_ms: 1000, event_type: 1, event_payload: vec![id],
        }
    }

    #[test]
    fn failure_before_message_write_leaves_all_tables_unchanged() {
        let mut store = ClientStore::open_in_memory().unwrap();
        assert!(store.apply_sync_page_with_failpoint(&cursor(), &[item(1)], Some(ApplyFailpoint::BeforeMessageWrite)).is_err());
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
        assert!(store.pending_events(10).unwrap().is_empty());
    }

    #[test]
    fn failure_after_message_write_before_commit_rolls_back_everything() {
        let mut store = ClientStore::open_in_memory().unwrap();
        assert!(store.apply_sync_page_with_failpoint(&cursor(), &[item(1)], Some(ApplyFailpoint::BeforeCursorWrite)).is_err());
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
        assert!(store.pending_events(10).unwrap().is_empty());
    }

    #[test]
    fn failure_before_commit_rolls_back_everything() {
        let mut store = ClientStore::open_in_memory().unwrap();
        assert!(store.apply_sync_page_with_failpoint(&cursor(), &[item(1)], Some(ApplyFailpoint::BeforeCommit)).is_err());
        assert!(store.get_cursor(&[1; 8], &[2; 32]).unwrap().is_none());
        assert!(store.pending_events(10).unwrap().is_empty());
    }

    #[test]
    fn process_restart_after_committed_page_preserves_pending_outbox_and_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("client.db");
        {
            let mut store = ClientStore::open(&path).unwrap();
            store.apply_sync_page(&cursor(), &[item(1)]).unwrap();
        }
        let reopened = ClientStore::open(&path).unwrap();
        assert_eq!(reopened.get_cursor(&[1; 8], &[2; 32]).unwrap().unwrap().scan_sequence, 10);
        assert_eq!(reopened.pending_events(10).unwrap().len(), 1);
    }
}
