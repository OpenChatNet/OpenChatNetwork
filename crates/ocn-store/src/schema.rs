use rusqlite::Connection;

use crate::StoreError;

const DDL: &str = "
CREATE TABLE IF NOT EXISTS messages (
    local_sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id     BLOB NOT NULL UNIQUE,
    route_id       BLOB NOT NULL,
    sender_peer_id BLOB NOT NULL,
    epoch          INTEGER NOT NULL,
    message_type   INTEGER NOT NULL,
    envelope_bytes BLOB NOT NULL,
    payload_size   INTEGER NOT NULL,
    created_at_ms  INTEGER NOT NULL,
    received_at_ms INTEGER NOT NULL,
    expires_at_ms  INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_messages_route_seq
    ON messages(route_id, local_sequence ASC);

CREATE INDEX IF NOT EXISTS idx_messages_expires
    ON messages(expires_at_ms ASC);

CREATE TABLE IF NOT EXISTS routes (
    route_id         BLOB PRIMARY KEY,
    topic_id         TEXT NOT NULL,
    status           INTEGER NOT NULL DEFAULT 1,
    cached_bytes     INTEGER NOT NULL DEFAULT 0,
    cached_msg_count INTEGER NOT NULL DEFAULT 0,
    purged_max_seq   INTEGER NOT NULL DEFAULT 0,
    last_activity_ms INTEGER NOT NULL,
    expires_at_ms    INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS receipts (
    message_id     BLOB PRIMARY KEY,
    route_id       BLOB NOT NULL,
    local_sequence INTEGER NOT NULL,
    receipt_bytes  BLOB NOT NULL,
    expires_at_ms  INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_receipts_expires
    ON receipts(expires_at_ms ASC);

CREATE TABLE IF NOT EXISTS relay_meta (
    key       TEXT PRIMARY KEY,
    u64_value INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS peer_records (
    peer_id         BLOB PRIMARY KEY,
    addresses_json  TEXT NOT NULL,
    reachability    INTEGER NOT NULL,
    operator_id     BLOB,
    region          TEXT,
    last_seen_ms    INTEGER NOT NULL,
    last_success_ms INTEGER NOT NULL,
    failure_count   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS range_sync_breakpoints (
    peer_id            BLOB NOT NULL,
    route_id           BLOB NOT NULL,
    sync_id            BLOB NOT NULL,
    high_watermark     INTEGER NOT NULL,
    next_scan_sequence INTEGER NOT NULL,
    updated_at_ms      INTEGER NOT NULL,
    PRIMARY KEY (peer_id, route_id)
);

CREATE INDEX IF NOT EXISTS idx_breakpoints_updated
    ON range_sync_breakpoints(updated_at_ms ASC);
";

pub fn init(conn: &Connection) -> Result<(), StoreError> {
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "busy_timeout", 5000)?;
    conn.pragma_update(None, "temp_store", "MEMORY")?;
    conn.pragma_update(None, "cache_size", -32000)?;
    conn.execute_batch(DDL)?;
    conn.execute(
        "INSERT INTO relay_meta(key, u64_value)
         VALUES ('max_local_sequence', MAX(
             COALESCE((SELECT seq FROM sqlite_sequence WHERE name = 'messages'), 0),
             COALESCE((SELECT MAX(local_sequence) FROM messages), 0)
         ))
         ON CONFLICT(key) DO UPDATE SET u64_value = MAX(relay_meta.u64_value, excluded.u64_value)",
        [],
    )?;
    Ok(())
}
