pub mod dedup;
pub mod schema;
pub mod store;
pub mod writer;

pub use dedup::DedupCache;
pub use store::{
    EvictionCounters, InsertOutcome, NewMessage, QuotaCaps, RangeSyncBreakpoint, RelayStore,
    RouteStats, StoredMessage, SyncPage, MAX_RANGE_SYNC_BREAKPOINTS, RANGE_SYNC_BREAKPOINT_TTL_MS,
};
pub use writer::{BreakpointOp, StoreWriter, WriteTiming};

#[cfg(test)]
pub(crate) fn writer_test_msg(id: [u8; 32]) -> store::NewMessage {
    store::NewMessage {
        message_id: id,
        route_id: [0xA; 32],
        topic_id: "ocn/topic/v1/test".into(),
        sender_peer_id: b"peer".to_vec(),
        epoch: 1,
        message_type: 1,
        envelope_bytes: vec![0u8; 64],
        created_at_ms: 1,
        received_at_ms: 1,
        expires_at_ms: 1_000_000_000,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("writer error: {0}")]
    Writer(String),
    #[error("writer thread has stopped")]
    WriterClosed,
    #[error("invalid sync cursor or limit")]
    InvalidCursor,
    /// Range Sync request exceeded a protocol resource limit (mapped to OCN_4006).
    #[error("sync limit exceeded")]
    SyncLimitExceeded,
}
