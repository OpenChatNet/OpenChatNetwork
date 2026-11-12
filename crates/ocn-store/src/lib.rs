pub mod dedup;
pub mod schema;
pub mod store;
pub mod writer;

pub use dedup::DedupCache;
pub use store::{InsertOutcome, NewMessage, RelayStore, RouteStats, StoredMessage, SyncPage};
pub use writer::StoreWriter;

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
