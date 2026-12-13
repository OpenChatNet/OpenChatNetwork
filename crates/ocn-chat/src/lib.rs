//! Chat-domain service layer (spec: docs/superpowers/specs/2026-11-21-m5-1-chat-service-design.md).
//!
//! Pure logic modules (identity, chat_payload, card, state, backup) plus
//! ChatCore/ChatService. Store access flows through `MlsService::store()`
//! (a' accessor form, spec Ruling 2): chat tables share the single SQLite
//! database with the MLS tables.

pub mod attachment;
pub mod attachment_direct;
pub mod backup;
pub mod card;
pub mod chat;
pub mod chat_payload;
pub mod direct;
pub mod disk;
pub mod fingerprint;
pub mod identity;
pub mod ingest;
pub mod media;
pub mod profile;
pub mod state;
pub mod transfer;

// Flat re-exports for the M5.3 shell (spec R3/R6): the invite TTL the UI
// counts down and the timeline row type it renders.
pub use chat::{AttachmentView, GapResolveSummary, InvitePolicy, NewAttachment, RelayPull, RetryPlan, TimelineItem, UploadTarget, INVITE_TTL_MS};
pub use transfer::{DownloadTarget, TransferHub, TransferReport, MAX_UPLOAD_RELAYS, SECOND_RELAY_GRACE};
pub use chat_payload::{ChatMedia, media_kind};
pub use media::{MediaError, MediaMeta};
pub use attachment::AttachmentError;
